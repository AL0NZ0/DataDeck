package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type performanceService struct {
	h               *hub
	db              *sql.DB
	mu              sync.Mutex
	enabled         map[string]bool
	runs            map[string]*historyRun
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	slots           chan struct{}
	retentionFailed bool
}
type historyRun struct {
	busy     bool
	last     time.Time
	previous liveSnapshot
	issue    string
}

func historyKey(src *source) string {
	// Replacing an asset, changing its connection fingerprint or using a
	// temporary connection with the same name must not inherit recording.
	sum := sha256.Sum256([]byte(src.Info.ProfileID + "\x00" + inspectionKey(src)))
	return hex.EncodeToString(sum[:])
}

var historyFailure = errors.New("性能历史库不可用，请检查本地文件权限和磁盘空间")

func newPerformance(h *hub, path string) (*performanceService, error) {
	dsn := ":memory:"
	if path != "" {
		absolute, err := filepath.Abs(path)
		if err != nil || os.MkdirAll(filepath.Dir(absolute), 0700) != nil {
			return nil, historyFailure
		}
		f, err := os.OpenFile(absolute, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, historyFailure
		}
		if f.Close() != nil {
			return nil, historyFailure
		}
		st, err := os.Lstat(absolute)
		if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
			return nil, historyFailure
		}
		dsn = (&url.URL{Scheme: "file", Path: absolute, RawQuery: "_busy_timeout=3000"}).String()
	}
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, historyFailure
	}
	db.SetMaxOpenConns(1)
	s := &performanceService{db: db, h: h, runs: map[string]*historyRun{}, enabled: map[string]bool{}, slots: make(chan struct{}, 4)}
	if err = s.initialize(); err != nil {
		db.Close()
		return nil, historyFailure
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.wg.Go(s.loop)
	return s, nil
}

func (s *performanceService) initialize() error {
	_, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS recording (source TEXT PRIMARY KEY);
 CREATE TABLE IF NOT EXISTS samples(source TEXT, at INTEGER, data BLOB NOT NULL, PRIMARY KEY(source,at)) WITHOUT ROWID;
 CREATE INDEX IF NOT EXISTS samples_time ON samples(at);`)
	if err != nil {
		return err
	}
	if err = s.expire(time.Now()); err != nil {
		return err
	}
	rows, err := s.db.Query("SELECT source FROM recording")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			return err
		}
		s.enabled[key] = true
	}
	return rows.Err()
}
func (s *performanceService) expire(now time.Time) error {
	_, err := s.db.Exec("DELETE FROM samples WHERE at < ?", now.Add(-30*24*time.Hour).UnixMilli())
	return err
}
func (s *performanceService) stop() { s.cancel(); s.wg.Wait(); s.db.Close() }

func (s *performanceService) loop() {
	every := time.NewTicker(time.Second)
	sweep := time.NewTicker(time.Hour)
	defer every.Stop()
	defer sweep.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-sweep.C:
			err := s.expire(time.Now())
			s.mu.Lock()
			s.retentionFailed = err != nil
			s.mu.Unlock()
		case now := <-every.C:
			s.tick(now)
		}
	}
}

func (s *performanceService) tick(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range s.runs {
		if s.h.get(id) == nil {
			delete(s.runs, id)
		}
	}
	if len(s.enabled) == 0 {
		return
	}
	for _, i := range s.h.list() {
		src := s.h.get(i.ID)
		if src == nil || !s.enabled[historyKey(src)] {
			continue
		}
		run := s.tracker(i.ID)
		if run.busy || now.Sub(run.last) < historyPeriod {
			continue
		}
		run.busy = true
		s.wg.Go(func() { _ = s.collect(s.ctx, src, run) })
	}
}

func (s *performanceService) tracker(id string) *historyRun {
	if s.runs[id] == nil {
		s.runs[id] = &historyRun{}
	}
	return s.runs[id]
}
func (s *performanceService) configure(src *source, enabled bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.h.get(src.Info.ID) != src {
		return errors.New("连接已断开")
	}
	key := historyKey(src)
	if s.enabled[key] == enabled {
		return nil
	}
	stmt := "DELETE FROM recording WHERE source=?"
	if enabled {
		stmt = "INSERT INTO recording(source) VALUES(?)"
	}
	if _, err := s.db.Exec(stmt, key); err != nil {
		return historyFailure
	}
	if enabled {
		s.enabled[key] = true
	} else {
		delete(s.enabled, key)
	}
	delete(s.runs, src.Info.ID)
	return nil
}

func (s *performanceService) once(ctx context.Context, src *source) error {
	s.mu.Lock()
	run := s.tracker(src.Info.ID)
	if run.busy || time.Since(run.last) < 5*time.Second {
		s.mu.Unlock()
		return errors.New("正在采样或距离上次采样不足 5 秒")
	}
	run.busy = true
	s.mu.Unlock()
	return s.collect(ctx, src, run)
}

func (s *performanceService) collect(ctx context.Context, src *source, run *historyRun) error {
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-ctx.Done():
		s.mu.Lock()
		run.busy = false
		s.mu.Unlock()
		return ctx.Err()
	}
	// Recording may have been stopped while this request waited for a slot.
	s.mu.Lock()
	if s.runs[src.Info.ID] != run || s.h.get(src.Info.ID) != src || ctx.Err() != nil {
		run.busy = false
		s.mu.Unlock()
		return errors.New("连接或采样设置已变化")
	}
	s.mu.Unlock()
	snap := samplePerformance(ctx, src)
	s.mu.Lock()
	defer s.mu.Unlock()
	run.busy = false
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if s.h.get(src.Info.ID) != src || s.runs[src.Info.ID] != run {
		return errors.New("连接或采样设置已变化")
	}
	m := difference(run.previous, snap)
	run.last = m.At
	key := historyKey(src)
	if !s.enabled[key] {
		// A one-off permission check does not opt in to fingerprint history.
		for i := range m.Costs {
			m.Costs[i].Fingerprint = ""
		}
	}
	if err := s.insert(key, m); err != nil {
		run.issue = historyFailure.Error()
		run.previous = liveSnapshot{}
		return historyFailure
	}
	run.previous = snap
	run.issue = ""
	return nil
}

func (s *performanceService) insert(key string, m measurement) error {
	buf, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_, err = s.db.Exec("INSERT INTO samples(source,at,data) VALUES(?,?,?)", key, m.At.UnixMilli(), buf)
	return err
}

func (s *performanceService) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/performance/{id}", s.history)
	mux.HandleFunc("GET /api/performance/{id}/slow", s.slowHistory)
	mux.HandleFunc("POST /api/performance/{id}", func(w http.ResponseWriter, r *http.Request) {
		src := s.h.get(r.PathValue("id"))
		if src == nil {
			fail(w, 404, errors.New("连接已断开"))
			return
		}
		var req struct {
			Action string `json:"action"`
		}
		if !decode(w, r, &req) {
			return
		}
		var err error
		switch req.Action {
		case "start", "stop":
			err = s.configure(src, req.Action == "start")
		case "sample":
			err = s.once(r.Context(), src)
		default:
			err = errors.New("未知采样操作")
		}
		if err != nil {
			fail(w, 409, err)
			return
		}
		respond(w, 200, true)
	})
	mux.HandleFunc("GET /api/performance/{id}/transactions", func(w http.ResponseWriter, r *http.Request) {
		src := s.h.get(r.PathValue("id"))
		if src == nil {
			fail(w, 404, errors.New("连接已断开"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		rows, err := transactions(ctx, src, true)
		if err != nil {
			fail(w, 400, err)
			return
		}
		if s.h.get(src.Info.ID) != src {
			fail(w, 409, errors.New("连接已断开"))
			return
		}
		respond(w, 200, map[string]any{"transactions": rows[:min(100, len(rows))], "truncated": len(rows) > 100})
	})
	mux.HandleFunc("POST /api/performance/{id}/plan", s.explain)
}
