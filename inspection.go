package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

type inspectionItem struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Value  string `json:"value"`
	Note   string `json:"note"`
}

type inspectionReport struct {
	Health   inspectionHealth `json:"health"`
	Replica  *replicaStatus   `json:"replica,omitempty"`
	Delivery string           `json:"delivery,omitempty"`
	Kind     string           `json:"kind"`
	Trigger  string           `json:"trigger"`
	Started  time.Time        `json:"started"`
	Duration int64            `json:"duration"`
	Items    []inspectionItem `json:"items"`
}

// Store only the preferred time and redacted results. Scheduling permission
// belongs to one live connection and is never restored from local storage.
type inspectionHistory struct {
	At      string             `json:"at"`
	Reports []inspectionReport `json:"reports"`
}

func (h inspectionHistory) valid(kind string) bool {
	if _, err := (schedule{Type: "daily", At: h.At}).next(time.Now()); err != nil || h.Reports == nil || len(h.Reports) > 60 {
		return false
	}
	for _, r := range h.Reports {
		if r.Kind != kind || r.Started.IsZero() || len(r.Items) == 0 || (r.Trigger != "scheduled" && r.Trigger != "manual") {
			return false
		}
		for _, item := range r.Items {
			switch item.Status {
			case "ok", "info", "warning", "critical", "unavailable":
			default:
				return false
			}
		}
	}
	return true
}

type inspectionState struct {
	inspectionHistory
	Notify     bool   `json:"notify"`
	Configured bool   `json:"configured"`
	Code       string `json:"code"`
	sourceID   string
	Next       *time.Time `json:"next,omitempty"`
	Enabled    bool       `json:"enabled"`
	Running    bool       `json:"running"`
	Warning    string     `json:"warning,omitempty"`
	readError  bool
}

type inspectionService struct {
	bot    *dingTalkNotifier
	h      *hub
	dir    string
	mu     sync.Mutex
	states map[string]*inspectionState
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newInspectionService(h *hub, dir string) *inspectionService {
	ctx, cancel := context.WithCancel(context.Background())
	s := &inspectionService{h: h, bot: sharedBot(h), dir: dir, ctx: ctx, cancel: cancel, states: make(map[string]*inspectionState)}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				s.tick(now)
			}
		}
	}()
	return s
}
func (s *inspectionService) stop() {
	s.mu.Lock()
	s.cancel()
	s.mu.Unlock()
	s.wg.Wait()
}

func inspectionKey(src *source) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(src.Info.Kind+"\x00"+src.Info.Name+"\x00"+src.identity)))
}
func (s *inspectionService) file(key string) string {
	return filepath.Join(s.dir, "inspection-"+key+".json")
}

// Caller holds s.mu. A reconnect has a fresh source ID, even for a matching fingerprint.
func (s *inspectionService) state(src *source) *inspectionState {
	key := inspectionKey(src)
	v := s.states[key]
	if v == nil {
		v = &inspectionState{inspectionHistory: inspectionHistory{At: "08:00", Reports: []inspectionReport{}}}
		if s.dir != "" {
			var history inspectionHistory
			data, err := os.ReadFile(s.file(key))
			if err == nil && json.Unmarshal(data, &history) == nil && history.valid(src.Info.Kind) {
				for i := range history.Reports {
					r := &history.Reports[i]
					r.Health = scoreInspection(r.Items)
				}
				v.inspectionHistory = history
			} else if !os.IsNotExist(err) {
				v.readError = true
				v.Warning = "无法读取历史巡检文件，未覆盖原文件。新报告仅保留在内存。"
			}
		}
		s.states[key] = v
	}
	if v.sourceID != src.Info.ID {
		v.sourceID = src.Info.ID
		v.Notify = false
		v.Configured = s.bot != nil
		v.Code = key[:12]
		v.Enabled = false
		v.Next = nil
	}
	return v
}

func saveInspectionFile(path string, history inspectionHistory) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".inspect-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(history)
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
func (s *inspectionService) save(src *source, v *inspectionState) {
	if v.readError || s.dir == "" {
		return
	}
	if saveInspectionFile(s.file(inspectionKey(src)), v.inspectionHistory) != nil {
		v.Warning = "巡检记录写入失败，结果仅保留在内存。请检查目录权限和磁盘空间。"
	} else {
		v.Warning = ""
	}
}

func (s *inspectionService) snapshot(src *source) inspectionState {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := *s.state(src)
	v.Reports = slices.Clone(v.Reports)
	return v
}
func (s *inspectionService) setSchedule(src *source, enabled, notify bool, at string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil || s.h.get(src.Info.ID) != src {
		return errors.New("连接已断开，请重新选择")
	}
	v := s.state(src)
	if enabled {
		if notify && s.bot == nil {
			return errors.New("钉钉机器人未配置")
		}
		next, err := (schedule{Type: "daily", At: at}).next(now)
		if err != nil {
			return err
		}
		v.At = at
		v.Next = &next
	} else {
		v.Next = nil
	}
	v.Notify = enabled && notify
	v.Enabled = enabled
	s.save(src, v)
	return nil
}

// Reserve a run before dropping the mutex. Scheduled and manual inspection
// cannot overlap on a source. There is no catch-up after a restart.
func (s *inspectionService) tick(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return
	}
	for _, v := range s.states {
		if !v.Enabled {
			continue
		}
		src := s.h.get(v.sourceID)
		if src == nil {
			v.Enabled = false
			v.Next = nil
			continue
		}
		if v.Running || v.Next == nil || now.Before(*v.Next) {
			continue
		}
		next, err := (schedule{Type: "daily", At: v.At}).next(now)
		if err != nil {
			v.Enabled = false
			v.Next = nil
			continue
		}
		v.Next = &next
		v.Running = true
		s.wg.Add(1)
		go s.collect(s.ctx, src, v, "scheduled")
	}
}

func (s *inspectionService) run(ctx context.Context, src *source) (inspectionReport, error) {
	s.mu.Lock()
	if s.ctx.Err() != nil || s.h.get(src.Info.ID) != src {
		s.mu.Unlock()
		return inspectionReport{}, errors.New("连接已断开，请重新选择")
	}
	v := s.state(src)
	if v.Running {
		s.mu.Unlock()
		return inspectionReport{}, errors.New("这个连接正在巡检，请稍后刷新")
	}
	v.Running = true
	s.wg.Add(1)
	s.mu.Unlock()
	return s.collect(ctx, src, v, "manual")
}

func (s *inspectionService) collect(parent context.Context, src *source, v *inspectionState, trigger string) (inspectionReport, error) {
	defer s.wg.Done()
	ctx, cancel := context.WithTimeout(s.ctx, 25*time.Second)
	defer cancel()
	stop := context.AfterFunc(parent, cancel)
	defer stop()
	report := inspectSource(ctx, src, trigger)
	s.mu.Lock()
	if trigger == "scheduled" && v.Notify && v.Enabled && v.sourceID == src.Info.ID && s.h.get(src.Info.ID) == src && s.ctx.Err() == nil {
		s.mu.Unlock()
		s.daily(s.ctx, src, &report)
		s.mu.Lock()
	}
	defer s.mu.Unlock()
	v.Running = false
	if parent.Err() != nil || s.ctx.Err() != nil || s.h.get(src.Info.ID) != src || v.sourceID != src.Info.ID {
		return inspectionReport{}, errors.New("巡检已取消或连接已断开")
	}
	// Keep one manual and one scheduled report per local day, up to 30 dates.
	reports := []inspectionReport{report}
	day := report.Started.Format(time.DateOnly)
	days := map[string]bool{day: true}
	for _, r := range v.Reports {
		d := r.Started.Format(time.DateOnly)
		if d == day && r.Trigger == trigger {
			continue
		}
		if !days[d] && len(days) >= 30 {
			break
		}
		days[d] = true
		reports = append(reports, r)
	}
	v.Reports = reports
	s.save(src, v)
	return report, nil
}

func (s *inspectionService) routes(mux *http.ServeMux) {
	sourceFor := func(w http.ResponseWriter, r *http.Request) *source {
		w.Header().Set("Cache-Control", "no-store")
		src := s.h.get(r.PathValue("source"))
		if src == nil {
			fail(w, 404, errors.New("连接不存在，请重新选择"))
		}
		return src
	}
	mux.HandleFunc("GET /api/inspection/{source}", func(w http.ResponseWriter, r *http.Request) {
		if src := sourceFor(w, r); src != nil {
			respond(w, 200, s.snapshot(src))
		}
	})
	mux.HandleFunc("POST /api/inspection/{source}/run", func(w http.ResponseWriter, r *http.Request) {
		src := sourceFor(w, r)
		if src == nil || !decode(w, r, &struct{}{}) {
			return
		}
		result, err := s.run(r.Context(), src)
		if err != nil {
			fail(w, 409, err)
			return
		}
		respond(w, 200, result)
	})
	mux.HandleFunc("POST /api/inspection/{source}/schedule", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			At      string `json:"at"`
			Enabled bool   `json:"enabled"`
			Notify  bool   `json:"notify"`
		}
		src := sourceFor(w, r)
		if src == nil || !decode(w, r, &req) {
			return
		}
		if err := s.setSchedule(src, req.Enabled, req.Notify, req.At, time.Now()); err != nil {
			fail(w, 400, err)
			return
		}
		respond(w, 200, s.snapshot(src))
	})
}
