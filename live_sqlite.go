package main

import (
	"cmp"
	"slices"
	"strconv"
	"sync"
	"time"
)

// SQLite is in-process. Track actual workbench requests rather than
// inventing database server sessions or sampling the monitor's own queries.
type liveWorkbench struct {
	mu                                sync.Mutex
	sequence, completed, failed, slow uint64
	active                            map[uint64]workRequest
	stats                             map[string]liveStatement
}
type workRequest struct {
	at      time.Time
	command string
}

func (s *liveWorkbench) begin(raw string) func(bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		s.active = map[uint64]workRequest{}
		s.stats = map[string]liveStatement{}
	}
	s.sequence++
	id := s.sequence
	req := workRequest{time.Now(), liveCommand(raw)}
	s.active[id] = req
	return func(failed bool) {
		ms := float64(time.Since(req.at)) / float64(time.Millisecond)
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.active, id)
		s.completed++
		if failed {
			s.failed++
		}
		if ms >= 5000 {
			s.slow++
		}
		row := s.stats[req.command]
		row.SQL = req.command
		row.Calls++
		row.TotalMs += ms
		row.AvgMs = row.TotalMs / float64(row.Calls)
		row.MaxMs = max(row.MaxMs, ms)
		s.stats[req.command] = row
	}
}
func (s *liveWorkbench) sample(src *source, r *liveSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pool := src.db.Stats()
	r.Values["connections"] = float64(pool.OpenConnections)
	r.Values["maxConnections"] = float64(pool.MaxOpenConnections)
	r.Values["active"] = float64(len(s.active))
	r.Values["completed"] = float64(s.completed)
	r.Values["failed"] = float64(s.failed)
	r.Values["slowTotal"] = float64(s.slow)
	r.Counters["qps"] = s.completed
	if r.mode == sampleInteractive {
		for id, req := range s.active {
			r.Sessions = append(r.Sessions, liveSession{ID: strconv.FormatUint(id, 10), State: "执行中", Seconds: time.Since(req.at).Seconds(), SQL: req.command})
		}
		slices.SortFunc(r.Sessions, func(a, b liveSession) int { return cmp.Compare(b.Seconds, a.Seconds) })
		if len(r.Sessions) > 100 {
			r.Sessions = r.Sessions[:100]
			r.Issues["sessions"] = "仅展示时长最长的 100 个请求"
		}
	}
	var total float64
	for _, v := range s.stats {
		if r.mode == sampleInteractive || r.mode == sampleHistory {
			r.Slow = append(r.Slow, v)
		}
		total += v.TotalMs
	}
	if s.completed > 0 {
		r.Values["avgMs"] = total / float64(s.completed)
	}
	sortLiveStatements(r)
}
func sortLiveStatements(r *liveSnapshot) {
	slices.SortFunc(r.Slow, func(a, b liveStatement) int {
		if a.AvgMs == b.AvgMs {
			return cmp.Compare(a.SQL, b.SQL)
		}
		return cmp.Compare(b.AvgMs, a.AvgMs)
	})
	if len(r.Slow) > 20 {
		r.Slow = r.Slow[:20]
	}
}
