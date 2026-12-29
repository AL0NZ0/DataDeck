package main

import (
	"database/sql"
	"errors"
	"net/http"
	"sync"
	"time"
)

// Read driver counters only. A Redis PoolSize is a baseline, not a hard
// maximum. Zero limit means no configured cap, not zero available slots.
type poolSample struct {
	Name            string  `json:"name"`
	Kind            string  `json:"kind"`
	Role            string  `json:"role"`
	Supported       bool    `json:"supported"`
	Open            int     `json:"open"`
	Idle            int     `json:"idle"`
	InUse           int     `json:"inUse"`
	Limit           int     `json:"limit"`
	Base            int     `json:"base"`
	WaitCount       int64   `json:"waitCount"`
	WaitMS          float64 `json:"waitMs"`
	Closed          int64   `json:"closed"`
	Pressure        bool    `json:"pressure"`
	PressureSeconds int64   `json:"pressureSeconds"`
	Sustained       bool    `json:"sustained"`
}

type poolReport struct {
	SampledAt time.Time    `json:"sampledAt"`
	Pools     []poolSample `json:"pools"`
}

func readPool(s *source, role string, db *sql.DB) poolSample {
	v := poolSample{Name: s.Info.Name, Kind: s.Info.Kind, Role: role}
	switch {
	case db != nil:
		st := db.Stats()
		v.Supported = true
		v.Limit = st.MaxOpenConnections
		v.Open, v.Idle, v.InUse = st.OpenConnections, st.Idle, st.InUse
		v.WaitCount = st.WaitCount
		v.WaitMS = float64(st.WaitDuration) / float64(time.Millisecond)
		v.Closed = st.MaxIdleClosed + st.MaxIdleTimeClosed + st.MaxLifetimeClosed
	case s.cache != nil:
		st, opts := s.cache.PoolStats(), s.cache.Options()
		v.Supported = true
		v.Limit, v.Base = opts.MaxActiveConns, opts.PoolSize
		v.Open, v.Idle = int(st.TotalConns), int(st.IdleConns)
		v.InUse = max(0, v.Open-v.Idle)
		v.WaitCount = int64(st.WaitCount)
		v.WaitMS = float64(st.WaitDurationNs) / float64(time.Millisecond)
		v.Closed = int64(st.StaleConns)
	}
	return v
}

type poolKey struct{ id, role string }
type poolSampler struct {
	mu    sync.Mutex
	last  time.Time
	since map[poolKey]time.Time
}

// Retain just the current set of high readings. A gap or a reconnect breaks
// continuity. Repeated high utilization alone cannot identify a leaked handle.
func (m *poolSampler) sample(h *hub, now time.Time) (poolReport, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !h.mu.TryRLock() {
		return poolReport{}, false
	}
	defer h.mu.RUnlock()
	out := poolReport{SampledAt: now, Pools: make([]poolSample, 0, len(h.sources))}
	high := make(map[poolKey]time.Time)
	add := func(id string, v poolSample) {
		cap := v.Limit
		if cap == 0 {
			cap = v.Base
		}
		if cap > 0 && v.InUse*5 >= cap*4 {
			v.Pressure = true
			key := poolKey{id, v.Role}
			start := m.since[key]
			if start.IsZero() || now.Before(m.last) || now.Sub(m.last) > 30*time.Second {
				start = now
			}
			high[key] = start
			v.PressureSeconds = int64(now.Sub(start) / time.Second)
			v.Sustained = v.PressureSeconds >= 60
		}
		out.Pools = append(out.Pools, v)
	}
	for _, s := range h.sources {
		if s.closed.Load() {
			continue
		}
		add(s.Info.ID, readPool(s, "main", s.db))
		if s.writer != nil && s.writer != s.db {
			add(s.Info.ID, readPool(s, "writer", s.writer))
		}
	}
	m.since, m.last = high, now
	return out, true
}

func (p *platformMonitor) poolsHTTP(w http.ResponseWriter, r *http.Request) {
	if u := teamIdentity(r); u.Name == "" || u.Role != "admin" {
		fail(w, 403, teamDenied)
		return
	}
	report, ok := p.pools.sample(p.h, time.Now())
	if !ok {
		fail(w, 503, errors.New("连接列表暂时繁忙，请稍后重试"))
		return
	}
	respond(w, 200, report)
}
