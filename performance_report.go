package main

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"
)

type historyBucket struct {
	livePoint
	Peaks  map[string]float64 `json:"peaks"`
	counts map[string]int
}
type performanceReport struct {
	Enabled      bool            `json:"enabled"`
	Busy         bool            `json:"busy"`
	Warning      string          `json:"warning,omitempty"`
	Step         int             `json:"step"`
	Samples      int             `json:"samples"`
	Valid        int             `json:"valid"`
	Points       []historyBucket `json:"points"`
	Top          []statementCost `json:"top"`
	Capacity     *forecast       `json:"capacity,omitempty"`
	Last         *measurement    `json:"last,omitempty"`
	Deadlocks    *float64        `json:"deadlocks,omitempty"`
	LastDeadlock *time.Time      `json:"lastDeadlock,omitempty"`
}

func (b *historyBucket) add(m measurement) {
	for key, n := range m.Values {
		b.Peaks[key] = math.Max(n, b.Peaks[key])
		b.counts[key]++
		if key == "deadlockDelta" {
			b.Values[key] += n
			continue
		}
		b.Values[key] += (n - b.Values[key]) / float64(b.counts[key])
	}
}

func (s *performanceService) report(ctx context.Context, key string, now time.Time, window, step time.Duration) (performanceReport, error) {
	out := performanceReport{Step: int(step.Seconds()), Points: []historyBucket{}, Top: []statementCost{}}
	start := now.Add(-window)
	rows, err := s.db.QueryContext(ctx, `SELECT data FROM samples WHERE source=? AND at>=? AND at<=? ORDER BY at`, key, start.UnixMilli(), now.UnixMilli())
	if err != nil {
		return out, err
	}
	defer rows.Close()
	workload := map[string]statementCost{}
	var sizes capacitySeries
	for rows.Next() {
		var raw []byte
		var m measurement
		if rows.Scan(&raw) != nil || json.Unmarshal(raw, &m) != nil {
			return out, historyFailure
		}
		out.Samples++
		if _, ok := m.Values["latency"]; ok {
			out.Valid++
		}
		sizes.add(m)
		if m.Since.Before(start) {
			m.Costs = nil
			delete(m.Values, "deadlockDelta")
		}
		if n, ok := m.Values["deadlockDelta"]; ok {
			if out.Deadlocks == nil {
				out.Deadlocks = new(float64)
			}
			*out.Deadlocks += n
			if n > 0 {
				out.LastDeadlock = &m.At
			}
		}
		bucket := m.At.Truncate(step)
		if len(out.Points) == 0 || !out.Points[len(out.Points)-1].At.Equal(bucket) {
			out.Points = append(out.Points, historyBucket{livePoint{bucket, map[string]float64{}}, map[string]float64{}, map[string]int{}})
		}
		out.Points[len(out.Points)-1].add(m)
		for _, c := range m.Costs {
			row := workload[c.Shape]
			row.Shape = c.Shape
			row.Calls += c.Calls
			row.MS += c.MS
			workload[c.Shape] = row
		}
		m.Costs = nil
		out.Last = &m
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	for _, c := range workload {
		out.Top = append(out.Top, c)
	}
	slices.SortFunc(out.Top, func(a, b statementCost) int {
		if a.MS > b.MS {
			return -1
		}
		if a.MS < b.MS {
			return 1
		}
		return strings.Compare(a.Shape, b.Shape)
	})
	out.Top = out.Top[:min(100, len(out.Top))]
	out.Capacity = sizes.forecast()
	return out, nil
}

func (s *performanceService) history(w http.ResponseWriter, r *http.Request) {
	src := s.h.get(r.PathValue("id"))
	if src == nil {
		fail(w, 404, errors.New("连接已断开"))
		return
	}
	var window, step time.Duration
	switch r.URL.Query().Get("range") {
	case "24h", "":
		window, step = 24*time.Hour, historyPeriod
	case "7d":
		window, step = 7*24*time.Hour, 30*time.Minute
	case "30d":
		window, step = 30*24*time.Hour, 2*time.Hour
	default:
		fail(w, 400, errors.New("仅支持 24h、7d 和 30d"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	key := historyKey(src)
	report, err := s.report(ctx, key, time.Now(), window, step)
	if err != nil {
		fail(w, 500, historyFailure)
		return
	}
	if s.h.get(src.Info.ID) != src {
		fail(w, 409, errors.New("连接已断开"))
		return
	}
	s.mu.Lock()
	report.Enabled = s.enabled[key]
	if run := s.runs[src.Info.ID]; run != nil {
		report.Busy = run.busy
		report.Warning = run.issue
	}
	if s.retentionFailed {
		report.Warning = strings.TrimSpace(report.Warning + " 历史清理失败，可能保留了超过 30 天的数据，请检查本地状态目录")
	}
	s.mu.Unlock()
	respond(w, 200, report)
}
