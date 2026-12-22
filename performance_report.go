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

type forecast struct {
	Hours     int       `json:"hours"`
	SpanHours float64   `json:"spanHours"`
	At        time.Time `json:"at"`
	Latest    float64   `json:"latest"`
	Daily     *float64  `json:"daily,omitempty"`
	In30Days  *float64  `json:"in30Days,omitempty"`
}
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
type sizeAt struct {
	at    time.Time
	bytes float64
}

// One observation per hour prevents repeated manual checks from dominating
// the fit. Center the regression on sample means and use actual elapsed time.
func project(data []sizeAt) *forecast {
	if len(data) == 0 {
		return nil
	}
	last := data[len(data)-1]
	first := data[0].at
	f := &forecast{Hours: len(data), SpanHours: last.at.Sub(first).Hours(), Latest: last.bytes, At: last.at}
	if len(data) < 3 || f.SpanHours < 24 {
		return f
	}
	var sx, sy float64
	for _, p := range data {
		sx += p.at.Sub(first).Hours()
		sy += p.bytes
	}
	mx, my := sx/float64(len(data)), sy/float64(len(data))
	var xx, xy float64
	for _, p := range data {
		dx := p.at.Sub(first).Hours() - mx
		xx += dx * dx
		xy += dx * (p.bytes - my)
	}
	daily := 24 * xy / xx
	estimate := math.Max(0, last.bytes+daily*30)
	f.Daily = &daily
	f.In30Days = &estimate
	return f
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
	var sizes []sizeAt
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
		if v, ok := m.Values["capacity"]; ok {
			if len(sizes) > 0 && sizes[len(sizes)-1].at.Truncate(time.Hour).Equal(m.At.Truncate(time.Hour)) {
				sizes = sizes[:len(sizes)-1]
			}
			sizes = append(sizes, sizeAt{m.At, v})
		}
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
	out.Capacity = project(sizes)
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
