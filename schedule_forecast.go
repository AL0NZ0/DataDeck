package main

import (
	"container/heap"
	"slices"
	"time"
)

const (
	forecastHours   = 24
	maxForecastRuns = 100000
)

// Only the hourly counts and one example per affected task per hour are
// returned. In particular, neither endpoint keys nor raw histories leave Go.
type taskForecast struct {
	DurationMS int64                   `json:"durationMs"`
	Samples    int                     `json:"samples"`
	Starts     [forecastHours]int      `json:"starts"`
	Overlaps   map[int]forecastOverlap `json:"overlaps,omitempty"`
}
type forecastOverlap struct {
	Peer  scheduleRef `json:"peer"`
	Start time.Time   `json:"start"`
	End   time.Time   `json:"end"`
}

// Histories are newest first. Take the nearest-rank 90th percentile of
// up to ten completed observations, ignoring failed or invalid durations.
func historicalEstimate[T any](runs []T, millis func(T) int64) *taskForecast {
	var samples [10]int64
	n := 0
	for _, r := range runs {
		if d := millis(r); d > 0 && d <= (24*time.Hour).Milliseconds() {
			samples[n] = d
			n++
			if n == len(samples) {
				break
			}
		}
	}
	if n == 0 {
		return nil
	}
	slices.Sort(samples[:n])
	return &taskForecast{DurationMS: samples[(9*n-1)/10], Samples: n}
}

func fallbackEstimate(kind string) *taskForecast {
	d := 5 * time.Minute
	switch kind {
	case "automation":
		d = 10 * time.Second
	case "inspection":
		d = time.Minute
	case "changes":
		d = 30 * time.Second
	}
	return &taskForecast{DurationMS: d.Milliseconds()}
}

type forecastRun struct {
	index      int
	start, end time.Time
}
type forecastHeap []forecastRun

func (q forecastHeap) Len() int { return len(q) }
func (q forecastHeap) Less(i, j int) bool {
	if q[i].start.Equal(q[j].start) {
		return q[i].index < q[j].index
	}
	return q[i].start.Before(q[j].start)
}
func (q forecastHeap) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *forecastHeap) Push(v any)   { *q = append(*q, v.(forecastRun)) }
func (q *forecastHeap) Pop() any {
	i := len(*q) - 1
	v := (*q)[i]
	*q = (*q)[:i]
	return v
}

func (f *taskForecast) overlap(hour int, peer scheduleRef, start, end time.Time) {
	if f.Overlaps == nil {
		f.Overlaps = make(map[int]forecastOverlap)
	}
	if _, ok := f.Overlaps[hour]; !ok {
		f.Overlaps[hour] = forecastOverlap{Peer: peer, Start: start, End: end}
	}
}

// Process starts in time order, at most one queued occurrence per task.
// On each endpoint it suffices to retain the latest-finishing prior run:
// any shorter overlapping run was already paired when it arrived.
// O(starts * log(tasks)) with a strict budget even for dense schedules.
func (o *scheduleOverview) forecast(limit int) {
	for i := range o.Hours {
		o.Hours[i] = o.ServerTime.Add(time.Duration(i) * time.Hour)
	}
	horizon := o.Hours[forecastHours]
	var q forecastHeap
	for i := range o.Tasks {
		t := &o.Tasks[i]
		if t.Next == nil || !t.Next.Before(horizon) {
			t.Forecast = nil
			continue
		}
		if t.Forecast == nil {
			t.Forecast = fallbackEstimate(t.Kind)
		}
		start := *t.Next
		if start.Before(o.ServerTime) {
			start = o.ServerTime
		}
		q = append(q, forecastRun{index: i, start: start})
	}
	heap.Init(&q)
	active := make(map[string]forecastRun)
	for len(q) > 0 {
		if limit <= 0 {
			o.Limited = true
			break
		}
		limit--
		run := heap.Pop(&q).(forecastRun)
		t := &o.Tasks[run.index]
		slot := int(run.start.Sub(o.ServerTime) / time.Hour)
		t.Forecast.Starts[slot]++
		run.end = run.start.Add(time.Duration(t.Forecast.DurationMS) * time.Millisecond)
		for _, key := range t.endpoints {
			if key == "" {
				continue
			}
			prev, ok := active[key]
			if ok && prev.index != run.index && prev.end.After(run.start) {
				p := &o.Tasks[prev.index]
				end := run.end
				if prev.end.Before(end) {
					end = prev.end
				}
				for hour := slot; hour < forecastHours && o.Hours[hour].Before(end); hour++ {
					t.Forecast.overlap(hour, p.scheduleRef, run.start, end)
					p.Forecast.overlap(hour, t.scheduleRef, run.start, end)
				}
			}
			if !ok || run.end.After(prev.end) {
				active[key] = run
			}
		}
		if t.Schedule.Type == "once" {
			continue
		}
		// Inspection advances the calendar at dispatch. Other schedulers use
		// the completion time, so interval schedules drift with the estimate.
		base := run.end
		if t.Kind == "inspection" {
			base = run.start
		}
		next, err := t.Schedule.next(base)
		if err == nil && next.After(run.start) && next.Before(horizon) {
			heap.Push(&q, forecastRun{index: run.index, start: next})
		}
	}
}
