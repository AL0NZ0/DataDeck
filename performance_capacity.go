package main

import (
	"math"
	"slices"
	"time"
)

type capacityChange struct {
	At     time.Time `json:"at"`
	Before float64   `json:"before"`
	After  float64   `json:"after"`
}

type forecast struct {
	Hours     int             `json:"hours"`
	SpanHours float64         `json:"spanHours"`
	At        time.Time       `json:"at"`
	Latest    float64         `json:"latest"`
	Daily     *float64        `json:"daily,omitempty"`
	In30Days  *float64        `json:"in30Days,omitempty"`
	Limit     *float64        `json:"limit,omitempty"`
	Resize    *capacityChange `json:"resize,omitempty"`
	Jump      *capacityChange `json:"jump,omitempty"`
}

type sizeAt struct {
	at    time.Time
	bytes float64
}

type capacitySeries struct {
	points     []sizeAt
	knownLimit *float64
	limit      *float64
	resize     *capacityChange
}

func (s *capacitySeries) add(m measurement) {
	// Detect limit changes before hourly downsampling, even if the reading
	// of usage failed. Missing limits must not be reported as zero or reused.
	s.limit = nil
	if limit, ok := m.Values["capacityLimit"]; ok && limit >= 0 {
		if s.knownLimit != nil && *s.knownLimit != limit {
			s.resize = &capacityChange{m.At, *s.knownLimit, limit}
			s.points = s.points[:0]
		}
		s.knownLimit, s.limit = &limit, &limit
	}
	v, ok := m.Values["capacity"]
	if !ok || v < 0 {
		return
	}
	if n := len(s.points); n > 0 && s.points[n-1].at.Truncate(time.Hour).Equal(m.At.Truncate(time.Hour)) {
		s.points = s.points[:n-1]
	}
	s.points = append(s.points, sizeAt{m.At, v})
}

func (s *capacitySeries) forecast() *forecast {
	f := project(s.points)
	if f != nil {
		f.Limit, f.Resize = s.limit, s.resize
	}
	return f
}

// Do not spread a bulk import or purge over the whole time window. A jump
// must be large both relative to the usage and to typical absolute hourly
// changes. The lower median keeps one spike from setting its own threshold.
func lastCapacityJump(data []sizeAt) int {
	if len(data) < 3 {
		return 0
	}
	rate := func(i int) float64 {
		a, b := data[i-1], data[i]
		return math.Abs(b.bytes-a.bytes) / b.at.Sub(a.at).Hours()
	}
	rates := make([]float64, len(data)-1)
	for i := range rates {
		rates[i] = rate(i + 1)
	}
	slices.Sort(rates)
	threshold := 6 * rates[(len(rates)-1)/2]
	for i := len(data) - 1; i > 0; i-- {
		a, b := data[i-1], data[i]
		if math.Abs(b.bytes-a.bytes) >= .05*math.Max(a.bytes, b.bytes) && rate(i) > threshold {
			return i
		}
	}
	return 0
}

func project(data []sizeAt) *forecast {
	if len(data) == 0 {
		return nil
	}
	last := data[len(data)-1]
	f := &forecast{Latest: last.bytes, At: last.at}
	if i := lastCapacityJump(data); i > 0 {
		f.Jump = &capacityChange{data[i].at, data[i-1].bytes, data[i].bytes}
		data = data[i:]
	}
	first := data[0].at
	f.Hours, f.SpanHours = len(data), last.at.Sub(first).Hours()
	if len(data) < 3 || f.SpanHours < 24 {
		return f
	}
	// Center the regression on sample means and use actual elapsed time.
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
