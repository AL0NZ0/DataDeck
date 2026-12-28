package main

import (
	"math"
	"testing"
	"time"
)

func TestCapacityRedisLimit(t *testing.T) {
	for _, tc := range []struct {
		mode sampleMode
		raw  string
		have bool
		want float64
	}{
		{sampleHistory, "maxmemory:1048576", true, 1 << 20},
		{sampleHistory, "maxmemory:0", true, 0},
		{sampleHistory, "", false, 0},
		{sampleHistory, "maxmemory:-1", false, 0},
		{sampleSummary, "maxmemory:1048576", false, 0},
		{sampleInteractive, "maxmemory:1048576", false, 0},
	} {
		snap := newLiveSnapshot()
		snap.mode = tc.mode
		redisLiveStats("used_memory:100\n"+tc.raw+"\n", &snap)
		if v, ok := snap.Values["capacityLimit"]; ok != tc.have || v != tc.want {
			t.Errorf("mode %d, %s: got %v, present=%t", tc.mode, tc.raw, v, ok)
		}
	}
}

func TestCapacityResize(t *testing.T) {
	s, err := newPerformance(&hub{}, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	start := time.Now().UTC().Truncate(time.Hour).Add(-5 * 24 * time.Hour)
	put := func(ago time.Duration, size, limit float64) {
		m := measurement{At: start.Add(ago), Values: map[string]float64{"capacity": size}}
		if limit >= 0 {
			m.Values["capacityLimit"] = limit
		}
		if err := s.insert("cache", m); err != nil {
			t.Fatal(err)
		}
	}
	read := func() *forecast {
		report, err := s.report(t.Context(), "cache", start.Add(5*24*time.Hour), 7*24*time.Hour, time.Hour)
		if err != nil || report.Capacity == nil {
			t.Fatal("missing capacity", err)
		}
		return report.Capacity
	}
	put(0, 20, 50)
	put(12*time.Hour, 21, 50)
	put(24*time.Hour, 22, 50)
	if f := read(); f.Daily == nil || *f.Daily != 2 || f.Limit == nil || *f.Limit != 50 || f.Resize != nil {
		t.Fatal("expected stable limit and trend")
	}
	// Limit changes inside one hour must not disappear during downsampling.
	put(24*time.Hour+5*time.Minute, 22, 80)
	put(24*time.Hour+10*time.Minute, 24, 50)
	if f := read(); f.Hours != 1 || f.Resize == nil || f.Resize.Before != 80 || f.Resize.After != 50 || f.Daily != nil {
		t.Fatal("shrink must discard the old trend")
	}
	put(25*time.Hour, 25, 100)
	put(37*time.Hour, 27, 100)
	put(49*time.Hour, 29, 100)
	if f := read(); f.Hours != 3 || f.Resize == nil || f.Resize.After != 100 || f.Daily == nil || *f.Daily != 4 {
		t.Fatal("expected a new trend after expansion")
	}
	put(50*time.Hour, 30, -1)
	if f := read(); f.Limit != nil {
		t.Fatal("missing limit reused a stale value")
	}
	put(51*time.Hour, 31, 0)
	if f := read(); f.Limit == nil || *f.Limit != 0 || f.Daily != nil || f.Hours != 1 {
		t.Fatal("removing the limit must also reset the trend")
	}
}

func TestCapacityProjection(t *testing.T) {
	day := 24 * time.Hour
	start := time.Now().UTC().Truncate(time.Hour)
	projectEvery := func(step time.Duration, sizes ...float64) *forecast {
		var points []sizeAt
		for i, size := range sizes {
			points = append(points, sizeAt{start.Add(time.Duration(i) * step), size})
		}
		return project(points)
	}
	if project(nil) != nil {
		t.Fatal("invented data")
	}
	if f := projectEvery(time.Hour, 100, 101, 102); f.Daily != nil || f.In30Days != nil {
		t.Fatal("projected less than 24 hours")
	}
	if f := projectEvery(day, 10, 20, 30, 40); f.Jump != nil || f.Daily == nil || *f.Daily != 10 {
		t.Fatal("consistent rapid growth mistaken for a jump")
	}
	if f := projectEvery(day, 100, 100, 100, 101); f.Jump != nil || f.Daily == nil {
		t.Fatal("small fluctuation discarded the trend")
	}
	if f := projectEvery(day, 100, 101, 102, 600); f.Jump == nil || f.Jump.Before != 102 || f.Jump.After != 600 || f.Hours != 1 || f.Daily != nil || f.Latest != 600 {
		t.Fatal("bulk import extrapolated as organic growth")
	}
	if f := projectEvery(day, 100, 101, 102, 600, 104, 105, 106); f.Jump == nil || f.Jump.After != 104 || f.Hours != 3 || f.Daily == nil || math.Abs(*f.Daily-1) > 1e-9 {
		t.Fatal("temporary spike contaminated later trend")
	}
	if f := projectEvery(day, 100, 101, 102, 20, 19, 18); f.Jump == nil || f.Jump.After != 20 || f.Daily == nil || *f.Daily != -1 || f.In30Days == nil || *f.In30Days != 0 {
		t.Fatal("purge or falling usage caused an invalid estimate")
	}
}
