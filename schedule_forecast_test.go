package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func forecastItem(id string, src, dst string, start time.Time, length time.Duration, plan schedule) scheduleEntry {
	return scheduleEntry{scheduleRef: scheduleRef{"sync", id}, endpoints: [2]string{src, dst}, Status: "enabled", Schedule: plan, Next: &start, Forecast: &taskForecast{DurationMS: length.Milliseconds(), Samples: 1}}
}

func TestScheduleForecastIntervals(t *testing.T) {
	now := time.Date(2026, 1, 1, 13, 0, 0, 0, time.UTC)
	once := schedule{Type: "once"}
	book := scheduleOverview{ServerTime: now, Tasks: []scheduleEntry{
		forecastItem("repeat", "private-input", "private-output", now, 7*time.Minute, schedule{Type: "interval", Minutes: 53}),
		forecastItem("later", "private-output", "", now.Add(66*time.Minute), 5*time.Minute, once),
		forecastItem("boundary", "private-input", "", now.Add(7*time.Minute), time.Minute, once),
		forecastItem("unrelated", "another", "", now, 2*time.Hour, once),
		forecastItem("outside", "private-output", "", now.Add(24*time.Hour), time.Minute, once),
		{Status: "paused"},
	}}
	book.forecast(maxForecastRuns)
	f := book.Tasks[0].Forecast
	for _, n := range f.Starts {
		if n != 1 {
			t.Fatal("interval must begin after previous completion")
		}
	}
	if len(f.Overlaps) != 1 || f.Overlaps[1].Peer.ID != "later" || f.Overlaps[1].End.Sub(f.Overlaps[1].Start) != time.Minute {
		t.Fatalf("wrong target overlap: %+v", f.Overlaps)
	}
	if g := book.Tasks[1].Forecast; g.Starts[1] != 1 || g.Overlaps[1].Peer.ID != "repeat" {
		t.Fatal("missing reciprocal overlap")
	}
	for _, i := range []int{2, 3} {
		if book.Tasks[i].Forecast.Overlaps != nil {
			t.Fatal("touching or distinct intervals marked")
		}
	}
	for _, i := range []int{4, 5} {
		if book.Tasks[i].Forecast != nil {
			t.Fatal("inactive or out of window")
		}
	}
	if book.Hours[24].Sub(now) != 24*time.Hour || book.Limited {
		t.Fatal("invalid forecast coverage")
	}
	if raw, err := json.Marshal(book); err != nil || strings.Contains(string(raw), "private-") {
		t.Fatal("serialized internal endpoints")
	}
}

func TestScheduleForecastDenseAndBounded(t *testing.T) {
	now := time.Now()
	once := schedule{Type: "once"}
	entries := []scheduleEntry{
		forecastItem("later", "db", "", now.Add(9*time.Minute), time.Minute, once),
		forecastItem("large", "db", "", now, 2*time.Hour, once),
		forecastItem("short", "db", "", now.Add(time.Minute), time.Minute, once),
		forecastItem("many", "db", "", now.Add(59*time.Minute), 3*time.Minute, once),
	}
	book := scheduleOverview{ServerTime: now, Tasks: entries}
	book.forecast(3)
	if !book.Limited || book.Tasks[3].Forecast.Starts[0] != 0 || book.Tasks[0].Forecast.Overlaps[0].Peer.ID != "large" {
		t.Fatal("limit or longest prior interval ignored")
	}
	for i := range entries {
		entries[i].Forecast = nil
	}
	entries[1].Forecast = &taskForecast{DurationMS: 7200000}
	book = scheduleOverview{ServerTime: now, Tasks: entries}
	book.forecast(maxForecastRuns)
	if book.Tasks[3].Forecast.Overlaps[1].Peer.ID != "large" || book.Tasks[1].Forecast.Overlaps[1].Peer.ID != "many" {
		t.Fatal("overlap across slots lost")
	}
}

func TestScheduleForecastDST(t *testing.T) {
	zone, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skip("local zoneinfo not installed")
	}
	// The next calendar day has a 23h interval between local midnights.
	now := time.Date(2026, 3, 7, 10, 0, 0, 0, zone)
	book := scheduleOverview{ServerTime: now, Tasks: []scheduleEntry{forecastItem("daily", "db", "", now, time.Minute, schedule{Type: "daily", At: "10:00"})}}
	book.forecast(maxForecastRuns)
	if f := book.Tasks[0].Forecast; f.Starts[0] != 1 || f.Starts[23] != 1 || book.Hours[23].Hour() != 10 {
		t.Fatal("daily calendar replaced by fixed 24h delay")
	}
}

func TestScheduleForecastHistory(t *testing.T) {
	base, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer base.close()
	h := &hub{sources: base.sources}
	src, dst := h.get("shop_demo"), h.get("sync_demo")
	now := time.Now()
	next := now.Add(time.Hour)
	last := now.Add(-23 * time.Hour)
	job := &syncJob{jobData: jobData{ID: "sync", SourceName: src.Info.Name, TargetName: dst.Info.Name, syncSpec: syncSpec{Schedule: schedule{Type: "daily", At: next.Format("15:04")}}}, SourceIdentity: src.identity, TargetIdentity: dst.identity, next: next}
	job.Runs = []syncRecord{{Status: "failed", DurationMs: 7000}}
	for _, ms := range []int64{4, 7, 0, 8, 2, -2, 10, 9, 5, 3, 1, 6, 9999} {
		job.Runs = append(job.Runs, syncRecord{Status: "success", DurationMs: ms})
	}
	h.jobs = &syncService{h: h, jobs: []*syncJob{job}}
	h.automation = &automationService{h: h, jobs: []*storedAutomation{{automationJob: automationJob{ID: "auto", automationSpec: automationSpec{Source: src.Info.ID, Schedule: job.Schedule}, Runs: []checkRun{{Status: "issue", Millis: 5}, {Status: "failed", Millis: 999}}}, SourceKey: historyKey(src), enabled: true, next: &next}}}
	h.inspection = &inspectionService{h: h, states: map[string]*inspectionState{inspectionKey(src): {sourceID: src.Info.ID, Enabled: true, Next: &next, inspectionHistory: inspectionHistory{At: job.Schedule.At, Reports: []inspectionReport{{Duration: 12}}}}}}
	h.backups = &backupService{h: h, backupCatalog: backupCatalog{Backups: []backupEntry{{PlanID: "day", Created: last.Add(-45 * time.Second)}}, Plans: []backupPlan{{ID: "day", Identity: src.identity, SourceName: src.Info.Name, Next: &next, Last: &last, Enabled: true, backupSchedule: backupSchedule{At: job.Schedule.At, backupRequest: backupRequest{Source: src.Info.ID}}}}}}
	view := h.scheduleOverview(now)
	if len(view.Tasks) != 4 {
		t.Fatal("missing forecast")
	}
	for _, task := range view.Tasks {
		f := task.Forecast
		if f == nil || f.DurationMS != map[string]int64{"sync": 9, "inspection": 12, "automation": 5, "backup": 45000}[task.Kind] || f.Samples < 1 || task.Kind == "sync" && f.Samples != 10 {
			t.Fatalf("wrong %s measurement: %+v", task.Kind, f)
		}
	}
	h.backups.Backups = nil
	for _, task := range h.scheduleOverview(now).Tasks {
		if task.Kind == "backup" && (task.Forecast.Samples != 0 || task.Forecast.DurationMS != 300000) {
			t.Fatal("missing history should default to 5 minutes")
		}
	}
}
