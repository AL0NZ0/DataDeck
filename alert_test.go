package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func checkAlertSample(t *testing.T, src *source) {
	t.Helper()
	s := src.sampleMetrics(t.Context(), true, true)
	if _, ok := s.Values["latency"]; !ok || len(s.Values) != 1 {
		t.Fatal("expected only latency")
	}
	s = src.sampleMetrics(t.Context(), true, false)
	alertValues(src.Info.Kind, liveSnapshot{}, &s)
	if len(s.Sessions)+len(s.Locks)+len(s.Slow) != 0 {
		t.Fatal("alert sample included diagnostics")
	}
	key := map[string]string{"mysql": "waiting", "postgres": "slowActive", "redis": "memory", "sqlite": "completed"}[src.Info.Kind]
	for _, k := range []string{"latency", "connections", "unavailable", key} {
		if _, ok := s.Values[k]; !ok {
			t.Fatalf("missing alert metric %s", k)
		}
	}
}

func testAlertRule() alertRule {
	return alertRule{alertConfig: alertConfig{Name: "private-name", Metric: "latency", Op: ">=", Threshold: 50, ForSeconds: 20, RepeatMinutes: 1, Severity: "warning", Notify: true, Recovery: true}, Kind: "sqlite"}
}

func TestDatabaseAlertThresholds(t *testing.T) {
	r := testAlertRule()
	var run alertRuntime
	start := time.Unix(4500, 0)
	step := func(offset int, v float64, action, delivery string) {
		t.Helper()
		s := newLiveSnapshot()
		s.At = start.Add(time.Duration(offset) * time.Second)
		if v >= 0 {
			s.Values["latency"] = v
		}
		e := r.evaluate(&run, s)
		if action == "" {
			if e != nil {
				t.Fatalf("%ds unexpected %s", offset, e.Action)
			}
			return
		}
		if e == nil || e.Action != action || e.Delivery != delivery {
			t.Fatalf("%ds want %s/%s, got %+v", offset, action, delivery, e)
		}
	}
	step(0, 50, "", "")
	step(10, -1, "", "")
	step(20, 51, "", "")
	step(30, 50, "", "")
	step(60, 50, "", "")
	step(70, 50, "", "")
	step(80, 50, "firing", "pending")
	step(90, -1, "", "")
	if run.Fired == nil || run.Missing == "" {
		t.Fatal("missing observation closed incident")
	}
	step(100, 80, "", "")
	step(139, 80, "", "")
	step(140, 80, "reminder", "pending")
	step(141, 49, "recovered", "pending")
	step(142, 49, "", "")
	r.ForSeconds, r.RepeatMinutes = 0, 0
	until := start.Add(200 * time.Second)
	r.MutedUntil = &until
	step(150, 50, "firing", "muted")
	step(160, 49, "recovered", "muted")
	step(180, 50, "firing", "muted")
	step(190, 50, "", "")
	step(200, 50, "reminder", "pending")
	step(400, 50, "", "")
	r.Recovery = false
	step(401, 49, "recovered", "local")
	step(402, 50, "firing", "pending")
	step(403, 49, "recovered", "local")
}

func TestAlertValues(t *testing.T) {
	s := newLiveSnapshot()
	s.Issues["connection"] = "unavailable"
	first := alertValues("mysql", liveSnapshot{}, &s)
	if s.Values["unavailable"] != 1 {
		t.Fatal("failed ping not counted")
	}
	s = newLiveSnapshot()
	s.Values = map[string]float64{"connections": 30, "maxConnections": 40, "memory": 2 << 20, "slowTotal": 3, "latency": 0.1}
	next := alertValues("mysql", first, &s)
	if s.Values["usage"] != 75 || s.Values["memory"] != 2 || s.Values["unavailable"] != 0 {
		t.Fatal("bad conversions")
	}
	s.At = s.At.Add(alertPeriod)
	s.Values["slowTotal"] = 8
	s.Counters = map[string]uint64{}
	alertValues("mysql", next, &s)
	if s.Values["slowRate"] != 0.5 {
		t.Fatal("bad slow rate")
	}
	for _, kind := range []string{"mysql", "postgres", "redis", "sqlite"} {
		for _, m := range alertMetrics(kind) {
			c := testAlertRule().alertConfig
			c.Metric, c.Op, c.Threshold = m.Key, m.Op, m.Threshold
			if err := c.validate(kind); err != nil {
				t.Errorf("invalid default %s: %v", m.Key, err)
			}
		}
	}
}

func TestAlertDeliveries(t *testing.T) {
	for _, ok := range []bool{true, false} {
		t.Run(map[bool]string{true: "sent", false: "rejected"}[ok], func(t *testing.T) {
			setAlertEnv(t, "", "", "")
			h, jobs := testSync(t, "")
			src := h.get("ops_demo")
			checkAlertSample(t, src)
			messages := make(chan string, 3)
			jobs.notifier = mockDingTalk(t, func(req *http.Request) (*http.Response, error) {
				body, _ := io.ReadAll(req.Body)
				messages <- string(body)
				if !ok {
					return mockResponse(200, `{"errcode":42,"errmsg":"private"}`)
				}
				return mockResponse(200, `{"errcode":0}`)
			})
			path := filepath.Join(t.TempDir(), "alerts.json")
			svc, err := newAlertService(h, path)
			if err != nil {
				t.Fatal(err)
			}
			h.alerts = svc
			in := alertInput{alertConfig: testAlertRule().alertConfig, Enabled: true, Source: src.Info.ID}
			in.ForSeconds = 0
			svc.mu.Lock()
			id, err := svc.update("", "create", in, 0)
			svc.next[src.Info.ID] = time.Now().Add(time.Hour)
			runs := map[string]*alertRuntime{id: svc.runs[id]}
			svc.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			for _, latency := range []float64{60, 5} {
				sample := newLiveSnapshot()
				sample.Values["latency"] = latency
				svc.apply(src, runs, sample)
			}
			var events []alertEvent
			for i := 0; i < 300; i++ {
				svc.mu.Lock()
				events = append([]alertEvent{}, svc.book.Events...)
				svc.mu.Unlock()
				if len(events) == 2 && events[0].Delivery != "pending" {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			svc.stop()
			if len(events) != 2 || events[0].Action != "recovered" || events[1].Action != "firing" {
				t.Fatal("bad incident sequence")
			}
			if ok {
				if events[0].Delivery != "sent" || events[1].Delivery != "sent" || len(messages) != 2 {
					t.Fatal("missing notifications")
				}
			} else if events[1].Delivery != "failed" || events[0].Delivery != "suppressed" || len(messages) != 1 {
				t.Fatal("recovery after failed delivery")
			}
			close(messages)
			for msg := range messages {
				if !strings.Contains(msg, id) || strings.Contains(msg, "private") || strings.Contains(msg, "ops_demo") || strings.Contains(msg, "mock_") {
					t.Fatal("bad notification content")
				}
			}
			raw, err := os.ReadFile(path)
			if err != nil || strings.Contains(string(raw), "mock_") || strings.Contains(string(raw), `"private"`) {
				t.Fatal("unexpected stored data")
			}
			stat, err := os.Stat(path)
			if err != nil || stat.Mode().Perm() != 0600 {
				t.Fatal("not private")
			}
			restarted, err := newAlertService(h, path)
			if err != nil {
				t.Fatal(err)
			}
			defer restarted.stop()
			if len(restarted.runs) > 0 || len(restarted.book.Rules) != 1 || len(restarted.book.Events) != 2 {
				t.Fatal("unsafe restart")
			}
		})
	}
}

func TestAlertMutations(t *testing.T) {
	setAlertEnv(t, "", "", "")
	h, _ := testSync(t, "")
	s, err := newAlertService(h, "")
	if err != nil {
		t.Fatal(err)
	}
	h.alerts = s
	in := alertInput{alertConfig: testAlertRule().alertConfig, Enabled: true, Source: "ops_demo"}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.update("", "create", in, 0); err == nil {
		t.Fatal("enabled without notifier")
	}
	in.Notify = false
	for _, bad := range []string{`{"threshold":-1}`, `{"metric":"blocked"}`, `{"op":"="}`, `{"forSeconds":-1}`, `{"repeatMinutes":1441}`, `{"source":"unknown"}`} {
		copy := in
		if json.Unmarshal([]byte(bad), &copy) != nil {
			t.Fatal("bad fixture")
		}
		if _, err := s.update("", "create", copy, 0); err == nil {
			t.Fatal("accepted invalid config")
		}
	}
	id, err := s.update("", "create", in, 0)
	if err != nil {
		t.Fatal(err)
	}
	run := s.runs[id]
	if _, err := s.update(id, "mute", in, 15); err != nil || s.runs[id] != run || !s.book.Rules[0].muted(time.Now()) {
		t.Fatal("mute interrupted sampling")
	}
	if _, err := s.update(id, "unmute", in, 0); err != nil || s.book.Rules[0].MutedUntil != nil {
		t.Fatal("unmute failed")
	}
	now := time.Now()
	run.Fired, run.Since = &now, &now
	s.path = filepath.Join(t.TempDir(), "existing")
	if err := os.Mkdir(s.path, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.update(id, "pause", in, 0); err == nil || s.runs[id] != run || len(s.book.Events) > 0 {
		t.Fatal("failed write changed state")
	}
	s.path = ""
	if _, err := s.update(id, "pause", in, 0); err != nil || s.runs[id] != nil || s.book.Events[0].Action != "ended" {
		t.Fatal("pause reported recovery")
	}
	if _, err := s.update(id, "enable", in, 0); err != nil || s.runs[id] == run {
		t.Fatal("stale run reused")
	}
	if _, err := s.update(id, "delete", in, 0); err != nil || len(s.book.Rules) != 0 || s.runs[id] != nil {
		t.Fatal("delete failed")
	}
}

func TestAlertReconnectAndStaleSample(t *testing.T) {
	setAlertEnv(t, "", "", "")
	h, _ := testSync(t, "")
	s, err := newAlertService(h, "")
	if err != nil {
		t.Fatal(err)
	}
	h.alerts = s
	src, err := createDemo("alert_fixture")
	if err != nil {
		t.Fatal(err)
	}
	src.Info.Demo = false
	src.identity = "first"
	if err = h.add(src); err != nil {
		t.Fatal(err)
	}
	in := alertInput{alertConfig: testAlertRule().alertConfig, Source: src.Info.ID, Enabled: true}
	in.Notify = false
	in.ForSeconds = 0
	s.mu.Lock()
	id, err := s.update("", "create", in, 0)
	stale := s.runs[id]
	if err == nil {
		_, err = s.update(id, "edit", in, 0)
	}
	current := s.runs[id]
	s.next[src.Info.ID] = time.Now().Add(time.Hour)
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	bad := newLiveSnapshot()
	bad.Values["latency"] = 80
	s.apply(src, map[string]*alertRuntime{id: stale}, bad)
	s.mu.Lock()
	if current.Last != nil || len(s.book.Events) != 0 {
		t.Error("used an old sample after edit")
	}
	s.mu.Unlock()
	s.apply(src, map[string]*alertRuntime{id: current}, bad)
	if err := h.remove(src.Info.ID); err != nil {
		t.Fatal(err)
	}
	mismatch, err := createDemo(src.Info.Name)
	if err != nil {
		t.Fatal(err)
	}
	mismatch.identity = "different"
	if err = h.add(mismatch); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runs[id] != nil || len(s.book.Events) != 2 || s.book.Events[0].Action != "ended" {
		t.Fatal("disconnect did not close alert locally")
	}
	if _, err = s.update(id, "enable", in, 0); err == nil {
		t.Fatal("rebound by name alone")
	}
}

// After a restart the saved rule should arm itself once the matching
// connection is back, and an explicit pause must survive the next restart.
func TestAlertResumeAfterRestart(t *testing.T) {
	setAlertEnv(t, "", "", "")
	h, _ := testSync(t, "")
	dir := t.TempDir()
	path := filepath.Join(dir, "alerts.json")
	s, err := newAlertService(h, path)
	if err != nil {
		t.Fatal(err)
	}
	h.alerts = s
	src, err := createDemo("resume_fixture")
	if err != nil {
		t.Fatal(err)
	}
	src.Info.Demo = false
	src.identity = "fixture"
	if err = h.add(src); err != nil {
		t.Fatal(err)
	}
	in := alertInput{alertConfig: testAlertRule().alertConfig, Source: src.Info.ID, Enabled: true}
	in.Notify = false
	in.Name = "延迟告警"
	s.mu.Lock()
	id, err := s.update("", "create", in, 0)
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if !s.book.Rules[0].Enabled {
		t.Fatal("create with enabled=true should persist the intent")
	}
	s.stop()

	// Simulate a restart: new service reads the same file, then the asset layer
	// reconnects a source with the same identity.
	h2 := &hub{}
	s2, err := newAlertService(h2, path)
	if err != nil {
		t.Fatal(err)
	}
	h2.alerts = s2
	defer s2.stop()
	if n := s2.resumeAll(); n != 0 {
		t.Fatalf("resume with no source = %d, want 0", n)
	}
	reborn, err := createDemo("resume_fixture")
	if err != nil {
		t.Fatal(err)
	}
	reborn.Info.Demo = false
	reborn.identity = "fixture"
	if err = h2.add(reborn); err != nil {
		t.Fatal(err)
	}
	if n := s2.resumeAll(); n != 1 {
		t.Fatalf("resume = %d, want 1", n)
	}
	s2.mu.Lock()
	active := s2.runs[id] != nil
	s2.mu.Unlock()
	if !active {
		t.Fatal("rule not armed after reconnect")
	}

	// Pausing is an explicit instruction and must not come back.
	s2.mu.Lock()
	if _, err = s2.update(id, "pause", alertInput{}, 0); err != nil {
		s2.mu.Unlock()
		t.Fatal(err)
	}
	s2.mu.Unlock()
	s2.stop()

	s3, err := newAlertService(h2, path)
	if err != nil {
		t.Fatal(err)
	}
	h2.alerts = s3
	defer s3.stop()
	if n := s3.resumeAll(); n != 0 {
		t.Fatalf("paused rule resumed: %d", n)
	}
	if s3.book.Rules[0].Enabled {
		t.Fatal("pause must clear the saved intent")
	}
}
