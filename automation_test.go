package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func queryFixture() automationSpec {
	return automationSpec{Name: "order count", Kind: "sql", Source: "shop_demo", Schedule: schedule{Type: "interval", Minutes: 1}, SQL: "SELECT COUNT(*) FROM orders WHERE status <> 'private-literal'", Measure: "scalar", Op: ">=", Limit: 360}
}

func TestAutomationChecks(t *testing.T) {
	h, _ := testSync(t, "")
	a, b := h.get("shop_demo"), h.get("sync_demo")
	v := queryFixture()
	if err := v.validate(a, nil); err != nil {
		t.Fatal(err)
	}
	if r := runCheck(t.Context(), v, a, nil, "manual"); r.Status != "issue" || !strings.Contains(r.Summary, "360") {
		t.Fatal(r)
	}
	for _, stmt := range []string{"SELECT 1; SELECT 2", "DELETE FROM products", "WITH c AS (DELETE FROM orders RETURNING *) SELECT * FROM c", "SELECT 1 FOR SHARE", "SELECT pg_try_advisory_lock(1)", "SHOW TABLES", "SELECT 1 INTO OUTFILE 'x'"} {
		if validateCheckSQL(stmt) == nil {
			t.Fatal("accepted unsafe or unsupported check")
		}
	}
	for _, stmt := range []string{"SELECT NULL", "SELECT 'private-literal'", "SELECT 1,2", "SELECT id FROM orders", "SELECT 1 WHERE false", "SELECT * FROM invalid_table"} {
		v.SQL = stmt
		if r := runCheck(t.Context(), v, a, nil, "manual"); r.Status != "failed" || strings.Contains(r.Summary, "private-literal") {
			t.Fatal(r)
		}
	}
	v.Measure = "rows"
	v.SQL = "WITH n AS (SELECT 1) SELECT * FROM n"
	if r := runCheck(t.Context(), v, a, nil, "manual"); r.Status != "ok" {
		t.Fatal(r)
	}
	v.SQL = "SELECT 1 FROM orders a CROSS JOIN orders b"
	if r := runCheck(t.Context(), v, a, nil, "manual"); r.Status != "failed" {
		t.Fatal("row limit")
	}
	v = automationSpec{Kind: "compare", Name: "check", Source: "shop_demo", Target: "sync_demo", Tables: []selection{{Name: "products"}}, Schedule: schedule{Type: "daily", At: "09:05"}}
	if err := v.validate(a, b); err != nil {
		t.Fatal(err)
	}
	r := runCheck(t.Context(), v, a, b, "scheduled")
	if r.Status != "issue" || len(r.Tables) != 1 || r.Tables[0].Changed != 1 || r.Tables[0].Missing != 1 || r.Tables[0].Extra != 1 {
		t.Fatal(r)
	}
	v.Tables = append(v.Tables, v.Tables[0])
	if v.validate(a, b) == nil {
		t.Fatal("duplicate table")
	}
	v.Tables[1].Name = "nonexistent"
	if r := runCheck(t.Context(), v, a, b, "scheduled"); r.Status != "failed" || r.Tables[1].Status != "failed" {
		t.Fatal(r)
	}
}

func waitAutomation(t *testing.T, s *automationService, id string) automationView {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		view := s.view(s.jobs[s.index(id)], false)
		s.mu.Unlock()
		if !view.Running {
			return view
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("automation timeout")
	return automationView{}
}

func TestAutomationStorage(t *testing.T) {
	h, _ := testSync(t, "")
	path := filepath.Join(t.TempDir(), "state")
	s, err := newAutomation(h, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	v := queryFixture()
	id, err := s.put("", v)
	if err != nil {
		t.Fatal(err)
	}
	if view := waitAutomation(t, s, id); view.Enabled || view.SQL != "" || !view.Connected {
		t.Fatal("wrong initial state")
	}
	if err = s.action(id, "enable"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.put(id, v); err == nil || s.action(id, "delete") == nil {
		t.Fatal("changed active plan")
	}
	s.tick(time.Now().Add(2 * time.Minute))
	view := waitAutomation(t, s, id)
	if !view.Enabled || view.Next == nil || len(view.Runs) != 1 || view.Runs[0].Trigger != "scheduled" || view.Runs[0].Status != "issue" {
		t.Fatal("missing scheduled run")
	}
	for _, p := range []string{s.disk.path, s.disk.keyPath} {
		st, err := os.Stat(p)
		if err != nil || st.Mode().Perm() != 0600 {
			t.Fatal("permissions")
		}
	}
	raw, err := os.ReadFile(s.disk.path)
	if err != nil || strings.Contains(string(raw), "private-literal") || strings.Contains(string(raw), v.Name) {
		t.Fatal("plaintext state")
	}
	s.stop()
	loaded, err := newAutomation(h, path)
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.stop()
	view = waitAutomation(t, loaded, id)
	if view.Enabled || view.Next != nil || len(view.Runs) != 1 || loaded.jobs[0].SQL != v.SQL {
		t.Fatal("invalid restart state")
	}
	if err = loaded.action(id, "enable"); err != nil {
		t.Fatal(err)
	}
	loaded.mu.Lock()
	loaded.jobs[0].SourceKey = "different"
	loaded.mu.Unlock()
	loaded.tick(time.Now().Add(time.Hour))
	if view = waitAutomation(t, loaded, id); view.Connected || view.Enabled || view.Next != nil || len(view.Runs) != 1 || loaded.action(id, "run") == nil {
		t.Fatal("wrong fingerprint")
	}
	if _, err = loaded.put(id, v); err != nil || len(waitAutomation(t, loaded, id).Runs) != 0 {
		t.Fatal("invalid edit")
	}
	if err = loaded.action(id, "delete"); err != nil {
		t.Fatal(err)
	}
	loaded.stop()
	if err = os.WriteFile(s.disk.path, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if bad, err := newAutomation(h, path); err == nil {
		bad.stop()
		t.Fatal("corrupt state loaded")
	}
}

func TestAutomationNotifications(t *testing.T) {
	h, _ := testSync(t, "")
	var mu sync.Mutex
	var messages []string
	bot := mockDingTalk(t, func(req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		mu.Lock()
		messages = append(messages, string(body))
		mu.Unlock()
		return mockResponse(200, `{"errcode":0}`)
	})
	s, err := newAutomation(h, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	s.bot = bot
	v := queryFixture()
	v.Notify = true
	id, err := s.put("", v)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.action(id, "run"); err != nil {
		t.Fatal(err)
	}
	if waitAutomation(t, s, id).Runs[0].Delivery != "" {
		t.Fatal("manual notification")
	}
	if err = s.action(id, "enable"); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"sent", "suppressed", "sent"} {
		if i == 2 {
			// Simulate a lower observation without mutating the fixture's data.
			s.mu.Lock()
			s.jobs[0].SQL = "SELECT 0"
			s.mu.Unlock()
		}
		s.tick(time.Now().Add(time.Hour))
		if got := waitAutomation(t, s, id).Runs[0].Delivery; got != want {
			t.Fatal(i, got)
		}
	}
	if err = s.action(id, "pause"); err != nil {
		t.Fatal(err)
	}
	ins := newInspectionService(h, "")
	defer ins.stop()
	ins.bot = bot
	src := h.get(v.Source)
	if err := ins.setSchedule(src, true, true, "00:00", time.Now()); err != nil {
		t.Fatal(err)
	}
	ins.tick(time.Now().Add(26 * time.Hour))
	deadline := time.Now().Add(5 * time.Second)
	for ins.snapshot(src).Running && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	snap := ins.snapshot(src)
	if len(snap.Reports) != 1 || snap.Reports[0].Delivery != "sent" {
		t.Fatal("daily delivery")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(messages) != 3 || !strings.Contains(messages[0], "异常") || !strings.Contains(messages[1], "恢复") || !strings.Contains(messages[2], "健康分") {
		t.Fatal("invalid transitions")
	}
	data, _ := json.Marshal(messages)
	for _, private := range []string{v.Name, "shop_demo", "orders", "SELECT", "private-literal", "products"} {
		if strings.Contains(string(data), private) {
			t.Fatal("private content in message")
		}
	}
}

func TestInspectionScoreAndReplication(t *testing.T) {
	h := scoreInspection([]inspectionItem{{Status: "warning"}, {Status: "critical"}, {Status: "unavailable"}})
	if h.Score != 55 || h.Critical != 1 || h.Warning != 1 || h.Missing != 1 {
		t.Fatal(h)
	}
	if scoreInspection([]inspectionItem{{Name: "连接探测", Status: "critical"}}).Score != 0 {
		t.Fatal("ping failure")
	}
	v := automationSpec{Role: "replica", Minimum: 1, LagSeconds: 10, BacklogMiB: 1}
	below, limit, bytes := int64(9), int64(10), int64(1<<20)
	for _, tc := range []struct {
		st   replicaStatus
		want string
	}{
		{replicaStatus{Role: "replica"}, "issue"},
		{replicaStatus{Role: "replica", Channels: 1}, "issue"},
		{replicaStatus{Role: "replica", Channels: 1, Streaming: 1}, "failed"},
		{replicaStatus{Role: "replica", Channels: 2, Streaming: 2, Unknown: 1, Seconds: &limit}, "issue"},
		{replicaStatus{Role: "replica", Channels: 2, Streaming: 2, Unknown: 1, Seconds: &below}, "failed"},
		{replicaStatus{Role: "replica", Channels: 1, Streaming: 1, Seconds: &below}, "ok"},
	} {
		if got, _ := tc.st.evaluate(v); got != tc.want {
			t.Fatal(tc, got)
		}
	}
	v.Role = "standby"
	st := replicaStatus{Role: "standby", Channels: 1, Streaming: 1, Bytes: &bytes}
	if got, _ := st.evaluate(v); got != "issue" {
		t.Fatal(got)
	}
	bytes = 0
	if got, _ := st.evaluate(v); got != "ok" {
		t.Fatal(got)
	}
}
