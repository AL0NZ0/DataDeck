package main

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAutomationNoticeLifecycle(t *testing.T) {
	for _, mode := range []string{"continuing", "recovery", "retry", "recovery-retry"} {
		t.Run(mode, func(t *testing.T) {
			h, _ := testSync(t, "")
			path := filepath.Join(t.TempDir(), "state")
			var attempts atomic.Int32
			bot := mockDingTalk(t, func(*http.Request) (*http.Response, error) {
				i := attempts.Add(1)
				if mode == "retry" && i == 1 || mode == "recovery-retry" && i == 2 {
					return mockResponse(503, `{}`)
				}
				return mockResponse(200, `{"errcode":0}`)
			})
			open := func() *automationService {
				t.Helper()
				s, err := newAutomation(h, path)
				if err != nil {
					t.Fatal(err)
				}
				s.bot = bot
				t.Cleanup(s.stop)
				return s
			}
			s := open()
			v := queryFixture()
			v.Source = "sync_demo"
			v.Notify = true
			v.SQL = "SELECT COUNT(*) FROM products WHERE id=1 AND price>0"
			v.Limit = 1
			id, err := s.put("", v)
			if err != nil {
				t.Fatal(err)
			}
			action := func(op string) {
				t.Helper()
				if err := s.action(id, op); err != nil {
					t.Fatal(err)
				}
			}
			check := func(status, delivery string, n int32) {
				t.Helper()
				s.tick(time.Now().Add(time.Hour))
				r := waitAutomation(t, s, id).Runs[0]
				if r.Status != status || r.Delivery != delivery || attempts.Load() != n {
					t.Fatalf("got %s/%s with %d attempts, want %s/%s with %d", r.Status, r.Delivery, attempts.Load(), status, delivery, n)
				}
			}
			recoverData := func() {
				t.Helper()
				if _, err := h.get(v.Source).writer.Exec("UPDATE products SET price=0 WHERE id=1"); err != nil {
					t.Fatal(err)
				}
			}
			action("enable")
			if mode == "retry" {
				check("issue", "failed", 1)
			} else {
				check("issue", "sent", 1)
			}
			action("pause")
			action("enable")
			check("issue", "suppressed", 1)
			if mode == "recovery-retry" {
				recoverData()
				check("ok", "failed", 2)
			}
			// Service restart must preserve the latest scheduled outcome while
			// dropping its runtime scheduling authorization.
			s.stop()
			s = open()
			if saved := waitAutomation(t, s, id); saved.Enabled || saved.Next != nil || len(saved.Runs) < 2 {
				t.Fatal("scheduled outcome lost or schedule resumed")
			}
			if mode == "recovery" {
				recoverData()
			}

			// Editing the schedule deliberately clears run history, so a
			// restart can only recover the incident from encrypted state.
			v.Name = "renamed"
			v.Schedule.Minutes = 2
			v.Notify = false
			if _, err = s.put(id, v); err != nil {
				t.Fatal(err)
			}
			v.Notify = true
			if _, err = s.put(id, v); err != nil {
				t.Fatal(err)
			}
			s.stop()
			s = open()
			view := waitAutomation(t, s, id)
			if view.Enabled || view.Next != nil || len(view.Runs) != 0 {
				t.Fatal("resumed schedule or retained edited history")
			}
			raw, err := os.ReadFile(s.disk.path)
			if err != nil {
				t.Fatal(err)
			}
			for _, body := range []any{view, s.view(s.jobs[0], true), json.RawMessage(raw)} {
				data, err := json.Marshal(body)
				if err != nil {
					t.Fatal(err)
				}
				for _, field := range []string{`"notice"`, `"notified"`, `"retryAt"`} {
					if strings.Contains(string(data), field) {
						t.Fatal("exposed delivery state")
					}
				}
			}
			action("enable")
			switch mode {
			case "continuing":
				check("issue", "suppressed", 1)
				action("pause")
				v.Limit = 0
				if _, err = s.put(id, v); err != nil {
					t.Fatal(err)
				}
				action("enable")
				check("issue", "sent", 2)
			case "recovery":
				check("ok", "sent", 2)
				check("ok", "", 2)
			case "retry", "recovery-retry":
				status, n := "issue", int32(1)
				if mode == "recovery-retry" {
					status, n = "ok", 2
				}
				check(status, "suppressed", n)
				s.mu.Lock()
				s.jobs[0].Notice.RetryAt = time.Now().Add(-time.Second)
				s.mu.Unlock()
				check(status, "sent", n+1)
			}
		})
	}
}

func TestAutomationLegacyNotice(t *testing.T) {
	h, _ := testSync(t, "")
	path := filepath.Join(t.TempDir(), "state")
	s, err := newAutomation(h, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	id, err := s.put("", queryFixture())
	if err != nil {
		t.Fatal(err)
	}
	s.stop()
	j := s.jobs[s.index(id)]
	j.Notify = true
	j.Notice = nil // old encrypted format
	j.Runs = []checkRun{
		{Trigger: "manual", Status: "ok"},
		{Trigger: "scheduled", Status: "issue", Delivery: "suppressed"},
		{Trigger: "scheduled", Status: "failed", Delivery: "sent"},
	}
	if err := s.save(s.jobs); err != nil {
		t.Fatal(err)
	}
	next, err := newAutomation(h, path)
	if err != nil {
		t.Fatal(err)
	}
	defer next.stop()
	if !next.jobs[0].Notice.Notified || next.jobs[0].enabled {
		t.Fatal("legacy delivery lost or schedule resumed")
	}
	j.Runs[1] = checkRun{Trigger: "scheduled", Status: "ok", Delivery: "failed", Started: time.Now()}
	if got := legacyAutomationNotice(j.Runs); !got.Notified || !got.RetryAt.After(time.Now()) {
		t.Fatal("legacy recovery retry lost")
	}
	j.Runs[1].Delivery = "sent"
	if got := legacyAutomationNotice(j.Runs); got.Notified || !got.RetryAt.IsZero() {
		t.Fatal("overlooked sent recovery")
	}
}

func TestAutomationNoticeIdentity(t *testing.T) {
	a := storedAutomation{SourceKey: "one", TargetKey: "two"}
	a.Kind = "compare"
	a.Tables = []selection{{Name: "orders"}, {Name: "products"}}
	b := a
	b.Tables = []selection{a.Tables[1], a.Tables[0]}
	b.Source = "new-session"
	if !a.sameCheck(&b) {
		t.Fatal("table order or session ID changed the incident")
	}
	b.TargetKey = "other"
	if a.sameCheck(&b) {
		t.Fatal("changed target inherited an incident")
	}
	b = a
	b.Tables = b.Tables[:1]
	if a.sameCheck(&b) {
		t.Fatal("changed table list inherited an incident")
	}
	a.Kind = "replication"
	b = a
	b.LagSeconds++
	if a.sameCheck(&b) {
		t.Fatal("changed replication threshold inherited an incident")
	}
}
