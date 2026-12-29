package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestAlertDeliveryBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		messages := make(chan string, maxAlertRules*3)
		s, src := deliveryFixture(t, func(req *http.Request) (*http.Response, error) {
			var payload struct{ Text struct{ Content string } }
			if json.NewDecoder(req.Body).Decode(&payload) != nil {
				return mockResponse(400, "")
			}
			messages <- payload.Text.Content
			return mockResponse(200, `{"errcode":0}`)
		})
		defer s.stop()
		ids := map[string]bool{}
		for i := range maxAlertRules {
			severity := "warning"
			if i%2 == 0 {
				severity = "critical"
			}
			ids[deliveryRule(t, s, src, severity)] = true
		}
		check := func(action, word string) {
			t.Helper()
			if len(messages) != maxAlertRules/maxNoticeBatch {
				t.Fatalf("delivered %d batches", len(messages))
			}
			var combined strings.Builder
			for len(messages) > 0 {
				text := <-messages
				if !strings.Contains(text, "合并 10 条 · 严重 5 · 警告 5") || strings.Count(text, word) != 10 || strings.Contains(text, "private-") || strings.Contains(text, "fixture") || len(text) > 4096 {
					t.Fatal("missing severity, oversized message or unsafe notification")
				}
				combined.WriteString(text)
			}
			for id := range ids {
				if strings.Count(combined.String(), id) != 1 {
					t.Fatal("missing or duplicate rule ID")
				}
			}
			events := deliveryLog(s)
			for _, e := range events[:maxAlertRules] {
				if !ids[e.RuleID] || e.Delivery != "sent" || e.Action != action || e.Attempts != 1 || e.BatchSize != maxNoticeBatch || e.owner != nil {
					t.Fatal("missing individual delivery status")
				}
			}
		}
		deliverySample(s, src, 80)
		check("firing", "告警触发")
		time.Sleep(10 * time.Second)
		deliverySample(s, src, 5)
		if q := noticeStats(t, s); q.Sent != 2*maxAlertRules {
			t.Fatalf("notices counted as requests: %+v", q)
		}
		check("recovered", "告警恢复")
		time.Sleep(10 * time.Second)
		deliverySample(s, src, 80)
		if len(messages) != 0 {
			t.Fatal("quota not shared by grouped deliveries")
		}
		for _, e := range deliveryLog(s)[:maxAlertRules] {
			if e.Delivery != "pending" || e.Attempts != 0 || e.RetryAt == nil {
				t.Fatal("local limit lost pending batch")
			}
		}
		time.Sleep(40 * time.Second)
		synctest.Wait()
		check("firing", "告警触发")
	})
}

func TestAlertDeliveryBatchRevalidatesMembers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		messages := make(chan string, 10)
		s, src := deliveryFixture(t, func(req *http.Request) (*http.Response, error) {
			var payload struct{ Text struct{ Content string } }
			if json.NewDecoder(req.Body).Decode(&payload) != nil {
				return mockResponse(400, "")
			}
			messages <- payload.Text.Content
			if len(messages) == 1 {
				return mockResponse(503, "")
			}
			return mockResponse(200, `{"errcode":0}`)
		})
		defer s.stop()
		muted := deliveryRule(t, s, src, "critical")
		paused := deliveryRule(t, s, src, "warning")
		active := deliveryRule(t, s, src, "warning")
		deliverySample(s, src, 80)
		if len(messages) != 1 {
			t.Fatal("initial burst not grouped")
		}
		time.Sleep(time.Second)
		for id, action := range map[string]string{muted: "mute", paused: "pause"} {
			s.mu.Lock()
			_, err := s.update(id, action, alertInput{}, 15)
			s.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if len(messages) != 2 {
			t.Fatal("unexpected number of HTTP attempts")
		}
		first, second := <-messages, <-messages
		if !strings.Contains(first, muted) || !strings.Contains(first, paused) || !strings.Contains(first, active) ||
			strings.Contains(second, muted) || strings.Contains(second, paused) || !strings.Contains(second, active) {
			t.Fatal("outdated batch members were not excluded")
		}
		receipts := map[string]string{muted: "muted", paused: "interrupted", active: "sent"}
		for _, e := range deliveryLog(s) {
			if e.Action != "firing" {
				continue
			}
			if e.Delivery != receipts[e.RuleID] || e.RetryAt != nil || e.RuleID == active && (e.Attempts != 2 || e.BatchSize != 1) {
				t.Fatal("stale group result")
			}
			delete(receipts, e.RuleID)
		}
		if len(receipts) != 0 {
			t.Fatal("missing receipts")
		}
	})
}

func TestAlertDeliveryBatchBoundaries(t *testing.T) {
	now := time.Now()
	first := alertEvent{Action: "firing", At: now, owner: &alertRuntime{Source: "fixture-1"}}
	b := noticeBatch{first}
	second := first
	second.owner = &alertRuntime{Source: "fixture-1"}
	if !b.accepts(&second) {
		t.Fatal("same sample split")
	}
	second.owner.Source = "fixture-2"
	if b.accepts(&second) {
		t.Fatal("mixed sources")
	}
	second.owner.Source = "fixture-1"
	second.At = now.Add(alertPeriod)
	if b.accepts(&second) {
		t.Fatal("mixed sampling cycles")
	}
	second.At = now
	for _, action := range []string{"recovered", "reminder"} {
		second.Action = action
		if b.accepts(&second) {
			t.Fatal("mixed action types")
		}
	}
}
