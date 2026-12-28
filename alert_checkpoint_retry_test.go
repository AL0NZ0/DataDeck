package main

import (
	"encoding/json"
	"os"
	"testing"
	"time"
)

func TestAlertCheckpointRetryCurrentHistory(t *testing.T) {
	for _, mode := range []string{"recovery", "disconnect", "receipt"} {
		t.Run(mode, func(t *testing.T) {
			s, src, rule := checkpointFixtureWithRepeat(t, mode != "receipt", 1)
			// The fixture has stopped its workers. Drive sampling, mocked
			// delivery and the existing scheduler deterministically.
			s.ctx = t.Context()
			s.profileConnected(src, true)
			s.next[src.Info.ID] = time.Now().Add(time.Hour)
			path := s.path
			broken := t.TempDir() // renaming the JSON file onto a directory fails
			sample := newLiveSnapshot()
			action, delivery := "recovered", "failed"
			switch mode {
			case "recovery":
				s.path = broken
				sample.Values["latency"] = 0
				s.apply(src, s.runs, sample)
			case "disconnect":
				action, delivery = "ended", "local"
				s.path = broken
				s.disconnect(src.Info.ID)
				if len(s.runs) != 0 {
					t.Fatal("disconnect did not remove the last rule")
				}
			case "receipt":
				action, delivery = "reminder", "sent"
				sample.Values["latency"] = 70
				s.apply(src, s.runs, sample)
				select {
				case <-s.deliveries:
				default:
					t.Fatal("missing reminder wakeup")
				}
				batch := s.nextDelivery(sample.At)
				if len(batch) != 1 {
					t.Fatal("expected a single pending reminder")
				}
				s.path = broken
				s.completeDelivery(batch, time.Now(), nil)
			}
			first := s.retrySave
			if first.IsZero() || s.issue == "" || s.book.Events[0].Action != action || s.book.Events[0].Delivery != delivery {
				t.Fatal("write failure was lost or changed the in-memory event")
			}
			if _, err := s.update(rule.ID, "pause", alertInput{}, 0); err == nil {
				t.Fatal("pause unexpectedly committed")
			}
			id := incidentID(rule.ID, s.book.Events[0].Since)
			if _, code, _ := s.handleIncident(id, "admin", &incidentEdit{Version: new(uint64), Status: "working"}); code != 503 {
				t.Fatal("incident edit unexpectedly committed")
			}
			if !s.retrySave.Equal(first) {
				t.Fatal("later failures postponed the retry")
			}
			s.schedule(first)
			second := first.Add(alertPeriod)
			if !s.retrySave.Equal(second) || s.issue == "" {
				t.Fatal("retry not rate limited")
			}
			s.path = path
			s.schedule(second.Add(-time.Second))
			if s.issue == "" {
				t.Fatal("premature retry")
			}
			s.schedule(second)
			if s.issue != "" || !s.retrySave.IsZero() || len(s.deliveries) != 0 || len(s.nextDelivery(second)) != 0 {
				t.Fatal("save retry failed or attempted to replay delivery")
			}
			raw, err := os.ReadFile(path)
			var book alertBook
			if err != nil || json.Unmarshal(raw, &book) != nil || len(book.Events) != 2 || len(book.Rules) != 1 ||
				book.Events[0].Action != action || book.Events[0].Delivery != delivery ||
				book.Rules[0].ResumeProfile != rule.ResumeProfile || len(book.Handling) != 0 {
				t.Fatal("retry persisted stale data or replayed a rejected edit")
			}
			if mode == "receipt" {
				if !book.Open[rule.ID].Delivered {
					t.Fatal("receipt not persisted")
				}
			} else if len(book.Open) != 0 {
				t.Fatal("stale open incident after storage recovery")
			}
		})
	}
}

func TestAlertCheckpointSuccessfulWriteCancelsRetry(t *testing.T) {
	s, _, rule := checkpointFixture(t, true)
	path := s.path
	s.path = t.TempDir()
	if _, err := s.update(rule.ID, "pause", alertInput{}, 0); err == nil || s.retrySave.IsZero() {
		t.Fatal("expected a write failure")
	}
	s.path = path
	if _, err := s.update(rule.ID, "mute", alertInput{}, 10); err != nil || !s.retrySave.IsZero() || s.issue != "" {
		t.Fatal("successful save did not clear the retry")
	}
	if s.book.Rules[0].ResumeProfile != rule.ResumeProfile || !s.book.Rules[0].muted(time.Now()) {
		t.Fatal("failed pause leaked into a later change")
	}
}
