package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Four alternating samples produce exactly 300 local events at 75 rules.
// None of the samples recover the original critical rule (threshold 50).
func fillNoticeHistory(t *testing.T, s *alertService, src *source, n int, step time.Duration) {
	t.Helper()
	in := alertInput{alertConfig: testAlertRule().alertConfig, Enabled: true, Source: src.Info.ID}
	in.Notify, in.Recovery, in.ForSeconds, in.RepeatMinutes, in.Threshold = false, false, 0, 0, 100
	for range n {
		s.mu.Lock()
		_, err := s.update("", "create", in, 0)
		s.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range []float64{120, 80, 120, 80} {
		time.Sleep(step)
		deliverySample(s, src, v)
	}
}

func noticeStats(t *testing.T, s *alertService) noticeQueueStats {
	t.Helper()
	w := httptest.NewRecorder()
	s.list(w, nil)
	var response struct{ Queue noticeQueueStats }
	if json.Unmarshal(w.Body.Bytes(), &response) != nil || response.Queue.Capacity != maxQueuedNotices {
		t.Fatal("missing notice queue stats")
	}
	return response.Queue
}

func TestAlertDeliveryHistoryBoundary(t *testing.T) {
	for _, n := range []int{74, 75} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				s, src := deliveryFixture(t, func(*http.Request) (*http.Response, error) {
					calls.Add(1)
					return mockResponse(200, `{"errcode":0}`)
				})
				defer s.stop()
				src.Info.ProfileID = "fixture-profile"
				id := deliveryRule(t, s, src, "critical")
				for range 20 {
					if err := s.bot.Notify(t.Context(), fakeAlert()); err != nil {
						t.Fatal(err)
					}
				}
				deliverySample(s, src, 80)
				ev := deliveryLog(s)[0]
				if ev.RetryAt == nil || ev.RetryAt.Sub(time.Now()) != time.Minute {
					t.Fatal("expected a locally throttled trigger")
				}
				fillNoticeHistory(t, s, src, n, alertPeriod)
				s.mu.Lock()
				retained := s.findEvent(ev.ID) != nil
				s.mu.Unlock()
				if retained != (n == 74) || len(deliveryLog(s)) != min(1+4*n, maxAlertEvents) {
					t.Fatal("wrong history rollover boundary")
				}
				if q := noticeStats(t, s); q.Pending != 1 || q.Retrying != 1 || q.InFlight != 0 || q.Rejected != 0 || calls.Load() != 20 {
					t.Fatal("history rollover affected the deferred trigger")
				}
				time.Sleep(time.Until(*ev.RetryAt))
				synctest.Wait()
				s.mu.Lock()
				checkpoint := s.book.Open[id]
				receipt := s.findEvent(ev.ID)
				s.mu.Unlock()
				if calls.Load() != 21 || !checkpoint.Delivered || !checkpoint.LastNotice.Equal(time.Now()) ||
					!checkpoint.Since.Equal(ev.Since) || noticeStats(t, s).Pending != 0 {
					t.Fatal("single-shot alert or its receipt was lost")
				}
				if retained && (receipt == nil || receipt.Delivery != "sent" || receipt.Attempts != 1) || !retained && receipt != nil {
					t.Fatal("receipt did not respect existing history order")
				}
				time.Sleep(alertPeriod)
				deliverySample(s, src, 5)
				e := deliveryLog(s)[0]
				if calls.Load() != 22 || e.Delivery != "sent" || e.Action != "recovered" || e.RuleID != id || !e.Since.Equal(ev.Since) {
					t.Fatal("missing recovery following delayed receipt")
				}
			})
		})
	}
}

func TestAlertDeliveryInFlightRollover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		gate := make(chan struct{})
		release := sync.OnceFunc(func() { close(gate) })
		s, src := deliveryFixture(t, func(*http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				<-gate
				return mockResponse(503, "")
			}
			return mockResponse(200, `{"errcode":0}`)
		})
		defer s.stop()
		defer release()
		muted := deliveryRule(t, s, src, "warning")
		paused := deliveryRule(t, s, src, "warning")
		active := deliveryRule(t, s, src, "critical")
		deliverySample(s, src, 80)
		fillNoticeHistory(t, s, src, 75, time.Millisecond)
		if q := noticeStats(t, s); q.Pending != 3 || q.InFlight != 3 || q.Retrying != 0 || calls.Load() != 1 {
			t.Fatal("in-flight batch lost on history rollover")
		}
		release()
		synctest.Wait()
		if q := noticeStats(t, s); q.Pending != 3 || q.Retrying != 3 || q.InFlight != 0 {
			t.Fatal("evicted batch not queued for retry")
		}
		for id, action := range map[string]string{muted: "mute", paused: "pause"} {
			s.mu.Lock()
			_, err := s.update(id, action, alertInput{}, 15)
			s.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(6 * time.Second)
		synctest.Wait()
		s.mu.Lock()
		valid := s.runs[active].delivered.Equal(*s.runs[active].Since) && s.runs[muted].delivered.IsZero() && s.runs[muted].lastNotice.IsZero()
		s.mu.Unlock()
		if !valid || calls.Load() != 2 || noticeStats(t, s).Pending != 0 {
			t.Fatal("invalid retry or missing receipt")
		}
		deliverySample(s, src, 5)
		if calls.Load() != 3 || deliveryLog(s)[0].Delivery != "sent" || deliveryLog(s)[0].RuleID != active {
			t.Fatal("recovery was not sent to the active rule")
		}
	})
}

func TestAlertDeliveryQueueCapacityAndRestart(t *testing.T) {
	s, src, r := checkpointFixture(t, true)
	s.profileConnected(src, true)
	run := s.runs[r.ID]
	var first string
	for i := range maxQueuedNotices + 1 {
		e := r.event(run, time.Now(), "reminder")
		e.owner = run
		s.book.add(*e)
		if i == 0 {
			first = e.ID
		}
	}
	q := noticeStats(t, s)
	if q.Pending != maxQueuedNotices || q.Rejected != 1 || s.book.queue[0].ID != first || len(s.book.Events) != maxAlertEvents {
		t.Fatal("queue overflow displaced accepted notices or was not reported")
	}
	if e := s.book.Events[0]; e.Delivery != "failed" || e.Attempts != 0 || !strings.Contains(e.Error, "队列已满") {
		t.Fatal("missing rejection receipt")
	}
	path := filepath.Join(t.TempDir(), "alerts")
	if err := savePrivateJSON(path, s.book); err != nil {
		t.Fatal(err)
	}
	restarted, err := newAlertService(s.h, path)
	if err != nil {
		t.Fatal(err)
	}
	restarted.stop()
	if stats := restarted.queueStats(); stats.Pending != 0 || stats.Rejected != 0 || restarted.book.Events[1].Delivery != "interrupted" {
		t.Fatal("restored a process-local queue or lost restart receipts")
	}
}
