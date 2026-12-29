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
				retained := s.book.findEvent(ev.ID) != nil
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
				receipt := s.book.findEvent(ev.ID)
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

func rapidMute(t *testing.T, s *alertService, id string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, action := range []string{"mute", "unmute"} {
		if _, err := s.update(id, action, alertInput{}, 15); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAlertDeliveryRapidUnmute(t *testing.T) {
	for _, action := range []string{"firing", "recovered"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				failAt := int32(1)
				if action == "recovered" {
					failAt = 2
				}
				s, src := deliveryFixture(t, func(*http.Request) (*http.Response, error) {
					if calls.Add(1) == failAt {
						return mockResponse(503, "")
					}
					return mockResponse(200, `{"errcode":0}`)
				})
				defer s.stop()
				src.Info.ProfileID = "test-profile"
				id := deliveryRule(t, s, src, "warning")
				deliverySample(s, src, 80)
				if action == "recovered" {
					time.Sleep(time.Second)
					deliverySample(s, src, 5)
				}
				before := deliveryLog(s)[0]
				if before.Action != action || before.RetryAt == nil {
					t.Fatal("missing deferred notice")
				}
				rapidMute(t, s, id)
				ev := deliveryLog(s)[0]
				if ev.ID != before.ID || ev.Delivery != "muted" || ev.Attempts != 1 || ev.RetryAt != nil || noticeStats(t, s).Pending != 0 {
					t.Fatal("mute did not cancel pending retries synchronously")
				}
				time.Sleep(6 * time.Second)
				synctest.Wait()
				if calls.Load() != failAt {
					t.Fatal("old notification retried after quick unmute")
				}
				if action == "firing" {
					s.mu.Lock()
					c, ok := s.book.Open[id]
					s.mu.Unlock()
					if !ok || !c.LastNotice.IsZero() {
						t.Fatal("first unsent alert retained a reminder deadline")
					}
					deliverySample(s, src, 80)
					if ev := deliveryLog(s)[0]; ev.ID == before.ID || ev.Action != "reminder" || ev.Delivery != "sent" || calls.Load() != failAt+1 {
						t.Fatal("fresh sample did not release alert")
					}
				}
			})
		})
	}
}

func TestAlertDeliveryMuteDuringRequest(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
		want string
	}{
		{"confirmed", 200, "sent"}, {"retryable", 503, "muted"}, {"unknown", 502, "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				gate := make(chan struct{})
				release := sync.OnceFunc(func() { close(gate) })
				s, src := deliveryFixture(t, func(*http.Request) (*http.Response, error) {
					if calls.Add(1) == 1 {
						<-gate
						return mockResponse(tc.code, `{"errcode":0}`)
					}
					return mockResponse(200, `{"errcode":0}`)
				})
				defer s.stop()
				defer release()
				id := deliveryRule(t, s, src, "warning")
				deliveryRule(t, s, src, "critical")
				deliverySample(s, src, 80)
				rapidMute(t, s, id)
				if noticeStats(t, s).InFlight != 2 {
					t.Fatal("lost in-flight request")
				}
				release()
				synctest.Wait()
				time.Sleep(6 * time.Second)
				synctest.Wait()
				wantCalls := int32(1)
				if tc.code == 503 {
					wantCalls++
				}
				if calls.Load() != wantCalls || noticeStats(t, s).Pending != 0 {
					t.Fatal("bad batch delivery count")
				}
				for _, ev := range deliveryLog(s) {
					if ev.RuleID == id {
						if ev.Delivery != tc.want || ev.Attempts != 1 || ev.RetryAt != nil || ev.Unknown != (tc.code == 502) {
							t.Fatal("lost or retried muted receipt")
						}
					} else if ev.Attempts != int(wantCalls) {
						t.Fatal("unrelated notice affected")
					}
				}
				if tc.code == 200 {
					deliverySample(s, src, 5)
					if calls.Load() != 2 || deliveryLog(s)[1].Delivery != "sent" || deliveryLog(s)[0].Delivery != "sent" {
						t.Fatal("lost recovery after confirmed success")
					}
				}
			})
		})
	}
}

func TestAlertDeliveryMuteSaveFailure(t *testing.T) {
	path := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		s, src := deliveryFixture(t, func(*http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				return mockResponse(503, "")
			}
			return mockResponse(200, `{"errcode":0}`)
		})
		defer s.stop()
		id := deliveryRule(t, s, src, "warning")
		deliverySample(s, src, 80)
		s.mu.Lock()
		s.path = path
		_, err := s.update(id, "mute", alertInput{}, 15)
		s.path = ""
		unchanged := !s.runs[id].lastNotice.IsZero() && s.book.Rules[0].MutedUntil == nil
		s.mu.Unlock()
		if err == nil || !unchanged || noticeStats(t, s).Retrying != 1 || deliveryLog(s)[0].RetryAt == nil {
			t.Fatal("uncommitted mute changed delivery")
		}
		time.Sleep(6 * time.Second)
		synctest.Wait()
		if calls.Load() != 2 || deliveryLog(s)[0].Delivery != "sent" {
			t.Fatal("uncommitted mute blocked retry")
		}
	})
}
