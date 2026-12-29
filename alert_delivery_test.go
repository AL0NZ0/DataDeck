package main

import (
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Use the production worker with a virtual clock and an in-memory transport.
// No user profiles, DingTalk environment variables or real endpoints.
func deliveryFixture(t *testing.T, transport alertMock) (*alertService, *source) {
	t.Helper()
	src := &source{Info: info{ID: "fixture", Name: "private-source", Kind: "sqlite"}}
	bot := &dingTalkNotifier{now: time.Now, client: http.Client{Timeout: time.Second, Transport: transport}}
	h := &hub{sources: []*source{src}, jobs: &syncService{notifier: bot}}
	s, err := newAlertService(h, "")
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.next[src.Info.ID] = time.Now().Add(time.Hour)
	s.mu.Unlock()
	return s, src
}

func deliveryRule(t *testing.T, s *alertService, src *source, severity string) string {
	t.Helper()
	in := alertInput{alertConfig: testAlertRule().alertConfig, Enabled: true, Source: src.Info.ID}
	in.ForSeconds, in.RepeatMinutes, in.Severity = 0, 0, severity
	s.mu.Lock()
	id, err := s.update("", "create", in, 0)
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func deliverySample(s *alertService, src *source, v float64) {
	runs := map[string]*alertRuntime{}
	s.mu.Lock()
	for id, run := range s.runs {
		if run.Source == src.Info.ID {
			runs[id] = run
		}
	}
	s.mu.Unlock()
	sample := newLiveSnapshot()
	sample.Values["latency"] = v
	s.apply(src, runs, sample)
	synctest.Wait()
}

func deliveryLog(s *alertService) []alertEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.book.Events)
}

func TestAlertDeliveryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		s, src := deliveryFixture(t, func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			return mockResponse(200, `{"errcode":0}`)
		})
		defer s.stop()
		deliveryRule(t, s, src, "warning")
		for range 20 {
			if err := s.bot.Notify(t.Context(), fakeAlert()); err != nil {
				t.Fatal(err)
			}
		}
		deliverySample(s, src, 80)
		e := deliveryLog(s)[0]
		if calls.Load() != 20 || e.Delivery != "pending" || e.RetryAt == nil || e.RetryAt.Sub(time.Now()) != time.Minute || e.Attempts != 0 {
			t.Fatal("local limit consumed a send attempt")
		}
		time.Sleep(59 * time.Second)
		deliverySample(s, src, 80)
		if q := noticeStats(t, s); q.OldestSeconds != 59 || q.Sent+q.Failed+q.Unknown != 0 || q.LastSent != nil {
			t.Fatalf("stats before delivery: %+v", q)
		}
		if calls.Load() != 20 || len(deliveryLog(s)) != 1 {
			t.Fatal("duplicate event or early retry")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		e = deliveryLog(s)[0]
		if calls.Load() != 21 || e.Delivery != "sent" || e.RetryAt != nil || e.Attempts != 1 || e.Error != "" {
			t.Fatal("single-shot alert lost after local throttling")
		}
		time.Sleep(10 * time.Second)
		deliverySample(s, src, 5)
		if q := noticeStats(t, s); q.OldestSeconds != 0 || q.Sent != 2 || q.Failed+q.Unknown != 0 || q.LastSent == nil || !q.LastSent.Equal(time.Now()) {
			t.Fatalf("stats after recovery: %+v", q)
		}
		if calls.Load() != 22 || deliveryLog(s)[0].Delivery != "sent" || deliveryLog(s)[0].Action != "recovered" {
			t.Fatal("recovery lost after a delayed trigger")
		}
	})
}

func TestAlertDeliveryRetryLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls []time.Time
		s, src := deliveryFixture(t, func(*http.Request) (*http.Response, error) {
			calls = append(calls, time.Now())
			if len(calls) == 1 {
				resp, _ := mockResponse(429, "")
				resp.Header.Set("Retry-After", "12")
				return resp, nil
			}
			return mockResponse(503, "")
		})
		defer s.stop()
		deliveryRule(t, s, src, "critical")
		deliverySample(s, src, 80)
		if e := deliveryLog(s)[0]; e.Delivery != "pending" || e.Attempts != 1 || e.RetryAt == nil || e.RetryAt.Sub(time.Now()) != 12*time.Second {
			t.Fatal("Retry-After ignored")
		}
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if q := noticeStats(t, s); q.Failed != 1 || q.Unknown != 0 || q.Sent != 0 {
			t.Fatalf("retries counted separately: %+v", q)
		}
		if len(calls) != 3 || calls[1].Sub(calls[0]) != 12*time.Second || calls[2].Sub(calls[1]) != 20*time.Second {
			t.Fatal("retry budget or backoff changed")
		}
		if e := deliveryLog(s)[0]; e.Delivery != "failed" || e.Attempts != 3 || e.RetryAt != nil || e.Unknown {
			t.Fatal("bad terminal failure receipt")
		}
		deliverySample(s, src, 5)
		if len(calls) != 3 || deliveryLog(s)[0].Delivery != "suppressed" {
			t.Fatal("orphan recovery delivered")
		}
	})
}

func TestAlertDeliveryClassification(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		unknown bool
	}{
		{"timeout", 0, "", true},
		{"gateway", 502, "", true},
		{"malformed", 200, "private-body", true},
		{"permanent", 403, "", false},
		{"rejected", 200, `{"errcode":42,"errmsg":"private-error"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				s, src := deliveryFixture(t, func(req *http.Request) (*http.Response, error) {
					calls.Add(1)
					if tc.status == 0 {
						return nil, errors.New("private " + req.URL.String())
					}
					return mockResponse(tc.status, tc.body)
				})
				defer s.stop()
				deliveryRule(t, s, src, "warning")
				deliverySample(s, src, 80)
				time.Sleep(6 * time.Minute)
				synctest.Wait()
				e := deliveryLog(s)[0]
				if q := noticeStats(t, s); q.Failed+q.Unknown != 1 || (q.Unknown == 1) != tc.unknown {
					t.Fatalf("misclassified: %+v", q)
				}
				if calls.Load() != 1 || e.Delivery != "failed" || e.RetryAt != nil || e.Unknown != tc.unknown || e.Attempts != 1 || strings.Contains(e.Error, "private") || strings.Contains(e.Error, "access_token") {
					t.Fatal("unexpected retry or unsafe delivery result")
				}
			})
		})
	}
}

func TestAlertDeliveryInvalidation(t *testing.T) {
	for _, tc := range []struct{ action, want string }{
		{"pause", "interrupted"}, {"delete", "interrupted"}, {"mute", "muted"}, {"recovery", "suppressed"}, {"disconnect", "interrupted"},
	} {
		t.Run(tc.action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				s, src := deliveryFixture(t, func(*http.Request) (*http.Response, error) {
					calls.Add(1)
					return nil, &net.OpError{Op: "dial", Err: errors.New("private-host")}
				})
				defer s.stop()
				id := deliveryRule(t, s, src, "warning")
				deliverySample(s, src, 80)
				if e := deliveryLog(s)[0]; e.Delivery != "pending" || e.RetryAt == nil || e.RetryAt.Sub(time.Now()) != 5*time.Second {
					t.Fatal("dial failure not scheduled")
				}
				time.Sleep(time.Second)
				switch tc.action {
				case "disconnect":
					s.disconnect(src.Info.ID)
				case "recovery":
					deliverySample(s, src, 5)
				default:
					s.mu.Lock()
					_, err := s.update(id, tc.action, alertInput{}, 15)
					s.mu.Unlock()
					if err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(time.Minute)
				synctest.Wait()
				e := deliveryLog(s)[len(deliveryLog(s))-1]
				if calls.Load() != 1 || e.Delivery != tc.want || e.RetryAt != nil || e.owner != nil {
					t.Fatalf("stale delivery: %s, requests=%d", e.Delivery, calls.Load())
				}
			})
		})
	}
}

func TestAlertDeliveryRecoverySuperseded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var messages []string
		s, src := deliveryFixture(t, func(r *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(r.Body)
			messages = append(messages, string(body))
			if len(messages) == 2 {
				return mockResponse(429, "")
			}
			return mockResponse(200, `{"errcode":0}`)
		})
		defer s.stop()
		deliveryRule(t, s, src, "warning")
		deliverySample(s, src, 80)
		time.Sleep(time.Second)
		deliverySample(s, src, 5)
		time.Sleep(time.Second)
		deliverySample(s, src, 80)
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(messages) != 3 || !strings.Contains(messages[1], "恢复") || !strings.Contains(messages[2], "触发") || deliveryLog(s)[1].Delivery != "suppressed" {
			t.Fatal("sent a stale recovery after a new trigger")
		}
	})
}
