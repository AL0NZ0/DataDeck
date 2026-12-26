package main

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRabbitScopeSamples(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodGet || r.URL.Query().Get("columns") == "" {
			t.Errorf("expected single-queue counter request")
		}
		switch r.URL.EscapedPath() {
		case "/api/queues/%2F/jobs%2Fretry%20+":
			rabbitWriteJSON(w, 200, map[string]any{"vhost": "/", "name": "jobs/retry +", "consumers": 0, "messages_ready": 7, "messages_unacknowledged": 2})
		case "/api/queues/team%2Fops/jobs%2Fretry%20+":
			rabbitWriteJSON(w, 200, map[string]any{"vhost": "team/ops", "name": "jobs/retry +", "consumers": -1, "messages_ready": 0, "messages": 12})
		default:
			t.Error("unexpected queue target")
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	src := rabbitNewTestSource(t, srv.URL)
	a := alertScope{VHost: "/", Queue: "jobs/retry +"}
	b := alertScope{VHost: "team/ops", Queue: a.Queue}
	got := rabbitScopeSamples(t.Context(), src, []alertScope{a, b, a})
	if requests.Load() != 2 || len(got) != 2 {
		t.Fatalf("wanted a single request per target, got %d for %d scopes", requests.Load(), len(got))
	}
	if got[a].Issue != "" || !reflect.DeepEqual(got[a].Values, map[string]float64{"queueReady": 7, "queueUnacked": 2, "queueConsumers": 0, "queueDeadLetters": 9}) {
		t.Fatalf("bad counters %+v", got[a])
	}
	if got[b].Issue == "" || !reflect.DeepEqual(got[b].Values, map[string]float64{"queueReady": 0}) {
		t.Fatalf("missing metrics should not be zero %+v", got[b])
	}
}

func TestRabbitScopeMissing(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   map[string]any
	}{
		{"wrong vhost", 200, map[string]any{"vhost": "other", "name": "q", "consumers": 0}},
		{"wrong queue", 200, map[string]any{"vhost": "/", "name": "other", "consumers": 0}},
		{"offline", 200, map[string]any{"vhost": "/", "name": "q", "state": "down", "consumers": 0}},
		{"no access", 403, nil},
		{"deleted", 404, nil},
		{"timeout", 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.status == 0 {
					<-r.Context().Done()
					return
				}
				if tc.status != 200 {
					http.Error(w, "private-error", tc.status)
					return
				}
				rabbitWriteJSON(w, 200, tc.body)
			}))
			defer srv.Close()
			src := rabbitNewTestSource(t, srv.URL)
			ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
			defer cancel()
			r := rabbitQueueReading(ctx, src.rabbit, alertScope{VHost: "/", Queue: "q"})
			if len(r.Values) != 0 || r.Issue == "" || strings.Contains(r.Issue, "private-error") {
				t.Fatalf("invalid sample %+v", r)
			}
		})
	}
}

func TestRabbitDeadLettersOverflow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rabbitWriteJSON(w, 200, map[string]any{"vhost": "/", "name": "q", "consumers": 2, "messages_ready": math.MaxInt64, "messages_unacknowledged": 1})
	}))
	defer srv.Close()
	src := rabbitNewTestSource(t, srv.URL)
	r := rabbitQueueReading(t.Context(), src.rabbit, alertScope{VHost: "/", Queue: "q"})
	if _, ok := r.Values["queueDeadLetters"]; ok || r.Issue == "" || r.Values["queueConsumers"] != 2 {
		t.Fatalf("invalid overflow handling %+v", r)
	}
}
