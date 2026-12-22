package main

import (
	"context"
	"encoding/json"
	"math"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLiveRatesAndHistory(t *testing.T) {
	var s liveSampler
	start := time.Now()
	add := func(sec int, total uint64, epoch string) *liveReport {
		r := newLiveSnapshot()
		r.At = start.Add(time.Duration(sec) * time.Second)
		r.Counters["qps"] = total
		r.Epoch = epoch
		r.Values["invalid"] = math.NaN()
		r.Sessions = append(r.Sessions, liveSession{ID: "8", SQL: "SELECT ?"})
		return s.record(r)
	}
	base := uint64(1 << 60)
	first := add(0, base, "first")
	if _, ok := first.Values["qps"]; ok {
		t.Fatal("first sample has a rate")
	}
	if got := add(4, base+6, "first").Values["qps"]; got != 1.5 {
		t.Fatal(got)
	}
	for _, r := range []*liveReport{add(7, 5, "first"), add(10, 20, "second"), add(100, 30, "second")} {
		if _, ok := r.Values["qps"]; ok {
			t.Fatal("should reset baseline")
		}
	}
	for i := 1; i <= 500; i++ {
		add(100+2*i, 100+uint64(i), "second")
	}
	if len(s.history) != 451 || !s.history[0].At.Equal(start.Add(200*time.Second)) || !first.History[0].At.Equal(start) {
		t.Fatal("history retention or prior report was mutated")
	}
	raw, err := json.Marshal(s.history)
	if err != nil || strings.Contains(string(raw), "SELECT") || len(s.previous.Sessions) != 0 {
		t.Fatal("non-numeric history")
	}
}

func TestLiveConcurrentSample(t *testing.T) {
	var s liveSampler
	var calls atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 12 {
		wg.Go(func() {
			<-start
			r, err := s.load(t.Context(), func(context.Context) liveSnapshot {
				calls.Add(1)
				time.Sleep(10 * time.Millisecond)
				return newLiveSnapshot()
			})
			if err != nil || len(r.History) != 1 {
				t.Error("missing shared result")
			}
		})
	}
	close(start)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatal("overlapping collection", calls.Load())
	}
}

func TestLiveHTTP(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	api := handler(h)
	call := func(method, path, body string, want int) string {
		t.Helper()
		req := httptest.NewRequest(method, "http://localhost:7788/api/"+path, strings.NewReader(body))
		req.Header.Set("X-DataDeck", "1")
		w := httptest.NewRecorder()
		api.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s status %d", path, w.Code)
		}
		return w.Body.String()
	}
	call("GET", "live/missing", "", 404)
	call("POST", "query", `{"source":"shop_demo","text":"SELECT 'private-value'"}`, 200)
	call("POST", "query", `{"source":"shop_demo","text":"SELECT * FROM nowhere"}`, 400)
	done := h.get("shop_demo").workbench.begin("SELECT 'private-value'")
	defer done(false)
	data := call("GET", "live/shop_demo", "", 200)
	var report liveReport
	if json.Unmarshal([]byte(data), &report) != nil || strings.Contains(data, "private-value") || strings.Contains(data, "nowhere") ||
		len(report.Sessions) != 1 || len(report.Slow) != 1 || report.Slow[0].Calls != 2 || report.Values["failed"] != 1 || report.Values["completed"] != 2 || report.Values["active"] != 1 {
		t.Fatal("request diagnostics or privacy failure")
	}
	var other liveReport
	if json.Unmarshal([]byte(call("GET", "live/ops_demo", "", 200)), &other) != nil || len(other.Slow) != 0 || other.Values["completed"] != 0 {
		t.Fatal("source isolation")
	}
}

func TestLiveRedisMetrics(t *testing.T) {
	r := newLiveSnapshot()
	redisLiveStats("connected_clients:3\nmaxclients:100\nblocked_clients:1\nused_memory:88\nkeyspace_hits:75\nkeyspace_misses:25\nrun_id:private\ntotal_commands_processed:345\ncmdstat_get:calls=5,usec=2500\ncmdstat_info:calls=12,usec=1000\n", &r)
	redisLiveSessions("id=33 name=private addr=private flags=N idle=10 cmd=get\nid=34 flags=b idle=2 cmd=blpop user=private\nid=35 cmd=client|list\n", &r)
	if len(r.Sessions) != 2 || r.Sessions[0].ID != "34" || r.Values["cacheHit"] != 75 || r.Counters["qps"] != 345 || len(r.Slow) != 1 || r.Slow[0].AvgMs != .5 {
		t.Fatal("redis aggregates")
	}
	buf, err := json.Marshal(r)
	if err != nil || strings.Contains(string(buf), "private") {
		t.Fatal("redis metadata leak")
	}
}
