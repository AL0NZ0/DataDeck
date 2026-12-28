package main

import (
	"encoding/json"
	"math"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPerformanceDeltas(t *testing.T) {
	now := time.Now()
	makeFrame := func(at time.Time, n uint64) liveSnapshot {
		s := newLiveSnapshot()
		s.At = at
		s.Uptime = n
		s.Epoch = "a"
		s.Values["deadlocks"] = float64(n)
		s.Counters["qps"] = n * 300
		s.Slow = []liveStatement{
			{key: "a", SQL: "SELECT ?", Calls: n, TotalMs: float64(n * 30)},
			{key: "b", SQL: "SELECT ?", Calls: n * 2, TotalMs: float64(n * 10)},
		}
		return s
	}
	before := makeFrame(now, 2)
	m := difference(before, makeFrame(now.Add(historyPeriod), 4))
	if m.Values["deadlockDelta"] != 2 || m.Values["qps"] != 2 || len(m.Costs) != 2 {
		t.Fatal("missing valid deltas")
	}
	for _, change := range []func(*liveSnapshot){
		func(s *liveSnapshot) { s.At = now.Add(3 * historyPeriod) },
		func(s *liveSnapshot) { s.Epoch = "b" },
		func(s *liveSnapshot) { s.Uptime = 0 },
		func(s *liveSnapshot) {
			s.Values["deadlocks"] = 0
			s.Counters["qps"] = 1
			s.Slow[0].TotalMs = 0
			s.Slow[1].Calls = 1
		},
	} {
		next := makeFrame(now.Add(historyPeriod), 3)
		change(&next)
		v := difference(before, next)
		if len(v.Costs) != 0 {
			t.Fatal("counted reset/evicted digest")
		}
		for _, key := range []string{"qps", "deadlockDelta"} {
			if _, ok := v.Values[key]; ok {
				t.Fatalf("invented %s", key)
			}
		}
	}
	next := makeFrame(now.Add(historyPeriod), 4)
	next.Slow[0].key = "other"
	if len(difference(before, next).Costs) != 1 {
		t.Fatal("merged unrelated digest with same label")
	}
}

func TestPerformanceHistory(t *testing.T) {
	s, err := newPerformance(&hub{}, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	now := time.Now().Truncate(time.Hour)
	put := func(key string, ago time.Duration, size float64) {
		at := now.Add(-ago)
		m := measurement{Since: at.Add(-historyPeriod), At: at, Values: map[string]float64{"latency": size, "capacity": size, "deadlockDelta": 2},
			Costs: []statementCost{{Shape: "SELECT ?", Calls: 1, MS: 3}, {Shape: "SELECT ?", Calls: 2, MS: 2}}}
		if err := s.insert(key, m); err != nil {
			t.Fatal(err)
		}
	}
	put("other", 0, 8000)
	put("x", 31*24*time.Hour, 6000)
	put("x", 48*time.Hour, 0)
	put("x", 24*time.Hour, 24)
	put("x", 5*time.Minute, 70)
	put("x", time.Minute, 50)
	put("x", 0, 48)
	if err := s.expire(now); err != nil {
		t.Fatal(err)
	}
	var count int
	if s.db.QueryRow("SELECT COUNT(*) FROM samples").Scan(&count) != nil || count != 6 {
		t.Fatal("retention or isolation failed")
	}
	day, err := s.report(t.Context(), "x", now, 24*time.Hour, 30*time.Minute)
	if err != nil || day.Samples != 4 || len(day.Points) != 3 || day.Valid != 4 || day.Points[1].Values["latency"] != 60 || day.Points[1].Peaks["latency"] != 70 {
		t.Fatal("bucket aggregation failed")
	}
	if day.Deadlocks == nil || *day.Deadlocks != 6 || len(day.Top) != 1 || day.Top[0].Calls != 9 || day.Top[0].MS != 15 {
		t.Fatal("interval double count or crossed start boundary")
	}
	weekly, err := s.report(t.Context(), "x", now, 7*24*time.Hour, 30*time.Minute)
	if err != nil || weekly.Samples != 5 || weekly.Capacity.Hours != 4 {
		t.Fatal("invalid forecast sample count")
	}
	f := project([]sizeAt{{now.Add(-48 * time.Hour), 8}, {now.Add(-24 * time.Hour), 18}, {now, 28}})
	if f.Daily == nil || math.Abs(*f.Daily-10) > 1e-8 || *f.In30Days != 328 {
		t.Fatal("incorrect daily slope")
	}
	sparse := project([]sizeAt{{now.Add(-48 * time.Hour), 8}, {now, 28}})
	if sparse.Daily != nil {
		t.Fatal("forecast with two points")
	}
}

func TestPerformancePersistence(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	path := filepath.Join(t.TempDir(), "history ? #.sqlite")
	src := h.get("shop_demo")
	key := historyKey(src)
	s, err := newPerformance(h, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.configure(src, true); err != nil {
		t.Fatal(err)
	}
	s.stop()
	h.performance, err = newPerformance(h, path)
	if err != nil {
		t.Fatal(err)
	}
	s = h.performance
	s.tick(time.Now())
	deadline := time.Now().Add(4 * time.Second)
	for {
		s.mu.Lock()
		active := s.enabled[key]
		done := !s.tracker(src.Info.ID).last.IsZero()
		s.mu.Unlock()
		if !active || time.Now().After(deadline) {
			t.Fatal("startup sampler failed")
		}
		if done {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err = s.configure(src, false); err != nil {
		t.Fatal(err)
	}
	result, err := s.report(t.Context(), key, time.Now(), 24*time.Hour, historyPeriod)
	if err != nil || result.Samples != 1 || result.Capacity == nil || result.Capacity.Latest <= 0 {
		t.Fatal("background record missing")
	}
	if st, err := os.Stat(path); err != nil || st.Mode().Perm() != 0600 {
		t.Fatal("unsafe history permissions")
	}
	if historyKey(h.get("ops_demo")) == key {
		t.Fatal("different connections share history")
	}
	router := handler(h)
	for _, test := range []struct {
		path string
		want int
	}{
		{"shop_demo?range=30d", 200}, {"shop_demo?range=all", 400}, {"absent", 404}, {"shop_demo/transactions", 400},
	} {
		req := httptest.NewRequest("GET", "http://127.0.0.1:7788/api/performance/"+test.path, nil)
		req.Header.Set("X-DataDeck", "1")
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		if out.Code != test.want {
			t.Fatalf("%s status %d", test.path, out.Code)
		}
	}
}

func TestExplainReadOnly(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	src := h.get("shop_demo")
	for _, stmt := range []string{"-- comment\nDELETE FROM orders", "/*! DROP TABLE orders */ SELECT 1", "UPDATE orders SET id=0", "EXPLAIN ANALYZE SELECT 1", "SELECT 1; DELETE FROM orders", "WITH x AS (DELETE FROM orders RETURNING *) SELECT * FROM x", "SELECT * FROM orders FOR UPDATE", "SELECT pg_sleep(2)", "SELECT 1 INTO tmp", "SELECT * FROM orders LOCK IN SHARE MODE"} {
		if _, err := explainQuery(t.Context(), src, stmt); err != unsafePlan {
			t.Fatal("statement did not fail validation")
		}
	}
	nodes, err := explainQuery(t.Context(), src, "-- 查询订单\n/* fixture */ SELECT * FROM orders WHERE id=12345678;")
	if err != nil || len(nodes) == 0 || nodes[0].Operation != "SEARCH" {
		t.Fatal("expected a key lookup")
	}
	raw, _ := json.Marshal(nodes)
	if strings.Contains(string(raw), "12345678") {
		t.Fatal("literal in plan")
	}
	mysql := mysqlPlan(map[string]string{"type": "ALL", "rows": "25", "extra": "Using filesort; Using temporary"})
	if mysql.Rows == nil || *mysql.Rows != 25 || len(mysql.Notes) != 3 {
		t.Fatal("missing MySQL scan warning")
	}
	var tree pgPlan
	if json.Unmarshal([]byte(`{"Node Type":"Sort","Plans":[{"Node Type":"Seq Scan","Filter":"private","Plan Rows":5}]}`), &tree) != nil {
		t.Fatal("fixture")
	}
	nodes = nil
	if tree.flatten(&nodes, 0) != nil || len(nodes) != 2 || nodes[1].Depth != 1 || len(nodes[1].Notes) == 0 {
		t.Fatal("invalid PostgreSQL tree")
	}
	raw, _ = json.Marshal(nodes)
	if strings.Contains(string(raw), "private") {
		t.Fatal("predicate leaked")
	}
}
