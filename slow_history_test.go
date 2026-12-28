package main

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSlowFingerprint(t *testing.T) {
	// A truncated or sensitive shape cannot stand in for a digest.
	a, b := slowFingerprint("17/-34281999"), slowFingerprint("18/-34281999")
	if a == "" || a != b || a == slowFingerprint("-34281999") || a == slowFingerprint("17/34281999") {
		t.Fatal("incorrect fingerprint grouping")
	}
	for _, absent := range []string{"", "17/", "17/0", "0"} {
		if slowFingerprint(absent) != "" {
			t.Fatal("assigned a fingerprint to an unknown digest")
		}
	}
	before := newLiveSnapshot()
	after := newLiveSnapshot()
	after.At = before.At.Add(historyPeriod)
	for i, id := range []string{"17/-34281999", "18/-34281999", "18/34281999"} {
		raw := fmt.Sprintf("SELECT token FROM assets WHERE id=%d AND label='fixture-private'", i+12345678)
		row := liveStatement{SQL: liveSQL("postgres", raw), key: id, Calls: 10, TotalMs: 200}
		before.Slow = append(before.Slow, row)
		row.Calls++
		row.TotalMs += 30
		after.Slow = append(after.Slow, row)
	}
	m := difference(before, after)
	if len(m.Costs) != 3 {
		t.Fatal("database counters were combined before calculating deltas")
	}
	for _, c := range m.Costs {
		if c.Shape != "SELECT" || c.Fingerprint == "" || c.Calls != 1 || c.MS != 30 {
			t.Fatal("bad digest or delta")
		}
	}
	raw, err := json.Marshal(m)
	if err != nil || strings.Contains(string(raw), "fixture-private") || strings.Contains(string(raw), "34281999") || strings.Contains(string(raw), "12345678") {
		t.Fatal("raw database identity, literal or value in persisted sample")
	}
}

func TestSlowReport(t *testing.T) {
	s, err := newPerformance(&hub{}, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	now := time.Now().Truncate(time.Second)
	id, other := slowFingerprint("1/123"), slowFingerprint("1/456")
	cost := func(hash string, calls uint64, ms float64) statementCost {
		return statementCost{Shape: "SELECT", Fingerprint: hash, Calls: calls, MS: ms}
	}
	put := func(key string, ago time.Duration, costs ...statementCost) {
		t.Helper()
		at := now.Add(-ago)
		if err := s.insert(key, measurement{At: at, Since: at.Add(-historyPeriod), Costs: costs}); err != nil {
			t.Fatal(err)
		}
	}
	put("a", 31*24*time.Hour, cost(id, 1, 7000))
	put("b", 0, cost(id, 1, 8000))
	put("a", 24*time.Hour, cost(id, 1, 9000))    // delta crosses the window start
	put("a", 2*historyPeriod, cost("", 1, 4000)) // old JSON
	put("a", historyPeriod, cost(id, 1, 120), cost(id, 2, 60), cost(other, 1, 65))
	put("a", 0, cost(id, 1, 20), cost(other, 1, 45))
	get := func(order string, minMS float64) slowReport {
		t.Helper()
		r, err := s.slowReport(t.Context(), "a", now, slowFilter{window: 24 * time.Hour, sort: order, minMS: minMS})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := get("total", 0)
	if r.Samples != 4 || r.Intervals != 2 || r.Matched != 2 || r.Unkeyed != 1 || len(r.Rows) != 2 || !r.Latest.Equal(now) {
		t.Fatal("wrong window, history compatibility or isolation")
	}
	v := r.Rows[0]
	if v.Fingerprint != id || v.Intervals != 2 || v.Calls != 4 || v.MS != 200 || v.PeakMS != 60 || !v.Last.Equal(now) {
		t.Fatal("counter delta, weighted interval mean or peak incorrect")
	}
	for by, want := range map[string]string{"avg": other, "calls": id, "peak": other} {
		if get(by, 0).Rows[0].Fingerprint != want {
			t.Fatalf("incorrect %s ranking", by)
		}
	}
	if filtered := get("avg", 55); filtered.Matched != 1 || filtered.Rows[0].Fingerprint != other {
		t.Fatal("average threshold must include the boundary")
	}
	if err := s.expire(now); err != nil {
		t.Fatal(err)
	}
	var n int
	if s.db.QueryRow("SELECT COUNT(*) FROM samples WHERE source='a'").Scan(&n) != nil || n != 4 {
		t.Fatal("retention did not cover new data")
	}
	if _, err := s.slowReport(t.Context(), "a", now, slowFilter{window: time.Hour}); err != nil {
		t.Fatal(err)
	}
}

func TestSlowRankingLimit(t *testing.T) {
	s, err := newPerformance(&hub{}, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	now := time.Now().Truncate(time.Second)
	for i := 0; i < 120; i++ {
		at := now.Add(-time.Duration(i) * historyPeriod)
		c := statementCost{Shape: "SELECT ?", Fingerprint: slowFingerprint(fmt.Sprint(i + 1)), Calls: uint64(120 - i), MS: float64(120-i) * 1000}
		if i == 119 {
			c.MS = 10000 // Highest mean, but outside the first 100 by total time.
		}
		if err := s.insert("x", measurement{Since: at.Add(-historyPeriod), At: at, Costs: []statementCost{c}}); err != nil {
			t.Fatal(err)
		}
	}
	for order, want := range map[string]string{"total": "1", "avg": "120"} {
		r, err := s.slowReport(t.Context(), "x", now, slowFilter{window: 24 * time.Hour, sort: order})
		if err != nil || r.Matched != 120 || len(r.Rows) != 100 || r.Rows[0].Fingerprint != slowFingerprint(want) {
			t.Fatal("ranking was truncated before sorting")
		}
	}
	for _, mode := range []bool{false, true} {
		for threshold, want := range map[float64]int{1000: 120, 1001: 1, 10001: 0} {
			r, err := s.slowReport(t.Context(), "x", now, slowFilter{window: 24 * time.Hour, minMS: threshold, summary: mode})
			if err != nil || r.Matched != want || (want > 0 && r.worstAvgMS != 10000) || (want == 0 && r.worstAvgMS != 0) {
				t.Fatalf("incorrect count or worst average for threshold %g (summary=%t)", threshold, mode)
			}
			if (mode && len(r.Rows) != 0) || (!mode && len(r.Rows) != min(100, want)) {
				t.Fatal("summary materialized rows or ranking was truncated before filtering")
			}
		}
	}
}

func TestSlowHistoryAccess(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	// Synthetic metadata only. A nil database handle ensures that reporting
	// never contacts a source and never enables sampling.
	src := &source{Info: info{Kind: "postgres", ID: "perf_fixture", Name: "fixture", Demo: true}}
	h.sources = append(h.sources, src)
	h.performance, err = newPerformance(h, "")
	if err != nil {
		t.Fatal(err)
	}
	pwd := rand.Text()
	h.team, err = newTeam(filepath.Join(t.TempDir(), "team.sqlite"), pwd, true)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	const path = "/api/performance/perf_fixture/slow"
	const summary = path + "?range=24h&minMs=1000&summary=1"
	testMember{}.request(t, app, "GET", path, nil, 401)
	testMember{}.request(t, app, "GET", summary, nil, 401)
	admin := teamSignIn(t, app, "admin", pwd)
	for _, role := range []string{"observer", "analyst"} {
		secret := rand.Text()
		input := teamEdit{Name: "test_" + role, Role: role, Password: secret, Grants: []string{grantKey(src)}}
		admin.request(t, app, "POST", "/api/team/users", input, 200)
		member := teamSignIn(t, app, input.Name, secret)
		member.request(t, app, "GET", path, nil, 403)
		member.request(t, app, "GET", summary, nil, 403)
		member.request(t, app, "POST", "/api/performance/perf_fixture/plan", map[string]string{"sql": "SELECT 1"}, 403)
	}
	for _, q := range []string{"?range=all", "?sort=raw", "?minMs=-1", "?minMs=NaN", "?minMs=Inf", "?summary=other"} {
		admin.request(t, app, "GET", path+q, nil, 400)
	}
	admin.request(t, app, "GET", "/api/performance/shop_demo/slow", nil, 400)
	admin.request(t, app, "GET", "/api/performance/absent/slow", nil, 404)
	for _, q := range []string{"", "?range=24h&minMs=0", "?range=7d&sort=peak", "?range=30d&sort=avg"} {
		result := admin.request(t, app, "GET", path+q, nil, 200)
		var report slowReport
		if json.Unmarshal(result.Body.Bytes(), &report) != nil || report.Enabled || report.Samples != 0 || report.Rows == nil {
			t.Fatal("empty report unexpectedly triggered collection")
		}
	}
	// Two fingerprints can share the same masked shape. Their combined 29.9 ms
	// mean must not hide the 2 s query from the overview.
	now := time.Now().Truncate(time.Second)
	key := historyKey(src)
	at := now.Add(-historyPeriod)
	if err := h.performance.insert(key, measurement{Since: at.Add(-historyPeriod), At: at, Costs: []statementCost{{Shape: "OTHER", Calls: 1, MS: 5000}}}); err != nil {
		t.Fatal(err)
	}
	checkSummary := func(want slowSummary) {
		t.Helper()
		data := admin.request(t, app, "GET", summary, nil, 200).Body.Bytes()
		var got slowSummary
		var fields map[string]json.RawMessage
		if json.Unmarshal(data, &got) != nil || got != want || json.Unmarshal(data, &fields) != nil || len(fields) != 5 {
			t.Fatal("unexpected overview count, warning or payload")
		}
	}
	checkSummary(slowSummary{Unkeyed: 1})
	slowID := slowFingerprint("1/123")
	if err := h.performance.insert(key, measurement{Since: at, At: now, Issues: map[string]string{"slow": "fixture-warning"}, Costs: []statementCost{
		{Shape: "SELECT", Fingerprint: slowID, Calls: 1, MS: 2000},
		{Shape: "SELECT", Fingerprint: slowFingerprint("1/456"), Calls: 99, MS: 990},
	}}); err != nil {
		t.Fatal(err)
	}
	history, err := h.performance.report(t.Context(), key, now, 24*time.Hour, historyPeriod)
	if err != nil || len(history.Top) != 2 || history.Top[1].MS/float64(history.Top[1].Calls) != 29.9 {
		t.Fatal("fixture did not reproduce merged history shape")
	}
	checkSummary(slowSummary{Intervals: 1, Unkeyed: 1, Matched: 1, WorstAvgMS: 2000, HasWarning: true})
	var ranked slowReport
	result := admin.request(t, app, "GET", path+"?range=24h&minMs=1000", nil, 200)
	if json.Unmarshal(result.Body.Bytes(), &ranked) != nil || ranked.Matched != 1 || len(ranked.Rows) != 1 || ranked.Rows[0].Fingerprint != slowID {
		t.Fatal("overview and ranking disagree on the slow fingerprint")
	}
	audit := admin.request(t, app, "GET", "/api/team/audit", nil, 200).Body.String()
	if !strings.Contains(audit, "GET /api/performance/{id}/slow") || !strings.Contains(audit, grantKey(src)[:12]) || strings.Contains(audit, "?range=") {
		t.Fatal("missing or unscoped slow history audit")
	}
}
