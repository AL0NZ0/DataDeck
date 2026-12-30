package main

import (
	"database/sql"
	"math"
	"strings"
	"testing"
	"time"
)

func TestLiveSQLClickHouseShape(t *testing.T) {
	for _, tt := range []struct{ raw, want string }{
		{"SELECT id, tenant, amount FROM events WHERE tenant = 'acme' AND id >= 42", "SELECT id, tenant, amount FROM events WHERE tenant = ? AND id >= ?"},
		{"SELECT `tenant`, \"amount\" FROM `dd_demo`.`events` WHERE `id` = 7 LIMIT 10", "SELECT tenant, amount FROM dd_demo.events WHERE id = ? LIMIT ?"},
		{"SELECT 'it''s', 'a@b', 0xDEAD FROM events", "SELECT ?, ?, ? FROM events"},
		{"SELECT id # secret literal\nFROM events WHERE id = 1", "SELECT id FROM events WHERE id = ?"},
		{"SELECT id::String FROM events SETTINGS max_threads = 2", "SELECT id::String FROM events SETTINGS max_threads = ?"},
		{"WITH 10 AS n SELECT count() FROM numbers(n)", "WITH ? AS n SELECT count () FROM numbers (n)"},
		{"SELECT * FROM events WHERE tenant = 'x' AND tags[1] = 'y'", "SELECT"},
	} {
		if got := liveSQL("clickhouse", tt.raw); got != tt.want {
			t.Errorf("clickhouse shape = %q, want %q", got, tt.want)
		}
	}
}

func TestLiveSQLClickHouseFallback(t *testing.T) {
	for _, raw := range []string{
		"SELECT * FROM users WHERE token = 'hidden'",
		"SELECT `api_key` FROM secrets",
		"SELECT * FROM events WHERE tenant = {tenant:String}",
		"SELECT $1 FROM events",
		"SELECT 'unterminated",
		"SELECT 'back\\slash' FROM events",
	} {
		got := liveSQL("clickhouse", raw)
		if got != "SELECT" {
			t.Errorf("clickhouse fallback = %q, want SELECT for %q", got, raw)
		}
	}
}

func TestClickHouseAlertMetrics(t *testing.T) {
	want := map[string]alertMetric{
		"unavailable": {"unavailable", "连接探测失败", "", ">=", 1},
		"latency":     {"latency", "探测延迟", "ms", ">=", 200},
		"connections": {"connections", "连接数", "", ">=", 50},
		"usage":       {"usage", "连接占用", "%", ">=", 80},
		"active":      {"active", "运行中查询", "", ">=", 30},
		"slowActive":  {"slowActive", "当前慢查询（≥5秒）", "", ">=", 1},
		"qps":         {"qps", "查询速率", "/s", ">=", 1000},
		"memory":      {"memory", "已用内存", "MiB", ">=", 1024},
		"parts":       {"parts", "活跃 Parts", "", ">=", 10000},
		"mutations":   {"mutations", "未完成 Mutation", "", ">=", 1},
	}
	got := alertMetrics("clickhouse")
	if len(got) != len(want) {
		t.Fatalf("clickhouse metrics = %d, want %d", len(got), len(want))
	}
	for _, m := range got {
		expected, ok := want[m.Key]
		if !ok || m != expected {
			t.Errorf("unexpected metric %+v", m)
		}
		cfg := alertConfig{Name: "clickhouse rule", Metric: m.Key, Op: m.Op, Threshold: m.Threshold, Severity: "warning"}
		if err := cfg.validate("clickhouse"); err != nil {
			t.Errorf("metric %q rejected: %v", m.Key, err)
		}
	}
	tps := alertConfig{Name: "tps", Metric: "tps", Op: ">=", Threshold: 1, Severity: "warning"}
	if err := tps.validate("clickhouse"); err == nil {
		t.Error("clickhouse must not offer transaction tps")
	}
}

func TestClickHouseAlertValues(t *testing.T) {
	at := time.Now()
	prev := liveSnapshot{At: at.Add(-10 * time.Second), Counters: map[string]uint64{"qps": 90}, Epoch: "epoch", Uptime: 100}
	sample := liveSnapshot{At: at, Counters: map[string]uint64{"qps": 140}, Epoch: "epoch", Uptime: 110,
		Values: map[string]float64{"latency": 3, "connections": 5, "maxConnections": 10, "memory": 2 << 20}}
	got := alertValues("clickhouse", prev, &sample)
	// alertValues derives levels in place on the sample and returns the new
	// rate baseline for the next round.
	if got.Counters["qps"] != 140 {
		t.Fatalf("unexpected baseline counters: %v", got.Counters)
	}
	if sample.Values["qps"] != 5 || sample.Values["usage"] != 50 || sample.Values["memory"] != 2 || sample.Values["unavailable"] != 0 {
		t.Fatalf("unexpected alert values: %v", sample.Values)
	}
	if _, ok := sample.Values["slowRate"]; ok {
		t.Fatal("clickhouse has no slowRate counter")
	}
}

func TestClickHouseConnectionSampleRecovery(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("ATTACH DATABASE ':memory:' AS system; CREATE TABLE system.metrics(metric TEXT, value INTEGER)"); err != nil {
		t.Fatal(err)
	}
	at := time.Unix(4500, 0)
	read := func(tcp, http, memory any, limit float64) liveSnapshot {
		t.Helper()
		if _, err := db.Exec("DELETE FROM system.metrics"); err != nil {
			t.Fatal(err)
		}
		for i, name := range []string{"TCPConnection", "HTTPConnection", "MemoryTracking"} {
			if v := []any{tcp, http, memory}[i]; v != nil {
				if _, err := db.Exec("INSERT INTO system.metrics VALUES(?, ?)", name, v); err != nil {
					t.Fatal(err)
				}
			}
		}
		at = at.Add(alertPeriod)
		s := newLiveSnapshot()
		s.At, s.mode = at, sampleSummary
		sampleClickHouse(t.Context(), &source{db: db}, &s)
		// SQLite cannot evaluate the ClickHouse server_settings conversion.
		if limit > 0 {
			s.Values["maxConnections"] = limit
		}
		alertValues("clickhouse", liveSnapshot{}, &s)
		return s
	}
	noLimit := read(30, 50, nil, 0)
	if _, ok := noLimit.Values["usage"]; ok || noLimit.Values["connections"] != 80 {
		t.Fatalf("missing connection limit: %v", noLimit.Values)
	}
	const mib = 1 << 20
	high := read(30, 50, -1, 100)
	if _, ok := high.Values["memory"]; ok || high.Values["connections"] != 80 || high.Values["usage"] != 80 {
		t.Fatalf("invalid memory affected connection sample: %v", high.Values)
	}
	for _, tc := range []struct {
		name              string
		tcp, http, memory any
	}{
		{"no TCP", nil, 7, mib},
		{"no HTTP", 7, nil, mib},
		{"negative TCP", -1, 7, mib},
		{"negative HTTP", 7, -1, mib},
		{"overflow", int64(math.MaxInt64), 1, mib},
		// Both connection rows have already been read when Scan fails.
		{"interrupted scan", 3, 4, "invalid"},
	} {
		partial := read(tc.tcp, tc.http, tc.memory, 100)
		if tc.memory == mib && partial.Values["memory"] != 1 {
			t.Errorf("%s: valid memory missing: %v", tc.name, partial.Values)
		}
		low := read(0, 0, mib, 100)
		for _, key := range []string{"connections", "usage"} {
			r := alertRule{Kind: "clickhouse", alertConfig: alertConfig{Metric: key, Op: ">=", Threshold: 50, Notify: true, Recovery: true}}
			var run alertRuntime
			if e := r.evaluate(&run, high); e == nil || e.Action != "firing" {
				t.Fatalf("%s: expected firing for %s", tc.name, key)
			}
			if _, ok := partial.Values[key]; ok {
				t.Errorf("%s: published incomplete %s: %v", tc.name, key, partial.Values)
			}
			if e := r.evaluate(&run, partial); e != nil || run.Fired == nil || run.Missing == "" {
				t.Errorf("%s: incomplete %s closed incident: %+v", tc.name, key, e)
			}
			if e := r.evaluate(&run, low); e == nil || e.Action != "recovered" || e.Delivery != "pending" || e.Value == nil || *e.Value != 0 {
				t.Errorf("%s: expected recovery on two zeros for %s, got %+v", tc.name, key, e)
			}
		}
	}
}

func TestClickHousePlan(t *testing.T) {
	lines := []string{
		"Expression (Project names)",
		"  Limit (preliminary LIMIT (without OFFSET))",
		"    Sorting (Sorting for ORDER BY)",
		"      Expression ((Before ORDER BY + Projection))",
		"        Aggregating",
		"          Expression ((Before GROUP BY + ))",
		"            Expression",
		"              Join",
		"                Expression (Change column names to column identifiers)",
		"                  ReadFromMergeTree (dd_demo.orders)",
		"                Expression (tenant = 'secret-literal')",
		"                  ReadFromMergeTree (dd_demo.events)",
	}
	nodes, err := clickhousePlan(lines)
	if err != nil {
		t.Fatal(err)
	}
	wantDepth := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 8, 9}
	wantOp := []string{"Expression", "Limit", "Sorting", "Expression", "Aggregating", "Expression", "Expression", "Join",
		"Expression", "ReadFromMergeTree", "Expression", "ReadFromMergeTree"}
	if len(nodes) != len(wantDepth) {
		t.Fatalf("nodes = %d, want %d: %+v", len(nodes), len(wantDepth), nodes)
	}
	for i, n := range nodes {
		if n.Depth != wantDepth[i] || n.Operation != wantOp[i] {
			t.Errorf("node[%d] = %+v, want depth %d op %q", i, n, wantDepth[i], wantOp[i])
		}
		if strings.Contains(n.Operation+n.Relation, "secret") || strings.Contains(n.Operation, "tenant") {
			t.Errorf("node[%d] leaked a step description or literal: %+v", i, n)
		}
	}
	if nodes[9].Relation != "dd_demo.orders" || nodes[11].Relation != "dd_demo.events" || nodes[0].Relation != "" {
		t.Errorf("relations = %q, %q, %q", nodes[9].Relation, nodes[11].Relation, nodes[0].Relation)
	}

	only, err := clickhousePlan([]string{"ReadFromMergeTree (tenant = 42)"})
	if err != nil || only[0].Relation != "" {
		t.Errorf("unsafe relation must be dropped: %+v err=%v", only, err)
	}
	if _, err := clickhousePlan(nil); err == nil {
		t.Error("empty explain output must fail")
	}
	if _, err := clickhousePlan([]string{"  ((not a step))"}); err == nil {
		t.Error("non-step line must fail")
	}
}

func TestClickHouseAutomationValidate(t *testing.T) {
	ch := &source{Info: info{Kind: "clickhouse", ID: "ch"}}
	spec := automationSpec{
		Name: "clickhouse checks", Kind: "sql", Source: "ch",
		Schedule: schedule{Type: "daily", At: "08:00"},
		SQL:      "SELECT count() FROM system.processes",
		Measure:  "scalar", Op: ">=", Limit: 100,
	}
	if err := spec.validate(ch, nil); err != nil {
		t.Fatalf("clickhouse sql check rejected: %v", err)
	}

	compare := spec
	compare.Kind, compare.SQL, compare.Target = "compare", "", "other"
	compare.Tables = []selection{{Name: "events"}}
	if err := compare.validate(ch, nil); err == nil || !strings.Contains(err.Error(), "数据比对") {
		t.Errorf("clickhouse compare err = %v", err)
	}
	fromSQL := compare
	fromSQL.Source = "mysql"
	if err := fromSQL.validate(&source{Info: info{Kind: "mysql"}, db: new(sql.DB)}, ch); err == nil || !strings.Contains(err.Error(), "数据比对") {
		t.Errorf("clickhouse compare target err = %v", err)
	}

	replication := spec
	replication.Kind, replication.SQL, replication.Role = "replication", "", "replica"
	replication.Minimum, replication.LagSeconds, replication.BacklogMiB = 1, 60, 1024
	if err := replication.validate(ch, nil); err == nil || !strings.Contains(err.Error(), "复制监控") {
		t.Errorf("clickhouse replication err = %v", err)
	}

	if err := spec.validate(&source{Info: info{Kind: "redis"}}, nil); err == nil || !strings.Contains(err.Error(), "SQL 数据源") {
		t.Errorf("non-SQL source err = %v", err)
	}
}
