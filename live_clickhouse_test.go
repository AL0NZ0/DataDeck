package main

import (
	"database/sql"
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
