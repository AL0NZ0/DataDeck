package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// SelectDB / Doris integration tests run against a real FE + BE and create
// and drop their own randomly named database. Enable them with
// DATADECK_TEST_DORIS=1. The endpoint defaults to 127.0.0.1:19030 and can be
// overridden with DATADECK_TEST_DORIS_ADDR; credentials come from
// DATADECK_TEST_DORIS_USER (default root) and DATADECK_TEST_DORIS_PASSWORD
// (default empty). The test account needs ADMIN privilege for FE config.

func dorisTestCell(v any) string {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return fmt.Sprint(v)
}

func TestDorisIntegration(t *testing.T) {
	if os.Getenv("DATADECK_TEST_DORIS") != "1" {
		t.Skip("set DATADECK_TEST_DORIS=1 with a reachable Doris FE+BE to run")
	}
	endpoint := os.Getenv("DATADECK_TEST_DORIS_ADDR")
	if endpoint == "" {
		endpoint = "127.0.0.1:19030"
	}
	host, portStr, err := net.SplitHostPort(endpoint)
	if err != nil {
		t.Fatalf("DATADECK_TEST_DORIS_ADDR=%q: %v", endpoint, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("DATADECK_TEST_DORIS_ADDR=%q: %v", endpoint, err)
	}
	user := os.Getenv("DATADECK_TEST_DORIS_USER")
	if user == "" {
		user = "root"
	}
	pass := os.Getenv("DATADECK_TEST_DORIS_PASSWORD")
	dbName := "dd_doris_" + strings.ToLower(rand.Text())

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	admin, err := openSource(ctx, config{Kind: "doris", Name: "doris-admin", Host: host, Port: port, User: user, Password: pass, Database: "mysql"})
	if err != nil {
		t.Fatalf("open admin: %v", err)
	}
	t.Cleanup(admin.close)
	createDorisFixture(t, ctx, admin, dbName)

	src, err := openSource(ctx, config{Kind: "doris", Name: "doris-test", Host: host, Port: port, User: user, Password: pass, Database: dbName})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(src.close)
	if src.Info.Kind != "doris" || src.Info.Writable {
		t.Fatalf("source info = %+v, want read-only doris", src.Info)
	}
	if version := serverVersion(ctx, src); version == "" || strings.HasPrefix(version, "5.7") || strings.Contains(version, "5.7.99") {
		t.Errorf("Doris server version = %q, want Doris build rather than MySQL compatibility version", version)
	}

	// DDL needs a reachable BE; a freshly started BE may take a moment.
	for _, stmt := range []string{
		"CREATE TABLE orders (id INT NOT NULL, status VARCHAR(16), amount DECIMAL(12,2), created_at DATETIME) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")",
		"CREATE TABLE events (id INT, tenant VARCHAR(16), amount DECIMAL(18,2), day DATE) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")",
		"CREATE VIEW recent_orders AS SELECT id, status FROM orders",
		"INSERT INTO orders (id,status,amount,created_at) VALUES (1,'paid',12.50,'2026-01-02 03:04:05'),(2,'open',0.01,'2026-01-03 00:00:00')",
		"INSERT INTO events VALUES (1,'acme',10.25,'2026-01-02'),(2,'beta',20.50,'2026-01-03')",
	} {
		seedDorisFixture(t, ctx, src, stmt)
	}

	// Schema must map information_schema: unique-key column as primary,
	// views flagged, external/generated flag never guessed.
	tables, err := src.schema(ctx)
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	byName := map[string]table{}
	for _, tb := range tables {
		byName[tb.Name] = tb
	}
	orders, ok := byName["orders"]
	if !ok {
		t.Fatalf("schema missing orders: %+v", tables)
	}
	if orders.View {
		t.Errorf("orders marked as view")
	}
	if len(orders.Fields) != 4 {
		t.Errorf("orders fields = %+v, want 4", orders.Fields)
	} else {
		if orders.Fields[0].Name != "id" || !orders.Fields[0].Primary {
			t.Errorf("orders unique key should mark id primary: %+v", orders.Fields)
		}
		if orders.Fields[1].Primary {
			t.Errorf("orders.status must not be primary: %+v", orders.Fields)
		}
	}
	events, ok := byName["events"]
	if !ok {
		t.Fatalf("schema missing events: %+v", tables)
	}
	for _, f := range events.Fields {
		if f.Generated {
			t.Errorf("Doris generated columns are not detected, %q flagged generated", f.Name)
		}
	}
	view, ok := byName["recent_orders"]
	if !ok || !view.View {
		t.Errorf("recent_orders view = %+v (present=%v), want view flagged", view, ok)
	}

	// Read-only queries and shaping.
	res, err := src.run(ctx, query{Text: "SELECT COUNT(*) AS n FROM events", Limit: 10})
	if err != nil {
		t.Fatalf("count query: %v", err)
	}
	if len(res.Columns) != 1 || res.Columns[0].Name != "n" || len(res.Rows) != 1 || dorisTestCell(res.Rows[0][0]) != "2" {
		t.Errorf("count result = %+v", res)
	}
	res, err = src.run(ctx, query{Text: "SELECT status, amount FROM orders WHERE id = 1", Limit: 10})
	if err != nil {
		t.Fatalf("detail query: %v", err)
	}
	if len(res.Rows) != 1 || dorisTestCell(res.Rows[0][0]) != "paid" || dorisTestCell(res.Rows[0][1]) != "12.50" {
		t.Errorf("detail result = %+v", res)
	}

	// Doris is strictly read-only even though the protocol is MySQL-compatible.
	for _, stmt := range []string{
		"INSERT INTO events VALUES (3,'gamma',5.00,'2026-01-04')",
		"DELETE FROM events WHERE id = 1",
		"CREATE TABLE forbidden (id INT)",
	} {
		if _, err := src.run(ctx, query{Text: stmt, Limit: 10}); err == nil || !strings.Contains(err.Error(), "只读") {
			t.Errorf("run(%q) error = %v, want read-only rejection", stmt, err)
		}
	}

	// CSV export must backtick-quote identifiers and keep DECIMAL/date values.
	data, n, err := src.exportCSV(ctx, exportRequest{Table: "orders"})
	if err != nil {
		t.Fatalf("exportCSV: %v", err)
	}
	if n != 2 {
		t.Errorf("export rows = %d, want 2", n)
	}
	for _, want := range []string{"id,status,amount,created_at", "1,paid,12.50,2026-01-02 03:04:05", "2,open,0.01,2026-01-03 00:00:00"} {
		if !strings.Contains(string(data), want) {
			t.Errorf("export CSV missing %q:\n%s", want, data)
		}
	}

	// Live snapshot uses SHOW FULL PROCESSLIST + ADMIN SHOW FRONTEND CONFIG.
	snap := src.sampleLive(ctx)
	if msg := snap.Issues["connection"]; msg != "" {
		t.Fatalf("live connection issue: %s", msg)
	}
	if msg := snap.Issues["metrics"]; msg != "" {
		t.Fatalf("live metrics issue: %s", msg)
	}
	for _, key := range []string{"latency", "connections", "active", "slowActive"} {
		if _, ok := snap.Values[key]; !ok {
			t.Errorf("live snapshot missing %q: %+v", key, snap.Values)
		}
	}
	if max := snap.Values["maxConnections"]; max <= 0 {
		t.Errorf("live maxConnections = %v, want > 0 with ADMIN account", max)
	}
	if snap.Values["slowActive"] < 0 || snap.Values["connections"] < 0 {
		t.Errorf("live counts negative: %+v", snap.Values)
	}

	// Performance history capacity comes from information_schema.
	perf := samplePerformance(ctx, src)
	if msg := perf.Issues["capacity"]; msg != "" {
		t.Errorf("performance capacity issue: %s", msg)
	}
	if _, ok := perf.Values["capacity"]; !ok {
		t.Errorf("performance snapshot missing capacity: %+v", perf.Values)
	}

	// Inspection: FE/BE node counts and largest tables must be available.
	report := inspectSource(ctx, src, "test")
	if report.Kind != "doris" {
		t.Errorf("inspection kind = %q", report.Kind)
	}
	items := map[string]inspectionItem{}
	for _, it := range report.Items {
		items[it.Name] = it
	}
	for _, name := range []string{"连接探测", "连接占用", "当前连接", "运行中查询", "慢查询（≥5秒）", "长查询（≥60秒）", "FE 节点", "BE 节点", "大表排行"} {
		it, ok := items[name]
		if !ok {
			t.Errorf("inspection missing item %q", name)
			continue
		}
		if it.Status == "unavailable" {
			t.Errorf("inspection item %q unavailable: %s", name, it.Note)
		}
	}
	if it := items["FE 节点"]; it.Value != "1/1" {
		t.Errorf("FE nodes = %+v, want 1/1", it)
	}
	if it := items["BE 节点"]; it.Value != "1/1" {
		t.Errorf("BE nodes = %+v, want 1/1", it)
	}
	if it := items["大表排行"]; !strings.Contains(it.Note, dbName+".") {
		t.Errorf("largest tables note missing test database tables: %+v", it)
	}

	// Automation: SQL checks work, compare/replication are rejected.
	spec := automationSpec{Name: "doris events count", Kind: "sql", Source: src.Info.ID,
		Schedule: schedule{Type: "interval", Minutes: 1}, SQL: "SELECT COUNT(*) FROM events",
		Measure: "scalar", Op: ">=", Limit: 3}
	if err := spec.validate(src, nil); err != nil {
		t.Errorf("validate doris SQL automation: %v", err)
	} else if run := runCheck(ctx, spec, src, nil, "test"); run.Status != "ok" || !strings.Contains(run.Summary, "单值 2") {
		t.Errorf("doris SQL automation run = %+v, want ok with 单值 2", run)
	}
	compare := automationSpec{Name: "doris compare", Kind: "compare", Source: src.Info.ID, Target: "other",
		Tables: []selection{{Name: "orders"}}, Schedule: schedule{Type: "daily", At: "09:05"}}
	if err := compare.validate(src, nil); err == nil || !strings.Contains(err.Error(), "数据比对") {
		t.Errorf("doris compare validate = %v, want unsupported error", err)
	}

	// A second connection lets the session list contain something other than
	// the sampler's own session; it must still be redacted.
	conn, err := src.db.Conn(ctx)
	if err == nil {
		_ = conn.PingContext(ctx)
		live := src.sampleLive(ctx)
		for _, s := range live.Sessions {
			if strings.Contains(s.SQL, "secret") || strings.Contains(s.SQL, "password") {
				t.Errorf("live session leaked SQL text: %+v", s)
			}
		}
		_ = conn.Close()
	}
}

func createDorisFixture(t *testing.T, ctx context.Context, admin *source, name string) {
	t.Helper()
	if _, err := admin.db.ExecContext(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create temporary Doris database: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.db.Exec("DROP DATABASE " + name); err != nil {
			t.Errorf("cleanup temporary Doris database: %v", err)
		}
	})
}

func seedDorisFixture(t *testing.T, ctx context.Context, src *source, stmt string) {
	t.Helper()
	// Only retry the initial DDL while BE starts. An ambiguous INSERT must
	// never be repeated, even in a test.
	var err error
	for attempt := 0; attempt < 20; attempt++ {
		if _, err = src.db.ExecContext(ctx, stmt); err == nil {
			return
		}
		if ctx.Err() != nil || !strings.HasPrefix(stmt, "CREATE TABLE ") {
			break
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("seed temporary Doris database: %v", err)
}
