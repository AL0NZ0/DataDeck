package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ClickHouse integration tests run against a real server and create their own
// objects in the configured database (default dd_demo), dropping them again.
// Enable with DATADECK_TEST_CLICKHOUSE=1. Endpoints default to the local
// 127.0.0.1:19000 (native) and 127.0.0.1:18123 (HTTP) ports; override with
// DATADECK_TEST_CLICKHOUSE_NATIVE / _HTTP and credentials with
// DATADECK_TEST_CLICKHOUSE_USER / _PASSWORD (default datadeck/datadeck).
// DATADECK_TEST_CLICKHOUSE_DB selects the database (default dd_demo).

func chTestEndpoint(t *testing.T, key, def string) (string, int, string, string) {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		v = def
	}
	h, p, err := net.SplitHostPort(v)
	if err != nil {
		t.Fatalf("%s=%q: %v", key, v, err)
	}
	n, err := strconv.Atoi(p)
	if err != nil {
		t.Fatalf("%s=%q: %v", key, v, err)
	}
	user, pass := os.Getenv("DATADECK_TEST_CLICKHOUSE_USER"), os.Getenv("DATADECK_TEST_CLICKHOUSE_PASSWORD")
	if user == "" {
		user = "datadeck"
	}
	if pass == "" {
		pass = "datadeck"
	}
	return h, n, user, pass
}

func chTestDatabase() string {
	if v := os.Getenv("DATADECK_TEST_CLICKHOUSE_DB"); v != "" {
		return v
	}
	return "dd_demo"
}

func TestClickHouseIntegration(t *testing.T) {
	if os.Getenv("DATADECK_TEST_CLICKHOUSE") == "" {
		t.Skip("set DATADECK_TEST_CLICKHOUSE=1 with a reachable ClickHouse to run")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	host, port, user, pass := chTestEndpoint(t, "DATADECK_TEST_CLICKHOUSE_NATIVE", "127.0.0.1:19000")
	admin, err := openSource(ctx, config{Kind: "clickhouse", Name: "ch-admin", Host: host, Port: port, User: user, Password: pass, Database: chTestDatabase(), Protocol: "native"})
	if err != nil {
		t.Fatalf("open setup: %v", err)
	}
	cleanup := func() {
		for _, stmt := range []string{
			"DROP VIEW IF EXISTS tenant_daily", "DROP VIEW IF EXISTS recent_events",
			"DROP TABLE IF EXISTS events", "DROP TABLE IF EXISTS orders",
		} {
			_, _ = admin.db.Exec(stmt)
		}
	}
	cleanup()
	for _, stmt := range []string{
		"CREATE TABLE events (id UInt64, tenant LowCardinality(String), amount Decimal(18,2), created_at DateTime64(3,'UTC'), tags Array(String), note Nullable(String), day Date MATERIALIZED toDate(created_at)) ENGINE=MergeTree ORDER BY (tenant, id)",
		"CREATE TABLE orders (id UInt64, event_id UInt64, status String, created_at DateTime) ENGINE=MergeTree ORDER BY id",
		"CREATE VIEW recent_events AS SELECT id, tenant, amount, created_at FROM events",
		"CREATE MATERIALIZED VIEW tenant_daily ENGINE = SummingMergeTree ORDER BY tenant AS SELECT tenant, toDate(created_at) AS day, sum(amount) AS total FROM events GROUP BY tenant, day",
		"INSERT INTO events (id, tenant, amount, created_at, tags, note) VALUES (1,'acme',12.50,'2026-01-02 03:04:05.678',['a','b'],'note'),(2,'beta',0.01,'2026-01-03 00:00:00.000',[],NULL),(3,'acme',99.99,'2026-02-01 12:30:00.250',['x'],'n')",
		"INSERT INTO orders VALUES (1,1,'paid','2026-01-02 03:04:05'),(2,2,'open','2026-01-03 00:00:00')",
	} {
		if _, err := admin.db.ExecContext(ctx, stmt); err != nil {
			admin.close()
			cleanup()
			t.Fatalf("seed %q: %v", stmt, err)
		}
	}
	t.Cleanup(func() { cleanup(); admin.close() })

	for _, tc := range []struct {
		proto, key, def string
	}{
		{"native", "DATADECK_TEST_CLICKHOUSE_NATIVE", "127.0.0.1:19000"},
		{"http", "DATADECK_TEST_CLICKHOUSE_HTTP", "127.0.0.1:18123"},
	} {
		t.Run(tc.proto, func(t *testing.T) {
			host, port, user, pass := chTestEndpoint(t, tc.key, tc.def)
			src, err := openSource(ctx, config{Kind: "clickhouse", Name: "ch-" + tc.proto, Host: host, Port: port, User: user, Password: pass, Database: chTestDatabase(), Protocol: tc.proto})
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer src.close()
			if src.Info.Protocol != tc.proto || src.Info.Writable {
				t.Fatalf("info=%+v", src.Info)
			}
			tables, err := src.schema(ctx)
			if err != nil {
				t.Fatalf("schema: %v", err)
			}
			byName := map[string]table{}
			for _, tb := range tables {
				byName[tb.Name] = tb
				if tb.Namespace != "" {
					t.Errorf("table %s namespace=%q, want empty", tb.Name, tb.Namespace)
				}
				if strings.Contains(tb.Name, ".inner") {
					t.Errorf("inner table leaked: %s", tb.Name)
				}
			}
			events, ok := byName["events"]
			if !ok || events.View || events.Engine != "MergeTree" || len(events.Fields) != 7 {
				t.Fatalf("events=%+v", events)
			}
			day := events.Fields[6]
			if day.Name != "day" || !day.Generated {
				t.Errorf("materialized column not flagged: %+v", day)
			}
			if byName["orders"].View || len(byName["orders"].Fields) != 4 {
				t.Errorf("orders=%+v", byName["orders"])
			}
			if !byName["recent_events"].View || !byName["tenant_daily"].View {
				t.Errorf("views not detected: %+v", byName)
			}

			res, err := src.run(ctx, query{Text: "SELECT id, tenant, amount, created_at, tags, note, day FROM events ORDER BY id LIMIT 3", Limit: 100, Timeout: 10})
			if err != nil {
				t.Fatalf("select: %v", err)
			}
			if len(res.Columns) != 7 || len(res.Rows) != 3 || res.Rows[0][0] == "" {
				t.Fatalf("result=%+v", res)
			}
			if _, err := src.run(ctx, query{Text: "INSERT INTO events (id, tenant) VALUES (9999, 'x')", Limit: 100, Timeout: 10}); err == nil {
				t.Fatal("write accepted on read-only ClickHouse source")
			}
			if _, err := openSource(ctx, config{Kind: "clickhouse", Name: "rw", Host: host, Port: port, User: user, Password: pass, Database: chTestDatabase(), Protocol: tc.proto, Writable: true}); err == nil || !strings.Contains(err.Error(), "只读") {
				t.Fatalf("writable ClickHouse source accepted: %v", err)
			}
			if _, err := openSource(ctx, config{Kind: "clickhouse", Name: "bad", Host: host, Port: port, User: user, Password: pass + "-wrong", Database: chTestDatabase(), Protocol: tc.proto}); err == nil {
				t.Fatal("wrong password accepted")
			}

			// Shape reads: events carries a MATERIALIZED column and must be
			// rejected for automatic DDL; orders is plain and convertible.
			if _, err := readShape(ctx, src, events); err == nil || !strings.Contains(err.Error(), "MATERIALIZED") {
				t.Fatalf("events shape error=%v", err)
			}
			shape, err := readShape(ctx, src, byName["orders"])
			if err != nil {
				t.Fatalf("orders shape: %v", err)
			}
			if len(shape.Columns) != 4 || shape.Columns[0].Name != "id" || !shape.Columns[0].NotNull || shape.Columns[1].Type != "UInt64" {
				t.Fatalf("orders shape=%+v", shape.Columns)
			}
			plan, err := (ddlDialect{from: "clickhouse", to: "postgres"}).render(table{Name: "orders"}, shape)
			if err != nil {
				t.Fatalf("render: %v", err)
			}
			body := strings.Join(plan.Statements, "\n")
			for _, want := range []string{`CREATE TABLE "orders"`, `"id" NUMERIC(20,0) NOT NULL`, `"event_id" NUMERIC(20,0) NOT NULL`, `"status" TEXT NOT NULL`, `"created_at" TIMESTAMP WITHOUT TIME ZONE NOT NULL`} {
				if !strings.Contains(body, want) {
					t.Errorf("render missing %q:\n%s", want, body)
				}
			}
			if len(plan.Warnings) == 0 {
				t.Error("render warnings missing")
			}

			// Monitoring: performance snapshot, inspection and EXPLAIN.
			snap := samplePerformance(ctx, src)
			if snap.Issues["connection"] != "" || snap.Issues["capacity"] != "" || snap.Values["capacity"] <= 0 {
				t.Errorf("performance snapshot issues=%v capacity=%v", snap.Issues, snap.Values["capacity"])
			}
			rep := inspectSource(ctx, src, "manual")
			if rep.Health.Score == 0 {
				t.Errorf("inspection health=%+v items=%+v", rep.Health, rep.Items)
			}
			nodes, err := explainQuery(ctx, src, "SELECT tenant, count() FROM events GROUP BY tenant ORDER BY count() DESC LIMIT 5")
			if err != nil || len(nodes) == 0 {
				t.Errorf("explain nodes=%d err=%v", len(nodes), err)
			}
			for _, n := range nodes {
				if strings.ContainsAny(n.Operation, " ('") || strings.Contains(n.Relation, " ") {
					t.Errorf("plan leaked literal: %+v", n)
				}
			}
			if _, err := explainQuery(ctx, src, "SELECT 1; DROP TABLE events"); err == nil {
				t.Error("multi-statement EXPLAIN accepted")
			}
			if status, _ := checkQuery(ctx, src, automationSpec{SQL: "SELECT count() FROM system.processes", Measure: "scalar"}); status != "ok" {
				t.Errorf("scalar check status=%s", status)
			}
			if status, _ := checkQuery(ctx, src, automationSpec{SQL: "SELECT * FROM events"}); status != "ok" {
				t.Errorf("row count check status=%s", status)
			}
		})
	}
}

// TestClickHouseSyncIntegration copies a plain ClickHouse table into the
// SQLite sync demo target through the full sync job pipeline.
func TestClickHouseSyncIntegration(t *testing.T) {
	if os.Getenv("DATADECK_TEST_CLICKHOUSE") == "" {
		t.Skip("set DATADECK_TEST_CLICKHOUSE=1 with a reachable ClickHouse to run")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	host, port, user, pass := chTestEndpoint(t, "DATADECK_TEST_CLICKHOUSE_NATIVE", "127.0.0.1:19000")
	ch, err := openSource(ctx, config{Kind: "clickhouse", Name: "ch-sync", Host: host, Port: port, User: user, Password: pass, Database: chTestDatabase(), Protocol: "native"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(ch.close)
	const tbl = "dd_sync_probe"
	if _, err := ch.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+tbl); err != nil {
		t.Fatalf("drop: %v", err)
	}
	if _, err := ch.db.ExecContext(ctx, `CREATE TABLE `+tbl+` (id UInt64, order_no String, customer Nullable(String), amount Decimal(18,2), status LowCardinality(String), created_at DateTime64(3, 'UTC')) ENGINE=MergeTree ORDER BY id`); err != nil {
		t.Fatalf("create ch table: %v", err)
	}
	if _, err := ch.db.ExecContext(ctx, `INSERT INTO `+tbl+` VALUES (1,'A-1','张三',12.50,'已完成','2026-01-02 03:04:05.678'),(2,'A-2',NULL,0.01,'待支付','2026-01-03 00:00:00.000'),(3,'A-3','李四',99999.99,'已完成','2026-02-01 12:30:00.250')`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	h, s := testSync(t, "")
	// Register after testSync so this cleanup runs before h.close (t.Cleanup
	// is LIFO); h.close also closes sources appended to h, including ch.
	t.Cleanup(func() {
		if _, err := ch.db.Exec("DROP TABLE IF EXISTS " + tbl); err != nil {
			t.Errorf("drop clickhouse table: %v", err)
		}
	})
	// The demo sync_demo target only accepts demo sources; flag this throwaway
	// test source accordingly so the whole job pipeline can be exercised.
	ch.Info.Demo = true
	h.mu.Lock()
	h.sources = append(h.sources, ch)
	h.mu.Unlock()
	target := h.get("sync_demo")
	if target == nil {
		t.Fatal("sync_demo missing")
	}
	if _, err := target.writer.Exec("DROP TABLE IF EXISTS " + tbl); err != nil {
		t.Fatalf("drop sqlite: %v", err)
	}
	if _, err := target.writer.Exec(`CREATE TABLE ` + tbl + ` (id INTEGER, order_no TEXT, customer TEXT, amount DECIMAL, status TEXT, created_at DATETIME)`); err != nil {
		t.Fatalf("create sqlite table: %v", err)
	}
	spec := syncSpec{Name: "ch mirror", Source: ch.Info.ID, Target: "sync_demo", Mode: "full", Tables: []selection{{Name: tbl}}, Schedule: schedule{Type: "manual"}}
	id, err := s.put(ctx, "", spec)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	// Incremental is rejected for ClickHouse sources before planning.
	bad := spec
	bad.Mode, bad.Name = "incremental", "ch incr"
	if _, err := s.put(ctx, "", bad); err == nil || !strings.Contains(err.Error(), "仅支持全量") {
		t.Fatalf("incremental accepted: %v", err)
	}
	// Generated/composite tables are rejected by planner validation. The
	// standalone sync test does not create events, so only assert a rejection
	// mentioning the table when it exists.
	runJob(t, s, id, "run")
	waitRun(t, s, "success")
	readRow := func(id int) (no, cust, amount, st, created string) {
		t.Helper()
		var a, b, c, d, e any
		if err := target.db.QueryRowContext(ctx, "SELECT order_no, customer, amount, status, created_at FROM "+tbl+" WHERE id=?", id).Scan(&a, &b, &c, &d, &e); err != nil {
			t.Fatalf("row %d: %v", id, err)
		}
		fmtS := func(v any) string {
			if v == nil {
				return "NULL"
			}
			return fmt.Sprint(v)
		}
		return fmtS(a), fmtS(b), fmtS(c), fmtS(d), fmtS(e)
	}
	no, cust, amount, st, created := readRow(2)
	amt, err := strconv.ParseFloat(amount, 64)
	if err != nil || no != "A-2" || cust != "NULL" || amt != 0.01 || st != "待支付" || !strings.Contains(created, "2026-01-03") {
		t.Errorf("row2 = %q %q %q %q %q (%v)", no, cust, amount, st, created, err)
	}
	no, cust, amount, st, created = readRow(1)
	amt, err = strconv.ParseFloat(amount, 64)
	if err != nil || no != "A-1" || cust != "张三" || amt != 12.5 || st != "已完成" || !strings.Contains(created, "2026-01-02") || !strings.Contains(created, "03:04:05.678") {
		t.Errorf("row1 = %q %q %q %q %q (%v)", no, cust, amount, st, created, err)
	}
}
