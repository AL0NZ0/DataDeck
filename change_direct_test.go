package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDirectDefinitionSum(t *testing.T) {
	for _, kind := range []string{"clickhouse", "doris"} {
		sum := func(def string) [32]byte {
			t.Helper()
			hash, err := directDefinitionSum(kind, def)
			if err != nil {
				t.Fatal(err)
			}
			return hash
		}
		// Closing parentheses in literals and nested expressions must not
		// mask subsequent column changes. Keep significant literal whitespace.
		base := "CREATE TABLE probe (`a)` VARCHAR(16) DEFAULT 'x'')', b INT NOT NULL DEFAULT 12, c INT AS (abs(b + (1))))"
		orig := sum(base)
		for _, changed := range []string{
			strings.Replace(base, "12", "34", 1),
			strings.Replace(base, "NOT NULL", "NULL", 1),
			strings.Replace(base, "x", "x ", 1),
			strings.Replace(base, "(1)", "(2)", 1),
		} {
			if orig == sum(changed) {
				t.Fatalf("%s failed to detect changed definition", kind)
			}
		}
		if (orig == sum(base+" PARTITION BY RANGE (b) (...)")) != (kind == "doris") {
			t.Fatalf("incorrect partition handling for %s", kind)
		}
		for _, invalid := range []string{"", "CREATE VIEW v AS (SELECT 1)", "CREATE TABLE probe ()", "CREATE TABLE probe (x INT", "CREATE TABLE probe (a String DEFAULT 'nested)"} {
			if _, err := directDefinitionSum(kind, invalid); !errors.Is(err, errDirectDefinition) {
				t.Fatalf("accepted incomplete %s definition", kind)
			}
		}
	}
}

func TestDirectDefinitionMetadataFailure(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, kind := range []string{"clickhouse", "doris"} {
		src := &source{Info: info{Kind: kind}, db: db}
		if _, err := directDefinition(t.Context(), src, table{Name: "fixture"}); err != errDirectDefinition {
			t.Fatalf("%s metadata failure must return only a sanitized error", kind)
		}
	}
}

func TestDirectChangeUnit(t *testing.T) {
	for _, tc := range []struct {
		kind, sql, want string
	}{
		{"clickhouse", "INSERT INTO events (id, note) VALUES (1, 'x')", `INSERT INTO "events" ("id", "note") VALUES (?, ?)`},
		{"clickhouse", "UPDATE events SET note = 'x' WHERE id = 1", `ALTER TABLE "events" UPDATE "note" = ? WHERE "id" = ? SETTINGS mutations_sync = 2`},
		{"clickhouse", "DELETE FROM events WHERE id = 1", `ALTER TABLE "events" DELETE WHERE "id" = ? SETTINGS mutations_sync = 2`},
		{"doris", "INSERT INTO events (id, note) VALUES (1, 'x')", "INSERT INTO `events` (`id`, `note`) VALUES (?, ?)"},
		{"doris", "UPDATE events SET note = 'x' WHERE id = 1", "UPDATE `events` SET `note` = ? WHERE `id` = ?"},
		{"doris", "DELETE FROM events WHERE id = 1", "DELETE FROM `events` WHERE `id` = ?"},
	} {
		c, err := parseChange(tc.kind, tc.sql)
		if err != nil {
			t.Fatalf("%s parse %q: %v", tc.kind, tc.sql, err)
		}
		if got := c.statement(tc.kind, table{Name: "events"}); got != tc.want {
			t.Errorf("%s %q = %q, want %q", tc.kind, tc.sql, got, tc.want)
		}
	}
	tbl := table{Name: "events", Fields: []field{{Name: "id", Primary: true}, {Name: "note"}}}
	for _, kind := range []string{"clickhouse", "doris"} {
		for _, sql := range []string{
			"UPDATE events SET note = 'x' WHERE id = 1; DROP TABLE events",
			"DROP TABLE events",
		} {
			if _, err := parseChange(kind, sql); err == nil {
				t.Errorf("%s accepted unsafe statement %q", kind, sql)
			}
		}
		c, err := parseChange(kind, "UPDATE events SET id = 2 WHERE id = 1")
		if err != nil {
			t.Fatalf("%s parse: %v", kind, err)
		}
		if _, err := c.validate(tbl); err == nil {
			t.Errorf("%s validate accepted primary key update", kind)
		}
	}
	if got := identifier("doris", "odd`name"); got != "`odd``name`" {
		t.Errorf("doris identifier = %q", got)
	}
	if got := identifier("clickhouse", "odd\"name"); got != `"odd""name"` {
		t.Errorf("clickhouse identifier = %q", got)
	}
}

func TestDirectChangeEligibility(t *testing.T) {
	for _, kind := range []string{"clickhouse", "doris"} {
		c := config{Kind: kind, Name: kind + "-rw", Host: "127.0.0.1", Port: 1, User: "u", Database: "d", Writable: true}
		if err := c.normalize(); err != nil {
			t.Errorf("normalize writable %s: %v", kind, err)
		}
		if !c.Writable {
			t.Errorf("normalize cleared writable for %s", kind)
		}
		readonly := config{Kind: kind, Name: kind + "-ro", Host: "127.0.0.1", Port: 1, User: "u", Database: "d"}
		if err := readonly.normalize(); err != nil {
			t.Errorf("normalize read-only %s: %v", kind, err)
		}
		if readonly.Writable {
			t.Errorf("read-only %s defaulted to writable", kind)
		}
		ro := &source{Info: info{ID: kind + "-ro", Name: kind + "-ro", Kind: kind, Database: "d", Environment: "test"}}
		if eligibleChange(ro) {
			t.Errorf("eligibleChange read-only %s = true", kind)
		}
		rw := &source{Info: info{ID: kind + "-rw", Name: kind + "-rw", Kind: kind, Database: "d", Environment: "test", Writable: true}}
		if eligibleChange(rw) {
			t.Errorf("eligibleChange %s without db = true", kind)
		}
		rw.db = newTestSQLDB()
		if !eligibleChange(rw) {
			t.Errorf("eligibleChange writable %s = false", kind)
		}
		rw.Info.Environment = "prod"
		if eligibleChange(rw) {
			t.Errorf("eligibleChange prod %s = true", kind)
		}
		rw.Info.Environment = "test"
		rw.Info.Demo = true
		if eligibleChange(rw) {
			t.Errorf("eligibleChange demo %s = true", kind)
		}
	}
	es := &source{Info: info{ID: "es", Kind: "elasticsearch", Environment: "test", Writable: true}, db: newTestSQLDB()}
	if eligibleChange(es) {
		t.Error("elasticsearch must stay non-changeable")
	}
}

func runDirectOrder(t *testing.T, h *hub, src *source, sql string) changeOrder {
	t.Helper()
	s := h.changes
	id := submitFixture(t, s, src, sql)
	approveFixture(t, s, id)
	result, err := s.execute(t.Context(), id, changeRequest{Source: src.Info.ID, Actor: "operator", Action: "execute", Confirm: src.Info.Name})
	if err != nil {
		t.Fatalf("execute %q: %v", sql, err)
	}
	order := result.(changeOrder)
	if order.Status != "success" || order.Affected != 1 {
		t.Fatalf("order %q = status %s affected %d, want success/1", sql, order.Status, order.Affected)
	}
	if order.Backup != "" {
		t.Fatalf("direct order unexpectedly has backup %q", order.Backup)
	}
	if len(order.Events) == 0 || !strings.Contains(order.Events[len(order.Events)-1].Note, "无事务与自动备份") {
		t.Errorf("direct success audit note = %+v", order.Events)
	}
	if _, err := s.prepareRollback(t.Context(), id, changeRequest{Source: src.Info.ID}); err == nil {
		t.Errorf("prepareRollback accepted direct order %s", sql)
	}
	if _, err := s.execute(t.Context(), id, changeRequest{Source: src.Info.ID, Actor: "operator", Action: "rollback", Confirm: src.Info.Name, Token: "x"}); err == nil {
		t.Errorf("rollback action accepted direct order %s", sql)
	}
	return order
}

// Change only a default on an omitted column. Both the row count and all
// explicitly supplied values stay the same, so the DDL must invalidate the
// old preview as well as the already approved order.
func checkDirectDefinitionDrift(t *testing.T, ctx context.Context, s *changeService, src *source, stmt string, alter func()) {
	t.Helper()
	a, err := assessChange(ctx, src, stmt)
	if err != nil {
		t.Fatal(err)
	}
	in := changeRequest{Source: src.Info.ID, Actor: "requester", Note: "fixture", SQL: stmt, Digest: a.digest}
	order, err := s.submit(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	id := order.(changeOrder).ID
	approveFixture(t, s, id)
	alter()
	if _, err := s.submit(ctx, in); !errors.Is(err, changedTarget) {
		t.Fatalf("preview after default change: %v", err)
	}
	req := changeRequest{Source: src.Info.ID, Actor: "operator", Action: "execute", Confirm: src.Info.Name}
	if _, err := s.execute(ctx, id, req); !errors.Is(err, changedTarget) {
		t.Fatalf("approved order after default change: %v", err)
	}
	if n, err := directCount(ctx, src.db, src.Info.Kind, a.table); err != nil || n != a.Rows {
		t.Fatal("unexpected write after default change")
	}
	audit, err := os.ReadFile(s.path)
	if err != nil || strings.Contains(string(audit), "CREATE TABLE") || strings.Contains(string(audit), "DEFAULT") {
		t.Fatal("missing audit or DDL leaked into audit")
	}
}

func TestDirectClickHouseIntegration(t *testing.T) {
	if os.Getenv("DATADECK_TEST_CLICKHOUSE") != "1" {
		t.Skip("set DATADECK_TEST_CLICKHOUSE=1 with a reachable ClickHouse to run")
	}
	host, port, user, pass := chTestEndpoint(t, "DATADECK_TEST_CLICKHOUSE_NATIVE", "127.0.0.1:19000")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	src, err := openSource(ctx, config{Kind: "clickhouse", Name: "clickhouse-direct-test", Host: host, Port: port, User: user, Password: pass, Database: chTestDatabase(), Protocol: "native", Writable: true})
	if err != nil {
		t.Fatalf("open writable ClickHouse: %v", err)
	}
	src.Info.Environment = "test"
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.close)
	if err := h.add(src); err != nil {
		t.Fatal(err)
	}
	tbl := "dd_change_" + strings.ToLower(rand.Text())
	createCHFixture(t, ctx, src, tbl, "CREATE TABLE "+tbl+" (id UInt64, name String, n Int64 DEFAULT 17, amount Decimal(10,2) DEFAULT 0) ENGINE=MergeTree ORDER BY id")
	if _, err := src.db.ExecContext(ctx, "INSERT INTO "+tbl+" (id,name,n) VALUES (1,'a',10),(2,'b',20)"); err != nil {
		t.Fatalf("seed direct change fixture: %v", err)
	}
	setupChanges(t, h)
	if _, err := assessChange(ctx, src, "UPDATE "+tbl+" SET amount=1.239 WHERE id=1"); err == nil || !strings.Contains(err.Error(), "amount") || !strings.Contains(err.Error(), "小数位数") {
		t.Fatalf("inexact ClickHouse change reached approval: %v", err)
	}
	checkDirectDefinitionDrift(t, ctx, h.changes, src, "INSERT INTO "+tbl+" (id,name) VALUES (8,'fixture')", func() {
		if _, err := src.db.ExecContext(ctx, "ALTER TABLE "+tbl+" MODIFY COLUMN n Int64 DEFAULT 19"); err != nil {
			t.Fatal("failed to update fixture default")
		}
	})
	for _, bad := range []string{
		"UPDATE " + tbl + " SET name='x' WHERE id=999",
		"UPDATE " + tbl + " SET id=9 WHERE id=1",
		"INSERT INTO " + tbl + " (id,name) VALUES (4,'d'); DROP TABLE " + tbl,
	} {
		if _, err := assessChange(ctx, src, bad); err == nil {
			t.Errorf("assessChange accepted %q", bad)
		}
	}
	// Keep both counts identical while changing one matched row after review.
	stale := submitFixture(t, h.changes, src, "DELETE FROM "+tbl+" WHERE id=1")
	approveFixture(t, h.changes, stale)
	if _, err := src.db.ExecContext(ctx, "ALTER TABLE "+tbl+" UPDATE n=12 WHERE id=1 SETTINGS mutations_sync=2"); err != nil {
		t.Fatal(err)
	}
	req := changeRequest{Source: src.Info.ID, Actor: "operator", Action: "execute", Confirm: src.Info.Name}
	if _, err := h.changes.execute(ctx, stale, req); !errors.Is(err, changedTarget) {
		t.Fatalf("stale direct order: %v", err)
	}
	if _, err := h.changes.execute(ctx, stale, req); !errors.Is(err, errChangeStatus) {
		t.Fatal("stale order can be replayed")
	}
	runDirectOrder(t, h, src, "INSERT INTO "+tbl+" (id,name,n) VALUES (3,'c',30)")
	runDirectOrder(t, h, src, "UPDATE "+tbl+" SET name='z', n=11 WHERE id=1")
	runDirectOrder(t, h, src, "UPDATE "+tbl+" SET name='z' WHERE name='b'")
	runDirectOrder(t, h, src, "DELETE FROM "+tbl+" WHERE id=2")
	var count int64
	if err := src.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tbl).Scan(&count); err != nil || count != 2 {
		t.Fatalf("final ClickHouse rows = %d, err %v, want 2", count, err)
	}
	var name string
	var n int64
	if err := src.db.QueryRowContext(ctx, "SELECT name, n FROM "+tbl+" WHERE id=1").Scan(&name, &n); err != nil || name != "z" || n != 11 {
		t.Fatalf("updated ClickHouse row = %q/%d, err %v", name, n, err)
	}
}

func TestDirectDorisIntegration(t *testing.T) {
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
		t.Fatal(err)
	}
	user := os.Getenv("DATADECK_TEST_DORIS_USER")
	if user == "" {
		user = "root"
	}
	pass := os.Getenv("DATADECK_TEST_DORIS_PASSWORD")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dbName := "dd_change_" + strings.ToLower(rand.Text())
	admin, err := openSource(ctx, config{Kind: "doris", Name: "doris-direct-admin", Host: host, Port: port, User: user, Password: pass, Database: "mysql"})
	if err != nil {
		t.Fatalf("open Doris admin: %v", err)
	}
	t.Cleanup(admin.close)
	createDorisFixture(t, ctx, admin, dbName)
	src, err := openSource(ctx, config{Kind: "doris", Name: "doris-direct-test", Host: host, Port: port, User: user, Password: pass, Database: dbName, Writable: true})
	if err != nil {
		t.Fatalf("open writable Doris: %v", err)
	}
	src.Info.Environment = "test"
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.close)
	if err := h.add(src); err != nil {
		t.Fatal(err)
	}
	seed := []string{
		"CREATE TABLE u (id INT NOT NULL, name VARCHAR(16), n INT) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")",
		"CREATE TABLE d (id INT, name VARCHAR(16), n INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")",
		"INSERT INTO u VALUES (1,'a',10),(2,'b',20)",
		"INSERT INTO d VALUES (1,'a',10),(2,'b',20)",
	}
	for _, stmt := range seed {
		seedDorisFixture(t, ctx, src, stmt)
	}
	setupChanges(t, h)
	// Recreate only this empty test table in our random database, so we
	// don't depend on asynchronous schema-change job timing.
	const createProbe = "CREATE TABLE probe (id INT NOT NULL, n INT DEFAULT "
	const probeTail = ") UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")"
	seedDorisFixture(t, ctx, src, createProbe+"\"17\""+probeTail)
	checkDirectDefinitionDrift(t, ctx, h.changes, src, "INSERT INTO probe (id) VALUES (8)", func() {
		seedDorisFixture(t, ctx, src, "DROP TABLE probe")
		seedDorisFixture(t, ctx, src, createProbe+"\"19\""+probeTail)
	})
	for _, bad := range []string{
		"INSERT INTO u (id,name,n) VALUES (1,'dup',9)",
		"INSERT INTO u (id,name,n) VALUES (NULL,'missing',9)",
		"INSERT INTO u (name,n) VALUES ('missing-key',1)",
		"UPDATE d SET name='x' WHERE id=1",
		"DELETE FROM d WHERE id=1",
		"UPDATE u SET id=9 WHERE id=1",
		"UPDATE u SET name='x' WHERE id=999",
	} {
		if _, err := assessChange(ctx, src, bad); err == nil {
			t.Errorf("assessChange accepted %q", bad)
		}
	}
	runDirectOrder(t, h, src, "INSERT INTO u (id,name,n) VALUES (3,'c',30)")
	runDirectOrder(t, h, src, "UPDATE u SET name='z', n=11 WHERE id=1")
	runDirectOrder(t, h, src, "DELETE FROM u WHERE id=2")
	var count int64
	if err := src.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM u").Scan(&count); err != nil || count != 2 {
		t.Fatalf("final Doris rows = %d, err %v, want 2", count, err)
	}
	var name string
	var n int64
	if err := src.db.QueryRowContext(ctx, "SELECT name, n FROM u WHERE id=1").Scan(&name, &n); err != nil || name != "z" || n != 11 {
		t.Fatalf("updated Doris row = %q/%d, err %v", name, n, err)
	}
}

func newTestSQLDB() *sql.DB {
	return &sql.DB{}
}

// SQLite accepts the same bound predicates, including NULL. A trigger simulates
// a successful driver return without a visible change.
func TestDirectReadback(t *testing.T) {
	ctx := t.Context()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	src := &source{Info: info{Kind: "doris"}, db: db}
	tbl := table{Name: "events", Fields: []field{{Name: "id", Primary: true}, {Name: "note"}}}
	exec := func(stmt string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events(id INTEGER PRIMARY KEY,note TEXT)")
	exec("INSERT INTO events VALUES(1,'a'),(2,'b'),(3,NULL)")
	mk := func(text string) changeAssessment {
		t.Helper()
		c, err := parseChange("doris", text)
		if err != nil {
			t.Fatal(err)
		}
		check, err := verifyDirectPlan(ctx, db, "doris", tbl, c, 1)
		if err != nil {
			t.Fatal(err)
		}
		return changeAssessment{table: tbl, plan: c, verify: check, changeRisk: changeRisk{Shape: c.statement("doris", tbl), Verb: c.verb, Matched: 1, Rows: 3}}
	}
	stmt := "UPDATE events SET note='b' WHERE id=1"
	exec("CREATE TRIGGER ignored BEFORE UPDATE ON events BEGIN SELECT RAISE(IGNORE); END")
	if _, err := mk(stmt).applyDirect(ctx, src); !errors.Is(err, errChangeUnknown) {
		t.Fatalf("unchanged data accepted: %v", err)
	}
	exec("DROP TRIGGER ignored")
	for _, stmt := range []string{
		"UPDATE events SET note='b' WHERE note='a'",
		"UPDATE events SET note=NULL WHERE id=2",
		"INSERT INTO events (id,note) VALUES (4,NULL)",
	} {
		if n, err := mk(stmt).applyDirect(ctx, src); n != 1 || err != nil {
			t.Fatalf("readback rejected: %d %v", n, err)
		}
	}
	plan, _ := parseChange("doris", "INSERT INTO events(id,note) VALUES(NULL,'x')")
	if _, err := directInsertKeyCount(ctx, db, "doris", tbl, plan); err == nil {
		t.Fatal("accepted NULL key")
	}

	exec("CREATE TABLE logs(id INTEGER,note TEXT)")
	exec("INSERT INTO logs VALUES (1,NULL),(1,'old'),(2,'other')")
	logs := table{Name: "logs"}
	c, _ := parseChange("doris", "DELETE FROM logs WHERE id=1")
	read := func() [32]byte {
		t.Helper()
		n, sum, err := directSnapshot(ctx, db, "doris", logs, c)
		if n != 2 || err != nil {
			t.Fatalf("snapshot: %d %v", n, err)
		}
		return sum
	}
	sum := read()
	exec("PRAGMA reverse_unordered_selects = ON")
	exec("UPDATE logs SET note='unrelated' WHERE id=2")
	if sum != read() {
		t.Fatal("row order or unrelated row changed the fingerprint")
	}
	exec("UPDATE logs SET note='new' WHERE note='old'")
	if sum == read() {
		t.Fatal("same-count drift undetected")
	}
	exec("WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i<999) INSERT INTO logs SELECT 1,'x' FROM ids")
	if _, _, err := directSnapshot(ctx, db, "doris", logs, c); err == nil {
		t.Fatal("oversized snapshot accepted")
	}
}
