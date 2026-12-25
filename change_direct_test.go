package main

import (
	"context"
	"database/sql"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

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

func TestDirectClickHouseIntegration(t *testing.T) {
	if os.Getenv("DATADECK_TEST_CLICKHOUSE") == "" {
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
	t.Cleanup(func() {
		_, _ = src.db.ExecContext(context.Background(), "DROP TABLE IF EXISTS dd_change_direct")
	})
	for _, stmt := range []string{
		"DROP TABLE IF EXISTS dd_change_direct",
		"CREATE TABLE dd_change_direct (id UInt64, name String, n Int64) ENGINE=MergeTree ORDER BY id",
		"INSERT INTO dd_change_direct VALUES (1,'a',10),(2,'b',20)",
	} {
		if _, err := src.db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("fixture %q: %v", stmt, err)
		}
	}
	setupChanges(t, h)
	for _, bad := range []string{
		"UPDATE dd_change_direct SET name='x' WHERE id=999",
		"UPDATE dd_change_direct SET id=9 WHERE id=1",
		"INSERT INTO dd_change_direct (id,name) VALUES (4,'d'); DROP TABLE dd_change_direct",
	} {
		if _, err := assessChange(ctx, src, bad); err == nil {
			t.Errorf("assessChange accepted %q", bad)
		}
	}
	runDirectOrder(t, h, src, "INSERT INTO dd_change_direct (id,name,n) VALUES (3,'c',30)")
	runDirectOrder(t, h, src, "UPDATE dd_change_direct SET name='z', n=11 WHERE id=1")
	runDirectOrder(t, h, src, "DELETE FROM dd_change_direct WHERE id=2")
	var count int64
	if err := src.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dd_change_direct").Scan(&count); err != nil || count != 2 {
		t.Fatalf("final ClickHouse rows = %d, err %v, want 2", count, err)
	}
	var name string
	var n int64
	if err := src.db.QueryRowContext(ctx, "SELECT name, n FROM dd_change_direct WHERE id=1").Scan(&name, &n); err != nil || name != "z" || n != 11 {
		t.Fatalf("updated ClickHouse row = %q/%d, err %v", name, n, err)
	}
}

func TestDirectDorisIntegration(t *testing.T) {
	if os.Getenv("DATADECK_TEST_DORIS") == "" {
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
	const dbName = "dd_doris_change_test"
	admin, err := openSource(ctx, config{Kind: "doris", Name: "doris-direct-admin", Host: host, Port: port, User: user, Password: pass, Database: "mysql"})
	if err != nil {
		t.Fatalf("open Doris admin: %v", err)
	}
	t.Cleanup(admin.close)
	for _, stmt := range []string{"DROP DATABASE IF EXISTS " + dbName, "CREATE DATABASE " + dbName} {
		if _, err := admin.db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("setup %q: %v", stmt, err)
		}
	}
	t.Cleanup(func() {
		_, _ = admin.db.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+dbName)
	})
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
		var execErr error
		for attempt := 0; attempt < 20; attempt++ {
			_, execErr = src.db.ExecContext(ctx, stmt)
			if execErr == nil {
				break
			}
			time.Sleep(time.Second)
		}
		if execErr != nil {
			t.Fatalf("seed %q: %v", stmt, execErr)
		}
	}
	setupChanges(t, h)
	for _, bad := range []string{
		"INSERT INTO u (id,name,n) VALUES (1,'dup',9)",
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
