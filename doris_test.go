package main

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

// Unit tests for the SelectDB / Doris integration. No Doris server is
// contacted: only pure validators, plan preconditions and SQL shaping.

func TestDorisConfigReadOnly(t *testing.T) {
	c := config{Kind: "doris", Name: "doris", Host: "127.0.0.1", Port: 9030, User: "root", Database: "demo"}
	if err := c.normalize(); err != nil {
		t.Fatalf("normalize doris: %v", err)
	}
	if c.Protocol != "" || c.SASL != "" {
		t.Errorf("doris must not keep clickhouse/kafka protocol fields: %+v", c)
	}
	c.Writable = true
	if err := c.normalize(); err != nil {
		t.Errorf("writable doris normalize = %v, want allowed", err)
	}
	if !c.Writable {
		t.Error("writable doris flag was cleared")
	}
	c.Writable = false
	c.Protocol = "native"
	if err := c.normalize(); err != nil {
		t.Fatalf("normalize doris again: %v", err)
	}
	if c.Protocol != "" {
		t.Errorf("doris protocol = %q, want empty", c.Protocol)
	}
}

func TestDorisAlertMetrics(t *testing.T) {
	want := map[string]bool{"unavailable": true, "latency": true, "connections": true, "usage": true, "active": true, "slowActive": true}
	got := alertMetrics("doris")
	if len(got) != len(want) {
		t.Fatalf("doris metrics = %d, want %d", len(got), len(want))
	}
	for _, m := range got {
		if !want[m.Key] {
			t.Errorf("unexpected doris metric %q", m.Key)
		}
		cfg := alertConfig{Name: "doris rule", Metric: m.Key, Op: m.Op, Threshold: m.Threshold, Severity: "warning"}
		if err := cfg.validate("doris"); err != nil {
			t.Errorf("doris metric %q rejected: %v", m.Key, err)
		}
	}
	bad := alertConfig{Name: "doris qps", Metric: "qps", Op: ">=", Threshold: 1, Severity: "warning"}
	if err := bad.validate("doris"); err == nil {
		t.Error("doris must not offer qps")
	}
}

func TestDorisLiveSQLShape(t *testing.T) {
	for _, tt := range []struct{ raw, want string }{
		{"SELECT id, name FROM orders WHERE id = 42", "SELECT id, name FROM orders WHERE id = ?"},
		{"SELECT `name` FROM `demo`.`orders` WHERE `id` = 7 LIMIT 10", "SELECT name FROM demo.orders WHERE id = ? LIMIT ?"},
		{"SELECT id FROM orders WHERE id = 1 -- comment\n", "SELECT id FROM orders WHERE id = ?"},
		{"SELECT password FROM users", "SELECT"},
		{"INSERT INTO orders VALUES (1)", "INSERT INTO orders VALUES (?)"},
	} {
		if got := liveSQL("doris", tt.raw); got != tt.want {
			t.Errorf("doris shape = %q, want %q", got, tt.want)
		}
	}
}

func TestDorisRestrictedGuards(t *testing.T) {
	doris := &source{Info: info{ID: "doris", Name: "doris", Kind: "doris", Database: "demo"}, db: &sql.DB{}}
	mysqlSrc := &source{Info: info{ID: "my1", Name: "my1", Kind: "mysql", Writable: true, Database: "app"}, db: &sql.DB{}}
	mysqlDst := &source{Info: info{ID: "my2", Name: "my2", Kind: "mysql", Writable: true, Database: "dw"}, db: &sql.DB{}}

	if doris.supportsDB("syncTarget") {
		t.Error("doris must not be treated as writable SQL")
	}
	if eligibleChange(doris) {
		t.Error("eligibleChange(doris) = true, want false")
	}
	if err := validReadPair(doris, mysqlDst); err != errDorisCompare {
		t.Errorf("validReadPair(doris, mysql) = %v, want %v", err, errDorisCompare)
	}
	if err := validReadPair(mysqlSrc, doris); err != errDorisCompare {
		t.Errorf("validReadPair(mysql, doris) = %v, want %v", err, errDorisCompare)
	}
	if err := validPair(doris, mysqlDst); err != errDorisCompare {
		t.Errorf("validPair(doris, mysql) = %v, want %v", err, errDorisCompare)
	}
	if err := validSyncPair(doris, mysqlDst); err != errDorisSync {
		t.Errorf("validSyncPair(doris, mysql) = %v, want %v", err, errDorisSync)
	}
	if err := validSyncPair(mysqlSrc, doris); err != errDorisSync {
		t.Errorf("validSyncPair(mysql, doris) = %v, want %v", err, errDorisSync)
	}
	if _, _, err := planSync(context.Background(), doris, mysqlDst, syncSpec{Name: "d", Source: "doris", Target: "my2", Mode: "full", Tables: []selection{{Name: "orders"}}}); err != errDorisSync {
		t.Errorf("planSync(doris) = %v, want %v", err, errDorisSync)
	}
	if _, err := openComparison(context.Background(), doris, mysqlDst, selection{Name: "orders"}); err != errDorisCompare {
		t.Errorf("openComparison(doris) = %v, want %v", err, errDorisCompare)
	}
	if _, err := chooseTables(context.Background(), doris, "all", nil); err != errDorisBackup {
		t.Errorf("chooseTables(doris) = %v, want %v", err, errDorisBackup)
	}
	if err := validRestore(backupEntry{Kind: "doris"}, doris); err != errDorisBackup {
		t.Errorf("validRestore(doris) = %v, want %v", err, errDorisBackup)
	}
	if err := validRestore(backupEntry{Kind: "mysql"}, doris); err != errDorisBackup {
		t.Errorf("validRestore(mysql backup -> doris) = %v, want %v", err, errDorisBackup)
	}
	if got, err := parseChange("doris", "INSERT INTO orders (id) VALUES (1)"); err != nil || got.statement("doris", table{Name: "orders"}) != "INSERT INTO `orders` (`id`) VALUES (?)" {
		t.Errorf("parseChange(doris) = %+v, %v; want backtick-quoted statement", got, err)
	}
	if _, err := assessChange(context.Background(), doris, "INSERT INTO orders (id) VALUES (1)"); err != readOnlyChange {
		t.Errorf("assessChange(read-only doris) = %v, want %v", err, readOnlyChange)
	}
	writable := &source{Info: info{ID: "doris", Name: "doris", Kind: "doris", Database: "demo", Writable: true}, db: &sql.DB{}}
	if !eligibleChange(writable) {
		t.Error("eligibleChange(writable doris) = false, want true")
	}
	if _, err := readShape(context.Background(), doris, table{Name: "orders"}); err == nil || !strings.Contains(err.Error(), "暂不支持") {
		t.Errorf("readShape(doris) = %v, want unsupported error", err)
	}
	if _, err := explainQuery(context.Background(), doris, "SELECT 1"); err == nil || !strings.Contains(err.Error(), "不支持 SQL 执行计划") {
		t.Errorf("explainQuery(doris) = %v, want unsupported error", err)
	}
}

func TestDorisAutomationRestrictions(t *testing.T) {
	doris := &source{Info: info{ID: "doris", Name: "doris", Kind: "doris", Database: "demo"}, db: &sql.DB{}}
	mysqlDst := &source{Info: info{ID: "my2", Name: "my2", Kind: "mysql", Writable: true, Database: "dw"}, db: &sql.DB{}}

	check := automationSpec{Name: "doris count", Kind: "sql", Source: "doris", Schedule: schedule{Type: "interval", Minutes: 1},
		SQL: "SELECT COUNT(*) FROM orders", Measure: "scalar", Op: ">=", Limit: 1}
	if err := check.validate(doris, nil); err != nil {
		t.Fatalf("doris SQL automation check rejected: %v", err)
	}
	compare := automationSpec{Name: "doris compare", Kind: "compare", Source: "doris", Target: "my2",
		Tables: []selection{{Name: "orders"}}, Schedule: schedule{Type: "daily", At: "09:05"}}
	if err := compare.validate(doris, mysqlDst); err == nil || !strings.Contains(err.Error(), "数据比对") {
		t.Errorf("doris compare validation = %v, want unsupported error", err)
	}
	replication := automationSpec{Name: "doris replication", Kind: "replication", Source: "doris", Schedule: schedule{Type: "interval", Minutes: 5}}
	if err := replication.validate(doris, nil); err == nil || !strings.Contains(err.Error(), "复制监控") {
		t.Errorf("doris replication validation = %v, want unsupported error", err)
	}
}
