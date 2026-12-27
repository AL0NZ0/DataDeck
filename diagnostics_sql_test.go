package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
)

func TestDiagnosticSQLViews(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	src := &source{Info: info{Kind: "clickhouse"}, db: db}
	for _, view := range []string{"", "loads", "slow LIMIT 1"} {
		if _, err := diagnosticSQL(t.Context(), src, view); err == nil || !strings.Contains(err.Error(), "不支持") {
			t.Fatalf("unsupported view accepted: %v", err)
		}
	}
	// An inaccessible system view must not expose the driver's error, SQL or
	// endpoint. Cancellation has a separate message from missing permissions.
	if _, err := diagnosticSQL(t.Context(), src, "slow"); err == nil || !strings.Contains(err.Error(), "权限") || strings.Contains(err.Error(), "query_log") {
		t.Fatalf("unsafe or missing metadata error: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := diagnosticSQL(ctx, src, "capacity"); err == nil || !strings.Contains(err.Error(), "取消") {
		t.Fatalf("cancellation lost: %v", err)
	}
}

func TestDiagnosticSQLProjection(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	collect := func(stmt string, spec sqlDiagnosticView) (result, error) {
		t.Helper()
		rows, err := db.Query(stmt)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		return collectSQLDiagnostic(rows, spec)
	}
	out, err := collect(`SELECT '192.0.2.4' AS Host, 'private-msg' AS ErrMsg, 'FOLLOWER' AS Role,
		'192.0.2.4_9010' AS Name, 0 AS IsMaster, 1 AS Alive, 1 AS "Join", '987654321012345678' AS ReplayedJournalId,
		'2026-01-01 00:00:00' AS LastHeartbeat, NULL AS LastStartTime`, dorisDiagnostics["frontends"])
	if err != nil || len(out.Rows) != 1 || out.Rows[0][1] != "FOLLOWER" || out.Rows[0][5] != "987654321012345678" || out.Rows[0][7] != nil {
		t.Fatal("FE metadata mapping failed", err)
	}
	raw, err := json.Marshal(out)
	if err != nil || strings.Contains(string(raw), "192.0.2") || strings.Contains(string(raw), "private") {
		t.Fatal("node address or diagnostic text leaked")
	}
	out, err = collect(`WITH RECURSIVE ids(i) AS (VALUES (1) UNION ALL SELECT i+1 FROM ids WHERE i<150)
		SELECT 'diag' AS tbl, i AS disk_bytes, i AS compressed, i AS uncompressed, 0 AS row_count, i AS parts FROM ids`, clickHouseDiagnostics["capacity"])
	if err != nil || !out.Truncated || len(out.Rows) != diagnosticSQLLimit || out.Rows[0][4] != uint64(0) {
		t.Fatal("row limit or legitimate zero value lost", err)
	}
	for _, bad := range []string{
		"SELECT 'diag' AS tbl",
		"SELECT 'diag' AS tbl, 1 AS disk_bytes, 1 AS compressed, 1 AS uncompressed, 1 AS row_count, NULL AS parts",
		"SELECT 'diag' AS tbl, 1 AS disk_bytes, 1 AS compressed, 1 AS uncompressed, -1 AS row_count, 2 AS parts",
	} {
		if out, err := collect(bad, clickHouseDiagnostics["capacity"]); err == nil || len(out.Rows) > 0 {
			t.Fatal("invalid metrics treated as a complete sample")
		}
	}
}

func TestDiagnosticSQLRedaction(t *testing.T) {
	for _, format := range []string{"id", "count", "number", "time", "pct", "size", "bool", "name", "mutation", "load", "state", "verb", "node", "progress"} {
		for _, raw := range []string{"private-key", "192.0.2.4", "SELECT login FROM private", "access_token", "https://example.invalid/"} {
			value, ok := sqlDiagnosticValue(format, raw)
			if ok && value == raw {
				t.Errorf("%s failed to redact an untrusted value", format)
			}
		}
	}
	for _, tc := range []struct{ format, raw, want string }{
		{"name", "events_2026", "events_2026"}, {"progress", "ETL:100%; LOAD:75%", "ETL:100%; LOAD:75%"},
		{"mutation", "mutation_8.txt", "mutation_8.txt"}, {"pct", "32.50 %", "32.5%"},
	} {
		if value, ok := sqlDiagnosticValue(tc.format, tc.raw); !ok || value != tc.want {
			t.Errorf("%s incorrectly mapped: %v", tc.format, value)
		}
	}
}
