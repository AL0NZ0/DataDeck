//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// Only an ephemeral loopback server supplies counters. No external profiles,
// query logs or credentials enter this test.
func TestSlowHistoryEngines(t *testing.T) {
	for _, kind := range []string{"mysql", "postgres"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			c := config{Kind: kind, Name: "slow", Host: "127.0.0.1", Database: "slow_history", User: "root", Password: rand.Text()}
			sleep := "SLEEP"
			if kind == "mysql" {
				c.Port = startContainer(t, "mysql:8.4", 3306, []string{"MYSQL_DATABASE=" + c.Database, "MYSQL_ROOT_HOST=%", "MYSQL_ROOT_PASSWORD=" + c.Password})
			} else {
				sleep = "pg_sleep"
				c.User = "dba_fixture"
				c.Port = startContainer(t, "postgres:16-alpine", 5432, []string{"POSTGRES_DB=" + c.Database, "POSTGRES_USER=" + c.User, "POSTGRES_PASSWORD=" + c.Password}, "-c", "shared_preload_libraries=pg_stat_statements")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
			defer cancel()
			var src *source
			for ctx.Err() == nil {
				if conn, err := openSource(ctx, c); err == nil {
					src = conn
					break
				}
				time.Sleep(500 * time.Millisecond)
			}
			if src == nil {
				t.Fatal("temporary database unavailable")
			}
			defer src.close()
			run := func(q string) {
				t.Helper()
				if _, err := src.db.ExecContext(ctx, q); err != nil {
					t.Fatal("synthetic workload failed")
				}
			}
			if kind == "postgres" {
				run("CREATE EXTENSION pg_stat_statements")
			}

			s, err := newPerformance(&hub{sources: []*source{src}}, "")
			if err != nil {
				t.Fatal(err)
			}
			defer s.stop()
			// Drive the normal collector explicitly without a racing scheduler.
			s.cancel()
			s.wg.Wait()
			take := func(first bool) {
				t.Helper()
				if !first {
					time.Sleep(1050 * time.Millisecond)
				}
				r := s.tracker(src.Info.ID)
				r.busy = true
				if err := s.collect(ctx, src, r); err != nil {
					t.Fatal(err)
				}
			}
			run("SELECT " + sleep + "(0.04), 'fixture-private'")
			take(true)
			run("SELECT " + sleep + "(0.04), 'fixture-private'")
			take(false)
			if err := s.configure(src, true); err != nil {
				t.Fatal(err)
			}
			take(true)
			run("SELECT " + sleep + "(0.05), 'fixture-new'")
			run("SELECT " + sleep + "(0.06), 'fixture-private'")
			take(false)
			if err := s.configure(src, false); err != nil {
				t.Fatal(err)
			}
			report, err := s.slowReport(ctx, historyKey(src), time.Now(), slowFilter{window: 24 * time.Hour})
			if err != nil || report.Unkeyed == 0 || report.Intervals != 1 {
				t.Fatal("missing increments or incorrect recording boundary")
			}
			found := false
			for _, row := range report.Rows {
				if strings.Contains(strings.ToLower(row.Shape), "sleep") && row.Calls == 2 && row.MS >= 95 && row.Fingerprint != "" {
					found = true
				}
			}
			if !found {
				t.Fatal("expected both literal variants in a single redacted fingerprint")
			}
			raw, err := json.Marshal(report)
			if err != nil || strings.Contains(string(raw), "fixture-") {
				t.Fatal("literal leaked to report")
			}
			var count int
			if err := s.db.QueryRow("SELECT COUNT(*) FROM samples WHERE CAST(data AS TEXT) LIKE '%fixture-%'").Scan(&count); err != nil || count != 0 {
				t.Fatal("literal persisted")
			}
		})
	}
}
