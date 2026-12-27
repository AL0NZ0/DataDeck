//go:build integration && adapters

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDiagnosticClickHouse(t *testing.T) {
	cfg := config{Name: "diagnostic", Kind: "clickhouse", Host: "127.0.0.1", User: "ddtest", Password: rand.Text(), Database: "ddtest", Protocol: "native"}
	cfg.Port = startContainer(t, "clickhouse/clickhouse-server:25.3-alpine", 9000, []string{
		"CLICKHOUSE_USER=" + cfg.User, "CLICKHOUSE_PASSWORD=" + cfg.Password, "CLICKHOUSE_DB=" + cfg.Database,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	var src *source
	for ctx.Err() == nil {
		var err error
		src, err = openSource(ctx, cfg)
		if err == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if src == nil {
		t.Fatal("temporary ClickHouse unavailable")
	}
	defer src.close()
	// Generate a completed slow query on this private, throwaway database.
	// Flushing once here makes the real query_log projection deterministic.
	for _, stmt := range []string{
		"CREATE TABLE diag_probe (id UInt64) ENGINE=MergeTree ORDER BY id",
		"INSERT INTO diag_probe VALUES (1)",
		"SELECT sleep(2), sleep(1.9), sleep(1.6), 'private_literal'",
		"SYSTEM FLUSH LOGS",
	} {
		if _, err := src.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal("temporary ClickHouse fixture setup failed")
		}
	}
	for _, view := range []string{"capacity", "merges", "mutations", "slow"} {
		t.Run(view, func(t *testing.T) {
			out, err := diagnosticSQL(ctx, src, view)
			if err != nil {
				t.Fatal(err)
			}
			if len(out.Columns) == 0 || (view == "capacity" || view == "slow") && len(out.Rows) == 0 {
				t.Fatal("diagnostic data missing")
			}
			raw, err := json.Marshal(out)
			if err != nil || strings.Contains(string(raw), "private_literal") || strings.Contains(string(raw), "sleep(") {
				t.Fatal("diagnostic leaked SQL or literals")
			}
		})
	}
}

func TestDiagnosticDoris(t *testing.T) {
	if os.Getenv("DATADECK_TEST_DORIS") != "1" {
		t.Skip("requires an isolated local Doris FE + BE")
	}
	host, p, err := net.SplitHostPort(os.Getenv("DATADECK_TEST_DORIS_ADDR"))
	port, convErr := strconv.Atoi(p)
	if err != nil || convErr != nil || host != "127.0.0.1" {
		t.Fatal("Doris diagnostics integration requires an explicit loopback endpoint")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cfg := config{Name: "isolated", Kind: "doris", Host: host, Port: port, Database: "mysql",
		User: os.Getenv("DATADECK_TEST_DORIS_USER"), Password: os.Getenv("DATADECK_TEST_DORIS_PASSWORD")}
	admin, err := openSource(ctx, cfg)
	if err != nil {
		t.Fatal("temporary Doris unavailable")
	}
	defer admin.close()
	cfg.Database = "dd_diag_" + strings.ToLower(rand.Text())
	if _, err := admin.db.ExecContext(ctx, "CREATE DATABASE "+cfg.Database); err != nil {
		t.Fatal("Doris fixture database unavailable")
	}
	defer func() {
		if _, err := admin.db.ExecContext(ctx, "DROP DATABASE "+cfg.Database); err != nil {
			t.Error("Doris fixture cleanup failed")
		}
	}()
	src, err := openSource(ctx, cfg)
	if err != nil {
		t.Fatal("could not open Doris fixture")
	}
	defer src.close()
	for _, stmt := range []string{
		`CREATE TABLE probe (id INT NOT NULL) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1")`,
		"INSERT INTO probe VALUES (1)",
	} {
		if _, err := src.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal("Doris fixture setup failed")
		}
	}
	for _, view := range []string{"frontends", "backends", "tablets", "loads"} {
		t.Run(view, func(t *testing.T) {
			out, err := diagnosticSQL(ctx, src, view)
			if err != nil {
				t.Fatal(err)
			}
			if len(out.Rows) == 0 {
				t.Fatal("diagnostic data missing")
			}
			raw, err := json.Marshal(out)
			if err != nil || strings.Contains(string(raw), "http://") || strings.Contains(string(raw), "127.0.0.1") {
				t.Fatal("diagnostic contained a private address")
			}
			if view == "tablets" && !strings.Contains(string(raw), cfg.Database) {
				t.Fatal("fixture database absent from tablet health report")
			}
		})
	}
}
