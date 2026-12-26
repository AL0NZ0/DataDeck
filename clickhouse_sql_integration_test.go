//go:build integration && adapters

package main

import (
	"context"
	"crypto/rand"
	"strings"
	"testing"
	"time"
)

// The ClickHouse image is optional. All servers run in disposable local
// containers, with no endpoint overrides or credentials from existing profiles.
func TestClickHouseSQLSync(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 110*time.Second)
	defer cancel()
	ch := config{Kind: "clickhouse", Name: "ch", Host: "127.0.0.1", User: "ddtest", Password: rand.Text(), Database: "ddsync", Protocol: "native"}
	ch.Port = startContainer(t, "clickhouse/clickhouse-server:25.3-alpine", 9000, []string{
		"CLICKHOUSE_USER=" + ch.User, "CLICKHOUSE_PASSWORD=" + ch.Password, "CLICKHOUSE_DB=" + ch.Database,
	})
	pg := config{Kind: "postgres", Name: "pg", Host: "127.0.0.1", User: "ddtest", Password: rand.Text(), Database: "ddsync", Writable: true}
	pg.Port = startContainer(t, "postgres:16-alpine", 5432, []string{
		"POSTGRES_USER=" + pg.User, "POSTGRES_PASSWORD=" + pg.Password, "POSTGRES_DB=" + pg.Database,
	})
	my := config{Kind: "mysql", Name: "my", Host: "127.0.0.1", User: "ddtest", Password: rand.Text(), Database: "ddsync", Writable: true}
	my.Port = startContainer(t, "mysql:8.4", 3306, []string{
		"MYSQL_USER=" + my.User, "MYSQL_PASSWORD=" + my.Password, "MYSQL_DATABASE=" + my.Database, "MYSQL_ROOT_PASSWORD=" + rand.Text(),
	})
	open := func(t *testing.T, cfg config) *source {
		t.Helper()
		for ctx.Err() == nil {
			src, err := openSource(ctx, cfg)
			if err == nil {
				t.Cleanup(src.close)
				return src
			}
			time.Sleep(500 * time.Millisecond)
		}
		t.Fatalf("temporary %s did not become ready", cfg.Kind)
		return nil
	}
	src := open(t, ch)
	for _, stmt := range []string{
		`CREATE TABLE probe (id UInt64, alternate Nullable(UInt64), cal_day Date, recorded DateTime64(6,'Asia/Shanghai'), event_time DateTime('Asia/Shanghai')) ENGINE=MergeTree ORDER BY id`,
		`INSERT INTO probe VALUES (18446744073709551615, NULL, '2026-01-02', '2026-01-02 00:04:05.678123', '2026-01-02 00:04:05')`,
	} {
		if _, err := src.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal("failed to seed temporary ClickHouse", err)
		}
	}
	for _, cfg := range []config{pg, my} {
		t.Run(cfg.Kind, func(t *testing.T) {
			checkClickHouseSQLSync(t, ctx, src, open(t, cfg))
		})
	}
}

func checkClickHouseSQLSync(t *testing.T, ctx context.Context, src, dst *source) {
	h := &hub{sources: []*source{src, dst}}
	s, err := newSyncService(h, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	req := ddlRequest{Source: src.Info.ID, Target: dst.Info.ID, Tables: []selection{{Name: "probe"}}}
	preview, err := s.previewDDL(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.applyDDL(ctx, syncConfirmation{Token: preview.Token, Confirm: dst.Info.Name}); n != 1 || err != nil {
		t.Fatalf("apply preview: %d %v", n, err)
	}
	spec := syncSpec{Name: "mirror", Source: req.Source, Target: req.Target, Mode: "full", Tables: req.Tables, Schedule: schedule{Type: "manual"}}
	id, err := s.put(ctx, "", spec)
	if err != nil {
		t.Fatal(err)
	}
	token, err := s.action(id, "run", syncConfirmation{})
	if err != nil || token == "" {
		t.Fatalf("sync challenge: %v", err)
	}
	if _, err := s.action(id, "run", syncConfirmation{Token: token, Confirm: dst.Info.Name}); err != nil {
		t.Fatal(err)
	}
	waitRun(t, s, "success")
	countRows(t, dst, `SELECT COUNT(*) FROM probe WHERE id=18446744073709551615 AND alternate IS NULL
		AND cal_day='2026-01-02' AND recorded='2026-01-01 16:04:05.678123' AND event_time='2026-01-01 16:04:05'`, 1)

	if dst.Info.Kind != "postgres" {
		return
	}
	// information_schema returns data_type=numeric even after a precision
	// change. The planner must detect a narrowed nullable column before DELETE.
	if _, err := dst.db.ExecContext(ctx, "ALTER TABLE probe ALTER COLUMN alternate TYPE numeric(20,1)"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := planSync(ctx, src, dst, spec); err == nil || !strings.Contains(err.Error(), "UInt64") {
		t.Fatalf("narrowed numeric column accepted: %v", err)
	}
}
