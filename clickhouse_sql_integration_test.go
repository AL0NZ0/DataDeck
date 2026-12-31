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
	}, "--skip-log-bin") // Permit the test user's trigger on this disposable server without SUPER.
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
		`CREATE TABLE probe (id UInt64, alternate Nullable(UInt64), cal_day Date, recorded DateTime64(6,'Asia/Shanghai'),
			event_time DateTime('Asia/Shanghai'), amount Decimal(24,6), ratio Float32, weight Float64, enabled Bool, note Nullable(String))
			ENGINE=MergeTree ORDER BY id`,
		`INSERT INTO probe VALUES
			(18446744073709551615, NULL, '2026-01-02', '2026-01-02 00:04:05.678123', '2026-01-02 00:04:05', 123456789012345678.123400, 0.1, 0.001, 1, NULL),
			(42, 0, '2026-01-03', '2026-01-03 08:00:00.000000', '2026-01-03 08:00:00', -10.001230, -1.2, 0.3, 0, '')`,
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
		AND cal_day='2026-01-02' AND recorded='2026-01-01 16:04:05.678123' AND event_time='2026-01-01 16:04:05'
		AND amount=123456789012345678.123400 AND enabled AND note IS NULL`, 1)
	countRows(t, dst, "SELECT COUNT(*) FROM probe WHERE id=42 AND alternate=0 AND note='' AND NOT enabled", 1)

	exec := func(stmt string) {
		t.Helper()
		if _, err := dst.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	// A trigger installed after planning must stop the stale plan before
	// the first write, even when it would preserve the row count.
	plans, _, err := planSync(ctx, src, dst, spec)
	if err != nil {
		t.Fatal(err)
	}
	exec("UPDATE probe SET note='preserve'")
	if dst.Info.Kind == "postgres" {
		exec(`CREATE FUNCTION edit_probe() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.note := 'changed'; RETURN NEW; END $$`)
		exec("CREATE TRIGGER mutate BEFORE INSERT ON probe FOR EACH ROW EXECUTE FUNCTION edit_probe()")
	} else {
		exec("CREATE TRIGGER mutate BEFORE INSERT ON probe FOR EACH ROW SET NEW.note='changed'")
	}
	_, _, err = copyTables(ctx, src, dst, plans, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "触发器") || retryableSyncError(err) {
		t.Fatalf("expected non-retryable trigger rejection, got %v", err)
	}
	countRows(t, dst, "SELECT COUNT(*) FROM probe WHERE note='preserve'", 2)
	if dst.Info.Kind == "postgres" {
		exec("DROP TRIGGER mutate ON probe")
	} else {
		exec("DROP TRIGGER mutate")
	}
	alter := func(name, pg, mysql string) {
		if dst.Info.Kind == "postgres" {
			exec("ALTER TABLE probe ALTER COLUMN " + name + " TYPE " + pg)
		} else {
			exec("ALTER TABLE probe MODIFY COLUMN " + name + " " + mysql)
		}
	}
	for _, tc := range []struct{ name, pg, mysql, restorePG, restoreMy string }{
		{"recorded", "timestamp(3)", "datetime(3)", "timestamp(6)", "datetime(6)"},
		{"amount", "numeric(24,2)", "decimal(24,2)", "numeric(24,6)", "decimal(24,6)"},
		{"weight", "real", "float", "double precision", "double"},
		{"alternate", "numeric(20,1)", "bigint", "numeric(20,0)", "bigint unsigned"},
	} {
		alter(tc.name, tc.pg, tc.mysql)
		if _, _, err := planSync(ctx, src, dst, spec); err == nil || !strings.Contains(err.Error(), tc.name) {
			t.Fatalf("expected rejection for narrowed %s, got %v", tc.name, err)
		}
		if tc.name == "amount" {
			// Narrowing after planning rounds the copied value while row counts
			// still match. Verify that readback rolls back the whole replacement.
			_, next, err := copyTables(ctx, src, dst, plans, nil, nil)
			if err == nil || !strings.Contains(err.Error(), "结构已变化") || next != nil || retryableSyncError(err) {
				t.Fatalf("expected schema drift rejection: %v", err)
			}
			refreshTestTarget(t, ctx, dst, &plans[0])
			_, next, err = copyTables(ctx, src, dst, plans, nil, nil)
			if err == nil || next != nil || !strings.Contains(err.Error(), "回读值") || retryableSyncError(err) {
				t.Fatalf("expected non-retryable readback mismatch, got %v", err)
			}
			countRows(t, dst, "SELECT COUNT(*) FROM probe WHERE note='preserve'", 2)
		}
		alter(tc.name, tc.restorePG, tc.restoreMy)
	}
	if _, _, err := planSync(ctx, src, dst, spec); err != nil {
		t.Fatalf("restored target rejected: %v", err)
	}
	countRows(t, dst, "SELECT COUNT(*) FROM probe WHERE note='preserve'", 2)
}
