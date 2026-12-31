//go:build integration

package main

import (
	"context"
	"strings"
	"testing"
	"time"
)

// Hold a concurrent migration open until the approved repair is waiting.
// Its original widening must never become a scale reduction.
func testRepairLock(t *testing.T, parent context.Context, my, pg *source) {
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	exec := func(db *source, stmt string) {
		t.Helper()
		if _, err := db.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}

	exec(my, "CREATE TABLE widen_amount(id INT PRIMARY KEY,v DECIMAL(12,2))")
	exec(pg, "CREATE TABLE widen_amount(id INT PRIMARY KEY,v NUMERIC(8,2))")
	exec(pg, "INSERT INTO widen_amount VALUES(1,1.11)")
	h := &hub{sources: []*source{my, pg}}
	s := &syncService{h: h, ctx: ctx}
	h.jobs = s
	req := repairRequest{compareRequest: compareRequest{Source: my.Info.ID, Target: pg.Info.ID, Table: selection{Name: "widen_amount"}}, Kind: "schema"}
	preview, err := s.previewRepair(ctx, req)
	if err != nil {
		t.Fatal(err)
	}

	external, err := pg.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer external.Rollback()
	if _, err := external.ExecContext(ctx, "LOCK TABLE widen_amount IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.applyRepair(ctx, syncConfirmation{Token: preview.Token, Confirm: pg.Info.Name})
		done <- err
	}()
	for {
		var waiting bool
		if err := external.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE relation='widen_amount'::regclass AND NOT granted AND mode='AccessExclusiveLock')").Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatal("apply unexpectedly finished", err)
		case <-time.After(time.Millisecond * 50):
		}
	}
	if _, err := external.ExecContext(ctx, "ALTER TABLE widen_amount ALTER COLUMN v TYPE NUMERIC(20,6); UPDATE widen_amount SET v=19.123456"); err != nil {
		t.Fatal(err)
	}
	var dataLen int
	if err := external.QueryRowContext(ctx, "SELECT COUNT(*) FROM widen_amount WHERE v=19.123456").Scan(&dataLen); err != nil || dataLen != 1 {
		t.Fatal(err, dataLen)
	}
	if err := external.Commit(); err != nil {
		t.Fatal(err)
	}
	if e := <-done; e == nil || !strings.Contains(e.Error(), "锁表后目标结构已变化") {
		t.Fatalf("stale repair not rejected: %v", e)
	}
	countRows(t, pg, "SELECT COUNT(*) FROM information_schema.columns WHERE table_name='widen_amount' AND column_name='v' AND numeric_precision=20 AND numeric_scale=6", 1)
	countRows(t, pg, "SELECT COUNT(*) FROM widen_amount WHERE v=19.123456", 1)
}
