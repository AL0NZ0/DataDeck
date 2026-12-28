//go:build integration

package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func checkOpenTransaction(t *testing.T, ctx context.Context, src *source, id, private string) {
	t.Helper()
	rows, err := transactions(ctx, src, true)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(rows)
	if strings.Contains(string(raw), private) {
		t.Fatal("raw literal in transaction report")
	}
	for _, row := range rows {
		if row.ID == id && row.Seconds >= 0 {
			return
		}
	}
	t.Fatal("transaction holding a lock is missing")
}

func checkPerformanceAdapter(t *testing.T, ctx context.Context, src *source, read string, verifyCycle bool) {
	t.Helper()
	initial := samplePerformance(ctx, src)
	if _, ok := initial.Values["capacity"]; !ok || len(initial.Sessions)+len(initial.Locks) > 0 {
		t.Fatal("missing size or detailed data in background sample")
	}
	if src.Info.Kind == "redis" {
		if initial.Values["capacity"] <= 0 {
			t.Fatal("redis memory missing")
		}
		if limit, ok := initial.Values["capacityLimit"]; !ok || limit != 0 {
			t.Fatal("expected the disposable Redis instance to report an unset maxmemory")
		}
		return
	}
	nodes, err := explainQuery(ctx, src, read+" AND 'unmatched'='private_literal'")
	if err != nil || len(nodes) == 0 {
		t.Fatal("no query plan", err)
	}
	raw, _ := json.Marshal(nodes)
	if strings.Contains(string(raw), "private_literal") {
		t.Fatal("query predicate leaked")
	}
	if !verifyCycle {
		if _, ok := initial.Values["deadlocks"]; !ok && initial.Issues["deadlocks"] == "" {
			t.Fatal("missing counter not reported")
		}
		return
	}
	if _, ok := initial.Values["deadlocks"]; !ok {
		t.Fatal("missing deadlock counter")
	}

	// A disposable pair of rows and independent connections give both engines
	// a real lock cycle. Always drop the fixture before the schema test.
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := src.db.ExecContext(ctx, "CREATE TABLE perf_cycle (id INTEGER PRIMARY KEY, v INTEGER)"); err != nil {
		t.Fatal("cannot create test table")
	}
	defer src.db.ExecContext(ctx, "DROP TABLE perf_cycle")
	if _, err := src.db.ExecContext(ctx, "INSERT INTO perf_cycle VALUES (1,0),(2,0)"); err != nil {
		t.Fatal("cannot seed table")
	}
	a, err := src.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Rollback()
	b, err := src.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Rollback()
	const left = "UPDATE perf_cycle SET v=1 WHERE id=1"
	const right = "UPDATE perf_cycle SET v=2 WHERE id=2"
	if _, err = a.ExecContext(ctx, left); err != nil {
		t.Fatal("first lock failed")
	}
	if _, err = b.ExecContext(ctx, right); err != nil {
		t.Fatal("second lock failed")
	}
	done := make(chan error, 2)
	go func() { _, err := a.ExecContext(ctx, right); done <- err }()
	go func() { _, err := b.ExecContext(ctx, left); done <- err }()
	e1, e2 := <-done, <-done
	if (e1 == nil) == (e2 == nil) || ctx.Err() != nil {
		t.Fatal("expected one deadlock victim")
	}
	a.Rollback()
	b.Rollback()
	for i := 0; i < 24; i++ {
		time.Sleep(200 * time.Millisecond)
		snap := samplePerformance(ctx, src)
		if difference(initial, snap).Values["deadlockDelta"] >= 1 {
			return
		}
	}
	t.Fatal("no new deadlock observed")
}
