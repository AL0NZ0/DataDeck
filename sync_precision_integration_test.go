//go:build integration

package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Called with the existing disposable MySQL/PostgreSQL pairs. Use a separate
// table per direction, including a composite primary key and two copy batches.
func testSyncPrecision(t *testing.T, ctx context.Context, src, dst *source) {
	name := "precision_" + src.Info.Kind + "_" + dst.Info.Kind
	exec := func(db *source, stmt string) {
		t.Helper()
		if _, err := db.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal("precision fixture setup failed", err)
		}
	}
	for _, db := range []*source{src, dst} {
		exec(db, "CREATE TABLE "+name+" (tenant INT NOT NULL, id INT NOT NULL, amount DECIMAL(14,4), changed TIMESTAMP(6), PRIMARY KEY(tenant,id))")
	}
	values := make([]string, 201)
	for i := range values {
		values[i] = fmt.Sprintf("(%d,%d,NULL,'2026-01-02 03:04:05.123456')", i%2, i)
	}
	values[200] = "(0,200,12.3456,NULL)"
	exec(src, "INSERT INTO "+name+" VALUES "+strings.Join(values, ","))
	col := func(column, typ string) {
		if dst.Info.Kind == "mysql" {
			exec(dst, "ALTER TABLE "+name+" MODIFY "+column+" "+typ)
		} else {
			exec(dst, "ALTER TABLE "+name+" ALTER COLUMN "+column+" TYPE "+typ)
		}
	}
	for _, mode := range []string{"full", "incremental"} {
		t.Run(mode, func(t *testing.T) {
			spec := syncSpec{Mode: mode, Tables: []selection{{Name: name}}}
			if src.Info.Kind == "postgres" {
				spec.Tables[0].Namespace = "public"
			}
			if mode == "incremental" {
				spec.Tables[0].Cursor = "id"
			}
			exec(dst, "DELETE FROM "+name)
			exec(dst, "INSERT INTO "+name+" VALUES(9,500,1,NULL)")
			col("changed", "TIMESTAMP(3)")
			if _, _, err := planSync(ctx, src, dst, spec); err == nil || !strings.Contains(err.Error(), "精度") {
				t.Fatalf("timestamp narrowing accepted: %v", err)
			}
			col("changed", "TIMESTAMP(6)")
			plans, _, err := planSync(ctx, src, dst, spec)
			if err != nil {
				t.Fatal(err)
			}
			col("amount", "DECIMAL(14,2)")
			if _, _, err := planSync(ctx, src, dst, spec); err == nil || !strings.Contains(err.Error(), "精度") {
				t.Fatalf("decimal narrowing accepted: %v", err)
			}
			// Simulate a change after preflight. The last row rounds without
			// changing the count. Roll back the first batch as well as the last.
			_, next, err := copyTables(ctx, src, dst, plans, nil, nil)
			if err == nil || !strings.Contains(err.Error(), "结构已变化") || next != nil || retryableSyncError(err) {
				t.Fatalf("expected schema drift rejection: %v", err)
			}
			refreshTestTarget(t, ctx, dst, &plans[0])
			_, next, err = copyTables(ctx, src, dst, plans, nil, nil)
			if err == nil || next != nil || !strings.Contains(err.Error(), "回读值") || retryableSyncError(err) {
				t.Fatalf("expected readback rollback: %v", err)
			}
			countRows(t, dst, "SELECT COUNT(*) FROM "+name, 1)
			countRows(t, dst, "SELECT COUNT(*) FROM "+name+" WHERE tenant=9 AND id=500", 1)
			col("amount", "DECIMAL(16,6)")
			plans, _, err = planSync(ctx, src, dst, spec)
			if err != nil {
				t.Fatal(err)
			}
			rows, next, err := copyTables(ctx, src, dst, plans, nil, nil)
			if err != nil || rows[0].Rows != 201 {
				t.Fatalf("safe widening failed: %v", err)
			}
			countRows(t, dst, "SELECT COUNT(*) FROM "+name+" WHERE amount=12.3456 AND changed IS NULL", 1)
			if mode == "incremental" {
				if next[plans[0].Key] != "200" {
					t.Fatal("wrong cursor")
				}
				countRows(t, dst, "SELECT COUNT(*) FROM "+name, 202)
			} else {
				countRows(t, dst, "SELECT COUNT(*) FROM "+name, 201)
			}
		})
	}
}

// Bypass only the metadata guard to independently exercise the last line of
// defense against coercion during row writes.
func refreshTestTarget(t *testing.T, ctx context.Context, dst *source, p *copyPlan) {
	t.Helper()
	tables, err := loadTables(ctx, dst)
	if err != nil {
		t.Fatal(err)
	}
	p.To = tables[tableKey(p.To.Namespace, p.To.Name)]
	p.target, err = readSyncTarget(ctx, dst.db, dst.Info.Kind, p.To)
	if err != nil {
		t.Fatal(err)
	}
}
