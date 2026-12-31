package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mattn/go-sqlite3"
)

func monitoredDemo(t *testing.T, spec syncSpec) (*source, *source, []copyPlan) {
	t.Helper()
	h, _ := testSync(t, "")
	src, dst := h.get(spec.Source), h.get(spec.Target)
	p, _, err := planSync(context.Background(), src, dst, spec)
	if err != nil {
		t.Fatal(err)
	}
	return src, dst, p
}

func TestMonitoredFullProgress(t *testing.T) {
	a, b, plans := monitoredDemo(t, demoSpec())
	var stages []string
	var batches []int64
	var previous int64
	runs, _, err := copyMonitored(context.Background(), a, b, plans, nil, func(p copyProgress) {
		stages = append(stages, p.Stage+"/"+p.Table)
		if p.Stage == "counting" {
			if p.Total != nil || b.writer.Stats().InUse != 0 {
				t.Fatal("target transaction opened during source count", p)
			}
			return
		}
		if p.Total == nil || *p.Total != 377 || p.Rows < previous || p.Rows > *p.Total {
			t.Fatal("invalid aggregate", p)
		}
		previous = p.Rows
		if p.Stage == "committing" {
			if p.Index != 0 || p.Rows != 377 {
				t.Fatal("invalid final progress", p)
			}
			return
		}
		index, total := 1, int64(360)
		if p.Table == "customers" {
			index, total = 2, 17
		}
		if p.Index != index || p.TableTotal != total || p.TableRows > total {
			t.Fatal("invalid table progress", p)
		}
		if p.Stage == "copying" && p.TableRows != 0 {
			batches = append(batches, p.Rows)
		}
	})
	if err != nil || len(runs) != 2 || !slices.Equal(batches, []int64{200, 360, 377}) {
		t.Fatal(err, runs, batches)
	}
	want := []string{"counting/orders", "counting/customers", "clearing/customers", "clearing/orders",
		"copying/orders", "verifying/orders", "copying/customers", "verifying/customers", "committing/"}
	if !slices.Equal(slices.Compact(stages), want) {
		t.Fatal(stages)
	}
}

func TestMonitoredIncrementalBounds(t *testing.T) {
	spec := demoSpec()
	spec.Mode = "incremental"
	spec.Tables[0].Cursor = "id"
	spec.Tables[1].Cursor = "created_at"
	a, b, plans := monitoredDemo(t, spec)
	var last string
	if err := a.db.QueryRow("SELECT CAST(MAX(created_at) AS TEXT) FROM customers").Scan(&last); err != nil {
		t.Fatal(err)
	}
	pos := map[string]string{plans[0].Key: "10358", plans[1].Key: last}
	check := func(p []copyPlan, want int64) {
		t.Helper()
		var final copyProgress
		_, next, err := copyMonitored(context.Background(), a, b, p, pos, func(event copyProgress) {
			if event.Stage == "clearing" {
				t.Fatal("incremental delete")
			}
			final = event
		})
		if err != nil || final.Stage != "committing" || final.Total == nil || *final.Total != want || final.Rows != want || next[plans[0].Key] != "10360" {
			t.Fatalf("progress=%+v want=%d next=%v err=%v", final, want, next, err)
		}
		pos = next
	}
	check(plans, 3) // two strict integer keys and an inclusive timestamp
	check(plans, 1)
	check(plans[:1], 0)
	countRows(t, b, "SELECT count(*) FROM orders", 2)
	if _, err := a.db.Exec("PRAGMA query_only=OFF; INSERT INTO orders(id) VALUES(10361); INSERT INTO customers(id) VALUES(33); PRAGMA query_only=ON"); err != nil {
		t.Fatal(err)
	}
	pos[plans[1].Key] = last
	var event copyProgress
	_, next, err := copyMonitored(context.Background(), a, b, plans, pos, func(p copyProgress) { event = p })
	if err == nil || retryableSyncError(err) || !strings.Contains(err.Error(), "NULL") || next != nil || event.Total == nil || *event.Total != 3 || event.TableTotal != 2 || event.Rows != 1 {
		t.Fatal(err, next, event)
	}
	countRows(t, b, "SELECT count(*) FROM orders", 2)
}

func TestMonitoredRollbackGate(t *testing.T) {
	a, b, plans := monitoredDemo(t, demoSpec())
	ctx := context.Background()
	// A shared-cache read lock on the second table forces a real temporary
	// SQLite failure after the first DELETE. Only the confirmed rollback
	// makes it safe to retry the whole attempt.
	if _, err := b.writer.Exec("INSERT INTO customers(id) VALUES(200)"); err != nil {
		t.Fatal(err)
	}
	lock, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	var count int
	if err := lock.QueryRow("SELECT COUNT(*) FROM orders").Scan(&count); err != nil {
		t.Fatal(err)
	}
	_, _, err = copyMonitored(ctx, a, b, plans, nil, nil)
	if !retryableSyncError(err) {
		t.Fatal("locked target not retryable", err)
	}
	if err = lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	countRows(t, b, "SELECT COUNT(*) FROM customers WHERE id=200", 1)
	if _, _, err = copyMonitored(ctx, a, b, plans, nil, nil); err != nil {
		t.Fatal(err)
	}
	// RAISE(ROLLBACK) terminates the transaction inside SQLite so that
	// the driver's explicit Rollback no longer receives confirmation.
	if _, err = b.writer.Exec("CREATE TRIGGER no_write BEFORE INSERT ON customers BEGIN SELECT RAISE(ROLLBACK,'private'); END"); err != nil {
		t.Fatal(err)
	}
	_, _, err = copyMonitored(ctx, a, b, plans, nil, nil)
	if !unknownSyncRollback(err) || retryableSyncError(err) || strings.Contains(err.Error(), "private") {
		t.Fatal(err)
	}
	countRows(t, b, "SELECT count(*) FROM customers", 17)
}

func TestMonitoredCommitGate(t *testing.T) {
	a, b, plans := monitoredDemo(t, demoSpec())
	// Deferred FK rejection happens only during Commit. Treat any error
	// at that boundary as unknown, even when a particular driver rolls back.
	_, err := b.writer.Exec(`PRAGMA foreign_keys=ON;
		CREATE TABLE parent(id INTEGER PRIMARY KEY);
		CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
		CREATE TRIGGER reject_commit AFTER INSERT ON customers BEGIN INSERT INTO child VALUES(1); END;`)
	if err != nil {
		t.Fatal(err)
	}
	var stage string
	runs, next, err := copyMonitored(context.Background(), a, b, plans, nil, func(p copyProgress) { stage = p.Stage })
	if stage != "committing" || runs != nil || next != nil || !unknownSyncCommit(err) || retryableSyncError(err) {
		t.Fatal(stage, runs, next, err)
	}
	countRows(t, b, "SELECT count(*) FROM orders", 0)
}

func TestMonitoredCancellation(t *testing.T) {
	a, b, plans := monitoredDemo(t, demoSpec())
	for _, stage := range []string{"counting", "clearing", "copying", "committing"} {
		ctx, cancel := context.WithCancel(context.Background())
		_, next, err := copyMonitored(ctx, a, b, plans, nil, func(p copyProgress) {
			if p.Stage == stage {
				cancel()
			}
		})
		cancel()
		uncertain := (stage == "copying" || stage == "committing") && unknownSyncRollback(err)
		if (!errors.Is(err, context.Canceled) && !uncertain) || next != nil || retryableSyncError(err) {
			t.Fatal(stage, err)
		}
		conn, err := b.writer.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		countRows(t, b, "SELECT count(*) FROM orders", 0)
	}
}

func TestSyncAutomaticRollbackAfterWriteRequiresReview(t *testing.T) {
	for _, mode := range []string{"full", "incremental"} {
		t.Run(mode, func(t *testing.T) {
			spec := demoSpec()
			if mode == "incremental" {
				spec.Mode = mode
				spec.Tables = []selection{{Name: "products", Cursor: "id"}}
			}
			a, b, plans := monitoredDemo(t, spec)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			_, next, err := copyMonitored(ctx, a, b, plans, nil, func(p copyProgress) {
				if p.Stage != "committing" {
					return
				}
				cancel()
				// Obtaining this single-slot writer forces database/sql's
				// asynchronous rollback to win over the explicit rollback.
				wait, stop := context.WithTimeout(t.Context(), 3*time.Second)
				defer stop()
				conn, err := b.writer.Conn(wait)
				if err != nil {
					t.Fatal(err)
				}
				conn.Close()
			})
			if !unknownSyncRollback(err) || next != nil || retryableSyncError(err) {
				t.Fatalf("unconfirmed rollback after %s: %v", mode, err)
			}
		})
	}
}

func TestSyncFailureClasses(t *testing.T) {
	for _, tc := range []struct {
		cause error
		retry bool
	}{
		{driver.ErrBadConn, true}, {io.ErrUnexpectedEOF, true}, {&net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, true},
		{&mysql.MySQLError{Number: 1213, Message: "private"}, true}, {&mysql.MySQLError{Number: 1205}, true},
		{&mysql.MySQLError{Number: 1062, Message: "private"}, false}, {&mysql.MySQLError{Number: 1045}, false},
		{&pgconn.PgError{Code: "40001"}, true}, {&pgconn.PgError{Code: "40P01"}, true}, {&pgconn.PgError{Code: "23505"}, false},
		{sqlite3.Error{Code: sqlite3.ErrBusy}, true}, {sqlite3.Error{Code: sqlite3.ErrConstraint}, false},
		{context.Canceled, false}, {context.DeadlineExceeded, false}, {errors.New("private timeout"), false},
		{errors.Join(context.Canceled, io.ErrUnexpectedEOF), false},
	} {
		safe := syncFailure("操作失败", fmt.Errorf("private: %w", tc.cause))
		if safe.Error() != "操作失败" || errors.Unwrap(safe) != nil || retryableSyncError(fmt.Errorf("table: %w", safe)) != tc.retry {
			t.Fatalf("cause %T, safe=%v retry=%t", tc.cause, safe, retryableSyncError(safe))
		}
	}
}

func TestTargetDriftStopsWholeBatch(t *testing.T) {
	a, b, plans := monitoredDemo(t, demoSpec())
	if _, err := b.writer.Exec("ALTER TABLE customers ADD COLUMN extra INTEGER; INSERT INTO customers(id,extra) VALUES(42,313)"); err != nil {
		t.Fatal(err)
	}
	_, next, err := copyMonitored(t.Context(), a, b, plans, nil, func(ev copyProgress) {
		if ev.Stage != "counting" {
			t.Fatalf("reached %s before checking all targets", ev.Stage)
		}
	})
	if !errors.Is(err, errSyncShapeChanged) || next != nil || retryableSyncError(err) {
		t.Fatalf("drift error %v, cursor %v", err, next)
	}
	countRows(t, b, "SELECT count(*) FROM customers WHERE extra=313", 1)
}
