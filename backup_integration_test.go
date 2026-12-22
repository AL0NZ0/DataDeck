//go:build integration

package main

import (
	"bytes"
	"context"
	"testing"
)

func testBackupAdapter(t *testing.T, ctx context.Context, src, dst *source) {
	h := &hub{sources: []*source{src, dst}}
	s, err := newSyncService(h, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	b := testBackups(t, h, t.TempDir())
	defer b.stop()
	run := func(db *source, stmt string, args ...any) {
		t.Helper()
		if _, err := db.db.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	sel := selection{Name: "dd_archive"}
	blob, param, comment := "BLOB", "?", " COMMENT '商品'"
	if src.Info.Kind == "postgres" {
		sel.Namespace = "public"
		blob, param, comment = "BYTEA", "$1", ""
	}
	run(src, "CREATE TABLE dd_archive (id BIGINT PRIMARY KEY, label VARCHAR(80) NOT NULL DEFAULT 'new'"+comment+", price DECIMAL(20,4), seen TIMESTAMP(3) NULL, payload "+blob+")")
	if src.Info.Kind == "postgres" {
		run(src, "COMMENT ON COLUMN dd_archive.label IS '商品'")
	}
	run(src, "CREATE INDEX dd_archive_label ON dd_archive (label DESC)")
	binary := []byte{0, 12, 255, 128, 0, 1}
	stamp := "2024-02-29 23:59:59.123"
	if src.Info.Kind == "mysql" {
		run(src, "SET SESSION time_zone = '+08:00'")
		stamp = "2024-03-01 07:59:59.123"
	}
	run(src, "INSERT INTO dd_archive VALUES (1,'商品''1',1234567890123456.1200,'"+stamp+"',"+param+"),(2,DEFAULT,NULL,NULL,NULL)", binary)
	if err = b.beginBackup(ctx, backupRequest{Source: src.Info.ID, Scope: "selected", Tables: []selection{sel}}); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	entry := b.Backups[0]
	for _, existing := range []bool{false, true} {
		if existing {
			run(dst, "UPDATE dd_archive SET label='stale' WHERE id=2")
		}
		p, err := b.preview(ctx, entry.ID, restoreRequest{Target: dst.Info.ID})
		if err != nil || len(p.Tables) != 1 || p.Tables[0].Existing != existing {
			t.Fatalf("preview: %v %+v", err, p.Tables)
		}
		if err = b.startRestore(syncConfirmation{Token: p.Token, Confirm: dst.Info.Name}); err != nil {
			t.Fatal(err)
		}
		awaitBackup(t, b, false)
		countRows(t, dst, "SELECT COUNT(*) FROM dd_archive WHERE label='new' AND price IS NULL AND seen IS NULL AND payload IS NULL", 1)
		var data []byte
		err = dst.db.QueryRowContext(ctx, "SELECT payload FROM dd_archive WHERE label='商品''1' AND price=1234567890123456.1200 AND seen='2024-02-29 23:59:59.123'").Scan(&data)
		if err != nil || !bytes.Equal(data, binary) {
			t.Fatalf("round-trip mismatch %v", err)
		}
		if existing && (b.Backups[0].Trigger != "safety" || b.Backups[0].Rows != 2) {
			t.Fatal("no rollback copy")
		}
	}
	tabs, err := chooseTables(ctx, dst, "selected", []selection{sel})
	if err != nil {
		t.Fatal(err)
	}
	shape, err := readShape(ctx, dst, tabs[0])
	if err != nil || len(shape.Indexes) != 2 || len(shape.Columns) != 5 || shape.Columns[1].Comment != "商品" {
		t.Fatalf("metadata: %v %+v", err, shape)
	}
	if dst.Info.Kind == "postgres" {
		run(dst, "CREATE TABLE archive_child (extra text) INHERITS (dd_archive)")
		if _, err = b.preview(ctx, entry.ID, restoreRequest{Target: dst.Info.ID}); err == nil {
			t.Fatal("accepted inherited destination")
		}
		for _, name := range []string{"dd_archive", "archive_child"} {
			if _, err = chooseTables(ctx, dst, "selected", []selection{{Namespace: "public", Name: name}}); err == nil {
				t.Fatal("accepted inheritance in source")
			}
		}
		run(dst, "DROP TABLE archive_child")
		run(dst, "ALTER TABLE dd_archive ENABLE ROW LEVEL SECURITY")
		if _, err = b.preview(ctx, entry.ID, restoreRequest{Target: dst.Info.ID}); err == nil {
			t.Fatal("accepted RLS destination")
		}
	} else {
		run(dst, "ALTER TABLE dd_archive MODIFY seen DATETIME(3)")
		if _, err = b.preview(ctx, entry.ID, restoreRequest{Target: dst.Info.ID}); err == nil {
			t.Fatal("accepted change of timestamp semantics")
		}
	}
}
