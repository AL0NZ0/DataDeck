//go:build integration

package main

import (
	"bytes"
	"context"
	"errors"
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
	t.Run("write-drift", func(t *testing.T) { testBackupWriteDrift(t, ctx, b, dst) })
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

func testBackupWriteDrift(t *testing.T, ctx context.Context, b *backupService, dst *source) {
	run := func(stmt string) {
		t.Helper()
		if _, err := dst.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	sel := selection{Name: "dd_write"}
	if dst.Info.Kind == "postgres" {
		sel.Namespace = "public"
	}
	run("CREATE TABLE dd_write (id BIGINT PRIMARY KEY, amount INTEGER)")
	defer run("DROP TABLE dd_write")
	run("INSERT INTO dd_write VALUES (1,5)")
	entry, err := b.capture(ctx, dst, backupRequest{Source: dst.Info.ID, Scope: "selected", Tables: []selection{sel}}, "manual", "")
	if err != nil {
		t.Fatal(err)
	}
	// A valid change must succeed and leave a row distinguishable from the archive.
	valid, err := assessChange(ctx, dst, "UPDATE dd_write SET amount=7 WHERE id=1")
	if err != nil {
		t.Fatal(err)
	}
	if n, _, err := valid.apply(ctx, dst); err != nil || n != 1 {
		t.Fatalf("unchanged target: rows=%d err=%v", n, err)
	}
	const preserved = "SELECT COUNT(*) FROM dd_write WHERE id=1 AND amount=7"
	rejectRestore := func(mutate func()) {
		t.Helper()
		p, err := b.preview(ctx, entry.ID, restoreRequest{Target: dst.Info.ID})
		if err != nil {
			t.Fatal(err)
		}
		b.mu.Lock()
		ticket := b.tickets[p.Token]
		delete(b.tickets, p.Token)
		b.mu.Unlock()
		mutated := false
		_, err = b.restoreArchive(ctx, dst, entry, ticket, func(tables []selection, safetyID string) error {
			if len(tables) != 1 || tables[0].Name != sel.Name || safetyID == "" {
				t.Fatal("missing protected restore scope")
			}
			mutate()
			mutated = true
			return nil
		})
		if !mutated || err == nil || errors.Is(err, errRestoreUnknown) {
			t.Fatalf("restore after metadata change: mutated=%v err=%v", mutated, err)
		}
		countRows(t, dst, preserved, 1)
	}
	rejectChange := func(mutate func()) {
		t.Helper()
		a, err := assessChange(ctx, dst, "UPDATE dd_write SET amount=8 WHERE id=1")
		if err != nil {
			t.Fatal(err)
		}
		mutate()
		if _, _, err := a.apply(ctx, dst); err == nil || errors.Is(err, errChangeUnknown) {
			t.Fatalf("change after metadata change: %v", err)
		}
		countRows(t, dst, preserved, 1)
	}

	// The new nullable column leaves the original row fingerprint untouched.
	addColumn := func() { run("ALTER TABLE dd_write ADD COLUMN extra INTEGER") }
	rejectRestore(addColumn)
	run("ALTER TABLE dd_write DROP COLUMN extra")
	rejectChange(addColumn)
	run("ALTER TABLE dd_write DROP COLUMN extra")
	defer run("DROP TABLE IF EXISTS dd_detail")
	rejectRestore(func() {
		run("CREATE TABLE dd_detail (pid BIGINT, FOREIGN KEY(pid) REFERENCES dd_write(id) ON DELETE CASCADE)")
		run("INSERT INTO dd_detail VALUES (1)")
	})
	countRows(t, dst, "SELECT COUNT(*) FROM dd_detail WHERE pid=1", 1)
	run("DROP TABLE dd_detail")
	if dst.Info.Kind == "mysql" {
		rejectChange(func() { run("ALTER TABLE dd_write ENGINE=MyISAM") })
		return
	}
	run("CREATE TABLE dd_change_log (pid BIGINT)")
	defer run("DROP TABLE dd_change_log")
	run("CREATE FUNCTION dd_log_change() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO dd_change_log VALUES(NEW.id); RETURN NEW; END $$")
	defer run("DROP FUNCTION dd_log_change()")
	defer run("DROP TRIGGER IF EXISTS dd_changed ON dd_write")
	rejectChange(func() {
		run("CREATE TRIGGER dd_changed AFTER UPDATE ON dd_write FOR EACH ROW EXECUTE FUNCTION dd_log_change()")
	})
	countRows(t, dst, "SELECT COUNT(*) FROM dd_change_log", 0)
}
