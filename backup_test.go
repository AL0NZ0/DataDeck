package main

import (
	"context"
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testBackups(t *testing.T, h *hub, dir string) *backupService {
	t.Helper()
	for _, key := range []string{"ENDPOINT", "BUCKET", "REGION", "PREFIX", "ACCESS_KEY", "SECRET_KEY", "SESSION_TOKEN"} {
		t.Setenv("DATADECK_S3_"+key, "")
	}
	b, err := newBackupService(h, dir)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func awaitBackup(t *testing.T, b *backupService, wantError bool) backupOutcome {
	t.Helper()
	end := time.Now().Add(12 * time.Second)
	for time.Now().Before(end) {
		b.mu.Lock()
		done, last := b.active == nil, b.Last
		b.mu.Unlock()
		if done {
			if last == nil || (last.Error != "") != wantError {
				t.Fatalf("unexpected backup result %+v", last)
			}
			return *last
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("backup timeout")
	return backupOutcome{}
}

func TestBackupRestoreConfirmation(t *testing.T) {
	ctx := context.Background()
	h, _ := testSync(t, "")
	b := testBackups(t, h, t.TempDir())
	dst := h.get("sync_demo")
	if err := b.beginBackup(ctx, backupRequest{Source: "shop_demo", Scope: "all"}); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	entry := b.Backups[0]
	st, err := os.Stat(b.path(entry.ID))
	if err != nil || st.Mode().Perm() != 0600 || st.Size() != entry.Bytes || len(entry.SHA256) != 64 || entry.Rows < 360 || len(entry.Tables) != 10 {
		t.Fatalf("archive metadata %v %+v", err, entry)
	}
	for _, invalid := range []restoreRequest{{Target: "shop_demo"}, {Target: "invalid"}, {Target: "sync_demo", Tables: []selection{{Name: "unknown"}}}, {Target: "sync_demo", Tables: []selection{{Name: "products"}, {Name: "products"}}}} {
		if _, err = b.preview(ctx, entry.ID, invalid); err == nil {
			t.Fatal("accepted invalid target or selection")
		}
	}
	req := restoreRequest{Target: "sync_demo", Tables: []selection{{Name: "products"}, {Name: "inventory"}}}
	preview := func(id string, r restoreRequest) syncConfirmation {
		t.Helper()
		p, err := b.preview(ctx, id, r)
		if err != nil {
			t.Fatal(err)
		}
		if id == entry.ID && len(r.Tables) == 2 && (len(p.Tables) != 2 || p.Tables[0].Existing == p.Tables[1].Existing) {
			t.Fatal("bad restore scope")
		}
		return syncConfirmation{Token: p.Token, Confirm: dst.Info.Name}
	}
	c := preview(entry.ID, req)
	if b.startRestore(syncConfirmation{Token: c.Token, Confirm: "wrong"}) == nil || b.startRestore(c) == nil {
		t.Fatal("accepted wrong confirmation or replay")
	}
	c = preview(entry.ID, req)
	b.mu.Lock()
	ticket := b.tickets[c.Token]
	ticket.expires = time.Now().Add(-time.Minute)
	b.tickets[c.Token] = ticket
	b.mu.Unlock()
	if b.startRestore(c) == nil {
		t.Fatal("expired ticket")
	}
	c = preview(entry.ID, req)
	if _, err = dst.writer.Exec("UPDATE products SET price=2011 WHERE id=2"); err != nil {
		t.Fatal(err)
	}
	if err = b.startRestore(c); err != nil {
		t.Fatal(err)
	}
	if out := awaitBackup(t, b, true); !strings.Contains(out.Error, "重新预览") {
		t.Fatal(out.Error)
	}
	countRows(t, dst, "SELECT count(*) FROM sqlite_master WHERE name='inventory'", 0)
	countRows(t, dst, "SELECT price FROM products WHERE id=2", 2011)
	if len(b.Backups) != 1 {
		t.Fatal("unexpected protection copy on changed target")
	}
	if _, err = dst.writer.Exec("CREATE TRIGGER reject_restore BEFORE INSERT ON products BEGIN SELECT RAISE(ABORT,'reject'); END"); err != nil {
		t.Fatal(err)
	}
	if err = b.startRestore(preview(entry.ID, req)); err != nil {
		t.Fatal(err)
	}
	if out := awaitBackup(t, b, true); !strings.Contains(out.Error, "回滚") {
		t.Fatal(out.Error)
	}
	countRows(t, dst, "SELECT count(*) FROM sqlite_master WHERE name='inventory'", 0)
	countRows(t, dst, "SELECT price FROM products WHERE id=2", 2011)
	if _, err = dst.writer.Exec("DROP TRIGGER reject_restore"); err != nil {
		t.Fatal(err)
	}
	c = preview(entry.ID, req)
	if err = b.startRestore(c); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	if b.startRestore(c) == nil {
		t.Fatal("replay accepted")
	}
	countRows(t, dst, "SELECT price FROM products WHERE id=2", 1899)
	countRows(t, dst, "SELECT count(*) FROM products WHERE id=99", 0)
	countRows(t, dst, "SELECT count(*) FROM inventory WHERE quantity>0", 4)
	safety := b.Backups[0]
	if safety.Trigger != "safety" || len(safety.Tables) != 1 || safety.Tables[0].Name != "products" {
		t.Fatal("safety missing")
	}
	if err = b.startRestore(preview(safety.ID, restoreRequest{Target: dst.Info.ID})); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	countRows(t, dst, "SELECT price FROM products WHERE id=2", 2011)
	countRows(t, dst, "SELECT count(*) FROM products WHERE id=99", 1)
	c = preview(entry.ID, restoreRequest{Target: dst.Info.ID, Tables: []selection{{Name: "products"}}})
	if err = os.WriteFile(b.path(entry.ID), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = b.startRestore(c); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, true)
	if _, err = b.preview(ctx, entry.ID, req); err == nil {
		t.Fatal("corrupt file")
	}
	countRows(t, dst, "SELECT price FROM products WHERE id=2", 2011)
}

func TestBackupScheduleRetentionAndRestart(t *testing.T) {
	h, _ := testSync(t, "")
	dir := t.TempDir()
	b := testBackups(t, h, dir)
	ctx := context.Background()
	req := backupRequest{Source: "shop_demo", Scope: "selected", Tables: []selection{{Name: "products"}}}
	if err := b.beginBackup(ctx, req); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	manual := b.Backups[0]
	plan := backupSchedule{backupRequest: req, At: time.Now().Add(time.Hour).Format("15:04"), Keep: 1}
	bad := plan
	bad.Keep = 0
	if b.addPlan(ctx, bad) == nil {
		t.Fatal("accepted keep=0")
	}
	if err := b.addPlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	id := b.Plans[0].ID
	run := func() {
		b.tick(time.Now().Add(25 * time.Hour))
		awaitBackup(t, b, false)
		if len(b.Backups) != 2 || b.Backups[0].PlanID != id || b.Backups[1].ID != manual.ID {
			t.Fatal("wrong retention scope")
		}
	}
	run()
	old := b.Backups[0].ID
	run()
	if _, err := os.Stat(b.path(old)); !os.IsNotExist(err) {
		t.Fatal("orphan after retention")
	}
	if err := b.protection(true); err != nil {
		t.Fatal(err)
	}
	b.stop()
	h2, _ := testSync(t, "")
	next := testBackups(t, h2, dir)
	if len(next.Plans) != 1 || next.Plans[0].Enabled || next.Plans[0].Next != nil || !next.ProtectWrites || len(next.Backups) != 2 {
		t.Fatal("restart changed catalog or enabled plan")
	}
	if err := next.planAction(id, "enable"); err != nil {
		t.Fatal(err)
	}
	if err := next.planAction(id, "pause"); err != nil {
		t.Fatal(err)
	}
	if err := next.planAction(id, "delete"); err != nil {
		t.Fatal(err)
	}
	if len(next.Backups) != 2 {
		t.Fatal("deleting plan deleted backups")
	}
}

func TestFullSyncBackupGuard(t *testing.T) {
	h, s := testSync(t, "")
	b := testBackups(t, h, t.TempDir())
	if err := b.protection(true); err != nil {
		t.Fatal(err)
	}
	id, err := s.put(context.Background(), "", demoSpec())
	if err != nil {
		t.Fatal(err)
	}
	runJob(t, s, id, "run")
	waitRun(t, s, "success")
	if len(b.Backups) != 1 || b.Backups[0].Trigger != "safety" || len(b.Backups[0].Tables) != 2 || b.Backups[0].Rows != 0 {
		t.Fatal("wrong initial state")
	}
	dst := h.get("sync_demo")
	if _, err = dst.writer.Exec("DELETE FROM orders"); err != nil {
		t.Fatal(err)
	}
	// Point the service at a file so creation fails even with elevated permissions.
	b.mu.Lock()
	b.dir = filepath.Join(b.dir, "catalog.json")
	b.mu.Unlock()
	runJob(t, s, id, "run")
	j := waitRun(t, s, "failed")
	if !strings.Contains(j.Runs[0].Error, "保护备份失败") {
		t.Fatal(j.Runs[0].Error)
	}
	countRows(t, dst, "SELECT count(*) FROM orders", 0)
}

type memoryBackupStore struct{ data []byte }

func (s *memoryBackupStore) Put(ctx context.Context, e backupEntry, file *os.File) error {
	data, err := io.ReadAll(file)
	s.data = data
	return err
}
func (s *memoryBackupStore) Get(ctx context.Context, id, path string) error {
	return os.WriteFile(path, s.data, 0600)
}
func TestBackupRemoteRetentionIntegrity(t *testing.T) {
	h, _ := testSync(t, "")
	b := testBackups(t, h, t.TempDir())
	ctx := context.Background()
	req := backupRequest{Source: "shop_demo", Scope: "selected", Tables: []selection{{Name: "products"}}, Remote: true}
	if b.beginBackup(ctx, req) == nil {
		t.Fatal("remote without config accepted")
	}
	store := &memoryBackupStore{}
	b.store = store
	if err := b.beginBackup(ctx, req); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	e := b.Backups[0]
	if !e.Remote || !e.Local || len(store.data) == 0 {
		t.Fatal("no remote copy")
	}
	if err := b.fileAction(e.ID, "delete"); err != nil {
		t.Fatal(err)
	}
	if b.Backups[0].Local || !b.Backups[0].Remote {
		t.Fatal("lost remote catalog entry")
	}
	clean := store.data
	store.data = []byte("broken")
	if err := b.fileAction(e.ID, "fetch"); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, true)
	if _, err := os.Stat(b.path(e.ID)); !os.IsNotExist(err) || b.Backups[0].Local {
		t.Fatal("bad file published")
	}
	store.data = clean
	if err := b.fileAction(e.ID, "fetch"); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	if !b.Backups[0].Local || b.Backups[0].RemoteError != "" {
		t.Fatal("failed to recover verified copy")
	}
}

func TestBackupConsoleAndReconnect(t *testing.T) {
	ctx := context.Background()
	h, jobs := testSync(t, "")
	b := testBackups(t, h, t.TempDir())
	connect := func(id string) *source {
		t.Helper()
		db, err := sql.Open("sqlite3", ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		if _, err = db.Exec("CREATE TABLE sample(id INTEGER PRIMARY KEY); INSERT INTO sample VALUES (1)"); err != nil {
			t.Fatal(err)
		}
		src := &source{Info: info{ID: id, Name: "temporary", Kind: "sqlite", Writable: true}, db: db, identity: "same"}
		if err = h.add(src); err != nil {
			t.Fatal(err)
		}
		return src
	}
	src := connect("first")
	if err := b.protection(true); err != nil {
		t.Fatal(err)
	}
	q := query{Text: "DELETE FROM sample WHERE id=1", Token: "legacy", Confirm: src.Info.Name}
	r, err := src.run(ctx, q)
	if err != nil || !r.ChangeRequired || r.Token != "" || len(b.Backups) != 0 {
		t.Fatal("console bypassed change review")
	}
	countRows(t, src, "SELECT COUNT(*) FROM sample", 1)
	changes, err := newChanges(h, "")
	if err != nil {
		t.Fatal(err)
	}
	id := submitFixture(t, changes, src, q.Text)
	approveFixture(t, changes, id)
	if _, err = changes.execute(ctx, id, changeRequest{Action: "execute", Source: src.Info.ID, Confirm: src.Info.Name, Actor: "operator"}); err != nil {
		t.Fatal(err)
	}
	if len(b.Backups) != 1 || b.Backups[0].Rows != 1 || b.Backups[0].Trigger != "safety" {
		t.Fatal("missing console protection")
	}
	countRows(t, src, "SELECT COUNT(*) FROM sample", 0)
	plan := backupSchedule{backupRequest: backupRequest{Source: src.Info.ID, Scope: "all"}, Keep: 1, At: time.Now().Add(time.Hour).Format("15:04")}
	if err = b.addPlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if err = jobs.disconnect(src.Info.ID); err != nil {
		t.Fatal(err)
	}
	next := connect("second")
	if b.Plans[0].Enabled || b.Plans[0].Next != nil {
		t.Fatal("reconnect inherited scheduling permission")
	}
	if err = b.planAction(b.Plans[0].ID, "enable"); err != nil {
		t.Fatal(err)
	}
	if b.Plans[0].Source != next.Info.ID {
		t.Fatal("did not bind to new session")
	}
	b.tick(time.Now().Add(25 * time.Hour))
	awaitBackup(t, b, false)
	if len(b.Backups) != 2 || b.Backups[0].Trigger != "scheduled" {
		t.Fatal("no scheduled backup on new connection")
	}
}
