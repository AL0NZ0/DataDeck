package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestChangeSyntax(t *testing.T) {
	for _, stmt := range []string{
		"DELETE FROM products WHERE id=.", "UPDATE products SET price=, WHERE id=1",
		"DELETE FROM products", "UPDATE products SET price=1", "DELETE FROM products WHERE 1=1",
		"DROP TABLE products", "TRUNCATE products", "UPDATE products SET price=1 WHERE id=1 OR 1=1",
		"UPDATE products SET price=1 WHERE id=1; DELETE FROM products", "UPDATE products SET price=(SELECT 1) WHERE id=1",
		"DELETE FROM products WHERE id=other", "UPDATE products SET price=3 /* WHERE id=1 */",
		"INSERT INTO products(id) VALUES(1),(2)", "/*! UPDATE products SET price=1 */ SELECT 1",
	} {
		if _, err := parseChange("mysql", stmt); err == nil {
			t.Fatal("unsafe syntax accepted")
		}
	}
	p, err := parseChange("postgres", "UPDATE public.products SET name='a''b',price=1.2 WHERE id=3 AND category='x';")
	if err != nil || len(p.filters) != 2 || p.values[0] != "a'b" || !strings.Contains(p.statement("postgres", table{Name: "products"}), "$4") {
		t.Fatal("binding error", err)
	}
}
func setupChanges(t *testing.T, h *hub) *changeService {
	t.Helper()
	if _, err := newSyncService(h, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := newBackupService(h, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	s, err := newChanges(h, filepath.Join(t.TempDir(), "state.changes.json"))
	if err != nil {
		t.Fatal(err)
	}
	h.changes = s
	s.approvalKey = rand.Text()
	return s
}
func submitFixture(t *testing.T, s *changeService, src *source, text string) string {
	t.Helper()
	a, err := assessChange(t.Context(), src, text)
	if err != nil {
		t.Fatal(err)
	}
	in := changeRequest{Source: src.Info.ID, Actor: "requester", Note: "fixture", SQL: text, Digest: a.digest}
	result, err := s.submit(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	return result.(changeOrder).ID
}
func approveFixture(t *testing.T, s *changeService, id string) {
	t.Helper()
	in := changeRequest{Actor: "review", Note: "checked", Action: "approve", Key: s.approvalKey}
	if _, err := s.review(id, in); err != nil {
		t.Fatal(err)
	}
}
func exerciseChange(t *testing.T, h *hub, src *source, stmt string) {
	t.Helper()
	s := setupChanges(t, h)
	id := submitFixture(t, s, src, stmt)
	req := changeRequest{Source: src.Info.ID, Confirm: src.Info.Name, Actor: "operator", Action: "execute"}
	if _, err := s.execute(t.Context(), id, req); err == nil {
		t.Fatal("unapproved write")
	}
	if _, err := s.review(id, changeRequest{Action: "approve", Actor: "review", Note: "checked"}); err == nil {
		t.Fatal("ignored review key")
	}
	if _, err := s.review(id, changeRequest{Action: "approve", Actor: "Requester", Note: "checked", Key: s.approvalKey}); err == nil {
		t.Fatal("self approval")
	}
	approveFixture(t, s, id)
	result, err := s.execute(t.Context(), id, req)
	if err != nil {
		t.Fatal("change execution", err)
	}
	order := result.(changeOrder)
	if order.Backup == "" || order.Status != "success" || order.Affected != 1 {
		t.Fatal("missing backup or affected count")
	}
	if _, err = s.execute(t.Context(), id, req); err == nil {
		t.Fatal("replayed write")
	}
	preview, err := s.prepareRollback(t.Context(), id, req)
	if err != nil {
		t.Fatal("rollback preview", err)
	}
	req.Token, req.Action = preview.(restorePreview).Token, "rollback"
	if result, err = s.execute(t.Context(), id, req); err != nil {
		t.Fatal("rollback", err)
	}
	if id := result.(changeOrder).RollbackSafety; id == "" || id == order.Backup || id != h.backups.Backups[0].ID {
		t.Fatal("rollback pre-image not linked")
	}
	if _, err = s.execute(t.Context(), id, req); err == nil {
		t.Fatal("rollback replay")
	}
	raw, err := os.ReadFile(s.path)
	if err != nil || bytes.Contains(raw, []byte("fixture-private")) || bytes.Contains(raw, []byte(s.approvalKey)) || bytes.Contains(raw, []byte(req.Token)) {
		t.Fatal("audit leak")
	}
	if st, err := os.Stat(s.path); err != nil || st.Mode().Perm() != 0600 {
		t.Fatal("unsafe permissions")
	}
}
func TestChangeCycle(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	src := h.get("sync_demo")
	exerciseChange(t, h, src, "UPDATE products SET name='fixture-private' WHERE id=1")
	s := h.changes
	for _, stmt := range []string{"UPDATE products SET id=55 WHERE id=1", "DELETE FROM products WHERE id=123456789", "DELETE FROM products WHERE category=category"} {
		if _, err = assessChange(t.Context(), src, stmt); err == nil {
			t.Fatal("invalid scope")
		}
	}
	id := submitFixture(t, s, src, "DELETE FROM products WHERE id=2")
	approveFixture(t, s, id)
	if _, err = src.writer.Exec("UPDATE products SET price=3 WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	req := changeRequest{Source: src.Info.ID, Actor: "operator", Action: "execute", Confirm: src.Info.Name}
	if _, err = s.execute(t.Context(), id, req); err == nil {
		t.Fatal("stale approval")
	}
	id = submitFixture(t, s, src, "INSERT INTO products (id, name) VALUES (42,'fixture-private')")
	approveFixture(t, s, id)
	if _, err = s.execute(t.Context(), id, req); err != nil {
		t.Fatal(err)
	}
	if _, err = src.writer.Exec("UPDATE products SET price=9 WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.prepareRollback(t.Context(), id, req); err == nil {
		t.Fatal("allowed overwriting later writes")
	}
	id = submitFixture(t, s, src, "DELETE FROM products WHERE id=42")
	loaded, err := newChanges(h, s.path)
	if err != nil {
		t.Fatal(err)
	}
	record, err := loaded.find(id)
	if err != nil || record.Status != "expired" {
		t.Fatal("revived after restart")
	}
}
func TestChangeHTTP(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	s := setupChanges(t, h)
	router := handler(h)
	send := func(path string, v any, status int) string {
		raw, _ := json.Marshal(v)
		req := httptest.NewRequest("POST", "http://127.0.0.1:7788/api/"+path, bytes.NewReader(raw))
		req.Header.Set("X-DataDeck", "1")
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		if out.Code != status {
			t.Fatalf("%s status %d", path, out.Code)
		}
		return out.Body.String()
	}
	src := h.get("sync_demo")
	q := query{Source: src.Info.ID, Text: "DELETE FROM products WHERE id=1", Token: rand.Text(), Confirm: src.Info.Name}
	if !strings.Contains(send("query", q, 200), "changeRequired") {
		t.Fatal("direct bypass")
	}
	q.Text = "DELETE FROM products"
	send("query", q, 400)
	send("changes/preview", changeRequest{Source: "shop_demo", SQL: q.Text}, 400)
	id := submitFixture(t, s, src, "DELETE FROM products WHERE id=1")
	s.records[0].Expires = time.Now().Add(-time.Second)
	send("changes/"+id, changeRequest{Actor: "review", Note: "checked", Action: "approve", Key: s.approvalKey}, 409)
	if s.records[0].Status != "expired" {
		t.Fatal("expiration")
	}
}
func TestChangeProduction(t *testing.T) {
	h := &hub{}
	defer h.close()
	state := filepath.Join(t.TempDir(), "state")
	p := sampleProfile()
	p.Writable = true
	p.ID = rand.Text()
	d := profileDisk{path: state + ".profiles.json", keyPath: state + ".profiles.key"}
	if err := d.write([]profile{p}); err != nil {
		t.Fatal(err)
	}
	if err := startProfiles(h, state); err != nil {
		t.Fatal(err)
	}
	if h.profiles.list()[0].Writable {
		t.Fatal("legacy production flag")
	}
	alias := &source{Info: info{ID: "alias", Name: "alias", Writable: true}, endpoint: endpointKey(p.config)}
	if h.profiles.registerTemporary(alias) == nil {
		t.Fatal("temporary write alias")
	}
	p.Environment = "test"
	p.Name = "other"
	if _, err := h.profiles.edit("", profileEdit{profile: p}); err == nil {
		t.Fatal("saved write alias")
	}
}

func TestChangeFailureGuards(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	s := setupChanges(t, h)
	src := h.get("sync_demo")
	const stmt = "DELETE FROM products WHERE id=1"
	req := changeRequest{Action: "execute", Source: src.Info.ID, Confirm: src.Info.Name, Actor: "operator"}
	id := submitFixture(t, s, src, stmt)
	approveFixture(t, s, id)
	// A confirmed request cannot write while sync owns the target.
	if err = h.jobs.reserveWrite(src); err != nil {
		t.Fatal(err)
	}
	_, err = s.execute(t.Context(), id, req)
	h.jobs.releaseChange()
	if err == nil {
		t.Fatal("ignored sync reservation")
	}
	// A regular file as the parent forces failure even when tests run as root.
	dir := h.backups.dir
	h.backups.dir = s.path
	if _, err = s.execute(t.Context(), id, req); err == nil {
		t.Fatal("ignored failed backup")
	}
	h.backups.dir = dir
	countRows(t, src, "SELECT COUNT(*) FROM products WHERE id=1", 1)
	if s.records[0].Status != "failed" {
		t.Fatal("missing failure audit")
	}
	id = submitFixture(t, s, src, stmt)
	approveFixture(t, s, id)
	old := s.path
	s.path = filepath.Join(old, "blocked")
	if _, err = s.execute(t.Context(), id, req); err == nil {
		t.Fatal("ignored audit failure")
	}
	s.path = old
	countRows(t, src, "SELECT COUNT(*) FROM products WHERE id=1", 1)
	if _, err = s.review(id, changeRequest{Actor: "requester", Action: "cancel"}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.execute(t.Context(), id, req); err == nil {
		t.Fatal("cancelled order executed")
	}
	if _, err = src.writer.Exec("UPDATE products SET category='fixture'"); err != nil {
		t.Fatal(err)
	}
	if _, err = assessChange(t.Context(), src, "DELETE FROM products WHERE category='fixture'"); err == nil {
		t.Fatal("unkeyed full table deletion")
	}
	if _, err = src.writer.Exec("WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<1001) INSERT INTO products(id,category) SELECT n+1000,'bulk' FROM seq"); err != nil {
		t.Fatal(err)
	}
	if _, err = assessChange(t.Context(), src, "DELETE FROM products WHERE category='bulk'"); err == nil {
		t.Fatal("over limit")
	}
}
