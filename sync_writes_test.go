package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func (s *syncService) writeList() []writeView {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeViews(s.writes)
}

func TestRepairCommitReview(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sync.json")
	h, s := testSync(t, path)
	dst := h.get("sync_demo")
	// Defer the synthetic FK error until the driver receives COMMIT.
	if _, err := dst.writer.Exec(`PRAGMA foreign_keys=ON;
		CREATE TABLE parent(id INTEGER PRIMARY KEY);
		CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
		CREATE TRIGGER reject_repair AFTER INSERT ON products BEGIN INSERT INTO child VALUES(1); END;`); err != nil {
		t.Fatal(err)
	}
	spec := demoSpec()
	spec.Tables = []selection{productsCheck.Table}
	id, err := s.put(t.Context(), "", spec)
	if err != nil {
		t.Fatal(err)
	}
	runJob(t, s, id, "enable")
	token, err := s.action(id, "run", syncConfirmation{})
	if err != nil {
		t.Fatal(err)
	}
	secret := rand.Text()
	h.team, err = newTeam(filepath.Join(dir, "team.sqlite"), secret, true)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	admin := teamSignIn(t, app, "admin", secret)
	plan := testRepairPreview(t, s, "data")
	response := admin.request(t, app, "POST", "/api/sync/compare/apply", syncConfirmation{Token: plan.Token, Confirm: dst.Info.Name}, 409)
	if !strings.Contains(response.Body.String(), "待核实") {
		t.Fatal("commit failure not reported")
	}
	r := s.writeList()[0]
	if r.Status != "unknown" || r.Actor != "admin" || r.SafetyID != "" || r.Kind != "data" {
		t.Fatal("wrong repair history")
	}
	if j := s.list()[0]; j.Next != nil || j.Blocked == "" || j.Running {
		t.Fatal("schedule not paused")
	}
	if err = s.reserveWrite(dst, productsCheck.Table); !errors.Is(err, errPendingDirect) {
		t.Fatal(err)
	}
	if err = s.reserveWrite(dst, selection{Name: "orders"}); err != nil {
		t.Fatal(err)
	}
	s.releaseChange()
	stale := testRepairPreview(t, s, "data")
	if _, err = s.applyRepair(t.Context(), syncConfirmation{Token: stale.Token, Confirm: dst.Info.Name}); !errors.Is(err, errPendingDirect) {
		t.Fatal("repair could overwrite unresolved writes", err)
	}
	stale = testRepairPreview(t, s, "data")
	body := admin.request(t, app, "GET", "/api/sync", nil, 200).Body.String()
	if !strings.Contains(body, r.ID) || strings.Contains(body, "endpoint") || strings.Contains(body, plan.Token) {
		t.Fatal("unsafe write view")
	}
	url := "/api/sync/writes/" + r.ID + "/review"
	in := writeReviewInput{Version: r.Version, Confirm: r.TargetName, Outcome: "rolled_back", Note: "checked synthetic constraint"}
	testMember{}.request(t, app, "POST", url, in, 401)
	reader := teamEdit{Name: "analyst", Role: "analyst", Password: rand.Text(), Grants: []string{grantKey(h.get("shop_demo"))}}
	admin.request(t, app, "POST", "/api/team/users", reader, 200)
	teamSignIn(t, app, reader.Name, reader.Password).request(t, app, "POST", url, in, 403)
	bad := in
	bad.Version = rand.Text()
	admin.request(t, app, "POST", url, bad, 409)
	bad = in
	bad.Confirm = "wrong"
	admin.request(t, app, "POST", url, bad, 409)
	bad = in
	bad.Note = "two\nlines"
	admin.request(t, app, "POST", url, bad, 400)
	s.mu.Lock()
	s.path = filepath.Join(path, "invalid")
	s.mu.Unlock()
	admin.request(t, app, "POST", url, in, 503)
	if !errors.Is(s.guardWrite(dst, spec.Tables), errPendingDirect) {
		t.Fatal("review save failure released guard")
	}
	s.mu.Lock()
	s.path = path
	s.mu.Unlock()
	admin.request(t, app, "POST", url, in, 200)
	admin.request(t, app, "POST", url, in, 409)
	if err = s.guardWrite(dst, spec.Tables); err != nil || s.list()[0].Next != nil {
		t.Fatal("review did not release just the guard", err)
	}
	if _, err = s.action(id, "run", syncConfirmation{Token: token, Confirm: dst.Info.Name}); err == nil {
		t.Fatal("review rearmed old approval")
	}
	if _, err = s.applyRepair(t.Context(), syncConfirmation{Token: stale.Token, Confirm: dst.Info.Name}); err == nil || !strings.Contains(err.Error(), "失效") {
		t.Fatal("old repair ticket survived review", err)
	}
	audit := admin.request(t, app, "GET", "/api/team/audit", nil, 200).Body.String()
	if strings.Contains(audit, in.Note) || !strings.Contains(audit, "write review rolled_back") || !strings.Contains(audit, r.ID) {
		t.Fatal("unsafe or missing audit")
	}
	countRows(t, dst, "SELECT COUNT(*) FROM products WHERE price=1999", 1)
	_, next := testSync(t, path)
	if review := next.writeList()[0].Review; review == nil || review.Actor != "admin" || review.Note != in.Note || next.list()[0].Blocked != "" {
		t.Fatal("lost persisted review")
	}
}

func TestWriteIntentAndInterruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sync.json")
	h, s := testSync(t, path)
	dst := h.get("sync_demo")
	req := sampleDDL()
	apply := func() error {
		p, err := s.previewDDL(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.applyDDL(t.Context(), syncConfirmation{Token: p.Token, Confirm: dst.Info.Name})
		return err
	}
	if err := os.Mkdir(s.writePath(), 0700); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(apply(), errWriteHistory) {
		t.Fatal("unwritable history did not prevent DDL")
	}
	countRows(t, dst, "SELECT COUNT(*) FROM sqlite_master WHERE name='inventory'", 0)
	if err := os.Remove(s.writePath()); err != nil {
		t.Fatal(err)
	}
	if err := apply(); err != nil {
		t.Fatal(err)
	}
	if r := s.writeList()[0]; r.Kind != "create" || r.Status != "success" || len(r.Tables) != 2 {
		t.Fatal("missing DDL record")
	}
	stat, err := os.Stat(s.writePath())
	if err != nil || stat.Mode().Perm() != 0600 {
		t.Fatal("journal is not private")
	}
	if raw, err := os.ReadFile(s.writePath()); err != nil || strings.Contains(string(raw), "CREATE TABLE") {
		t.Fatal("SQL persisted")
	}
	// Losing the final journal update must preserve both live and restart guards.
	_, err = s.trackedWrite(t.Context(), h.get(req.Source), dst, "create", req.Tables, func() (int, error) {
		s.mu.Lock()
		s.path = filepath.Join(s.writePath(), "invalid")
		s.mu.Unlock()
		return 2, nil
	})
	if !errors.Is(err, errWriteUnknown) || !errors.Is(s.guardWrite(dst, req.Tables), errPendingDirect) {
		t.Fatal("terminal save failure cleared guard")
	}
	next, restarted := testSync(t, path)
	r := restarted.writeList()[0]
	if r.Status != "unknown" || r.Finished == nil || !errors.Is(restarted.guardWrite(next.get(req.Target), nil), errPendingDirect) {
		t.Fatal("restart lost DDL guard")
	}
	if restarted.guardWrite(next.get(req.Target), []selection{{Name: "products"}}) != nil {
		t.Fatal("restart blocked unrelated table")
	}
}

func TestWriteRollbackNotAcknowledged(t *testing.T) {
	h, _ := testSync(t, "")
	writer := h.get("sync_demo").writer
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := writeTransaction(ctx, writer, func(tx *sql.Tx) error {
		if _, err := tx.Exec("CREATE TABLE canceled_fixture (id INT)"); err != nil {
			t.Fatal(err)
		}
		cancel()
		wait, stop := context.WithTimeout(t.Context(), 3*time.Second)
		defer stop()
		conn, err := writer.Conn(wait)
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		return ctx.Err()
	})
	if !errors.Is(err, errWriteUnknown) {
		t.Fatal("auto rollback mistaken for acknowledged rollback", err)
	}
}

func TestWriteGuardAliasScope(t *testing.T) {
	_, s := testSync(t, "")
	r := writeRecord{Endpoint: "fixture", writeView: writeView{Kind: "schema", Status: "unknown", Tables: []selection{{Namespace: "public", Name: "items"}}}}
	s.mu.Lock()
	s.writes = []writeRecord{r}
	s.mu.Unlock()
	for _, tc := range []struct {
		kind, endpoint, namespace, name string
		block                           bool
	}{
		{"postgres", "fixture", "", "items", true},
		{"postgres", "fixture", "other", "items", false},
		{"postgres", "another", "public", "items", false},
		{"mysql", "fixture", "", "ITEMS", true},
		{"mysql", "fixture", "", "other", false},
	} {
		alias := &source{Info: info{ID: "alias", Kind: tc.kind}, identity: "different_login", endpoint: tc.endpoint}
		if errors.Is(s.guardWrite(alias, []selection{{Namespace: tc.namespace, Name: tc.name}}), errPendingDirect) != tc.block {
			t.Error(tc)
		}
	}
}

func TestWriteReviewRetention(t *testing.T) {
	records := make([]writeRecord, 101)
	for i := range records {
		records[i].ID = rand.Text()
		records[i].Status = "success"
	}
	last := &records[100]
	last.Status, last.TargetName, last.Version = "unknown", "sync_demo", rand.Text()
	in := writeReviewInput{Confirm: last.TargetName, Version: last.Version, Outcome: "consistent", Note: "verified"}
	next, err := reviewWrite(records, last.ID, "admin", in)
	if err != nil {
		t.Fatal(err)
	}
	kept, err := saveWriteHistory("", next)
	if err != nil || len(kept) != 100 || kept[0].ID != last.ID || kept[0].Review == nil || kept[0].Review.Note != in.Note || !last.pending() {
		t.Fatal("new review was discarded or modified the pending snapshot", err)
	}
}
