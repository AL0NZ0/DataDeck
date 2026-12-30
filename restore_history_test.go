package main

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRestoreHistoryReview(t *testing.T) {
	h, _ := testSync(t, "")
	dir := t.TempDir()
	b := testBackups(t, h, dir)
	password := rand.Text()
	var err error
	h.team, err = newTeam(filepath.Join(dir, "team.sqlite"), password, true)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	admin := teamSignIn(t, app, "admin", password)
	plan := rand.Text()
	req := backupRequest{Source: "shop_demo", Scope: "selected", Tables: []selection{{Name: "products"}}}
	if _, err = b.runBackup(t.Context(), h.get(req.Source), req, plan, 1); err != nil {
		t.Fatal(err)
	}
	e := b.Backups[0]
	dst := h.get("sync_demo")
	p, err := b.preview(t.Context(), e.ID, restoreRequest{Target: dst.Info.ID})
	if err != nil {
		t.Fatal(err)
	}
	admin.request(t, app, "POST", "/api/backups/restore", syncConfirmation{Token: p.Token, Confirm: dst.Info.Name}, 202)
	awaitBackup(t, b, false)
	if len(b.restores) != 1 {
		t.Fatal("manual restore missing")
	}
	r := b.restores[0]
	if r.Status != "success" || r.Actor != "admin" || r.TargetName != dst.Info.Name || r.ArchiveID != e.ID || r.SafetyID != b.Backups[0].ID ||
		len(r.Tables) != 1 || r.Tables[0].Name != "products" || r.Finished == nil || r.pending() {
		t.Fatal("wrong run or safety link")
	}
	path := filepath.Join(dir, "restores.json")
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm() != 0600 {
		t.Fatal("restore journal is not private")
	}
	raw, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(raw), p.Token) || strings.Contains(string(raw), "INSERT INTO") {
		t.Fatal("unsafe journal")
	}

	// Reproduce a process exit after writing the intent, before recording a
	// result. The new service must hold both archives without retrying.
	b.stop()
	r.Finished, r.Status, r.Message = nil, "running", ""
	if err = savePrivateJSON(path, []writeRecord{r}); err != nil {
		t.Fatal(err)
	}
	b = testBackups(t, h, dir)
	app = handler(h)
	record := b.restores[0]
	if record.Status != "unknown" || record.Version == r.Version || !b.restorePending(dst, req.Tables) || !b.restorePending(dst, nil) ||
		b.restorePending(dst, []selection{{Name: "orders"}}) || b.restorePending(h.get("shop_demo"), nil) {
		t.Fatal("wrong protection scope after restart")
	}
	response := admin.request(t, app, "GET", "/api/backups", nil, 200)
	if strings.Contains(response.Body.String(), r.Endpoint) || !strings.Contains(response.Body.String(), r.ID) {
		t.Fatal("missing or unsafe public history")
	}
	for _, id := range []string{r.ArchiveID, r.SafetyID} {
		admin.request(t, app, "DELETE", "/api/backups/"+id, nil, 409)
	}
	if _, err = b.runBackup(t.Context(), h.get(req.Source), req, plan, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(b.path(e.ID)); err != nil {
		t.Fatal("retention deleted an unresolved archive")
	}
	p, err = b.preview(t.Context(), e.ID, restoreRequest{Target: dst.Info.ID})
	if err == nil && b.startRestore(syncConfirmation{Token: p.Token, Confirm: dst.Info.Name}) == nil {
		t.Fatal("restore accepted over unresolved target")
	}
	v := demoSpec()
	v.Tables = []selection{{Name: "products"}}
	id, err := h.jobs.put(t.Context(), "", v)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.jobs.action(id, "enable", syncConfirmation{}); !errors.Is(err, errPendingRestore) {
		t.Fatalf("restore did not guard scheduled sync: %v", err)
	}
	stale, err := b.preview(t.Context(), e.ID, restoreRequest{Target: dst.Info.ID})
	if err != nil {
		t.Fatal(err)
	}
	url := "/api/backups/restores/" + r.ID + "/review"
	in := writeReviewInput{Version: record.Version, Confirm: dst.Info.Name, Outcome: "consistent", Note: "synthetic review"}
	testMember{}.request(t, app, "POST", url, in, 401)
	reader := teamEdit{Name: "analyst", Role: "analyst", Password: rand.Text(), Grants: []string{grantKey(h.get(req.Source))}}
	admin.request(t, app, "POST", "/api/team/users", reader, 200)
	user := teamSignIn(t, app, reader.Name, reader.Password)
	user.request(t, app, "POST", url, in, 403)
	user.request(t, app, "GET", "/api/backups", nil, 403)
	admin.request(t, app, "POST", url, struct {
		writeReviewInput
		Actor string
	}{in, "forged"}, 400)
	for _, note := range []string{" ", "a\nb", strings.Repeat("测", 201)} {
		bad := in
		bad.Note = note
		admin.request(t, app, "POST", url, bad, 400)
	}
	bad := in
	bad.Outcome = "none"
	admin.request(t, app, "POST", url, bad, 400)
	bad = in
	bad.Confirm = "wrong"
	admin.request(t, app, "POST", url, bad, 409)
	bad = in
	bad.Version = r.Version
	admin.request(t, app, "POST", url, bad, 409)
	b.mu.Lock()
	b.dir = path
	b.mu.Unlock()
	admin.request(t, app, "POST", url, in, 503)
	if !b.restorePending(dst, req.Tables) {
		t.Fatal("lost pending review on storage failure")
	}
	b.mu.Lock()
	b.dir = dir
	b.mu.Unlock()
	admin.request(t, app, "POST", url, in, 200)
	admin.request(t, app, "POST", url, in, 409)
	audit := admin.request(t, app, "GET", "/api/team/audit", nil, 200).Body.String()
	if strings.Contains(audit, in.Note) || !strings.Contains(audit, "restore review consistent") || !strings.Contains(audit, r.ID) {
		t.Fatal("bad review audit")
	}
	b.mu.Lock()
	_, staleExists := b.tickets[stale.Token]
	b.mu.Unlock()
	if staleExists {
		t.Fatal("pre-review restore ticket survived review")
	}
	b.stop()
	b = testBackups(t, h, dir)
	if _, err = h.jobs.action(id, "enable", syncConfirmation{}); err != nil {
		t.Fatal(err)
	}
	if b.restorePending(dst, req.Tables) || len(b.restores) != 1 || len(b.Backups) != 3 || b.active != nil {
		t.Fatal("review replayed the restore or left the guard in place")
	}
	review := b.restores[0].Review
	if review == nil || review.Actor != "admin" || review.Note != in.Note || review.Outcome != in.Outcome || review.At.IsZero() || b.restores[0].Status != "unknown" {
		t.Fatal("missing resolution or original status")
	}
	if err = b.fileAction(e.ID, "delete"); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreHistoryUnwritable(t *testing.T) {
	h, _ := testSync(t, "")
	b := testBackups(t, h, t.TempDir())
	path := filepath.Join(b.dir, "restores.json")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	req := backupRequest{Source: "shop_demo", Scope: "selected", Tables: []selection{{Name: "products"}, {Name: "inventory"}}}
	if err := b.beginBackup(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	dst := h.get("sync_demo")
	p, err := b.preview(t.Context(), b.Backups[0].ID, restoreRequest{Target: dst.Info.ID})
	if err != nil {
		t.Fatal(err)
	}
	if err = b.startRestore(syncConfirmation{Token: p.Token, Confirm: dst.Info.Name}); err != nil {
		t.Fatal(err)
	}
	if out := awaitBackup(t, b, true); out.Error != errRestoreState.Error() {
		t.Fatal("write intent failure not reported")
	}
	countRows(t, dst, "SELECT count(*) FROM sqlite_master WHERE name='inventory'", 0)
	countRows(t, dst, "SELECT count(*) FROM products WHERE id=99", 1)
}

func TestRestoreHistoryUnknownAndRetention(t *testing.T) {
	h, _ := testSync(t, "")
	dir := t.TempDir()
	b := testBackups(t, h, dir)
	dst := h.get("sync_demo")
	r := writeRecord{
		writeView: writeView{ID: rand.Text(), Version: rand.Text(), ArchiveID: rand.Text(),
			SourceName: "shop_demo", TargetName: dst.Info.Name, Actor: "admin", Started: time.Now(), Status: "running",
			Tables: []selection{{Name: "products"}}},
		Endpoint: scheduleEndpoint(dst),
	}
	if err := b.beginRestore(r); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.dir = filepath.Join(dir, "restores.json")
	b.mu.Unlock()
	_, err := b.finishRestore(r, "ok", nil)
	if !errors.Is(err, errRestoreUnknown) || !b.restorePending(dst, nil) {
		t.Fatal("a failed final write released the guard")
	}
	b.stop()
	b = testBackups(t, h, dir)
	if !b.restorePending(dst, nil) {
		t.Fatal("missing write guard after restart")
	}
	r.ID = rand.Text()
	if err = b.beginRestore(r); err != nil {
		t.Fatal(err)
	}
	if _, err = b.finishRestore(r, "", fmt.Errorf("%w: synthetic private detail", errRestoreUnknown)); !errors.Is(err, errRestoreUnknown) {
		t.Fatal("unknown write result lost")
	}
	if !b.restores[0].pending() || strings.Contains(b.restores[0].Message, "private") {
		t.Fatal("unsafe error in history")
	}
	next := make([]writeRecord, 0, 110)
	now := time.Now()
	for range 105 {
		r.ID, r.Finished, r.Status = rand.Text(), &now, "success"
		next = append(next, r)
	}
	b.mu.Lock()
	err = b.saveRestores(append(next, b.restores...))
	b.mu.Unlock()
	if err != nil || len(b.restores) != 102 || !b.restores[101].pending() || !b.restores[100].pending() {
		t.Fatal("compaction lost a pending record or exceeded history limit")
	}
}

func TestRestoreHistoryCorrupt(t *testing.T) {
	for _, payload := range []string{"null", "[", "[{}]", `[{"status":"unknown","review":{}}]`} {
		dir := t.TempDir()
		path := filepath.Join(dir, "restores.json")
		if err := os.WriteFile(path, []byte(payload), 0600); err != nil {
			t.Fatal(err)
		}
		b := &backupService{dir: dir}
		if b.loadRestores() == nil {
			t.Fatal("invalid history accepted")
		}
		raw, err := os.ReadFile(path)
		if err != nil || string(raw) != payload {
			t.Fatal("corrupt journal overwritten")
		}
	}
}

func TestRestoreHistorySeparateJournals(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.json")
	r := writeRecord{
		writeView: writeView{ID: rand.Text(), Version: rand.Text(), ArchiveID: rand.Text(),
			SourceName: "shop_demo", TargetName: "sync_demo", Actor: "admin", Started: time.Now(), Status: "running",
			Tables: []selection{{Name: "products"}}},
		Endpoint: "test",
	}
	if _, err := saveWriteHistory(path, []writeRecord{r}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(raw), `"kind"`) {
		t.Fatal("legacy restore format changed")
	}
	if _, err := loadWriteHistory(path, false); err == nil {
		t.Fatal("restore mistaken for repair")
	}
	if next, err := os.ReadFile(path); err != nil || string(next) != string(raw) {
		t.Fatal("wrong journal was rewritten")
	}
	r.Kind = "schema"
	if r.valid(false) || r.valid(true) {
		t.Fatal("ambiguous archive and operation accepted")
	}
	r.ArchiveID = ""
	for _, kind := range []string{"schema", "create", "data"} {
		r.Kind = kind
		if !r.valid(false) || r.valid(true) {
			t.Fatalf("incorrect journal type for %q", kind)
		}
	}
	r.Kind = "other"
	if r.valid(false) || r.valid(true) {
		t.Fatal("unknown write kind accepted")
	}
}
