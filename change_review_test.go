package main

import (
	"crypto/rand"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestChangeReviewUnknown(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	s := setupChanges(t, h)
	src := h.get("sync_demo")
	id := submitFixture(t, s, src, "DELETE FROM products WHERE id=1")
	// Recreate an interruption after durable write intent, before termination.
	r := s.records[0]
	if r.Target.Name != "products" || r.TargetEndpoint != scheduleEndpoint(src) {
		t.Fatal("order scope missing")
	}
	r.mark("running", "operator", "fixture")
	r.Backup = rand.Text()
	if err = s.save(r); err != nil {
		t.Fatal(err)
	}
	if !s.changePinned(r.Backup) {
		t.Fatal("active backup unpinned")
	}
	s, err = newChanges(h, s.path)
	if err != nil {
		t.Fatal(err)
	}
	h.changes = s
	r = s.records[0]
	tables := []selection{{Name: "products"}}
	if r.Status != "unknown" || !s.changePending(src, tables) || !s.changePinned(r.Backup) || s.changePending(src, []selection{{Name: "orders"}}) {
		t.Fatal("wrong scope after restart")
	}
	if err = h.jobs.reserveWrite(src, tables...); err == nil {
		h.jobs.releaseChange()
		t.Fatal("ambiguous order permits another write")
	}
	if err = h.jobs.reserveWrite(src, selection{Name: "orders"}); err != nil {
		t.Fatal(err)
	}
	h.jobs.releaseChange()

	password := rand.Text()
	h.team, err = newTeam(filepath.Join(t.TempDir(), "test.sqlite"), password, true)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	admin := teamSignIn(t, app, "admin", password)
	reader := teamEdit{Name: "analyst", Role: "analyst", Password: rand.Text(), Grants: []string{grantKey(h.get("shop_demo"))}}
	admin.request(t, app, "POST", "/api/team/users", reader, 200)
	// Scope is a public warning, never the private table selection or endpoint.
	listURL := "/api/changes"
	readList := func() string {
		return admin.request(t, app, "GET", listURL, nil, 200).Body.String()
	}
	if strings.Contains(readList(), "wholeDatabase") {
		t.Fatal("table-scoped order presented as database-wide")
	}
	s.mu.Lock()
	s.records[0].Target = selection{}
	s.mu.Unlock()
	legacy := readList()
	if !strings.Contains(legacy, `"wholeDatabase":true`) || strings.Contains(legacy, "targetEndpoint") || strings.Contains(legacy, "writeTarget") {
		t.Fatal("legacy guard scope missing or private identifiers exposed")
	}
	s.mu.Lock()
	s.records[0].Target = r.Target
	s.mu.Unlock()
	path := "/api/changes/" + id + "/review"
	in := changeReviewInput{At: r.Events[len(r.Events)-1].At, Confirm: src.Info.Name, Outcome: "rolled_back", Note: "synthetic evidence"}
	testMember{}.request(t, app, "POST", path, in, 401)
	teamSignIn(t, app, reader.Name, reader.Password).request(t, app, "POST", path, in, 403)
	admin.request(t, app, "POST", path, struct {
		changeReviewInput
		Actor string
	}{in, "forged"}, 400)
	for _, note := range []string{"   ", "a\nb", strings.Repeat("测", 201)} {
		bad := in
		bad.Note = note
		admin.request(t, app, "POST", path, bad, 400)
	}
	bad := in
	bad.At = bad.At.Add(time.Nanosecond)
	admin.request(t, app, "POST", path, bad, 409)
	bad = in
	bad.Confirm = "wrong"
	admin.request(t, app, "POST", path, bad, 409)
	bad = in
	bad.Outcome = "invalid"
	admin.request(t, app, "POST", path, bad, 400)
	state := s.path
	s.path = filepath.Join(state, "blocked")
	admin.request(t, app, "POST", path, in, 503)
	if !s.changePending(src, tables) || !s.changePinned(r.Backup) {
		t.Fatal("lost guard after failed review")
	}
	s.path = state
	admin.request(t, app, "POST", path, in, 200)
	admin.request(t, app, "POST", path, in, 409)
	audit := admin.request(t, app, "GET", "/api/team/audit", nil, 200).Body.String()
	if strings.Contains(audit, in.Note) || !strings.Contains(audit, "review rolled_back") {
		t.Fatal("review audit incorrect")
	}
	list := admin.request(t, app, "GET", "/api/changes", nil, 200).Body.String()
	if strings.Contains(list, "targetEndpoint") || strings.Contains(list, "writeTarget") {
		t.Fatal("private scope exposed")
	}
	loaded, err := newChanges(h, state)
	if err != nil {
		t.Fatal(err)
	}
	v := loaded.records[0]
	last := v.Events[len(v.Events)-1]
	if v.Status != "reviewed" || len(v.Events) != len(r.Events)+1 || v.Events[len(v.Events)-2].Status != "unknown" || last.At.IsZero() || last.Outcome != in.Outcome || last.Actor != "admin" || last.Note != in.Note || loaded.changePending(src, tables) || loaded.changePinned(r.Backup) {
		t.Fatal("review not durable")
	}
	req := changeRequest{Action: "execute", Source: src.Info.ID, Confirm: src.Info.Name, Actor: "admin"}
	if _, err = s.execute(t.Context(), id, req); err == nil {
		t.Fatal("reviewed order executed")
	}
	if _, err = s.prepareRollback(t.Context(), id, req); err == nil {
		t.Fatal("reviewed order received rollback permission")
	}
	countRows(t, src, "SELECT COUNT(*) FROM products WHERE id=1", 1)
}

func TestChangeReviewStorageFailureAndRetention(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	s := setupChanges(t, h)
	src := h.get("sync_demo")
	id := submitFixture(t, s, src, "DELETE FROM products WHERE id=1")
	r := s.records[0]
	r.mark("restoring", "operator", "fixture")
	r.RollbackSafety = rand.Text()
	r.Backup = rand.Text()
	if err = s.save(r); err != nil {
		t.Fatal(err)
	}
	if !s.changePinned(r.Backup) {
		t.Fatal("rollback backup unpinned")
	}
	r.mark("rolledback", "operator", "fixture")
	state := s.path
	s.path = filepath.Join(state, "blocked")
	if !errors.Is(s.finishOrder(r), errChangeState) || !s.changePending(src, nil) || !s.changePinned(r.Backup) {
		t.Fatal("missing immediate lock after failed final save")
	}
	loaded, err := newChanges(h, state)
	if err != nil || !loaded.changePending(src, nil) || !loaded.changePinned(r.RollbackSafety) {
		t.Fatal("failed final save not locked on restart")
	}
	// An unresolved order must survive history trimming, even if it is the oldest.
	loaded.path = ""
	for i := 0; i < 500; i++ {
		if err = loaded.save(changeRecord{changeOrder: changeOrder{ID: fmt.Sprint(i), Status: "success"}}); err != nil {
			t.Fatal(err)
		}
	}
	if len(loaded.records) != 500 || loaded.records[499].ID != id || !loaded.changePending(src, nil) {
		t.Fatal("unresolved order evicted")
	}
}

func TestChangeReviewLegacyEndpoint(t *testing.T) {
	original := &source{Info: info{Kind: "postgres", Name: "first"}, endpoint: "first-db", identity: "old-user"}
	alias := &source{Info: info{Kind: "postgres", Name: "second"}, endpoint: original.endpoint, identity: "new-user"}
	other := &source{Info: info{Kind: "postgres", Name: "third"}, endpoint: "other-db"}
	order := changeRecord{changeOrder: changeOrder{Kind: "postgres", Status: "unknown"}, Identity: historyKey(original)}
	s := &changeService{h: &hub{sources: []*source{original, alias}}, records: []changeRecord{order}}
	if !s.changePending(alias, []selection{{Name: "otherTable"}}) || s.changePending(other, nil) {
		t.Fatal("legacy alias scope incorrect")
	}
	s.h.sources = nil
	s.records[0].Target = selection{Namespace: "ops", Name: "orders"}
	if !s.changePending(alias, []selection{{Namespace: "ops", Name: "orders"}}) || s.changePending(alias, []selection{{Namespace: "public", Name: "orders"}}) {
		t.Fatal("schema scope incorrect")
	}
	s.records[0] = order
	if !s.changePending(alias, nil) || s.changePending(&source{Info: info{Kind: "mysql"}}, nil) {
		t.Fatal("offline unresolved legacy scope")
	}
}
