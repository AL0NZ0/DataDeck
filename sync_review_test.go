package main

import (
	"crypto/rand"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSyncReviewRequired(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "jobs.json")
	h, s := testSync(t, path)
	password := rand.Text()
	var err error
	h.team, err = newTeam(path+".sqlite", password, true)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	admin := teamSignIn(t, app, "admin", password)
	spec := demoSpec()
	id, err := s.put(t.Context(), "", spec)
	if err != nil {
		t.Fatal(err)
	}
	token, err := s.action(id, "run", syncConfirmation{})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC()
	s.mu.Lock()
	_, j := s.find(id)
	j.Runs = []syncRecord{{Started: start, Status: "running", Trigger: "manual", Attempts: 1}}
	j.Positions = map[string]string{"p": "10"}
	j.running = &inFlight{}
	s.finishSync(t.Context(), j, nil, map[string]string{"p": "20"}, errUnknownSyncCommit, false)
	j.next = time.Now()
	s.mu.Unlock()
	s.tick(time.Now().Add(time.Hour))
	view := s.list()[0]
	if !view.Runs[0].Uncertain || view.Next != nil || view.Running || view.Runs[0].Status != "failed" {
		t.Fatal("ambiguous run not paused")
	}
	if _, err = s.put(t.Context(), id, spec); !errors.Is(err, errSyncReview) {
		t.Fatal("edited while pending")
	}
	if err = s.remove(id); !errors.Is(err, errSyncReview) {
		t.Fatal("removed while pending")
	}
	url := "/api/sync/" + id
	for _, act := range []string{"run", "enable"} {
		admin.request(t, app, "POST", url+"/"+act, syncConfirmation{}, 409)
		admin.request(t, app, "POST", url+"/"+act, syncConfirmation{Token: token, Confirm: spec.Target}, 409)
	}
	url += "/review"
	in := syncReviewInput{Started: start, Confirm: spec.Target, Outcome: "consistent", Note: "synthetic evidence"}
	testMember{}.request(t, app, "POST", url, in, 401)
	reader := teamEdit{Name: "analyst", Role: "analyst", Password: rand.Text(), Grants: []string{grantKey(h.get(spec.Source))}}
	admin.request(t, app, "POST", "/api/team/users", reader, 200)
	teamSignIn(t, app, reader.Name, reader.Password).request(t, app, "POST", url, in, 403)
	admin.request(t, app, "POST", url, struct {
		syncReviewInput
		Actor string
	}{in, "forged"}, 400)
	for _, note := range []string{"   ", "a\nb", strings.Repeat("测", 201)} {
		bad := in
		bad.Note = note
		admin.request(t, app, "POST", url, bad, 400)
	}
	bad := in
	bad.Outcome = "unknown"
	admin.request(t, app, "POST", url, bad, 400)
	bad = in
	bad.Started = start.Add(time.Nanosecond)
	admin.request(t, app, "POST", url, bad, 409)
	bad = in
	bad.Confirm = "wrong"
	admin.request(t, app, "POST", url, bad, 409)
	s.mu.Lock()
	s.path = dir
	s.mu.Unlock()
	admin.request(t, app, "POST", url, in, 503)
	if !s.list()[0].Runs[0].Uncertain {
		t.Fatal("lost review guard on save failure")
	}
	s.mu.Lock()
	s.path = path
	s.mu.Unlock()
	admin.request(t, app, "POST", url, in, 200)
	admin.request(t, app, "POST", url, in, 409)
	audit := admin.request(t, app, "GET", "/api/team/audit", nil, 200).Body.String()
	if strings.Contains(audit, in.Note) || !strings.Contains(audit, "review consistent") {
		t.Fatal("incorrect review audit")
	}
	if _, err = s.action(id, "run", syncConfirmation{Token: token, Confirm: spec.Target}); err == nil {
		t.Fatal("old token accepted")
	}
	s.mu.Lock()
	if j.Positions["p"] != "10" || j.running != nil || !j.next.IsZero() {
		t.Error("review changed execution or cursor")
	}
	s.mu.Unlock()
	_, restored := testSync(t, path)
	r := restored.list()[0].Runs[0]
	if r.Status != "failed" || r.Error != errUnknownSyncCommit.Error() || r.Uncertain || r.Review == nil || r.Review.Actor != "admin" || r.Review.Note != in.Note || r.Review.At.IsZero() || r.Review.Outcome != in.Outcome {
		t.Fatal("lost original or review")
	}
	if got, err := restored.action(id, "enable", syncConfirmation{}); err != nil || got == "" {
		t.Fatal("fresh confirmation unavailable")
	}
}

func TestSyncReviewLegacy(t *testing.T) {
	for _, r := range []syncRecord{{Status: "running"}, {Status: "failed", Error: errUnknownSyncRollback.Error()}, {Status: "failed", Error: errUnknownSyncCommit.Error()}, {Status: "failed", Uncertain: true}} {
		path := filepath.Join(t.TempDir(), "state")
		r.Started = time.Now()
		if err := savePrivateJSON(path, []syncJob{{jobData: jobData{ID: "test", Runs: []syncRecord{r}}}}); err != nil {
			t.Fatal(err)
		}
		_, s := testSync(t, path)
		if !s.list()[0].Runs[0].Uncertain {
			t.Fatal("legacy record not guarded")
		}
		if _, err := s.action("test", "run", syncConfirmation{}); !errors.Is(err, errSyncReview) {
			t.Fatal("legacy confirmation allowed")
		}
	}
	if (syncRecord{Status: "failed", Error: "ordinary"}).needsReview() {
		t.Fatal("ordinary errors must remain retryable")
	}
}
