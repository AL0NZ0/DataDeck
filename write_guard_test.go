package main

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPendingWriteGuard(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.json")
	h, s := testSync(t, path)
	v := demoSpec()
	v.Tables = v.Tables[:1]
	a, err := s.put(t.Context(), "", v)
	if err != nil {
		t.Fatal(err)
	}
	v.Name = "other"
	b, err := s.put(t.Context(), "", v)
	if err != nil {
		t.Fatal(err)
	}
	runJob(t, s, b, "enable")
	token, err := s.action(b, "run", syncConfirmation{})
	if err != nil {
		t.Fatal(err)
	}
	dst := h.get(v.Target)
	now := time.Now()
	s.mu.Lock()
	_, j := s.find(a)
	j.Runs = []syncRecord{{Started: now, Status: "running", Attempts: 1}}
	j.running = &inFlight{}
	s.finishSync(t.Context(), j, nil, nil, errUnknownSyncCommit, false)
	s.mu.Unlock()
	s.tick(time.Now().Add(2 * time.Minute))
	x := s.list()[0]
	if x.Running || x.Next != nil || x.Blocked == "" || len(x.Runs) != 1 || x.Runs[0].Attempts != 0 {
		t.Fatalf("overlapping schedule not paused: %+v", x)
	}
	countRows(t, dst, "SELECT count(*) FROM orders", 0)
	if _, err = s.action(b, "run", syncConfirmation{}); !errors.Is(err, errPendingSync) {
		t.Fatal(err)
	}
	if err = s.reserveWrite(dst); !errors.Is(err, errPendingSync) {
		t.Fatal(err)
	}
	if err = s.reserveWrite(dst, selection{Name: "ORDERS"}); !errors.Is(err, errPendingSync) {
		t.Fatal(err)
	}
	if err = s.reserveWrite(dst, selection{Name: "customers"}); err != nil {
		t.Fatal(err)
	}
	s.releaseChange()
	for _, kind := range []string{"create", "compare"} {
		req := ddlRequest{Source: v.Source, Target: v.Target, Tables: v.Tables}
		ticket, _, err := s.issueChange(req, h.get(v.Source), dst, kind, [32]byte{})
		if err != nil {
			t.Fatal(err)
		}
		c := syncConfirmation{Token: ticket, Confirm: dst.Info.Name}
		if _, _, _, err = s.claimChange(c, kind == "create"); !errors.Is(err, errPendingSync) {
			t.Fatal(kind, err)
		}
		if _, _, _, err = s.claimChange(c, kind == "create"); err == nil || errors.Is(err, errPendingSync) {
			t.Fatal("ticket not consumed")
		}
	}
	_, reloaded := testSync(t, path)
	if reloaded.list()[0].Blocked == "" {
		t.Fatal("restart lost block")
	}
	data, _ := json.Marshal(s.list())
	if strings.Contains(string(data), "targetEndpoint") {
		t.Fatal("internal fingerprint in API")
	}
	s.mu.Lock()
	err = s.review(a, "admin", syncReviewInput{Started: now, Confirm: dst.Info.Name, Outcome: "reconciled", Note: "verified"})
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.action(b, "run", syncConfirmation{Token: token, Confirm: dst.Info.Name}); err == nil {
		t.Fatal("stale authorization replayed")
	}
	if x = s.list()[0]; x.Next != nil || x.Blocked != "" || x.Running {
		t.Fatal("review rearmed schedule")
	}
	runJob(t, s, b, "run")
	waitRun(t, s, "success")
}

func TestPendingWriteAliases(t *testing.T) {
	_, s := testSync(t, "")
	spec := demoSpec()
	spec.Target = "disconnected"
	dst := &source{Info: info{ID: "alias", Kind: "postgres"}, endpoint: "one", identity: "other_login"}
	j := &syncJob{jobData: jobData{ID: "test", syncSpec: spec, Runs: []syncRecord{{Status: "interrupted"}}}, TargetEndpoint: "one", TargetIdentity: "original_login"}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs = []*syncJob{j}
	for _, tt := range []struct {
		ns, name, endpoint string
		block              bool
	}{
		{"public", "orders", "one", true}, {"", "orders", "one", true}, {"other", "orders", "one", false}, {"", "Orders", "one", false}, {"", "orders", "two", false},
	} {
		dst.endpoint = tt.endpoint
		if (s.pendingWrite(dst, []selection{{Namespace: tt.ns, Name: tt.name}}) != nil) != tt.block {
			t.Error(tt)
		}
	}
	dst.Info.Kind = "mysql"
	dst.endpoint = "one"
	if s.pendingWrite(dst, []selection{{Namespace: "other", Name: "Orders"}}) == nil {
		t.Fatal("cross engine namespace")
	}
	j.TargetEndpoint = ""
	dst.identity = j.TargetIdentity
	if s.pendingWrite(dst, nil) == nil {
		t.Fatal("legacy target not matched")
	}
}

func TestPendingOrderStopsSync(t *testing.T) {
	h, s := testSync(t, "")
	v := demoSpec()
	id, err := s.put(t.Context(), "", v)
	if err != nil {
		t.Fatal(err)
	}
	dst := h.get(v.Target)
	h.changes = &changeService{h: h, records: []changeRecord{{changeOrder: changeOrder{Status: "unknown"}, TargetEndpoint: scheduleEndpoint(dst), Target: v.Tables[0]}}}
	if _, err = s.action(id, "run", syncConfirmation{}); !errors.Is(err, errPendingChange) {
		t.Fatal(err)
	}
	if err = s.reserveWrite(dst, v.Tables[1]); err != nil {
		t.Fatal(err)
	}
	s.releaseChange()
}
