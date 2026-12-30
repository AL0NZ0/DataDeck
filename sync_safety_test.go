package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func assertSafetyPinned(t *testing.T, b *backupService, id string) {
	t.Helper()
	if err := b.fileAction(id, "delete"); err == nil || errors.Is(err, errBackupBusy) {
		t.Fatal("expected an execution pin after backup completed", err)
	}
	if _, err := os.Stat(b.path(id)); err != nil {
		t.Fatal("lost pinned archive", err)
	}
}

func TestSyncSafetyRetry(t *testing.T) {
	h, s, _, id := retryFixture(t)
	b := testBackups(t, h, t.TempDir())
	if err := b.protection(true); err != nil {
		t.Fatal(err)
	}
	release := holdOrders(t, h.get("sync_demo"))
	runJob(t, s, id, "run")
	first := awaitMonitor(t, s, waitingRetry).Runs[0].Safety
	if len(first) != 1 || first[0].Attempt != 1 {
		t.Fatal("missing first attempt backup", first)
	}
	assertSafetyPinned(t, b, first[0].ID)
	release()
	r := awaitMonitor(t, s, func(j jobView) bool { return !j.Running }).Runs[0]
	if r.Status != "success" || len(r.Safety) != 2 || r.Safety[0] != first[0] || r.Safety[1].Attempt != 2 || r.Safety[1].ID == first[0].ID {
		t.Fatal("expected two separate attempt backups", r)
	}
	for _, ref := range r.Safety {
		if err := b.fileAction(ref.ID, "delete"); err != nil {
			t.Fatal("completed run still pinned", err)
		}
	}
}

func TestSyncSafetyRestart(t *testing.T) {
	for _, outcome := range []string{"interrupted", "unknown", "save-failed"} {
		t.Run(outcome, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "jobs.json")
			archives := filepath.Join(dir, "backups")
			h, s := testSync(t, path)
			b := testBackups(t, h, archives)
			if err := b.protection(true); err != nil {
				t.Fatal(err)
			}
			spec := demoSpec()
			id, err := s.put(t.Context(), "", spec)
			if err != nil {
				t.Fatal(err)
			}
			start := time.Now().UTC()
			s.mu.Lock()
			_, j := s.find(id)
			j.Runs = []syncRecord{{Started: start, Trigger: "manual", Status: "running", Attempts: 1}}
			j.running = &inFlight{}
			s.mu.Unlock()
			err = b.protect(t.Context(), h.get(spec.Target), spec.Tables, func(archive string) error {
				if !errors.Is(b.fileAction(archive, "delete"), errBackupBusy) {
					t.Error("archive exposed during binding")
				}
				return s.bindSafety(j, archive)
			})
			if err != nil {
				t.Fatal(err)
			}
			ref := s.list()[0].Runs[0].Safety
			if len(ref) != 1 {
				t.Fatal("missing backup link")
			}
			assertSafetyPinned(t, b, ref[0].ID)
			if outcome != "interrupted" {
				s.mu.Lock()
				result := errUnknownSyncCommit
				if outcome == "save-failed" {
					s.path = dir
					result = nil
				}
				s.finishSync(t.Context(), j, nil, nil, result, false)
				s.mu.Unlock()
				if !s.list()[0].Runs[0].Uncertain {
					t.Fatal("unexpected release before restart")
				}
				assertSafetyPinned(t, b, ref[0].ID)
			}
			b.stop()
			s.stop()
			next, restored := testSync(t, path)
			catalog := testBackups(t, next, archives)
			r := restored.list()[0].Runs[0]
			if !r.Uncertain || len(r.Safety) != 1 || r.Safety[0] != ref[0] {
				t.Fatal("pending link lost on restart", r)
			}
			assertSafetyPinned(t, catalog, ref[0].ID)
			review := func(dest string) error {
				restored.mu.Lock()
				defer restored.mu.Unlock()
				restored.path = dest
				return restored.review(id, "admin", syncReviewInput{Started: start, Confirm: spec.Target, Outcome: "consistent", Note: "checked fixture"})
			}
			if err := review(dir); !errors.Is(err, errStore) {
				t.Fatal("expected review save error", err)
			}
			assertSafetyPinned(t, catalog, ref[0].ID)
			if err := review(path); err != nil {
				t.Fatal(err)
			}
			if err := catalog.fileAction(ref[0].ID, "delete"); err != nil {
				t.Fatal("reviewed backup still pinned", err)
			}
		})
	}
}

func TestSyncSafetyBindFailure(t *testing.T) {
	h, s := testSync(t, "")
	b := testBackups(t, h, t.TempDir())
	if err := b.protection(true); err != nil {
		t.Fatal(err)
	}
	spec := demoSpec()
	id, err := s.put(t.Context(), "", spec)
	if err != nil {
		t.Fatal(err)
	}
	badPath := t.TempDir()
	s.mu.Lock()
	_, j := s.find(id)
	j.Runs = []syncRecord{{Started: time.Now(), Trigger: "manual", Status: "running", Attempts: 1}}
	j.running = &inFlight{}
	s.path = badPath // Only the sync journal is unwritable. Archive creation must succeed.
	s.mu.Unlock()
	dst := h.get(spec.Target)
	s.executeSync(t.Context(), j, h.get(spec.Source), dst)
	if len(b.Backups) != 1 || s.list()[0].Runs[0].Status == "success" {
		t.Fatal("missing archive or write allowed despite failed binding")
	}
	countRows(t, dst, "SELECT COUNT(*) FROM orders", 0)
}

func TestRepairSafety(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sync.json")
	h, s := testSync(t, path)
	b := testBackups(t, h, filepath.Join(dir, "archives"))
	if err := b.protection(true); err != nil {
		t.Fatal(err)
	}
	// Fail the write journal after capture. A complete backup alone does
	// not authorize writing without a durable link.
	if err := os.Mkdir(s.writePath(), 0700); err != nil {
		t.Fatal(err)
	}
	apply := func(kind string) error {
		t.Helper()
		plan := testRepairPreview(t, s, kind)
		_, err := s.applyRepair(t.Context(), syncConfirmation{Token: plan.Token, Confirm: "sync_demo"})
		return err
	}
	if err := apply("data"); !errors.Is(err, errWriteHistory) || len(b.Backups) != 1 || len(s.writeList()) != 0 {
		t.Fatal("failed intent did not stop repair", err)
	}
	countRows(t, h.get("sync_demo"), "SELECT COUNT(*) FROM products WHERE price=1999", 1)
	if err := os.Remove(s.writePath()); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"data", "schema"} {
		if err := apply(kind); err != nil {
			t.Fatal(err)
		}
		r := s.writeList()[0]
		if r.Kind != kind || r.Status != "success" || r.SafetyID != b.Backups[0].ID || r.Tables[0].Name != "products" {
			t.Fatal("missing safety archive")
		}
		if err := b.fileAction(r.SafetyID, "delete"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRepairSafetyUncertain(t *testing.T) {
	dir := t.TempDir()
	path, archives := filepath.Join(dir, "sync.json"), filepath.Join(dir, "archives")
	h, s := testSync(t, path)
	b := testBackups(t, h, archives)
	if err := b.protection(true); err != nil {
		t.Fatal(err)
	}
	_, err := s.trackedWrite(t.Context(), h.get("shop_demo"), h.get("sync_demo"), "data", []selection{productsCheck.Table}, func() (int, error) {
		assertSafetyPinned(t, b, s.writeList()[0].SafetyID)
		return 0, errWriteUnknown
	})
	if !errors.Is(err, errWriteUnknown) {
		t.Fatal(err)
	}
	id := s.writeList()[0].SafetyID
	assertSafetyPinned(t, b, id)
	b.stop()
	s.stop()
	h, s = testSync(t, path)
	b = testBackups(t, h, archives)
	assertSafetyPinned(t, b, id)
	r := s.writeList()[0]
	s.mu.Lock()
	next, err := reviewWrite(s.writes, r.ID, "admin", writeReviewInput{Version: r.Version, Confirm: r.TargetName, Outcome: "consistent", Note: "verified fixture"})
	if err == nil {
		err = s.saveWrites(next)
	}
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err = b.fileAction(id, "delete"); err != nil {
		t.Fatal(err)
	}
}
