package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func snapshotArchive(t *testing.T, b *backupService) backupEntry {
	t.Helper()
	raw, err := json.Marshal(b.snapshot())
	if err != nil {
		t.Fatal(err)
	}
	var c backupCatalog
	if err := json.Unmarshal(raw, &c); err != nil || len(c.Backups) != 1 {
		t.Fatalf("unexpected catalog: count=%d err=%v", len(c.Backups), err)
	}
	return c.Backups[0]
}

func TestBackupIntegrityLocalLifecycle(t *testing.T) {
	h, _ := testSync(t, "")
	dir := t.TempDir()
	b := testBackups(t, h, dir)
	req := backupRequest{Source: "shop_demo", Scope: "selected", Tables: []selection{{Name: "products"}}}
	if err := b.addPlan(t.Context(), backupSchedule{backupRequest: req, At: "05:40", Keep: 1}); err != nil {
		t.Fatal(err)
	}
	b.tick(time.Now().Add(25 * time.Hour))
	awaitBackup(t, b, false)
	e := snapshotArchive(t, b)
	initial := e.LocalCheck
	if initial.Status != checkVerified || initial.VerifiedAt.IsZero() || e.PlanID == "" {
		t.Fatal("capture did not publish its successful verification")
	}
	path := b.path(e.ID)
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// A replacement with identical length and modification time still
	// invalidates the in-memory identity before the next background pass.
	damaged := append([]byte(nil), original...)
	damaged[0] ^= 1
	if err := os.WriteFile(path+".replacement", damaged, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path+".replacement", info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".replacement", path); err != nil {
		t.Fatal(err)
	}
	if c := snapshotArchive(t, b).LocalCheck; c.Status != checkPending || !c.VerifiedAt.Equal(initial.VerifiedAt) {
		t.Fatal("trusted stale success after replacement")
	}
	b.checkNext(time.Now())
	if c := snapshotArchive(t, b).LocalCheck; c.Status != checkCorrupt || !c.VerifiedAt.Equal(initial.VerifiedAt) {
		t.Fatal("missed same-size corruption or lost last success")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if snapshotArchive(t, b).LocalCheck.Status != checkMissing {
		t.Fatal("missing local-only backup counted as available")
	}
	b.checkNext(time.Now())
	b.stop()
	h2, _ := testSync(t, "")
	next := testBackups(t, h2, dir)
	if err := next.planAction(e.PlanID, "enable"); err != nil {
		t.Fatal(err)
	}
	if c := snapshotArchive(t, next).LocalCheck; c.Status != checkMissing || !c.VerifiedAt.Equal(initial.VerifiedAt) {
		t.Fatal("restart lost evidence of missing archive")
	}
	if err := os.WriteFile(path, original, 0600); err != nil {
		t.Fatal(err)
	}
	if snapshotArchive(t, next).LocalCheck.Status != checkPending {
		t.Fatal("trusted restored file before rechecking it")
	}
	next.checkNext(time.Now())
	if c := snapshotArchive(t, next).LocalCheck; c.Status != checkVerified || !c.VerifiedAt.After(initial.VerifiedAt) {
		t.Fatal("failed to detect recovery")
	}
}

func TestBackupIntegrityLegacyCatalog(t *testing.T) {
	h, _ := testSync(t, "")
	dir := t.TempDir()
	b := testBackups(t, h, dir)
	req := backupRequest{Source: "shop_demo", Scope: "selected", Tables: []selection{{Name: "products"}}}
	if err := b.beginBackup(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	b.stop()
	b.Backups[0].LocalCheck = nil
	if err := b.save(); err != nil {
		t.Fatal(err)
	}
	h2, _ := testSync(t, "")
	next := testBackups(t, h2, dir)
	if c := snapshotArchive(t, next).LocalCheck; c.Status != checkPending || !c.VerifiedAt.IsZero() {
		t.Fatal("legacy archive trusted without verification")
	}
	next.checkNext(time.Now())
	c := snapshotArchive(t, next).LocalCheck
	if c.Status != checkVerified || c.CheckedAt.IsZero() {
		t.Fatal("legacy archive was not rechecked")
	}
	next.checkNext(time.Now())
	if !snapshotArchive(t, next).LocalCheck.CheckedAt.Equal(c.CheckedAt) {
		t.Fatal("unchanged archive was rechecked too soon")
	}
	if c.current(c.CheckedAt.Add(backupCheckMaxAge+time.Minute)).Status != checkPending {
		t.Fatal("stale verification remained current")
	}
	next.stop()
	h3, _ := testSync(t, "")
	restarted := testBackups(t, h3, dir)
	if check := snapshotArchive(t, restarted).LocalCheck; check.Status != checkPending || !check.VerifiedAt.Equal(c.VerifiedAt) {
		t.Fatal("restart must keep historic success but invalidate current evidence")
	}
}

func TestBackupIntegrityRemoteHead(t *testing.T) {
	sum := sha256.Sum256([]byte("abc"))
	e := backupEntry{ID: strings.Repeat("A", 26), Bytes: 3, SHA256: fmt.Sprintf("%x", sum)}
	valid := base64.StdEncoding.EncodeToString(sum[:])
	for _, tc := range []struct {
		name                       string
		code                       int
		length, digest, kind, want string
	}{
		{"verified", 200, "3", valid, "FULL_OBJECT", checkVerified},
		{"length only", 200, "3", "", "", checkPending},
		{"composite", 200, "3", valid, "COMPOSITE", checkPending},
		{"bad size", 200, "1", valid, "", checkCorrupt},
		{"bad checksum", 200, "3", base64.StdEncoding.EncodeToString(make([]byte, 32)), "", checkCorrupt},
		{"invalid metadata", 200, "3", "invalid", "", checkUnknown},
		{"missing", 404, "", "", "", checkMissing},
		{"access denied", 403, "", "", "", checkUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != http.MethodHead || r.Header.Get("X-Amz-Checksum-Mode") != "ENABLED" || r.URL.Path != "/test-archives/datadeck/"+e.ID+".ddbak" {
					t.Error("expected one HEAD with checksums")
				}
				if tc.length != "" {
					w.Header().Set("Content-Length", tc.length)
				}
				if tc.digest != "" {
					w.Header().Set("X-Amz-Checksum-Sha256", tc.digest)
				}
				if tc.kind != "" {
					w.Header().Set("X-Amz-Checksum-Type", tc.kind)
				}
				w.WriteHeader(tc.code)
			}))
			defer server.Close()
			configureStore(t, server.URL)
			store, issue := newBackupStore()
			if issue != "" {
				t.Fatal(issue)
			}
			if got := store.(*s3BackupStore).check(t.Context(), e); got != tc.want || calls.Load() != 1 {
				t.Fatalf("status %q, requests %d", got, calls.Load())
			}
		})
	}
}

func TestBackupIntegrityExternalLossFetch(t *testing.T) {
	h, _ := testSync(t, "")
	b := testBackups(t, h, t.TempDir())
	b.store = &memoryBackupStore{}
	req := backupRequest{Source: "shop_demo", Scope: "selected", Tables: []selection{{Name: "products"}}, Remote: true}
	if err := b.beginBackup(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	e := snapshotArchive(t, b)
	if e.RemoteCheck.Status != checkPending {
		t.Fatal("upload alone marked as verified")
	}
	if err := os.Remove(b.path(e.ID)); err != nil {
		t.Fatal(err)
	}
	if err := b.fileAction(e.ID, "fetch"); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	restored := snapshotArchive(t, b)
	if restored.LocalCheck.Status != checkVerified || restored.RemoteCheck.Status != checkVerified {
		t.Fatal("verified fetch not reflected on both copies")
	}
	if b.fileAction(e.ID, "fetch") == nil {
		t.Fatal("fetch allowed over a local file")
	}
}

type blockingBackupCheck struct {
	memoryBackupStore
	entered chan struct{}
}

func (s *blockingBackupCheck) check(ctx context.Context, _ backupEntry) string {
	close(s.entered)
	<-ctx.Done()
	return checkUnknown
}

func TestBackupIntegrityStopAndSnapshots(t *testing.T) {
	h, _ := testSync(t, "")
	b := testBackups(t, h, t.TempDir())
	store := &blockingBackupCheck{entered: make(chan struct{})}
	b.store = store
	req := backupRequest{Source: "shop_demo", Scope: "selected", Tables: []selection{{Name: "products"}}, Remote: true}
	if err := b.beginBackup(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		b.checkNext(time.Now())
	}()
	select {
	case <-store.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("no remote check")
	}
	e := snapshotArchive(t, b)
	if e.RemoteCheck.Status != checkPending {
		t.Fatal("snapshot disturbed by in-flight check")
	}
	b.stop()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not cancel remote check")
	}
	if snapshotArchive(t, b).RemoteCheck.Status != checkPending {
		t.Fatal("shutdown published a failed verification")
	}
}

func TestBackupIntegrityInterruptedFetch(t *testing.T) {
	h, _ := testSync(t, "")
	b := testBackups(t, h, t.TempDir())
	b.store = &memoryBackupStore{}
	req := backupRequest{Source: "shop_demo", Scope: "selected", Tables: []selection{{Name: "products"}}, Remote: true}
	e, err := b.capture(t.Context(), h.get(req.Source), req, "manual", "")
	if err != nil {
		t.Fatal(err)
	}
	payload, err := os.ReadFile(b.path(e.ID))
	if err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	err = b.eraseLocal(e.ID)
	b.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for _, valid := range []bool{false, true} {
		data := append([]byte(nil), payload...)
		if !valid {
			data[0] ^= 1
		}
		if err = os.WriteFile(b.path(e.ID), data, 0600); err != nil {
			t.Fatal(err)
		}
		b.checkNext(time.Now())
		got := snapshotArchive(t, b)
		if got.Local != valid || valid && got.LocalCheck.Status != checkVerified {
			t.Fatal("incorrect orphan recovery")
		}
	}
}
