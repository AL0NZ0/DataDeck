package main

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Store the bytes but return a gateway timeout to model an upload whose
// acknowledgement was lost. HEAD responses can be varied independently.
func TestBackupReconcileUpload(t *testing.T) {
	dir := t.TempDir()
	catalog := filepath.Join(dir, "catalog.json")
	var puts, heads, gets atomic.Int32
	var object atomic.Pointer[[]byte]
	var status atomic.Value
	status.Store(checkVerified)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := os.ReadFile(catalog)
		var c backupCatalog
		if err != nil || json.Unmarshal(raw, &c) != nil || len(c.Backups) != 1 {
			t.Error("missing durable catalog")
			w.WriteHeader(500)
			return
		}
		e := c.Backups[0]
		if r.URL.Path != "/test-archives/datadeck/"+e.ID+".ddbak" {
			t.Error("wrong object")
		}
		switch r.Method {
		case http.MethodPut:
			n := puts.Add(1)
			if e.Remote || len(e.RemoteRef) != 64 || e.RemoteCheck == nil || e.RemoteCheck.Status != checkPending || r.Header.Get("If-None-Match") != "*" {
				t.Error("missing durable upload intent or conditional write")
			}
			data, err := io.ReadAll(r.Body)
			if err != nil || fmt.Sprintf("%x", sha256.Sum256(data)) != e.SHA256 {
				t.Error("bad request content")
			}
			if !object.CompareAndSwap(nil, &data) {
				w.WriteHeader(412)
			} else if n == 1 {
				w.WriteHeader(504)
			}
		case http.MethodHead:
			heads.Add(1)
			data := object.Load()
			if data == nil {
				w.WriteHeader(404)
				return
			}
			sum := sha256.Sum256(*data)
			switch status.Load() {
			case checkUnknown:
				w.WriteHeader(403)
				return
			case checkCorrupt:
				sum[0] ^= 1
			case checkPending:
				w.Header().Set("X-Amz-Checksum-Type", "COMPOSITE")
			}
			w.Header().Set("Content-Length", fmt.Sprint(len(*data)))
			w.Header().Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(sum[:]))
		case http.MethodGet:
			gets.Add(1)
			w.Write(*object.Load())
		default:
			t.Error("unexpected method")
			w.WriteHeader(405)
		}
	}))
	defer server.Close()
	start := func() *backupService {
		t.Helper()
		h, _ := testSync(t, "")
		b, err := newBackupService(h, dir)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	configureStore(t, server.URL)
	b := start()
	if err := b.beginBackup(t.Context(), backupRequest{Source: "shop_demo", Scope: "all", Remote: true}); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, true)
	e := snapshotArchive(t, b)
	if e.Remote || !e.Local || !e.needsReconciliation() || e.RemoteRef != "" || e.RemoteError == "" || b.fileAction(e.ID, "upload") == nil {
		t.Fatal("unacknowledged PUT trusted, lost, leaked or replayed")
	}
	b.stop()

	// A changed prefix must never trigger a probe or upload to another key.
	t.Setenv("DATADECK_S3_PREFIX", "different")
	b = start()
	b.checkNext(time.Now())
	if snapshotArchive(t, b).RemoteCheck.Status != checkUnknown || heads.Load() != 0 {
		t.Fatal("changed location probed or trusted")
	}
	for _, op := range []string{"upload", "fetch"} {
		if !errors.Is(b.fileAction(e.ID, op), errBackupLocation) {
			t.Fatal("changed location allowed")
		}
	}
	b.stop()

	configureStore(t, server.URL)
	t.Setenv("DATADECK_S3_ACCESS_KEY", "rotated-test-access")
	b = start()
	for _, want := range []string{checkPending, checkUnknown, checkCorrupt, checkVerified} {
		status.Store(want)
		b.checkNext(time.Now().Add(backupCheckPeriod))
		e = snapshotArchive(t, b)
		ok := want == checkVerified
		if e.RemoteCheck.Status != want || e.Remote != ok || (e.RemoteError == "") != ok || b.fileAction(e.ID, "upload") == nil {
			t.Fatalf("reconciliation disagrees with HEAD %s", want)
		}
	}
	if heads.Load() != 4 || puts.Load() != 1 || gets.Load() != 0 {
		t.Fatal("automatic transfer or missing verification")
	}
	if err := os.Remove(b.path(e.ID)); err != nil {
		t.Fatal(err)
	}
	if err := b.fileAction(e.ID, "fetch"); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	if gets.Load() != 1 || snapshotArchive(t, b).LocalCheck.Status != checkVerified {
		t.Fatal("could not recover verified remote copy")
	}

	// A new object appearing between the 404 and PUT must not be replaced.
	for _, conflict := range []bool{true, false} {
		old := object.Swap(nil)
		b.checkNext(time.Now().Add(backupCheckPeriod))
		if !snapshotArchive(t, b).canUpload() {
			t.Fatal("missing object cannot be repaired")
		}
		if conflict {
			object.Store(old)
		}
		if err := b.fileAction(e.ID, "upload"); err != nil {
			t.Fatal(err)
		}
		awaitBackup(t, b, conflict)
		b.checkNext(time.Now())
		e = snapshotArchive(t, b)
		if !e.Remote || e.RemoteCheck.Status != checkVerified || e.RemoteError != "" || conflict && object.Load() != old {
			t.Fatal("conditional retry overwrote object or failed to reconcile")
		}
	}
	if puts.Load() != 3 {
		t.Fatal("unexpected number of uploads")
	}
}

func TestBackupUploadIntentMustPersist(t *testing.T) {
	h, _ := testSync(t, "")
	b := testBackups(t, h, t.TempDir())
	store := &memoryBackupStore{}
	b.store = store
	e, err := b.capture(t.Context(), h.get("shop_demo"), backupRequest{Source: "shop_demo", Scope: "all"}, "manual", "")
	if err != nil {
		t.Fatal(err)
	}
	original := b.dir
	b.dir = filepath.Join(original, "catalog.json")
	err = b.stageUpload(e.ID)
	b.dir = original
	if !errors.Is(err, errBackupState) || snapshotArchive(t, b).tracksRemote() {
		t.Fatal("failed upload intent was not rolled back")
	}
	b.stop()
	// A local-only entry from an old interrupted upload has only an error.
	b.Backups[0].RemoteError = "upload interrupted"
	if err := b.save(); err != nil {
		t.Fatal(err)
	}
	h2, _ := testSync(t, "")
	legacy := testBackups(t, h2, original)
	if got := snapshotArchive(t, legacy); !got.tracksRemote() || got.canUpload() {
		t.Fatal("legacy failed upload bypassed reconciliation")
	}
}

func TestBackupRemoteObjectBinding(t *testing.T) {
	id := strings.Repeat("A", 26)
	store := &s3BackupStore{bucket: "test-archives", endpoint: "https://example.org", prefix: "datadeck"}
	e := backupEntry{ID: id, RemoteRef: remoteObjectRef(store, id)}
	if !e.matchesStore(store) || e.RemoteRef == "" {
		t.Fatal("missing location binding")
	}
	for _, other := range []*s3BackupStore{
		{bucket: "other", endpoint: store.endpoint, prefix: store.prefix},
		{bucket: store.bucket, endpoint: "https://example.com", prefix: store.prefix},
		{bucket: store.bucket, endpoint: store.endpoint, prefix: "other"},
	} {
		if e.matchesStore(other) {
			t.Fatal("binding ignored changed location")
		}
	}
}

func TestRemoteRetentionAfterRestart(t *testing.T) {
	e := backupEntry{Local: true, Remote: true, RemoteCheck: pendingBackup(checkedBackup(nil, checkMissing, nil))}
	if !e.needsReconciliation() || e.canUpload() {
		t.Fatal("restart allowed pruning or retry before the first HEAD")
	}
	e.RemoteCheck = checkedBackup(e.RemoteCheck, checkUnknown, nil)
	if !e.needsReconciliation() {
		t.Fatal("ambiguous HEAD allowed pruning")
	}
	e.RemoteCheck = checkedBackup(e.RemoteCheck, checkVerified, nil)
	if e.needsReconciliation() {
		t.Fatal("verified archive still pinned")
	}
}
