//go:build linux || darwin

package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
)

type mockService struct {
	state string
	fail  string
	calls []string
}

func (s *mockService) control(action string) (string, error) {
	s.calls = append(s.calls, action)
	if action == s.fail {
		return "", errors.New("simulated failure")
	}
	switch action {
	case "start":
		s.state = "active"
	case "stop":
		s.state = "inactive"
	case "show":
	default:
		panic("unsupported operation")
	}
	return s.state, nil
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func fixture(t *testing.T) (job, *mockService) {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	must(t, err)
	service := &mockService{state: "active"}
	j := job{invocation: strings.Repeat("a", 32), state: filepath.Join(base, "state"), vault: filepath.Join(base, "vault"), marker: filepath.Join(base, "run", "restart"), control: service.control}
	for _, path := range []string{j.state, j.vault, filepath.Dir(j.marker), filepath.Join(j.state, "backups"), filepath.Join(j.state, "sync.json.inspection")} {
		must(t, os.Mkdir(path, 0700))
	}
	put := func(name string, body []byte) {
		must(t, os.WriteFile(filepath.Join(j.state, name), body, 0600))
	}
	put("sync.json", []byte("[]"))
	for _, kind := range []string{"profiles", "automation"} {
		key := make([]byte, 32)
		_, err := rand.Read(key)
		must(t, err)
		block, err := aes.NewCipher(key)
		must(t, err)
		box, err := cipher.NewGCMWithRandomNonce(block)
		must(t, err)
		data := box.Seal(nil, nil, []byte("[]"), []byte("DataDeck "+kind+" v1"))
		envelope, err := json.Marshal(map[string]any{"version": 1, "data": data})
		must(t, err)
		put("sync.json."+kind+".key", key)
		put("sync.json."+kind+".json", envelope)
	}
	payload := []byte("synthetic archive")
	id := strings.Repeat("A", 26)
	put("backups/"+id+".ddbak", payload)
	put("backups/restores.json", []byte("[]"))
	put(catalog, []byte(fmt.Sprintf(`{"backups":[{"id":%q,"local":true,"bytes":%d,"sha256":"%x"}]}`, id, len(payload), sha256.Sum256(payload))))
	for name, schema := range map[string]string{
		teamDB:        "CREATE TABLE members(role TEXT,disabled INTEGER); INSERT INTO members VALUES('admin',0); CREATE TABLE events(id INTEGER)",
		performanceDB: "CREATE TABLE samples(at INTEGER); CREATE TABLE recording(source TEXT)",
	} {
		put(name, nil)
		dsn := (&url.URL{Scheme: "file", Path: filepath.Join(j.state, name)}).String()
		db, err := sql.Open("sqlite3", dsn)
		must(t, err)
		t.Cleanup(func() { db.Close() })
		// Keep a quiescent handle open so all schemas remain in WAL. A copy
		// of the base SQLite file alone cannot pass the table checks.
		_, err = db.Exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; " + schema)
		must(t, err)
	}
	return j, service
}

func snapshots(t *testing.T, j job) []string {
	t.Helper()
	var ids []string
	entries, err := os.ReadDir(j.vault)
	must(t, err)
	for _, d := range entries {
		if strings.HasPrefix(d.Name(), ".") {
			t.Fatalf("orphaned work directory %q", d.Name())
		}
		if idPattern.MatchString(d.Name()) {
			ids = append(ids, d.Name())
		}
	}
	return ids
}

func TestSnapshotAndDrill(t *testing.T) {
	j, svc := fixture(t)
	must(t, j.run([]string{"backup", "7"}))
	ids := snapshots(t, j)
	if len(ids) != 1 || !slices.Equal(svc.calls, []string{"show", "stop", "show", "show", "start", "show"}) {
		t.Fatalf("unexpected backup and service sequence: %d %v", len(ids), svc.calls)
	}
	id := ids[0]
	path := filepath.Join(j.vault, id, "state")
	for _, name := range []string{teamDB, teamDB + "-wal", performanceDB + "-wal", performanceDB + "-shm", "sync.json.profiles.key", catalog, "backups/restores.json"} {
		info, err := os.Stat(filepath.Join(path, name))
		if err != nil || info.Mode().Perm() != 0600 || info.Size() == 0 {
			t.Fatalf("incomplete copy: %s", name)
		}
	}
	if !privateDir(filepath.Join(path, "sync.json.inspection")) {
		t.Fatal("empty directory missing")
	}
	svc.calls = nil
	must(t, os.WriteFile(filepath.Join(j.state, "sync.json"), []byte("newer"), 0600))
	must(t, j.run([]string{"drill", id}))
	must(t, j.run([]string{"drill", id}))
	original, err := os.ReadFile(filepath.Join(j.state, "sync.json"))
	if err != nil || string(original) != "newer" || len(svc.calls) != 0 {
		t.Fatal("drill touched original state or service")
	}
	must(t, os.WriteFile(filepath.Join(path, "sync.json"), []byte("{}"), 0600))
	if j.run([]string{"drill", id}) == nil || j.run([]string{"drill", "../" + id}) == nil {
		t.Fatal("accepted corruption or unsafe path")
	}
	snapshots(t, j)
}

func TestBackupFailure(t *testing.T) {
	for _, reason := range []string{"inactive", "stop", "start", "symlink", "hardlink", "fifo", "perms", "missing key", "wrong key", "catalog", "sqlite", "missing catalog", "missing entry", "bad restores", "bad writes", "bad jobs"} {
		t.Run(reason, func(t *testing.T) {
			j, svc := fixture(t)
			must(t, j.run([]string{"backup", "1"}))
			prior := snapshots(t, j)
			svc.calls = nil
			path := func(name string) string { return filepath.Join(j.state, name) }
			switch reason {
			case "inactive":
				svc.state = "inactive"
			case "stop", "start":
				svc.fail = reason
			case "symlink":
				must(t, os.Symlink("sync.json", path("extra")))
			case "hardlink":
				must(t, os.Link(path("sync.json"), path("extra")))
			case "fifo":
				must(t, syscall.Mkfifo(path("extra"), 0600))
			case "perms":
				must(t, os.Chmod(path("sync.json"), 0644))
			case "missing key":
				must(t, os.Remove(path("sync.json.automation.key")))
			case "wrong key":
				must(t, os.WriteFile(path("sync.json.profiles.key"), make([]byte, 32), 0600))
			case "catalog":
				must(t, os.WriteFile(path("backups/"+strings.Repeat("A", 26)+".ddbak"), []byte("modified"), 0600))
			case "missing catalog":
				must(t, os.Remove(path(catalog)))
			case "missing entry":
				must(t, os.WriteFile(path(catalog), []byte(`{"backups":[]}`), 0600))
			case "bad restores":
				must(t, os.WriteFile(path(restores), []byte("[{}]"), 0600))
			case "bad writes":
				must(t, os.WriteFile(path(writes), []byte("null"), 0600))
			case "bad jobs":
				must(t, os.WriteFile(path("sync.json"), []byte("[null]"), 0600))
			case "sqlite":
				must(t, os.WriteFile(path("damaged.sqlite"), []byte("invalid"), 0600))
			}
			if j.run([]string{"backup", "1"}) == nil || !slices.Equal(prior, snapshots(t, j)) {
				t.Fatal("failed backup published or removed a snapshot")
			}
			switch reason {
			case "inactive":
				if !slices.Equal(svc.calls, []string{"show"}) {
					t.Fatal("started an inactive service")
				}
			case "start":
				if svc.state != "inactive" {
					t.Fatal("unexpected service state")
				}
				svc.fail = ""
				must(t, j.run([]string{"recover"}))
				if svc.state != "active" {
					t.Fatal("recovery did not start service")
				}
			default:
				if svc.state != "active" || !slices.Contains(svc.calls, "start") {
					t.Fatal("no restart after failed backup")
				}
			}
			before := len(svc.calls)
			must(t, j.run([]string{"recover"}))
			if len(svc.calls) != before {
				t.Fatal("unexpected second restart")
			}
		})
	}
}

func TestRetentionAndLock(t *testing.T) {
	j, svc := fixture(t)
	unrelated := filepath.Join(j.vault, "datadeck-unrelated")
	must(t, os.Mkdir(unrelated, 0700))
	for _, keep := range []string{"0", "-1", "366"} {
		if j.run([]string{"backup", keep}) == nil || len(svc.calls) > 0 {
			t.Fatal("invalid retention allowed")
		}
	}
	base := j.control
	j.control = func(action string) (string, error) {
		if action == "stop" {
			for _, args := range [][]string{{"backup", "1"}, {"recover"}, {"drill", "current"}} {
				if err := j.run(args); err == nil || !strings.Contains(err.Error(), "互斥锁") {
					t.Fatalf("lock failed: %v", err)
				}
			}
		}
		return base(action)
	}
	must(t, j.run([]string{"backup", "2"}))
	first := snapshots(t, j)[0]
	must(t, j.run([]string{"backup", "2"}))
	must(t, j.run([]string{"backup", "2"}))
	ids := snapshots(t, j)
	if len(ids) != 2 || slices.Contains(ids, first) || !privateDir(unrelated) {
		t.Fatal("incorrect retention")
	}
	must(t, os.WriteFile(filepath.Join(j.vault, ids[0], "manifest.json"), []byte("{}"), 0600))
	if j.run([]string{"backup", "1"}) == nil || len(snapshots(t, j)) != 3 {
		t.Fatal("pruned backups despite an invalid manifest")
	}
}

func TestUnconfirmedStopAndRecovery(t *testing.T) {
	j, svc := fixture(t)
	j.control = func(action string) (string, error) {
		if action == "stop" {
			return "", nil
		} // active despite a successful command
		return svc.control(action)
	}
	if j.run([]string{"backup", "1"}) == nil || len(snapshots(t, j)) != 0 || !slices.Contains(svc.calls, "start") {
		t.Fatal("copied without confirmed shutdown or skipped recovery")
	}
	// Simulate the main worker being killed, with the vault unavailable.
	must(t, j.recordRestart(nil))
	must(t, os.Rename(j.vault, j.vault+"-offline"))
	svc.state = "inactive"
	must(t, j.run([]string{"recover"}))
	if svc.state != "active" {
		t.Fatal("recovery depended on backup storage")
	}
}

func TestPrivateDestination(t *testing.T) {
	j, svc := fixture(t)
	must(t, os.Chmod(j.vault, 0755))
	if j.run([]string{"backup", "1"}) == nil || len(svc.calls) > 0 {
		t.Fatal("used unsafe vault permissions")
	}
	j.vault = filepath.Join(j.state, "backups")
	if j.run([]string{"backup", "1"}) == nil || len(svc.calls) > 0 {
		t.Fatal("backup into source was accepted")
	}
}

// Simulate both the deferred restart and ExecStopPost failing. A later
// invocation must not start the service or remove evidence of the failure.
func verifyStaleRecovery(t *testing.T, j job, allowStart func(), writes func() int) {
	t.Helper()
	if j.run([]string{"backup", "1"}) == nil || j.run([]string{"recover"}) == nil || writes() != 3 {
		t.Fatal("expected stop followed by two failed restart attempts")
	}
	first, err := os.ReadFile(j.marker)
	must(t, err)
	allowStart()
	j.invocation = strings.Repeat("b", 32)
	if !errors.Is(j.run([]string{"backup", "1"}), errMarker) || !errors.Is(j.run([]string{"recover"}), errMarker) {
		t.Fatal("accepted restart marker from a previous invocation")
	}
	second, err := os.ReadFile(j.marker)
	must(t, err)
	if writes() != 3 || !slices.Equal(first, second) || len(snapshots(t, j)) != 0 {
		t.Fatal("changed stale marker, started service or published a failed backup")
	}
}

func TestSystemdStaleRecovery(t *testing.T) {
	j, svc := fixture(t)
	svc.fail = "start"
	verifyStaleRecovery(t, j, func() { svc.fail = "" }, func() int {
		n := 0
		for _, v := range svc.calls {
			if v == "start" || v == "stop" {
				n++
			}
		}
		return n
	})
}

func TestSystemdMissingMarkerAfterStop(t *testing.T) {
	j, svc := fixture(t)
	j.control = func(action string) (string, error) {
		if action == "stop" {
			must(t, os.Remove(j.marker))
		}
		return svc.control(action)
	}
	if !errors.Is(j.run([]string{"backup", "1"}), errMarker) || len(snapshots(t, j)) != 0 {
		t.Fatal("published without confirming service recovery")
	}
	must(t, j.run([]string{"recover"}))
	if slices.Contains(svc.calls, "start") {
		t.Fatal("restarted without a marker")
	}
}

func TestInvalidInvocationAndLegacyMarker(t *testing.T) {
	j, svc := fixture(t)
	for _, id := range []string{"", strings.Repeat("x", 32), strings.Repeat("a", 31)} {
		bad := j
		bad.invocation = id
		if bad.run([]string{"backup", "1"}) == nil || bad.run([]string{"recover"}) == nil {
			t.Fatal("accepted malformed invocation ID")
		}
	}
	must(t, os.WriteFile(j.marker, nil, 0600))
	if !errors.Is(j.run([]string{"recover"}), errMarker) || len(svc.calls) != 0 {
		t.Fatal("accepted unbound legacy marker")
	}
}

func TestDrillJournalCompatibility(t *testing.T) {
	// A running operation in a copied journal is valid. Only application
	// startup should mark it unknown. Legacy restores did not store a kind.
	id := strings.Repeat("A", 26)
	row := fmt.Sprintf(`"id":%q,"version":%q,"endpoint":"fixture","sourceName":"source","targetName":"target","actor":"admin","started":"2026-01-01T00:00:00Z","status":"running","tables":[{"name":"products"}]`, id, id)
	restore := fmt.Sprintf(`{%s,"archiveId":%q}`, row, id)
	write := fmt.Sprintf(`{%s,"kind":"schema"}`, row)
	if !validStateJSON(restores, []byte("["+restore+"]")) || !validStateJSON(writes, []byte("["+write+"]")) {
		t.Fatal("rejected interrupted or legacy journal")
	}
	if validStateJSON(writes, []byte("["+restore+"]")) || validStateJSON(restores, []byte("["+write+"]")) || validStateJSON(restores, []byte("["+restore+","+restore+"]")) {
		t.Fatal("accepted swapped or duplicate journal records")
	}
}

func TestCatalogCompatibility(t *testing.T) {
	id := strings.Repeat("B", 26)
	remote := fmt.Sprintf(`{"id":%q,"bytes":20,"remote":true,"sha256":%q}`, id, strings.Repeat("a", 64))
	if !archives(nil, manifest{}) || !archives([]byte(`{"backups":[`+remote+`]}`), manifest{}) {
		t.Fatal("empty state or remote-only catalog must be accepted")
	}
	for _, bad := range []string{
		`{"backups":[` + remote + "," + remote + `]}`,
		`{"backups":[` + strings.ReplaceAll(remote, "aaaaaaaa", "zzzzzzzz") + `]}`,
		`{"backups":[],"plans":[{"id":"` + id + `","keep":0,"at":"08:00"}]}`,
		`{"backups":[],"plans":[{"id":"` + id + `","keep":1,"at":"26:00"}]}`,
	} {
		if archives([]byte(bad), manifest{}) {
			t.Fatal("accepted corrupt catalog")
		}
	}
}
