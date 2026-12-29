//go:build minio

package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Run with go test -tags=minio -race -count=1 -run '^TestBackupMinIO$' .
// Use only a local, preloaded image. No existing bucket or credentials are used.
func TestBackupMinIO(t *testing.T) {
	image := "quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z"
	docker := func(args ...string) *exec.Cmd {
		return exec.Command("docker", append([]string{"--context", "orbstack"}, args...)...)
	}
	socket, err := docker("context", "inspect", "orbstack", "--format", "{{.Endpoints.docker.Host}}").Output()
	if err != nil || !strings.HasPrefix(string(socket), "unix://") {
		t.Fatal("local OrbStack Unix socket required")
	}
	if err := docker("image", "inspect", image).Run(); err != nil {
		// Same release, built locally from the pinned upstream Go module.
		const sourceImage = "datadeck-test/minio:07c3a429bfed"
		if docker("image", "inspect", sourceImage).Run() != nil {
			t.Fatalf("preload %s or %s on OrbStack before running the minio test", image, sourceImage)
		}
		image = sourceImage
	}
	access, secret := rand.Text()[:16], rand.Text()
	cmd := docker("run", "--detach", "--rm", "--pull=never", "--publish", "127.0.0.1::9000",
		"--env", "MINIO_ROOT_USER", "--env", "MINIO_ROOT_PASSWORD", image, "server", "/data")
	cmd.Env = append(os.Environ(), "MINIO_ROOT_USER="+access, "MINIO_ROOT_PASSWORD="+secret)
	raw, err := cmd.Output()
	if err != nil {
		t.Fatal("unable to start disposable MinIO container")
	}
	id := strings.TrimSpace(string(raw))
	t.Cleanup(func() {
		if err := docker("stop", "--time", "3", id).Run(); err != nil {
			t.Error("unable to stop disposable MinIO container")
		}
	})
	addr, err := docker("port", id, "9000/tcp").Output()
	if err != nil {
		t.Fatal("cannot read MinIO port")
	}
	endpoint := strings.TrimSpace(string(addr))
	if host, _, err := net.SplitHostPort(endpoint); err != nil || host != "127.0.0.1" {
		t.Fatal("MinIO must listen on loopback")
	}
	configureStore(t, "http://"+endpoint)
	t.Setenv("DATADECK_S3_ACCESS_KEY", access)
	t.Setenv("DATADECK_S3_SECRET_KEY", secret)
	dir := t.TempDir()
	h, _ := testSync(t, "")
	b, err := newBackupService(h, dir)
	if err != nil {
		t.Fatal(err)
	}
	store, ok := b.store.(*s3BackupStore)
	if !ok {
		t.Fatal("test store unavailable")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	for {
		_, err := store.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &store.bucket})
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(storeError("创建临时桶", err))
		case <-time.After(250 * time.Millisecond):
		}
	}
	if err := b.beginBackup(ctx, backupRequest{Source: "shop_demo", Scope: "all", Remote: true}); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	if len(b.Backups) != 1 || !b.Backups[0].Remote || !b.Backups[0].Local {
		t.Fatal("missing local or remote copy")
	}
	entry := b.Backups[0]
	if status := store.check(ctx, entry); status != checkVerified {
		t.Fatalf("HEAD checksum verification: %s", status)
	}
	other := dir + "/different.ddbak"
	if err := os.WriteFile(other, []byte("must never replace archive"), 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(other)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	conflict := entry
	conflict.SHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte("must never replace archive")))
	if err := store.Put(ctx, conflict, file); err == nil || !strings.Contains(err.Error(), "HTTP 412") {
		t.Fatalf("expected conditional upload rejection, got %v", err)
	}
	if err := b.fileAction(entry.ID, "delete"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(b.path(entry.ID)); !os.IsNotExist(err) {
		t.Fatal("local copy was not removed")
	}
	if err := b.fileAction(entry.ID, "fetch"); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, b, false)
	f, _, _, err := openArchive(ctx, b.path(entry.ID), entry)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
}
