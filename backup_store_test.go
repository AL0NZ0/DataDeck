package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func configureStore(t *testing.T, endpoint string) {
	t.Helper()
	for k, v := range map[string]string{"ENDPOINT": endpoint, "REGION": "", "BUCKET": "test-archives", "PREFIX": "", "ACCESS_KEY": "test-access", "SECRET_KEY": "test-secret", "SESSION_TOKEN": ""} {
		t.Setenv("DATADECK_S3_"+k, v)
	}
}

func TestBackupStoreConfig(t *testing.T) {
	configureStore(t, "")
	for _, name := range []string{"BUCKET", "ACCESS_KEY", "SECRET_KEY"} {
		t.Setenv("DATADECK_S3_"+name, "")
	}
	if s, msg := newBackupStore(); s != nil || msg != "" {
		t.Fatal("not configured")
	}
	for _, ep := range []string{"", "https://test-secret@example.org", "https://example.org/bucket", "https://example.org?hook=test-secret", "http://example.org", "file:///tmp"} {
		configureStore(t, ep)
		if s, msg := newBackupStore(); s != nil || msg == "" || strings.Contains(msg, "test-secret") {
			t.Fatal("unsafe endpoint accepted or reflected")
		}
	}
	for _, key := range []string{"/", "a/../b", "a//b", "data?a", "./backups", "../archive"} {
		configureStore(t, "https://example.org")
		t.Setenv("DATADECK_S3_PREFIX", key)
		if s, msg := newBackupStore(); s != nil || msg == "" {
			t.Fatal("unsafe prefix accepted")
		}
	}
	configureStore(t, "https://example.org/")
	s, msg := newBackupStore()
	if s == nil || msg != "" {
		t.Fatal("configured store unavailable")
	}
	key, err := s.(*s3BackupStore).key(strings.Repeat("A", 26))
	if err != nil || *key != "datadeck/"+strings.Repeat("A", 26)+".ddbak" {
		t.Fatal("bad default object name")
	}
}

func TestBackupStoreSignedRoundTrip(t *testing.T) {
	id := rand.Text()
	payload := strings.Repeat("test\x00备份", 75000)
	sum := sha256.Sum256([]byte(payload))
	var writes, reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if r.URL.Path != "/test-archives/ops/nightly/"+id+".ddbak" || !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=test-access/") || !strings.Contains(auth, "/ap-east-1/s3/aws4_request") || r.Header.Get("X-Amz-Security-Token") != "test-session" || strings.Contains(r.URL.RawQuery, "test-") {
			t.Error("unexpected URL, token or signing scope")
		}
		switch r.Method {
		case "PUT":
			writes.Add(1)
			if r.Header.Get("X-Amz-Checksum-Sha256") != base64.StdEncoding.EncodeToString(sum[:]) {
				t.Error("missing full archive checksum")
			}
			buf, err := io.ReadAll(r.Body)
			if err != nil || r.Header.Get("If-None-Match") != "*" || r.ContentLength != int64(len(payload)) || string(buf) != payload {
				t.Error("changed backup or missing upload condition")
			}
			w.WriteHeader(200)
		case "GET":
			reads.Add(1)
			w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
			io.WriteString(w, payload)
		default:
			t.Error("unexpected method")
			w.WriteHeader(405)
		}
	}))
	defer server.Close()
	configureStore(t, server.URL)
	t.Setenv("DATADECK_S3_SESSION_TOKEN", "test-session")
	t.Setenv("DATADECK_S3_REGION", "ap-east-1")
	t.Setenv("DATADECK_S3_PREFIX", "ops/nightly/")
	s, msg := newBackupStore()
	if s == nil || msg != "" {
		t.Fatal(msg)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "backup.ddbak")
	if err := os.WriteFile(path, []byte(payload), 0600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if s.Put(ctx, backupEntry{ID: "../unsafe"}, nil) == nil || s.Get(ctx, "missing/bad.id", path) == nil {
		t.Fatal("unsafe ID accepted")
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := s.Put(ctx, backupEntry{ID: id, SHA256: fmt.Sprintf("%x", sum)}, file); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("temp"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.Get(ctx, id, path); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != payload {
		t.Fatal("download mismatch")
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("download permissions")
	}
	if reads.Load() != 1 || writes.Load() != 1 {
		t.Fatal("unexpected object request count")
	}
}

func TestBackupStoreSafeFailures(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		switch n {
		case 1:
			w.Header().Set("Location", "/bad")
			w.WriteHeader(307)
		case 2:
			w.WriteHeader(403)
			fmt.Fprint(w, "<Error><Code>AccessDenied</Code><Message>test-secret</Message></Error>")
		case 3:
			w.Header().Set("Content-Length", "1000000")
			fmt.Fprint(w, "truncated")
		case 4:
			w.Header().Set("Content-Length", fmt.Sprint(maxBackupObject+1))
			w.WriteHeader(200)
		default:
			t.Error("unexpected retry, redirect or invalid input was sent")
		}
	}))
	defer srv.Close()
	configureStore(t, srv.URL)
	s, msg := newBackupStore()
	if s == nil || msg != "" {
		t.Fatal(msg)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "archive")
	if err := os.WriteFile(path, []byte("untouched"), 0600); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		err := s.Get(context.Background(), rand.Text(), path)
		if err == nil || strings.Contains(err.Error(), "test-") || strings.Contains(err.Error(), srv.URL) || int(requests.Load()) != i+1 {
			t.Fatalf("unredacted or missing error at %d", i)
		}
		if data, err := os.ReadFile(path); err != nil || string(data) != "untouched" {
			t.Fatal("partial archive published")
		}
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Fatal("staging file leaked")
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Get(canceled, rand.Text(), path); err == nil {
		t.Fatal("canceled operation succeeded")
	}
	file, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := s.Put(context.Background(), backupEntry{ID: rand.Text(), SHA256: strings.Repeat("0", 64)}, file); err == nil {
		t.Fatal("accepted non-regular file")
	}
}
