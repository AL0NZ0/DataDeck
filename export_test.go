package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Existing integration tests compare exact CSV contents. Production only
// reads a completed export in bounded chunks.
func (s *source) exportCSV(ctx context.Context, req exportRequest) ([]byte, int, error) {
	file, err := s.prepareCSV(ctx, "", req)
	if err != nil {
		return nil, 0, err
	}
	defer file.close()
	data, err := io.ReadAll(io.NewSectionReader(file.f, 0, int64(file.size)))
	return data, file.rows, err
}

func TestExportSpoolAndCancellation(t *testing.T) {
	dir := t.TempDir()
	h, _ := testSync(t, filepath.Join(dir, "sync.json"))
	s := h.get("shop_demo")
	file, err := s.prepareCSV(t.Context(), dir, exportRequest{Table: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	info, err := file.f.Stat()
	file.close()
	if err != nil || info.Mode().Perm()&0077 != 0 || file.rows != 360 || int64(file.size) != info.Size() {
		t.Fatal("unbounded, incomplete, or public CSV spool")
	}
	if _, err = s.prepareCSV(t.Context(), filepath.Join(dir, "missing"), exportRequest{Table: "orders"}); !errors.Is(err, errExportStorage) || strings.Contains(err.Error(), dir) {
		t.Fatal("temporary file failure exposed storage details")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if f, err := s.prepareCSV(ctx, dir, exportRequest{Table: "orders"}); f != nil || err == nil {
		t.Fatal("cancelled export produced a file")
	}
	body := `{"source":"shop_demo","table":"orders"}`
	w := &streamRecorder{ResponseRecorder: httptest.NewRecorder()}
	exportHandler(h)(w, workloadRequest("export", body))
	if w.Code != 200 || w.Header().Get("X-Export-Rows") != "360" || w.Header().Get("Content-Length") != strconv.Itoa(w.Body.Len()) || w.maxWrite > responseChunk || w.deadline.IsZero() {
		t.Fatal("invalid CSV headers or unbounded response")
	}
	assertNoSpool(t, dir)
}

func assertNoSpool(t *testing.T, dir string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, ".datadeck-export-*"))
	if err != nil || len(files) != 0 {
		t.Fatal("temporary files survived export")
	}
}

type failedSpool struct{}

func (failedSpool) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestExportByteLimitBeforeHeaders(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	// 4096 * (8191 bytes + newline) fits exactly before adding CSV headers.
	_, err = db.Exec(`CREATE VIEW oversized AS WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<4096) SELECT printf('%08191d',n) AS sample FROM seq;
	CREATE VIEW several AS SELECT * FROM oversized LIMIT 30;
	PRAGMA query_only=ON;`)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	s := &source{Info: info{ID: "synthetic", Kind: "sqlite", Demo: true}, db: db}
	h := &hub{sources: []*source{s}, jobs: &syncService{path: filepath.Join(dir, "sync.json")}}
	export := exportHandler(h)
	w := httptest.NewRecorder()
	export(w, workloadRequest("export", `{"source":"synthetic","table":"oversized"}`))
	if w.Code != 400 || w.Header().Get("Content-Disposition") != "" || w.Header().Get("X-Export-Rows") != "" || !json.Valid(w.Body.Bytes()) || !strings.Contains(w.Body.String(), "32 MiB") {
		t.Fatalf("oversized response returned a partial file: %d, %d bytes", w.Code, w.Body.Len())
	}
	assertNoSpool(t, dir)
	sink := &csvSink{ctx: t.Context(), w: io.Discard, size: exportBytes - 1}
	if _, err = sink.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	if _, err = sink.Write([]byte{0}); !errors.Is(err, errExportSize) {
		t.Fatal("accepted one byte above the limit")
	}
	sink = &csvSink{ctx: t.Context(), w: failedSpool{}}
	if _, err = sink.Write([]byte("sample")); !errors.Is(err, errExportStorage) {
		t.Fatal("ignored temporary file write failure")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	partial := &streamRecorder{ResponseRecorder: httptest.NewRecorder(), onWrite: func() error { cancel(); return nil }}
	export(partial, workloadRequest("export", `{"source":"synthetic","table":"several"}`).WithContext(ctx))
	advertised, err := strconv.Atoi(partial.Header().Get("Content-Length"))
	if err != nil || partial.writes != 1 || partial.Body.Len() >= advertised || h.workload.exports.Load() != 0 || db.Stats().InUse != 0 {
		t.Fatal("interrupted download continued or retained its slot")
	}
	assertNoSpool(t, dir)
}
