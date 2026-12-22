package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func inspectionFixture(t *testing.T, dir string) (*hub, *inspectionService) {
	t.Helper()
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.close)
	s := newInspectionService(h, dir)
	t.Cleanup(s.stop)
	return h, s
}

func TestInspectionLifecycle(t *testing.T) {
	dir := t.TempDir()
	h, s := inspectionFixture(t, dir)
	src := h.get("shop_demo")
	mux := http.NewServeMux()
	s.routes(mux)
	call := func(method, path, body string, want int, v any) {
		t.Helper()
		req := httptest.NewRequest(method, "http://localhost:7788/api/inspection/"+path, strings.NewReader(body))
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, req)
		if response.Code != want || response.Header().Get("Cache-Control") != "no-store" {
			t.Fatal(response.Code, response.Body.String())
		}
		if v != nil && json.Unmarshal(response.Body.Bytes(), v) != nil {
			t.Fatal("invalid inspection response")
		}
	}
	call("GET", "unknown", "", 404, nil)
	call("POST", "shop_demo/run", `{"sql":"DROP TABLE orders"}`, 400, nil)
	call("POST", "shop_demo/schedule", `{"enabled":true,"at":"25:00"}`, 400, nil)
	var state inspectionState
	call("GET", "shop_demo", "", 200, &state)
	if len(state.Reports) != 0 || state.Enabled {
		t.Fatal(state)
	}
	var r inspectionReport
	for range 2 {
		call("POST", "shop_demo/run", "{}", 200, &r)
	}
	if r.Trigger != "manual" || len(r.Items) != 6 || r.Items[0].Status != "ok" {
		t.Fatal(r)
	}
	for _, i := range r.Items {
		if i.Status == "unavailable" || i.Status == "critical" {
			t.Fatal(i)
		}
	}
	if _, err := src.db.Exec("DELETE FROM orders"); err == nil {
		t.Fatal("demo writable")
	}
	countRows(t, src, "SELECT COUNT(*) FROM orders", 360)
	call("POST", "shop_demo/schedule", `{"enabled":true,"at":"03:15"}`, 200, &state)
	if !state.Enabled || state.At != "03:15" || state.Next == nil || len(state.Reports) != 1 {
		t.Fatal(state)
	}
	s.tick(*state.Next)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && s.snapshot(src).Running {
		time.Sleep(10 * time.Millisecond)
	}
	after := s.snapshot(src)
	if len(after.Reports) != 2 || after.Reports[0].Trigger != "scheduled" || !after.Next.After(*state.Next) {
		t.Fatal(after)
	}
	if len(s.snapshot(h.get("ops_demo")).Reports) > 0 {
		t.Fatal("history crossed sources")
	}
	fi, err := os.Stat(s.file(inspectionKey(src)))
	if err != nil || fi.Mode().Perm() != 0600 {
		t.Fatal("invalid report permissions")
	}
	h2, s2 := inspectionFixture(t, dir)
	restored := s2.snapshot(h2.get("shop_demo"))
	if restored.Enabled || restored.Next != nil || restored.At != "03:15" || len(restored.Reports) != 2 {
		t.Fatal(restored)
	}
	call("POST", "shop_demo/schedule", `{"enabled":false}`, 200, nil)
	if st := s.snapshot(src); st.Enabled || st.Next != nil {
		t.Fatal(st)
	}
}

func TestInspectionNoOverlap(t *testing.T) {
	h, s := inspectionFixture(t, "")
	src := h.get("shop_demo")
	conn, err := src.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := s.run(ctx, src); done <- err }()
	end := time.Now().Add(time.Second)
	for !s.snapshot(src).Running && time.Now().Before(end) {
		time.Sleep(time.Millisecond)
	}
	if _, err := s.run(context.Background(), src); err == nil {
		t.Fatal("overlap allowed")
	}
	cancel()
	if err := <-done; err == nil {
		t.Fatal("canceled report succeeded")
	}
	if len(s.snapshot(src).Reports) > 0 {
		t.Fatal("canceled report persisted")
	}
}

func TestInspectionDisconnect(t *testing.T) {
	h, s := inspectionFixture(t, "")
	src := h.get("shop_demo")
	if err := s.setSchedule(src, true, false, "05:00", time.Now()); err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	h.sources = h.sources[1:]
	h.mu.Unlock()
	defer src.close()
	s.tick(time.Now().Add(24 * time.Hour))
	if v := s.snapshot(src); v.Enabled || v.Next != nil || len(v.Reports) > 0 {
		t.Fatal("disconnected connection remained enabled")
	}
	if _, err := s.run(context.Background(), src); err == nil {
		t.Fatal("disconnected source inspected")
	}
}

func TestInspectionUnavailable(t *testing.T) {
	h, _ := inspectionFixture(t, "")
	src := h.get("shop_demo")
	src.close()
	report := inspectSource(context.Background(), src, "manual")
	if len(report.Items) != 1 || report.Items[0].Status != "critical" {
		t.Fatal(report)
	}
}

func TestInspectionRetainsDamagedHistory(t *testing.T) {
	h, s := inspectionFixture(t, t.TempDir())
	src := h.get("shop_demo")
	path := s.file(inspectionKey(src))
	malformed := []byte(`{"at":"03:00","reports":null}`)
	if err := os.WriteFile(path, malformed, 0600); err != nil {
		t.Fatal(err)
	}
	if s.snapshot(src).Warning == "" {
		t.Fatal("damaged history not reported")
	}
	if _, err := s.run(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || string(raw) != string(malformed) {
		t.Fatal("damaged history overwritten")
	}
}
