package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestDiagnosticsRouting(t *testing.T) {
	var calls atomic.Int32
	h := &hub{}
	src := esDiagnosticSource(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 2 {
			h.mu.Lock()
			h.sources = nil
			h.mu.Unlock()
		}
		io.WriteString(w, `[{"index":"fixture","shard":"2","prirep":"r","state":"UNASSIGNED","unassigned.reason":"INDEX_CREATED"}]`)
	})
	src.Info.ID = "engine"
	h.sources = []*source{src}
	get := func(view, role string, code int) string {
		t.Helper()
		r := httptest.NewRequest("GET", "/", nil)
		r.SetPathValue("source", "engine")
		r.SetPathValue("view", view)
		r = r.WithContext(context.WithValue(r.Context(), teamContextKey{}, &teamRequest{user: teamUser{Name: "fixture", Role: role}}))
		w := httptest.NewRecorder()
		diagnosticHandler(h).ServeHTTP(w, r)
		if w.Code != code {
			t.Fatalf("role %s view %s returned %d, want %d", role, view, w.Code, code)
		}
		return w.Body.String()
	}
	get("shards", "analyst", 403)
	get("shards", "observer", 403)
	get("unknown", "admin", 400)
	if calls.Load() != 0 {
		t.Fatal("unexpected remote request")
	}
	if !strings.Contains(get("shards", "admin", 200), "UNASSIGNED") {
		t.Fatal("expected result")
	}
	if strings.Contains(get("shards", "admin", 409), "UNASSIGNED") {
		t.Fatal("returned stale data from a disconnected source")
	}
	get("shards", "admin", 404)
}
