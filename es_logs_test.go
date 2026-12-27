package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func esLogFixture() esLogQuery {
	at := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	return esLogQuery{Index: "dd_logs", TimeField: "@timestamp", Start: at, End: at.Add(15 * time.Minute), Field: "host.name", Keyword: "literal * or (text)"}
}

func esLogsSource(t *testing.T, h http.HandlerFunc) *source {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &source{Info: info{Kind: "elasticsearch", Database: "dd_*", ID: "dd-test"}, es: &esClient{base: srv.URL, client: srv.Client()}}
}

func esLogRequest(h *hub, id, role string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/sources/"+id+"/es-logs", bytes.NewReader(body))
	req.SetPathValue("id", id)
	if role != "" {
		req = req.WithContext(context.WithValue(req.Context(), teamContextKey{}, &teamRequest{user: teamUser{Name: "tester", Role: role}}))
	}
	out := httptest.NewRecorder()
	esLogsHandler(h)(out, req)
	return out
}

func TestESLogsHandler(t *testing.T) {
	q := esLogFixture()
	src := esLogsSource(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.RequestURI != "/dd_logs/_search?allow_partial_search_results=false" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("expected a fixed read-only search endpoint and JSON payload")
		}
		var body struct {
			Size   int      `json:"size"`
			Source []string `json:"_source"`
			Query  struct {
				Bool struct {
					Filter []map[string]map[string]any `json:"filter"`
				} `json:"bool"`
			} `json:"query"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Size != esLogsLimit+1 || strings.Join(body.Source, ",") != "@timestamp,host.name,message" || len(body.Query.Bool.Filter) != 2 {
			t.Error("unexpected fields, size or filter count")
			return
		}
		bounds, _ := body.Query.Bool.Filter[0]["range"][q.TimeField].(map[string]any)
		if bounds["gte"] != "2026-03-01T12:00:00Z" || bounds["lt"] != "2026-03-01T12:15:00Z" || body.Query.Bool.Filter[1]["match_phrase"][q.Field] != q.Keyword {
			t.Error("expected a half-open range and one literal phrase")
		}
		io.WriteString(w, `{"timed_out":false,"_shards":{"total":1,"successful":1,"failed":0},"hits":{"hits":[{"_index":"dd_logs","_source":{"@timestamp":"2026-03-01T12:01:00Z","host":{"name":"demo","other":"private"},"unselected":"private","message":"synthetic"}}]}}`)
	})
	h := &hub{sources: []*source{src}}
	body, _ := json.Marshal(q)
	out := esLogRequest(h, src.Info.ID, "admin", body)
	if out.Code != http.StatusOK || out.Header().Get("Cache-Control") != "no-store" || strings.Contains(out.Body.String(), "private") {
		t.Fatal("unexpected response status, caching or leaked fields", out.Code)
	}
	var result result
	if err := json.Unmarshal(out.Body.Bytes(), &result); err != nil || len(result.Rows) != 1 || len(result.Rows[0]) != 3 || result.Rows[0][1] != "demo" || result.Rows[0][2] != "synthetic" {
		t.Fatal("unexpected projection of nested fields")
	}
}

func TestESLogsRejectInvalidInputBeforeSearch(t *testing.T) {
	src := esLogsSource(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("invalid request contacted Elasticsearch")
		http.Error(w, "unreachable", 500)
	})
	h := &hub{sources: []*source{src}}
	q := esLogFixture()
	body, _ := json.Marshal(q)
	for _, role := range []string{"analyst", "observer", ""} {
		if out := esLogRequest(h, src.Info.ID, role, body); out.Code != http.StatusForbidden {
			t.Fatalf("unexpected status for %q: %d", role, out.Code)
		}
	}
	if out := esLogRequest(h, "disconnected", "admin", body); out.Code != http.StatusNotFound {
		t.Fatalf("unexpected status for disconnected source: %d", out.Code)
	}
	if out := esLogRequest(h, src.Info.ID, "admin", []byte(`{"query":{"match_all":{}}}`)); out.Code != http.StatusBadRequest {
		t.Fatal("arbitrary DSL accepted")
	}
	for _, bad := range []func(*esLogQuery){
		func(q *esLogQuery) { q.Index = "dd_*" },
		func(q *esLogQuery) { q.Index = "other" },
		func(q *esLogQuery) { q.Index = "dd_logs,other" },
		func(q *esLogQuery) { q.Index = "dd_logs/other" },
		func(q *esLogQuery) { q.Field = "host.*" },
		func(q *esLogQuery) { q.Field = "_source" },
		func(q *esLogQuery) { q.TimeField = "@timestamp,hidden" },
		func(q *esLogQuery) { q.End = q.Start },
		func(q *esLogQuery) { q.End = q.Start.Add(24*time.Hour + 1) },
		func(q *esLogQuery) { q.Keyword = strings.Repeat("测", 257) },
	} {
		v := q
		bad(&v)
		if _, err := queryESLogs(t.Context(), src, v); err == nil {
			t.Fatal("invalid query accepted")
		}
	}
}

func TestESLogsRejectPartialAndOversizedResponses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"timeout", 200, `{"timed_out":true,"_shards":{"total":1,"successful":1,"failed":0},"hits":{"hits":[]}}`},
		{"terminated", 200, `{"timed_out":false,"terminated_early":true,"_shards":{"total":1,"successful":1,"failed":0},"hits":{"hits":[]}}`},
		{"missing shard status", 200, `{"timed_out":false,"hits":{"hits":[]}}`},
		{"partial shards", 200, `{"timed_out":false,"_shards":{"total":2,"successful":1,"failed":1},"hits":{"hits":[]}}`},
		{"wrong index", 200, `{"timed_out":false,"_shards":{"total":1,"successful":1,"failed":0},"hits":{"hits":[{"_index":"other","_source":{"message":"private"}}]}}`},
		{"missing hits", 200, `{"timed_out":false,"_shards":{"total":1,"successful":1,"failed":0}}`},
		{"forbidden", 403, `{"error":"private"}`},
		{"bad mapping", 400, `{"error":"private"}`},
		{"redirect", 307, "private"},
		{"over size limit", 200, strings.Repeat(" ", esLogsMaxBytes+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := esLogsSource(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/other" {
					t.Error("followed redirect")
				}
				if tc.status == 307 {
					w.Header().Set("Location", "/other")
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			out, err := queryESLogs(t.Context(), src, esLogFixture())
			if err == nil || strings.Contains(err.Error(), "private") || len(out.Rows) != 0 {
				t.Error("expected a redacted error and no result")
			}
		})
	}
}

func TestESLogsLimitAndConcurrentDisconnect(t *testing.T) {
	body, _ := json.Marshal(esLogFixture())
	var h hub
	var id string
	src := esLogsSource(t, func(w http.ResponseWriter, r *http.Request) {
		if err := h.remove(id); err != nil {
			t.Error("could not simulate disconnect", err)
		}
		io.WriteString(w, `{"timed_out":false,"_shards":{"total":1,"successful":1,"failed":0},"hits":{"hits":[{"_index":"dd_logs","_source":{"message":"stale"}}]}}`)
	})
	id = src.Info.ID
	if err := h.add(src); err != nil {
		t.Fatal(err)
	}
	out := esLogRequest(&h, id, "admin", body)
	if out.Code != http.StatusConflict || strings.Contains(out.Body.String(), "stale") {
		t.Fatalf("stale query response delivered: %d", out.Code)
	}

	limited := esLogsSource(t, func(w http.ResponseWriter, r *http.Request) {
		row := `{"_index":"dd_logs","_source":{"host.name":"demo","message":"` + strings.Repeat("测", esLogValueLimit+1) + `"}}`
		io.WriteString(w, `{"timed_out":false,"_shards":{"total":1,"successful":1,"failed":0},"hits":{"hits":[`+strings.Repeat(row+",", esLogsLimit)+row+`]}}`)
	})
	result, err := queryESLogs(t.Context(), limited, esLogFixture())
	if err != nil || !result.Truncated || len(result.Rows) != esLogsLimit || result.Rows[0][1] != "demo" || !strings.HasSuffix(result.Rows[0][2].(string), "…") {
		t.Error("row or field limits not enforced", err)
	}
}
