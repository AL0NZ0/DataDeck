package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func esDiagnosticSource(t *testing.T, handler http.HandlerFunc) *source {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.ContentLength != 0 {
			t.Error("expected a read-only GET")
		}
		handler(w, r)
	}))
	t.Cleanup(srv.Close)
	return &source{Info: info{Kind: "elasticsearch"}, es: &esClient{base: srv.URL, client: srv.Client()}}
}

func TestDiagnosticESNodeReadings(t *testing.T) {
	var requests atomic.Int32
	src := esDiagnosticSource(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.RequestURI != esNodeCountersPath {
			t.Error("node request must be fixed and filter returned fields")
		}
		io.WriteString(w, `{
			"_nodes":{"total":3,"successful":3,"failed":0},
			"nodes":{
				"node-id-1":{"name":"hot","ip":"sensitive-address","transport_address":"private","jvm":{"mem":{"heap_used_in_bytes":25,"heap_max_in_bytes":100}},"fs":{"total":{"available_in_bytes":30,"total_in_bytes":200}}},
				"node-id-2":{"name":"duplicate","jvm":{"mem":{"heap_used_in_bytes":0,"heap_max_in_bytes":100}},"fs":{"total":{"available_in_bytes":50}}},
				"node-id-3":{"name":"duplicate","jvm":{"mem":{"heap_used_in_bytes":20,"heap_max_in_bytes":0}},"fs":{"total":{"total_in_bytes":1,"available_in_bytes":2}}}
			}
		}`)
	})
	var scopes []alertScope
	for _, node := range []string{"node-id-1", "hot", "node-id-2", "node-id-3", "duplicate", "missing", "*", "HOT"} {
		scopes = append(scopes, alertScope{Node: node})
	}
	got := esScopeSamples(t.Context(), src, scopes)
	if requests.Load() != 1 {
		t.Fatalf("expected one GET for all node thresholds, got %d", requests.Load())
	}
	for _, a := range scopes[:2] {
		if got[a].Values["nodeDiskUsedPercent"] != 85 || got[a].Values["nodeJvmHeapUsedPercent"] != 25 || got[a].Issue != "" {
			t.Fatalf("bad node counters %+v", got[a])
		}
	}
	if v, ok := got[scopes[2]].Values["nodeJvmHeapUsedPercent"]; !ok || v != 0 || len(got[scopes[2]].Values) != 1 {
		t.Fatal("missing filesystem data must not affect a valid zero heap reading")
	}
	for _, a := range scopes[3:] {
		if len(got[a].Values) != 0 || got[a].Issue == "" {
			t.Errorf("invalid or ambiguous scope %q yielded measurements", a.Node)
		}
	}
	out, err := diagnosticES(t.Context(), src, "nodes")
	if err != nil || len(out.Rows) != 3 || out.Rows[0][0] != "node-id-1" || out.Rows[1][2] != nil || out.Rows[1][3] != float64(0) || out.Rows[2][3] != nil {
		t.Fatal("node table lost identity or missing values", err)
	}
	encoded, _ := json.Marshal(out)
	if strings.Contains(string(encoded), "sensitive-address") || strings.Contains(string(encoded), "private") {
		t.Error("node details leaked addresses")
	}
}

func TestDiagnosticESUnavailableNodes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"partial", 200, `{"_nodes":{"total":2,"successful":1,"failed":1},"nodes":{"a":{"name":"hot","fs":{"total":{"total_in_bytes":1,"available_in_bytes":1}}}}}`},
		{"truncated", 200, `{"_nodes":{"total":2,"successful":2,"failed":0},"nodes":{"a":{"name":"hot"}}}`},
		{"no counters", 200, `{"nodes":{"a":{"name":"hot"}}}`},
		{"no permission", 403, `{"error":"private"}`},
		{"bad request", 400, `{"error":{"reason":"private"}}`},
		{"timeout", 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := esDiagnosticSource(t, func(w http.ResponseWriter, r *http.Request) {
				if tc.status == 0 {
					<-r.Context().Done()
					return
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
			defer cancel()
			a := alertScope{Node: "hot"}
			read := esScopeSamples(ctx, src, []alertScope{a})[a]
			if len(read.Values) != 0 || read.Issue == "" || strings.Contains(read.Issue, "private") {
				t.Errorf("invalid node result %+v", read)
			}
			if _, err := diagnosticES(ctx, src, "nodes"); err == nil || strings.Contains(err.Error(), "private") {
				t.Fatal("missing or unsafe diagnostic error")
			}
		})
	}
}

func TestDiagnosticESIndexViews(t *testing.T) {
	src := esDiagnosticSource(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_cat/shards/dd*":
			io.WriteString(w, `[
				{"index":"dd_test","shard":"0","prirep":"p","state":"STARTED"},
				{"index":".system","shard":"1","prirep":"p","state":"UNASSIGNED"},
				{"index":"dd_test","shard":"2","prirep":"r","state":"INITIALIZING"},
				{"index":"dd_test","shard":"2","prirep":"p","state":"UNASSIGNED","unassigned.reason":"NODE_LEFT","unassigned.details":"private","ip":"private"}
			]`)
		case "/_cat/indices/dd*":
			io.WriteString(w, `[
				{"index":"dd_empty","store.size":"0"},
				{"index":".system","store.size":"3000"},
				{"index":"dd_small","store.size":"99","docs.count":"3"},
				{"index":"dd_closed","store.size":null},
				{"index":"dd_large","store.size":"200","pri.store.size":"100","docs.count":"1"}
			]`)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	})
	src.Info.Database = "dd*"
	shards, err := diagnosticES(t.Context(), src, "shards")
	if err != nil || len(shards.Rows) != 2 || shards.Rows[0][2] != "p" || shards.Rows[0][4] != "NODE_LEFT" {
		t.Fatalf("invalid shard filtering: %v %v", shards.Rows, err)
	}
	b, _ := json.Marshal(shards)
	if strings.Contains(string(b), "private") {
		t.Error("diagnostic exposed shard internals")
	}
	capacity, err := diagnosticES(t.Context(), src, "capacity")
	if err != nil || len(capacity.Rows) != 4 || capacity.Rows[0][0] != "dd_large" || capacity.Rows[0][2] != int64(100) || capacity.Rows[2][1] != int64(0) || capacity.Rows[3][1] != nil {
		t.Fatalf("capacity ranking lost null or zero: %v %v", capacity.Rows, err)
	}
	if _, err := diagnosticES(t.Context(), src, "_search"); err == nil {
		t.Fatal("unexpected diagnostic action accepted")
	}
}

func TestDiagnosticESCapacityLimit(t *testing.T) {
	src := esDiagnosticSource(t, func(w http.ResponseWriter, r *http.Request) {
		var indices []map[string]string
		for i := 0; i <= esDiagnosticLimit; i++ {
			indices = append(indices, map[string]string{"index": fmt.Sprintf("dd_%d", i), "store.size": strconv.Itoa(i)})
		}
		json.NewEncoder(w).Encode(indices)
	})
	out, err := diagnosticES(t.Context(), src, "capacity")
	if err != nil || len(out.Rows) != esDiagnosticLimit || !out.Truncated || out.Rows[0][1] != int64(esDiagnosticLimit) {
		t.Fatal("rank and truncate only after all visible indices have been considered", err)
	}
}
