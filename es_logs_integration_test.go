//go:build integration && adapters

package main

import (
	"context"
	"testing"
	"time"
)

// Keep the search fixture isolated even if separate adapter test URLs are set.
func TestESLogsIntegration(t *testing.T) {
	port := startContainer(t, "docker.elastic.co/elasticsearch/elasticsearch:8.17.3", 9200, []string{
		"discovery.type=single-node", "xpack.security.enabled=false", "ES_JAVA_OPTS=-Xms512m -Xmx512m",
	})
	c := newESClient(config{Host: "127.0.0.1", Port: port})
	defer c.close()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	for c.ping(ctx) != nil {
		if ctx.Err() != nil {
			t.Fatal("temporary Elasticsearch did not become ready")
		}
		time.Sleep(500 * time.Millisecond)
	}
	esTestSeed(t, c, "PUT", "/dd_logs", "application/json", `{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"properties":{"@timestamp":{"type":"date"},"host":{"type":"keyword"},"message":{"type":"text"}}}}`)
	esTestSeed(t, c, "POST", "/dd_logs/_bulk?refresh=true", "application/x-ndjson", `{"index":{}}
{"@timestamp":"2026-03-01T12:15:00Z","host":"demo-a","message":"outside end"}
{"index":{}}
{"@timestamp":"2026-03-01T12:00:00Z","host":"demo-a","message":"first retry"}
{"index":{}}
{"@timestamp":"2026-03-01T12:04:00Z","host":"demo-a","message":"second retry"}
{"index":{}}
{"@timestamp":"2026-03-01T12:08:00Z","host":"demo-b","message":"other"}
`)
	src := &source{Info: info{Kind: "elasticsearch", Database: "dd_*"}, es: c}
	start := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	q := esLogQuery{Index: "dd_logs", TimeField: "@timestamp", Start: start, End: start.Add(15 * time.Minute), Field: "host", Keyword: "demo-a"}
	out, err := queryESLogs(ctx, src, q)
	if err != nil || len(out.Rows) != 2 || out.Rows[0][2] != "second retry" || out.Rows[1][2] != "first retry" {
		t.Fatalf("field filter, sorting or time boundary mismatch: %v, %d rows", err, len(out.Rows))
	}
	q.Field, q.Keyword = "message", "second retry"
	out, err = queryESLogs(ctx, src, q)
	if err != nil || len(out.Rows) != 1 || out.Rows[0][1] != "second retry" {
		t.Fatalf("phrase filter mismatch: %v, %d rows", err, len(out.Rows))
	}
	q.Keyword = ""
	out, err = queryESLogs(ctx, src, q)
	if err != nil || len(out.Rows) != 3 {
		t.Fatalf("unfiltered window mismatch: %v, %d rows", err, len(out.Rows))
	}
}
