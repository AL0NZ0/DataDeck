//go:build integration && adapters

package main

import (
	"context"
	"testing"
	"time"
)

func TestDiagnosticESIntegration(t *testing.T) {
	port := startContainer(t, "docker.elastic.co/elasticsearch/elasticsearch:8.17.3", 9200, []string{
		"discovery.type=single-node", "xpack.security.enabled=false", "ES_JAVA_OPTS=-Xms512m -Xmx512m",
	})
	cfg := config{Kind: "elasticsearch", Host: "127.0.0.1", Port: port, Name: "diagnostics"}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	var src *source
	for ctx.Err() == nil {
		var err error
		src, err = openSource(ctx, cfg)
		if err == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if src == nil || src.es == nil {
		t.Fatal("temporary Elasticsearch did not become ready")
	}
	defer src.close()
	// In the disposable single-node cluster the extra replica cannot be
	// allocated, so both the healthy and unassigned filter paths are exercised.
	esTestSeed(t, src.es, "PUT", "/dd_health", "application/json", `{"settings":{"number_of_shards":1,"number_of_replicas":1}}`)
	var health esHealth
	if err := src.es.do(ctx, "/_cluster/health/dd_health?wait_for_status=yellow&timeout=25s", &health); err != nil || health.TimedOut || health.UnassignedShards == nil || *health.UnassignedShards != 1 {
		t.Fatal("expected a single unassigned replica")
	}
	src.Info.Database = "dd_*"
	nodes, err := diagnosticES(ctx, src, "nodes")
	if err != nil || len(nodes.Rows) != 1 {
		t.Fatalf("node view: %v, %d rows", err, len(nodes.Rows))
	}
	id := alertScope{Node: nodes.Rows[0][0].(string)}
	name := alertScope{Node: nodes.Rows[0][1].(string)}
	readings := esScopeSamples(ctx, src, []alertScope{id, name})
	for _, a := range []alertScope{id, name} {
		for _, metric := range []string{"nodeDiskUsedPercent", "nodeJvmHeapUsedPercent"} {
			if v, ok := readings[a].Values[metric]; !ok || v < 0 || v > 100 {
				t.Fatalf("invalid %s sample: %s", metric, readings[a].Issue)
			}
		}
	}
	shards, err := diagnosticES(ctx, src, "shards")
	if err != nil || len(shards.Rows) != 1 || shards.Rows[0][0] != "dd_health" || shards.Rows[0][2] != "r" || shards.Rows[0][3] != "UNASSIGNED" || shards.Rows[0][4] == "" {
		t.Fatalf("unassigned replica diagnostics: %v, %d rows", err, len(shards.Rows))
	}
	capacity, err := diagnosticES(ctx, src, "capacity")
	if err != nil || len(capacity.Rows) != 1 || capacity.Rows[0][0] != "dd_health" || capacity.Rows[0][1] == nil || capacity.Rows[0][2] == nil {
		t.Fatalf("capacity view: %v, %d rows", err, len(capacity.Rows))
	}
}
