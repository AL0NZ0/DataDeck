package main

import (
	"database/sql"
	"slices"
	"strings"
	"testing"
)

// Keep this acceptance matrix independent of the JSON consumed by both apps.
// Even a synthetic handle must not make a command-only engine eligible for SQL.
func TestEngineCapabilities(t *testing.T) {
	const relational = "sql plan syncSource syncTarget compare backup change"
	cases := map[string]string{
		"mysql": relational + " replication", "postgres": relational + " replication", "sqlite": relational,
		"clickhouse": "sql plan syncSource change direct diagnostics", "doris": "sql change direct diagnostics",
		"redis": "commandWrite", "kafka": "commandWrite diagnostics", "mongodb": "diagnostics",
		"elasticsearch": "diagnostics", "rabbitmq": "diagnostics", "rocketmq": "diagnostics",
	}
	if len(cases) != len(engineCapabilities) || engineSupports("unknown", "sql") {
		t.Fatal("engine coverage changed")
	}
	for kind, expected := range cases {
		t.Run(kind, func(t *testing.T) {
			want := strings.Fields(expected)
			spec := engineCapabilities[kind]
			got := slices.Clone(spec.Features)
			slices.Sort(want)
			slices.Sort(got)
			if spec.Name == "" || !slices.Equal(want, got) {
				t.Fatalf("capabilities: %v, want %v", got, want)
			}
			has := func(key string) bool { return slices.Contains(want, key) }
			src := &source{Info: info{ID: "fixture", Kind: kind, Writable: true}, db: new(sql.DB)}
			peer := &source{Info: info{ID: "peer", Kind: "mysql", Writable: true}, db: new(sql.DB)}
			entry := backupEntry{Kind: kind, Local: true}
			for feature, allowed := range map[string]bool{
				"change":     eligibleChange(src),
				"direct":     directChangeKind(kind),
				"compare":    validReadPair(src, peer) == nil,
				"syncSource": validSyncPair(src, peer) == nil,
				"syncTarget": validSyncPair(peer, src) == nil,
				"backup":     validRestore(entry, src) == nil,
			} {
				if allowed != has(feature) {
					t.Errorf("%s eligibility = %t", feature, allowed)
				}
			}
			src.Info.Environment = "prod"
			if eligibleChange(src) || validRestore(entry, src) == nil || validSyncPair(peer, src) == nil || validPair(peer, src) == nil {
				t.Fatal("production write allowed")
			}
			src.Info.Environment = ""
			src.Info.Writable = false
			if eligibleChange(src) || validRestore(entry, src) == nil || validSyncPair(peer, src) == nil || validPair(peer, src) == nil {
				t.Fatal("read-only write allowed")
			}
			src.db = nil
			for _, feature := range want {
				if src.supportsDB(feature) {
					t.Fatalf("missing handle accepted for %s", feature)
				}
			}
		})
	}
}

func TestEngineMemberAccess(t *testing.T) {
	commands := map[string]string{"redis": "PING", "kafka": "TOPICS", "mongodb": "show collections", "elasticsearch": "CLUSTER", "rabbitmq": "LIST QUEUES", "rocketmq": "GROUPS"}
	for _, kind := range engineKinds() {
		t.Run(kind, func(t *testing.T) {
			src := &source{Info: info{ID: "session", ProfileID: "fixture", Kind: kind, Name: "fixture"}}
			text := commands[kind]
			if text == "" {
				text = "SELECT 1"
			}
			read := query{Text: text}
			user := teamUser{Name: "reader", Role: "analyst"}
			if user.canQuery(src, read) {
				t.Fatal("missing grant accepted")
			}
			user.Grants = []string{grantKey(src)}
			if !user.canQuery(src, read) || user.canQuery(src, query{Text: text, Token: "test"}) || user.canQuery(src, query{Text: "DELETE FROM fixture"}) {
				t.Fatal("invalid analyst permissions")
			}
			if user.permitted("GET /api/diagnostics/{source}/{view}") || user.permitted("POST /api/sources/{id}/es-logs") {
				t.Fatal("admin diagnostics exposed")
			}
			user.Role = "viewer"
			if user.canQuery(src, read) {
				t.Fatal("viewer granted console access")
			}
			user.Role = "analyst"
			src.Info.Writable = true
			if user.canQuery(src, read) {
				t.Fatal("writable connection accepted")
			}
			src.Info.Writable = false
			src.Info.Environment = "prod"
			if user.canQuery(src, read) {
				t.Fatal("stale grant accepted")
			}
		})
	}
}
