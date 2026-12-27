package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestDiagnosticMongoReplica(t *testing.T) {
	now := time.Now()
	member := func(i int, state string, health int, lag time.Duration) bson.D {
		return bson.D{{Key: "_id", Value: i}, {Key: "name", Value: "private.example:27017"}, {Key: "stateStr", Value: state},
			{Key: "health", Value: health}, {Key: "optimeDate", Value: now.Add(-lag)}, {Key: "lastHeartbeatMessage", Value: "private note"}}
	}
	members := bson.A{member(0, "SECONDARY", 1, 7*time.Second), member(1, "PRIMARY", 1, 0), member(2, "DOWN", 0, time.Hour), member(3, "ARBITER", 1, 0)}
	health := func(m bson.A) (result, error) { return mongoReplicaResult(bson.D{{Key: "members", Value: m}}) }
	out, err := health(members)
	if err != nil || len(out.Rows) != 4 || out.Rows[0][3] != float64(7) || out.Rows[2][3] != nil || out.Rows[3][3] != nil {
		t.Fatal("invalid replica lag handling")
	}
	if raw, _ := json.Marshal(out); strings.Contains(string(raw), "private") {
		t.Fatal("replica PII exposed")
	}
	out, err = health(members[:1])
	if err != nil || out.Rows[0][3] != nil {
		t.Fatal("missing leader misreported as zero lag")
	}
	if _, err := health(bson.A{members[0], members[0]}); err == nil {
		t.Fatal("duplicate member accepted")
	}
	if _, err := health(nil); err == nil {
		t.Fatal("missing members accepted")
	}
}

func TestDiagnosticMongoOutput(t *testing.T) {
	op := bson.D{{Key: "ns", Value: "sandbox.orders"}, {Key: "op", Value: "query"}, {Key: "command", Value: bson.D{{Key: "filter", Value: "private"}}}, {Key: "secs_running", Value: 5}, {Key: "client", Value: "private.example"}, {Key: "waitingForLock", Value: true}}
	row := mongoSlowRow("sandbox", op)
	if len(row) != 4 || row[0] != "orders" || row[3] != "等待锁" || mongoSlowRow("other", op) != nil {
		t.Fatal("bad operation scope")
	}
	if raw, _ := json.Marshal(row); strings.Contains(string(raw), "private") {
		t.Fatal("operation leaked")
	}
	op[3].Value = 4
	if mongoSlowRow("sandbox", op) != nil {
		t.Fatal("unexpected fast operation")
	}
	stats := bson.D{{Key: "name", Value: "seq_1"}, {Key: "host", Value: "private.example"}, {Key: "spec", Value: "private"}, {Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(0)}, {Key: "since", Value: time.Now()}}}}
	row = mongoIndexRow("orders", stats)
	if len(row) != 4 || row[2] != int64(0) || mongoIndexRow("orders", stats[:3]) != nil {
		t.Fatal("missing index stats must not be zero")
	}
	if raw, _ := json.Marshal(row); strings.Contains(string(raw), "private") {
		t.Fatal("index definition leaked")
	}
	if _, err := diagnosticMongo(t.Context(), nil, "indexes"); err == nil {
		t.Fatal("empty source accepted")
	}
}
