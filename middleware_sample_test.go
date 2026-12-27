package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Check both adapters with the very same reply. A missing metric and a real
// zero have different consequences for a firing alarm and the inspection score.
func sampleViews(t *testing.T, sample interface {
	live(*liveSnapshot)
	inspect(*inspectionReport)
}) (liveSnapshot, map[string]inspectionItem) {
	t.Helper()
	live := newLiveSnapshot()
	sample.live(&live)
	var report inspectionReport
	sample.inspect(&report)
	items := make(map[string]inspectionItem)
	for _, item := range report.Items {
		if item.Status == "" || item.Note == "" || items[item.Name].Status != "" {
			t.Fatalf("invalid inspection item %q", item.Name)
		}
		items[item.Name] = item
	}
	data, err := json.Marshal([]any{live, report})
	if err != nil || strings.Contains(string(data), "private-fixture") {
		t.Fatal("sample is not safe to serialize")
	}
	return live, items
}

func TestMongoSampleSections(t *testing.T) {
	run := func(ctx context.Context, command bson.D) (bson.D, error) {
		if d, ok := ctx.Deadline(); !ok || time.Until(d) > 4*time.Second {
			t.Fatal("missing command deadline")
		}
		switch command[0].Key {
		case "serverStatus":
			return bson.D{{Key: "connections", Value: bson.D{
				{Key: "current", Value: int64(0)}, {Key: "available", Value: int64(8)},
			}}, {Key: "opcounters", Value: bson.D{{Key: "query", Value: int32(1)}}}}, nil
		case "currentOp":
			return bson.D{{Key: "inprog", Value: bson.A{}}}, nil
		case "dbStats":
			return bson.D{{Key: "collections", Value: int32(0)}, {Key: "dataSize", Value: 0.0}, {Key: "indexSize", Value: 0.0}}, nil
		case "replSetGetStatus":
			return nil, mongo.CommandError{Code: 76, Message: "private-fixture"}
		default:
			t.Fatal("unexpected MongoDB sample command")
			return nil, nil
		}
	}
	s := collectMongoSample(t.Context(), run, false)
	live, items := sampleViews(t, s)
	for _, key := range []string{"connections", "active", "slowActive", "dataBytes"} {
		if n, ok := live.Values[key]; !ok || n != 0 {
			t.Errorf("%s missing a valid zero", key)
		}
	}
	if _, ok := live.Counters["qps"]; ok || live.Issues["metrics"] == "" {
		t.Error("partial counters were accepted")
	}
	if _, ok := live.Values["replicationLag"]; ok || live.Issues["replication"] != "" || items["主节点"].Value != "不适用" {
		t.Error("standalone server shown as a replica")
	}
	if items["连接占用"].Value != "0.0%" || items["慢操作（≥5 秒）"].Value != "0" || items["集合数量与数据大小"].Value != "0 个集合 · 0 B" {
		t.Error("inspection dropped a valid zero")
	}
	var fallback mongoSample
	fallback.serverStatus(bson.D{{Key: "host", Value: "private-fixture"}})
	if fallback.epoch == "" || strings.Contains(fallback.epoch, "private-fixture") {
		t.Fatal("host fallback must identify restarts without retaining its address")
	}
	for _, index := range []any{nil, int64(-1), int64(math.MaxInt64), "private-fixture"} {
		var sample mongoSample
		doc := bson.D{{Key: "collections", Value: 1}, {Key: "dataSize", Value: 2}}
		if index != nil {
			doc = append(doc, bson.E{Key: "indexSize", Value: index})
		}
		sample.dbStats(doc)
		live, items := sampleViews(t, sample)
		if _, ok := live.Values["dataBytes"]; ok || live.Issues["storage"] == "" || items["集合数量与数据大小"].Status != "unavailable" {
			t.Fatal("accepted incomplete or overflowing dbStats")
		}
	}
}

func TestMongoSampleReplicaAndOperations(t *testing.T) {
	member := func(id int, state string) bson.D {
		return bson.D{{Key: "_id", Value: id}, {Key: "name", Value: "private-fixture"}, {Key: "stateStr", Value: state}, {Key: "optimeDate", Value: bson.DateTime(12000)}}
	}
	var s mongoSample
	s.replication(bson.D{{Key: "members", Value: bson.A{member(0, "PRIMARY"), member(1, "SECONDARY")}}})
	s.currentOp(bson.D{{Key: "inprog", Value: bson.A{
		bson.D{{Key: "op", Value: "query"}, {Key: "microsecs_running", Value: int64(5000000)}},
		bson.D{{Key: "op", Value: "none"}},
	}}}, false)
	live, items := sampleViews(t, s)
	if n, ok := live.Values["replicationLag"]; !ok || n != 0 || items["主节点"].Value != "0" {
		t.Fatal("member 0 and zero lag must both be visible")
	}
	if live.Values["slowActive"] != 1 || items["慢操作（≥5 秒）"].Status != "warning" || len(s.sessions) > 0 {
		t.Fatal("expected summary-only operation counts")
	}
	for _, raw := range []any{
		nil, 0, bson.A{nil}, bson.A{bson.D{}},
		bson.A{bson.D{{Key: "op", Value: "query"}}},
		bson.A{bson.D{{Key: "active", Value: "true"}, {Key: "secs_running", Value: 1}}},
	} {
		var sample mongoSample
		sample.currentOp(bson.D{{Key: "inprog", Value: raw}}, true)
		live, items := sampleViews(t, sample)
		if _, ok := live.Values["slowActive"]; ok || live.Issues["operations"] == "" || items["慢操作（≥5 秒）"].Status != "unavailable" {
			t.Fatal("malformed or incomplete operations reported a healthy count")
		}
	}
}

func TestMongoSampleDeadlineAndFailures(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	parent, _ := ctx.Deadline()
	calls := 0
	run := func(q context.Context, command bson.D) (bson.D, error) {
		calls++
		if d, ok := q.Deadline(); !ok || d.After(parent) {
			t.Fatal("child deadline exceeded parent")
		}
		if command[0].Key == "currentOp" {
			return bson.D{{Key: "inprog", Value: bson.A{}}}, nil
		}
		return nil, mongo.CommandError{Code: 13, Message: "private-fixture"}
	}
	live, items := sampleViews(t, collectMongoSample(ctx, run, false))
	if calls != 4 || items["慢操作（≥5 秒）"].Status != "ok" || items["主节点"].Status != "unavailable" || live.Issues["replication"] == "" {
		t.Fatal("a failed section affected other commands")
	}
	cancel()
	live, _ = sampleViews(t, collectMongoSample(ctx, run, false))
	if len(live.Values) != 0 || calls != 4 {
		t.Fatal("canceled sample must not issue more commands")
	}
}

func TestDorisSampleCounts(t *testing.T) {
	rows := []dorisRow{
		{"id": "1", "command": "Query", "time": "100"},
		{"id": "2", "command": "query", "time": "5", "info": "SELECT 'private-fixture'"},
		{"id": "3", "command": "Query", "time": "60"},
		{"id": "4", "command": "Sleep", "time": "120"},
		{"id": "5", "command": "Query", "time": "4.999"},
	}
	live, items := sampleViews(t, summarizeDorisProcesses(" 1 ", rows, true))
	if live.Values["connections"] != 4 || live.Values["active"] != 3 || live.Values["slowActive"] != 2 || items["长查询（≥60秒）"].Value != "1" {
		t.Fatal("incorrect self exclusion or duration thresholds")
	}
	if len(live.Sessions) != 4 || live.Sessions[0].ID != "4" || live.Sessions[2].SQL != "SELECT ?" {
		t.Fatal("sessions not ordered or shaped")
	}
	if sample := summarizeDorisProcesses("1", rows, false); len(sample.sessions) != 0 || *sample.slow != 2 {
		t.Fatal("non-interactive sample should keep counts only")
	}
	live, items = sampleViews(t, summarizeDorisProcesses("1", rows[:1], false))
	if n, ok := live.Values["slowActive"]; !ok || n != 0 || items["慢查询（≥5秒）"].Status != "ok" {
		t.Fatal("self-only list did not yield a real zero")
	}
}

func TestDorisSampleMissingFields(t *testing.T) {
	for _, invalid := range []string{"", "NaN", "-1", "+Inf", "private-fixture"} {
		live, items := sampleViews(t, summarizeDorisProcesses("1", []dorisRow{
			{"id": "2", "command": "Query", "time": invalid},
		}, true))
		if _, ok := live.Values["slowActive"]; ok || live.Values["active"] != 1 || live.Issues["metrics"] == "" ||
			items["慢查询（≥5秒）"].Status != "unavailable" || items["长查询（≥60秒）"].Status != "unavailable" {
			t.Fatalf("invalid duration %q did not preserve independent query count", invalid)
		}
	}
	live, items := sampleViews(t, summarizeDorisProcesses("1", []dorisRow{{"id": "2"}}, false))
	if _, ok := live.Values["active"]; ok || live.Values["connections"] != 1 || items["运行中查询"].Status != "unavailable" {
		t.Fatal("missing command treated as idle")
	}
	live, items = sampleViews(t, summarizeDorisProcesses("1", []dorisRow{{"command": "Query"}}, false))
	if len(live.Values) != 0 || len(items) != 5 || items["连接占用"].Status != "unavailable" {
		t.Fatal("missing ID cannot safely exclude the sampler")
	}
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := dorisQuery(t.Context(), db, "SELECT '0' AS Id, NULL AS Command, 'private-fixture' AS Info", "id", "command")
	if err != nil || len(rows) != 1 || len(rows[0]) != 1 || rows[0]["id"] != "0" {
		t.Fatal("background projection did not drop unrequested fields")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if s := collectDorisSample(ctx, db, false); s.connections != nil {
		t.Fatal("canceled query gave a healthy summary")
	}
}

// The NameServer and each broker serve several fixed metadata requests in
// parallel. Route by request code, never by arrival order.
func rocketSampleServer(t *testing.T, replies map[int16]string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() { ln.Close(); <-done })
	go func() {
		defer close(done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.SetDeadline(time.Now().Add(2 * time.Second))
			frame, _, err := readRocketTestFrame(c)
			var request rocketRequestHeader
			if err != nil || json.Unmarshal(frame, &request) != nil {
				c.Close()
				return
			}
			body, ok := replies[request.Code]
			response := rocketRequestHeader{Flag: 1, Opaque: request.Opaque}
			if !ok {
				response.Code, response.Remark = 1, "private-fixture"
			}
			header, _ := json.Marshal(response)
			_ = rocketWriteFrame(c, header, []byte(body))
			c.Close()
		}
	}()
	return ln.Addr().String()
}

func TestRocketSamplePartialMaster(t *testing.T) {
	a := rocketSampleServer(t, map[int16]string{
		rocketCodeBrokerRuntime:        `{"table":{"putTps":"2 3","commitLogDiskRatio":"0.5","brokerVersionDesc":"V5_3_2"}}`,
		rocketCodeAllSubscriptionGroup: `{"subscriptionGroupTable":{"private-fixture":{}}}`,
		rocketCodeBrokerConsumeStats:   `{"totalDiff":5}`,
	})
	b := rocketSampleServer(t, map[int16]string{
		rocketCodeAllSubscriptionGroup: `{"subscriptionGroupTable":{"private-fixture":{},"other":{}}}`,
		rocketCodeBrokerConsumeStats:   `{"totalDiff":0}`,
	})
	ns := rocketSampleServer(t, map[int16]string{
		rocketCodeClusterInfo:  fmt.Sprintf(`{"brokerAddrTable":{"a":{"brokerAddrs":{0:%q}},"b":{"brokerAddrs":{0:%q}}}}`, a, b),
		rocketCodeAllTopicList: `{"topicList":[]}`,
	})
	live, items := sampleViews(t, collectRocketSample(t.Context(), &rocketConn{addr: ns}))
	if _, ok := live.Values["tps"]; ok || live.Issues["tps"] == "" || items["Broker 磁盘使用率"].Status != "unavailable" || items["Broker 版本"].Status != "unavailable" {
		t.Fatal("one runtime reply accepted as a cluster sample")
	}
	if n, ok := live.Values["topics"]; !ok || n != 0 || live.Values["consumerGroups"] != 2 || live.Values["backlog"] != 5 || live.Values["brokers"] != 2 {
		t.Fatal("a failed runtime reply affected independent metadata")
	}
}

func TestRocketSampleTopologyAndZero(t *testing.T) {
	for _, info := range []string{`{}`, `{"brokerAddrTable":{"replica":{"brokerAddrs":{1:"private-fixture"}}}}`} {
		ns := rocketSampleServer(t, map[int16]string{rocketCodeClusterInfo: info, rocketCodeAllTopicList: `{"topicList":["t"]}`})
		live, items := sampleViews(t, collectRocketSample(t.Context(), &rocketConn{addr: ns}))
		if len(live.Values) != 1 || live.Values["topics"] != 1 || items["Broker 数量"].Status != "unavailable" {
			t.Fatal("missing master must not count as a healthy broker")
		}
	}
	ns := rocketSampleServer(t, map[int16]string{rocketCodeClusterInfo: `{"brokerAddrTable":{}}`, rocketCodeAllTopicList: `{}`})
	live, items := sampleViews(t, collectRocketSample(t.Context(), &rocketConn{addr: ns}))
	if n, ok := live.Values["brokers"]; !ok || n != 0 || items["Broker 数量"].Status != "critical" || items["Topic 数量"].Status != "unavailable" {
		t.Fatal("explicitly empty broker table confused with missing Topic list")
	}
	for _, first := range []string{"0", "-1", "NaN", "Inf", "bad"} {
		s := rocketSample{brokers: new(2)}
		s.runtime([]map[string]string{
			{"putTps": first + " 5", "commitLogDiskRatio": "0", "brokerVersionDesc": "V5_3_1"},
			{"putTps": "0", "commitLogDiskRatio": "0", "brokerVersionDesc": "V5_3_2"},
		})
		live, items := sampleViews(t, s)
		if n, ok := live.Values["tps"]; ok != (first == "0") || n != 0 || items["Broker 磁盘使用率"].Value != "0.0%" || items["Broker 版本"].Value != "5.3.1 / 5.3.2" {
			t.Fatalf("unexpected runtime validity for first window %q", first)
		}
	}
}

func TestRocketSampleIndependentMetadata(t *testing.T) {
	master := rocketSampleServer(t, map[int16]string{
		rocketCodeAllSubscriptionGroup: `{}`,
		rocketCodeBrokerConsumeStats:   `{"totalDiff":0}`,
		rocketCodeBrokerRuntime:        `{"table":{"putTps":"3.5\t0","commitLogDiskRatio":"1.2","brokerVersionDesc":"private-fixture"}}`,
	})
	ns := rocketSampleServer(t, map[int16]string{
		rocketCodeClusterInfo:  fmt.Sprintf(`{"brokerAddrTable":{"master":{"brokerAddrs":{0:%q}}}}`, master),
		rocketCodeAllTopicList: `{"topicList":["t",null]}`,
	})
	conn := &rocketConn{addr: ns}
	live, items := sampleViews(t, collectRocketSample(t.Context(), conn))
	if n, ok := live.Values["backlog"]; !ok || n != 0 || live.Values["tps"] != 3.5 || len(live.Values) != 3 {
		t.Fatal("incomplete topic or group metadata affected valid runtime samples")
	}
	for _, name := range []string{"Topic 数量", "消费组数量", "Broker 磁盘使用率", "Broker 版本"} {
		if items[name].Status != "unavailable" {
			t.Fatalf("invalid %s treated as available", name)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	live, items = sampleViews(t, collectRocketSample(ctx, conn))
	if len(live.Values) != 0 || items["Broker 数量"].Status != "unavailable" {
		t.Fatal("canceled sample returned a stale measurement")
	}
}
