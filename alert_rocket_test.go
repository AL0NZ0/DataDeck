package main

import (
	"fmt"
	"math"
	"strings"
	"testing"
)

func rocketScopeFixture(t *testing.T, response string, code int16, scopes ...alertScope) map[alertScope]scopeReading {
	t.Helper()
	addr, _ := startRocketTestServer(t, code, "", response)
	src := &source{rocket: &rocketConn{addr: addr}}
	defer src.rocket.close()
	return rocketScopeSamples(t.Context(), src, scopes)
}

func TestRocketScopedLag(t *testing.T) {
	all := alertScope{Group: "g"}
	topic := alertScope{Group: "g", Topic: "orders"}
	missing := alertScope{Group: "g", Topic: "missing"}
	// Each mock serves a single request. The two scopes for g must share
	// one set of committed offsets and must not trigger estimated reads.
	first, req := startRocketTestServer(t, 0, "", `{"offsetTable":{{"topic":"orders","brokerName":"a","queueId":0}:{"brokerOffset":15,"consumerOffset":9},{"topic":"events","brokerName":"a","queueId":0}:{"brokerOffset":5,"consumerOffset":4}}}`)
	second, _ := startRocketTestServer(t, 0, "", `{"offsetTable":{{"topic":"orders","brokerName":"b","queueId":0}:{"brokerOffset":8,"consumerOffset":6}}}`)
	cluster := fmt.Sprintf(`{"brokerAddrTable":{"a":{"brokerAddrs":{0:%q}},"b":{"brokerAddrs":{0:%q}}}}`, first, second)
	readings := rocketScopeFixture(t, cluster, 0, all, topic, missing, topic)
	if readings[all].Values["groupLag"] != 9 || readings[topic].Values["groupLag"] != 8 || readings[missing].Issue == "" {
		t.Fatalf("unexpected per-group/Topic readings: %+v", readings)
	}
	r := <-req
	fields, _ := r.header["extFields"].(map[string]any)
	if r.header["code"] != float64(rocketCodeConsumeStats) || fields["consumerGroup"] != "g" || fields["topicList"] != nil || len(r.requestBody) > 0 {
		t.Fatal("expected only a committed stats request")
	}
	if got := rocketLagTotals(map[string]map[string]*rocketTopicLag{"a": {"t": {Lag: math.MaxInt64}}, "b": {"t": {Lag: 1}}}); got != nil {
		t.Fatal("overflow accepted")
	}
}

func TestRocketScopedIncompleteLag(t *testing.T) {
	scope := alertScope{Group: "g"}
	for _, tc := range []struct {
		name, body string
		code       int16
		ok         bool
	}{
		{"validZero", `{"offsetTable":{{"topic":"t","brokerName":"b","queueId":0}:{"brokerOffset":0,"consumerOffset":0}}}`, 0, true},
		{"unreachable", "", 1, false},
		{"missingTable", `{}`, 0, false},
		{"missingOffset", `{"offsetTable":{{"topic":"t","brokerName":"b","queueId":0}:{"brokerOffset":0}}}`, 0, false},
		{"badQueue", `{"offsetTable":{{"topic":"t","brokerName":"b"}:{"brokerOffset":3,"consumerOffset":1}}}`, 0, false},
		{"backwards", `{"offsetTable":{{"topic":"t","brokerName":"b","queueId":0}:{"brokerOffset":1,"consumerOffset":2}}}`, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _ := startRocketTestServer(t, 0, "", `{"offsetTable":{{"topic":"t","brokerName":"a","queueId":0}:{"brokerOffset":5,"consumerOffset":5}}}`)
			b, _ := startRocketTestServer(t, tc.code, "", tc.body)
			body := fmt.Sprintf(`{"brokerAddrTable":{"a":{"brokerAddrs":{0:%q}},"b":{"brokerAddrs":{0:%q}}}}`, a, b)
			r := rocketScopeFixture(t, body, 0, scope)[scope]
			if v, ok := r.Values["groupLag"]; ok != tc.ok || v != 0 || !ok && r.Issue == "" {
				t.Fatalf("bad group sample: %+v", r)
			}
		})
	}
}

func TestRocketScopedDeadLetters(t *testing.T) {
	scope := alertScope{Group: "g", DeadLetters: true}
	for _, tc := range []struct {
		code  int16
		valid bool
	}{
		{17, true}, {1, false}, {0, false},
	} {
		r := rocketScopeFixture(t, `{}`, tc.code, scope)[scope]
		if n, ok := r.Values["deadLetters"]; ok != tc.valid || n != 0 {
			t.Fatalf("unexpected sample for route code %d: %+v", tc.code, r)
		}
	}
	for _, tc := range []struct {
		body string
		ok   bool
	}{
		{`{"minOffset":7,"maxOffset":10}`, true},
		{`{"maxOffset":10}`, false},
		{`{"minOffset":11,"maxOffset":10}`, false},
	} {
		broker, req := startRocketTestServer(t, 0, "", `{"offsetTable":{{"topic":"%DLQ%g","queueId":0,"brokerName":"a"}:`+tc.body+`}}`)
		route := fmt.Sprintf(`{"brokerDatas":[{"brokerName":"a","brokerAddrs":{0:%q}}],"queueDatas":[{"brokerName":"a","readQueueNums":1}]}`, broker)
		r := rocketScopeFixture(t, route, 0, scope)[scope]
		if n, ok := r.Values["deadLetters"]; ok != tc.ok || ok && n != 3 || !ok && r.Issue == "" {
			t.Fatalf("bad DLQ sample: %+v", r)
		}
		rpc := <-req
		fields, _ := rpc.header["extFields"].(map[string]any)
		if rpc.header["code"] != float64(rocketCodeTopicStats) || fields["topic"] != "%DLQ%g" || len(rpc.requestBody) > 0 {
			t.Fatal("expected only DLQ offset stats")
		}
	}
}

func TestRocketLagShowsPartialBrokerResults(t *testing.T) {
	a, _ := startRocketTestServer(t, 0, "", `{"consumeStatsList":[{"g":[{"offsetTable":{{"topic":"t","brokerName":"a","queueId":0}:{"brokerOffset":5,"consumerOffset":2}}}]}]}`)
	b, _ := startRocketTestServer(t, 1, "", "")
	addr, _ := startRocketTestServer(t, 0, "", fmt.Sprintf(`{"brokerAddrTable":{"a":{"brokerAddrs":{0:%q}},"b":{"brokerAddrs":{0:%q}}}}`, a, b))
	c := &rocketConn{addr: addr}
	defer c.close()
	r, err := c.rocketLag(t.Context(), "", 10)
	if err != nil || len(r.Rows) != 1 || rocketCellString(t, r, 0, rocketColumn(t, r, "brokerName")) != "a" || !strings.Contains(rocketCellString(t, r, 0, rocketColumn(t, r, "note")), "不完整") {
		t.Fatalf("missing broker identity/incomplete note: %+v %v", r, err)
	}
}
