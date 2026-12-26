package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Parser and validation tests
// ---------------------------------------------------------------------------

func TestRocketParseCommands(t *testing.T) {
	cases := []struct {
		text  string
		verb  string
		topic string
		group string
	}{
		{"HELP", "HELP", "", ""},
		{"help", "HELP", "", ""},
		{"  TOPICS  ", "TOPICS", "", ""},
		{"topics", "TOPICS", "", ""},
		{"TOPIC dd_agent_topic", "TOPIC", "dd_agent_topic", ""},
		{"topic %RETRY%dd_agent_group", "TOPIC", "%RETRY%dd_agent_group", ""},
		{"TOPIC '%DLQ%dd_agent_group|extra'", "TOPIC", "%DLQ%dd_agent_group|extra", ""},
		{`topic "BenchmarkTest"`, "TOPIC", "BenchmarkTest", ""},
		{"GROUPS", "GROUPS", "", ""},
		{"group dd_agent_group", "GROUP", "", "dd_agent_group"},
		{"GROUP %RETRY%dd_agent_group", "GROUP", "", "%RETRY%dd_agent_group"},
		{"GROUP group|topic", "GROUP", "", "group|topic"},
		{"CONSUMERS dd_agent_group", "CONSUMERS", "", "dd_agent_group"},
		{"BROKERS", "BROKERS", "", ""},
		{"cluster", "CLUSTER", "", ""},
		{"LAG", "LAG", "", ""},
		{"lag dd_agent_group", "LAG", "", "dd_agent_group"},
	}
	for _, tc := range cases {
		cmd, err := parseRocket(tc.text)
		if err != nil {
			t.Fatalf("parseRocket(%q) unexpected error: %v", tc.text, err)
		}
		if cmd.Verb != tc.verb || cmd.Topic != tc.topic || cmd.Group != tc.group {
			t.Fatalf("parseRocket(%q) = %+v, want verb=%q topic=%q group=%q", tc.text, cmd, tc.verb, tc.topic, tc.group)
		}
	}
}

func TestRocketParseRejectsWritesAndGarbage(t *testing.T) {
	writeCommands := []string{
		"DELETE dd_agent_topic",
		"deleteTopic -c DefaultCluster -t dd_agent_topic",
		"CREATE dd_agent_topic",
		"UPDATE dd_agent_topic",
		"SEND dd_agent_topic hello",
		"PRODUCE dd_agent_topic",
		"RESET dd_agent_group",
		"PUT dd_agent_topic",
		"DROP dd_agent_topic",
		"UNKNOWN dd_agent_topic",
	}
	for _, text := range writeCommands {
		_, err := parseRocket(text)
		if err == nil {
			t.Fatalf("parseRocket(%q) should be rejected", text)
		}
		if !strings.HasPrefix(err.Error(), rocketReadOnlyPrefix) {
			t.Fatalf("parseRocket(%q) error = %q, want prefix %q", text, err, rocketReadOnlyPrefix)
		}
		if !strings.Contains(err.Error(), "HELP") {
			t.Fatalf("parseRocket(%q) error = %q, want HELP hint", text, err)
		}
	}

	invalid := []string{
		"",
		"   ",
		"TOPICS extra",
		"TOPIC",
		"TOPIC a b",
		"TOPIC " + strings.Repeat("t", 129),
		"TOPIC \"bad name\"",
		"TOPIC 'bad\tname'",
		"GROUP",
		"GROUP " + strings.Repeat("g", 128),
		"GROUP 'bad group'",
		"GROUP a b",
		"CONSUMERS",
		"LAG a b",
		"LAG " + strings.Repeat("g", 128),
		"HELP extra",
		"CLUSTER extra",
		"TOPIC 'unclosed",
		"TOPIC bad\x01name",
	}
	for _, text := range invalid {
		if _, err := parseRocket(text); err == nil {
			t.Fatalf("parseRocket(%q) should be rejected", text)
		}
	}
}

func TestRocketNameLimits(t *testing.T) {
	// Topic names: up to 128 characters. Group names: up to 127.
	if _, err := parseRocket("TOPIC " + strings.Repeat("t", 128)); err != nil {
		t.Fatalf("128-char topic should be valid: %v", err)
	}
	if _, err := parseRocket("TOPIC " + strings.Repeat("t", 129)); err == nil {
		t.Fatal("129-char topic should be rejected")
	}
	if _, err := parseRocket("GROUP " + strings.Repeat("g", 127)); err != nil {
		t.Fatalf("127-char group should be valid: %v", err)
	}
	if _, err := parseRocket("GROUP " + strings.Repeat("g", 128)); err == nil {
		t.Fatal("128-char group should be rejected")
	}
	if err := rocketValidName("", 128); err == nil {
		t.Fatal("empty name should be rejected")
	}
	if err := rocketValidName("bad name", 128); err == nil {
		t.Fatal("name with space should be rejected")
	}
	if err := rocketValidName("bad\x00name", 128); err == nil {
		t.Fatal("name with NUL should be rejected")
	}
	if err := rocketValidName("%RETRY%g|a-b_c", 128); err != nil {
		t.Fatalf("legal special characters should be allowed: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Configuration, version and small helper tests
// ---------------------------------------------------------------------------

func TestRocketConfigValidation(t *testing.T) {
	c, err := newRocketConn(config{Host: " 127.0.0.1 "})
	if err != nil {
		t.Fatalf("newRocketConn: %v", err)
	}
	if c.addr != "127.0.0.1:9876" {
		t.Fatalf("default port address = %q, want 127.0.0.1:9876", c.addr)
	}
	c.close()
	if err := c.ping(context.Background()); err == nil || !strings.Contains(err.Error(), "已关闭") {
		t.Fatalf("ping after close = %v, want 已关闭 error", err)
	}

	c, err = newRocketConn(config{Host: "::1", Port: 19876})
	if err != nil {
		t.Fatalf("newRocketConn IPv6: %v", err)
	}
	if c.addr != "[::1]:19876" {
		t.Fatalf("IPv6 address = %q, want [::1]:19876", c.addr)
	}
	c.close()

	c, err = newRocketConn(config{Host: "ns.local", Port: 9876, User: "ak", Password: "sk", TLS: true})
	if err != nil {
		t.Fatalf("newRocketConn ACL/TLS: %v", err)
	}
	if c.accessKey != "ak" || c.secretKey != "sk" || !c.useTLS || c.addr != "ns.local:9876" {
		t.Fatal("ACL/TLS fields not stored")
	}
	c.close()

	bad := []config{
		{},
		{Host: "   "},
		{Host: "127.0.0.1", Port: 70000},
		{Host: "127.0.0.1", Port: -1},
		{Host: "127.0.0.1", User: "only-access-key"},
		{Host: "127.0.0.1", Password: "only-secret-key"},
		{Host: "127.0.0.1", Writable: true},
	}
	for _, cfg := range bad {
		if _, err := newRocketConn(cfg); err == nil {
			t.Fatalf("newRocketConn(%+v) should fail", cfg)
		}
	}
}

func TestRocketTLSConfig(t *testing.T) {
	cfg := rocketTLSConfig()
	if cfg.ServerName != "" || cfg.InsecureSkipVerify {
		t.Fatal("RocketMQ 必须按实际连接的 NameServer 或 Broker 校验证书")
	}
	if cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("MinVersion = %d, want TLS1.2 (%d)", cfg.MinVersion, tls.VersionTLS12)
	}
}

func TestRocketVersionParsing(t *testing.T) {
	cases := map[string]string{
		"V5_3_2":         "5.3.2",
		"v5_3_2":         "5.3.2",
		"V5_3_2_1":       "5.3.2.1",
		"5.3.2":          "5.3.2",
		" V5_1_0 ":       "5.1.0",
		"":               "",
		"477":            "",
		"V5":             "",
		"V5_x_2":         "",
		"5.3.2-SNAPSHOT": "",
		"V5__2":          "",
	}
	for raw, want := range cases {
		if got := rocketParseVersion(raw); got != want {
			t.Fatalf("rocketParseVersion(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestRocketFirstFloat(t *testing.T) {
	cases := []struct {
		in   string
		want float64
		ok   bool
	}{
		{"1.25", 1.25, true},
		{" 0.0 0.5 0.2 ", 0, true},
		{"x 2.5", 2.5, true},
		{"", 0, false},
		{"x y", 0, false},
		{"42", 42, true},
	}
	for _, tc := range cases {
		got, ok := rocketFirstFloat(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Fatalf("rocketFirstFloat(%q) = (%v, %v), want (%v, %v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func TestRocketPermName(t *testing.T) {
	cases := map[int]string{6: "READ|WRITE", 4: "READ", 2: "WRITE", 0: "NONE", 1: "NONE"}
	for perm, want := range cases {
		if got := rocketPermName(perm); got != want {
			t.Fatalf("rocketPermName(%d) = %q, want %q", perm, got, want)
		}
	}
}

func TestRocketMasterBrokers(t *testing.T) {
	info := rocketClusterInfo{
		BrokerAddrTable: map[string]rocketBrokerData{
			"broker-b": {BrokerAddrs: map[string]string{"1": "127.0.0.1:10912", "0": "127.0.0.1:10911"}},
			"broker-a": {BrokerAddrs: map[string]string{"0": "127.0.0.1:10910"}, Cluster: "C1"},
			"empty":    {},
		},
		ClusterAddrTable: map[string][]string{"C2": {"broker-b"}},
	}
	all := rocketClusterBrokers(info)
	if len(all) != 3 {
		t.Fatalf("rocketClusterBrokers len = %d, want 3: %+v", len(all), all)
	}
	masters := rocketMasterBrokers(info)
	if len(masters) != 2 {
		t.Fatalf("rocketMasterBrokers len = %d, want 2: %+v", len(masters), masters)
	}
	// Sorted by cluster then broker name: C1/broker-a, C2/broker-b.
	if masters[0].Name != "broker-a" || masters[0].Addr != "127.0.0.1:10910" || masters[0].Cluster != "C1" {
		t.Fatalf("masters[0] = %+v", masters[0])
	}
	if masters[1].Name != "broker-b" || masters[1].ID != "0" || masters[1].Addr != "127.0.0.1:10911" || masters[1].Cluster != "C2" {
		t.Fatalf("masters[1] = %+v", masters[1])
	}

	// Empty maps must not panic.
	if got := rocketMasterBrokers(rocketClusterInfo{}); len(got) != 0 {
		t.Fatalf("empty cluster info produced %d brokers", len(got))
	}
	// A slave-only broker still yields one administration endpoint.
	slaveOnly := rocketClusterInfo{BrokerAddrTable: map[string]rocketBrokerData{
		"s": {BrokerAddrs: map[string]string{"1": "127.0.0.1:10922"}},
	}}
	if got := rocketMasterBrokers(slaveOnly); len(got) != 1 || got[0].Addr != "127.0.0.1:10922" {
		t.Fatalf("slave-only fallback = %+v", got)
	}
}

func TestRocketSanitizeErrorHidesSecret(t *testing.T) {
	c := &rocketConn{secretKey: "super-secret-key"}
	err := c.sanitizeError(errors.New("auth failed for super-secret-key"))
	if err == nil || strings.Contains(err.Error(), "super-secret-key") || !strings.Contains(err.Error(), "***") {
		t.Fatalf("sanitizeError = %v", err)
	}
	if c.sanitizeError(nil) != nil {
		t.Fatal("sanitizeError(nil) should be nil")
	}
}

// ---------------------------------------------------------------------------
// Lenient JSON and offset key tests
// ---------------------------------------------------------------------------

func TestRocketLenientJSONAndQueueKeys(t *testing.T) {
	// FastJSON emits numeric map keys without quotes ({0:"hosp"}).
	obj, err := rocketParseJSON([]byte(`{"brokerAddrTable":{"broker-a":{"brokerAddrs":{0:"127.0.0.1:10911"},"brokerName":"broker-a","cluster":"DefaultCluster"}},"clusterAddrTable":{"DefaultCluster":["broker-a"]}}`))
	if err != nil {
		t.Fatalf("rocketParseJSON(cluster): %v", err)
	}
	top, ok := obj.(map[string]any)
	if !ok {
		t.Fatalf("rocketParseJSON returned %T, want map", obj)
	}
	var info rocketClusterInfo
	if err := rocketDecode(top, &info); err != nil {
		t.Fatalf("rocketDecode(cluster): %v", err)
	}
	if got := info.BrokerAddrTable["broker-a"].BrokerAddrs["0"]; got != "127.0.0.1:10911" {
		t.Fatalf("brokerAddrs[0] = %q, want 127.0.0.1:10911", got)
	}
	if got := info.ClusterAddrTable["DefaultCluster"]; len(got) != 1 || got[0] != "broker-a" {
		t.Fatalf("clusterAddrTable = %+v", got)
	}

	// GET_CONSUME_STATS offsetTable uses object-valued keys.
	statsRaw := `{"consumeTps":1.5,"offsetTable":{{"brokerName":"broker-a","queueId":7,"topic":"dd_agent_topic"}:{"brokerOffset":12,"consumerOffset":5,"lastTimestamp":1700000000000,"pullOffset":9}}}`
	obj, err = rocketParseJSON([]byte(statsRaw))
	if err != nil {
		t.Fatalf("rocketParseJSON(stats): %v", err)
	}
	top = obj.(map[string]any)
	var stats rocketConsumeStats
	if err := rocketDecode(top, &stats); err != nil {
		t.Fatalf("rocketDecode(stats): %v", err)
	}
	if stats.ConsumeTPS != 1.5 || len(stats.OffsetTable) != 1 {
		t.Fatalf("stats = %+v", stats)
	}
	for k, v := range stats.OffsetTable {
		key, ok := rocketParseQueueKey(k)
		if !ok {
			t.Fatalf("rocketParseQueueKey(%q) failed", k)
		}
		if key.BrokerName != "broker-a" || key.QueueID != 7 || key.Topic != "dd_agent_topic" {
			t.Fatalf("queue key = %+v", key)
		}
		if v.BrokerOffset == nil || v.ConsumerOffset == nil || *v.BrokerOffset != 12 || *v.ConsumerOffset != 5 || v.LastTimestamp != 1700000000000 || v.PullOffset != 9 {
			t.Fatalf("offset wrapper = %+v", v)
		}
	}

	// Plain JSON strings, booleans and nulls stay supported.
	obj, err = rocketParseJSON([]byte(`{"s":"a\"b\n","t":true,"f":false,"n":null,"neg":-1.5}`))
	if err != nil {
		t.Fatalf("rocketParseJSON(primitives): %v", err)
	}
	top = obj.(map[string]any)
	neg, negOK := top["neg"].(json.Number)
	if top["s"] != "a\"b\n" || top["t"] != true || top["f"] != false || top["n"] != nil || !negOK || neg.String() != "-1.5" {
		t.Fatalf("primitives parsed wrongly: %+v", top)
	}

	for _, bad := range []string{`{"a":}`, `{"a":1,}`, `{"a":1} trailing`, `{"a" 1}`, `{`, `{"a": [1, 2}`, ``} {
		if _, err := rocketParseJSON([]byte(bad)); err == nil {
			t.Fatalf("rocketParseJSON(%q) should fail", bad)
		}
	}

	// MessageQueue.toString() fallback key.
	key, ok := rocketParseQueueKey("MessageQueue [topic=dd_agent_topic, brokerName=broker-a, queueId=3]")
	if !ok || key.Topic != "dd_agent_topic" || key.BrokerName != "broker-a" || key.QueueID != 3 {
		t.Fatalf("MessageQueue fallback = %+v, ok=%v", key, ok)
	}
	if _, ok := rocketParseQueueKey("{}"); ok {
		t.Fatal("empty queue key should be rejected")
	}
}

func TestRocketBrokerConsumeStatsDecode(t *testing.T) {
	// 317 consumeStatsList: [{group: [ConsumeStats, ...]}, ...].
	raw := `{"brokerAddr":"127.0.0.1:10911","consumeStatsList":[{"SELF_TEST_C_GROUP":[]},{"dd_agent_group":[{"consumeTps":0.25,"offsetTable":{{"brokerName":"broker-a","queueId":0,"topic":"dd_agent_topic"}:{"brokerOffset":2,"consumerOffset":1,"lastTimestamp":1700000000000,"pullOffset":0}}}]}],"totalDiff":4,"totalInflightDiff":-5}`
	obj, err := rocketParseJSON([]byte(raw))
	if err != nil {
		t.Fatalf("rocketParseJSON: %v", err)
	}
	top, ok := obj.(map[string]any)
	if !ok {
		t.Fatalf("parsed %T, want map", obj)
	}
	var stats rocketBrokerConsumeStats
	if err := rocketDecode(top, &stats); err != nil {
		t.Fatalf("rocketDecode: %v", err)
	}
	if stats.BrokerAddr != "127.0.0.1:10911" || stats.TotalDiff != 4 || stats.TotalInflightDiff != -5 {
		t.Fatalf("stats header = %+v", stats)
	}
	if len(stats.ConsumeStatsList) != 2 {
		t.Fatalf("consumeStatsList len = %d, want 2", len(stats.ConsumeStatsList))
	}
	list := stats.ConsumeStatsList[1]["dd_agent_group"]
	if len(list) != 1 || list[0].ConsumeTPS != 0.25 {
		t.Fatalf("group stats = %+v", list)
	}
	for k, w := range list[0].OffsetTable {
		key, ok := rocketParseQueueKey(k)
		if !ok || key.Topic != "dd_agent_topic" || key.QueueID != 0 {
			t.Fatalf("queue key = %+v, ok=%v", key, ok)
		}
		if w.BrokerOffset == nil || w.ConsumerOffset == nil || *w.BrokerOffset != 2 || *w.ConsumerOffset != 1 {
			t.Fatalf("offset wrapper = %+v", w)
		}
	}
	if len(list[0].OffsetTable) != 1 {
		t.Fatalf("offsetTable len = %d, want 1", len(list[0].OffsetTable))
	}

	// A single object instead of an array is accepted defensively.
	raw = `{"consumeStatsList":[{"g":{"consumeTps":1,"offsetTable":{}}}]}`
	obj, err = rocketParseJSON([]byte(raw))
	if err != nil {
		t.Fatalf("rocketParseJSON(single object): %v", err)
	}
	stats = rocketBrokerConsumeStats{}
	if err := rocketDecode(obj.(map[string]any), &stats); err != nil {
		t.Fatalf("rocketDecode(single object): %v", err)
	}
	if list := stats.ConsumeStatsList[0]["g"]; len(list) != 1 || list[0].ConsumeTPS != 1 {
		t.Fatalf("single-object group stats = %+v", list)
	}
}

// ---------------------------------------------------------------------------
// Wire protocol tests against a local fake remoting server
// ---------------------------------------------------------------------------

func rocketTestPort(t *testing.T, addr string) int {
	t.Helper()
	_, p, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("SplitHostPort(%q): %v", addr, err)
	}
	port, err := strconv.Atoi(p)
	if err != nil {
		t.Fatalf("port %q: %v", p, err)
	}
	return port
}

// readRocketTestFrame reads one request frame (4B totalLen, 4B headerLenField,
// header JSON, body) and returns the raw header and body bytes.
func readRocketTestFrame(r io.Reader) ([]byte, []byte, error) {
	var prefix [8]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, nil, err
	}
	total := int(binary.BigEndian.Uint32(prefix[:4]))
	headerLen := int(binary.BigEndian.Uint32(prefix[4:])) & 0x00ffffff
	if total < 4 || headerLen > total-4 || headerLen > 8<<20 {
		return nil, nil, fmt.Errorf("invalid frame total=%d headerLen=%d", total, headerLen)
	}
	header := make([]byte, headerLen)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, nil, err
	}
	body := make([]byte, total-4-headerLen)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, nil, err
	}
	return header, body, nil
}

type rocketTestResponse struct {
	header      map[string]any
	requestBody []byte
	err         error
}

// startRocketTestServer accepts exactly one remoting request, records its
// header/body, and replies with the given response code/remark/body.
func startRocketTestServer(t *testing.T, code int16, remark, body string) (string, <-chan rocketTestResponse) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	results := make(chan rocketTestResponse, 1)
	go func() {
		defer ln.Close()
		conn, err := ln.Accept()
		if err != nil {
			results <- rocketTestResponse{err: err}
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		headerBytes, requestBody, err := readRocketTestFrame(conn)
		if err != nil {
			results <- rocketTestResponse{err: err}
			return
		}
		var header map[string]any
		if err := json.Unmarshal(headerBytes, &header); err != nil {
			results <- rocketTestResponse{err: err}
			return
		}
		opaque := int64(0)
		if v, ok := header["opaque"].(float64); ok {
			opaque = int64(v)
		}
		respHeader, _ := json.Marshal(map[string]any{
			"code": code, "opaque": opaque, "flag": 1, "language": "JAVA", "version": 477, "remark": remark,
		})
		var respBody []byte
		if body != "" {
			respBody = []byte(body)
		}
		werr := rocketWriteFrame(conn, respHeader, respBody)
		results <- rocketTestResponse{header: header, requestBody: requestBody, err: werr}
	}()
	return ln.Addr().String(), results
}

func TestRocketBacklogRequiresAllBrokers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := &rocketConn{}
	defer c.close()
	if _, err := c.rocketBacklogTotals(ctx, nil); err == nil {
		t.Fatal("缺少 Broker 不应返回零积压")
	}
	for _, tc := range []struct {
		name  string
		code  int16
		body  string
		want  int64
		valid bool
	}{
		{"complete", 0, `{"totalDiff":7}`, 12, true},
		{"zero", 0, `{"totalDiff":0}`, 5, true},
		{"failed", 1, "", 0, false},
		{"missing", 0, `{}`, 0, false},
		{"null", 0, `{"totalDiff":null}`, 0, false},
		{"negative", 0, `{"totalDiff":-3}`, 0, false},
		{"fraction", 0, `{"totalDiff":1.5}`, 0, false},
		{"overflow", 0, `{"totalDiff":9223372036854775807}`, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, _ := startRocketTestServer(t, 0, "", `{"totalDiff":5}`)
			second, _ := startRocketTestServer(t, tc.code, "", tc.body)
			brokers := []rocketBrokerEntry{{ID: "0", Addr: first}, {ID: "0", Addr: second}}
			total, err := c.rocketBacklogTotals(ctx, brokers)
			if (err == nil) != tc.valid || total != tc.want {
				t.Fatalf("total=%d err=%v, want total=%d valid=%t", total, err, tc.want, tc.valid)
			}
		})
	}
}

func TestRocketWireProtocolRoundTrip(t *testing.T) {
	addr, results := startRocketTestServer(t, 0, "", `{"ok":true,"topicList":["a","b"]}`)
	c, err := newRocketConn(config{Host: "127.0.0.1", Port: rocketTestPort(t, addr)})
	if err != nil {
		t.Fatalf("newRocketConn: %v", err)
	}
	defer c.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	obj, err := c.call(ctx, c.addr, rocketCodeClusterInfo, nil, nil)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if obj["ok"] != true {
		t.Fatalf("response body = %+v, want ok=true", obj)
	}
	res := <-results
	if res.err != nil {
		t.Fatalf("fake server error: %v", res.err)
	}
	if got, _ := res.header["code"].(float64); int(got) != int(rocketCodeClusterInfo) {
		t.Fatalf("request header code = %v, want %d", res.header["code"], rocketCodeClusterInfo)
	}
	if res.header["language"] != "JAVA" || res.header["flag"].(float64) != 0 {
		t.Fatalf("request header language/flag = %+v", res.header)
	}
	if got, _ := res.header["version"].(float64); int(got) != rocketMQProtocolVersion {
		t.Fatalf("request header version = %v, want %d", res.header["version"], rocketMQProtocolVersion)
	}
	if _, ok := res.header["extFields"]; ok {
		t.Fatalf("empty extFields should be omitted, got %+v", res.header["extFields"])
	}
}

func TestRocketWireProtocolACL(t *testing.T) {
	addr, results := startRocketTestServer(t, 0, "", `{"ok":true}`)
	const accessKey = "test-access-key"
	const secretKey = "test-secret-key"
	c, err := newRocketConn(config{Host: "127.0.0.1", Port: rocketTestPort(t, addr), User: accessKey, Password: secretKey})
	if err != nil {
		t.Fatalf("newRocketConn: %v", err)
	}
	defer c.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.call(ctx, c.addr, rocketCodeTopicRoute, map[string]string{"topic": "x"}, nil); err != nil {
		t.Fatalf("call: %v", err)
	}
	res := <-results
	if res.err != nil {
		t.Fatalf("fake server error: %v", res.err)
	}
	ext, ok := res.header["extFields"].(map[string]any)
	if !ok {
		t.Fatalf("request has no extFields: %+v", res.header)
	}
	if ext["AccessKey"] != accessKey {
		t.Fatalf("extFields.AccessKey = %v, want %q", ext["AccessKey"], accessKey)
	}
	signature, _ := ext["Signature"].(string)
	if signature == "" {
		t.Fatal("extFields.Signature is missing")
	}
	// ACL signature: HMAC-SHA1(secret, concat(sorted ext values incl. AccessKey) + body).
	keys := make([]string, 0, len(ext))
	for k := range ext {
		if k == "Signature" {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var payload []byte
	for _, k := range keys {
		v, _ := ext[k].(string)
		payload = append(payload, v...)
	}
	payload = append(payload, res.requestBody...)
	mac := hmac.New(sha1.New, []byte(secretKey))
	_, _ = mac.Write(payload)
	want := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	if signature != want {
		t.Fatalf("Signature = %q, want %q", signature, want)
	}
	if ext["topic"] != "x" {
		t.Fatalf("extFields.topic = %v, want x", ext["topic"])
	}
}

func TestRocketWireProtocolServerError(t *testing.T) {
	addr, results := startRocketTestServer(t, 17, "No topic route info in name server for the topic: nope", "")
	c, err := newRocketConn(config{Host: "127.0.0.1", Port: rocketTestPort(t, addr)})
	if err != nil {
		t.Fatalf("newRocketConn: %v", err)
	}
	defer c.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.call(ctx, c.addr, rocketCodeTopicRoute, map[string]string{"topic": "nope"}, nil)
	if err == nil {
		t.Fatal("expected server error")
	}
	if !strings.Contains(err.Error(), "No topic route info") {
		t.Fatalf("error = %q, want server remark", err)
	}
	var be *rocketBrokerError
	if !errors.As(err, &be) || be.Code != 17 {
		t.Fatalf("error does not wrap rocketBrokerError code 17: %v", err)
	}
	if res := <-results; res.err != nil {
		t.Fatalf("fake server error: %v", res.err)
	}
}

func TestRocketPing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Empty cluster is still a valid, reachable NameServer.
	addr, results := startRocketTestServer(t, 0, "", `{"brokerAddrTable":{},"clusterAddrTable":{}}`)
	c, err := newRocketConn(config{Host: "127.0.0.1", Port: rocketTestPort(t, addr)})
	if err != nil {
		t.Fatalf("newRocketConn: %v", err)
	}
	if err := c.ping(ctx); err != nil {
		t.Fatalf("ping on valid empty cluster: %v", err)
	}
	c.close()
	if res := <-results; res.err != nil {
		t.Fatalf("fake server error: %v", res.err)
	}

	// A body that is not valid cluster JSON must fail.
	addr, results = startRocketTestServer(t, 0, "", `not json at all`)
	c, err = newRocketConn(config{Host: "127.0.0.1", Port: rocketTestPort(t, addr)})
	if err != nil {
		t.Fatalf("newRocketConn: %v", err)
	}
	if err := c.ping(ctx); err == nil {
		t.Fatal("ping should fail on invalid JSON body")
	}
	c.close()
	<-results

	// A JSON object without any cluster fields is not a cluster-info reply.
	addr, results = startRocketTestServer(t, 0, "", `{"unexpected":true}`)
	c, err = newRocketConn(config{Host: "127.0.0.1", Port: rocketTestPort(t, addr)})
	if err != nil {
		t.Fatalf("newRocketConn: %v", err)
	}
	if err := c.ping(ctx); err == nil {
		t.Fatal("ping should fail when cluster fields are missing")
	}
	c.close()
	<-results
}

// ---------------------------------------------------------------------------
// Integration tests (require a reachable RocketMQ NameServer)
// ---------------------------------------------------------------------------

// Integration is opt-in. Once requested, connection failures fail the test.
func rocketTestSource(t *testing.T) *source {
	t.Helper()
	addr := strings.TrimSpace(os.Getenv("DATADECK_TEST_ROCKETMQ_ADDR"))
	if addr == "" {
		t.Skip("未设置 DATADECK_TEST_ROCKETMQ_ADDR，跳过 RocketMQ 集成测试")
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal("DATADECK_TEST_ROCKETMQ_ADDR 需指定测试 NameServer 的主机与端口")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		t.Fatal("DATADECK_TEST_ROCKETMQ_ADDR 端口无效")
	}
	conn, err := newRocketConn(config{Host: host, Port: port})
	if err != nil {
		t.Fatal("无法构造 RocketMQ 测试连接")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	err = conn.ping(ctx)
	cancel()
	if err != nil {
		conn.close()
		t.Fatal("RocketMQ 测试实例不可用，请检查连接配置")
	}
	t.Cleanup(conn.close)
	return &source{rocket: conn}
}

func rocketRun(t *testing.T, src *source, text string, limit int) result {
	t.Helper()
	cmd, err := parseRocket(text)
	if err != nil {
		t.Fatalf("parseRocket(%q): %v", text, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	res, err := src.rocketExec(ctx, cmd, limit)
	if err != nil {
		t.Fatalf("rocketExec(%q): %v", text, err)
	}
	return res
}

func rocketColumn(t *testing.T, res result, name string) int {
	t.Helper()
	for i, c := range res.Columns {
		if c.Name == name {
			return i
		}
	}
	names := make([]string, len(res.Columns))
	for i, c := range res.Columns {
		names[i] = c.Name
	}
	t.Fatalf("column %q not found in %v", name, names)
	return -1
}

func rocketCellString(t *testing.T, res result, row, col int) string {
	t.Helper()
	if row < 0 || row >= len(res.Rows) || col < 0 || col >= len(res.Rows[row]) {
		t.Fatalf("cell (%d,%d) out of range", row, col)
	}
	v := res.Rows[row][col]
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func TestRocketIntegration(t *testing.T) {
	src := rocketTestSource(t)

	var names []string
	t.Run("schema", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		tables, err := src.rocketSchema(ctx)
		if err != nil {
			t.Fatalf("rocketSchema: %v", err)
		}
		if len(tables) == 0 {
			t.Fatal("rocketSchema returned no topics")
		}
		for i, tb := range tables {
			if tb.Engine != "topic" || tb.Namespace != "" || tb.View || len(tb.Fields) != 0 {
				t.Fatalf("table %+v does not match the topic contract", tb)
			}
			if i > 0 && tables[i-1].Name > tb.Name {
				t.Fatalf("tables not sorted at %d: %q > %q", i, tables[i-1].Name, tb.Name)
			}
			names = append(names, tb.Name)
		}
	})

	t.Run("TOPICS", func(t *testing.T) {
		res := rocketRun(t, src, "topics", 0)
		if len(res.Columns) == 0 || res.Columns[0].Name != "topic" {
			t.Fatalf("TOPICS columns = %+v", res.Columns)
		}
		if len(res.Rows) != len(names) && len(names) <= rocketMQDefaultLimit {
			t.Fatalf("TOPICS rows = %d, schema rows = %d", len(res.Rows), len(names))
		}
		seen := map[string]bool{}
		for _, row := range res.Rows {
			if len(row) != 1 {
				t.Fatalf("TOPICS row width = %d, want 1", len(row))
			}
			seen[fmt.Sprint(row[0])] = true
		}
		for _, n := range names {
			if !seen[n] {
				t.Fatalf("TOPICS missing schema topic %q", n)
			}
		}
		if !seen["TBW102"] && !seen["dd_agent_topic"] {
			t.Fatalf("TOPICS looks wrong: %v", seen)
		}
	})

	t.Run("TOPIC dd_agent_topic", func(t *testing.T) {
		if !containsString(names, "dd_agent_topic") {
			t.Skip("dd_agent_topic not present in this cluster")
		}
		res := rocketRun(t, src, "TOPIC dd_agent_topic", 0)
		brokerCol := rocketColumn(t, res, "brokerName")
		queueCol := rocketColumn(t, res, "readQueueNums")
		permCol := rocketColumn(t, res, "perm")
		_ = rocketColumn(t, res, "writeQueueNums")
		_ = rocketColumn(t, res, "permName")
		_ = rocketColumn(t, res, "messageCount")
		if len(res.Rows) == 0 {
			t.Fatal("TOPIC returned no rows")
		}
		if got := rocketCellString(t, res, 0, brokerCol); got == "" {
			t.Fatal("brokerName is empty")
		}
		if got := rocketCellString(t, res, 0, queueCol); got != "8" {
			t.Fatalf("readQueueNums = %q, want 8", got)
		}
		if got := rocketCellString(t, res, 0, permCol); got != "6" {
			t.Fatalf("perm = %q, want 6", got)
		}
	})

	t.Run("TOPIC missing", func(t *testing.T) {
		cmd, err := parseRocket("TOPIC __dd_agent_missing_topic_zz__")
		if err != nil {
			t.Fatalf("parseRocket: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err = src.rocketExec(ctx, cmd, 0)
		if err == nil || !strings.Contains(err.Error(), "Topic 不存在") {
			t.Fatalf("missing topic error = %v, want Topic 不存在", err)
		}
	})

	var groups []string
	t.Run("GROUPS", func(t *testing.T) {
		res := rocketRun(t, src, "GROUPS", 0)
		groupCol := rocketColumn(t, res, "group")
		_ = rocketColumn(t, res, "consumeTimeoutMinute")
		_ = rocketColumn(t, res, "retryQueueNums")
		_ = rocketColumn(t, res, "consumeEnable")
		if len(res.Rows) == 0 {
			t.Fatal("GROUPS returned no rows")
		}
		for i := range res.Rows {
			groups = append(groups, rocketCellString(t, res, i, groupCol))
		}
		if !containsString(groups, "dd_agent_group") {
			t.Skipf("dd_agent_group not present in this cluster: %v", groups)
		}
	})

	t.Run("GROUP dd_agent_group", func(t *testing.T) {
		if !containsString(groups, "dd_agent_group") {
			t.Skip("dd_agent_group not present in this cluster")
		}
		res := rocketRun(t, src, "GROUP dd_agent_group", 0)
		topicCol := rocketColumn(t, res, "topic")
		lagCol := rocketColumn(t, res, "lag")
		if len(res.Rows) == 0 {
			t.Fatal("GROUP returned no rows")
		}
		found := false
		for i := range res.Rows {
			if rocketCellString(t, res, i, topicCol) == "dd_agent_topic" {
				found = true
				lag, err := strconv.ParseInt(rocketCellString(t, res, i, lagCol), 10, 64)
				if err != nil || lag < 0 {
					t.Fatalf("lag value %q: %v", rocketCellString(t, res, i, lagCol), err)
				}
			}
		}
		if !found {
			t.Fatalf("GROUP dd_agent_group did not mention dd_agent_topic: %+v", res.Rows)
		}
		// CONSUMERS is an alias of GROUP.
		alias := rocketRun(t, src, "CONSUMERS dd_agent_group", 0)
		if len(alias.Rows) != len(res.Rows) {
			t.Fatalf("CONSUMERS rows = %d, GROUP rows = %d", len(alias.Rows), len(res.Rows))
		}
	})

	t.Run("BROKERS", func(t *testing.T) {
		res := rocketRun(t, src, "BROKERS", 0)
		nameCol := rocketColumn(t, res, "brokerName")
		addrCol := rocketColumn(t, res, "addr")
		verCol := rocketColumn(t, res, "version")
		_ = rocketColumn(t, res, "cluster")
		_ = rocketColumn(t, res, "inTPS")
		_ = rocketColumn(t, res, "outTPS")
		if len(res.Rows) == 0 {
			t.Fatal("BROKERS returned no rows")
		}
		if got := rocketCellString(t, res, 0, nameCol); got == "" {
			t.Fatal("brokerName is empty")
		}
		if got := rocketCellString(t, res, 0, addrCol); !strings.Contains(got, ":") {
			t.Fatalf("broker addr = %q", got)
		}
		if got := rocketCellString(t, res, 0, verCol); got == "" || got == "-" {
			t.Logf("broker version = %q (runtime info may be unavailable)", got)
		}
		alias := rocketRun(t, src, "CLUSTER", 0)
		if len(alias.Rows) != len(res.Rows) {
			t.Fatalf("CLUSTER rows = %d, BROKERS rows = %d", len(alias.Rows), len(res.Rows))
		}
	})

	t.Run("LAG", func(t *testing.T) {
		res := rocketRun(t, src, "LAG", 0)
		groupCol := rocketColumn(t, res, "group")
		topicCol := rocketColumn(t, res, "topic")
		lagCol := rocketColumn(t, res, "lag")
		_ = rocketColumn(t, res, "brokerOffset")
		_ = rocketColumn(t, res, "consumerOffset")
		if len(res.Rows) == 0 {
			t.Fatal("LAG returned no rows")
		}
		var total int64
		for i := range res.Rows {
			lag, err := strconv.ParseInt(rocketCellString(t, res, i, lagCol), 10, 64)
			if err != nil || lag < 0 {
				t.Fatalf("LAG lag = %q: %v", rocketCellString(t, res, i, lagCol), err)
			}
			total += lag
			if rocketCellString(t, res, i, groupCol) == "dd_agent_group" && rocketCellString(t, res, i, topicCol) == "dd_agent_topic" && lag < 1 {
				t.Fatalf("dd_agent_group/dd_agent_topic lag = %d, want >= 1 after test messages", lag)
			}
		}
		if total < 1 {
			t.Fatalf("total lag = %d, want >= 1", total)
		}

		// The per-group variant must be consistent with the aggregate.
		if containsString(groups, "dd_agent_group") {
			one := rocketRun(t, src, "LAG dd_agent_group", 0)
			if len(one.Rows) == 0 {
				t.Fatal("LAG dd_agent_group returned no rows")
			}
		}
	})

	t.Run("scoped alerts", func(t *testing.T) {
		if !containsString(groups, "dd_agent_group") || !containsString(names, "dd_agent_topic") {
			t.Skip("scoped alert fixture is not present")
		}
		topic := alertScope{Group: "dd_agent_group", Topic: "dd_agent_topic"}
		dlq := alertScope{Group: topic.Group, DeadLetters: true}
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		readings := rocketScopeSamples(ctx, src, []alertScope{topic, dlq})
		if v, ok := readings[topic].Values["groupLag"]; !ok || v < 1 {
			t.Errorf("missing fixture lag: %+v", readings[topic])
		}
		if _, ok := readings[dlq].Values["deadLetters"]; !ok {
			t.Errorf("missing DLQ scope: %+v", readings[dlq])
		}
	})

	t.Run("LAG missing group", func(t *testing.T) {
		cmd, err := parseRocket("LAG __dd_agent_missing_group_zz__")
		if err != nil {
			t.Fatalf("parseRocket: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, err = src.rocketExec(ctx, cmd, 0)
		if err == nil || !strings.Contains(err.Error(), "消费组不存在") {
			t.Fatalf("missing group error = %v, want 消费组不存在", err)
		}
	})

	t.Run("limits", func(t *testing.T) {
		res := rocketRun(t, src, "TOPICS", 1)
		if len(res.Rows) != 1 || !res.Truncated {
			t.Fatalf("limit=1: rows=%d truncated=%v, want 1/true", len(res.Rows), res.Truncated)
		}
	})

	t.Run("live", func(t *testing.T) {
		snap := &liveSnapshot{Values: map[string]float64{}, Issues: map[string]string{}}
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		sampleRocket(ctx, src, snap)
		if snap.Values["brokers"] < 1 {
			t.Fatalf("live brokers = %v, issues = %v", snap.Values["brokers"], snap.Issues)
		}
		if snap.Values["topics"] < 1 {
			t.Fatalf("live topics = %v, issues = %v", snap.Values["topics"], snap.Issues)
		}
		if snap.Values["consumerGroups"] < 1 {
			t.Fatalf("live consumerGroups = %v, issues = %v", snap.Values["consumerGroups"], snap.Issues)
		}
		if lag, ok := snap.Values["backlog"]; ok && lag < 0 {
			t.Fatalf("live backlog = %v, want >= 0 (or omitted)", lag)
		}
		if _, ok := snap.Values["tps"]; !ok {
			t.Logf("live tps not reported; issues = %v", snap.Issues)
		}
		allowed := map[string]bool{"brokers": true, "topics": true, "consumerGroups": true, "backlog": true, "tps": true}
		for k := range snap.Values {
			if !allowed[k] {
				t.Fatalf("unexpected live value key %q", k)
			}
		}
		if len(snap.Sessions) != 0 || len(snap.Locks) != 0 || len(snap.Slow) != 0 {
			t.Fatal("RocketMQ live snapshot must not fill Sessions/Locks/Slow")
		}
		t.Logf("live values: %v issues: %v", snap.Values, snap.Issues)
	})

	t.Run("version", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		version, err := src.rocketVersion(ctx)
		if err != nil {
			t.Fatalf("rocketVersion error: %v", err)
		}
		if version == "" {
			t.Fatalf("rocketVersion is empty (is Broker runtime info reachable?)")
		}
		parts := strings.Split(version, ".")
		if len(parts) < 3 {
			t.Fatalf("rocketVersion = %q, want dotted version like 5.3.2", version)
		}
		t.Logf("rocketVersion = %s", version)
	})

	t.Run("inspection", func(t *testing.T) {
		report := &inspectionReport{}
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		report.inspectRocket(ctx, src)
		if len(report.Items) != 6 {
			t.Fatalf("inspection items = %d, want 6: %+v", len(report.Items), report.Items)
		}
		byName := map[string]inspectionItem{}
		for _, item := range report.Items {
			byName[item.Name] = item
			if item.Note == "" {
				t.Fatalf("inspection item %q has empty note", item.Name)
			}
		}
		brokers, ok := byName["Broker 数量"]
		if !ok || brokers.Status == "unavailable" || brokers.Value == "0" {
			t.Fatalf("Broker 数量 item = %+v", brokers)
		}
		topics, ok := byName["Topic 数量"]
		if !ok || topics.Status != "info" {
			t.Fatalf("Topic 数量 item = %+v", topics)
		}
		groupsItem, ok := byName["消费组数量"]
		if !ok || groupsItem.Status != "info" {
			t.Fatalf("消费组数量 item = %+v", groupsItem)
		}
		backlog, ok := byName["消息总积压"]
		if !ok {
			t.Fatalf("missing 消息总积压 item: %+v", report.Items)
		}
		if backlog.Status == "unavailable" {
			t.Logf("backlog unavailable: %s", backlog.Note)
		} else if v, err := strconv.ParseInt(backlog.Value, 10, 64); err != nil || v < 0 {
			t.Fatalf("消息总积压 value = %q: %v", backlog.Value, err)
		}
		if disk, ok := byName["Broker 磁盘使用率"]; ok && disk.Status != "unavailable" && !strings.HasSuffix(disk.Value, "%") {
			t.Fatalf("Broker 磁盘使用率 value = %q, want percent", disk.Value)
		}
		if version, ok := byName["Broker 版本"]; ok && version.Status != "unavailable" && version.Value == "" {
			t.Fatal("Broker 版本 has empty value")
		}
		for _, item := range report.Items {
			switch item.Status {
			case "ok", "info", "warning", "critical", "unavailable":
			default:
				t.Fatalf("unexpected inspection status %q in %+v", item.Status, item)
			}
		}
		for _, item := range report.Items {
			t.Logf("%s: status=%s value=%s note=%s", item.Name, item.Status, item.Value, item.Note)
		}
	})
}

func containsString(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}
