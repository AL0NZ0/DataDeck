package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// --- helpers ---------------------------------------------------------------

func rabbitWriteJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func rabbitListOrEmpty(v []map[string]any) []map[string]any {
	if v == nil {
		return []map[string]any{}
	}
	return v
}

func rabbitNewTestSource(t *testing.T, srvURL string) *source {
	t.Helper()
	u, err := url.Parse(srvURL)
	if err != nil {
		t.Fatalf("parse test server URL: %v", err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("test server URL missing port: %q", srvURL)
	}
	cfg := config{Kind: "rabbitmq", Name: "rabbit-test", Host: u.Hostname(), Port: port, User: "tester", Password: "secret-pass", Database: "/", TLS: u.Scheme == "https"}
	if err := cfg.normalize(); err != nil {
		t.Fatalf("normalize rabbit test config: %v", err)
	}
	c, err := newRabbitConn(cfg)
	if err != nil {
		t.Fatalf("newRabbitConn: %v", err)
	}
	t.Cleanup(c.close)
	return &source{Info: info{Kind: "rabbitmq", Name: "rabbit-test", Database: "/"}, rabbit: c}
}

func rabbitRunCmd(t *testing.T, src *source, text string, limit int) (result, error) {
	t.Helper()
	cmd, err := parseRabbit(text)
	if err != nil {
		t.Fatalf("parseRabbit(%q): %v", text, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return src.rabbitExec(ctx, cmd, limit)
}

func rabbitMustRun(t *testing.T, src *source, text string, limit int) result {
	t.Helper()
	res, err := rabbitRunCmd(t, src, text, limit)
	if err != nil {
		t.Fatalf("rabbitExec(%q): %v", text, err)
	}
	return res
}

func rabbitColumnNames(res result) string {
	names := make([]string, 0, len(res.Columns))
	for _, c := range res.Columns {
		names = append(names, c.Name)
	}
	return strings.Join(names, ",")
}

func rabbitWantColumns(t *testing.T, res result, names ...string) {
	t.Helper()
	if len(res.Columns) != len(names) {
		t.Fatalf("columns = [%s], want [%s]", rabbitColumnNames(res), strings.Join(names, ","))
	}
	for i, name := range names {
		if res.Columns[i].Name != name {
			t.Errorf("column[%d] = %q, want %q (all: %s)", i, res.Columns[i].Name, name, rabbitColumnNames(res))
		}
	}
}

func rabbitResultJSON(t *testing.T, res result) string {
	t.Helper()
	b, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal result: %v", err)
	}
	return string(b)
}

func rabbitAsInt64(v any) (int64, bool) {
	n, ok := v.(int64)
	return n, ok
}

// rabbitQueueFixture is a queue object shaped like the Management API response
// for a single queue (the fields used by the adapter plus unknown ones).
func rabbitQueueFixture(vhost, name string) map[string]any {
	return map[string]any{
		"name": name, "vhost": vhost, "state": "running", "durable": true, "auto_delete": false,
		"consumers": 3, "messages_ready": 7, "messages_unacknowledged": 1, "messages": 8,
		"memory": 1024, "type": "classic", "exclusive": false, "policy": "ha",
		"node": "rabbit@mock", "arguments": map[string]any{"x-max-length": 100},
		"unknown_future_field": "ignored",
	}
}

// --- unit: config / connection --------------------------------------------

func TestRabbitConfigAndConn(t *testing.T) {
	t.Run("default vhost and read-only", func(t *testing.T) {
		c := config{Kind: "rabbitmq", Name: "rabbit-test", Host: "127.0.0.1", Port: 15672, User: "ddadmin", Password: "ddpass", Database: "   "}
		if err := c.normalize(); err != nil {
			t.Fatalf("normalize: %v", err)
		}
		if c.Database != "/" {
			t.Errorf("Database = %q, want / for empty vhost", c.Database)
		}
		if c.Writable {
			t.Errorf("Writable should stay false")
		}
		c.Database = " dd/prod "
		if err := c.normalize(); err != nil {
			t.Fatalf("normalize named vhost: %v", err)
		}
		if c.Database != "dd/prod" {
			t.Errorf("Database = %q, want trimmed vhost", c.Database)
		}

		w := config{Kind: "rabbitmq", Name: "rabbit-test", Host: "127.0.0.1", Port: 15672, User: "ddadmin", Password: "ddpass", Database: "/", Writable: true}
		err := w.normalize()
		if err == nil || !strings.Contains(err.Error(), "RabbitMQ 当前仅支持只读接入，不支持写入与变更工单") {
			t.Errorf("writable Rabbit config error = %v, want read-only rejection", err)
		}

		noPass := config{Kind: "rabbitmq", Name: "rabbit-test", Host: "127.0.0.1", Port: 15672, User: "ddadmin", Password: "", Database: "/"}
		if err := noPass.normalize(); err == nil || !strings.Contains(err.Error(), "需要用户名和密码") {
			t.Errorf("missing password error = %v", err)
		}
	})

	t.Run("conn flags", func(t *testing.T) {
		tlsConn, err := newRabbitConn(config{Kind: "rabbitmq", Host: "rmq.example.internal", Port: 15671, User: "u", Password: "p", Database: "/", TLS: true})
		if err != nil {
			t.Fatalf("newRabbitConn TLS: %v", err)
		}
		defer tlsConn.close()
		if tlsConn.base != "https://rmq.example.internal:15671" {
			t.Errorf("TLS base = %q", tlsConn.base)
		}
		if tlsConn.client.Timeout < 6*time.Second || tlsConn.client.Timeout > 15*time.Second {
			t.Errorf("client timeout = %v, want within 6s..15s", tlsConn.client.Timeout)
		}
		tr, ok := tlsConn.client.Transport.(*http.Transport)
		if !ok {
			t.Fatalf("transport type = %T, want *http.Transport", tlsConn.client.Transport)
		}
		if tr.TLSClientConfig == nil {
			t.Fatalf("TLS transport has no TLSClientConfig")
		}
		if tr.TLSClientConfig.ServerName != "rmq.example.internal" {
			t.Errorf("TLS ServerName = %q, want host", tr.TLSClientConfig.ServerName)
		}
		if tr.TLSClientConfig.MinVersion != tls.VersionTLS12 {
			t.Errorf("TLS MinVersion = %d, want TLS 1.2", tr.TLSClientConfig.MinVersion)
		}

		plain, err := newRabbitConn(config{Kind: "rabbitmq", Host: "127.0.0.1", Port: 15672, User: "u", Password: "p", Database: "/"})
		if err != nil {
			t.Fatalf("newRabbitConn plain: %v", err)
		}
		defer plain.close()
		if plain.base != "http://127.0.0.1:15672" {
			t.Errorf("plain base = %q", plain.base)
		}
		if tr, ok := plain.client.Transport.(*http.Transport); ok && tr.TLSClientConfig != nil {
			t.Errorf("plain transport should not configure TLS")
		}
	})
}

// --- unit: parser ----------------------------------------------------------

func TestRabbitParse(t *testing.T) {
	valid := []struct{ in, want string }{
		{"HELP", "help|||"},
		{"  help ; ", "help|||"},
		{"HELP;", "help|||"},
		{"LIST QUEUES", "list|QUEUES||"},
		{"list queues /", "list|QUEUES|/|"},
		{"LIST QUEUES prod", "list|QUEUES|prod|"},
		{`LIST QUEUES "my vhost"`, "list|QUEUES|my vhost|"},
		{`list queues "dd/agent vhost+1"`, "list|QUEUES|dd/agent vhost+1|"},
		{"LIST EXCHANGES", "list|EXCHANGES||"},
		{"LIST EXCHANGES /", "list|EXCHANGES|/|"},
		{"LIST BINDINGS prod", "list|BINDINGS|prod|"},
		{"LIST POLICIES", "list|POLICIES||"},
		{"LIST POLICIES /", "list|POLICIES|/|"},
		{"LIST PERMISSIONS", "list|PERMISSIONS||"},
		{"LIST PERMISSIONS prod", "list|PERMISSIONS|prod|"},
		{"LIST CONNECTIONS", "list|CONNECTIONS||"},
		{"LIST CHANNELS", "list|CHANNELS||"},
		{"LIST VHOSTS", "list|VHOSTS||"},
		{"LIST NODES", "list|NODES||"},
		{"LIST USERS", "list|USERS||"},
		{"QUEUE /orders", "queue||/|orders"},
		{"queue orders", "queue||/|orders"},
		{"QUEUE vhost/name", "queue||vhost|name"},
		{"QUEUE a/b/c", "queue||a/b|c"},
		{`QUEUE "my vhost/orders"`, "queue||my vhost|orders"},
		{"QUEUE 'prod/orders'", "queue||prod|orders"},
		{`QUEUE "prod/my queue"`, "queue||prod|my queue"},
		{`QUEUE "a/b/c"`, "queue||a/b|c"},
		{"SHOW QUEUE / orders", "queue||/|orders"},
		{"show queue prod orders", "queue||prod|orders"},
		{`SHOW QUEUE "my vhost" "my queue"`, "queue||my vhost|my queue"},
		{"SHOW QUEUE prod/orders", "queue||prod|orders"},
		{"show queue /orders", "queue||/|orders"},
		{"OVERVIEW", "overview|||"},
		{"alarms", "alarms|||"},
	}
	for _, tc := range valid {
		cmd, err := parseRabbit(tc.in)
		if err != nil {
			t.Errorf("parseRabbit(%q) error: %v", tc.in, err)
			continue
		}
		got := fmt.Sprintf("%s|%s|%s|%s", cmd.action, cmd.kind, cmd.vhost, cmd.name)
		if got != tc.want {
			t.Errorf("parseRabbit(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	invalid := []struct{ in, contains string }{
		{"", "命令不能为空"},
		{"   ", "命令不能为空"},
		{";", "命令不能为空"},
		{";;", "一次只支持一条"},
		{"DELETE queue /orders", "未知或不支持的命令"},
		{"delete queue /orders", "未知或不支持的命令"},
		{"PURGE /orders", "未知或不支持的命令"},
		{"purge queue orders", "未知或不支持的命令"},
		{"PUBLISH /orders hello", "未知或不支持的命令"},
		{"publish exchange amq.direct", "未知或不支持的命令"},
		{"SET policy x", "未知或不支持的命令"},
		{"GET /api/queues", "未知或不支持的命令"},
		{"POST /api/queues", "未知或不支持的命令"},
		{"PUT /api/queues/x", "未知或不支持的命令"},
		{"PATCH /api/queues/x", "未知或不支持的命令"},
		{"ACK 1", "未知或不支持的命令"},
		{"NACK 1", "未知或不支持的命令"},
		{"REQUEUE x", "未知或不支持的命令"},
		{"MOVE x y", "未知或不支持的命令"},
		{"CLEAR queue x", "未知或不支持的命令"},
		{"REMOVE queue x", "未知或不支持的命令"},
		{"DROP queue x", "未知或不支持的命令"},
		{"CREATE queue x", "未知或不支持的命令"},
		{"CONSUME queue x", "未知或不支持的命令"},
		{"CANCEL consumer x", "未知或不支持的命令"},
		{"LIST", "缺少对象类型"},
		{"LIST FOO", "不支持的 LIST 对象"},
		{"LIST QUEUES a b", "最多接受一个 vhost"},
		{"LIST BINDINGS \"\" orders", "vhost 不能为空"},
		{"LIST BINDINGS / ..", "路径段"},
		{"LIST BINDINGS / \"a\nb\"", "控制字符"},
		{"LIST BINDINGS / " + strings.Repeat("x", 256), "过长"},
		{"LIST BINDINGS / orders extra", "参数过多"},
		{"LIST BINDINGS / orders; DELETE queue /orders", "一次只支持一条"},
		{"LIST CONNECTIONS /", "不接受额外参数"},
		{"LIST VHOSTS x", "不接受额外参数"},
		{"LIST USERS x", "不接受额外参数"},
		{"QUEUE", "QUEUE 需要"},
		{"QUEUE /", "不能为空"},
		{"QUEUE vhost/", "不能为空"},
		{"QUEUE /orders extra", "QUEUE 需要"},
		{"QUEUE ..", "也不能是 . 或 .."},
		{"QUEUE /..", "路径段"},
		{"QUEUE ../orders", "路径段"},
		{"QUEUE a/..", "路径段"},
		{"QUEUE /orders\x00", "控制字符"},
		{"QUEUE \"a\x01b\"", "控制字符"},
		{"QUEUE /orders\nDELETE queue /orders", "参数过多"},
		{"SHOW", "SHOW 仅支持"},
		{"SHOW QUEUE", "SHOW QUEUE 需要"},
		{"SHOW QUEUE /", "不能为空"},
		{"SHOW QUEUE /orders x y", "参数过多"},
		{"SHOW EXCHANGE / x", "SHOW 仅支持"},
		{"SHOW QUEUE .. orders", "路径段"},
		{"SHOW QUEUE / ..", "路径段"},
		{"HELP me", "HELP 不接受参数"},
		{"OVERVIEW now", "OVERVIEW 不接受参数"},
		{"ALARMS all", "ALARMS 不接受参数"},
		{"LIST QUEUES; DELETE queue /orders", "一次只支持一条"},
		{`LIST QUEUES "unclosed`, "引号未闭合"},
		{"LIST QUEUES ..", "路径段"},
	}
	for _, tc := range invalid {
		cmd, err := parseRabbit(tc.in)
		if err == nil {
			t.Errorf("parseRabbit(%q) should fail, got %+v", tc.in, cmd)
			continue
		}
		msg := err.Error()
		if !strings.HasPrefix(msg, "RabbitMQ 仅支持只读管理命令") {
			t.Errorf("parseRabbit(%q) error %q missing read-only prefix", tc.in, msg)
		}
		if !strings.Contains(msg, "HELP") {
			t.Errorf("parseRabbit(%q) error %q should mention HELP", tc.in, msg)
		}
		if tc.contains != "" && !strings.Contains(msg, tc.contains) {
			t.Errorf("parseRabbit(%q) error %q should contain %q", tc.in, msg, tc.contains)
		}
	}
}

func TestRabbitBindingScopeBeforeLimit(t *testing.T) {
	const vhost = "team /\"+?#%"
	const exchange = "订单 /+\"\\?#; Events"
	vpath := url.PathEscape(vhost)
	exPath := "/api/exchanges/" + vpath + "/"
	binding := func(v, source, dest string) map[string]string {
		return map[string]string{"vhost": v, "source": source, "destination": dest, "destination_type": "queue"}
	}
	// Even if a management gateway returns extra rows, only exact matches
	// can count towards the limit, including the one-row truncation probe.
	var rows []map[string]string
	for i := 0; i < 501; i++ {
		rows = append(rows, binding(vhost, strings.ToLower(exchange), fmt.Sprint(i)))
	}
	rows = append(rows, binding("/", exchange, "wrong-vhost"), binding(vhost, "", "implicit"),
		binding(vhost, exchange, "one"), binding(vhost, exchange, "two"), binding(vhost, "other", "last"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("binding lookup sent %s", r.Method)
		}
		switch r.RequestURI {
		case "/api/bindings/" + vpath,
			exPath + url.PathEscape(exchange) + "/bindings/source",
			exPath + "amq.default/bindings/source":
			rabbitWriteJSON(w, http.StatusOK, rows)
		case "/api/exchanges/%2F/amq.default/bindings/source":
			rabbitWriteJSON(w, http.StatusOK, []map[string]string{{"vhost": "/", "destination": "unknown"}})
		case "/api/exchanges/%2F/private/bindings/source":
			http.Error(w, "hidden", http.StatusForbidden)
		default:
			t.Errorf("unexpected request %q", r.RequestURI)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	src := rabbitNewTestSource(t, srv.URL)
	cmd := "LIST BINDINGS " + strconv.Quote(vhost)
	legacy := rabbitMustRun(t, src, cmd, 500)
	if !legacy.Truncated || len(legacy.Rows) != 500 || legacy.Rows[0][0] != strings.ToLower(exchange) {
		t.Fatalf("legacy binding query returned %d rows, truncated=%v", len(legacy.Rows), legacy.Truncated)
	}
	named := cmd + " " + strconv.Quote(exchange)
	for _, limit := range []int{1, 2, 500} {
		got := rabbitMustRun(t, src, named, limit)
		if len(got.Rows) != min(limit, 2) || got.Truncated != (limit == 1) {
			t.Fatalf("limit %d: got %d rows, truncated=%v", limit, len(got.Rows), got.Truncated)
		}
		for i, row := range got.Rows {
			if row[0] != exchange || row[1] != vhost || row[2] != []string{"one", "two"}[i] {
				t.Fatalf("wrong binding %v", row)
			}
		}
	}
	def := rabbitMustRun(t, src, cmd+" \"\"", 1)
	if def.Truncated || len(def.Rows) != 1 || def.Rows[0][0] != "" || def.Rows[0][2] != "implicit" {
		t.Fatalf("default exchange = %+v", def)
	}
	if _, err := rabbitRunCmd(t, src, "LIST BINDINGS / \"\"", 1); err == nil || !strings.Contains(err.Error(), "缺少") {
		t.Errorf("missing source treated as default exchange: %v", err)
	}
	if _, err := rabbitRunCmd(t, src, "LIST BINDINGS / private", 1); err == nil || !strings.Contains(err.Error(), "权限") || strings.Contains(err.Error(), "hidden") {
		t.Errorf("broker permission error = %v", err)
	}
}

// --- mock: ping / version / all read-only commands and limits --------------

func TestRabbitMockPingAndVersion(t *testing.T) {
	var mu sync.Mutex
	version := "3.13.7"
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Method+" "+r.RequestURI)
		mu.Unlock()
		if r.Method != http.MethodGet || r.RequestURI != "/api/overview" {
			t.Errorf("unexpected request %s %s", r.Method, r.RequestURI)
			http.NotFound(w, r)
			return
		}
		u, p, ok := r.BasicAuth()
		if !ok || u != "tester" || p != "secret-pass" {
			http.Error(w, "raw-auth-failure-body", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		v := version
		mu.Unlock()
		rabbitWriteJSON(w, http.StatusOK, map[string]any{"rabbitmq_version": v})
	}))
	defer srv.Close()
	src := rabbitNewTestSource(t, srv.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := src.rabbit.ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if v, err := src.rabbitVersion(ctx); err != nil || v != "3.13.7" {
		t.Fatalf("rabbitVersion = %q, %v; want 3.13.7", v, err)
	}

	mu.Lock()
	version = strings.Repeat("9", 65)
	mu.Unlock()
	if v, err := src.rabbitVersion(ctx); err != nil || v != "" {
		t.Errorf("rabbitVersion(too long) = %q, %v; want empty", v, err)
	}
	mu.Lock()
	version = "3.13.7"
	mu.Unlock()

	bad := *src.rabbit
	bad.password = "wrong-password"
	err := bad.ping(ctx)
	if err == nil || !strings.Contains(err.Error(), "认证失败或权限不足") {
		t.Fatalf("ping with wrong password error = %v", err)
	}
	if strings.Contains(err.Error(), "wrong-password") || strings.Contains(err.Error(), "raw-auth-failure-body") {
		t.Errorf("auth error leaks credentials/body: %v", err)
	}

	mu.Lock()
	seenCopy := append([]string(nil), seen...)
	mu.Unlock()
	for _, s := range seenCopy {
		if !strings.HasPrefix(s, "GET /api/overview") {
			t.Errorf("unexpected request recorded: %s", s)
		}
	}
}

func TestRabbitMockReadOnlyCommandsAndLimits(t *testing.T) {
	queues := make([]map[string]any, 0, 1200)
	for i := 0; i < 1200; i++ {
		vhost := "/"
		if i == 0 {
			vhost = "prod"
		}
		queues = append(queues, map[string]any{
			"name": fmt.Sprintf("q%04d", i), "vhost": vhost, "state": "running",
			"durable": i%2 == 0, "auto_delete": false, "consumers": 7,
			"messages_ready": 10, "messages_unacknowledged": 2, "messages": 12, "memory": 4096,
		})
	}

	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Method+" "+r.RequestURI)
		mu.Unlock()
		if r.Method != http.MethodGet {
			t.Errorf("read-only violation: %s %s", r.Method, r.RequestURI)
			http.Error(w, "read only", http.StatusMethodNotAllowed)
			return
		}
		if u, p, ok := r.BasicAuth(); !ok || u != "tester" || p != "secret-pass" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.RequestURI {
		case "/api/queues":
			rabbitWriteJSON(w, 200, queues)
		case "/api/queues/%2F":
			rabbitWriteJSON(w, 200, []map[string]any{rabbitQueueFixture("/", "orders")})
		case "/api/queues/%2F/orders":
			rabbitWriteJSON(w, 200, rabbitQueueFixture("/", "orders"))
		case "/api/queues/my%20vhost/my%20queue":
			rabbitWriteJSON(w, 200, rabbitQueueFixture("my vhost", "my queue"))
		case "/api/queues/dd%2Fagent%20vhost+1/dd%20agent%20q+1":
			rabbitWriteJSON(w, 200, rabbitQueueFixture("dd/agent vhost+1", "dd agent q+1"))
		case "/api/exchanges/%2F":
			rabbitWriteJSON(w, 200, []map[string]any{
				{"name": "amq.direct", "vhost": "/", "type": "direct", "durable": true, "auto_delete": false, "internal": false},
				{"name": "", "vhost": "/", "type": "direct", "durable": true, "auto_delete": false, "internal": false},
			})
		case "/api/bindings/%2F":
			rabbitWriteJSON(w, 200, []map[string]any{{
				"source": "amq.direct", "vhost": "/", "destination": "orders", "destination_type": "queue",
				"routing_key": "orders.key", "arguments": map[string]any{"x-match": "all"}, "properties_key": "ignored",
			}})
		case "/api/vhosts":
			rabbitWriteJSON(w, 200, []map[string]any{{"name": "/", "messages": 12, "messages_ready": 10, "messages_unacknowledged": 2, "tracing": false}})
		case "/api/nodes":
			rabbitWriteJSON(w, 200, []map[string]any{{
				"name": "rabbit@mock", "type": "disc", "running": true, "uptime": 123456, "mem_used": 2048, "disk_free": 4096,
				"processors": 8, "proc_used": 4, "proc_total": 8, "mem_alarm": true, "disk_free_alarm": false, "partitions": []string{"rabbit@mock2"},
			}})
		case "/api/policies/prod":
			rabbitWriteJSON(w, 200, []map[string]any{{
				"vhost": "prod", "name": "ha-all", "pattern": "^orders", "apply-to": "queues", "priority": 2,
				"definition": map[string]any{"max-length": 50},
			}})
		case "/api/users":
			rabbitWriteJSON(w, 200, []map[string]any{{
				"name": "ddadmin", "tags": []string{"administrator", "monitoring"}, "password_hash": "pbkdf2-secret-hash",
				"hashing_algorithm": "rabbit_password_hashing_sha256",
			}})
		case "/api/permissions":
			rabbitWriteJSON(w, 200, []map[string]any{
				{"user": "ddadmin", "vhost": "/", "configure": ".*", "write": ".*", "read": ".*"},
				{"user": "ddadmin", "vhost": "prod", "configure": ".*", "write": "^orders\\.", "read": ".*"},
			})
		case "/api/connections":
			rabbitWriteJSON(w, 200, []map[string]any{{
				"name": "127.0.0.1:40001 -> 127.0.0.1:5672", "vhost": "/", "user": "app", "state": "running", "channels": 2,
				"protocol": "AMQP 0-9-1", "host": "10.0.0.5", "port": 40001, "peer_host": "10.0.0.1", "peer_port": 50001,
				"timeout": 60, "frame_max": 131072, "password": "conn-secret-value",
			}})
		case "/api/channels":
			rabbitWriteJSON(w, 200, []map[string]any{{
				"name": "ch1", "vhost": "/", "user": "app", "number": 1, "state": "running", "consumer_count": 2,
				"prefetch_count": 10, "messages_unacknowledged": 0, "password": "channel-secret-value",
			}})
		case "/api/overview":
			rabbitWriteJSON(w, 200, map[string]any{
				"rabbitmq_version": "3.13.7", "cluster_name": "rabbit@mock-cluster", "node": "rabbit@mock",
				"object_totals": map[string]any{"connections": 2, "channels": 3, "queues": 1200, "consumers": 5, "exchanges": 6},
				"queue_totals":  map[string]any{},
				"message_stats": map[string]any{"publish": 42, "publish_details": map[string]any{"rate": 1.5}},
			})
		default:
			t.Errorf("unexpected mock RabbitMQ request: %s %s", r.Method, r.RequestURI)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	src := rabbitNewTestSource(t, srv.URL)

	hasSeen := func(want string) bool {
		mu.Lock()
		defer mu.Unlock()
		for _, s := range seen {
			if s == want {
				return true
			}
		}
		return false
	}

	// HELP
	help := rabbitMustRun(t, src, "HELP", 0)
	rabbitWantColumns(t, help, "命令", "说明")
	helpLines := make([]string, 0, len(help.Rows))
	for _, row := range help.Rows {
		helpLines = append(helpLines, fmt.Sprint(row[0])+" "+fmt.Sprint(row[1]))
	}
	helpText := strings.Join(helpLines, "\n")
	for _, want := range []string{
		"HELP", "LIST QUEUES [vhost]", "QUEUE <vhost>/<name>", "SHOW QUEUE <vhost> <name>",
		"LIST CONNECTIONS", "LIST CHANNELS", "LIST EXCHANGES [vhost]", "LIST BINDINGS [vhost]",
		"LIST VHOSTS", "LIST NODES", "LIST POLICIES [vhost]", "LIST USERS", "LIST PERMISSIONS [vhost]",
		"OVERVIEW", "ALARMS", "仅发送 GET",
	} {
		if !strings.Contains(helpText, want) {
			t.Errorf("HELP missing %q", want)
		}
	}

	// LIST QUEUES: default limit 200, explicit small limit, hard cap 1000.
	queueCols := []string{"name", "vhost", "state", "durable", "auto_delete", "consumers", "messages_ready", "messages_unacknowledged", "messages", "memory"}
	all := rabbitMustRun(t, src, "LIST QUEUES", 0)
	rabbitWantColumns(t, all, queueCols...)
	if len(all.Rows) != rabbitDefaultLimit || !all.Truncated {
		t.Fatalf("LIST QUEUES rows=%d truncated=%v, want %d/true", len(all.Rows), all.Truncated, rabbitDefaultLimit)
	}
	first := all.Rows[0]
	wantFirst := []any{"q0000", "prod", "running", true, false, int64(7), int64(10), int64(2), int64(12), int64(4096)}
	for i := range wantFirst {
		if first[i] != wantFirst[i] {
			t.Errorf("LIST QUEUES first row[%d] = %#v, want %#v", i, first[i], wantFirst[i])
		}
	}

	small := rabbitMustRun(t, src, "LIST QUEUES", 3)
	if len(small.Rows) != 3 || !small.Truncated {
		t.Fatalf("LIST QUEUES limit=3 rows=%d truncated=%v", len(small.Rows), small.Truncated)
	}
	for i, row := range small.Rows {
		if want := fmt.Sprintf("q%04d", i); row[0] != want {
			t.Errorf("limit=3 row[%d] name = %v, want %s", i, row[0], want)
		}
	}
	capped := rabbitMustRun(t, src, "LIST QUEUES", 5000)
	if len(capped.Rows) != rabbitMaxLimit || !capped.Truncated {
		t.Fatalf("LIST QUEUES limit=5000 rows=%d truncated=%v, want %d/true", len(capped.Rows), capped.Truncated, rabbitMaxLimit)
	}
	negative := rabbitMustRun(t, src, "LIST QUEUES", -9)
	if len(negative.Rows) != rabbitDefaultLimit || !negative.Truncated {
		t.Errorf("LIST QUEUES limit=-9 rows=%d truncated=%v, want default", len(negative.Rows), negative.Truncated)
	}

	// LIST QUEUES / must hit /api/queues/%2F (escaped default vhost).
	vh := rabbitMustRun(t, src, "LIST QUEUES /", 0)
	if len(vh.Rows) != 1 || vh.Rows[0][0] != "orders" || vh.Rows[0][1] != "/" {
		t.Errorf("LIST QUEUES / = %v", vh.Rows)
	}
	if !hasSeen("GET /api/queues/%2F") {
		t.Errorf("LIST QUEUES / did not request /api/queues/%%2F; seen=%v", seen)
	}

	// QUEUE details: default vhost, quoted names and special characters.
	queueColsDetail := append(append([]string{}, queueCols...), "type", "exclusive", "policy", "node", "arguments")
	detail := rabbitMustRun(t, src, "QUEUE /orders", 0)
	rabbitWantColumns(t, detail, queueColsDetail...)
	if len(detail.Rows) != 1 || detail.Truncated {
		t.Fatalf("QUEUE /orders rows=%d truncated=%v", len(detail.Rows), detail.Truncated)
	}
	wantDetail := []any{"orders", "/", "running", true, false, int64(3), int64(7), int64(1), int64(8), int64(1024), "classic", false, "ha", "rabbit@mock", `{"x-max-length":100}`}
	for i := range wantDetail {
		if detail.Rows[0][i] != wantDetail[i] {
			t.Errorf("QUEUE /orders row[%d] = %#v, want %#v", i, detail.Rows[0][i], wantDetail[i])
		}
	}
	if !hasSeen("GET /api/queues/%2F/orders") {
		t.Errorf("QUEUE /orders did not hit /api/queues/%%2F/orders")
	}

	quoted := rabbitMustRun(t, src, `SHOW QUEUE "my vhost" "my queue"`, 0)
	if len(quoted.Rows) != 1 || quoted.Rows[0][0] != "my queue" || quoted.Rows[0][1] != "my vhost" {
		t.Errorf("SHOW QUEUE quoted = %v", quoted.Rows)
	}
	if !hasSeen("GET /api/queues/my%20vhost/my%20queue") {
		t.Errorf("SHOW QUEUE quoted path not escaped as expected")
	}

	special := rabbitMustRun(t, src, `QUEUE "dd/agent vhost+1/dd agent q+1"`, 0)
	if len(special.Rows) != 1 || special.Rows[0][0] != "dd agent q+1" || special.Rows[0][1] != "dd/agent vhost+1" {
		t.Errorf("QUEUE special = %v", special.Rows)
	}
	if !hasSeen("GET /api/queues/dd%2Fagent%20vhost+1/dd%20agent%20q+1") {
		t.Errorf("QUEUE special path = %v, want escaped segments", seen)
	}

	// Connections and channels: credentials in the payload never surface.
	conns := rabbitMustRun(t, src, "LIST CONNECTIONS", 0)
	rabbitWantColumns(t, conns, "name", "vhost", "user", "state", "channels", "protocol", "host", "port", "peer_host", "peer_port", "timeout", "frame_max")
	if len(conns.Rows) != 1 {
		t.Fatalf("LIST CONNECTIONS rows=%d", len(conns.Rows))
	}
	connRow := conns.Rows[0]
	if connRow[0] != "127.0.0.1:40001 -> 127.0.0.1:5672" || connRow[3] != "running" || connRow[4] != int64(2) || connRow[7] != int64(40001) || connRow[11] != int64(131072) {
		t.Errorf("LIST CONNECTIONS row = %v", connRow)
	}
	chans := rabbitMustRun(t, src, "LIST CHANNELS", 0)
	rabbitWantColumns(t, chans, "name", "vhost", "user", "number", "connection_state", "state", "consumer_count", "prefetch_count", "messages_unacknowledged")
	if len(chans.Rows) != 1 {
		t.Fatalf("LIST CHANNELS rows=%d", len(chans.Rows))
	}
	chRow := chans.Rows[0]
	if chRow[0] != "ch1" || chRow[3] != int64(1) || chRow[4] != "running" || chRow[5] != "running" || chRow[6] != int64(2) || chRow[7] != int64(10) {
		t.Errorf("LIST CHANNELS row (connection_state fallback) = %v", chRow)
	}

	exs := rabbitMustRun(t, src, "LIST EXCHANGES /", 0)
	rabbitWantColumns(t, exs, "name", "vhost", "type", "durable", "auto_delete", "internal")
	if len(exs.Rows) != 2 || exs.Rows[0][0] != "amq.direct" || exs.Rows[0][2] != "direct" || exs.Rows[0][3] != true || exs.Rows[1][0] != "" {
		t.Errorf("LIST EXCHANGES / = %v", exs.Rows)
	}
	if !hasSeen("GET /api/exchanges/%2F") {
		t.Errorf("LIST EXCHANGES / did not hit /api/exchanges/%%2F")
	}

	binds := rabbitMustRun(t, src, "LIST BINDINGS /", 0)
	rabbitWantColumns(t, binds, "source", "vhost", "destination", "destination_type", "routing_key", "arguments")
	if len(binds.Rows) != 1 || binds.Rows[0][0] != "amq.direct" || binds.Rows[0][2] != "orders" || binds.Rows[0][3] != "queue" || binds.Rows[0][4] != "orders.key" || binds.Rows[0][5] != `{"x-match":"all"}` {
		t.Errorf("LIST BINDINGS / = %v", binds.Rows)
	}
	if !hasSeen("GET /api/bindings/%2F") {
		t.Errorf("LIST BINDINGS / did not hit /api/bindings/%%2F")
	}

	vhosts := rabbitMustRun(t, src, "LIST VHOSTS", 0)
	rabbitWantColumns(t, vhosts, "name", "messages", "messages_ready", "messages_unacknowledged", "tracing")
	if len(vhosts.Rows) != 1 || vhosts.Rows[0][0] != "/" || vhosts.Rows[0][1] != int64(12) || vhosts.Rows[0][4] != false {
		t.Errorf("LIST VHOSTS = %v", vhosts.Rows)
	}

	nodes := rabbitMustRun(t, src, "LIST NODES", 0)
	rabbitWantColumns(t, nodes, "name", "type", "running", "uptime", "mem_used", "disk_free", "processors", "proc_used", "proc_total")
	if len(nodes.Rows) != 1 || nodes.Rows[0][0] != "rabbit@mock" || nodes.Rows[0][2] != true || nodes.Rows[0][3] != int64(123456) || nodes.Rows[0][8] != int64(8) {
		t.Errorf("LIST NODES = %v", nodes.Rows)
	}

	policies := rabbitMustRun(t, src, "LIST POLICIES prod", 0)
	rabbitWantColumns(t, policies, "vhost", "name", "pattern", "apply_to", "priority", "definition")
	if len(policies.Rows) != 1 || policies.Rows[0][0] != "prod" || policies.Rows[0][1] != "ha-all" || policies.Rows[0][3] != "queues" || policies.Rows[0][4] != int64(2) || policies.Rows[0][5] != `{"max-length":50}` {
		t.Errorf("LIST POLICIES prod = %v", policies.Rows)
	}
	if !hasSeen("GET /api/policies/prod") {
		t.Errorf("LIST POLICIES prod did not hit /api/policies/prod")
	}

	users := rabbitMustRun(t, src, "LIST USERS", 0)
	rabbitWantColumns(t, users, "name", "tags", "administrator")
	if len(users.Rows) != 1 || users.Rows[0][0] != "ddadmin" || users.Rows[0][1] != "administrator,monitoring" || users.Rows[0][2] != true {
		t.Errorf("LIST USERS = %v", users.Rows)
	}

	perms := rabbitMustRun(t, src, "LIST PERMISSIONS /", 0)
	rabbitWantColumns(t, perms, "user", "vhost", "configure", "write", "read")
	if len(perms.Rows) != 1 || perms.Rows[0][0] != "ddadmin" || perms.Rows[0][1] != "/" || perms.Rows[0][2] != ".*" {
		t.Errorf("LIST PERMISSIONS / = %v", perms.Rows)
	}
	if !hasSeen("GET /api/permissions") {
		t.Errorf("LIST PERMISSIONS / did not hit /api/permissions")
	}
	allPerms := rabbitMustRun(t, src, "LIST PERMISSIONS", 0)
	rabbitWantColumns(t, allPerms, "user", "vhost", "configure", "write", "read")
	if len(allPerms.Rows) != 2 || allPerms.Rows[1][1] != "prod" {
		t.Errorf("LIST PERMISSIONS (all) = %v, want two rows including prod", allPerms.Rows)
	}

	// OVERVIEW falls back to summing /api/queues when queue_totals is empty.
	ov := rabbitMustRun(t, src, "OVERVIEW", 0)
	rabbitWantColumns(t, ov, "指标", "值")
	metrics := map[string]string{}
	for _, row := range ov.Rows {
		k, _ := row[0].(string)
		v, _ := row[1].(string)
		metrics[k] = v
	}
	for k, want := range map[string]string{
		"rabbitmq_version": "3.13.7", "cluster_name": "rabbit@mock-cluster", "node": "rabbit@mock",
		"connections": "2", "channels": "3", "queues": "1200", "consumers": "5", "exchanges": "6",
		"messages_ready": "12000", "messages_unacknowledged": "2400", "messages": "14400",
		"publish": "42", "publish_rate": "1.5",
	} {
		if metrics[k] != want {
			t.Errorf("OVERVIEW[%q] = %q, want %q", k, metrics[k], want)
		}
	}
	if _, ok := metrics["deliver_rate"]; ok {
		t.Errorf("OVERVIEW included deliver_rate although not returned by API: %v", metrics)
	}

	alarms := rabbitMustRun(t, src, "ALARMS", 0)
	rabbitWantColumns(t, alarms, "node", "alarm", "detail")
	if len(alarms.Rows) != 2 {
		t.Fatalf("ALARMS rows = %d (%v), want 2 (memory + partition)", len(alarms.Rows), alarms.Rows)
	}
	kinds := map[string]string{}
	for _, row := range alarms.Rows {
		k, _ := row[1].(string)
		kinds[k], _ = row[2].(string)
	}
	if !strings.Contains(kinds["memory"], "内存") || !strings.Contains(kinds["partition"], "rabbit@mock2") {
		t.Errorf("ALARMS kinds/details = %v", kinds)
	}

	// Nothing sensitive may appear in any result rendered above.
	allJSON := rabbitResultJSON(t, conns) + rabbitResultJSON(t, chans) + rabbitResultJSON(t, users)
	for _, leak := range []string{"conn-secret-value", "channel-secret-value", "secret-pass", "pbkdf2-secret-hash", "password_hash"} {
		if strings.Contains(allJSON, leak) {
			t.Errorf("command results leak %q", leak)
		}
	}

	// Every recorded request must be a GET; the "get messages" endpoint must
	// never be touched.
	mu.Lock()
	seenCopy := append([]string(nil), seen...)
	mu.Unlock()
	for _, s := range seenCopy {
		if !strings.HasPrefix(s, "GET ") {
			t.Errorf("non-GET request recorded: %s", s)
		}
		if strings.HasSuffix(strings.SplitN(s, " ", 2)[1], "/get") {
			t.Errorf("RabbitMQ get-messages endpoint must never be called: %s", s)
		}
	}
}

// --- mock: readable HTTP/transport errors ---------------------------------

func TestRabbitMockErrors(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		want    []string
		notLeak []string
	}{
		{"unauthorized", 401, "secret-debug-body password=hunter2", []string{"认证失败或权限不足", "HTTP 401"}, []string{"secret-debug-body", "hunter2"}},
		{"forbidden", 403, "secret-forbidden-body", []string{"认证失败或权限不足", "HTTP 403"}, []string{"secret-forbidden-body"}},
		{"not found", 404, "denied detail", []string{"不存在"}, []string{"denied detail"}},
		{"server error", 500, "stack trace internal", []string{"不可用", "HTTP 500"}, []string{"stack trace internal"}},
		{"bad gateway", 502, "gateway body", []string{"不可用", "HTTP 502"}, []string{"gateway body"}},
		{"empty", 200, "", []string{"空响应"}, nil},
		{"null", 200, " null ", []string{"空响应"}, nil},
		{"bad json", 200, "{not valid json", []string{"无法解析"}, []string{"not valid json"}},
		{"unexpected status", 418, "teapot body", []string{"HTTP 418"}, []string{"teapot body"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Errorf("unexpected method %s", r.Method)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			src := rabbitNewTestSource(t, srv.URL)
			_, err := rabbitRunCmd(t, src, "LIST QUEUES", 10)
			if err == nil {
				t.Fatalf("expected error for status %d", tc.status)
			}
			msg := err.Error()
			for _, want := range tc.want {
				if !strings.Contains(msg, want) {
					t.Errorf("error %q should contain %q", msg, want)
				}
			}
			for _, leak := range append(tc.notLeak, "tester", "secret-pass") {
				if strings.Contains(msg, leak) {
					t.Errorf("error %q leaks %q", msg, leak)
				}
			}
		})
	}

	t.Run("not found for queue detail", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "secret-body", http.StatusNotFound)
		}))
		defer srv.Close()
		src := rabbitNewTestSource(t, srv.URL)
		_, err := rabbitRunCmd(t, src, "QUEUE /missing", 10)
		if err == nil || !strings.Contains(err.Error(), "队列不存在") {
			t.Fatalf("missing queue error = %v", err)
		}
		if strings.Contains(err.Error(), "secret-body") {
			t.Errorf("error leaks response body: %v", err)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(500 * time.Millisecond):
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()
		src := rabbitNewTestSource(t, srv.URL)
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		err := src.rabbit.ping(ctx)
		if err == nil || !strings.Contains(err.Error(), "超时") {
			t.Fatalf("timeout ping error = %v", err)
		}
	})

	t.Run("unreachable", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		closedURL := srv.URL
		srv.Close()
		src := rabbitNewTestSource(t, closedURL)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		err := src.rabbit.ping(ctx)
		if err == nil || !strings.Contains(err.Error(), "不可达") {
			t.Fatalf("unreachable ping error = %v", err)
		}
	})

	t.Run("oversized response", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(bytes.Repeat([]byte(" "), rabbitBodyLimit+1))
		}))
		defer srv.Close()
		src := rabbitNewTestSource(t, srv.URL)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err := src.rabbit.ping(ctx)
		if err == nil || !strings.Contains(err.Error(), "超过 8 MiB") {
			t.Fatalf("oversized response error = %v", err)
		}
	})

	t.Run("hand built command rejected", func(t *testing.T) {
		src := rabbitNewTestSource(t, "http://127.0.0.1:1")
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		for _, cmd := range []rabbitCommand{
			{action: "list", kind: "DELETE"},
			{action: "list", kind: "QUEUES", vhost: "bad\x00vhost"},
			{action: "queue", vhost: "/", name: ".."},
			{action: "write", kind: "QUEUES"},
		} {
			_, err := src.rabbitExec(ctx, cmd, 10)
			if err == nil || !strings.HasPrefix(err.Error(), "RabbitMQ 仅支持只读管理命令") {
				t.Errorf("hand-built command %+v error = %v, want read-only rejection", cmd, err)
			}
		}
	})

	t.Run("vhost slash and dots cannot traverse the path", func(t *testing.T) {
		var gotPath string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.EscapedPath()
			rabbitWriteJSON(w, 200, []map[string]any{})
		}))
		defer srv.Close()
		src := rabbitNewTestSource(t, srv.URL)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := src.rabbitExec(ctx, rabbitCommand{action: "list", kind: "QUEUES", vhost: "../x"}, 10); err != nil {
			t.Fatalf("list queues with encoded vhost: %v", err)
		}
		if gotPath != "/api/queues/..%2Fx" {
			t.Errorf("request path = %q, want single escaped segment /api/queues/..%%2Fx", gotPath)
		}
	})
}

// --- mock: schema ----------------------------------------------------------

func TestRabbitMockSchema(t *testing.T) {
	t.Run("queue tables sorted by vhost then name", func(t *testing.T) {
		d := rabbitMockData{queues: []map[string]any{
			{"name": "z", "vhost": "prod"},
			{"name": "b", "vhost": "/"},
			{"name": "a", "vhost": "prod"},
			{"name": "a", "vhost": "/"},
		}}
		srv := rabbitMockDataServer(t, d)
		src := rabbitNewTestSource(t, srv.URL)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		tables, err := src.rabbitSchema(ctx)
		if err != nil {
			t.Fatalf("rabbitSchema: %v", err)
		}
		want := [][2]string{{"/", "a"}, {"/", "b"}, {"prod", "a"}, {"prod", "z"}}
		if len(tables) != len(want) {
			t.Fatalf("rabbitSchema returned %d tables, want %d", len(tables), len(want))
		}
		for i, w := range want {
			tb := tables[i]
			if tb.Namespace != w[0] || tb.Name != w[1] {
				t.Errorf("table[%d] = %s/%s, want %s/%s", i, tb.Namespace, tb.Name, w[0], w[1])
			}
			if tb.Engine != "queue" || tb.View || tb.Fields == nil || len(tb.Fields) != 0 {
				t.Errorf("table[%d] shape = %+v, want engine=queue view=false fields=[]", i, tb)
			}
		}
	})

	t.Run("more than 5000 queues rejected", func(t *testing.T) {
		many := make([]map[string]any, 0, rabbitMaxQueues+1)
		for i := 0; i < rabbitMaxQueues+1; i++ {
			many = append(many, map[string]any{"name": fmt.Sprintf("q%05d", i), "vhost": "/"})
		}
		srv := rabbitMockDataServer(t, rabbitMockData{queues: many})
		src := rabbitNewTestSource(t, srv.URL)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := src.rabbitSchema(ctx)
		if err == nil || !strings.Contains(err.Error(), "5000") || !strings.Contains(err.Error(), "上限") {
			t.Fatalf("rabbitSchema over 5000 error = %v", err)
		}
		if !strings.Contains(err.Error(), "LIST QUEUES <vhost>") || strings.Contains(err.Error(), "为连接指定") {
			t.Fatalf("rabbitSchema should suggest a scoped workbench command: %v", err)
		}
	})

	t.Run("unauthorized surfaces readable error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "unauthorized raw body", http.StatusUnauthorized)
		}))
		defer srv.Close()
		src := rabbitNewTestSource(t, srv.URL)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := src.rabbitSchema(ctx)
		if err == nil || !strings.Contains(err.Error(), "认证失败") || strings.Contains(err.Error(), "raw body") {
			t.Fatalf("rabbitSchema unauthorized error = %v", err)
		}
	})
}

// --- mock: live sample -----------------------------------------------------

type rabbitMockData struct {
	overview    map[string]any
	queues      []map[string]any
	connections []map[string]any
	nodes       []map[string]any
	exchanges   []map[string]any
	channels    []map[string]any
	vhosts      []map[string]any
	fail        map[string]int
}

func rabbitMockDataServer(t *testing.T, d rabbitMockData) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("RabbitMQ mock received non-GET request %s %s", r.Method, r.RequestURI)
			http.Error(w, "read only", http.StatusMethodNotAllowed)
			return
		}
		if code, ok := d.fail[r.RequestURI]; ok {
			http.Error(w, "mock failure", code)
			return
		}
		switch r.RequestURI {
		case "/api/overview":
			if d.overview == nil {
				http.Error(w, "mock failure", http.StatusInternalServerError)
				return
			}
			rabbitWriteJSON(w, 200, d.overview)
		case "/api/queues":
			rabbitWriteJSON(w, 200, rabbitListOrEmpty(d.queues))
		case "/api/connections":
			rabbitWriteJSON(w, 200, rabbitListOrEmpty(d.connections))
		case "/api/nodes":
			rabbitWriteJSON(w, 200, rabbitListOrEmpty(d.nodes))
		case "/api/exchanges":
			rabbitWriteJSON(w, 200, rabbitListOrEmpty(d.exchanges))
		case "/api/channels":
			rabbitWriteJSON(w, 200, rabbitListOrEmpty(d.channels))
		case "/api/vhosts":
			rabbitWriteJSON(w, 200, rabbitListOrEmpty(d.vhosts))
		default:
			t.Errorf("unexpected RabbitMQ mock request: %s %s", r.Method, r.RequestURI)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestRabbitBackgroundSamplesSkipClientDetails(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mode         sampleMode
		failOverview bool
	}{
		{"summary", sampleSummary, false},
		{"history", sampleHistory, false},
		{"degraded", sampleSummary, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/api/overview":
					if tc.failOverview {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					rabbitWriteJSON(w, 200, map[string]any{
						"object_totals": map[string]any{"connections": 42, "channels": 7, "queues": 1, "consumers": 2, "exchanges": 3},
						"queue_totals":  map[string]any{"messages": 19, "messages_ready": 14, "messages_unacknowledged": 5},
					})
				case "/api/nodes":
					rabbitWriteJSON(w, 200, []map[string]any{{"name": "node", "running": true, "mem_alarm": true, "disk_free_alarm": false, "partitions": []string{}}})
				default:
					t.Errorf("后台采样意外请求了明细接口 %s", req.URL.Path)
					http.NotFound(w, req)
				}
			}))
			defer srv.Close()
			src := rabbitNewTestSource(t, srv.URL)
			r := newLiveSnapshot()
			r.mode = tc.mode
			sampleRabbit(t.Context(), src, &r)
			if len(r.Sessions) != 0 || r.Values["alarms"] != 1 {
				t.Fatal("后台采样需要保留节点告警并省略会话")
			}
			if tc.failOverview {
				if _, ok := r.Values["connections"]; ok || r.Issues["metrics"] == "" {
					t.Fatal("概览失败时不得发布无效连接计数")
				}
			} else if r.Values["connections"] != 42 || r.Values["channels"] != 7 || r.Values["messagesReady"] != 14 {
				t.Fatal("后台采样应保留概览中的连接、通道、队列计数")
			}
		})
	}
}

func TestRabbitMockSample(t *testing.T) {
	t.Run("overview totals and sessions", func(t *testing.T) {
		d := rabbitMockData{
			overview: map[string]any{
				"rabbitmq_version": "3.13.7", "cluster_name": "rabbit@mock", "node": "rabbit@mock",
				"object_totals": map[string]any{"connections": 2, "channels": 3, "queues": 1, "consumers": 4, "exchanges": 5},
				"queue_totals":  map[string]any{"messages": 107, "messages_ready": 100, "messages_unacknowledged": 7},
				"message_stats": map[string]any{"publish": 10, "publish_details": map[string]any{"rate": 0.5}, "deliver": 20, "deliver_details": map[string]any{"rate": 0.25}},
			},
			// Different values from queue_totals: queue_totals must win.
			queues: []map[string]any{{"name": "q1", "vhost": "/", "consumers": 99, "messages_ready": 3, "messages_unacknowledged": 1, "messages": 4}},
			connections: []map[string]any{
				{"name": "conn-1", "vhost": "/", "user": "app", "state": "running", "channels": 2, "protocol": "AMQP 0-9-1", "host": "10.0.0.5", "port": 40001, "peer_host": "10.0.0.1", "peer_port": 50001, "timeout": 60, "frame_max": 131072, "password": "hidden-pass"},
				{"name": "conn-2", "vhost": "prod", "user": "svc", "state": "flow", "host": "", "peer_host": "10.0.0.2", "port": 40002},
			},
			nodes: []map[string]any{
				{"name": "rabbit@mock", "running": true, "uptime": 123456, "mem_alarm": false, "disk_free_alarm": false, "partitions": []string{}},
				{"name": "rabbit@mock2", "running": true, "uptime": 0, "mem_alarm": true, "disk_free_alarm": true, "partitions": []string{"rabbit@mock3"}},
			},
		}
		srv := rabbitMockDataServer(t, d)
		src := rabbitNewTestSource(t, srv.URL)
		r := newLiveSnapshot()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		sampleRabbit(ctx, src, &r)

		want := map[string]float64{
			"connections": 2, "channels": 3, "queues": 1, "consumers": 4, "exchanges": 5,
			"messagesReady": 100, "messagesUnacknowledged": 7, "messages": 107,
			"alarms": 3, "messageRate": 0.5,
		}
		for key, w := range want {
			got, ok := r.Values[key]
			if !ok {
				t.Errorf("Values[%q] missing (values=%v)", key, r.Values)
				continue
			}
			if got != w {
				t.Errorf("Values[%q] = %v, want %v", key, got, w)
			}
		}
		for key, v := range r.Values {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				t.Errorf("Values[%q] = %v is not finite", key, v)
			}
		}
		if r.Epoch != "rabbit@mock" {
			t.Errorf("Epoch = %q, want rabbit@mock", r.Epoch)
		}
		if r.Uptime != 123456 {
			t.Errorf("Uptime = %d, want 123456", r.Uptime)
		}
		if r.Counters["messageRate"] != 10 {
			t.Errorf("Counters[messageRate] = %d, want 10", r.Counters["messageRate"])
		}
		if len(r.Sessions) != 2 {
			t.Fatalf("Sessions = %d, want 2", len(r.Sessions))
		}
		s0 := r.Sessions[0]
		if s0.ID != "conn-1" || s0.State != "running" || s0.Wait != "//app" || s0.Seconds != 0 || s0.SQL != "app@10.0.0.5:40001" {
			t.Errorf("Sessions[0] = %+v", s0)
		}
		s1 := r.Sessions[1]
		if s1.ID != "conn-2" || s1.State != "flow" || s1.Wait != "prod/svc" || s1.SQL != "svc@10.0.0.2:40002" {
			t.Errorf("Sessions[1] = %+v", s1)
		}
		if len(r.Slow) != 0 {
			t.Errorf("Slow should stay empty, got %d", len(r.Slow))
		}
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal live snapshot: %v", err)
		}
		if strings.Contains(string(raw), "hidden-pass") {
			t.Errorf("live snapshot leaks connection secret")
		}
	})

	t.Run("overview failure falls back to list endpoints", func(t *testing.T) {
		d := rabbitMockData{
			overview: nil, // /api/overview returns 500
			queues: []map[string]any{
				{"name": "q1", "vhost": "/", "consumers": 2, "messages_ready": 3, "messages_unacknowledged": 1, "messages": 4},
				{"name": "q2", "vhost": "prod", "consumers": 1, "messages_ready": 10, "messages_unacknowledged": 0, "messages": 10},
			},
			exchanges:   []map[string]any{{"name": "e1"}, {"name": "e2"}, {"name": "e3"}},
			channels:    []map[string]any{{"name": "c1"}, {"name": "c2"}},
			connections: []map[string]any{{"name": "conn-9", "vhost": "/", "user": "app", "state": "running", "host": "10.0.0.9", "port": 1234}},
			nodes:       []map[string]any{{"name": "rabbit@mock", "running": true, "uptime": 5000, "mem_alarm": false, "disk_free_alarm": false, "partitions": []string{}}},
		}
		srv := rabbitMockDataServer(t, d)
		src := rabbitNewTestSource(t, srv.URL)
		r := newLiveSnapshot()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		sampleRabbit(ctx, src, &r)

		want := map[string]float64{"connections": 1, "channels": 2, "queues": 2, "consumers": 3, "exchanges": 3, "messagesReady": 13, "messagesUnacknowledged": 1, "messages": 14, "alarms": 0}
		for key, w := range want {
			got, ok := r.Values[key]
			if !ok || got != w {
				t.Errorf("Values[%q] = %v (present=%v), want %v", key, got, ok, w)
			}
		}
		if _, ok := r.Values["messageRate"]; ok {
			t.Errorf("messageRate should be absent when overview failed: %v", r.Values["messageRate"])
		}
		if r.Epoch != "" {
			t.Errorf("Epoch = %q, want empty when overview failed", r.Epoch)
		}
		if r.Uptime != 5000 {
			t.Errorf("Uptime = %d, want 5000", r.Uptime)
		}
		if len(r.Sessions) != 1 || r.Sessions[0].ID != "conn-9" || r.Sessions[0].SQL != "app@10.0.0.9:1234" {
			t.Errorf("Sessions = %+v, want conn-9 / app@10.0.0.9:1234", r.Sessions)
		}
	})

	t.Run("partial failure degrades gracefully", func(t *testing.T) {
		d := rabbitMockData{
			overview: map[string]any{
				"rabbitmq_version": "3.13.7", "cluster_name": "rabbit@mock",
				"object_totals": map[string]any{"connections": 7, "channels": 8, "queues": 9, "consumers": 10, "exchanges": 11},
				"queue_totals":  map[string]any{},
			},
			fail:        map[string]int{"/api/queues": 500, "/api/channels": 500},
			connections: []map[string]any{{"name": "conn-1", "vhost": "/", "user": "app", "state": "running", "host": "h", "port": 1}},
			nodes:       []map[string]any{},
		}
		srv := rabbitMockDataServer(t, d)
		src := rabbitNewTestSource(t, srv.URL)
		r := newLiveSnapshot()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		sampleRabbit(ctx, src, &r)

		for key, w := range map[string]float64{"connections": 7, "channels": 8, "queues": 9, "consumers": 10, "exchanges": 11} {
			if got, ok := r.Values[key]; !ok || got != w {
				t.Errorf("Values[%q] = %v (present=%v), want %v", key, got, ok, w)
			}
		}
		for _, key := range []string{"messagesReady", "messagesUnacknowledged", "messages", "alarms"} {
			if v, ok := r.Values[key]; ok {
				t.Errorf("incomplete sample published Values[%q] = %v", key, v)
			}
		}
		if len(r.Sessions) != 1 {
			t.Errorf("Sessions = %+v, want one session from /api/connections", r.Sessions)
		}
	})

	t.Run("all endpoints failing does not panic", func(t *testing.T) {
		fail := map[string]int{}
		for _, p := range []string{"/api/overview", "/api/queues", "/api/exchanges", "/api/channels", "/api/connections", "/api/nodes"} {
			fail[p] = 500
		}
		srv := rabbitMockDataServer(t, rabbitMockData{fail: fail})
		src := rabbitNewTestSource(t, srv.URL)
		r := newLiveSnapshot()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		sampleRabbit(ctx, src, &r)
		if len(r.Values) != 0 {
			t.Errorf("Values = %v, want empty when everything fails", r.Values)
		}
		if len(r.Sessions) != 0 {
			t.Errorf("Sessions = %+v, want empty", r.Sessions)
		}
	})
}

func TestRabbitIncompleteCounters(t *testing.T) {
	for _, tc := range []struct {
		name     string
		overview map[string]any
		queues   []map[string]any
		fail     map[string]int
		want     map[string]float64
		missing  []string
	}{
		{
			name: "partial overview with forbidden fallback",
			overview: map[string]any{
				"object_totals": map[string]any{"connections": nil, "channels": 0, "queues": -1, "consumers": "0"},
				"queue_totals":  map[string]any{"messages_ready": 7, "messages_unacknowledged": -1},
			},
			fail:    map[string]int{"/api/queues": http.StatusForbidden},
			want:    map[string]float64{"channels": 0, "messagesReady": 7},
			missing: []string{"connections", "queues", "consumers", "messagesUnacknowledged", "messages"},
		},
		{
			name:     "incomplete queue field and overflow invalidate only their sums",
			overview: map[string]any{"object_totals": map[string]any{"queues": 2}},
			queues: []map[string]any{
				{"vhost": "a", "name": "q", "messages_ready": math.MaxInt64, "messages_unacknowledged": 0, "consumers": 1},
				{"vhost": "b", "name": "q", "messages_ready": 1, "messages_unacknowledged": 2},
			},
			want:    map[string]float64{"queues": 2, "messagesUnacknowledged": 2},
			missing: []string{"messagesReady", "messages", "consumers"},
		},
		{
			name:     "partial queue list",
			overview: map[string]any{"object_totals": map[string]any{"queues": 2}, "queue_totals": map[string]any{"messages_ready": 15}},
			queues:   []map[string]any{{"vhost": "a", "name": "q", "messages_ready": 0, "messages_unacknowledged": 0}},
			want:     map[string]float64{"queues": 2, "messagesReady": 15},
			missing:  []string{"messagesUnacknowledged", "messages"},
		},
		{
			name:     "explicit empty cluster",
			overview: map[string]any{"object_totals": map[string]any{"queues": 0, "connections": 0}},
			want:     map[string]float64{"connections": 0, "queues": 0, "messagesReady": 0, "messagesUnacknowledged": 0, "messages": 0},
		},
		{
			name:     "unknown scope is not an empty cluster",
			overview: map[string]any{},
			missing:  []string{"connections", "queues", "messagesReady", "messagesUnacknowledged", "messages"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := rabbitMockDataServer(t, rabbitMockData{overview: tc.overview, queues: tc.queues, fail: tc.fail})
			src := rabbitNewTestSource(t, srv.URL)
			r := newLiveSnapshot()
			r.mode = sampleSummary
			sampleRabbit(t.Context(), src, &r)
			for key, want := range tc.want {
				if v, ok := r.Values[key]; !ok || v != want {
					t.Errorf("missing or wrong %s in %v", key, r.Values)
				}
			}
			for _, key := range tc.missing {
				if _, ok := r.Values[key]; ok || r.Issues[key] == "" {
					t.Errorf("%s should be missing with an issue, got values %v issues %v", key, r.Values, r.Issues)
				}
			}
		})
	}
}

func TestRabbitAlertsNeedObservedRecovery(t *testing.T) {
	sample := func(step int, d rabbitMockData) liveSnapshot {
		srv := rabbitMockDataServer(t, d)
		src := rabbitNewTestSource(t, srv.URL)
		r := src.collectLive(t.Context(), sampleSummary)
		r.At = time.Unix(int64(step*10), 0)
		return r
	}
	healthy := map[string]any{"name": "node-a", "running": true, "mem_alarm": false, "disk_free_alarm": false, "partitions": []string{}}
	firing := sample(1, rabbitMockData{
		overview: map[string]any{
			"object_totals": map[string]any{"connections": 2, "queues": 2},
			"queue_totals":  map[string]any{"messages_ready": 2, "messages_unacknowledged": 2, "messages": 4},
		},
		nodes: []map[string]any{{"name": "node-a", "running": true, "mem_alarm": true, "disk_free_alarm": false, "partitions": []string{}}},
	})
	partial := sample(2, rabbitMockData{
		overview: map[string]any{},
		nodes:    []map[string]any{healthy, {"name": "node-b", "running": true, "disk_free_alarm": false, "partitions": []string{}}},
	})
	denied := sample(3, rabbitMockData{
		overview: map[string]any{},
		fail:     map[string]int{"/api/queues": http.StatusForbidden, "/api/nodes": http.StatusForbidden},
	})
	recovered := sample(4, rabbitMockData{
		overview: map[string]any{
			"object_totals": map[string]any{"connections": 0, "queues": 0},
			"queue_totals":  map[string]any{"messages_ready": 0, "messages_unacknowledged": 0, "messages": 0},
		},
		nodes: []map[string]any{healthy},
	})
	for _, key := range []string{"connections", "queues", "messagesReady", "messagesUnacknowledged", "alarms"} {
		rule := alertRule{Kind: "rabbitmq", alertConfig: alertConfig{Metric: key, Op: ">=", Threshold: 1, Notify: true, Recovery: true}}
		var run alertRuntime
		if e := rule.evaluate(&run, firing); e == nil || e.Action != "firing" {
			t.Fatalf("%s did not fire", key)
		}
		for _, s := range []liveSnapshot{partial, denied} {
			if e := rule.evaluate(&run, s); e != nil || run.Fired == nil || run.Missing == "" {
				t.Fatalf("%s recovered on incomplete response", key)
			}
		}
		if e := rule.evaluate(&run, recovered); e == nil || e.Action != "recovered" || e.Delivery != "pending" {
			t.Fatalf("%s failed to recover on valid zero", key)
		}
	}
}

func TestRabbitPartialInspectionAndConsole(t *testing.T) {
	src := rabbitNewTestSource(t, rabbitMockDataServer(t, rabbitMockData{
		overview: map[string]any{"object_totals": map[string]any{"queues": 1}},
		nodes:    []map[string]any{{"name": "node-a", "running": true, "disk_free_alarm": false}},
		queues:   []map[string]any{{"vhost": "/", "name": "q", "messages_ready": 2}},
	}).URL)
	var rep inspectionReport
	rep.inspectRabbit(t.Context(), src)
	for _, item := range rep.Items {
		switch item.Name {
		case "资源告警", "消息积压", "连接数":
			if item.Status != "unavailable" {
				t.Errorf("%s expected unavailable, got %s", item.Name, item.Status)
			}
		case "队列数量":
			if item.Status != "info" || item.Value != "1" || strings.Contains(item.Note, "没有消费者") {
				t.Errorf("unknown consumer count produced warning: %+v", item)
			}
		}
	}
	if _, err := rabbitRunCmd(t, src, "ALARMS", 0); err == nil {
		t.Error("incomplete node status appeared healthy")
	}
	rows := rabbitMustRun(t, src, "LIST QUEUES", 0).Rows
	if len(rows) != 1 || rows[0][5] != nil || rows[0][6] != int64(2) || rows[0][7] != nil {
		t.Fatalf("missing queue counters not preserved: %v", rows)
	}
	for _, row := range rabbitMustRun(t, src, "OVERVIEW", 0).Rows {
		if row[0] == "connections" && row[1] != "unavailable" {
			t.Fatalf("missing connection count reported as %v", row[1])
		}
	}
}

// --- mock: inspection ------------------------------------------------------

func TestRabbitMockInspect(t *testing.T) {
	itemByName := func(t *testing.T, rep inspectionReport, name string) inspectionItem {
		t.Helper()
		for _, it := range rep.Items {
			if it.Name == name {
				return it
			}
		}
		t.Fatalf("inspection report missing item %q (items=%v)", name, rep.Items)
		return inspectionItem{}
	}
	allNames := []string{"节点运行状态", "资源告警", "队列数量", "连接数", "消息积压", "vhost 数量"}

	runInspect := func(t *testing.T, d rabbitMockData) inspectionReport {
		t.Helper()
		srv := rabbitMockDataServer(t, d)
		src := rabbitNewTestSource(t, srv.URL)
		var rep inspectionReport
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		rep.inspectRabbit(ctx, src)
		if len(rep.Items) != len(allNames) {
			t.Fatalf("inspectRabbit items = %d (%v), want %d", len(rep.Items), rep.Items, len(allNames))
		}
		for i, name := range allNames {
			if rep.Items[i].Name != name {
				t.Errorf("items[%d].Name = %q, want %q", i, rep.Items[i].Name, name)
			}
		}
		return rep
	}

	t.Run("healthy cluster", func(t *testing.T) {
		rep := runInspect(t, rabbitMockData{
			overview: map[string]any{
				"rabbitmq_version": "3.13.7",
				"object_totals":    map[string]any{"connections": 1, "channels": 2, "queues": 2, "consumers": 3, "exchanges": 4},
				"queue_totals":     map[string]any{},
			},
			queues: []map[string]any{
				{"name": "q1", "vhost": "/", "messages_ready": 80, "messages_unacknowledged": 20, "messages": 100},
				{"name": "q2", "vhost": "prod", "messages_ready": 20, "messages_unacknowledged": 0, "messages": 30},
			},
			nodes: []map[string]any{
				{"name": "rabbit@mock", "running": true, "uptime": 1000, "mem_alarm": false, "disk_free_alarm": false, "partitions": []string{}},
				{"name": "rabbit@mock2", "running": true, "uptime": 2000, "mem_alarm": false, "disk_free_alarm": false, "partitions": []string{}},
			},
			vhosts: []map[string]any{{"name": "/"}, {"name": "prod"}},
		})
		checks := []struct{ name, status, value string }{
			{"节点运行状态", "ok", "2/2"},
			{"资源告警", "ok", "0"},
			{"队列数量", "info", "2"},
			{"连接数", "info", "1"},
			{"消息积压", "ok", "120"},
			{"vhost 数量", "info", "2"},
		}
		for _, want := range checks {
			it := itemByName(t, rep, want.name)
			if it.Status != want.status || it.Value != want.value {
				t.Errorf("%s = status %q value %q, want %q/%q (note=%s)", want.name, it.Status, it.Value, want.status, want.value, it.Note)
			}
		}
		backlog := itemByName(t, rep, "消息积压")
		if !strings.Contains(backlog.Note, "10000") || !strings.Contains(backlog.Note, "100000") || !strings.Contains(backlog.Note, "130") {
			t.Errorf("消息积压 note should mention thresholds and total messages: %s", backlog.Note)
		}
		raw, _ := json.Marshal(rep)
		if strings.Contains(string(raw), "secret-pass") || strings.Contains(string(raw), "ddpass") {
			t.Errorf("inspection report leaks credentials: %s", raw)
		}
	})

	t.Run("warning threshold inclusive", func(t *testing.T) {
		rep := runInspect(t, rabbitMockData{
			overview: map[string]any{"object_totals": map[string]any{"queues": 1, "consumers": 1, "connections": 0, "channels": 0, "exchanges": 1}, "queue_totals": map[string]any{}},
			queues:   []map[string]any{{"name": "q", "vhost": "/", "messages_ready": 10000, "messages_unacknowledged": 0, "messages": 10000}},
			nodes:    []map[string]any{{"name": "rabbit@mock", "running": true}},
			vhosts:   []map[string]any{{"name": "/"}},
		})
		it := itemByName(t, rep, "消息积压")
		if it.Status != "warning" || it.Value != "10000" {
			t.Errorf("backlog at 10000 = %q/%q, want warning/10000", it.Status, it.Value)
		}
		// Consuming queue count (1) with consumers present should stay info.
		if q := itemByName(t, rep, "队列数量"); q.Status != "info" {
			t.Errorf("队列数量 status = %q, want info when consumers > 0", q.Status)
		}
	})

	t.Run("critical threshold inclusive", func(t *testing.T) {
		rep := runInspect(t, rabbitMockData{
			overview: map[string]any{"object_totals": map[string]any{"queues": 1, "consumers": 1, "connections": 0, "channels": 0, "exchanges": 1}, "queue_totals": map[string]any{}},
			queues:   []map[string]any{{"name": "q", "vhost": "/", "messages_ready": 60000, "messages_unacknowledged": 40000, "messages": 100000}},
			nodes:    []map[string]any{{"name": "rabbit@mock", "running": true}},
			vhosts:   []map[string]any{{"name": "/"}},
		})
		it := itemByName(t, rep, "消息积压")
		if it.Status != "critical" || it.Value != "100000" {
			t.Errorf("backlog at 100000 = %q/%q, want critical/100000", it.Status, it.Value)
		}
	})

	t.Run("alarms and queues without consumers", func(t *testing.T) {
		rep := runInspect(t, rabbitMockData{
			overview: map[string]any{"object_totals": map[string]any{"queues": 3, "consumers": 0, "connections": 0, "channels": 0, "exchanges": 1}, "queue_totals": map[string]any{}},
			queues:   []map[string]any{},
			nodes:    []map[string]any{{"name": "rabbit@mock", "running": true, "mem_alarm": true, "disk_free_alarm": false, "partitions": []string{"rabbit@other"}}},
			vhosts:   []map[string]any{{"name": "/"}},
		})
		if it := itemByName(t, rep, "资源告警"); it.Status != "critical" || it.Value != "2" {
			t.Errorf("资源告警 = %q/%q, want critical/2", it.Status, it.Value)
		}
		if it := itemByName(t, rep, "节点运行状态"); it.Status != "ok" || it.Value != "1/1" {
			t.Errorf("节点运行状态 = %q/%q, want ok/1/1", it.Status, it.Value)
		}
		if it := itemByName(t, rep, "队列数量"); it.Status != "warning" {
			t.Errorf("队列数量 status = %q, want warning when consumers == 0 and queues > 0", it.Status)
		}
		if it := itemByName(t, rep, "消息积压"); it.Status != "unavailable" {
			t.Errorf("queue list missing all three queues must not report backlog as zero: %+v", it)
		}
	})

	t.Run("all endpoints unavailable", func(t *testing.T) {
		fail := map[string]int{}
		for _, p := range []string{"/api/nodes", "/api/overview", "/api/queues", "/api/vhosts"} {
			fail[p] = 500
		}
		rep := runInspect(t, rabbitMockData{fail: fail})
		for _, it := range rep.Items {
			if it.Status != "unavailable" || it.Value != "未取得" {
				t.Errorf("%s = %q/%q, want unavailable/未取得", it.Name, it.Status, it.Value)
			}
		}
	})
}

// --- integration: live RabbitMQ Management API ------------------------------
//
// Enabled when DATADECK_TEST_RABBITMQ_URL is reachable (defaults target the
// local dd-rabbit-test container: http://127.0.0.1:15672, ddadmin/ddpass).
// Setup creates a throwaway vhost, queue and policy through the Management
// API; cleanup removes them again. The adapter itself only ever sends GET.

type rabbitITAdmin struct {
	base   string
	user   string
	pass   string
	client *http.Client
}

func (c *rabbitITAdmin) doRaw(method, path string, body any) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, reader)
	if err != nil {
		return 0, nil, err
	}
	req.SetBasicAuth(c.user, c.pass)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

func (c *rabbitITAdmin) do(t *testing.T, method, path string, body any) (int, []byte) {
	t.Helper()
	code, data, err := c.doRaw(method, path, body)
	if err != nil {
		t.Fatalf("RabbitMQ 集成测试准备请求 %s %s 失败: %v", method, path, err)
	}
	return code, data
}

func rabbitITExpect(t *testing.T, what string, code int, body []byte, allowed ...int) {
	t.Helper()
	for _, a := range allowed {
		if code == a {
			return
		}
	}
	t.Fatalf("%s: unexpected HTTP %d body=%s", what, code, strings.TrimSpace(string(body)))
}

func TestRabbitIntegration(t *testing.T) {
	rawURL := os.Getenv("DATADECK_TEST_RABBITMQ_URL")
	if rawURL == "" {
		t.Skip("请指定 DATADECK_TEST_RABBITMQ_URL 启用隔离实例测试")
	}
	user := os.Getenv("DATADECK_TEST_RABBITMQ_USER")
	if user == "" {
		user = "ddadmin"
	}
	pass := os.Getenv("DATADECK_TEST_RABBITMQ_PASS")
	if pass == "" {
		pass = "ddpass"
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		t.Fatal("DATADECK_TEST_RABBITMQ_URL 不是有效的 http(s) URL")
	}
	port := 15672
	if u.Scheme == "https" {
		port = 15671
	}
	if p := u.Port(); p != "" {
		port, err = strconv.Atoi(p)
		if err != nil {
			t.Fatal("DATADECK_TEST_RABBITMQ_URL 端口无效")
		}
	}
	cfg := config{Kind: "rabbitmq", Name: "dd-rabbit-test", Host: u.Hostname(), Port: port, User: user, Password: pass, Database: "/", TLS: u.Scheme == "https"}
	if err := cfg.normalize(); err != nil {
		t.Fatalf("normalize integration config: %v", err)
	}
	conn, err := newRabbitConn(cfg)
	if err != nil {
		t.Fatalf("newRabbitConn: %v", err)
	}
	defer conn.close()

	pingCtx, pingCancel := context.WithTimeout(context.Background(), 6*time.Second)
	pingErr := conn.ping(pingCtx)
	pingCancel()
	if pingErr != nil {
		t.Fatalf("RabbitMQ 管理接口探测失败: %v", pingErr)
	}

	admin := &rabbitITAdmin{base: u.Scheme + "://" + u.Host, user: user, pass: pass, client: &http.Client{Timeout: 15 * time.Second}}
	suffix := fmt.Sprintf("%d%d", os.Getpid(), time.Now().UnixNano()%1000000)
	vhost := "dd/agent vhost " + suffix + "+1"
	queue := "dd agent q+" + suffix
	policyName := "dd_agent_policy_" + suffix
	escapedVHost := url.PathEscape(vhost)
	escapedQueue := url.PathEscape(queue)

	code, body := admin.do(t, http.MethodPut, "/api/vhosts/"+escapedVHost, nil)
	rabbitITExpect(t, "create vhost", code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		code, body, err := admin.doRaw(http.MethodDelete, "/api/vhosts/"+escapedVHost, nil)
		if err != nil || (code != http.StatusNoContent && code != http.StatusNotFound) {
			t.Logf("cleanup vhost %q: HTTP %d err=%v body=%s", vhost, code, err, strings.TrimSpace(string(body)))
		}
	})

	code, body = admin.do(t, http.MethodPut, "/api/permissions/"+escapedVHost+"/"+url.PathEscape(user), map[string]any{"configure": ".*", "write": ".*", "read": ".*"})
	rabbitITExpect(t, "grant permission", code, body, http.StatusCreated, http.StatusNoContent)

	code, body = admin.do(t, http.MethodPut, "/api/queues/"+escapedVHost+"/"+escapedQueue, map[string]any{"durable": false, "auto_delete": false, "arguments": map[string]any{}})
	rabbitITExpect(t, "create queue", code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		code, body, err := admin.doRaw(http.MethodDelete, "/api/queues/"+escapedVHost+"/"+escapedQueue, nil)
		if err != nil || (code != http.StatusNoContent && code != http.StatusNotFound) {
			t.Logf("cleanup queue %q: HTTP %d err=%v body=%s", queue, code, err, strings.TrimSpace(string(body)))
		}
	})

	code, body = admin.do(t, http.MethodPut, "/api/policies/"+escapedVHost+"/"+url.PathEscape(policyName), map[string]any{"pattern": ".*", "definition": map[string]any{"max-length": 50}, "priority": 7, "apply-to": "queues"})
	rabbitITExpect(t, "create policy", code, body, http.StatusCreated, http.StatusNoContent)
	t.Cleanup(func() {
		code, body, err := admin.doRaw(http.MethodDelete, "/api/policies/"+escapedVHost+"/"+url.PathEscape(policyName), nil)
		if err != nil || (code != http.StatusNoContent && code != http.StatusNotFound) {
			t.Logf("cleanup policy %q: HTTP %d err=%v body=%s", policyName, code, err, strings.TrimSpace(string(body)))
		}
	})

	// Publish two messages through the default exchange so queue_totals and
	// message_stats become non-zero. This is test setup only.
	for i := 0; i < 2; i++ {
		code, body = admin.do(t, http.MethodPost, "/api/exchanges/"+escapedVHost+"/amq.default/publish", map[string]any{
			"properties": map[string]any{}, "routing_key": queue, "payload": "dd-agent-probe", "payload_encoding": "string",
		})
		rabbitITExpect(t, "publish setup message", code, body, http.StatusOK)
		var pub struct {
			Routed bool `json:"routed"`
		}
		if err := json.Unmarshal(body, &pub); err != nil || !pub.Routed {
			t.Fatalf("publish setup message was not routed: %s", strings.TrimSpace(string(body)))
		}
	}

	// RabbitMQ refreshes queue statistics lazily (several seconds), and the
	// policy/memory fields can trail the message counters. Wait until the
	// freshly created queue reports both ready messages, positive memory and
	// the policy before asserting on them below.
	statsDeadline := time.Now().Add(30 * time.Second)
	statsReady := false
	for time.Now().Before(statsDeadline) {
		sc, sb, serr := admin.doRaw(http.MethodGet, "/api/queues/"+escapedVHost+"/"+escapedQueue, nil)
		if serr == nil && sc == http.StatusOK {
			var q struct {
				MessagesReady int64  `json:"messages_ready"`
				Messages      int64  `json:"messages"`
				Memory        int64  `json:"memory"`
				Policy        string `json:"policy"`
			}
			if json.Unmarshal(sb, &q) == nil && q.MessagesReady >= 2 && q.Messages >= 2 && q.Memory > 0 && q.Policy == policyName {
				statsReady = true
				break
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	if !statsReady {
		t.Fatalf("queue %q did not report two ready messages, positive memory and policy %q within 30s", queue, policyName)
	}

	s := &source{Info: info{Kind: "rabbitmq", Name: "dd-rabbit-test", Database: "/"}, rabbit: conn}

	vctx, vcancel := context.WithTimeout(context.Background(), 10*time.Second)
	version, verr := s.rabbitVersion(vctx)
	vcancel()
	if verr != nil || version == "" || len(version) > 64 {
		t.Fatalf("rabbitVersion = %q, %v; want non-empty version <= 64 chars", version, verr)
	}

	sctx, scancel := context.WithTimeout(context.Background(), 10*time.Second)
	tables, err := s.rabbitSchema(sctx)
	scancel()
	if err != nil {
		t.Fatalf("rabbitSchema: %v", err)
	}
	if len(tables) == 0 || len(tables) > rabbitMaxQueues {
		t.Fatalf("rabbitSchema returned %d tables", len(tables))
	}
	foundQueue := false
	for i, tb := range tables {
		if tb.Engine != "queue" || tb.View || tb.Fields == nil || len(tb.Fields) != 0 {
			t.Errorf("table[%d] %s/%s shape = %+v, want engine=queue view=false fields=[]", i, tb.Namespace, tb.Name, tb)
		}
		if tb.Name == queue && tb.Namespace == vhost {
			foundQueue = true
		}
		if i > 0 {
			prev := tables[i-1]
			if prev.Namespace > tb.Namespace || (prev.Namespace == tb.Namespace && prev.Name >= tb.Name) {
				t.Errorf("rabbitSchema not sorted by vhost/name at %d: %q/%q before %q/%q", i, prev.Namespace, prev.Name, tb.Namespace, tb.Name)
			}
		}
	}
	if !foundQueue {
		t.Errorf("rabbitSchema did not include %q in vhost %q", queue, vhost)
	}
	totalQueues := len(tables)

	// LIST QUEUES (all vhosts, and filtered to the special vhost).
	queueCols := []string{"name", "vhost", "state", "durable", "auto_delete", "consumers", "messages_ready", "messages_unacknowledged", "messages", "memory"}
	allQueues := rabbitMustRun(t, s, "LIST QUEUES", 0)
	rabbitWantColumns(t, allQueues, queueCols...)
	var queueRow []any
	for _, row := range allQueues.Rows {
		if row[0] == queue && row[1] == vhost {
			queueRow = row
		}
	}
	if queueRow == nil {
		t.Fatalf("LIST QUEUES did not include %q in vhost %q", queue, vhost)
	}
	if queueRow[2] != "running" || queueRow[3] != false || queueRow[4] != false || queueRow[5] != int64(0) {
		t.Errorf("LIST QUEUES row state/durable/auto_delete/consumers = %v", queueRow[2:6])
	}
	ready, okReady := rabbitAsInt64(queueRow[6])
	unack, okUnack := rabbitAsInt64(queueRow[7])
	total, okTotal := rabbitAsInt64(queueRow[8])
	memory, okMem := rabbitAsInt64(queueRow[9])
	if !okReady || !okUnack || !okTotal || !okMem {
		t.Fatalf("LIST QUEUES numeric columns have unexpected types: %#v", queueRow[6:10])
	}
	if ready < 2 || unack != 0 || total < ready || memory <= 0 {
		t.Errorf("LIST QUEUES counters ready=%d unack=%d total=%d memory=%d, want ready>=2 unack=0 total>=ready memory>0", ready, unack, total, memory)
	}

	filtered := rabbitMustRun(t, s, `LIST QUEUES "`+vhost+`"`, 0)
	rabbitWantColumns(t, filtered, queueCols...)
	if len(filtered.Rows) != 1 || filtered.Rows[0][0] != queue || filtered.Rows[0][1] != vhost {
		t.Errorf("LIST QUEUES %q = %v, want only the test queue", vhost, filtered.Rows)
	}

	one := rabbitMustRun(t, s, "LIST QUEUES", 1)
	if len(one.Rows) != 1 {
		t.Errorf("LIST QUEUES limit=1 returned %d rows", len(one.Rows))
	}
	if totalQueues > 1 && !one.Truncated {
		t.Errorf("LIST QUEUES limit=1 Truncated=false, want true (total queues=%d)", totalQueues)
	}

	// Queue detail via the "<vhost>/<name>" form and via SHOW QUEUE.
	detailCols := append(append([]string{}, queueCols...), "type", "exclusive", "policy", "node", "arguments")
	detail := rabbitMustRun(t, s, `QUEUE "`+vhost+`/`+queue+`"`, 0)
	rabbitWantColumns(t, detail, detailCols...)
	if len(detail.Rows) != 1 || detail.Rows[0][0] != queue || detail.Rows[0][1] != vhost {
		t.Fatalf("QUEUE detail = %v, want one row for %s/%s", detail.Rows, vhost, queue)
	}
	row := detail.Rows[0]
	if row[2] != "running" || row[3] != false || row[4] != false || row[5] != int64(0) || row[10] != "classic" || row[11] != false || row[12] != policyName || fmt.Sprint(row[13]) == "" {
		t.Errorf("QUEUE detail fields = %v", row)
	}
	if sReady, ok := rabbitAsInt64(row[6]); !ok || sReady < 2 {
		t.Errorf("QUEUE detail messages_ready = %#v, want >=2", row[6])
	}
	var queueArgs map[string]any
	if sPolicyArgs := fmt.Sprint(row[14]); json.Unmarshal([]byte(sPolicyArgs), &queueArgs) != nil {
		t.Errorf("QUEUE detail arguments = %q, want valid JSON object", sPolicyArgs)
	}

	shown := rabbitMustRun(t, s, `SHOW QUEUE "`+vhost+`" "`+queue+`"`, 0)
	rabbitWantColumns(t, shown, detailCols...)
	if len(shown.Rows) != 1 || shown.Rows[0][0] != queue || shown.Rows[0][1] != vhost || shown.Rows[0][12] != policyName {
		t.Errorf("SHOW QUEUE detail = %v", shown.Rows)
	}

	// LIST CONNECTIONS / LIST CHANNELS: columns and types are stable even
	// when no AMQP client is connected.
	conns := rabbitMustRun(t, s, "LIST CONNECTIONS", 0)
	rabbitWantColumns(t, conns, "name", "vhost", "user", "state", "channels", "protocol", "host", "port", "peer_host", "peer_port", "timeout", "frame_max")
	for _, row := range conns.Rows {
		if len(row) != 12 {
			t.Errorf("LIST CONNECTIONS row has %d columns: %v", len(row), row)
		}
		for _, idx := range []int{4, 7, 9, 10, 11} {
			if _, ok := rabbitAsInt64(row[idx]); !ok {
				t.Errorf("LIST CONNECTIONS column %d = %#v, want int64", idx, row[idx])
			}
		}
	}
	channels := rabbitMustRun(t, s, "LIST CHANNELS", 0)
	rabbitWantColumns(t, channels, "name", "vhost", "user", "number", "connection_state", "state", "consumer_count", "prefetch_count", "messages_unacknowledged")
	for _, row := range channels.Rows {
		if len(row) != 9 {
			t.Errorf("LIST CHANNELS row has %d columns: %v", len(row), row)
		}
		for _, idx := range []int{3, 6, 7, 8} {
			if _, ok := rabbitAsInt64(row[idx]); !ok {
				t.Errorf("LIST CHANNELS column %d = %#v, want int64", idx, row[idx])
			}
		}
	}

	// Exchanges: built-ins are kept and shown; default exchange is present.
	exCols := []string{"name", "vhost", "type", "durable", "auto_delete", "internal"}
	exDefault := rabbitMustRun(t, s, "LIST EXCHANGES /", 0)
	rabbitWantColumns(t, exDefault, exCols...)
	seenEx := map[string]bool{}
	for _, row := range exDefault.Rows {
		if row[1] != "/" {
			t.Errorf("LIST EXCHANGES / returned vhost %v", row[1])
		}
		name, _ := row[0].(string)
		seenEx[name] = true
		if name == "" && row[2] != "direct" {
			t.Errorf("default exchange type = %v, want direct", row[2])
		}
	}
	for _, name := range []string{"", "amq.direct", "amq.topic", "amq.fanout"} {
		if !seenEx[name] {
			t.Errorf("LIST EXCHANGES / missing built-in exchange %q (seen=%v)", name, seenEx)
		}
	}
	exSpecial := rabbitMustRun(t, s, `LIST EXCHANGES "`+vhost+`"`, 0)
	rabbitWantColumns(t, exSpecial, exCols...)
	seenSpecial := map[string]bool{}
	for _, row := range exSpecial.Rows {
		if row[1] != vhost {
			t.Errorf("LIST EXCHANGES %q returned vhost %v", vhost, row[1])
		}
		name, _ := row[0].(string)
		seenSpecial[name] = true
	}
	if !seenSpecial[""] || !seenSpecial["amq.direct"] {
		t.Errorf("LIST EXCHANGES %q missing default/amq.direct (seen=%v)", vhost, seenSpecial)
	}

	// Bindings: the implicit binding from the default exchange to our queue.
	bindCols := []string{"source", "vhost", "destination", "destination_type", "routing_key", "arguments"}
	bindings := rabbitMustRun(t, s, `LIST BINDINGS "`+vhost+`"`, 0)
	rabbitWantColumns(t, bindings, bindCols...)
	foundDefaultBinding := false
	for _, row := range bindings.Rows {
		if row[1] != vhost {
			t.Errorf("LIST BINDINGS %q returned vhost %v", vhost, row[1])
		}
		args, _ := row[5].(string)
		var obj map[string]any
		if err := json.Unmarshal([]byte(args), &obj); err != nil {
			t.Errorf("LIST BINDINGS arguments is not valid JSON: %q (%v)", args, err)
		}
		if row[0] == "" && row[2] == queue && row[3] == "queue" && row[4] == queue {
			foundDefaultBinding = true
		}
	}
	if !foundDefaultBinding {
		t.Errorf("LIST BINDINGS %q missing default-exchange binding for %q: %v", vhost, queue, bindings.Rows)
	}
	implicit := rabbitMustRun(t, s, "LIST BINDINGS "+strconv.Quote(vhost)+" \"\"", 1)
	if implicit.Truncated || len(implicit.Rows) != 1 || implicit.Rows[0][0] != "" || implicit.Rows[0][2] != queue {
		t.Errorf("default exchange lookup mismatch: %+v", implicit)
	}
	direct := rabbitMustRun(t, s, "LIST BINDINGS "+strconv.Quote(vhost)+" amq.direct", 1)
	if direct.Truncated || len(direct.Rows) != 0 {
		t.Errorf("unbound exchange returned bindings: %+v", direct)
	}
	bindDefault := rabbitMustRun(t, s, "LIST BINDINGS /", 0)
	rabbitWantColumns(t, bindDefault, bindCols...)
	for _, row := range bindDefault.Rows {
		if row[1] != "/" {
			t.Errorf("LIST BINDINGS / returned vhost %v", row[1])
		}
	}

	// Vhosts.
	vhosts := rabbitMustRun(t, s, "LIST VHOSTS", 0)
	rabbitWantColumns(t, vhosts, "name", "messages", "messages_ready", "messages_unacknowledged", "tracing")
	foundDefault, foundSpecial := false, false
	for _, row := range vhosts.Rows {
		if row[0] == "/" {
			foundDefault = true
		}
		if row[0] == vhost {
			foundSpecial = true
			if row[4] != false {
				t.Errorf("vhost %q tracing = %v, want false", vhost, row[4])
			}
		}
		for _, idx := range []int{1, 2, 3} {
			if _, ok := rabbitAsInt64(row[idx]); !ok {
				t.Errorf("LIST VHOSTS column %d = %#v, want int64", idx, row[idx])
			}
		}
	}
	if !foundDefault || !foundSpecial {
		t.Errorf("LIST VHOSTS missing default (%v) or test vhost (%v)", foundDefault, foundSpecial)
	}

	// Nodes: at least one running node with positive resource figures.
	nodes := rabbitMustRun(t, s, "LIST NODES", 0)
	rabbitWantColumns(t, nodes, "name", "type", "running", "uptime", "mem_used", "disk_free", "processors", "proc_used", "proc_total")
	runningNodes := 0
	for _, row := range nodes.Rows {
		name, _ := row[0].(string)
		if name == "" {
			t.Errorf("LIST NODES row missing name: %v", row)
		}
		if row[2] == true {
			runningNodes++
		}
		uptime, okUp := rabbitAsInt64(row[3])
		mem, okMem := rabbitAsInt64(row[4])
		disk, okDisk := rabbitAsInt64(row[5])
		procs, okProcs := rabbitAsInt64(row[6])
		procUsed, okUsed := rabbitAsInt64(row[7])
		procTotal, okTotal := rabbitAsInt64(row[8])
		if !okUp || !okMem || !okDisk || !okProcs || !okUsed || !okTotal {
			t.Errorf("LIST NODES numeric columns have unexpected types: %v", row)
		}
		if procUsed < 0 || procTotal <= 0 || procUsed > procTotal {
			t.Errorf("LIST NODES %q proc_used/proc_total = %d/%d, want 0 <= used <= total", name, procUsed, procTotal)
		}
		if uptime <= 0 || mem <= 0 || disk <= 0 || procs <= 0 {
			t.Errorf("LIST NODES %q has non-positive uptime/mem/disk/procs: %v", name, row)
		}
	}
	if runningNodes == 0 {
		t.Errorf("LIST NODES reports no running node: %v", nodes.Rows)
	}

	// Policies (created in setup): apply-to must be read from "apply-to".
	policies := rabbitMustRun(t, s, `LIST POLICIES "`+vhost+`"`, 0)
	rabbitWantColumns(t, policies, "vhost", "name", "pattern", "apply_to", "priority", "definition")
	foundPolicy := false
	for _, row := range policies.Rows {
		if row[0] != vhost {
			continue
		}
		if row[1] == policyName {
			foundPolicy = true
			if row[2] != ".*" || row[3] != "queues" || row[4] != int64(7) {
				t.Errorf("policy row = %v, want pattern .* apply_to queues priority 7", row)
			}
			var def map[string]any
			if err := json.Unmarshal([]byte(fmt.Sprint(row[5])), &def); err != nil || def["max-length"] != float64(50) {
				t.Errorf("policy definition = %v (%v), want JSON with max-length 50", row[5], err)
			}
		}
	}
	if !foundPolicy {
		t.Errorf("LIST POLICIES %q missing %q: %v", vhost, policyName, policies.Rows)
	}

	// Users: no password hash is ever surfaced.
	users := rabbitMustRun(t, s, "LIST USERS", 0)
	rabbitWantColumns(t, users, "name", "tags", "administrator")
	foundUser := false
	for _, row := range users.Rows {
		if row[0] == user {
			foundUser = true
			if _, ok := row[1].(string); !ok {
				t.Errorf("LIST USERS tags type = %T, want string", row[1])
			}
			if _, ok := row[2].(bool); !ok {
				t.Errorf("LIST USERS administrator type = %T, want bool", row[2])
			}
			if user == "ddadmin" && row[2] != true {
				t.Errorf("LIST USERS ddadmin administrator = %v, want true", row[2])
			}
		}
	}
	if !foundUser {
		t.Errorf("LIST USERS missing %q: %v", user, users.Rows)
	}

	// Permissions for the special vhost.
	perms := rabbitMustRun(t, s, `LIST PERMISSIONS "`+vhost+`"`, 0)
	rabbitWantColumns(t, perms, "user", "vhost", "configure", "write", "read")
	foundPerm := false
	for _, row := range perms.Rows {
		if row[0] == user && row[1] == vhost {
			foundPerm = true
			if row[2] != ".*" || row[3] != ".*" || row[4] != ".*" {
				t.Errorf("permission row = %v, want .* configure/write/read", row)
			}
		}
	}
	if !foundPerm {
		t.Errorf("LIST PERMISSIONS %q missing permission for %q: %v", vhost, user, perms.Rows)
	}
	allPerms := rabbitMustRun(t, s, "LIST PERMISSIONS", 0)
	rabbitWantColumns(t, allPerms, "user", "vhost", "configure", "write", "read")
	if len(allPerms.Rows) == 0 {
		t.Errorf("LIST PERMISSIONS returned no rows")
	}

	// OVERVIEW: key metrics present as two-column 指标/值 rows.
	ov := rabbitMustRun(t, s, "OVERVIEW", 0)
	rabbitWantColumns(t, ov, "指标", "值")
	metrics := map[string]string{}
	for _, row := range ov.Rows {
		k, _ := row[0].(string)
		v, _ := row[1].(string)
		metrics[k] = v
	}
	if metrics["rabbitmq_version"] != version {
		t.Errorf("OVERVIEW rabbitmq_version = %q, want %q", metrics["rabbitmq_version"], version)
	}
	if metrics["cluster_name"] == "" || metrics["node"] == "" {
		t.Errorf("OVERVIEW missing cluster_name/node: %v", metrics)
	}
	intMetric := func(key string) int64 {
		t.Helper()
		raw, ok := metrics[key]
		if !ok {
			t.Errorf("OVERVIEW missing metric %q (metrics=%v)", key, metrics)
			return 0
		}
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			t.Errorf("OVERVIEW metric %q = %q, want non-negative integer", key, raw)
		}
		return n
	}
	if n := intMetric("queues"); n < int64(totalQueues) {
		t.Errorf("OVERVIEW queues = %d, want >= %d", n, totalQueues)
	}
	intMetric("connections")
	intMetric("channels")
	intMetric("consumers")
	if n := intMetric("exchanges"); n < 4 {
		t.Errorf("OVERVIEW exchanges = %d, want >= 4", n)
	}
	ovReady := intMetric("messages_ready")
	ovUnack := intMetric("messages_unacknowledged")
	ovMessages := intMetric("messages")
	if ovReady < 2 || ovMessages < ovReady || ovUnack < 0 {
		t.Errorf("OVERVIEW message metrics ready=%d unack=%d messages=%d, want ready>=2 and messages>=ready", ovReady, ovUnack, ovMessages)
	}

	// ALARMS: columns are stable; on a healthy container there are none.
	alarms := rabbitMustRun(t, s, "ALARMS", 0)
	rabbitWantColumns(t, alarms, "node", "alarm", "detail")
	for _, row := range alarms.Rows {
		kind, _ := row[1].(string)
		if kind != "memory" && kind != "disk" && kind != "partition" {
			t.Errorf("ALARMS row has unexpected kind: %v", row)
		}
	}

	// No command result may ever expose credentials.
	sensitive := rabbitResultJSON(t, allQueues) + rabbitResultJSON(t, detail) + rabbitResultJSON(t, conns) + rabbitResultJSON(t, channels) + rabbitResultJSON(t, users) + rabbitResultJSON(t, ov)
	if strings.Contains(sensitive, pass) || strings.Contains(sensitive, "password_hash") {
		t.Errorf("command results leak credentials")
	}

	// Live snapshot.
	live := newLiveSnapshot()
	lctx, lcancel := context.WithTimeout(context.Background(), 9*time.Second)
	sampleRabbit(lctx, s, &live)
	lcancel()
	for _, key := range []string{"connections", "channels", "queues", "consumers", "exchanges", "messagesReady", "messagesUnacknowledged", "messages", "alarms"} {
		v, ok := live.Values[key]
		if !ok {
			t.Errorf("sampleRabbit Values missing %q (values=%v)", key, live.Values)
			continue
		}
		if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			t.Errorf("sampleRabbit Values[%q] = %v, want finite non-negative", key, v)
		}
	}
	for key, v := range live.Values {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			t.Errorf("sampleRabbit Values[%q] = %v is not finite", key, v)
		}
	}
	if live.Values["queues"] < 1 {
		t.Errorf("sampleRabbit queues = %v, want >= 1", live.Values["queues"])
	}
	if live.Values["messagesReady"] < 2 || live.Values["messages"] < 2 {
		t.Errorf("sampleRabbit messagesReady=%v messages=%v, want >= 2", live.Values["messagesReady"], live.Values["messages"])
	}
	if live.Values["exchanges"] < 4 {
		t.Errorf("sampleRabbit exchanges = %v, want >= 4", live.Values["exchanges"])
	}
	if live.Epoch == "" || live.Uptime == 0 {
		t.Errorf("sampleRabbit Epoch=%q Uptime=%d, want overview identity and uptime", live.Epoch, live.Uptime)
	}
	if len(live.Slow) != 0 {
		t.Errorf("sampleRabbit Slow = %v, want empty (no slow statement concept for RabbitMQ)", live.Slow)
	}
	for _, sess := range live.Sessions {
		if sess.ID == "" || sess.State == "" {
			t.Errorf("session missing ID/State: %+v", sess)
		}
		if strings.Contains(sess.SQL, pass) || strings.Contains(sess.SQL, "password") {
			t.Errorf("session leaks credentials: %+v", sess)
		}
	}
	liveJSON, jerr := json.Marshal(live)
	if jerr != nil {
		t.Fatalf("marshal live snapshot: %v", jerr)
	}
	if strings.Contains(string(liveJSON), pass) || strings.Contains(string(liveJSON), "password") {
		t.Errorf("live snapshot JSON leaks credentials: %s", liveJSON)
	}

	// Inspection report.
	var rep inspectionReport
	ictx, icancel := context.WithTimeout(context.Background(), 10*time.Second)
	rep.inspectRabbit(ictx, s)
	icancel()
	if len(rep.Items) != 6 {
		t.Fatalf("inspectRabbit produced %d items (%v), want 6", len(rep.Items), rep.Items)
	}
	items := map[string]inspectionItem{}
	for _, it := range rep.Items {
		items[it.Name] = it
		if it.Status == "unavailable" {
			t.Errorf("inspection item %q unavailable locally: value=%q note=%q", it.Name, it.Value, it.Note)
		}
	}
	intValue := func(name string) int64 {
		t.Helper()
		it, ok := items[name]
		if !ok {
			t.Errorf("inspection missing item %q (items=%v)", name, rep.Items)
			return 0
		}
		n, err := strconv.ParseInt(it.Value, 10, 64)
		if err != nil || n < 0 {
			t.Errorf("inspection item %q value = %q, want non-negative integer: %v", name, it.Value, err)
		}
		return n
	}
	nodesItem := items["节点运行状态"]
	if nodesItem.Status != "ok" {
		t.Errorf("节点运行状态 status = %q, want ok (value=%q note=%q)", nodesItem.Status, nodesItem.Value, nodesItem.Note)
	}
	if parts := strings.Split(nodesItem.Value, "/"); len(parts) != 2 || parts[0] != parts[1] {
		t.Errorf("节点运行状态 value = %q, want N/N", nodesItem.Value)
	} else if n, err := strconv.Atoi(parts[0]); err != nil || n < 1 {
		t.Errorf("节点运行状态 running count = %q, want >= 1", parts[0])
	}
	alarmCount := intValue("资源告警")
	if (alarmCount == 0 && items["资源告警"].Status != "ok") || (alarmCount > 0 && items["资源告警"].Status != "critical") {
		t.Errorf("资源告警 = %q/%q for count %d", items["资源告警"].Status, items["资源告警"].Value, alarmCount)
	}
	if q := intValue("队列数量"); q < int64(totalQueues) {
		t.Errorf("队列数量 = %d, want >= %d", q, totalQueues)
	}
	intValue("连接数")
	backlog := intValue("消息积压")
	if backlog < 2 {
		t.Errorf("消息积压 = %d, want >= 2", backlog)
	}
	wantStatus := "ok"
	if backlog >= rabbitBacklogCritical {
		wantStatus = "critical"
	} else if backlog >= rabbitBacklogWarning {
		wantStatus = "warning"
	}
	if items["消息积压"].Status != wantStatus {
		t.Errorf("消息积压 status = %q, want %q for value %d", items["消息积压"].Status, wantStatus, backlog)
	}
	if v := intValue("vhost 数量"); v < 2 {
		t.Errorf("vhost 数量 = %d, want >= 2", v)
	}
	repJSON, rerr := json.Marshal(rep)
	if rerr != nil {
		t.Fatalf("marshal inspection report: %v", rerr)
	}
	if strings.Contains(string(repJSON), pass) || strings.Contains(string(repJSON), "password") {
		t.Errorf("inspection report JSON leaks credentials: %s", repJSON)
	}

	// Wrong credentials must be reported as an auth failure without echoing
	// the password.
	badConn := *conn
	badConn.password = pass + "-wrong-credential"
	bctx, bcancel := context.WithTimeout(context.Background(), 6*time.Second)
	badErr := badConn.ping(bctx)
	bcancel()
	if badErr == nil || !strings.Contains(badErr.Error(), "认证失败或权限不足") {
		t.Fatalf("ping with wrong credentials error = %v, want auth failure", badErr)
	}
	if strings.Contains(badErr.Error(), "-wrong-credential") {
		t.Errorf("auth error leaks the password: %v", badErr)
	}
}
