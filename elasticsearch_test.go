package main

import (
	"context"
	"database/sql"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
)

// Unit tests for the Elasticsearch integration. No Elasticsearch server is
// contacted here: only validators, parser, guard preconditions and local
// HTTP error handling are exercised.

func TestElasticsearchConfigReadOnly(t *testing.T) {
	c := config{Kind: "elasticsearch", Name: "es", Host: "127.0.0.1", Port: 9200}
	if err := c.normalize(); err != nil {
		t.Fatalf("normalize anonymous elasticsearch: %v", err)
	}
	if c.Protocol != "" || c.SASL != "" || c.Writable {
		t.Errorf("unexpected normalized elasticsearch config: %+v", c)
	}
	c.Protocol = "native"
	c.SASL = "PLAIN"
	c.User, c.Password, c.Database = "elastic", "secret", "logs-*"
	if err := c.normalize(); err != nil {
		t.Fatalf("normalize credentialed elasticsearch: %v", err)
	}
	if c.Protocol != "" || c.SASL != "" || c.Writable {
		t.Errorf("elasticsearch must not keep protocol/sasl/writable fields: %+v", c)
	}
	for _, tt := range []struct {
		name string
		edit func(*config)
		want string
	}{
		{"writable", func(c *config) { c.Writable = true }, "只读"},
		{"user without password", func(c *config) { c.Password = "" }, "同时填写用户名和密码"},
		{"password without user", func(c *config) { c.User = "" }, "同时填写用户名和密码"},
		{"bad default index", func(c *config) { c.Database = "../etc" }, "默认索引或索引模式"},
		{"system index prefix", func(c *config) { c.Database = "_internal" }, "默认索引或索引模式"},
	} {
		cfg := config{Kind: "elasticsearch", Name: "es", Host: "127.0.0.1", Port: 9200, User: "elastic", Password: "secret", Database: "logs-*"}
		tt.edit(&cfg)
		if err := cfg.normalize(); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: normalize = %v, want error containing %q", tt.name, err, tt.want)
		}
	}
}

func TestElasticsearchIndexAndVisibility(t *testing.T) {
	for _, ok := range []string{"logs", "logs-*", "dd_orders", ".kibana_8.17", "a.b-c_d*", "*"} {
		if err := validElasticsearchIndex(ok); err != nil {
			t.Errorf("validElasticsearchIndex(%q) = %v", ok, err)
		}
	}
	for _, bad := range []string{"", ".", "..", "-logs", "_internal", "logs/1", "logs,orders", "a b", "a?b", strings.Repeat("a", 257)} {
		if err := validElasticsearchIndex(bad); err == nil {
			t.Errorf("validElasticsearchIndex(%q) = nil, want error", bad)
		}
	}
	cases := []struct {
		name, pattern string
		want          bool
	}{
		{".kibana_8.17", "", false},
		{".kibana_8.17", "*", false},
		{".kibana_8.17", ".kibana*", true},
		{"logs-2026", "", true},
		{"logs-2026", "*", true},
	}
	for _, tt := range cases {
		if got := esVisibleIndex(tt.name, tt.pattern); got != tt.want {
			t.Errorf("esVisibleIndex(%q, %q) = %v, want %v", tt.name, tt.pattern, got, tt.want)
		}
	}
}

func TestElasticsearchCommandParser(t *testing.T) {
	good := []struct {
		text  string
		verb  string
		index string
		limit int
	}{
		{"HELP", "HELP", "", 0},
		{"  help;;; ", "HELP", "", 0},
		{"cluster", "CLUSTER", "", 0},
		{"NODES", "NODES", "", 0},
		{"CAT INDICES", "INDICES", "", 100},
		{"cat   indices   limit  5 ;", "INDICES", "", 5},
		{"INDICES LIMIT 1000", "INDICES", "", 1000},
		{"SEARCH", "SEARCH", "", 10},
		{"SEARCH LIMIT 3", "SEARCH", "", 3},
		{"search dd_orders limit 5", "SEARCH", "dd_orders", 5},
		{"SEARCH 'logs-*'", "SEARCH", "logs-*", 10},
		{"SEARCH \"logs-*\" LIMIT 100", "SEARCH", "logs-*", 100},
		{"COUNT", "COUNT", "", 0},
		{"COUNT .kibana_8.17", "COUNT", ".kibana_8.17", 0},
		{"MAPPING \"dd_orders\"", "MAPPING", "dd_orders", 0},
	}
	for _, tt := range good {
		cmd, err := parseElasticsearch(tt.text)
		if err != nil {
			t.Errorf("parseElasticsearch(%q) error: %v", tt.text, err)
			continue
		}
		if cmd.verb != tt.verb || cmd.index != tt.index || cmd.limit != tt.limit {
			t.Errorf("parseElasticsearch(%q) = %+v, want verb=%s index=%q limit=%d", tt.text, cmd, tt.verb, tt.index, tt.limit)
		}
	}
	bad := []string{
		"", "   ;;; ", "GET /_search", "DELETE dd_orders", "POST dd_orders/_doc", "CAT NODES",
		"CAT INDICES extra", "INDICES LIMIT", "INDICES LIMIT 0", "INDICES LIMIT 1001", "INDICES LIMIT 5 extra",
		"SEARCH dd_orders LIMIT", "SEARCH dd_orders LIMIT abc", "SEARCH dd_orders LIMIT 0", "SEARCH dd_orders LIMIT 101",
		"SEARCH dd_orders extra", "SEARCH logs/1", "SEARCH ../secret", "SEARCH _internal",
		"COUNT a b", "COUNT _internal", "MAPPING logs,orders", "HELP x", "CLUSTER extra",
		"CLUSTER; HELP", "SEARCH 'unclosed", "SEARCH \"\"", strings.Repeat("A", 5000),
	}
	for _, text := range bad {
		if cmd, err := parseElasticsearch(text); err == nil {
			t.Errorf("parseElasticsearch(%q) = %+v, want error", text, cmd)
		}
	}
}

func TestElasticsearchFlattenFields(t *testing.T) {
	props := map[string]esProperty{
		"user": {Properties: map[string]esProperty{
			"name": {Type: "keyword"},
			"address": {Properties: map[string]esProperty{
				"city": {Type: "keyword"},
			}},
		}},
		"tags":  {Type: "keyword"},
		"price": {Type: "double"},
	}
	got := esFlattenFields(props)
	want := []field{
		{Name: "price", Type: "double"},
		{Name: "tags", Type: "keyword"},
		{Name: "user", Type: "object"},
		{Name: "user.address", Type: "object"},
		{Name: "user.address.city", Type: "keyword"},
		{Name: "user.name", Type: "keyword"},
	}
	if len(got) != len(want) {
		t.Fatalf("esFlattenFields len = %d, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("esFlattenFields[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestElasticsearchRestrictedGuards(t *testing.T) {
	es := &source{Info: info{ID: "es1", Name: "es", Kind: "elasticsearch", Database: "dd_orders", Demo: true}, db: &sql.DB{}}
	mysqlSrc := &source{Info: info{ID: "my1", Name: "my1", Kind: "mysql", Writable: true, Database: "app"}, db: &sql.DB{}}
	mysqlDst := &source{Info: info{ID: "my2", Name: "my2", Kind: "mysql", Writable: true, Database: "dw"}, db: &sql.DB{}}

	if es.supportsDB("syncTarget") {
		t.Error("elasticsearch must not be treated as writable SQL")
	}
	if eligibleChange(es) {
		t.Error("eligibleChange(elasticsearch) = true, want false")
	}
	if err := validReadPair(es, mysqlDst); err != errElasticsearchCompare {
		t.Errorf("validReadPair(es, mysql) = %v, want %v", err, errElasticsearchCompare)
	}
	if err := validReadPair(mysqlSrc, es); err != errElasticsearchCompare {
		t.Errorf("validReadPair(mysql, es) = %v, want %v", err, errElasticsearchCompare)
	}
	if err := validPair(es, mysqlDst); err != errElasticsearchCompare {
		t.Errorf("validPair(es, mysql) = %v, want %v", err, errElasticsearchCompare)
	}
	if err := validSyncPair(es, mysqlDst); err != errElasticsearchSync {
		t.Errorf("validSyncPair(es, mysql) = %v, want %v", err, errElasticsearchSync)
	}
	if err := validSyncPair(mysqlSrc, es); err != errElasticsearchSync {
		t.Errorf("validSyncPair(mysql, es) = %v, want %v", err, errElasticsearchSync)
	}
	if _, _, err := planSync(context.Background(), mysqlSrc, es, syncSpec{Name: "e", Source: "my1", Target: "es1", Mode: "full", Tables: []selection{{Name: "orders"}}}); err != errElasticsearchSync {
		t.Errorf("planSync(mysql -> es) = %v, want %v", err, errElasticsearchSync)
	}
	if _, err := openComparison(context.Background(), mysqlSrc, es, selection{Name: "orders"}); err != errElasticsearchCompare {
		t.Errorf("openComparison(mysql, es) = %v, want %v", err, errElasticsearchCompare)
	}
	if _, err := chooseTables(context.Background(), es, "all", nil); err != errElasticsearchBackup {
		t.Errorf("chooseTables(es) = %v, want %v", err, errElasticsearchBackup)
	}
	if err := validRestore(backupEntry{Kind: "mysql"}, es); err != errElasticsearchBackup {
		t.Errorf("validRestore(mysql backup -> es) = %v, want %v", err, errElasticsearchBackup)
	}
	if err := validRestore(backupEntry{Kind: "elasticsearch"}, mysqlDst); err != errElasticsearchBackup {
		t.Errorf("validRestore(es backup -> mysql) = %v, want %v", err, errElasticsearchBackup)
	}
	if _, err := parseChange("elasticsearch", "INDEX dd_orders"); err != errElasticsearchChange {
		t.Errorf("parseChange(es) = %v, want %v", err, errElasticsearchChange)
	}
	if _, err := assessChange(context.Background(), es, "INDEX dd_orders"); err != errElasticsearchChange {
		t.Errorf("assessChange(es) = %v, want %v", err, errElasticsearchChange)
	}
	if _, err := readShape(context.Background(), es, table{Name: "dd_orders"}); err == nil || !strings.Contains(err.Error(), "暂不支持") {
		t.Errorf("readShape(es) = %v, want unsupported error", err)
	}
	job := automationSpec{Name: "es check", Kind: "sql", Source: "es1", Schedule: schedule{Type: "daily", At: "09:00"}, SQL: "SELECT 1"}
	if err := job.validate(es, nil); err == nil || !strings.Contains(err.Error(), "Elasticsearch 暂不支持自动化检查") {
		t.Errorf("automation validate(es) = %v, want unsupported error", err)
	}
}

func TestElasticsearchAlertMetrics(t *testing.T) {
	want := map[string]bool{"unavailable": true, "latency": true, "clusterStatus": true, "nodes": true, "unassignedShards": true, "jvmHeapUsedPercent": true, "diskUsedPercent": true, "nodeDiskUsedPercent": true, "nodeJvmHeapUsedPercent": true}
	got := alertMetrics("elasticsearch")
	if len(got) != len(want) {
		t.Fatalf("elasticsearch metrics = %d, want %d", len(got), len(want))
	}
	for _, m := range got {
		if !want[m.Key] {
			t.Errorf("unexpected elasticsearch metric %q", m.Key)
		}
		cfg := alertConfig{Name: "es rule", Metric: m.Key, Op: m.Op, Threshold: m.Threshold, Severity: "warning"}
		if strings.HasPrefix(m.Key, "node") && m.Key != "nodes" {
			cfg.Scope = alertScope{Node: "fixture"}
		}
		if err := cfg.validate("elasticsearch"); err != nil {
			t.Errorf("elasticsearch metric %q rejected: %v", m.Key, err)
		}
	}
	for _, bad := range []alertConfig{
		{Name: "es qps", Metric: "qps", Op: ">=", Threshold: 1, Severity: "warning"},
		{Name: "es rows", Metric: "active", Op: ">=", Threshold: 1, Severity: "warning"},
	} {
		if err := bad.validate("elasticsearch"); err == nil {
			t.Errorf("elasticsearch unexpectedly accepted metric %q", bad.Metric)
		}
	}
}

func TestElasticsearchTeamAnalystCanQuery(t *testing.T) {
	src := &source{Info: info{ID: "es1", Name: "es", Kind: "elasticsearch", Demo: true}}
	analyst := teamUser{Name: "analyst", Role: "analyst", Grants: []string{grantKey(src)}}
	for _, text := range []string{"CLUSTER", "HELP", "SEARCH dd_orders LIMIT 5", "COUNT", "MAPPING logs-*"} {
		if !analyst.canQuery(src, query{Text: text}) {
			t.Errorf("analyst canQuery(%q) = false, want true", text)
		}
	}
	for _, text := range []string{"DELETE dd_orders", "GET /_search", "SEARCH dd_orders LIMIT 500", "CLUSTER; HELP", "../secret"} {
		if analyst.canQuery(src, query{Text: text}) {
			t.Errorf("analyst canQuery(%q) = true, want false", text)
		}
	}
	if analyst.canQuery(src, query{Text: "CLUSTER", Token: "x"}) {
		t.Error("analyst must not supply confirmation tokens")
	}
	if (teamUser{Name: "viewer", Role: "viewer", Grants: []string{grantKey(src)}}).canQuery(src, query{Text: "CLUSTER"}) {
		t.Error("viewer must not run commands")
	}
}

func TestElasticsearchConnectionErrors(t *testing.T) {
	ctx := context.Background()
	newConfig := func(t *testing.T, srv *httptest.Server) config {
		t.Helper()
		u, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		host, portText, err := net.SplitHostPort(u.Host)
		if err != nil {
			t.Fatal(err)
		}
		port, err := strconv.Atoi(portText)
		if err != nil {
			t.Fatal(err)
		}
		return config{Kind: "elasticsearch", Name: "es", Host: host, Port: port}
	}
	denied := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"reason":"security_exception: missing authentication"}}`))
	}))
	defer denied.Close()
	if _, err := openSource(ctx, newConfig(t, denied)); err == nil || !strings.Contains(err.Error(), "认证失败") {
		t.Errorf("openSource(401) = %v, want authentication error", err)
	}
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`bad gateway`))
	}))
	defer broken.Close()
	if _, err := openSource(ctx, newConfig(t, broken)); err == nil || !strings.Contains(err.Error(), "HTTP 502") {
		t.Errorf("openSource(502) = %v, want HTTP 502 error", err)
	}
}

func TestElasticsearchRejectsPartialQueryResults(t *testing.T) {
	for _, tc := range []struct {
		verb      string
		body      string
		wantError string
	}{
		{"COUNT", `{"_shards":{"failed":1,"failures":[{"reason":"hidden-detail"}]},"count":12}`, "分片"},
		{"SEARCH", `{"_shards":{"failed":1},"hits":{"hits":[{"_id":"hidden-detail"}]}}`, "分片"},
		{"SEARCH", `{"timed_out":true,"_shards":{"failed":0},"hits":{"hits":[]}}`, "超时"},
		{"COUNT", `{"terminated_early":true,"_shards":{"failed":0},"count":19}`, "提前终止"},
		{"COUNT", `{"count":0}`, "分片状态"},
		{"COUNT", `{"_shards":{"failed":0}}`, "文档数量"},
		{"SEARCH", `{"_shards":{"failed":0},"hits":{}}`, "搜索结果列表"},
		{"COUNT", `{"_shards":{"failed":0},"count":0}`, ""},
		{"SEARCH", `{"timed_out":false,"_shards":{"failed":0,"skipped":1},"hits":{"hits":[]}}`, ""},
		{"CLUSTER", `{"timed_out":true,"status":"green"}`, "超时"},
	} {
		t.Run(tc.verb, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			src := &source{es: &esClient{base: srv.URL, client: srv.Client()}}
			result, err := src.esExec(t.Context(), esCommand{verb: tc.verb, index: "orders"})
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) || strings.Contains(err.Error(), "hidden-detail") || len(result.Rows) != 0 {
					t.Fatalf("partial query: error=%v rows=%d", err, len(result.Rows))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.verb == "COUNT" && (len(result.Rows) != 1 || result.Rows[0][0] != int64(0)) {
				t.Fatal("有效零计数必须可展示")
			}
			if tc.verb == "SEARCH" && len(result.Rows) != 0 {
				t.Fatal("有效空搜索必须保留为空结果")
			}
		})
	}
}

func TestElasticsearchClusterPendingTasks(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"green","number_of_nodes":1,"number_of_pending_tasks":113,"number_of_in_flight_fetch":2}`))
	}))
	defer srv.Close()
	src := &source{es: &esClient{base: srv.URL, client: srv.Client()}}
	out, err := src.esExec(t.Context(), esCommand{verb: "CLUSTER"})
	if err != nil {
		t.Fatal(err)
	}
	if got := esCell(t, out, 0, "pending_tasks"); got != int64(113) {
		t.Fatalf("pending_tasks = %v, want 113", got)
	}
}

func TestElasticsearchPartialNodeStatsDoNotPublishUsage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/_cluster/health":
			_, _ = w.Write([]byte(`{"status":"yellow","number_of_nodes":2}`))
		case "/_cluster/stats":
			if !strings.Contains(req.URL.Query().Get("filter_path"), "_nodes.failed") {
				t.Error("cluster stats must request the failed node count")
			}
			_, _ = w.Write([]byte(`{"_nodes":{"failed":1},"nodes":{"count":{"total":1},"fs":{"total_in_bytes":100,"available_in_bytes":90}}}`))
		default:
			t.Errorf("unexpected path %s", req.URL.Path)
			http.NotFound(w, req)
		}
	}))
	defer srv.Close()
	src := &source{es: &esClient{base: srv.URL, client: srv.Client()}}
	r := newLiveSnapshot()
	sampleElasticsearch(t.Context(), src, &r)
	if r.Values["nodes"] != 2 || r.Issues["stats"] == "" {
		t.Fatal("节点采集失败时应保留独立的集群健康指标并报告统计不完整")
	}
	for _, key := range []string{"storeBytes", "docs", "indices", "diskUsedPercent"} {
		if _, ok := r.Values[key]; ok {
			t.Errorf("incomplete aggregate %s should be absent", key)
		}
	}
}

func TestElasticsearchHelpers(t *testing.T) {
	for status, want := range map[string]float64{"red": 0, "yellow": 1, "GREEN": 2} {
		if got, ok := esStatusValue(status); !ok || got != want {
			t.Errorf("esStatusValue(%q) = %v, %v; want %v, true", status, got, ok, want)
		}
	}
	if _, ok := esStatusValue("unknown"); ok {
		t.Error("unknown status must not map to a value")
	}
	reason := esErrorReason([]byte(`{"error":{"root_cause":[{"reason":"index_not_found_exception: no such index [dd_x]"}],"reason":"outer"}}`))
	if reason != "index_not_found_exception: no such index [dd_x]" {
		t.Errorf("esErrorReason = %q", reason)
	}
	if got := esErrorReason([]byte(`{"error":"plain failure"}`)); got != "plain failure" {
		t.Errorf("esErrorReason string = %q", got)
	}
	if got := esErrorReason([]byte(`not json`)); got != "" {
		t.Errorf("esErrorReason invalid JSON = %q", got)
	}
}

func TestESMissingIsNotZero(t *testing.T) {
	health := `{"status":"yellow","number_of_nodes":2,"unassigned_shards":null,"active_shards_percent_as_number":101}`
	stats := `{"_nodes":{"failed":0},"indices":{"count":0},"nodes":{"count":{"total":2},"jvm":{"mem":{"heap_max_in_bytes":100}},"fs":{"total_in_bytes":100}}}`
	src := &source{Info: info{Kind: "elasticsearch"}, es: &esClient{base: "https://fixture.invalid", client: &http.Client{Transport: alertMock(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/_cluster/health":
			return mockResponse(200, health)
		case "/_cluster/stats":
			return mockResponse(200, stats)
		}
		t.Fatal("unexpected path")
		return nil, nil
	})}}}
	sample := func() liveSnapshot {
		r := newLiveSnapshot()
		sampleElasticsearch(t.Context(), src, &r)
		alertValues(src.Info.Kind, liveSnapshot{}, &r)
		return r
	}
	missing := sample()
	if v, ok := missing.Values["indices"]; !ok || v != 0 || missing.Values["nodes"] != 2 {
		t.Fatal("lost independent fields")
	}
	for _, k := range []string{"unassignedShards", "activeShardsPercent", "jvmHeapUsedPercent", "diskUsedPercent", "docs", "storeBytes"} {
		if _, ok := missing.Values[k]; ok || missing.Issues[k] == "" {
			t.Errorf("invalid measurement %s", k)
		}
	}
	var report inspectionReport
	report.inspectElasticsearch(t.Context(), src)
	for _, item := range report.Items {
		switch item.Name {
		case "JVM 堆占用（字节）", "磁盘占用（字节）", "未分配分片", "文档数量":
			if item.Status != "unavailable" {
				t.Errorf("incomplete inspection marked %s", item.Status)
			}
		}
	}
	out, err := src.esExec(t.Context(), esCommand{verb: "CLUSTER"})
	if err != nil || esCell(t, out, 0, "unassigned_shards") != nil {
		t.Fatal("missing value in console", err)
	}
	health = `{"status":"green","number_of_nodes":2,"unassigned_shards":0}`
	stats = `{"_nodes":{"failed":0},"nodes":{"count":{"total":2},"jvm":{"mem":{"heap_used_in_bytes":0,"heap_max_in_bytes":100}},"fs":{"total_in_bytes":100,"available_in_bytes":100}}}`
	zero := sample()
	zero.At = missing.At.Add(alertPeriod)
	for _, tc := range []struct {
		key               string
		threshold, before float64
	}{
		{"unassignedShards", 1, 5}, {"jvmHeapUsedPercent", 80, 95}, {"diskUsedPercent", 80, 30},
	} {
		r := alertRule{Kind: src.Info.Kind, alertConfig: alertConfig{Metric: tc.key, Op: ">=", Threshold: tc.threshold}}
		var run alertRuntime
		prev := newLiveSnapshot()
		prev.At = missing.At.Add(-alertPeriod)
		prev.Values[tc.key] = tc.before
		r.evaluate(&run, prev)
		fired := tc.before >= tc.threshold
		if ev := r.evaluate(&run, missing); ev != nil || run.Missing == "" || (run.Fired != nil) != fired {
			t.Fatalf("%s missing changed incident", tc.key)
		}
		if v, ok := zero.Values[tc.key]; !ok || v != 0 {
			t.Fatal("valid zero lost", tc.key)
		}
		if ev := r.evaluate(&run, zero); (fired && (ev == nil || ev.Action != "recovered")) || (!fired && ev != nil) {
			t.Fatal("wrong recovery", tc.key)
		}
	}
	stats = strings.Replace(stats, `"total_in_bytes":100`, `"total_in_bytes":50`, 1)
	stats = strings.ReplaceAll(stats, `"heap_used_in_bytes":0`, `"heap_used_in_bytes":-1`)
	invalid := sample()
	if invalid.Issues["jvmHeapUsedPercent"] == "" || invalid.Issues["diskUsedPercent"] == "" {
		t.Fatal("invalid capacity published")
	}
	stats = `{"nodes":{"count":{"total":2}}}`
	if sample().Issues["stats"] == "" {
		t.Fatal("missing node failure count ignored")
	}
}
