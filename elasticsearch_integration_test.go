package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Elasticsearch integration tests run against a real read-only console
// endpoint and create/delete their own indices (default http://127.0.0.1:19200).
// Enable with DATADECK_TEST_ES=1. Override the endpoint with
// DATADECK_TEST_ES_URL and optional Basic credentials with
// DATADECK_TEST_ES_USER / DATADECK_TEST_ES_PASSWORD.

func esTestConfig(t *testing.T) config {
	t.Helper()
	raw := os.Getenv("DATADECK_TEST_ES_URL")
	if raw == "" {
		raw = "http://127.0.0.1:19200"
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		t.Fatal("invalid DATADECK_TEST_ES_URL")
	}
	portText := u.Port()
	if portText == "" {
		portText = "9200"
		if u.Scheme == "https" {
			portText = "443"
		}
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal("invalid DATADECK_TEST_ES_URL port")
	}
	return config{
		Kind: "elasticsearch", Name: "es-test", Host: u.Hostname(), Port: port, TLS: u.Scheme == "https",
		User: os.Getenv("DATADECK_TEST_ES_USER"), Password: os.Getenv("DATADECK_TEST_ES_PASSWORD"),
	}
}

func esTestRequest(c *esClient, method, path, contentType, body string) (int, []byte, error) {
	req, err := http.NewRequest(method, c.base+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if body != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if c.user != "" {
		req.SetBasicAuth(c.user, c.password)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, data, err
}

func esTestSeed(t *testing.T, c *esClient, method, path, contentType, body string) {
	t.Helper()
	status, data, err := esTestRequest(c, method, path, contentType, body)
	if err != nil {
		t.Fatalf("seed %s %s: %v", method, path, err)
	}
	if status < 200 || status >= 300 {
		t.Fatalf("seed %s %s: HTTP %d %s", method, path, status, strings.TrimSpace(string(data)))
	}
	if strings.Contains(string(data), `"errors":true`) {
		t.Fatalf("seed %s %s reported errors: %s", method, path, strings.TrimSpace(string(data)))
	}
}

func esRun(t *testing.T, src *source, text string) result {
	t.Helper()
	out, err := src.run(context.Background(), query{Text: text, Timeout: 15, Limit: 500})
	if err != nil {
		t.Fatalf("run %q: %v", text, err)
	}
	return out
}

func esCol(t *testing.T, out result, name string) int {
	t.Helper()
	for i, c := range out.Columns {
		if c.Name == name {
			return i
		}
	}
	t.Fatalf("result has no column %q: %+v", name, out.Columns)
	return -1
}

func esCell(t *testing.T, out result, row int, name string) any {
	t.Helper()
	if row >= len(out.Rows) {
		t.Fatalf("result has %d rows, want row %d", len(out.Rows), row)
	}
	return out.Rows[row][esCol(t, out, name)]
}

func esFindRow(t *testing.T, out result, col string, value any) int {
	t.Helper()
	idx := esCol(t, out, col)
	for i, row := range out.Rows {
		if fmt.Sprint(row[idx]) == fmt.Sprint(value) {
			return i
		}
	}
	t.Fatalf("result has no row with %s=%v", col, value)
	return -1
}

func TestElasticsearchIntegration(t *testing.T) {
	if os.Getenv("DATADECK_TEST_ES") != "1" {
		t.Skip("set DATADECK_TEST_ES=1 with a reachable Elasticsearch 8.x endpoint to run")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cfg := esTestConfig(t)
	admin, err := openSource(ctx, cfg)
	if err != nil {
		t.Fatalf("open admin: %v", err)
	}
	defer admin.close()
	prefix := "dd_" + strings.ToLower(rand.Text()) + "_"
	ordersIndex, logsIndex := prefix+"orders", prefix+"logs"
	cleanup := func(index string) {
		if status, _, err := esTestRequest(admin.es, http.MethodDelete, "/"+index, "", ""); err != nil || status != 200 {
			t.Errorf("cleanup temporary index: HTTP %d", status)
		}
	}

	ordersMapping := `{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"properties":{"order_id":{"type":"keyword"},"status":{"type":"keyword"},"amount":{"type":"double"},"customer":{"properties":{"name":{"type":"keyword"},"city":{"type":"keyword"}}},"created_at":{"type":"date"},"note":{"type":"text"}}}}`
	logsMapping := `{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"properties":{"level":{"type":"keyword"},"message":{"type":"text"},"ts":{"type":"date"}}}}`
	esTestSeed(t, admin.es, http.MethodPut, "/"+ordersIndex, "application/json", ordersMapping)
	defer cleanup(ordersIndex)
	esTestSeed(t, admin.es, http.MethodPut, "/"+logsIndex, "application/json", logsMapping)
	defer cleanup(logsIndex)
	bulk := strings.Join([]string{
		`{"index":{"_index":"` + ordersIndex + `","_id":"1"}}`,
		`{"order_id":"A001","status":"paid","amount":99.5,"customer":{"name":"alice","city":"shanghai"},"created_at":"2026-01-01T10:00:00Z","note":"first"}`,
		`{"index":{"_index":"` + ordersIndex + `","_id":"2"}}`,
		`{"order_id":"A002","status":"pending","amount":20,"customer":{"name":"bob","city":"beijing"},"created_at":"2026-01-02T11:30:00Z","note":"second"}`,
		`{"index":{"_index":"` + ordersIndex + `","_id":"3"}}`,
		`{"order_id":"A003","status":"paid","amount":150.25,"customer":{"name":"carol","city":"shanghai"},"created_at":"2026-01-03T09:15:00Z","note":"third"}`,
		`{"index":{"_index":"` + logsIndex + `","_id":"l1"}}`,
		`{"level":"info","message":"boot","ts":"2026-01-01T00:00:00Z"}`,
		"",
	}, "\n")
	esTestSeed(t, admin.es, http.MethodPost, "/_bulk?refresh=true", "application/x-ndjson", bulk)

	// Schema: non-dot indices only, flattened mappings and deterministic order.
	tables, err := admin.schema(ctx)
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	var orders, logs *table
	for i := range tables {
		switch tables[i].Name {
		case ordersIndex:
			orders = &tables[i]
		case logsIndex:
			logs = &tables[i]
		default:
			if strings.HasPrefix(tables[i].Name, ".") {
				t.Errorf("system index leaked into schema: %q", tables[i].Name)
			}
		}
	}
	if orders == nil || logs == nil || orders.Namespace != "" || orders.Engine != "elasticsearch" {
		t.Fatalf("schema missing demo indices: %+v", tables)
	}
	fields := map[string]string{}
	for _, f := range orders.Fields {
		fields[f.Name] = f.Type
	}
	for name, wantType := range map[string]string{"order_id": "keyword", "amount": "double", "customer": "object", "customer.name": "keyword", "customer.city": "keyword", "created_at": "date", "note": "text"} {
		if fields[name] != wantType {
			t.Errorf("dd_orders field %q type = %q, want %q", name, fields[name], wantType)
		}
	}

	// A configured default index narrows schema loading and index-less commands.
	indexCfg := cfg
	indexCfg.Name, indexCfg.Database = "es-orders", ordersIndex
	indexed, err := openSource(ctx, indexCfg)
	if err != nil {
		t.Fatalf("open with default index: %v", err)
	}
	defer indexed.close()
	one, err := indexed.schema(ctx)
	if err != nil || len(one) != 1 || one[0].Name != ordersIndex {
		t.Fatalf("schema with default index = %+v, %v", one, err)
	}

	if out := esRun(t, indexed, "COUNT"); len(out.Rows) != 1 || esCell(t, out, 0, "count") != int64(3) {
		t.Fatalf("COUNT default index = %+v", out)
	}
	if out := esRun(t, indexed, "COUNT "+logsIndex); len(out.Rows) != 1 || esCell(t, out, 0, "count") != int64(1) {
		t.Fatalf("COUNT dd_logs = %+v", out)
	}
	if _, err := admin.run(ctx, query{Text: "COUNT"}); err == nil || !strings.Contains(err.Error(), "请指定索引名") {
		t.Errorf("COUNT without index = %v, want default-index error", err)
	}

	// HELP is fixed and read-only.
	help := esRun(t, admin, "HELP")
	if len(help.Rows) != 7 || help.Rows[0][0] != "HELP" || help.Columns[1].Name != "说明" {
		t.Fatalf("HELP = %+v", help)
	}

	// CLUSTER, NODES and CAT INDICES.
	health, err := admin.es.health(ctx)
	if err != nil {
		t.Fatalf("health: %v", err)
	}
	info, err := admin.es.info(ctx)
	if err != nil {
		t.Fatalf("info: %v", err)
	}
	cluster := esRun(t, admin, "CLUSTER")
	if esCell(t, cluster, 0, "cluster") != health.ClusterName || health.ClusterName == "" {
		t.Fatalf("CLUSTER cluster name = %v, want %q", esCell(t, cluster, 0, "cluster"), health.ClusterName)
	}
	if health.NumberOfNodes == nil || health.NumberOfDataNodes == nil || health.UnassignedShards == nil || health.RelocatingShards == nil || health.InitializingShards == nil || health.ActiveShards == nil || health.ActiveShardsPercentAsNumber == nil {
		t.Fatal("incomplete cluster health fixture")
	}
	if esCell(t, cluster, 0, "status") != strings.ToLower(health.Status) || esCell(t, cluster, 0, "nodes") != *health.NumberOfNodes || esCell(t, cluster, 0, "data_nodes") != *health.NumberOfDataNodes || esCell(t, cluster, 0, "unassigned_shards") != *health.UnassignedShards || esCell(t, cluster, 0, "relocating_shards") != *health.RelocatingShards || esCell(t, cluster, 0, "initializing_shards") != *health.InitializingShards {
		t.Fatalf("CLUSTER = %+v, health = %+v", cluster.Rows, health)
	}
	// Pending tasks can change on every cluster-state publication, including
	// between the two requests above. Verify exact field mapping in a fixture.
	if v, ok := esCell(t, cluster, 0, "pending_tasks").(int64); !ok || v < 0 {
		t.Fatalf("invalid pending_tasks: %v", esCell(t, cluster, 0, "pending_tasks"))
	}
	if v, ok := esCell(t, cluster, 0, "active_shards").(int64); !ok || v != *health.ActiveShards || v < 2 {
		t.Fatalf("CLUSTER active_shards = %v", esCell(t, cluster, 0, "active_shards"))
	}
	if v, ok := esCell(t, cluster, 0, "active_shards_percent").(float64); !ok || v != *health.ActiveShardsPercentAsNumber {
		t.Fatalf("CLUSTER active_shards_percent = %v, want %v", esCell(t, cluster, 0, "active_shards_percent"), health.ActiveShardsPercentAsNumber)
	}
	nodes := esRun(t, admin, "NODES")
	if int64(len(nodes.Rows)) != *health.NumberOfNodes || *health.NumberOfNodes == 0 || esCell(t, nodes, 0, "version") != info.Version.Number || esCell(t, nodes, 0, "name") == "" || esCell(t, nodes, 0, "roles") == "" {
		t.Fatalf("NODES = %+v", nodes)
	}
	if v, ok := esCell(t, nodes, 0, "heap_percent").(float64); !ok || v <= 0 {
		t.Fatalf("NODES heap_percent = %v", esCell(t, nodes, 0, "heap_percent"))
	}
	indices := esRun(t, admin, "CAT INDICES")
	if len(indices.Rows) < 2 {
		t.Fatalf("CAT INDICES rows = %d, want 2: %+v", len(indices.Rows), indices)
	}
	orderRow := esFindRow(t, indices, "index", ordersIndex)
	if esCell(t, indices, orderRow, "docs") != int64(3) || esCell(t, indices, orderRow, "health") != "green" || esCell(t, indices, orderRow, "status") != "open" || esCell(t, indices, orderRow, "primaries") != int64(1) || esCell(t, indices, orderRow, "replicas") != int64(0) {
		t.Fatalf("CAT INDICES dd_orders = %+v", indices.Rows[orderRow])
	}
	if v, ok := esCell(t, indices, orderRow, "store_bytes").(int64); !ok || v <= 0 {
		t.Fatalf("CAT INDICES store_bytes = %v", esCell(t, indices, orderRow, "store_bytes"))
	}
	limited := esRun(t, admin, "cat indices limit 1")
	if len(limited.Rows) != 1 || !limited.Truncated {
		t.Fatalf("CAT INDICES LIMIT 1 = %+v", limited)
	}

	// MAPPING and SEARCH.
	mapping := esRun(t, admin, "MAPPING "+ordersIndex)
	if esCell(t, mapping, esFindRow(t, mapping, "field", "customer.name"), "type") != "keyword" || esCell(t, mapping, esFindRow(t, mapping, "field", "amount"), "type") != "double" {
		t.Fatalf("MAPPING dd_orders = %+v", mapping)
	}
	if _, ok := esCell(t, mapping, esFindRow(t, mapping, "field", "customer.name"), "index").(string); !ok {
		t.Fatalf("MAPPING index column = %+v", mapping.Columns)
	}
	search := esRun(t, admin, "SEARCH "+ordersIndex+" LIMIT 2")
	if len(search.Rows) != 2 {
		t.Fatalf("SEARCH LIMIT 2 rows = %d", len(search.Rows))
	}
	for _, row := range search.Rows {
		if row[esCol(t, search, "_index")] != ordersIndex || row[esCol(t, search, "_id")] == "" {
			t.Errorf("SEARCH row = %+v", row)
		}
		var doc map[string]any
		if err := json.Unmarshal([]byte(fmt.Sprint(row[esCol(t, search, "_source")])), &doc); err != nil {
			t.Errorf("SEARCH _source is not compact JSON: %v", err)
		}
		if doc["order_id"] == nil {
			t.Errorf("SEARCH _source missing order_id: %+v", doc)
		}
	}
	wild := esRun(t, admin, "SEARCH "+prefix+"* LIMIT 10")
	if len(wild.Rows) != 4 {
		t.Fatalf("SEARCH dd_* rows = %d, want 4: %+v", len(wild.Rows), wild)
	}
	seen := map[string]bool{}
	for _, row := range wild.Rows {
		seen[fmt.Sprint(row[esCol(t, wild, "_index")])] = true
	}
	if !seen[ordersIndex] || !seen[logsIndex] {
		t.Fatalf("SEARCH dd_* indices = %+v", seen)
	}
	if out := esRun(t, indexed, "SEARCH LIMIT 1"); len(out.Rows) != 1 {
		t.Fatalf("SEARCH default index LIMIT 1 = %+v", out)
	}
	if out := esRun(t, indexed, "MAPPING"); len(out.Rows) == 0 || len(out.Columns) != 3 {
		t.Fatalf("MAPPING default index = %+v", out)
	}

	// Rejects anything outside the read-only command grammar, including index
	// names that could escape the validated REST path.
	for _, text := range []string{
		"DELETE dd_orders", "GET /_search", "POST dd_orders/_doc", "CAT NODES", "CAT INDICES LIMIT 1001",
		"SEARCH dd_orders LIMIT 101", "SEARCH ../etc", "SEARCH _internal", "COUNT " + prefix + "missing",
		"MAPPING " + prefix + "missing", "CLUSTER; HELP", "SEARCH dd_orders extra",
	} {
		if out, err := admin.run(ctx, query{Text: text, Timeout: 15}); err == nil {
			t.Errorf("run(%q) succeeded unexpectedly: %+v", text, out)
		}
	}
	if _, err := admin.run(ctx, query{Text: "COUNT " + prefix + "missing"}); err == nil || !strings.Contains(err.Error(), "索引不存在") {
		t.Errorf("COUNT missing index error = %v, want friendly not-found", err)
	}
	if out := esRun(t, admin, "COUNT "+ordersIndex); esCell(t, out, 0, "count") != int64(3) {
		t.Fatalf("rejected commands must not change data: %+v", out)
	}

	// Live sampling, performance history capacity, version and inspection.
	snap := admin.collectLive(ctx, sampleSummary)
	if snap.Issues["connection"] != "" || snap.Issues["metrics"] != "" || snap.Issues["stats"] != "" {
		t.Fatalf("live issues = %+v", snap.Issues)
	}
	for key, min := range map[string]float64{"latency": 0, "nodes": 1, "dataNodes": 1, "indices": 2, "docs": 4, "storeBytes": 1, "activeShards": 2, "jvmHeapUsedPercent": 0.001, "diskUsedPercent": 0.001, "activeShardsPercent": 0.001} {
		v, ok := snap.Values[key]
		if !ok || (min > 0 && v < min) || (min == 0 && key == "latency" && v <= 0) {
			t.Errorf("live value %s = %v (present=%v), want >= %v", key, v, ok, min)
		}
	}
	if want, ok := esStatusValue(health.Status); !ok || snap.Values["clusterStatus"] != want {
		t.Errorf("live clusterStatus = %v, want %v (health status %q)", snap.Values["clusterStatus"], want, health.Status)
	}
	if len(snap.Sessions) != 0 || len(snap.Slow) != 0 {
		t.Errorf("elasticsearch live snapshot must not invent sessions: %+v", snap)
	}
	perf := samplePerformance(ctx, admin)
	if perf.Issues["capacity"] != "" || perf.Values["capacity"] != perf.Values["storeBytes"] || perf.Values["capacity"] <= 0 {
		t.Fatalf("performance capacity = %v, storeBytes = %v, issues = %+v", perf.Values["capacity"], perf.Values["storeBytes"], perf.Issues)
	}
	if v := serverVersion(ctx, admin); v != info.Version.Number {
		t.Errorf("serverVersion = %q, want %q", v, info.Version.Number)
	}
	report := inspectSource(ctx, admin, "test")
	items := map[string]inspectionItem{}
	for _, item := range report.Items {
		items[item.Name] = item
	}
	for _, name := range []string{"集群状态", "节点数量", "活跃分片", "未分配分片", "重定位/初始化分片", "索引数量", "文档数量", "JVM 堆占用（字节）", "磁盘占用（字节）"} {
		item, ok := items[name]
		if !ok {
			t.Errorf("inspection missing %q", name)
			continue
		}
		if item.Status == "unavailable" {
			t.Errorf("inspection %q unavailable: %s", name, item.Note)
		}
	}
	wantStatus, wantItem := "ok", "green"
	if strings.EqualFold(health.Status, "yellow") {
		wantStatus, wantItem = "warning", "yellow"
	} else if strings.EqualFold(health.Status, "red") {
		wantStatus, wantItem = "critical", "red"
	}
	if items["集群状态"].Status != wantStatus || items["集群状态"].Value != wantItem {
		t.Errorf("inspection cluster status = %+v, want status=%s value=%s", items["集群状态"], wantStatus, wantItem)
	}
	wantUnassigned := "ok"
	if health.UnassignedShards != nil && *health.UnassignedShards > 0 {
		wantUnassigned = "warning"
		if wantItem == "red" {
			wantUnassigned = "critical"
		}
	}
	if items["未分配分片"].Status != wantUnassigned || items["节点数量"].Status != "ok" {
		t.Errorf("inspection node/shard items = %+v / %+v", items["节点数量"], items["未分配分片"])
	}
}
