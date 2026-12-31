package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Elasticsearch is exposed through a deliberately small, read-only command
// set. The console never accepts arbitrary REST paths, request bodies or
// scripts; permissions enforced in Elasticsearch remain the security boundary.
var esIndexPattern = regexp.MustCompile(`^[A-Za-z0-9.*_-]{1,256}$`)

func validElasticsearchIndex(name string) error {
	if name == "" || name == "." || name == ".." || strings.HasPrefix(name, "-") || strings.HasPrefix(name, "_") || !esIndexPattern.MatchString(name) {
		return errors.New("索引名或索引模式只能包含字母、数字、点、下划线、星号和连字符，长度 1–256，且不能以 - 或 _ 开头")
	}
	return nil
}

// esVisibleIndex hides dot-prefixed system indices unless the connection
// explicitly targets a dot-prefixed pattern.
func esVisibleIndex(name, pattern string) bool {
	return !strings.HasPrefix(name, ".") || strings.HasPrefix(strings.TrimSpace(pattern), ".")
}

type esClient struct {
	base           string
	client         *http.Client
	user, password string
}

type esHTTPError struct {
	Status int
	Reason string
}

func (e *esHTTPError) Error() string { return fmt.Sprintf("Elasticsearch 返回 HTTP %d", e.Status) }

type esInfo struct {
	ClusterName string `json:"cluster_name"`
	Version     struct {
		Number string `json:"number"`
	} `json:"version"`
}

type esHealth struct {
	ClusterName                 string   `json:"cluster_name"`
	Status                      string   `json:"status"`
	TimedOut                    bool     `json:"timed_out"`
	NumberOfNodes               *int64   `json:"number_of_nodes"`
	NumberOfDataNodes           *int64   `json:"number_of_data_nodes"`
	ActivePrimaryShards         *int64   `json:"active_primary_shards"`
	ActiveShards                *int64   `json:"active_shards"`
	RelocatingShards            *int64   `json:"relocating_shards"`
	InitializingShards          *int64   `json:"initializing_shards"`
	UnassignedShards            *int64   `json:"unassigned_shards"`
	NumberOfPendingTasks        *int64   `json:"number_of_pending_tasks"`
	NumberOfInFlightFetch       *int64   `json:"number_of_in_flight_fetch"`
	ActiveShardsPercentAsNumber *float64 `json:"active_shards_percent_as_number"`
}

type esClusterStats struct {
	NodeResults struct {
		Failed *int `json:"failed"`
	} `json:"_nodes"`
	ClusterUUID string `json:"cluster_uuid"`
	Status      string `json:"status"`
	Indices     struct {
		Count *int64 `json:"count"`
		Docs  struct {
			Count *int64 `json:"count"`
		} `json:"docs"`
		Store struct {
			SizeInBytes *int64 `json:"size_in_bytes"`
		} `json:"store"`
	} `json:"indices"`
	Nodes struct {
		Count struct {
			Total int `json:"total"`
		} `json:"count"`
		JVM struct {
			Mem struct {
				HeapUsedInBytes *int64 `json:"heap_used_in_bytes"`
				HeapMaxInBytes  *int64 `json:"heap_max_in_bytes"`
			} `json:"mem"`
		} `json:"jvm"`
		FS struct {
			TotalInBytes     *int64 `json:"total_in_bytes"`
			AvailableInBytes *int64 `json:"available_in_bytes"`
		} `json:"fs"`
	} `json:"nodes"`
}

type esProperty struct {
	Type       string                `json:"type"`
	Properties map[string]esProperty `json:"properties"`
}

type esMappingResponse map[string]struct {
	Mappings struct {
		Properties map[string]esProperty `json:"properties"`
	} `json:"mappings"`
}

func newESClient(c config) *esClient {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 6 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   6 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConnsPerHost:   4,
	}
	if c.TLS {
		transport.TLSClientConfig = &tls.Config{ServerName: c.Host, MinVersion: tls.VersionTLS12}
	}
	scheme := "http"
	if c.TLS {
		scheme = "https"
	}
	return &esClient{
		base:     scheme + "://" + net.JoinHostPort(c.Host, strconv.Itoa(c.Port)),
		client:   &http.Client{Transport: transport},
		user:     c.User,
		password: c.Password,
	}
}

func (e *esClient) close() {
	e.client.CloseIdleConnections()
}

const esMaxBody = 32 << 20

func (e *esClient) do(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.base+path, nil)
	if err != nil {
		return errors.New("Elasticsearch 请求参数无效")
	}
	req.Header.Set("Accept", "application/json")
	if e.user != "" {
		req.SetBasicAuth(e.user, e.password)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, esMaxBody+1))
	if err != nil {
		return err
	}
	if len(body) > esMaxBody {
		return fmt.Errorf("Elasticsearch 响应超过 %d MiB，请缩小查询范围", esMaxBody>>20)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &esHTTPError{Status: resp.StatusCode, Reason: esErrorReason(body)}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return errors.New("无法解析 Elasticsearch 响应，请确认服务版本和接口兼容性")
	}
	return nil
}

func esErrorReason(body []byte) string {
	var raw struct {
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(body, &raw) != nil || len(raw.Error) == 0 {
		return ""
	}
	var detail struct {
		Reason    string `json:"reason"`
		RootCause []struct {
			Reason string `json:"reason"`
		} `json:"root_cause"`
	}
	reason := ""
	if json.Unmarshal(raw.Error, &detail) == nil {
		reason = detail.Reason
		if len(detail.RootCause) > 0 && detail.RootCause[0].Reason != "" {
			reason = detail.RootCause[0].Reason
		}
	} else {
		_ = json.Unmarshal(raw.Error, &reason)
	}
	reason = strings.Join(strings.Fields(reason), " ")
	if utf8.RuneCountInString(reason) > 160 {
		reason = string([]rune(reason)[:160]) + "…"
	}
	return reason
}

func esExplainError(err error, missing string) error {
	if err == nil {
		return nil
	}
	var status *esHTTPError
	if errors.As(err, &status) {
		switch {
		case status.Status == http.StatusUnauthorized || status.Status == http.StatusForbidden:
			return fmt.Errorf("Elasticsearch 认证或权限不足（HTTP %d）", status.Status)
		case status.Status == http.StatusNotFound:
			if missing != "" {
				return errors.New(missing)
			}
			return errors.New("Elasticsearch 资源不存在")
		case status.Status == http.StatusBadRequest:
			if status.Reason != "" {
				return fmt.Errorf("Elasticsearch 拒绝了请求：%s", status.Reason)
			}
			return errors.New("Elasticsearch 拒绝了请求，请检查索引名和命令参数")
		default:
			return fmt.Errorf("Elasticsearch 请求失败（HTTP %d）", status.Status)
		}
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return errors.New("Elasticsearch 请求超时或已取消")
	}
	var netErr *net.OpError
	if errors.As(err, &netErr) {
		return errors.New("无法连接 Elasticsearch，请检查网络、主机和端口")
	}
	return err
}

func esConnectError(err error) error {
	var status *esHTTPError
	if errors.As(err, &status) {
		if status.Status == http.StatusUnauthorized || status.Status == http.StatusForbidden {
			return errors.New("Elasticsearch 认证失败，请检查用户名和密码")
		}
		return fmt.Errorf("Elasticsearch 连接失败（HTTP %d），请检查服务状态和账号权限", status.Status)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("连接 Elasticsearch 超时，请检查网络、主机、端口和 TLS 配置")
	}
	return errors.New("无法连接 Elasticsearch，请检查网络、主机、端口和 TLS 配置")
}

func (e *esClient) ping(ctx context.Context) error {
	return e.do(ctx, "/", nil)
}

func (e *esClient) info(ctx context.Context) (esInfo, error) {
	var info esInfo
	err := e.do(ctx, "/", &info)
	return info, err
}

func (e *esClient) health(ctx context.Context) (esHealth, error) {
	var health esHealth
	err := e.do(ctx, "/_cluster/health", &health)
	if v := health.ActiveShardsPercentAsNumber; v != nil && (*v < 0 || *v > 100) {
		health.ActiveShardsPercentAsNumber = nil
	}
	if err == nil && health.TimedOut {
		return esHealth{}, errors.New("Elasticsearch 集群健康检查超时，请稍后重试")
	}
	return health, err
}

func (e *esClient) stats(ctx context.Context, expected *int64) (esClusterStats, error) {
	var stats esClusterStats
	err := e.do(ctx, "/_cluster/stats?filter_path=_nodes.failed,cluster_uuid,status,indices.count,indices.docs.count,indices.store.size_in_bytes,nodes.count.total,nodes.jvm.mem.heap_used_in_bytes,nodes.jvm.mem.heap_max_in_bytes,nodes.fs.total_in_bytes,nodes.fs.available_in_bytes", &stats)
	if err == nil && (stats.NodeResults.Failed == nil || *stats.NodeResults.Failed != 0 || stats.Nodes.Count.Total <= 0 || expected != nil && *expected != int64(stats.Nodes.Count.Total)) {
		return esClusterStats{}, errors.New("Elasticsearch 节点统计不完整，请检查节点状态")
	}
	return stats, err
}

func esText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case float64:
		if x == math.Trunc(x) && math.Abs(x) < 1e15 {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	case json.Number:
		return x.String()
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return ""
		}
		return string(b)
	}
}

func esInt(v any) int64 {
	switch x := v.(type) {
	case string:
		n, _ := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return n
	case float64:
		return int64(x)
	case json.Number:
		n, _ := x.Int64()
		return n
	case int:
		return int64(x)
	case int64:
		return x
	default:
		return 0
	}
}

func esFloat(v any) float64 {
	switch x := v.(type) {
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f
	case float64:
		return x
	case json.Number:
		f, _ := x.Float64()
		return f
	case int:
		return float64(x)
	case int64:
		return float64(x)
	default:
		return 0
	}
}

func esFields(names, types []string) []field {
	out := make([]field, len(names))
	for i := range names {
		out[i] = field{Name: names[i], Type: types[i]}
	}
	return out
}

func esBuildResult(cols []field, rows [][]any) result {
	out := result{Columns: cols, Rows: [][]any{}}
	for _, row := range rows {
		if !out.add(row, 1<<30) {
			break
		}
	}
	return out
}

func esFlattenFields(props map[string]esProperty) []field {
	out := []field{}
	var walk func(prefix string, props map[string]esProperty, depth int)
	walk = func(prefix string, props map[string]esProperty, depth int) {
		if depth > 32 {
			return
		}
		names := make([]string, 0, len(props))
		for name := range props {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			p := props[name]
			full := name
			if prefix != "" {
				full = prefix + "." + name
			}
			typ := p.Type
			if typ == "" {
				typ = "object"
			}
			out = append(out, field{Name: full, Type: typ})
			if len(p.Properties) > 0 {
				walk(full, p.Properties, depth+1)
			}
		}
	}
	walk("", props, 0)
	return out
}

func (s *source) esSchema(ctx context.Context) ([]table, error) {
	pattern := strings.TrimSpace(s.Info.Database)
	path := "/_mapping"
	if pattern != "" {
		path = "/" + pattern + "/_mapping"
	}
	var raw esMappingResponse
	if err := s.es.do(ctx, path, &raw); err != nil {
		return nil, esExplainError(err, "索引或索引模式不存在，请检查默认索引设置")
	}
	names := make([]string, 0, len(raw))
	for name := range raw {
		if esVisibleIndex(name, pattern) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	out := []table{}
	total := 0
	for _, name := range names {
		if len(out) >= 5000 {
			return nil, errors.New("索引超过 5000 个，已停止加载结构，请在连接中填写默认索引以缩小范围")
		}
		fields := esFlattenFields(raw[name].Mappings.Properties)
		total += len(fields)
		if total > 20000 {
			return nil, errors.New("字段超过 20000 个，已停止加载结构，仍可手动执行命令")
		}
		out = append(out, table{Name: name, Namespace: "", View: false, Fields: fields, Engine: "elasticsearch"})
	}
	return out, nil
}

type esCommand struct {
	verb  string
	index string
	limit int
}

func esTokens(text string) ([]string, error) {
	var out []string
	var b strings.Builder
	inToken := false
	var quote rune
	escaped := false
	for _, r := range text {
		if escaped {
			switch r {
			case 'n':
				b.WriteRune('\n')
			case 't':
				b.WriteRune('\t')
			case 'r':
				b.WriteRune('\r')
			default:
				b.WriteRune(r)
			}
			escaped = false
			inToken = true
			continue
		}
		if r == '\\' && quote != 0 {
			escaped = true
			inToken = true
			continue
		}
		if quote != 0 {
			if r == quote {
				quote = 0
			} else {
				b.WriteRune(r)
			}
			inToken = true
			continue
		}
		if r == '\'' || r == '"' {
			quote = r
			inToken = true
			continue
		}
		if unicode.IsSpace(r) {
			if inToken {
				out = append(out, b.String())
				b.Reset()
				inToken = false
			}
			continue
		}
		b.WriteRune(r)
		inToken = true
	}
	if escaped {
		return nil, errors.New("命令转义符不完整")
	}
	if quote != 0 {
		return nil, errors.New("命令引号未闭合")
	}
	if inToken {
		out = append(out, b.String())
	}
	for _, token := range out {
		if token == "" {
			return nil, errors.New("命令参数不能为空")
		}
	}
	return out, nil
}

func esParseLimit(args []string, def, max int) (int, []string, error) {
	if len(args) == 0 {
		return def, nil, nil
	}
	if !strings.EqualFold(args[0], "LIMIT") || len(args) < 2 {
		return 0, nil, fmt.Errorf("LIMIT 需为 1–%d 的整数", max)
	}
	n, err := strconv.Atoi(args[1])
	if err != nil || n < 1 || n > max {
		return 0, nil, fmt.Errorf("LIMIT 需为 1–%d 的整数", max)
	}
	return n, args[2:], nil
}

func parseElasticsearch(text string) (esCommand, error) {
	text = strings.TrimSpace(text)
	if len(text) > 4096 {
		return esCommand{}, errors.New("Elasticsearch 命令过长，请精简后重试")
	}
	if strings.ContainsRune(text, 0) {
		return esCommand{}, errors.New("命令包含无效字符")
	}
	for {
		trimmed := strings.TrimSpace(text)
		if trimmed == "" {
			return esCommand{}, errors.New("命令不能为空")
		}
		if strings.HasSuffix(trimmed, ";") {
			text = strings.TrimSpace(strings.TrimSuffix(trimmed, ";"))
			continue
		}
		break
	}
	tokens, err := esTokens(text)
	if err != nil {
		return esCommand{}, err
	}
	if len(tokens) == 0 {
		return esCommand{}, errors.New("命令不能为空")
	}
	verb := strings.ToUpper(tokens[0])
	args := tokens[1:]
	usage := errors.New("命令用法有误，请输入 HELP 查看 Elasticsearch 支持的命令")
	cmd := esCommand{}
	switch verb {
	case "HELP":
		if len(args) != 0 {
			return esCommand{}, usage
		}
		cmd.verb = "HELP"
	case "CLUSTER":
		if len(args) != 0 {
			return esCommand{}, usage
		}
		cmd.verb = "CLUSTER"
	case "NODES":
		if len(args) != 0 {
			return esCommand{}, usage
		}
		cmd.verb = "NODES"
	case "INDICES", "CAT":
		if verb == "CAT" {
			if len(args) == 0 || !strings.EqualFold(args[0], "INDICES") {
				return esCommand{}, errors.New("CAT 目前仅支持 CAT INDICES [LIMIT n]")
			}
			args = args[1:]
		}
		limit, rest, err := esParseLimit(args, 100, 1000)
		if err != nil {
			return esCommand{}, err
		}
		if len(rest) != 0 {
			return esCommand{}, errors.New("INDICES 用法：CAT INDICES [LIMIT n]（LIMIT 1–1000）")
		}
		cmd = esCommand{verb: "INDICES", limit: limit}
	case "SEARCH":
		index := ""
		if len(args) > 0 && !strings.EqualFold(args[0], "LIMIT") {
			index = args[0]
			args = args[1:]
		}
		limit, rest, err := esParseLimit(args, 10, 100)
		if err != nil {
			return esCommand{}, err
		}
		if len(rest) != 0 {
			return esCommand{}, errors.New("SEARCH 用法：SEARCH <index> [LIMIT n]（LIMIT 1–100）")
		}
		if index != "" {
			if err := validElasticsearchIndex(index); err != nil {
				return esCommand{}, err
			}
		}
		cmd = esCommand{verb: "SEARCH", index: index, limit: limit}
	case "COUNT", "MAPPING":
		if len(args) > 1 {
			return esCommand{}, usage
		}
		if len(args) == 1 {
			if err := validElasticsearchIndex(args[0]); err != nil {
				return esCommand{}, err
			}
			cmd.index = args[0]
		}
		cmd.verb = verb
	default:
		return esCommand{}, errors.New("不支持的 Elasticsearch 命令，请输入 HELP 查看支持的命令")
	}
	return cmd, nil
}

func (s *source) esResolveIndex(index string) (string, error) {
	if index == "" {
		index = strings.TrimSpace(s.Info.Database)
	}
	if index == "" {
		return "", errors.New("请指定索引名，或先在连接中填写默认索引")
	}
	if err := validElasticsearchIndex(index); err != nil {
		return "", err
	}
	return index, nil
}

func esSourceText(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		return string(raw)
	}
	return b.String()
}

// COUNT and SEARCH can return HTTP 200 even when some shards failed. Never
// report a partial count as a total or a partial search as an empty result.
type esQueryStatus struct {
	TimedOut        bool `json:"timed_out"`
	TerminatedEarly bool `json:"terminated_early"`
	Shards          struct {
		Failed *int `json:"failed"`
	} `json:"_shards"`
}

func (s esQueryStatus) check() error {
	switch {
	case s.TimedOut:
		return errors.New("Elasticsearch 查询超时，结果不完整，请缩小查询范围后重试")
	case s.TerminatedEarly:
		return errors.New("Elasticsearch 查询提前终止，结果不完整")
	case s.Shards.Failed == nil || *s.Shards.Failed < 0:
		return errors.New("Elasticsearch 响应中缺少有效的分片状态")
	case *s.Shards.Failed > 0:
		return fmt.Errorf("Elasticsearch 有 %d 个分片查询失败，结果不完整，请检查分片状态", *s.Shards.Failed)
	}
	return nil
}

func (s *source) esExec(ctx context.Context, cmd esCommand) (result, error) {
	out := result{Columns: []field{}, Rows: [][]any{}}
	switch cmd.verb {
	case "HELP":
		rows := [][]any{}
		for _, row := range [][2]string{
			{"HELP", "显示 Elasticsearch 支持的命令"},
			{"CLUSTER", "查看集群健康状态、节点数与分片统计"},
			{"NODES", "查看节点角色、版本与 CPU / 堆 / 磁盘占用"},
			{"CAT INDICES [LIMIT n]", "列出用户索引及文档数、存储占用（默认 100，LIMIT 1–1000）"},
			{"MAPPING <index>", "查看索引字段映射（默认使用连接中的默认索引）"},
			{"COUNT <index>", "统计索引文档数量（默认使用连接中的默认索引）"},
			{"SEARCH <index> [LIMIT n]", "抽样查看文档（默认 10 条，LIMIT 1–100）"},
		} {
			rows = append(rows, []any{row[0], row[1]})
		}
		return esBuildResult(esFields([]string{"命令", "说明"}, []string{"String", "String"}), rows), nil
	case "CLUSTER":
		h, err := s.es.health(ctx)
		if err != nil {
			return out, esExplainError(err, "无法读取 Elasticsearch 集群健康状态")
		}
		cols := esFields([]string{"cluster", "status", "nodes", "data_nodes", "active_primary_shards", "active_shards", "relocating_shards", "initializing_shards", "unassigned_shards", "pending_tasks", "active_shards_percent"},
			[]string{"String", "String", "Int64", "Int64", "Int64", "Int64", "Int64", "Int64", "Int64", "Int64", "Float64"})
		rows := [][]any{{h.ClusterName, h.Status, esCellNumber(h.NumberOfNodes), esCellNumber(h.NumberOfDataNodes), esCellNumber(h.ActivePrimaryShards), esCellNumber(h.ActiveShards), esCellNumber(h.RelocatingShards), esCellNumber(h.InitializingShards), esCellNumber(h.UnassignedShards), esCellNumber(h.NumberOfPendingTasks), esCellNumber(h.ActiveShardsPercentAsNumber)}}
		return esBuildResult(cols, rows), nil
	case "NODES":
		var raw []map[string]any
		if err := s.es.do(ctx, "/_cat/nodes?format=json&bytes=b&h=name,node.role,master,version,heap.percent,ram.percent,disk.used_percent,cpu&s=name", &raw); err != nil {
			return out, esExplainError(err, "无法读取 Elasticsearch 节点列表")
		}
		sort.SliceStable(raw, func(i, j int) bool { return esText(raw[i]["name"]) < esText(raw[j]["name"]) })
		rows := make([][]any, 0, len(raw))
		for _, row := range raw {
			rows = append(rows, []any{
				esText(row["name"]), esText(row["node.role"]), esText(row["master"]), esText(row["version"]),
				esFloat(row["heap.percent"]), esFloat(row["ram.percent"]), esFloat(row["disk.used_percent"]), esFloat(row["cpu"]),
			})
		}
		cols := esFields([]string{"name", "roles", "master", "version", "heap_percent", "ram_percent", "disk_used_percent", "cpu"},
			[]string{"String", "String", "String", "String", "Float64", "Float64", "Float64", "Float64"})
		return esBuildResult(cols, rows), nil
	case "INDICES":
		var raw []map[string]any
		if err := s.es.do(ctx, "/_cat/indices?format=json&bytes=b&s=index&h=index,health,status,docs.count,store.size,pri,rep", &raw); err != nil {
			return out, esExplainError(err, "无法读取 Elasticsearch 索引列表")
		}
		sort.SliceStable(raw, func(i, j int) bool { return esText(raw[i]["index"]) < esText(raw[j]["index"]) })
		limit := cmd.limit
		if limit == 0 {
			limit = 100
		}
		rows := make([][]any, 0, min(len(raw), limit))
		truncated := false
		for _, row := range raw {
			name := esText(row["index"])
			if name == "" || strings.HasPrefix(name, ".") {
				continue
			}
			if len(rows) >= limit {
				truncated = true
				break
			}
			rows = append(rows, []any{name, esText(row["health"]), esText(row["status"]), esInt(row["docs.count"]), esInt(row["store.size"]), esInt(row["pri"]), esInt(row["rep"])})
		}
		out = esBuildResult(esFields([]string{"index", "health", "status", "docs", "store_bytes", "primaries", "replicas"},
			[]string{"String", "String", "String", "Int64", "Int64", "Int64", "Int64"}), rows)
		out.Truncated = out.Truncated || truncated
		return out, nil
	case "MAPPING":
		index, err := s.esResolveIndex(cmd.index)
		if err != nil {
			return out, err
		}
		var raw esMappingResponse
		if err := s.es.do(ctx, "/"+index+"/_mapping", &raw); err != nil {
			return out, esExplainError(err, "索引不存在或没有映射："+index)
		}
		if len(raw) == 0 {
			return out, errors.New("索引不存在或没有映射：" + index)
		}
		names := make([]string, 0, len(raw))
		for name := range raw {
			if esVisibleIndex(name, index) {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		rows := [][]any{}
		truncated := false
		for _, name := range names {
			for _, f := range esFlattenFields(raw[name].Mappings.Properties) {
				if len(rows) >= 20000 {
					truncated = true
					break
				}
				rows = append(rows, []any{name, f.Name, f.Type})
			}
			if truncated {
				break
			}
		}
		out = esBuildResult(esFields([]string{"index", "field", "type"}, []string{"String", "String", "String"}), rows)
		out.Truncated = out.Truncated || truncated
		return out, nil
	case "COUNT":
		index, err := s.esResolveIndex(cmd.index)
		if err != nil {
			return out, err
		}
		var raw struct {
			esQueryStatus
			Count *int64 `json:"count"`
		}
		if err := s.es.do(ctx, "/"+index+"/_count", &raw); err != nil {
			return out, esExplainError(err, "索引不存在："+index)
		}
		if err := raw.check(); err != nil {
			return out, err
		}
		if raw.Count == nil || *raw.Count < 0 {
			return out, errors.New("Elasticsearch 响应中缺少有效的文档数量")
		}
		return esBuildResult(esFields([]string{"count"}, []string{"Int64"}), [][]any{{*raw.Count}}), nil
	case "SEARCH":
		index, err := s.esResolveIndex(cmd.index)
		if err != nil {
			return out, err
		}
		limit := cmd.limit
		if limit == 0 {
			limit = 10
		}
		var raw struct {
			esQueryStatus
			Hits struct {
				Hits []struct {
					Index  string          `json:"_index"`
					ID     string          `json:"_id"`
					Source json.RawMessage `json:"_source"`
				} `json:"hits"`
			} `json:"hits"`
		}
		path := "/" + index + "/_search?size=" + strconv.Itoa(limit) + "&track_total_hits=false"
		if err := s.es.do(ctx, path, &raw); err != nil {
			return out, esExplainError(err, "索引不存在："+index)
		}
		if err := raw.check(); err != nil {
			return out, err
		}
		if raw.Hits.Hits == nil {
			return out, errors.New("Elasticsearch 响应中缺少搜索结果列表")
		}
		rows := make([][]any, 0, len(raw.Hits.Hits))
		for _, hit := range raw.Hits.Hits {
			rows = append(rows, []any{hit.Index, hit.ID, esSourceText(hit.Source)})
		}
		return esBuildResult(esFields([]string{"_index", "_id", "_source"}, []string{"String", "String", "String"}), rows), nil
	}
	return out, errors.New("不支持的 Elasticsearch 命令，请输入 HELP 查看支持的命令")
}

func esStatusValue(status string) (float64, bool) {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "red":
		return 0, true
	case "yellow":
		return 1, true
	case "green":
		return 2, true
	default:
		return 0, false
	}
}

// Absent and null fields are not measurements. Preserve an explicit zero,
// publish the other independent metrics and withhold only invalid readings.
func esCellNumber[T int64 | float64](v *T) any {
	if v == nil || *v < 0 {
		return nil
	}
	return *v
}

func esSize(value, capacity *int64, available bool) (int64, int64) {
	if value == nil || capacity == nil || *capacity <= 0 || *value < 0 || *value > *capacity {
		return 0, 0
	}
	if available {
		return *capacity - *value, *capacity
	}
	return *value, *capacity
}

func (s esClusterStats) heapUsage() (int64, int64) {
	mem := s.Nodes.JVM.Mem
	return esSize(mem.HeapUsedInBytes, mem.HeapMaxInBytes, false)
}
func (s esClusterStats) diskUsage() (int64, int64) {
	return esSize(s.Nodes.FS.AvailableInBytes, s.Nodes.FS.TotalInBytes, true)
}

func sampleElasticsearch(ctx context.Context, src *source, r *liveSnapshot) {
	health, err := src.es.health(ctx)
	if err != nil {
		r.Issues["metrics"] = "无法读取 Elasticsearch 集群健康状态，请检查 monitor 权限和采集超时"
		return
	}
	const missing = "Elasticsearch 指标缺失或超出有效范围"
	count := func(key string, v *int64) {
		if v == nil || *v < 0 {
			r.Issues[key] = missing
			return
		}
		r.Values[key] = float64(*v)
	}
	if value, ok := esStatusValue(health.Status); ok {
		r.Values["clusterStatus"] = value
	} else {
		r.Issues["clusterStatus"] = missing
	}
	count("nodes", health.NumberOfNodes)
	count("dataNodes", health.NumberOfDataNodes)
	count("activeShards", health.ActiveShards)
	count("unassignedShards", health.UnassignedShards)
	count("relocatingShards", health.RelocatingShards)
	count("initializingShards", health.InitializingShards)
	count("pendingTasks", health.NumberOfPendingTasks)
	if v := health.ActiveShardsPercentAsNumber; v != nil {
		r.Values["activeShardsPercent"] = *v
	} else {
		r.Issues["activeShardsPercent"] = missing
	}
	stats, err := src.es.stats(ctx, health.NumberOfNodes)
	if err != nil {
		r.Issues["stats"] = "无法读取 Elasticsearch 集群统计，请检查 monitor 权限和采集超时"
		r.Epoch = src.endpoint
		return
	}
	count("indices", stats.Indices.Count)
	count("docs", stats.Indices.Docs.Count)
	count("storeBytes", stats.Indices.Store.SizeInBytes)
	ratio := func(key string, used, total int64) {
		if total <= 0 {
			r.Issues[key] = missing
			return
		}
		r.Values[key] = 100 * float64(used) / float64(total)
	}
	used, total := stats.heapUsage()
	ratio("jvmHeapUsedPercent", used, total)
	used, total = stats.diskUsage()
	ratio("diskUsedPercent", used, total)
	r.Epoch = stats.ClusterUUID
	if r.Epoch == "" {
		r.Epoch = src.endpoint
	}
}
