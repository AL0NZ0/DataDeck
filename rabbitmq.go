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
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// RabbitMQ support is strictly read-only: it talks to the Management HTTP API
// with GET requests only. Every command accepted by parseRabbit is a metadata
// query; nothing here can publish, purge, delete or acknowledge messages.
// The queue "get" endpoint (/api/queues/.../get) is never called because it
// changes delivery state.

const (
	rabbitDefaultLimit = 200
	rabbitMaxLimit     = 1000
	rabbitMaxQueues    = 5000
	rabbitBodyLimit    = 8 << 20
	rabbitMaxSessions  = 200
)

type rabbitCommand struct {
	action   string  // help, list, queue, overview, alarms
	kind     string  // QUEUES, CONNECTIONS, ... for action=list
	vhost    string  // "" means all vhosts (or the default vhost for action=queue)
	name     string  // queue name for action=queue
	exchange *string // BINDINGS: nil means all, "" means the default exchange
}

type rabbitConn struct {
	base     string
	client   *http.Client
	user     string
	password string
}

// rabbitStatusError carries only the HTTP status; response bodies may contain
// broker internals and are never surfaced to the user.
type rabbitStatusError struct{ Code int }

func (e *rabbitStatusError) Error() string {
	return fmt.Sprintf("RabbitMQ 管理接口返回 HTTP %d", e.Code)
}

func newRabbitConn(c config) (*rabbitConn, error) {
	scheme := "http"
	if c.TLS {
		scheme = "https"
	}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 6 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   6 * time.Second,
		ResponseHeaderTimeout: 12 * time.Second,
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConnsPerHost:   4,
	}
	if c.TLS {
		transport.TLSClientConfig = &tls.Config{ServerName: c.Host, MinVersion: tls.VersionTLS12}
	}
	return &rabbitConn{
		base:     scheme + "://" + net.JoinHostPort(c.Host, strconv.Itoa(c.Port)),
		client:   &http.Client{Transport: transport, Timeout: 15 * time.Second},
		user:     c.User,
		password: c.Password,
	}, nil
}

func (r *rabbitConn) close() {
	if r == nil || r.client == nil {
		return
	}
	r.client.CloseIdleConnections()
}

// rabbitExplainError turns transport and status failures into short Chinese
// messages. The raw response body, URL and credentials are never included.
func rabbitExplainError(err error, notFound string) error {
	if err == nil {
		return nil
	}
	var status *rabbitStatusError
	if errors.As(err, &status) {
		switch {
		case status.Code == http.StatusUnauthorized || status.Code == http.StatusForbidden:
			return fmt.Errorf("RabbitMQ 管理接口认证失败或权限不足（HTTP %d），请检查用户名、密码和该账号的 vhost 访问权限", status.Code)
		case status.Code == http.StatusNotFound:
			if notFound != "" {
				return errors.New(notFound)
			}
			return errors.New("RabbitMQ 资源或 vhost 不存在，请检查名称与访问权限")
		case status.Code == http.StatusBadRequest:
			return errors.New("RabbitMQ 管理接口拒绝了请求，请检查 vhost、队列名与命令语法")
		case status.Code >= 500:
			return fmt.Errorf("RabbitMQ 管理接口不可用（HTTP %d），请检查 RabbitMQ 服务与管理插件是否正常运行", status.Code)
		default:
			return fmt.Errorf("RabbitMQ 管理接口请求失败（HTTP %d）", status.Code)
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("RabbitMQ 请求超时，管理接口未在限定时间内响应")
	}
	if errors.Is(err, context.Canceled) {
		return errors.New("RabbitMQ 请求已取消")
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return errors.New("RabbitMQ 管理接口不可达，请检查网络、主机、端口和 TLS 配置")
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return errors.New("RabbitMQ 管理接口不可达，请检查网络、主机、端口和 TLS 配置")
	}
	return err
}

// get performs a single read-only GET request against the Management API and
// decodes the JSON response into out (when non-nil).
func (r *rabbitConn) get(ctx context.Context, path string, out any) error {
	if r == nil || r.client == nil {
		return errors.New("RabbitMQ 连接未初始化")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.base+path, nil)
	if err != nil {
		return errors.New("RabbitMQ 请求参数无效，请检查主机、端口和 vhost 名称")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "DataDeck")
	if r.user != "" {
		req.SetBasicAuth(r.user, r.password)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.ContentLength > rabbitBodyLimit {
		return fmt.Errorf("RabbitMQ 响应超过 %d MiB 上限，请缩小查询范围（例如为命令指定 vhost）", rabbitBodyLimit>>20)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, rabbitBodyLimit+1))
	if err != nil {
		return err
	}
	if len(body) > rabbitBodyLimit {
		return fmt.Errorf("RabbitMQ 响应超过 %d MiB 上限，请缩小查询范围（例如为命令指定 vhost）", rabbitBodyLimit>>20)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &rabbitStatusError{Code: resp.StatusCode}
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 || bytes.Equal(body, []byte("null")) {
		return errors.New("RabbitMQ 管理接口返回空响应，无法确认统计数据")
	}
	if err := json.Unmarshal(body, out); err != nil {
		return errors.New("RabbitMQ 管理接口返回了无法解析的数据，请确认 Management 插件版本与访问权限")
	}
	return nil
}

func (r *rabbitConn) ping(ctx context.Context) error {
	return rabbitExplainError(r.get(ctx, "/api/overview", &struct{}{}), "")
}

// --- Management API object shapes (only fields we display; unknown ignored) ---

// A missing or malformed counter must not act as a measured zero. Decoding
// counters separately also preserves valid siblings when a field is invalid.
type rabbitCount struct {
	n     int64
	valid bool
}

func (c *rabbitCount) UnmarshalJSON(raw []byte) error {
	n, err := strconv.ParseInt(string(raw), 10, 64)
	*c = rabbitCount{n: n, valid: err == nil && n >= 0}
	return nil
}

func (c rabbitCount) plus(other rabbitCount) rabbitCount {
	if !c.valid || !other.valid || c.n > math.MaxInt64-other.n {
		return rabbitCount{}
	}
	return rabbitCount{n: c.n + other.n, valid: true}
}

func (c rabbitCount) cell() any {
	if !c.valid {
		return nil
	}
	return c.n
}

func (c rabbitCount) text() string {
	if !c.valid {
		return "unavailable"
	}
	return rabbitInt(c.n)
}

type rabbitObjectTotals struct {
	Consumers   rabbitCount `json:"consumers"`
	Exchanges   rabbitCount `json:"exchanges"`
	Queues      rabbitCount `json:"queues"`
	Connections rabbitCount `json:"connections"`
	Channels    rabbitCount `json:"channels"`
}

type rabbitQueueTotals struct {
	Messages               rabbitCount `json:"messages"`
	MessagesReady          rabbitCount `json:"messages_ready"`
	MessagesUnacknowledged rabbitCount `json:"messages_unacknowledged"`
}

type rabbitOverview struct {
	RabbitMQVersion string                     `json:"rabbitmq_version"`
	ProductVersion  string                     `json:"product_version"`
	ClusterName     string                     `json:"cluster_name"`
	Node            string                     `json:"node"`
	ObjectTotals    rabbitObjectTotals         `json:"object_totals"`
	QueueTotals     rabbitQueueTotals          `json:"queue_totals"`
	MessageStats    map[string]json.RawMessage `json:"message_stats"`
}

type rabbitQueue struct {
	Name                   string          `json:"name"`
	VHost                  string          `json:"vhost"`
	Node                   string          `json:"node"`
	Type                   string          `json:"type"`
	State                  string          `json:"state"`
	Durable                bool            `json:"durable"`
	AutoDelete             bool            `json:"auto_delete"`
	Exclusive              bool            `json:"exclusive"`
	Consumers              rabbitCount     `json:"consumers"`
	MessagesReady          rabbitCount     `json:"messages_ready"`
	MessagesUnacknowledged rabbitCount     `json:"messages_unacknowledged"`
	Messages               rabbitCount     `json:"messages"`
	Memory                 rabbitCount     `json:"memory"`
	Policy                 string          `json:"policy"`
	Arguments              json.RawMessage `json:"arguments"`
}

type rabbitConnection struct {
	Name     string `json:"name"`
	VHost    string `json:"vhost"`
	User     string `json:"user"`
	State    string `json:"state"`
	Channels int64  `json:"channels"`
	Protocol string `json:"protocol"`
	Host     string `json:"host"`
	Port     int64  `json:"port"`
	PeerHost string `json:"peer_host"`
	PeerPort int64  `json:"peer_port"`
	Timeout  int64  `json:"timeout"`
	FrameMax int64  `json:"frame_max"`
}

type rabbitChannel struct {
	Name                   string `json:"name"`
	VHost                  string `json:"vhost"`
	User                   string `json:"user"`
	Number                 int64  `json:"number"`
	ConnectionState        string `json:"connection_state"`
	State                  string `json:"state"`
	ConsumerCount          int64  `json:"consumer_count"`
	PrefetchCount          int64  `json:"prefetch_count"`
	MessagesUnacknowledged int64  `json:"messages_unacknowledged"`
}

type rabbitExchange struct {
	Name       string `json:"name"`
	VHost      string `json:"vhost"`
	Type       string `json:"type"`
	Durable    bool   `json:"durable"`
	AutoDelete bool   `json:"auto_delete"`
	Internal   bool   `json:"internal"`
}

type rabbitBinding struct {
	Source          *string         `json:"source"`
	VHost           string          `json:"vhost"`
	Destination     string          `json:"destination"`
	DestinationType string          `json:"destination_type"`
	RoutingKey      string          `json:"routing_key"`
	Arguments       json.RawMessage `json:"arguments"`
}

type rabbitVHost struct {
	Name                   string `json:"name"`
	Messages               int64  `json:"messages"`
	MessagesReady          int64  `json:"messages_ready"`
	MessagesUnacknowledged int64  `json:"messages_unacknowledged"`
	Tracing                bool   `json:"tracing"`
}

type rabbitNode struct {
	Name          string   `json:"name"`
	Type          string   `json:"type"`
	Running       *bool    `json:"running"`
	Uptime        int64    `json:"uptime"`
	MemUsed       int64    `json:"mem_used"`
	DiskFree      int64    `json:"disk_free"`
	Processors    int64    `json:"processors"`
	ProcUsed      int64    `json:"proc_used"`
	ProcTotal     int64    `json:"proc_total"`
	MemAlarm      *bool    `json:"mem_alarm"`
	DiskFreeAlarm *bool    `json:"disk_free_alarm"`
	Partitions    []string `json:"partitions"`
}

type rabbitPolicy struct {
	VHost      string          `json:"vhost"`
	Name       string          `json:"name"`
	Pattern    string          `json:"pattern"`
	ApplyTo    string          `json:"apply-to"`
	ApplyToAlt string          `json:"apply_to"`
	Priority   int64           `json:"priority"`
	Definition json.RawMessage `json:"definition"`
}

type rabbitUser struct {
	Name string          `json:"name"`
	Tags json.RawMessage `json:"tags"`
}

type rabbitPermission struct {
	User      string `json:"user"`
	VHost     string `json:"vhost"`
	Configure string `json:"configure"`
	Write     string `json:"write"`
	Read      string `json:"read"`
}

type rabbitAlarm struct {
	Node   string
	Kind   string
	Detail string
}

// --- Parsing ---

// rabbitReadOnlyError is the single error form for unsupported syntax and
// rejected commands. Every parser error starts with the same prefix.
func rabbitReadOnlyError(detail string) error {
	return fmt.Errorf("RabbitMQ 仅支持只读管理命令：%s。输入 HELP 查看支持的只读命令", detail)
}

func rabbitCheckName(kind, name string) error {
	if name == "" {
		return fmt.Errorf("%s 不能为空", kind)
	}
	if name == "." || name == ".." {
		return fmt.Errorf("%s 不能使用 . 或 .. 作为路径段", kind)
	}
	if utf8.RuneCountInString(name) > 255 {
		return fmt.Errorf("%s 过长（最多 255 个字符）", kind)
	}
	for _, ch := range name {
		if ch == 0 || unicode.IsControl(ch) {
			return fmt.Errorf("%s 不能包含控制字符", kind)
		}
	}
	return nil
}

// rabbitSplitQueueRef splits "<vhost>/<name>" on the last slash. A reference
// without a slash means the default vhost "/"; a leading slash also selects the
// default vhost ("/orders" => vhost "/", queue "orders").
func rabbitSplitQueueRef(ref string) (vhost, name string, err error) {
	if ref == "" || ref == "." || ref == ".." {
		return "", "", errors.New("队列引用不能为空，也不能是 . 或 ..")
	}
	for _, ch := range ref {
		if ch == 0 || unicode.IsControl(ch) {
			return "", "", errors.New("队列引用不能包含控制字符")
		}
	}
	idx := strings.LastIndex(ref, "/")
	switch {
	case idx < 0:
		vhost, name = "/", ref
	case idx == 0:
		vhost, name = "/", ref[1:]
	default:
		vhost, name = ref[:idx], ref[idx+1:]
	}
	if err := rabbitCheckName("vhost", vhost); err != nil {
		return "", "", err
	}
	if err := rabbitCheckName("队列名", name); err != nil {
		return "", "", err
	}
	return vhost, name, nil
}

// rabbitTokenize splits on whitespace, honoring single/double quotes and
// backslash escapes so vhost or queue names with spaces can be written.
func rabbitTokenize(text string) ([]string, error) {
	rs := []rune(text)
	var tokens []string
	var cur strings.Builder
	started := false
	var quote rune
	flush := func() {
		if started {
			tokens = append(tokens, cur.String())
			cur.Reset()
			started = false
		}
	}
	for i := 0; i < len(rs); i++ {
		ch := rs[i]
		if ch == 0 || (unicode.IsControl(ch) && !unicode.IsSpace(ch)) {
			return nil, errors.New("命令不能包含控制字符")
		}
		if quote != 0 {
			switch {
			case ch == quote:
				quote = 0
			case ch == '\\' && i+1 < len(rs):
				i++
				cur.WriteRune(rs[i])
			default:
				cur.WriteRune(ch)
			}
			started = true
			continue
		}
		switch {
		case ch == '"' || ch == '\'':
			quote = ch
			started = true
		case ch == ';':
			return nil, errors.New("一次只支持一条 RabbitMQ 命令")
		case unicode.IsSpace(ch):
			flush()
		case ch == '\\' && i+1 < len(rs):
			i++
			cur.WriteRune(rs[i])
			started = true
		default:
			cur.WriteRune(ch)
			started = true
		}
	}
	if quote != 0 {
		return nil, errors.New("引号未闭合")
	}
	flush()
	return tokens, nil
}

func parseRabbit(text string) (rabbitCommand, error) {
	raw := strings.TrimSpace(text)
	if raw == "" {
		return rabbitCommand{}, rabbitReadOnlyError("命令不能为空")
	}
	raw = strings.TrimSpace(strings.TrimSuffix(raw, ";"))
	if raw == "" {
		return rabbitCommand{}, rabbitReadOnlyError("命令不能为空")
	}
	tokens, err := rabbitTokenize(raw)
	if err != nil {
		return rabbitCommand{}, rabbitReadOnlyError(err.Error())
	}
	if len(tokens) == 0 {
		return rabbitCommand{}, rabbitReadOnlyError("命令不能为空")
	}
	if len(tokens) > 4 {
		return rabbitCommand{}, rabbitReadOnlyError("参数过多")
	}
	first := strings.ToUpper(tokens[0])
	switch first {
	case "HELP":
		if len(tokens) != 1 {
			return rabbitCommand{}, rabbitReadOnlyError("HELP 不接受参数")
		}
		return rabbitCommand{action: "help"}, nil
	case "LIST":
		if len(tokens) < 2 {
			return rabbitCommand{}, rabbitReadOnlyError("LIST 缺少对象类型")
		}
		kind := strings.ToUpper(tokens[1])
		switch kind {
		case "QUEUES", "EXCHANGES", "BINDINGS", "POLICIES", "PERMISSIONS":
			cmd := rabbitCommand{action: "list", kind: kind}
			if len(tokens) > 3 && kind != "BINDINGS" {
				return rabbitCommand{}, rabbitReadOnlyError("LIST " + kind + " 最多接受一个 vhost 参数")
			}
			if len(tokens) >= 3 {
				if err := rabbitCheckName("vhost", tokens[2]); err != nil {
					return rabbitCommand{}, rabbitReadOnlyError(err.Error())
				}
				cmd.vhost = tokens[2]
			}
			if len(tokens) == 4 {
				if tokens[3] != "" {
					if err := rabbitCheckName("交换机名", tokens[3]); err != nil {
						return rabbitCommand{}, rabbitReadOnlyError(err.Error())
					}
				}
				cmd.exchange = &tokens[3]
			}
			return cmd, nil
		case "CONNECTIONS", "CHANNELS", "VHOSTS", "NODES", "USERS":
			if len(tokens) != 2 {
				return rabbitCommand{}, rabbitReadOnlyError("LIST " + kind + " 不接受额外参数")
			}
			return rabbitCommand{action: "list", kind: kind}, nil
		default:
			return rabbitCommand{}, rabbitReadOnlyError("不支持的 LIST 对象 " + tokens[1])
		}
	case "QUEUE":
		if len(tokens) != 2 {
			return rabbitCommand{}, rabbitReadOnlyError("QUEUE 需要 <vhost>/<name>，例如 QUEUE /orders 或 QUEUE prod/orders")
		}
		vhost, name, err := rabbitSplitQueueRef(tokens[1])
		if err != nil {
			return rabbitCommand{}, rabbitReadOnlyError(err.Error())
		}
		return rabbitCommand{action: "queue", vhost: vhost, name: name}, nil
	case "SHOW":
		if len(tokens) < 2 || strings.ToUpper(tokens[1]) != "QUEUE" {
			return rabbitCommand{}, rabbitReadOnlyError("SHOW 仅支持 SHOW QUEUE <vhost> <name>")
		}
		var vhost, name string
		switch len(tokens) {
		case 4:
			vhost, name = tokens[2], tokens[3]
		case 3:
			vhost, name, err = rabbitSplitQueueRef(tokens[2])
			if err != nil {
				return rabbitCommand{}, rabbitReadOnlyError(err.Error())
			}
		default:
			return rabbitCommand{}, rabbitReadOnlyError("SHOW QUEUE 需要 <vhost> <name> 两个参数，例如 SHOW QUEUE / orders")
		}
		if err := rabbitCheckName("vhost", vhost); err != nil {
			return rabbitCommand{}, rabbitReadOnlyError(err.Error())
		}
		if err := rabbitCheckName("队列名", name); err != nil {
			return rabbitCommand{}, rabbitReadOnlyError(err.Error())
		}
		return rabbitCommand{action: "queue", vhost: vhost, name: name}, nil
	case "OVERVIEW":
		if len(tokens) != 1 {
			return rabbitCommand{}, rabbitReadOnlyError("OVERVIEW 不接受参数")
		}
		return rabbitCommand{action: "overview"}, nil
	case "ALARMS":
		if len(tokens) != 1 {
			return rabbitCommand{}, rabbitReadOnlyError("ALARMS 不接受参数")
		}
		return rabbitCommand{action: "alarms"}, nil
	default:
		return rabbitCommand{}, rabbitReadOnlyError("未知或不支持的命令 " + tokens[0])
	}
}

// --- Management API list helpers (raw errors; callers translate) ---

func (r *rabbitConn) overview(ctx context.Context) (rabbitOverview, error) {
	var out rabbitOverview
	err := r.get(ctx, "/api/overview", &out)
	return out, err
}

func (r *rabbitConn) listQueues(ctx context.Context, vhost string) ([]rabbitQueue, error) {
	path := "/api/queues"
	var out []rabbitQueue
	if vhost != "" {
		p, err := rabbitVHostPath("/api/queues", vhost)
		if err != nil {
			return nil, err
		}
		path = p
	}
	err := r.get(ctx, path, &out)
	return out, err
}

func (r *rabbitConn) listConnections(ctx context.Context) ([]rabbitConnection, error) {
	var out []rabbitConnection
	err := r.get(ctx, "/api/connections", &out)
	return out, err
}

func (r *rabbitConn) listChannels(ctx context.Context) ([]rabbitChannel, error) {
	var out []rabbitChannel
	err := r.get(ctx, "/api/channels", &out)
	return out, err
}

func (r *rabbitConn) listExchanges(ctx context.Context, vhost string) ([]rabbitExchange, error) {
	path := "/api/exchanges"
	var out []rabbitExchange
	if vhost != "" {
		p, err := rabbitVHostPath("/api/exchanges", vhost)
		if err != nil {
			return nil, err
		}
		path = p
	}
	err := r.get(ctx, path, &out)
	return out, err
}

func (r *rabbitConn) listBindings(ctx context.Context, vhost string, exchange *string) ([]rabbitBinding, error) {
	path := "/api/bindings"
	var out []rabbitBinding
	if exchange != nil {
		// Request only outgoing bindings. The HTTP path uses amq.default
		// for the unnamed exchange, while binding.source is still "".
		p, err := rabbitVHostPath("/api/exchanges", vhost)
		if err != nil {
			return nil, err
		}
		name := *exchange
		if name == "" {
			name = "amq.default"
		}
		if err := rabbitCheckName("交换机名", name); err != nil {
			return nil, err
		}
		path = p + "/" + url.PathEscape(name) + "/bindings/source"
	} else if vhost != "" {
		p, err := rabbitVHostPath("/api/bindings", vhost)
		if err != nil {
			return nil, err
		}
		path = p
	}
	err := r.get(ctx, path, &out)
	return out, err
}

func (r *rabbitConn) listVHosts(ctx context.Context) ([]rabbitVHost, error) {
	var out []rabbitVHost
	err := r.get(ctx, "/api/vhosts", &out)
	return out, err
}

func (r *rabbitConn) listNodes(ctx context.Context) ([]rabbitNode, error) {
	var out []rabbitNode
	err := r.get(ctx, "/api/nodes", &out)
	return out, err
}

func (r *rabbitConn) listPolicies(ctx context.Context, vhost string) ([]rabbitPolicy, error) {
	path := "/api/policies"
	var out []rabbitPolicy
	if vhost != "" {
		p, err := rabbitVHostPath("/api/policies", vhost)
		if err != nil {
			return nil, err
		}
		path = p
	}
	err := r.get(ctx, path, &out)
	return out, err
}

func (r *rabbitConn) listUsers(ctx context.Context) ([]rabbitUser, error) {
	var out []rabbitUser
	err := r.get(ctx, "/api/users", &out)
	return out, err
}

// listPermissions reads the full permission list and filters by vhost on the
// client. The Management API has no GET /api/permissions/{vhost} collection
// (it answers HTTP 400); the only per-vhost form is the single
// /api/permissions/{vhost}/{user} pair, so filtering here supports
// "LIST PERMISSIONS <vhost>" against every RabbitMQ version.
func (r *rabbitConn) listPermissions(ctx context.Context, vhost string) ([]rabbitPermission, error) {
	var out []rabbitPermission
	if err := r.get(ctx, "/api/permissions", &out); err != nil {
		return nil, err
	}
	if vhost == "" {
		return out, nil
	}
	filtered := make([]rabbitPermission, 0, len(out))
	for _, p := range out {
		if p.VHost == vhost {
			filtered = append(filtered, p)
		}
	}
	return filtered, nil
}

// --- Path building. URL segments are always escaped, so a vhost or queue name
// containing "/" or spaces never becomes additional path structure. ---

func rabbitVHostPath(prefix, vhost string) (string, error) {
	if err := rabbitCheckName("vhost", vhost); err != nil {
		return "", err
	}
	return prefix + "/" + url.PathEscape(vhost), nil
}

func rabbitQueuePath(vhost, name string) (string, error) {
	if err := rabbitCheckName("vhost", vhost); err != nil {
		return "", err
	}
	if err := rabbitCheckName("队列名", name); err != nil {
		return "", err
	}
	return "/api/queues/" + url.PathEscape(vhost) + "/" + url.PathEscape(name), nil
}

// --- Value helpers ---

func rabbitInt(n int64) string { return strconv.FormatInt(n, 10) }

func rabbitFloat(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// rabbitJSONText renders a raw JSON fragment as a compact JSON string. Empty or
// null fragments become "{}" so displayed columns are always valid JSON.
func rabbitJSONText(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return "{}"
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, []byte(trimmed)); err != nil {
		return "{}"
	}
	return buf.String()
}

func rabbitTags(raw json.RawMessage) []string {
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		return list
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		var out []string
		for _, part := range strings.Split(text, ",") {
			if p := strings.TrimSpace(part); p != "" {
				out = append(out, p)
			}
		}
		return out
	}
	return nil
}

func rabbitHasTag(tags []string, want string) bool {
	for _, tag := range tags {
		if strings.EqualFold(strings.TrimSpace(tag), want) {
			return true
		}
	}
	return false
}

func rabbitStatTotal(stats map[string]json.RawMessage, key string) (int64, bool) {
	raw, ok := stats[key]
	if !ok {
		return 0, false
	}
	var n json.Number
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0, false
	}
	v, err := n.Int64()
	if err != nil || v < 0 {
		return 0, false
	}
	return v, true
}

func rabbitStatRate(stats map[string]json.RawMessage, key string) (float64, bool) {
	raw, ok := stats[key+"_details"]
	if !ok {
		return 0, false
	}
	var detail struct {
		Rate *float64 `json:"rate"`
	}
	if err := json.Unmarshal(raw, &detail); err != nil || detail.Rate == nil {
		return 0, false
	}
	v := *detail.Rate
	if v < 0 || v != v || v > 1e18 {
		return 0, false
	}
	return v, true
}

// Some brokers disable queue_totals. Complete missing fields from a
// single queue list, provided the response covers all expected queues.
// An unknown counter on any queue invalidates only that counter's sum.
func (c *rabbitConn) fillQueueTotals(ctx context.Context, ov *rabbitOverview) {
	totals := &ov.QueueTotals
	if totals.MessagesReady.valid && totals.MessagesUnacknowledged.valid && totals.Messages.valid {
		return
	}
	queues, err := c.listQueues(ctx, "")
	count := ov.ObjectTotals.Queues
	if err != nil || count.valid && count.n != int64(len(queues)) || !count.valid && len(queues) == 0 {
		return
	}
	zero := rabbitCount{valid: true}
	ready, unack, total, consumers := zero, zero, zero, zero
	seen := make(map[[2]string]bool, len(queues))
	for _, q := range queues {
		id := [2]string{q.VHost, q.Name}
		if q.Name == "" || q.VHost == "" || seen[id] {
			return
		}
		seen[id] = true
		ready = ready.plus(q.MessagesReady)
		unack = unack.plus(q.MessagesUnacknowledged)
		m := q.Messages
		if !m.valid {
			m = q.MessagesReady.plus(q.MessagesUnacknowledged)
		}
		total = total.plus(m)
		consumers = consumers.plus(q.Consumers)
	}
	if !totals.MessagesReady.valid {
		totals.MessagesReady = ready
	}
	if !totals.MessagesUnacknowledged.valid {
		totals.MessagesUnacknowledged = unack
	}
	if !totals.Messages.valid {
		totals.Messages = total
	}
	if !count.valid {
		ov.ObjectTotals.Queues = rabbitCount{n: int64(len(queues)), valid: true}
	}
	if !ov.ObjectTotals.Consumers.valid {
		ov.ObjectTotals.Consumers = consumers
	}
}

// Never infer a healthy cluster from an empty node list or missing flags.
func rabbitNodeAlarms(nodes []rabbitNode) ([]rabbitAlarm, bool) {
	var out []rabbitAlarm
	seen := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		if node.Name == "" || seen[node.Name] || node.Running == nil || !*node.Running {
			return nil, false
		}
		seen[node.Name] = true
		if node.MemAlarm == nil || node.DiskFreeAlarm == nil || node.Partitions == nil {
			return nil, false
		}
		if *node.MemAlarm {
			out = append(out, rabbitAlarm{Node: node.Name, Kind: "memory", Detail: "内存资源告警"})
		}
		if *node.DiskFreeAlarm {
			out = append(out, rabbitAlarm{Node: node.Name, Kind: "disk", Detail: "磁盘剩余空间告警"})
		}
		for _, peer := range node.Partitions {
			out = append(out, rabbitAlarm{Node: node.Name, Kind: "partition", Detail: "与节点 " + peer + " 存在网络分区"})
		}
	}
	return out, len(nodes) != 0
}

// --- Command execution ---

type rabbitHelpEntry struct{ command, desc string }

var rabbitHelps = []rabbitHelpEntry{
	{"HELP", "显示本帮助；所有命令均为只读查询，不会修改队列、消息、交换机、绑定或用户配置"},
	{"LIST QUEUES [vhost]", "列出队列（name、vhost、state、durable、auto_delete、consumers、messages_ready、messages_unacknowledged、messages、memory）；省略 vhost 时列出全部可见 vhost，例如 LIST QUEUES / 或 LIST QUEUES prod"},
	{"QUEUE <vhost>/<name>", "查看单个队列详情：以最后一个 / 分隔 vhost 与队列名；省略 vhost 或写成 /name 表示默认 vhost /，例如 QUEUE /orders 与 QUEUE orders 都是 vhost / 下的 orders，QUEUE prod/orders 是 vhost prod 下的 orders；名称含空格、/ 等特殊字符时请整体加引号，或使用 SHOW QUEUE <vhost> <name>"},
	{"SHOW QUEUE <vhost> <name>", "分别传 vhost 与队列名查看详情（推荐用于含特殊字符的名称），例如 SHOW QUEUE / orders 或 SHOW QUEUE \"my/vhost\" orders；也支持 SHOW QUEUE <vhost>/<name>"},
	{"LIST CONNECTIONS", "列出客户端连接（name、vhost、user、state、channels、protocol、host、port、peer_host、peer_port、timeout、frame_max；不含凭据）"},
	{"LIST CHANNELS", "列出通道（name、vhost、user、number、connection_state、state、consumer_count、prefetch_count、messages_unacknowledged）"},
	{"LIST EXCHANGES [vhost]", "列出交换机（name、vhost、type、durable、auto_delete、internal），包含 amq.* 系统交换机"},
	{"LIST BINDINGS [vhost]", "列出绑定（source、vhost、destination、destination_type、routing_key、arguments）；arguments 为 JSON 字符串"},
	{"LIST BINDINGS <vhost> <exchange>", `先按 vhost 和源交换机精确筛选，再限制返回行数。名称含特殊字符时加引号，如 LIST BINDINGS "my/vhost" "orders a"；默认交换机用 LIST BINDINGS / ""`},
	{"LIST VHOSTS", "列出 vhost 及消息统计（name、messages、messages_ready、messages_unacknowledged、tracing）"},
	{"LIST NODES", "列出集群节点（name、type、running、uptime、mem_used、disk_free、processors、proc_used、proc_total）；uptime 单位为毫秒"},
	{"LIST POLICIES [vhost]", "列出策略（vhost、name、pattern、apply_to、priority、definition）；definition 为 JSON 字符串"},
	{"LIST USERS", "列出用户（name、tags、administrator），不返回 password_hash 等凭据"},
	{"LIST PERMISSIONS [vhost]", "列出用户权限（user、vhost、configure、write、read）"},
	{"OVERVIEW", "查看集群概览（两列：指标、值）：版本、cluster_name、node、对象计数、消息统计与发布/投递速率"},
	{"ALARMS", "列出当前节点资源告警（node、alarm、detail）：内存、磁盘剩余空间、网络分区；返回空行表示当前没有资源告警"},
	{"说明", "所有命令仅发送 GET 请求；不提供删除、清空、发布、确认消息等写操作；队列列表默认最多返回 200 行（可通过查询 limit 调整，上限 1000）"},
}

func rabbitQueueColumns() []field {
	return []field{
		{Name: "name", Type: "String"},
		{Name: "vhost", Type: "String"},
		{Name: "state", Type: "String"},
		{Name: "durable", Type: "Bool"},
		{Name: "auto_delete", Type: "Bool"},
		{Name: "consumers", Type: "Int64"},
		{Name: "messages_ready", Type: "Int64"},
		{Name: "messages_unacknowledged", Type: "Int64"},
		{Name: "messages", Type: "Int64"},
		{Name: "memory", Type: "Int64"},
	}
}

func rabbitQueueRow(q rabbitQueue) []any {
	return []any{q.Name, q.VHost, q.State, q.Durable, q.AutoDelete, q.Consumers.cell(), q.MessagesReady.cell(), q.MessagesUnacknowledged.cell(), q.Messages.cell(), q.Memory.cell()}
}

func rabbitQueueDetailColumns() []field {
	cols := rabbitQueueColumns()
	cols = append(cols,
		field{Name: "type", Type: "String"},
		field{Name: "exclusive", Type: "Bool"},
		field{Name: "policy", Type: "String"},
		field{Name: "node", Type: "String"},
		field{Name: "arguments", Type: "String"},
	)
	return cols
}

func rabbitQueueDetailRow(q rabbitQueue) []any {
	return append(rabbitQueueRow(q), q.Type, q.Exclusive, q.Policy, q.Node, rabbitJSONText(q.Arguments))
}

func (s *source) rabbitExec(ctx context.Context, cmd rabbitCommand, limit int) (result, error) {
	out := result{Columns: []field{}, Rows: [][]any{}}
	c := s.rabbit
	if c == nil {
		return out, errors.New("RabbitMQ 连接未初始化")
	}
	if limit <= 0 {
		limit = rabbitDefaultLimit
	}
	if limit > rabbitMaxLimit {
		limit = rabbitMaxLimit
	}
	switch cmd.action {
	case "help":
		out.Columns = []field{{Name: "命令", Type: "String"}, {Name: "说明", Type: "String"}}
		for _, h := range rabbitHelps {
			if !out.add([]any{h.command, h.desc}, limit) {
				break
			}
		}
		return out, nil
	case "list":
		if err := s.rabbitList(ctx, c, cmd, limit, &out); err != nil {
			return out, err
		}
		return out, nil
	case "queue":
		path, err := rabbitQueuePath(cmd.vhost, cmd.name)
		if err != nil {
			return out, rabbitReadOnlyError(err.Error())
		}
		var q rabbitQueue
		if err := c.get(ctx, path, &q); err != nil {
			return out, rabbitExplainError(err, "RabbitMQ 队列不存在，或当前账号无权访问该 vhost/队列")
		}
		out.Columns = rabbitQueueDetailColumns()
		out.add(rabbitQueueDetailRow(q), limit)
		return out, nil
	case "overview":
		if err := s.rabbitOverview(ctx, c, limit, &out); err != nil {
			return out, err
		}
		return out, nil
	case "alarms":
		nodes, err := c.listNodes(ctx)
		if err != nil {
			return out, rabbitExplainError(err, "")
		}
		out.Columns = []field{{Name: "node", Type: "String"}, {Name: "alarm", Type: "String"}, {Name: "detail", Type: "String"}}
		alarms, complete := rabbitNodeAlarms(nodes)
		if !complete {
			return out, errors.New("RabbitMQ 节点告警信息不完整，请检查节点状态和监控权限")
		}
		for _, a := range alarms {
			if !out.add([]any{a.Node, a.Kind, a.Detail}, limit) {
				break
			}
		}
		return out, nil
	default:
		return out, rabbitReadOnlyError("未知或不支持的命令")
	}
}

func (s *source) rabbitList(ctx context.Context, c *rabbitConn, cmd rabbitCommand, limit int, out *result) error {
	// Guard against a hand-built command: never let an unvalidated vhost or
	// name reach URL construction.
	if cmd.vhost != "" {
		if err := rabbitCheckName("vhost", cmd.vhost); err != nil {
			return rabbitReadOnlyError(err.Error())
		}
	}
	vhostNote := "RabbitMQ vhost 不存在，或当前账号无权访问"
	switch cmd.kind {
	case "QUEUES":
		qs, err := c.listQueues(ctx, cmd.vhost)
		if err != nil {
			return rabbitExplainError(err, vhostNote)
		}
		out.Columns = rabbitQueueColumns()
		for _, q := range qs {
			if !out.add(rabbitQueueRow(q), limit) {
				break
			}
		}
		return nil
	case "CONNECTIONS":
		items, err := c.listConnections(ctx)
		if err != nil {
			return rabbitExplainError(err, "")
		}
		out.Columns = []field{
			{Name: "name", Type: "String"}, {Name: "vhost", Type: "String"}, {Name: "user", Type: "String"},
			{Name: "state", Type: "String"}, {Name: "channels", Type: "Int64"}, {Name: "protocol", Type: "String"},
			{Name: "host", Type: "String"}, {Name: "port", Type: "Int64"}, {Name: "peer_host", Type: "String"},
			{Name: "peer_port", Type: "Int64"}, {Name: "timeout", Type: "Int64"}, {Name: "frame_max", Type: "Int64"},
		}
		for _, cn := range items {
			row := []any{cn.Name, cn.VHost, cn.User, cn.State, cn.Channels, cn.Protocol, cn.Host, cn.Port, cn.PeerHost, cn.PeerPort, cn.Timeout, cn.FrameMax}
			if !out.add(row, limit) {
				break
			}
		}
		return nil
	case "CHANNELS":
		items, err := c.listChannels(ctx)
		if err != nil {
			return rabbitExplainError(err, "")
		}
		out.Columns = []field{
			{Name: "name", Type: "String"}, {Name: "vhost", Type: "String"}, {Name: "user", Type: "String"},
			{Name: "number", Type: "Int64"}, {Name: "connection_state", Type: "String"}, {Name: "state", Type: "String"},
			{Name: "consumer_count", Type: "Int64"}, {Name: "prefetch_count", Type: "Int64"}, {Name: "messages_unacknowledged", Type: "Int64"},
		}
		for _, ch := range items {
			connState := ch.ConnectionState
			if connState == "" {
				connState = ch.State
			}
			row := []any{ch.Name, ch.VHost, ch.User, ch.Number, connState, ch.State, ch.ConsumerCount, ch.PrefetchCount, ch.MessagesUnacknowledged}
			if !out.add(row, limit) {
				break
			}
		}
		return nil
	case "EXCHANGES":
		items, err := c.listExchanges(ctx, cmd.vhost)
		if err != nil {
			return rabbitExplainError(err, vhostNote)
		}
		out.Columns = []field{
			{Name: "name", Type: "String"}, {Name: "vhost", Type: "String"}, {Name: "type", Type: "String"},
			{Name: "durable", Type: "Bool"}, {Name: "auto_delete", Type: "Bool"}, {Name: "internal", Type: "Bool"},
		}
		for _, ex := range items {
			if !out.add([]any{ex.Name, ex.VHost, ex.Type, ex.Durable, ex.AutoDelete, ex.Internal}, limit) {
				break
			}
		}
		return nil
	case "BINDINGS":
		items, err := c.listBindings(ctx, cmd.vhost, cmd.exchange)
		if err != nil {
			if cmd.exchange != nil {
				vhostNote = "RabbitMQ vhost 或交换机不存在，或当前账号无权访问"
			}
			return rabbitExplainError(err, vhostNote)
		}
		out.Columns = []field{
			{Name: "source", Type: "String"}, {Name: "vhost", Type: "String"}, {Name: "destination", Type: "String"},
			{Name: "destination_type", Type: "String"}, {Name: "routing_key", Type: "String"}, {Name: "arguments", Type: "String"},
		}
		for _, b := range items {
			if b.Source == nil || b.VHost == "" {
				return errors.New("RabbitMQ 绑定缺少源交换机或 vhost，无法确认绑定范围")
			}
			if (cmd.vhost != "" && b.VHost != cmd.vhost) || (cmd.exchange != nil && *b.Source != *cmd.exchange) {
				continue
			}
			if !out.add([]any{*b.Source, b.VHost, b.Destination, b.DestinationType, b.RoutingKey, rabbitJSONText(b.Arguments)}, limit) {
				break
			}
		}
		return nil
	case "VHOSTS":
		items, err := c.listVHosts(ctx)
		if err != nil {
			return rabbitExplainError(err, "")
		}
		out.Columns = []field{
			{Name: "name", Type: "String"}, {Name: "messages", Type: "Int64"}, {Name: "messages_ready", Type: "Int64"},
			{Name: "messages_unacknowledged", Type: "Int64"}, {Name: "tracing", Type: "Bool"},
		}
		for _, v := range items {
			if !out.add([]any{v.Name, v.Messages, v.MessagesReady, v.MessagesUnacknowledged, v.Tracing}, limit) {
				break
			}
		}
		return nil
	case "NODES":
		items, err := c.listNodes(ctx)
		if err != nil {
			return rabbitExplainError(err, "")
		}
		out.Columns = []field{
			{Name: "name", Type: "String"}, {Name: "type", Type: "String"}, {Name: "running", Type: "Bool"},
			{Name: "uptime", Type: "Int64"}, {Name: "mem_used", Type: "Int64"}, {Name: "disk_free", Type: "Int64"},
			{Name: "processors", Type: "Int64"}, {Name: "proc_used", Type: "Int64"}, {Name: "proc_total", Type: "Int64"},
		}
		for _, n := range items {
			var running any
			if n.Running != nil {
				running = *n.Running
			}
			row := []any{n.Name, n.Type, running, n.Uptime, n.MemUsed, n.DiskFree, n.Processors, n.ProcUsed, n.ProcTotal}
			if !out.add(row, limit) {
				break
			}
		}
		return nil
	case "POLICIES":
		items, err := c.listPolicies(ctx, cmd.vhost)
		if err != nil {
			return rabbitExplainError(err, vhostNote)
		}
		out.Columns = []field{
			{Name: "vhost", Type: "String"}, {Name: "name", Type: "String"}, {Name: "pattern", Type: "String"},
			{Name: "apply_to", Type: "String"}, {Name: "priority", Type: "Int64"}, {Name: "definition", Type: "String"},
		}
		for _, p := range items {
			applyTo := p.ApplyTo
			if applyTo == "" {
				applyTo = p.ApplyToAlt
			}
			row := []any{p.VHost, p.Name, p.Pattern, applyTo, p.Priority, rabbitJSONText(p.Definition)}
			if !out.add(row, limit) {
				break
			}
		}
		return nil
	case "USERS":
		items, err := c.listUsers(ctx)
		if err != nil {
			return rabbitExplainError(err, "")
		}
		out.Columns = []field{
			{Name: "name", Type: "String"}, {Name: "tags", Type: "String"}, {Name: "administrator", Type: "Bool"},
		}
		for _, u := range items {
			tags := rabbitTags(u.Tags)
			if !out.add([]any{u.Name, strings.Join(tags, ","), rabbitHasTag(tags, "administrator")}, limit) {
				break
			}
		}
		return nil
	case "PERMISSIONS":
		items, err := c.listPermissions(ctx, cmd.vhost)
		if err != nil {
			return rabbitExplainError(err, vhostNote)
		}
		out.Columns = []field{
			{Name: "user", Type: "String"}, {Name: "vhost", Type: "String"}, {Name: "configure", Type: "String"},
			{Name: "write", Type: "String"}, {Name: "read", Type: "String"},
		}
		for _, p := range items {
			if !out.add([]any{p.User, p.VHost, p.Configure, p.Write, p.Read}, limit) {
				break
			}
		}
		return nil
	}
	return rabbitReadOnlyError("未知或不支持的命令")
}

func (s *source) rabbitOverview(ctx context.Context, c *rabbitConn, limit int, out *result) error {
	ov, err := c.overview(ctx)
	if err != nil {
		return rabbitExplainError(err, "")
	}
	out.Columns = []field{{Name: "指标", Type: "String"}, {Name: "值", Type: "String"}}
	add := func(label, value string) bool {
		return out.add([]any{label, value}, limit)
	}
	add("rabbitmq_version", ov.RabbitMQVersion)
	add("cluster_name", ov.ClusterName)
	add("node", ov.Node)
	c.fillQueueTotals(ctx, &ov)
	add("connections", ov.ObjectTotals.Connections.text())
	add("channels", ov.ObjectTotals.Channels.text())
	add("queues", ov.ObjectTotals.Queues.text())
	add("consumers", ov.ObjectTotals.Consumers.text())
	add("exchanges", ov.ObjectTotals.Exchanges.text())
	add("messages_ready", ov.QueueTotals.MessagesReady.text())
	add("messages_unacknowledged", ov.QueueTotals.MessagesUnacknowledged.text())
	add("messages", ov.QueueTotals.Messages.text())
	for _, key := range []string{"publish", "deliver", "ack"} {
		if n, ok := rabbitStatTotal(ov.MessageStats, key); ok {
			add(key, rabbitInt(n))
		}
	}
	if rate, ok := rabbitStatRate(ov.MessageStats, "publish"); ok {
		add("publish_rate", rabbitFloat(rate))
	}
	if rate, ok := rabbitStatRate(ov.MessageStats, "deliver"); ok {
		add("deliver_rate", rabbitFloat(rate))
	}
	return nil
}

// rabbitSchema lists queues as Explorer "tables". Queues are not relational
// tables, so no field inference is attempted; Engine is "queue".
func (s *source) rabbitSchema(ctx context.Context) ([]table, error) {
	if s.rabbit == nil {
		return nil, errors.New("RabbitMQ 连接未初始化")
	}
	queues, err := s.rabbit.listQueues(ctx, "")
	if err != nil {
		return nil, rabbitExplainError(err, "")
	}
	if len(queues) > rabbitMaxQueues {
		return nil, fmt.Errorf("RabbitMQ 可见队列共 %d 个，超过结构列表的 %d 个上限，请在工作台使用 LIST QUEUES <vhost> 分别查看", len(queues), rabbitMaxQueues)
	}
	tables := make([]table, 0, len(queues))
	for _, q := range queues {
		tables = append(tables, table{Name: q.Name, Namespace: q.VHost, View: false, Fields: []field{}, Engine: "queue"})
	}
	sort.SliceStable(tables, func(i, j int) bool {
		if tables[i].Namespace != tables[j].Namespace {
			return tables[i].Namespace < tables[j].Namespace
		}
		return tables[i].Name < tables[j].Name
	})
	return tables, nil
}

func (s *source) rabbitVersion(ctx context.Context) (string, error) {
	if s.rabbit == nil {
		return "", errors.New("RabbitMQ 连接未初始化")
	}
	ov, err := s.rabbit.overview(ctx)
	if err != nil {
		return "", rabbitExplainError(err, "")
	}
	v := strings.TrimSpace(ov.RabbitMQVersion)
	if v == "" {
		v = strings.TrimSpace(ov.ProductVersion)
	}
	v = strings.Join(strings.Fields(v), " ")
	if v == "" || utf8.RuneCountInString(v) > 64 {
		return "", nil
	}
	for _, ch := range v {
		if ch == 0 || unicode.IsControl(ch) {
			return "", nil
		}
	}
	return v, nil
}
