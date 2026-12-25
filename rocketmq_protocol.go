package main

import (
	"bytes"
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
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// RocketMQ remoting protocol limits and defaults. The backend is strictly
// read-only: every request code below is a query handled by the NameServer or
// a Broker, and no write/admin mutation request is ever sent.
const (
	rocketMQMaxFrame        = 8 << 20
	rocketMQRequestTimeout  = 6 * time.Second
	rocketMQMaxTopics       = 5000
	rocketMQDefaultLimit    = 200
	rocketMQMaxLimit        = 1000
	rocketMQMaxColumns      = 512
	rocketMQProtocolVersion = 401
	rocketMQDefaultPort     = 9876
	rocketMQMaxJSONDepth    = 128
)

// Request codes from org.apache.rocketmq.remoting.protocol.RequestCode.
const (
	rocketCodeBrokerRuntime         = 28  // GET_BROKER_RUNTIME_INFO
	rocketCodeConsumerListByGroup   = 38  // GET_CONSUMER_LIST_BY_GROUP
	rocketCodeAllConsumerOffset     = 43  // GET_ALL_CONSUMER_OFFSET (unused probe)
	rocketCodeTopicRoute            = 105 // GET_ROUTE_INFO_BY_TOPIC
	rocketCodeClusterInfo           = 106 // GET_BROKER_CLUSTER_INFO
	rocketCodeAllSubscriptionGroup  = 201 // GET_ALL_SUBSCRIPTION_GROUP_CONFIG
	rocketCodeTopicStats            = 202 // GET_TOPIC_STATS_INFO
	rocketCodeAllTopicList          = 206 // GET_ALL_TOPIC_LIST_FROM_NAMESERVER
	rocketCodeConsumeStats          = 208 // GET_CONSUME_STATS
	rocketCodeBrokerConsumeStats    = 317 // GET_BROKER_CONSUME_STATS
	rocketCodeSubscriptionGroupConf = 352 // GET_SUBSCRIPTIONGROUP_CONFIG
)

const rocketReadOnlyPrefix = "RocketMQ 仅支持只读管理命令"

// rocketConn is a logical RocketMQ connection. It holds the NameServer
// endpoint plus optional ACL/TLS settings; every request uses a short-lived
// TCP connection bounded by the caller's context and a hard 6s timeout.
type rocketConn struct {
	addr      string
	host      string
	useTLS    bool
	accessKey string
	secretKey string

	mu     sync.Mutex
	opaque int32
	closed bool
}

func newRocketConn(c config) (*rocketConn, error) {
	host := strings.TrimSpace(c.Host)
	if host == "" {
		return nil, errors.New("RocketMQ NameServer 地址不能为空")
	}
	port := c.Port
	if port == 0 {
		port = rocketMQDefaultPort
	}
	if port < 1 || port > 65535 {
		return nil, errors.New("RocketMQ NameServer 端口无效，应为 1–65535")
	}
	if (c.User == "") != (c.Password == "") {
		return nil, errors.New("RocketMQ ACL 认证需同时填写 AccessKey 和 SecretKey，或都留空使用无认证接入")
	}
	if c.Writable {
		return nil, errors.New("RocketMQ 当前仅支持只读接入，不支持写入或变更")
	}
	return &rocketConn{
		addr:      net.JoinHostPort(host, strconv.Itoa(port)),
		host:      host,
		useTLS:    c.TLS,
		accessKey: c.User,
		secretKey: c.Password,
	}, nil
}

// close only marks the logical connection; there is no pooled socket to
// release because each request uses a short-lived connection.
func (c *rocketConn) close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
}

func (c *rocketConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *rocketConn) nextOpaque() int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opaque++
	if c.opaque <= 0 {
		c.opaque = 1
	}
	return c.opaque
}

type rocketRequestHeader struct {
	Code      int16             `json:"code"`
	Language  string            `json:"language"`
	Version   int               `json:"version"`
	Opaque    int32             `json:"opaque"`
	Flag      int               `json:"flag"`
	Remark    string            `json:"remark,omitempty"`
	ExtFields map[string]string `json:"extFields,omitempty"`
}

type rocketResponseHeader struct {
	Code      int32             `json:"code"`
	Language  string            `json:"language"`
	Version   int               `json:"version"`
	Opaque    int32             `json:"opaque"`
	Flag      int               `json:"flag"`
	Remark    string            `json:"remark"`
	ExtFields map[string]string `json:"extFields"`
}

// rocketBrokerError is a non-zero response code returned by RocketMQ. Its
// message includes the server remark and code so callers can react to
// well-known codes such as 17 (route not found).
type rocketBrokerError struct {
	Code   int32
	Remark string
}

func (e *rocketBrokerError) Error() string {
	msg := strings.TrimSpace(e.Remark)
	if msg == "" {
		msg = "服务端未返回错误说明"
	}
	return fmt.Sprintf("RocketMQ 返回错误（code=%d）：%s", e.Code, msg)
}

func (c *rocketConn) sanitizeError(err error) error {
	if err == nil || c == nil || c.secretKey == "" {
		return err
	}
	if strings.Contains(err.Error(), c.secretKey) {
		return errors.New(strings.ReplaceAll(err.Error(), c.secretKey, "***"))
	}
	return err
}

func rocketCallError(err error, addr string) error {
	if err == nil {
		return nil
	}
	var be *rocketBrokerError
	if errors.As(err, &be) {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("RocketMQ 请求已取消（%s）", addr)
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return fmt.Errorf("RocketMQ 请求超时（%s），请检查 NameServer/Broker 可达性与响应情况", addr)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("RocketMQ 请求超时（%s），请检查 NameServer/Broker 可达性与响应情况", addr)
	}
	var op *net.OpError
	if errors.As(err, &op) {
		return fmt.Errorf("无法连接 RocketMQ 服务（%s）：%v", addr, op.Err)
	}
	return fmt.Errorf("RocketMQ 请求失败（%s）：%v", addr, err)
}

func (c *rocketConn) dial(ctx context.Context, addr string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: rocketMQRequestTimeout}
	raw, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if !c.useTLS {
		return raw, nil
	}
	tlsConn := tls.Client(raw, rocketTLSConfig(c.host))
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return tlsConn, nil
}

// rocketTLSConfig is the TLS client configuration used for remoting when the
// source has TLS enabled. ServerName is the configured NameServer host.
func rocketTLSConfig(host string) *tls.Config {
	return &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
}

// rocketGroupConsumeStatsList is the value of one consumeStatsList entry in
// GET_BROKER_CONSUME_STATS (317): RocketMQ 5.x serialises it as an array of
// ConsumeStats per group, while a single object is accepted defensively for
// broker versions that emit that shape.
type rocketGroupConsumeStatsList []rocketConsumeStats

func (g *rocketGroupConsumeStatsList) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || string(b) == "null" {
		*g = nil
		return nil
	}
	if b[0] == '[' {
		var list []rocketConsumeStats
		if err := json.Unmarshal(b, &list); err != nil {
			return err
		}
		*g = list
		return nil
	}
	var one rocketConsumeStats
	if err := json.Unmarshal(b, &one); err != nil {
		return err
	}
	*g = rocketGroupConsumeStatsList{one}
	return nil
}

// call performs one remoting request. The context may carry a shorter
// deadline than the per-request 6s cap. Server errors are returned as
// *rocketBrokerError; transport problems are wrapped into readable Chinese
// messages. The configured SecretKey is scrubbed from any error text.
func (c *rocketConn) call(ctx context.Context, addr string, code int16, ext map[string]string, body []byte) (map[string]any, error) {
	if c == nil {
		return nil, errors.New("RocketMQ 连接未初始化")
	}
	if c.isClosed() {
		return nil, errors.New("RocketMQ 连接已关闭")
	}
	if err := ctx.Err(); err != nil {
		return nil, rocketCallError(err, addr)
	}
	reqCtx, cancel := context.WithTimeout(ctx, rocketMQRequestTimeout)
	defer cancel()
	obj, err := c.roundTrip(reqCtx, addr, code, ext, body)
	if err != nil {
		return nil, c.sanitizeError(rocketCallError(err, addr))
	}
	return obj, nil
}

func (c *rocketConn) roundTrip(ctx context.Context, addr string, code int16, ext map[string]string, body []byte) (map[string]any, error) {
	opaque := c.nextOpaque()
	fields := make(map[string]string, len(ext)+2)
	for k, v := range ext {
		fields[k] = v
	}
	if c.accessKey != "" {
		// RocketMQ ACL: HMAC-SHA1 over the concatenation of every extField
		// value in sorted key order (AccessKey included), followed by the
		// request body. The digest is sent as Signature next to AccessKey.
		signed := make(map[string]string, len(fields)+1)
		for k, v := range fields {
			signed[k] = v
		}
		signed["AccessKey"] = c.accessKey
		keys := make([]string, 0, len(signed))
		for k := range signed {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var payload bytes.Buffer
		for _, k := range keys {
			payload.WriteString(signed[k])
		}
		payload.Write(body)
		mac := hmac.New(sha1.New, []byte(c.secretKey))
		_, _ = mac.Write(payload.Bytes())
		fields["AccessKey"] = c.accessKey
		fields["Signature"] = base64.StdEncoding.EncodeToString(mac.Sum(nil))
	}
	header := rocketRequestHeader{
		Code:     code,
		Language: "JAVA",
		Version:  rocketMQProtocolVersion,
		Opaque:   opaque,
		Flag:     0,
	}
	if len(fields) > 0 {
		header.ExtFields = fields
	}
	headerBytes, err := json.Marshal(header)
	if err != nil {
		return nil, fmt.Errorf("RocketMQ 请求编码失败：%w", err)
	}
	conn, err := c.dial(ctx, addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, err
		}
	}
	if err := rocketWriteFrame(conn, headerBytes, body); err != nil {
		return nil, err
	}
	frame, err := rocketReadFrame(conn)
	if err != nil {
		return nil, err
	}
	if frame.opaque != opaque {
		return nil, errors.New("RocketMQ 响应 opaque 与请求不匹配")
	}
	if frame.code != 0 {
		return nil, &rocketBrokerError{Code: frame.code, Remark: frame.remark}
	}
	if len(frame.body) == 0 {
		return nil, nil
	}
	parsed, err := rocketParseJSON(frame.body)
	if err != nil {
		return nil, fmt.Errorf("RocketMQ 响应解析失败：%w", err)
	}
	obj, ok := parsed.(map[string]any)
	if !ok {
		return nil, errors.New("RocketMQ 响应格式异常：顶层不是 JSON 对象")
	}
	return obj, nil
}

// rocketWriteFrame writes one remoting frame:
//
//	[4B totalLen = 4 + headerLen + bodyLen][4B headerLenField][header][body]
//
// headerLenField's top byte is the serialization type (0 = JSON) and its low
// 24 bits are the JSON header length.
func rocketWriteFrame(w io.Writer, header, body []byte) error {
	if len(header) > 0xFFFFFF {
		return errors.New("RocketMQ 请求头过长")
	}
	total := 4 + len(header) + len(body)
	if total > rocketMQMaxFrame {
		return errors.New("RocketMQ 请求体超过大小上限")
	}
	buf := make([]byte, 8+len(header)+len(body))
	binary.BigEndian.PutUint32(buf[0:4], uint32(total))
	binary.BigEndian.PutUint32(buf[4:8], uint32(len(header)))
	copy(buf[8:], header)
	copy(buf[8+len(header):], body)
	_, err := w.Write(buf)
	return err
}

type rocketResponseFrame struct {
	code   int32
	remark string
	opaque int32
	body   []byte
}

func rocketReadFrame(r io.Reader) (rocketResponseFrame, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return rocketResponseFrame{}, err
	}
	total := binary.BigEndian.Uint32(lenBuf[:])
	if total < 4 {
		return rocketResponseFrame{}, fmt.Errorf("RocketMQ 响应帧长度异常（%d 字节）", total)
	}
	if total > rocketMQMaxFrame {
		return rocketResponseFrame{}, fmt.Errorf("RocketMQ 响应帧过大（%d 字节，上限 %d 字节）", total, rocketMQMaxFrame)
	}
	buf := make([]byte, total)
	if _, err := io.ReadFull(r, buf); err != nil {
		return rocketResponseFrame{}, err
	}
	headerField := binary.BigEndian.Uint32(buf[0:4])
	if serialization := byte(headerField >> 24); serialization != 0 {
		return rocketResponseFrame{}, fmt.Errorf("RocketMQ 响应使用了不支持的序列化类型 %d", serialization)
	}
	headerLen := int(headerField & 0xFFFFFF)
	if headerLen > len(buf)-4 {
		return rocketResponseFrame{}, errors.New("RocketMQ 响应头长度超出帧范围")
	}
	var header rocketResponseHeader
	if err := json.Unmarshal(buf[4:4+headerLen], &header); err != nil {
		return rocketResponseFrame{}, fmt.Errorf("RocketMQ 响应头解析失败：%w", err)
	}
	body := buf[4+headerLen:]
	if len(body) > 0 {
		// Copy so the retained body does not pin the whole frame buffer.
		copied := make([]byte, len(body))
		copy(copied, body)
		body = copied
	}
	return rocketResponseFrame{code: header.Code, remark: header.Remark, opaque: header.Opaque, body: body}, nil
}

// ping verifies that the NameServer is reachable and answers
// GET_BROKER_CLUSTER_INFO with a valid cluster-info object. A cluster with
// zero registered brokers is still a successful connection.
func (c *rocketConn) ping(ctx context.Context) error {
	if c == nil {
		return errors.New("RocketMQ 连接未初始化")
	}
	obj, err := c.call(ctx, c.addr, rocketCodeClusterInfo, nil, nil)
	if err != nil {
		return err
	}
	if obj == nil {
		return errors.New("RocketMQ NameServer 返回了空响应")
	}
	_, hasBrokers := obj["brokerAddrTable"]
	_, hasClusters := obj["clusterAddrTable"]
	if !hasBrokers && !hasClusters {
		return errors.New("RocketMQ NameServer 响应缺少集群信息")
	}
	return nil
}

// ---------------------------------------------------------------------------
// Lenient JSON decoding
//
// RocketMQ serialises Java maps with FastJSON. Maps whose keys are objects or
// numbers are emitted with unquoted keys (for example
// {0:"127.0.0.1:10911"} or {{"brokerName":"broker-a","queueId":0,"topic":"t"}:{...}}),
// which encoding/json rejects. This small parser accepts those forms. Object
// keys are normalised into compact JSON strings, numbers become json.Number,
// and nesting depth is capped to avoid hostile stack usage.
// ---------------------------------------------------------------------------

type rocketJSONParser struct {
	data  []byte
	pos   int
	depth int
}

func rocketParseJSON(data []byte) (any, error) {
	p := &rocketJSONParser{data: data}
	p.skipSpace()
	if p.pos >= len(p.data) {
		return nil, errors.New("JSON 内容为空")
	}
	v, err := p.parseValue()
	if err != nil {
		return nil, err
	}
	p.skipSpace()
	if p.pos != len(p.data) {
		return nil, fmt.Errorf("JSON 末尾存在多余内容（偏移 %d）", p.pos)
	}
	return v, nil
}

func (p *rocketJSONParser) skipSpace() {
	for p.pos < len(p.data) {
		switch p.data[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *rocketJSONParser) parseValue() (any, error) {
	p.skipSpace()
	if p.pos >= len(p.data) {
		return nil, errors.New("JSON 内容意外结束")
	}
	switch p.data[p.pos] {
	case '{':
		return p.parseObject()
	case '[':
		return p.parseArray()
	case '"':
		return p.parseString()
	case 't':
		return p.parseLiteral("true", true)
	case 'f':
		return p.parseLiteral("false", false)
	case 'n':
		return p.parseLiteral("null", nil)
	default:
		return p.parseNumber()
	}
}

func (p *rocketJSONParser) parseLiteral(lit string, value any) (any, error) {
	if len(p.data)-p.pos < len(lit) || string(p.data[p.pos:p.pos+len(lit)]) != lit {
		return nil, fmt.Errorf("JSON 字面量无效（偏移 %d）", p.pos)
	}
	p.pos += len(lit)
	return value, nil
}

func (p *rocketJSONParser) parseString() (string, error) {
	start := p.pos
	i := start + 1
	for i < len(p.data) {
		switch p.data[i] {
		case '\\':
			i += 2
			continue
		case '"':
			raw := p.data[start : i+1]
			p.pos = i + 1
			var s string
			if err := json.Unmarshal(raw, &s); err != nil {
				// FastJSON occasionally emits non-standard escapes; keep the
				// unescaped content rather than failing the whole response.
				return string(p.data[start+1 : i]), nil
			}
			return s, nil
		}
		i++
	}
	return "", errors.New("JSON 字符串未闭合")
}

func (p *rocketJSONParser) parseNumber() (any, error) {
	start := p.pos
	for p.pos < len(p.data) {
		c := p.data[p.pos]
		if (c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E' {
			p.pos++
			continue
		}
		break
	}
	if start == p.pos {
		return nil, fmt.Errorf("JSON 值无效（偏移 %d）", start)
	}
	raw := string(p.data[start:p.pos])
	if _, err := strconv.ParseFloat(raw, 64); err != nil {
		return nil, fmt.Errorf("JSON 数字无效：%q", raw)
	}
	return json.Number(raw), nil
}

func (p *rocketJSONParser) parseObject() (any, error) {
	p.depth++
	if p.depth > rocketMQMaxJSONDepth {
		return nil, errors.New("JSON 嵌套层级过深")
	}
	defer func() { p.depth-- }()
	p.pos++ // {
	out := make(map[string]any)
	p.skipSpace()
	if p.pos < len(p.data) && p.data[p.pos] == '}' {
		p.pos++
		return out, nil
	}
	for {
		p.skipSpace()
		if p.pos >= len(p.data) {
			return nil, errors.New("JSON 对象未闭合")
		}
		var key string
		switch p.data[p.pos] {
		case '"':
			s, err := p.parseString()
			if err != nil {
				return nil, err
			}
			key = s
		case '{', '[':
			v, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			b, err := json.Marshal(v)
			if err != nil {
				return nil, err
			}
			key = string(b)
		default:
			start := p.pos
			for p.pos < len(p.data) {
				c := p.data[p.pos]
				if c == ':' || c == ' ' || c == '\t' || c == '\n' || c == '\r' {
					break
				}
				p.pos++
			}
			if start == p.pos {
				return nil, fmt.Errorf("JSON 对象键为空（偏移 %d）", start)
			}
			key = string(p.data[start:p.pos])
		}
		p.skipSpace()
		if p.pos >= len(p.data) || p.data[p.pos] != ':' {
			return nil, fmt.Errorf("JSON 对象缺少冒号（偏移 %d）", p.pos)
		}
		p.pos++
		val, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		out[key] = val
		p.skipSpace()
		if p.pos >= len(p.data) {
			return nil, errors.New("JSON 对象未闭合")
		}
		switch p.data[p.pos] {
		case ',':
			p.pos++
		case '}':
			p.pos++
			return out, nil
		default:
			return nil, fmt.Errorf("JSON 对象分隔符无效（偏移 %d）", p.pos)
		}
	}
}

func (p *rocketJSONParser) parseArray() (any, error) {
	p.depth++
	if p.depth > rocketMQMaxJSONDepth {
		return nil, errors.New("JSON 嵌套层级过深")
	}
	defer func() { p.depth-- }()
	p.pos++ // [
	out := make([]any, 0)
	p.skipSpace()
	if p.pos < len(p.data) && p.data[p.pos] == ']' {
		p.pos++
		return out, nil
	}
	for {
		v, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		out = append(out, v)
		p.skipSpace()
		if p.pos >= len(p.data) {
			return nil, errors.New("JSON 数组未闭合")
		}
		switch p.data[p.pos] {
		case ',':
			p.pos++
		case ']':
			p.pos++
			return out, nil
		default:
			return nil, fmt.Errorf("JSON 数组分隔符无效（偏移 %d）", p.pos)
		}
	}
}

// rocketDecode re-encodes a leniently parsed document with encoding/json and
// decodes it into dst. Re-encoding normalises numeric object keys into
// strings, which encoding/json handles correctly.
func rocketDecode(obj map[string]any, dst any) error {
	if obj == nil {
		return errors.New("RocketMQ 响应为空")
	}
	b, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func rocketFirstFloat(s string) (float64, bool) {
	for _, f := range strings.Fields(s) {
		if v, err := strconv.ParseFloat(f, 64); err == nil {
			return v, true
		}
	}
	return 0, false
}

// rocketParseVersion converts a brokerVersionDesc such as "V5_3_2" into
// "5.3.2". It returns "" for empty or non-numeric input.
func rocketParseVersion(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 64 {
		return ""
	}
	s = strings.TrimPrefix(s, "V")
	s = strings.TrimPrefix(s, "v")
	s = strings.ReplaceAll(s, "_", ".")
	parts := strings.Split(s, ".")
	if len(parts) < 2 || len(parts) > 4 {
		return ""
	}
	for _, part := range parts {
		if part == "" {
			return ""
		}
		for _, r := range part {
			if r < '0' || r > '9' {
				return ""
			}
		}
	}
	return s
}

// ---------------------------------------------------------------------------
// Cluster / broker helpers
// ---------------------------------------------------------------------------

type rocketClusterInfo struct {
	BrokerAddrTable  map[string]rocketBrokerData `json:"brokerAddrTable"`
	ClusterAddrTable map[string][]string         `json:"clusterAddrTable"`
}

type rocketBrokerData struct {
	BrokerAddrs        map[string]string `json:"brokerAddrs"`
	BrokerName         string            `json:"brokerName"`
	Cluster            string            `json:"cluster"`
	EnableActingMaster bool              `json:"enableActingMaster"`
}

type rocketBrokerEntry struct {
	Cluster string
	Name    string
	ID      string
	Addr    string
}

// rocketClusterBrokers flattens brokerAddrTable into one entry per broker
// address (master and slaves), sorted by cluster, broker name and broker id.
func rocketClusterBrokers(info rocketClusterInfo) []rocketBrokerEntry {
	names := make([]string, 0, len(info.BrokerAddrTable))
	for name := range info.BrokerAddrTable {
		names = append(names, name)
	}
	sort.Strings(names)
	var out []rocketBrokerEntry
	for _, mapKey := range names {
		b := info.BrokerAddrTable[mapKey]
		name := b.BrokerName
		if name == "" {
			name = mapKey
		}
		cluster := b.Cluster
		if cluster == "" {
			cluster = rocketClusterOf(info, name)
		}
		ids := make([]string, 0, len(b.BrokerAddrs))
		for id, addr := range b.BrokerAddrs {
			if strings.TrimSpace(addr) != "" {
				ids = append(ids, id)
			}
		}
		sort.Slice(ids, func(i, j int) bool { return rocketBrokerIDLess(ids[i], ids[j]) })
		for _, id := range ids {
			out = append(out, rocketBrokerEntry{
				Cluster: cluster,
				Name:    name,
				ID:      id,
				Addr:    strings.TrimSpace(b.BrokerAddrs[id]),
			})
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Cluster != out[j].Cluster {
			return out[i].Cluster < out[j].Cluster
		}
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return rocketBrokerIDLess(out[i].ID, out[j].ID)
	})
	return out
}

func rocketClusterOf(info rocketClusterInfo, brokerName string) string {
	clusters := make([]string, 0, len(info.ClusterAddrTable))
	for c := range info.ClusterAddrTable {
		clusters = append(clusters, c)
	}
	sort.Strings(clusters)
	for _, c := range clusters {
		for _, member := range info.ClusterAddrTable[c] {
			if member == brokerName {
				return c
			}
		}
	}
	return ""
}

func rocketBrokerIDLess(a, b string) bool {
	an, aerr := strconv.Atoi(a)
	bn, berr := strconv.Atoi(b)
	if aerr == nil && berr == nil {
		return an < bn
	}
	return a < b
}

// rocketMasterBrokers returns one administration endpoint per broker name,
// preferring broker id 0 (the master) and falling back to the first available
// address for broker names that only expose a slave.
func rocketMasterBrokers(info rocketClusterInfo) []rocketBrokerEntry {
	all := rocketClusterBrokers(info)
	out := make([]rocketBrokerEntry, 0, len(all))
	seen := make(map[string]bool, len(all))
	for _, b := range all {
		if b.ID == "0" && !seen[b.Name] {
			seen[b.Name] = true
			out = append(out, b)
		}
	}
	for _, b := range all {
		if !seen[b.Name] {
			seen[b.Name] = true
			out = append(out, b)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Cluster != out[j].Cluster {
			return out[i].Cluster < out[j].Cluster
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func (c *rocketConn) clusterInfo(ctx context.Context) (rocketClusterInfo, error) {
	var info rocketClusterInfo
	obj, err := c.call(ctx, c.addr, rocketCodeClusterInfo, nil, nil)
	if err != nil {
		return info, err
	}
	if err := rocketDecode(obj, &info); err != nil {
		return info, fmt.Errorf("RocketMQ 集群信息解析失败：%w", err)
	}
	return info, nil
}

// runtimeInfos queries GET_BROKER_RUNTIME_INFO from several brokers in
// parallel (bounded) and returns a table per input broker (nil on failure).
func (c *rocketConn) runtimeInfos(ctx context.Context, brokers []rocketBrokerEntry) []map[string]string {
	out := make([]map[string]string, len(brokers))
	if len(brokers) == 0 {
		return out
	}
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, b := range brokers {
		wg.Add(1)
		go func(i int, addr string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			table, err := c.runtimeInfo(ctx, addr)
			if err == nil {
				out[i] = table
			}
		}(i, b.Addr)
	}
	wg.Wait()
	return out
}

type rocketRuntimeInfo struct {
	Table map[string]string `json:"table"`
}

func (c *rocketConn) runtimeInfo(ctx context.Context, addr string) (map[string]string, error) {
	obj, err := c.call(ctx, addr, rocketCodeBrokerRuntime, nil, nil)
	if err != nil {
		return nil, err
	}
	var rt rocketRuntimeInfo
	if err := rocketDecode(obj, &rt); err != nil {
		return nil, fmt.Errorf("RocketMQ Broker 运行时信息解析失败：%w", err)
	}
	return rt.Table, nil
}
