package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// rocketCommand is the parsed form of one read-only RocketMQ admin command.
type rocketCommand struct {
	Verb  string // upper-case verb: HELP/TOPICS/TOPIC/GROUPS/GROUP/CONSUMERS/BROKERS/CLUSTER/LAG
	Topic string
	Group string
}

func rocketLimit(limit int) int {
	if limit <= 0 {
		return rocketMQDefaultLimit
	}
	if limit > rocketMQMaxLimit {
		return rocketMQMaxLimit
	}
	return limit
}

func rocketResultFields(columns, types []string) []field {
	if len(columns) > rocketMQMaxColumns {
		columns = columns[:rocketMQMaxColumns]
	}
	out := make([]field, len(columns))
	for i, name := range columns {
		typ := "String"
		if i < len(types) && types[i] != "" {
			typ = types[i]
		}
		out[i] = field{Name: name, Type: typ}
	}
	return out
}

func rocketNewResult(columns, types []string) result {
	return result{Columns: rocketResultFields(columns, types), Rows: [][]any{}}
}

// rocketTokens splits a command into whitespace-separated tokens, supporting
// single/double quotes. Names containing whitespace are rejected later by
// the name validator.
func rocketTokens(text string) ([]string, error) {
	if len(text) > 8192 {
		return nil, errors.New("RocketMQ 命令过长，请精简后重试")
	}
	if strings.ContainsRune(text, 0) {
		return nil, errors.New("RocketMQ 命令包含无效字符")
	}
	var out []string
	var b strings.Builder
	var quote rune
	inToken := false
	for _, r := range text {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else if unicode.IsControl(r) {
				return nil, errors.New("RocketMQ 命令包含无效字符")
			} else {
				b.WriteRune(r)
			}
			inToken = true
		case r == '\'' || r == '"':
			quote = r
			inToken = true
		case unicode.IsSpace(r):
			if inToken {
				out = append(out, b.String())
				b.Reset()
				inToken = false
			}
		default:
			if unicode.IsControl(r) {
				return nil, errors.New("RocketMQ 命令包含无效字符")
			}
			b.WriteRune(r)
			inToken = true
		}
	}
	if quote != 0 {
		return nil, errors.New("RocketMQ 命令引号未闭合")
	}
	if inToken {
		out = append(out, b.String())
	}
	return out, nil
}

// rocketValidName checks a Topic/Group name: non-empty valid UTF-8, at most
// max characters, and no whitespace or control characters. Characters that
// are legal in RocketMQ names such as '%', '|', '_' and '-' are allowed
// (for example %RETRY%group, %DLQ%group and group|topic subscriptions).
func rocketValidName(name string, max int) error {
	if name == "" {
		return errors.New("名称不能为空")
	}
	if !utf8.ValidString(name) {
		return errors.New("不是有效的 UTF-8 文本")
	}
	if utf8.RuneCountInString(name) > max {
		return fmt.Errorf("长度不能超过 %d 个字符", max)
	}
	for _, r := range name {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return errors.New("不能包含空白或控制字符")
		}
	}
	return nil
}

// parseRocket parses a RocketMQ admin command. It is intentionally a strict
// allow-list: every unknown verb, including every write/mutation verb, is
// rejected with an error starting with rocketReadOnlyPrefix.
func parseRocket(text string) (rocketCommand, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return rocketCommand{}, fmt.Errorf("%s：请输入 HELP 查看可用命令", rocketReadOnlyPrefix)
	}
	toks, err := rocketTokens(text)
	if err != nil {
		return rocketCommand{}, err
	}
	if len(toks) == 0 {
		return rocketCommand{}, fmt.Errorf("%s：请输入 HELP 查看可用命令", rocketReadOnlyPrefix)
	}
	verb := strings.ToUpper(toks[0])
	cmd := rocketCommand{Verb: verb}
	switch verb {
	case "HELP":
		if len(toks) != 1 {
			return rocketCommand{}, errors.New("HELP 不接受参数")
		}
	case "TOPICS":
		if len(toks) != 1 {
			return rocketCommand{}, errors.New("TOPICS 不接受参数")
		}
	case "TOPIC":
		if len(toks) != 2 {
			return rocketCommand{}, errors.New("用法：TOPIC <topic>")
		}
		if err := rocketValidName(toks[1], 128); err != nil {
			return rocketCommand{}, fmt.Errorf("Topic 名称无效：%v", err)
		}
		cmd.Topic = toks[1]
	case "GROUPS":
		if len(toks) != 1 {
			return rocketCommand{}, errors.New("GROUPS 不接受参数")
		}
	case "GROUP", "CONSUMERS":
		if len(toks) != 2 {
			return rocketCommand{}, fmt.Errorf("用法：%s <group>", verb)
		}
		if err := rocketValidName(toks[1], 127); err != nil {
			return rocketCommand{}, fmt.Errorf("消费组名称无效：%v", err)
		}
		cmd.Group = toks[1]
	case "BROKERS", "CLUSTER":
		if len(toks) != 1 {
			return rocketCommand{}, fmt.Errorf("%s 不接受参数", verb)
		}
	case "LAG":
		if len(toks) > 2 {
			return rocketCommand{}, errors.New("用法：LAG [group]")
		}
		if len(toks) == 2 {
			if err := rocketValidName(toks[1], 127); err != nil {
				return rocketCommand{}, fmt.Errorf("消费组名称无效：%v", err)
			}
			cmd.Group = toks[1]
		}
	default:
		return rocketCommand{}, fmt.Errorf("%s：不支持命令 %q，请输入 HELP 查看可用命令", rocketReadOnlyPrefix, toks[0])
	}
	return cmd, nil
}

var rocketHelpRows = [][]any{
	{"HELP", "显示 RocketMQ 只读管理命令说明"},
	{"TOPICS", "列出名称服务器登记的 Topic（按名称排序）"},
	{"TOPIC <topic>", "查看 Topic 的路由队列数、权限与消息数量"},
	{"GROUPS", "列出集群消费组及其配置"},
	{"GROUP <group>", "查看消费组配置、消费进度与在线消费者数（别名 CONSUMERS）"},
	{"CONSUMERS <group>", "GROUP 的别名，查看消费组配置与消费进度"},
	{"BROKERS", "列出 Broker、版本、吞吐与运行时信息（别名 CLUSTER）"},
	{"CLUSTER", "BROKERS 的别名"},
	{"LAG [group]", "按消费组、Topic 和 Broker 查看积压及位点，省略 group 时展示全部已提交位点"},
}

func (s *source) rocketExec(ctx context.Context, cmd rocketCommand, limit int) (result, error) {
	if s == nil || s.rocket == nil {
		return result{}, errors.New("RocketMQ 连接未初始化")
	}
	c := s.rocket
	lim := rocketLimit(limit)
	switch strings.ToUpper(cmd.Verb) {
	case "HELP":
		out := rocketNewResult([]string{"命令", "说明"}, []string{"String", "String"})
		for _, row := range rocketHelpRows {
			if !out.add(row, lim) {
				break
			}
		}
		return out, nil
	case "TOPICS":
		return c.rocketTopics(ctx, lim)
	case "TOPIC":
		return c.rocketTopic(ctx, cmd.Topic, lim)
	case "GROUPS":
		return c.rocketGroups(ctx, lim)
	case "GROUP", "CONSUMERS":
		return c.rocketGroup(ctx, cmd.Group, lim)
	case "BROKERS", "CLUSTER":
		return c.rocketBrokers(ctx, lim)
	case "LAG":
		return c.rocketLag(ctx, cmd.Group, lim)
	default:
		return result{}, fmt.Errorf("%s：不支持该命令，请输入 HELP 查看可用命令", rocketReadOnlyPrefix)
	}
}

// ---------------------------------------------------------------------------
// NameServer / Broker data fetchers
// ---------------------------------------------------------------------------

func (c *rocketConn) topicList(ctx context.Context) ([]string, error) {
	obj, err := c.call(ctx, c.addr, rocketCodeAllTopicList, nil, nil)
	if err != nil {
		return nil, err
	}
	var body struct {
		TopicList []string `json:"topicList"`
	}
	if err := rocketDecode(obj, &body); err != nil {
		return nil, fmt.Errorf("RocketMQ Topic 列表解析失败：%w", err)
	}
	seen := make(map[string]bool, len(body.TopicList))
	names := make([]string, 0, len(body.TopicList))
	for _, name := range body.TopicList {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

type rocketRouteBroker struct {
	BrokerAddrs        map[string]string `json:"brokerAddrs"`
	BrokerName         string            `json:"brokerName"`
	Cluster            string            `json:"cluster"`
	EnableActingMaster bool              `json:"enableActingMaster"`
}

type rocketRouteQueue struct {
	BrokerName     string `json:"brokerName"`
	Perm           int    `json:"perm"`
	ReadQueueNums  int    `json:"readQueueNums"`
	TopicSysFlag   int    `json:"topicSysFlag"`
	WriteQueueNums int    `json:"writeQueueNums"`
}

type rocketRouteInfo struct {
	BrokerDatas []rocketRouteBroker `json:"brokerDatas"`
	QueueDatas  []rocketRouteQueue  `json:"queueDatas"`
}

func rocketRouteMasterAddr(b rocketRouteBroker) string {
	if addr := strings.TrimSpace(b.BrokerAddrs["0"]); addr != "" {
		return addr
	}
	ids := make([]string, 0, len(b.BrokerAddrs))
	for id, addr := range b.BrokerAddrs {
		if strings.TrimSpace(addr) != "" {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return ""
	}
	sort.Slice(ids, func(i, j int) bool { return rocketBrokerIDLess(ids[i], ids[j]) })
	return strings.TrimSpace(b.BrokerAddrs[ids[0]])
}

func (c *rocketConn) topicRoute(ctx context.Context, topic string) (rocketRouteInfo, error) {
	var route rocketRouteInfo
	obj, err := c.call(ctx, c.addr, rocketCodeTopicRoute, map[string]string{"topic": topic}, nil)
	if err != nil {
		return route, err
	}
	if err := rocketDecode(obj, &route); err != nil {
		return route, fmt.Errorf("RocketMQ Topic 路由解析失败：%w", err)
	}
	return route, nil
}

func rocketTopicNotFound(err error) bool {
	var be *rocketBrokerError
	if !errors.As(err, &be) {
		return false
	}
	if be.Code == 17 {
		return true
	}
	remark := strings.ToLower(be.Remark)
	return strings.Contains(remark, "no topic route info") || strings.Contains(remark, "topic route not exist")
}

type rocketQueueOffset struct {
	LastUpdateTimestamp int64  `json:"lastUpdateTimestamp"`
	MaxOffset           *int64 `json:"maxOffset"`
	MinOffset           *int64 `json:"minOffset"`
}

type rocketTopicStats struct {
	OffsetTable map[string]rocketQueueOffset `json:"offsetTable"`
}

func (c *rocketConn) topicStats(ctx context.Context, addr, topic string) (rocketTopicStats, error) {
	var stats rocketTopicStats
	obj, err := c.call(ctx, addr, rocketCodeTopicStats, map[string]string{"topic": topic}, nil)
	if err != nil {
		return stats, err
	}
	if err := rocketDecode(obj, &stats); err != nil {
		return stats, fmt.Errorf("RocketMQ Topic 统计解析失败：%w", err)
	}
	return stats, nil
}

// Offset zero is valid. Missing fields, expired segments, duplicate or
// missing queues must never silently turn into a lower message count.
func (stats rocketTopicStats) retained(topic string, q rocketRouteQueue) (int64, int64, bool) {
	if q.ReadQueueNums <= 0 || len(stats.OffsetTable) != q.ReadQueueNums {
		return 0, 0, false
	}
	seen := map[int64]bool{}
	var n, last int64
	for k, off := range stats.OffsetTable {
		key, ok := rocketParseQueueKey(k)
		if !ok || key.Topic != topic || key.BrokerName != q.BrokerName || key.QueueID >= int64(q.ReadQueueNums) || seen[key.QueueID] ||
			off.MinOffset == nil || off.MaxOffset == nil || *off.MinOffset < 0 || *off.MaxOffset < *off.MinOffset {
			return 0, 0, false
		}
		seen[key.QueueID] = true
		diff := *off.MaxOffset - *off.MinOffset
		if diff > math.MaxInt64-n {
			return 0, 0, false
		}
		n += diff
		last = max(last, off.LastUpdateTimestamp)
	}
	return n, last, true
}

func rocketPermName(perm int) string {
	var parts []string
	if perm&4 != 0 {
		parts = append(parts, "READ")
	}
	if perm&2 != 0 {
		parts = append(parts, "WRITE")
	}
	if len(parts) == 0 {
		return "NONE"
	}
	return strings.Join(parts, "|")
}

// rocketQueueKey is the canonical form of the object-like JSON key used by
// broker offset tables ({"brokerName":..,"queueId":..,"topic":..}).
type rocketQueueKey struct {
	BrokerName string `json:"brokerName"`
	QueueID    int64  `json:"queueId"`
	Topic      string `json:"topic"`
}

func rocketParseQueueKey(s string) (rocketQueueKey, bool) {
	key := rocketQueueKey{QueueID: -1}
	valid := func() bool { return key.BrokerName != "" && key.Topic != "" && key.QueueID >= 0 }
	if err := json.Unmarshal([]byte(s), &key); err == nil {
		return key, valid()
	}
	if !strings.HasPrefix(s, "MessageQueue [") {
		return rocketQueueKey{}, false
	}
	key = rocketQueueKey{QueueID: -1}
	// Fallback for Java MessageQueue.toString() style keys.
	fields := strings.FieldsFunc(s, func(r rune) bool {
		return r == ' ' || r == ',' || r == '[' || r == ']'
	})
	for _, field := range fields {
		kv := strings.SplitN(field, "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "topic":
			key.Topic = kv[1]
		case "brokerName":
			key.BrokerName = kv[1]
		case "queueId":
			if n, err := strconv.ParseInt(kv[1], 10, 64); err == nil {
				key.QueueID = n
			}
		}
	}
	return key, valid()
}

type rocketGroupConfig struct {
	Attributes                     map[string]string `json:"attributes"`
	BrokerID                       int64             `json:"brokerId"`
	ConsumeBroadcastEnable         bool              `json:"consumeBroadcastEnable"`
	ConsumeEnable                  bool              `json:"consumeEnable"`
	ConsumeFromMinEnable           bool              `json:"consumeFromMinEnable"`
	ConsumeMessageOrderly          bool              `json:"consumeMessageOrderly"`
	ConsumeTimeoutMinute           int64             `json:"consumeTimeoutMinute"`
	GroupName                      string            `json:"groupName"`
	GroupRetryPolicy               json.RawMessage   `json:"groupRetryPolicy"`
	GroupSysFlag                   int64             `json:"groupSysFlag"`
	NotifyConsumerIdsChangedEnable bool              `json:"notifyConsumerIdsChangedEnable"`
	RetryMaxTimes                  int64             `json:"retryMaxTimes"`
	RetryQueueNums                 int64             `json:"retryQueueNums"`
	WhichBrokerWhenConsumeSlowly   int64             `json:"whichBrokerWhenConsumeSlowly"`
}

func (g rocketGroupConfig) retryPolicyName() string {
	if len(g.GroupRetryPolicy) == 0 {
		return ""
	}
	var policy struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(g.GroupRetryPolicy, &policy); err == nil && policy.Type != "" {
		return policy.Type
	}
	var s string
	if err := json.Unmarshal(g.GroupRetryPolicy, &s); err == nil {
		return s
	}
	return ""
}

type rocketGroupList struct {
	SubscriptionGroupTable map[string]rocketGroupConfig `json:"subscriptionGroupTable"`
	ForbiddenTable         map[string]any               `json:"forbiddenTable"`
}

func (c *rocketConn) groupsOnBroker(ctx context.Context, addr string) (map[string]rocketGroupConfig, error) {
	obj, err := c.call(ctx, addr, rocketCodeAllSubscriptionGroup, nil, nil)
	if err != nil {
		return nil, err
	}
	var body rocketGroupList
	if err := rocketDecode(obj, &body); err != nil {
		return nil, fmt.Errorf("RocketMQ 消费组配置解析失败：%w", err)
	}
	if body.SubscriptionGroupTable == nil {
		return map[string]rocketGroupConfig{}, nil
	}
	for name, g := range body.SubscriptionGroupTable {
		if g.GroupName == "" {
			g.GroupName = name
			body.SubscriptionGroupTable[name] = g
		}
	}
	return body.SubscriptionGroupTable, nil
}

// allGroups merges subscription group configs across masters. okCount reports
// how many brokers answered; lastErr is the last non-nil failure. An error is
// returned only when every broker failed.
func (c *rocketConn) allGroups(ctx context.Context, masters []rocketBrokerEntry) (map[string]rocketGroupConfig, int, error) {
	merged := make(map[string]rocketGroupConfig)
	okCount := 0
	var lastErr error
	for _, b := range masters {
		if err := ctx.Err(); err != nil {
			lastErr = err
			break
		}
		groups, err := c.groupsOnBroker(ctx, b.Addr)
		if err != nil {
			lastErr = err
			continue
		}
		okCount++
		for name, g := range groups {
			if _, exists := merged[name]; !exists {
				merged[name] = g
			}
		}
	}
	if okCount == 0 && len(masters) > 0 && lastErr != nil {
		return nil, okCount, lastErr
	}
	return merged, okCount, lastErr
}

type rocketConsumerList struct {
	ConsumerIDList []string `json:"consumerIdList"`
}

func (c *rocketConn) consumerIDs(ctx context.Context, addr, group string) ([]string, error) {
	obj, err := c.call(ctx, addr, rocketCodeConsumerListByGroup, map[string]string{"consumerGroup": group}, nil)
	if err != nil {
		return nil, err
	}
	var body rocketConsumerList
	if err := rocketDecode(obj, &body); err != nil {
		return nil, fmt.Errorf("RocketMQ 在线消费者解析失败：%w", err)
	}
	return body.ConsumerIDList, nil
}

// rocketNoConsumer reports the broker's "no consumer for this group" reply,
// which is a normal state rather than a collection failure.
func rocketNoConsumer(err error) bool {
	var be *rocketBrokerError
	if !errors.As(err, &be) {
		return false
	}
	return be.Code == 1 && strings.Contains(strings.ToLower(be.Remark), "no consumer")
}

type rocketOffsetWrapper struct {
	BrokerOffset   *int64 `json:"brokerOffset"`
	ConsumerOffset *int64 `json:"consumerOffset"`
	LastTimestamp  int64  `json:"lastTimestamp"`
	PullOffset     int64  `json:"pullOffset"`
}

type rocketConsumeStats struct {
	ConsumeTPS  float64                        `json:"consumeTps"`
	OffsetTable map[string]rocketOffsetWrapper `json:"offsetTable"`
}

type rocketBrokerConsumeStats struct {
	BrokerAddr        string                                   `json:"brokerAddr"`
	ConsumeStatsList  []map[string]rocketGroupConsumeStatsList `json:"consumeStatsList"`
	TotalDiff         int64                                    `json:"totalDiff"`
	TotalInflightDiff int64                                    `json:"totalInflightDiff"`
}

// rocketBrokerGroupStats queries GET_CONSUME_STATS on one broker and merges
// its queue-level offset table into per-topic lag. When topics is non-empty
// it is sent as a ';'-joined topicList, bypassing the broker's default of
// only returning topics that already have committed offsets.
func (c *rocketConn) rocketBrokerGroupStats(ctx context.Context, broker rocketBrokerEntry, group string, topics []string) (map[string]*rocketTopicLag, error) {
	ext := map[string]string{"consumerGroup": group}
	if len(topics) > 0 {
		ext["topicList"] = strings.Join(topics, ";")
	}
	obj, err := c.call(ctx, broker.Addr, rocketCodeConsumeStats, ext, nil)
	if err != nil {
		return nil, err
	}
	var stats rocketConsumeStats
	if err := rocketDecode(obj, &stats); err != nil {
		return nil, fmt.Errorf("RocketMQ 消费进度解析失败：%w", err)
	}
	return stats.byTopic(broker.Name)
}

func (stats rocketConsumeStats) byTopic(broker string) (map[string]*rocketTopicLag, error) {
	invalid := errors.New("Broker 返回的消费位点缺失或无效")
	if stats.OffsetTable == nil {
		return nil, invalid
	}
	out := make(map[string]*rocketTopicLag)
	seen := map[rocketQueueKey]bool{}
	for key, w := range stats.OffsetTable {
		qk, ok := rocketParseQueueKey(key)
		if !ok || qk.BrokerName != broker || seen[qk] || w.BrokerOffset == nil || w.ConsumerOffset == nil ||
			*w.ConsumerOffset < 0 || *w.BrokerOffset < *w.ConsumerOffset {
			return nil, invalid
		}
		seen[qk] = true
		t := out[qk.Topic]
		if t == nil {
			t = &rocketTopicLag{Topic: qk.Topic}
			out[qk.Topic] = t
		}
		if *w.BrokerOffset > math.MaxInt64-t.BrokerOffset || *w.ConsumerOffset > math.MaxInt64-t.ConsumerOffset {
			return nil, invalid
		}
		t.Queues++
		t.BrokerOffset += *w.BrokerOffset
		t.ConsumerOffset += *w.ConsumerOffset
		t.Lag = t.BrokerOffset - t.ConsumerOffset
	}
	return out, nil
}

// rocketTopicLag is the per-group, per-topic consume lag aggregate.
type rocketTopicLag struct {
	Topic          string
	Queues         int64
	Lag            int64
	BrokerOffset   int64
	ConsumerOffset int64
}

// Never return a partial total. A smaller sum after a broker failure would
// otherwise be interpreted as recovery by the alert evaluator.
func (c *rocketConn) rocketBacklogTotals(ctx context.Context, masters []rocketBrokerEntry) (int64, error) {
	if len(masters) == 0 {
		return 0, errors.New("没有可采集消息积压的 Broker")
	}
	var total int64
	for _, b := range masters {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		obj, err := c.call(ctx, b.Addr, rocketCodeBrokerConsumeStats, nil, nil)
		if err != nil {
			return 0, errors.New("未能从所有 Broker 采集消息积压，请检查连接、权限或超时")
		}
		// rocketParseJSON preserves numbers. Inspect just the aggregate,
		// without decoding the full per-group offset table a second time.
		value, _ := obj["totalDiff"].(json.Number)
		n, err := value.Int64()
		if err != nil || n < 0 || n > math.MaxInt64-total {
			return 0, errors.New("Broker 返回的消息积压统计 totalDiff 缺失、无效或超出范围")
		}
		total += n
	}
	return total, nil
}

// rocketGroupLagByBroker collects lag for a group from every master broker.
// When no broker has committed offsets and allowFallback is true, it retries
// with an explicit list of user topics. The fallback is only used when the
// caller has verified that the group exists, because GET_CONSUME_STATS does
// not validate the consumer group when given a topicList. It returns whether
// the topic-list fallback was used.
func (c *rocketConn) rocketGroupLagByBroker(ctx context.Context, info rocketClusterInfo, masters []rocketBrokerEntry, group string, allowFallback bool) (map[string]map[string]*rocketTopicLag, bool, error) {
	perBroker := make(map[string]map[string]*rocketTopicLag)
	okCount := 0
	var lastErr error
	for _, b := range masters {
		if err := ctx.Err(); err != nil {
			lastErr = err
			break
		}
		stats, err := c.rocketBrokerGroupStats(ctx, b, group, nil)
		if err != nil {
			lastErr = err
			continue
		}
		okCount++
		if len(stats) > 0 {
			perBroker[b.Name] = stats
		}
	}
	if okCount == 0 && len(masters) > 0 && lastErr != nil {
		return nil, false, lastErr
	}
	if len(perBroker) == 0 && allowFallback {
		topics, err := c.topicList(ctx)
		if err != nil {
			if lastErr == nil {
				lastErr = err
			}
			return perBroker, false, lastErr
		}
		candidates := rocketFallbackTopics(topics, info)
		if len(candidates) == 0 || len(candidates) > 2000 {
			return perBroker, false, lastErr
		}
		for _, b := range masters {
			if err := ctx.Err(); err != nil {
				lastErr = err
				break
			}
			stats, err := c.rocketBrokerGroupStats(ctx, b, group, candidates)
			if err != nil {
				lastErr = err
				continue
			}
			nonZero := make(map[string]*rocketTopicLag, len(stats))
			for topic, st := range stats {
				if st.BrokerOffset != 0 || st.ConsumerOffset != 0 || st.Lag != 0 {
					nonZero[topic] = st
				}
			}
			if len(nonZero) > 0 {
				perBroker[b.Name] = nonZero
			}
		}
		return perBroker, true, lastErr
	}
	return perBroker, false, lastErr
}

// rocketFallbackTopics removes obvious system/broker/cluster topics so the
// explicit-topic fallback stays small and focused on user topics.
func rocketFallbackTopics(topics []string, info rocketClusterInfo) []string {
	skip := map[string]bool{
		"TBW102":                     true,
		"SELF_TEST_TOPIC":            true,
		"BenchmarkTest":              true,
		"SCHEDULE_TOPIC_XXXX":        true,
		"OFFSET_MOVED_EVENT":         true,
		"TRANS_CHECK_MAX_TIME_TOPIC": true,
	}
	for _, b := range rocketClusterBrokers(info) {
		skip[b.Name] = true
	}
	for cluster := range info.ClusterAddrTable {
		skip[cluster] = true
	}
	out := make([]string, 0, len(topics))
	for _, t := range topics {
		if skip[t] {
			continue
		}
		if strings.HasPrefix(t, "%RETRY%") || strings.HasPrefix(t, "%DLQ%") {
			continue
		}
		if strings.HasPrefix(t, "RMQ_SYS_") || strings.HasPrefix(t, "rmq_sys_") {
			continue
		}
		if strings.HasSuffix(t, "_REPLY_TOPIC") {
			continue
		}
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

func (c *rocketConn) rocketTopics(ctx context.Context, limit int) (result, error) {
	names, err := c.topicList(ctx)
	if err != nil {
		return result{}, err
	}
	out := rocketNewResult([]string{"topic"}, []string{"String"})
	for _, name := range names {
		if !out.add([]any{name}, limit) {
			break
		}
	}
	return out, nil
}

func (c *rocketConn) rocketTopic(ctx context.Context, topic string, limit int) (result, error) {
	route, err := c.topicRoute(ctx, topic)
	if err != nil {
		if rocketTopicNotFound(err) {
			return result{}, fmt.Errorf("Topic 不存在：%s", topic)
		}
		return result{}, err
	}
	brokerByName := make(map[string]rocketRouteBroker)
	for _, b := range route.BrokerDatas {
		name := b.BrokerName
		if name == "" {
			continue
		}
		if _, exists := brokerByName[name]; !exists {
			brokerByName[name] = b
		}
	}
	queueByName := make(map[string]rocketRouteQueue)
	names := make(map[string]bool)
	for _, q := range route.QueueDatas {
		if q.BrokerName == "" {
			continue
		}
		queueByName[q.BrokerName] = q
		names[q.BrokerName] = true
	}
	for name := range brokerByName {
		names[name] = true
	}
	sortedNames := make([]string, 0, len(names))
	for name := range names {
		sortedNames = append(sortedNames, name)
	}
	sort.Strings(sortedNames)

	// Optional per-broker message totals (GET_TOPIC_STATS_INFO). Failures are
	// degraded to empty cells instead of failing the whole command.
	type topicTotals struct {
		messages int64
		last     int64
	}
	totals := make(map[string]topicTotals)
	for _, name := range sortedNames {
		q, hasQueue := queueByName[name]
		if !hasQueue {
			continue
		}
		b := brokerByName[name]
		addr := rocketRouteMasterAddr(b)
		if addr == "" || q.ReadQueueNums <= 0 {
			continue
		}
		stats, err := c.topicStats(ctx, addr, topic)
		if err != nil {
			continue
		}
		if n, last, ok := stats.retained(topic, q); ok {
			totals[name] = topicTotals{messages: n, last: last}
		}
	}

	columns := []string{"topic", "cluster", "brokerName", "brokerAddr", "readQueueNums", "writeQueueNums", "perm", "permName", "messageCount", "lastUpdateTimestamp", "note"}
	types := []string{"String", "String", "String", "String", "Int32", "Int32", "Int32", "String", "Int64", "Int64", "String"}
	out := rocketNewResult(columns, types)
	for _, name := range sortedNames {
		b := brokerByName[name]
		q, hasQueue := queueByName[name]
		addr := rocketRouteMasterAddr(b)
		note := ""
		if !hasQueue {
			note = "路由未返回该 Broker 的队列配置"
		}
		var messages, last any
		if tt, ok := totals[name]; ok {
			messages = tt.messages
			last = tt.last
		} else if hasQueue {
			note = "消息统计不可用（Broker 未返回 Topic 统计）"
		}
		row := []any{
			topic, b.Cluster, name, addr,
			q.ReadQueueNums, q.WriteQueueNums, q.Perm, rocketPermName(q.Perm),
			messages, last, note,
		}
		if !out.add(row, limit) {
			break
		}
	}
	return out, nil
}

func (c *rocketConn) rocketGroups(ctx context.Context, limit int) (result, error) {
	info, err := c.clusterInfo(ctx)
	if err != nil {
		return result{}, err
	}
	masters := rocketMasterBrokers(info)
	groups, _, err := c.allGroups(ctx, masters)
	if err != nil {
		return result{}, err
	}
	names := make([]string, 0, len(groups))
	for name := range groups {
		names = append(names, name)
	}
	sort.Strings(names)
	columns := []string{
		"group", "consumeEnable", "consumeBroadcastEnable", "consumeMessageOrderly",
		"consumeFromMinEnable", "consumeTimeoutMinute", "retryQueueNums", "retryMaxTimes",
		"retryPolicy", "brokerId", "whichBrokerWhenConsumeSlowly",
		"notifyConsumerIdsChangedEnable", "groupSysFlag",
	}
	types := []string{
		"String", "Bool", "Bool", "Bool", "Bool", "Int64", "Int64", "Int64",
		"String", "Int64", "Int64", "Bool", "Int64",
	}
	out := rocketNewResult(columns, types)
	for _, name := range names {
		g := groups[name]
		row := []any{
			name, g.ConsumeEnable, g.ConsumeBroadcastEnable, g.ConsumeMessageOrderly,
			g.ConsumeFromMinEnable, g.ConsumeTimeoutMinute, g.RetryQueueNums, g.RetryMaxTimes,
			g.retryPolicyName(), g.BrokerID, g.WhichBrokerWhenConsumeSlowly,
			g.NotifyConsumerIdsChangedEnable, g.GroupSysFlag,
		}
		if !out.add(row, limit) {
			break
		}
	}
	return out, nil
}

func (c *rocketConn) rocketGroup(ctx context.Context, group string, limit int) (result, error) {
	info, err := c.clusterInfo(ctx)
	if err != nil {
		return result{}, err
	}
	masters := rocketMasterBrokers(info)
	groups, okCount, groupErr := c.allGroups(ctx, masters)
	cfg, exists := groups[group]
	lagByBroker, usedFallback, lagErr := c.rocketGroupLagByBroker(ctx, info, masters, group, exists)

	// Online consumers: query each master; "no consumer" is a normal state.
	online := make(map[string]bool)
	var consumerErr error
	for _, b := range masters {
		if err := ctx.Err(); err != nil {
			break
		}
		ids, err := c.consumerIDs(ctx, b.Addr, group)
		if err != nil {
			if !rocketNoConsumer(err) {
				consumerErr = err
			}
			continue
		}
		for _, id := range ids {
			if id != "" {
				online[id] = true
			}
		}
	}

	if !exists && len(lagByBroker) == 0 {
		// Only claim the group is absent when every broker answered and no
		// lag row could be built from committed offsets.
		if len(masters) == 0 {
			return result{}, fmt.Errorf("消费组不存在：%s", group)
		}
		if okCount == len(masters) && len(online) == 0 {
			return result{}, fmt.Errorf("消费组不存在：%s", group)
		}
		if groupErr != nil {
			return result{}, groupErr
		}
		if lagErr != nil {
			return result{}, lagErr
		}
		if consumerErr != nil {
			return result{}, consumerErr
		}
		return result{}, fmt.Errorf("消费组不存在：%s", group)
	}

	columns := []string{
		"group", "topic", "brokerName", "brokerId", "queues", "lag", "brokerOffset", "consumerOffset",
		"onlineConsumers", "consumeEnable", "consumeBroadcastEnable", "consumeMessageOrderly",
		"consumeTimeoutMinute", "retryQueueNums", "retryMaxTimes", "retryPolicy",
		"whichBrokerWhenConsumeSlowly", "note",
	}
	types := []string{
		"String", "String", "String", "String", "Int32", "Int64", "Int64", "Int64",
		"Int32", "Bool", "Bool", "Bool", "Int64", "Int64", "Int64", "String", "Int64", "String",
	}
	out := rocketNewResult(columns, types)
	noteParts := make([]string, 0, 3)
	if len(online) == 0 {
		noteParts = append(noteParts, "当前无在线消费者，订阅关系不可用")
	}
	if lagErr != nil || groupErr != nil || consumerErr != nil {
		noteParts = append(noteParts, "部分 Broker 返回不完整，请核对位点、配置和在线消费者")
	}
	if usedFallback {
		noteParts = append(noteParts, "未找到已提交位点，已按显式 Topic 列表估算（未做订阅过滤）")
	}
	rowNote := strings.Join(noteParts, "；")
	rowsAdded := 0
	for _, b := range masters {
		stats := lagByBroker[b.Name]
		if len(stats) == 0 {
			continue
		}
		topics := make([]string, 0, len(stats))
		for topic := range stats {
			topics = append(topics, topic)
		}
		sort.Strings(topics)
		for _, topic := range topics {
			st := stats[topic]
			row := []any{
				group, topic, b.Name, b.ID, st.Queues, st.Lag, st.BrokerOffset, st.ConsumerOffset,
				len(online), cfg.ConsumeEnable, cfg.ConsumeBroadcastEnable, cfg.ConsumeMessageOrderly,
				cfg.ConsumeTimeoutMinute, cfg.RetryQueueNums, cfg.RetryMaxTimes, cfg.retryPolicyName(),
				cfg.WhichBrokerWhenConsumeSlowly, rowNote,
			}
			rowsAdded++
			if !out.add(row, limit) {
				return out, nil
			}
		}
	}
	if rowsAdded > 0 {
		return out, nil
	}
	// No consume stats: still show the group configuration in one row and
	// explain that progress/subscription data could not be collected.
	note := "暂无已提交消费位点，无法展示订阅关系与消费积压"
	if len(online) > 0 {
		note = "当前无已提交消费位点，无法展示消费积压"
	}
	if lagErr != nil && !usedFallback {
		note = "读取消费进度失败：" + rocketShortError(lagErr)
	}
	row := []any{
		group, "", "", "", nil, nil, nil, nil,
		len(online), cfg.ConsumeEnable, cfg.ConsumeBroadcastEnable, cfg.ConsumeMessageOrderly,
		cfg.ConsumeTimeoutMinute, cfg.RetryQueueNums, cfg.RetryMaxTimes, cfg.retryPolicyName(),
		cfg.WhichBrokerWhenConsumeSlowly, note,
	}
	out.add(row, limit)
	return out, nil
}

// rocketShortError keeps degradation notes compact; connection errors already
// carry their endpoint, which is useful while remaining bounded.
func rocketShortError(err error) string {
	const max = 240
	msg := strings.TrimSpace(err.Error())
	if len([]rune(msg)) <= max {
		return msg
	}
	r := []rune(msg)
	return string(r[:max]) + "…"
}

func (c *rocketConn) rocketBrokers(ctx context.Context, limit int) (result, error) {
	info, err := c.clusterInfo(ctx)
	if err != nil {
		return result{}, err
	}
	all := rocketClusterBrokers(info)
	tables := c.runtimeInfos(ctx, all)
	columns := []string{
		"cluster", "brokerName", "brokerId", "addr", "version", "inTPS", "outTPS",
		"commitLogDiskRatio", "brokerActive", "runtime", "msgPutTotalTodayNow",
	}
	types := []string{
		"String", "String", "String", "String", "String", "Double", "Double",
		"Double", "Bool", "String", "Int64",
	}
	out := rocketNewResult(columns, types)
	for i, b := range all {
		var version, runtimeRaw any
		var inTPS, outTPS, diskRatio, msgPutToday any
		var active any
		if table := tables[i]; table != nil {
			if v := rocketParseVersion(table["brokerVersionDesc"]); v != "" {
				version = v
			}
			if v, ok := rocketFirstFloat(table["putTps"]); ok {
				inTPS = v
			}
			if v, ok := rocketFirstFloat(table["getTotalTps"]); ok {
				outTPS = v
			}
			if v, ok := rocketFirstFloat(table["commitLogDiskRatio"]); ok {
				diskRatio = v
			}
			if v, ok := table["brokerActive"]; ok {
				if parsed, err := strconv.ParseBool(v); err == nil {
					active = parsed
				}
			}
			if v := table["runtime"]; v != "" {
				runtimeRaw = v
			}
			if v, ok := rocketFirstFloat(table["msgPutTotalTodayNow"]); ok {
				msgPutToday = int64(v)
			}
		}
		row := []any{
			b.Cluster, b.Name, b.ID, b.Addr, version, inTPS, outTPS,
			diskRatio, active, runtimeRaw, msgPutToday,
		}
		if !out.add(row, limit) {
			break
		}
	}
	return out, nil
}

func (c *rocketConn) rocketLag(ctx context.Context, group string, limit int) (result, error) {
	info, err := c.clusterInfo(ctx)
	if err != nil {
		return result{}, err
	}
	masters := rocketMasterBrokers(info)
	if len(masters) == 0 {
		return result{}, errors.New("没有可查询的 Broker")
	}
	type lagKey struct{ group, topic, broker string }
	rows := make(map[lagKey]*rocketTopicLag)
	incomplete := len(rocketScopeMasters(info)) == 0
	var fallback bool
	if group != "" {
		groups, okCount, groupErr := c.allGroups(ctx, masters)
		_, exists := groups[group]
		if !exists && okCount == len(masters) && !incomplete {
			return result{}, fmt.Errorf("消费组不存在：%s", group)
		}
		lagByBroker, usedFallback, lagErr := c.rocketGroupLagByBroker(ctx, info, masters, group, exists)
		fallback = usedFallback
		incomplete = incomplete || groupErr != nil || lagErr != nil
		for broker, stats := range lagByBroker {
			for topic, st := range stats {
				rows[lagKey{group, topic, broker}] = st
			}
		}
	} else {
		// Keep broker identity: an aggregate across a subset of masters can
		// disguise a queue that stopped advancing.
		for _, b := range masters {
			if ctx.Err() != nil {
				incomplete = true
				break
			}
			obj, err := c.call(ctx, b.Addr, rocketCodeBrokerConsumeStats, nil, nil)
			var stats rocketBrokerConsumeStats
			if err != nil || rocketDecode(obj, &stats) != nil || stats.ConsumeStatsList == nil {
				incomplete = true
				continue
			}
			for _, byGroup := range stats.ConsumeStatsList {
				for name, csList := range byGroup {
					if name == "" || csList == nil {
						incomplete = true
						continue
					}
					for _, cs := range csList {
						topics, err := cs.byTopic(b.Name)
						if err != nil {
							incomplete = true
							continue
						}
						for topic, st := range topics {
							k := lagKey{name, topic, b.Name}
							if rows[k] != nil {
								incomplete = true
								continue
							}
							rows[k] = st
						}
					}
				}
			}
		}
	}
	if len(rows) == 0 {
		if incomplete {
			return result{}, errors.New("消费位点采集不完整，请检查 Broker 状态和权限")
		}
		return result{}, errors.New("暂无消费积压数据，可能尚无消费组提交消费位点")
	}
	keys := make([]lagKey, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].group != keys[j].group {
			return keys[i].group < keys[j].group
		}
		if keys[i].topic != keys[j].topic {
			return keys[i].topic < keys[j].topic
		}
		return keys[i].broker < keys[j].broker
	})
	var notes []string
	if incomplete {
		notes = append(notes, "部分 Broker 数据不完整，不可作为完整积压统计")
	}
	if fallback {
		notes = append(notes, "无已提交位点，按显式 Topic 列表估算，未做订阅过滤")
	}
	note := strings.Join(notes, "；")
	out := rocketNewResult([]string{"group", "topic", "queues", "lag", "brokerOffset", "consumerOffset", "brokerName", "note"},
		[]string{"String", "String", "Int32", "Int64", "Int64", "Int64", "String", "String"})
	for _, k := range keys {
		st := rows[k]
		if !out.add([]any{k.group, k.topic, st.Queues, st.Lag, st.BrokerOffset, st.ConsumerOffset, k.broker, note}, limit) {
			break
		}
	}
	return out, nil
}

// rocketSchema exposes NameServer topics as Explorer "tables". The frontend
// renders RocketMQ topics as a topic list and clicking one runs TOPIC <name>.
func (s *source) rocketSchema(ctx context.Context) ([]table, error) {
	if s == nil || s.rocket == nil {
		return nil, errors.New("RocketMQ 连接未初始化")
	}
	names, err := s.rocket.topicList(ctx)
	if err != nil {
		return nil, err
	}
	if len(names) > rocketMQMaxTopics {
		return nil, fmt.Errorf("RocketMQ Topic 数量超过 %d 个，请缩小范围后重试", rocketMQMaxTopics)
	}
	out := make([]table, 0, len(names))
	for _, name := range names {
		out = append(out, table{Name: name, Namespace: "", View: false, Fields: []field{}, Engine: "topic"})
	}
	return out, nil
}

// rocketVersion returns the broker version parsed from brokerVersionDesc
// (for example V5_3_2 -> 5.3.2). Any collection failure yields "" rather
// than an error so a profile still loads when runtime info is unavailable.
func (s *source) rocketVersion(ctx context.Context) (string, error) {
	if s == nil || s.rocket == nil {
		return "", nil
	}
	info, err := s.rocket.clusterInfo(ctx)
	if err != nil {
		return "", nil
	}
	masters := rocketMasterBrokers(info)
	for _, table := range s.rocket.runtimeInfos(ctx, masters) {
		if table == nil {
			continue
		}
		if v := rocketParseVersion(table["brokerVersionDesc"]); v != "" {
			return v, nil
		}
	}
	return "", nil
}
