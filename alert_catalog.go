package main

import (
	"context"
	"slices"
)

type alertMetric struct {
	Key       string  `json:"key"`
	Label     string  `json:"label"`
	Unit      string  `json:"unit"`
	Op        string  `json:"op"`
	Threshold float64 `json:"threshold"`
}

// Only alertMetric is exposed to clients. The remaining fields describe how
// to validate and sample the rule, without changing the on-disk rule format.
type alertDefinition struct {
	alertMetric
	target alertTarget
	issues []string // dependent reads, in priority order
	fixed  string   // validation error when the default condition cannot be changed
}

type alertTarget uint8

const (
	alertInstance alertTarget = iota
	alertESNode
	alertRabbitQueue
	alertKafkaGroup
	alertRocketGroup
	alertRocketDLQ
)

type alertEngine struct {
	metrics []alertDefinition
	collect func(context.Context, *source, []alertScope) map[alertScope]scopeReading
}

// The order within each engine is also the order of choices in the rule form.
var alertCatalog = buildAlertCatalog()

func buildAlertCatalog() map[string]alertEngine {
	probes := []alertDefinition{
		{alertMetric: alertMetric{"unavailable", "连接探测失败", "", ">=", 1}, fixed: "探测失败条件固定为 ≥ 1"},
		{alertMetric: alertMetric{"latency", "探测延迟", "ms", ">=", 200}},
	}
	pooled := slices.Concat(probes, []alertDefinition{
		{alertMetric: alertMetric{"connections", "连接数", "", ">=", 50}},
		{alertMetric: alertMetric{"usage", "连接占用", "%", ">=", 80}},
	})
	relational := slices.Concat(pooled, []alertDefinition{
		{alertMetric: alertMetric{"waiting", "锁等待", "", ">=", 1}},
		{alertMetric: alertMetric{"cacheHit", "缓存命中率", "%", "<", 90}},
	})
	analytics := slices.Concat(pooled, []alertDefinition{
		{alertMetric: alertMetric{"active", "运行中查询", "", ">=", 30}},
		{alertMetric: alertMetric{"slowActive", "当前慢查询（≥5秒）", "", ">=", 1}},
	})
	return map[string]alertEngine{
		"sqlite": {metrics: slices.Concat(pooled, []alertDefinition{
			{alertMetric: alertMetric{"active", "执行中请求", "", ">=", 1}},
			{alertMetric: alertMetric{"qps", "工作台请求速率", "/s", ">=", 10}},
			{alertMetric: alertMetric{"avgMs", "工作台平均耗时", "ms", ">=", 100}},
			{alertMetric: alertMetric{"failed", "累计失败请求", "", ">=", 1}},
			{alertMetric: alertMetric{"completed", "累计请求", "", ">=", 100}},
		})},
		"postgres": {metrics: slices.Concat(relational, []alertDefinition{
			{alertMetric: alertMetric{"active", "活跃会话", "", ">=", 30}},
			{alertMetric: alertMetric{"slowActive", "当前慢查询（≥5 秒）", "", ">=", 1}},
			{alertMetric: alertMetric{"tps", "事务速率", "/s", ">=", 500}},
		})},
		"mysql": {metrics: slices.Concat(relational, []alertDefinition{
			{alertMetric: alertMetric{"active", "运行线程", "", ">=", 30}},
			{alertMetric: alertMetric{"qps", "QPS", "/s", ">=", 1000}},
			{alertMetric: alertMetric{"tps", "显式事务 TPS", "/s", ">=", 500}},
			{alertMetric: alertMetric{"slowRate", "慢查询增长速率", "/s", ">=", 1}},
		})},
		"redis": {metrics: slices.Concat(pooled, []alertDefinition{
			{alertMetric: alertMetric{"blocked", "阻塞客户端", "", ">=", 1}},
			{alertMetric: alertMetric{"memory", "已用内存", "MiB", ">=", 1024}},
			{alertMetric: alertMetric{"cacheHit", "键空间命中率", "%", "<", 80}},
			{alertMetric: alertMetric{"qps", "命令速率", "/s", ">=", 10000}},
			{alertMetric: alertMetric{"slowTotal", "慢日志条数", "", ">=", 10}},
		})},
		"clickhouse": {metrics: slices.Concat(analytics, []alertDefinition{
			{alertMetric: alertMetric{"qps", "查询速率", "/s", ">=", 1000}},
			{alertMetric: alertMetric{"memory", "已用内存", "MiB", ">=", 1024}},
			{alertMetric: alertMetric{"parts", "活跃 Parts", "", ">=", 10000}},
			{alertMetric: alertMetric{"mutations", "未完成 Mutation", "", ">=", 1}},
		})},
		"doris": {metrics: analytics},
		"elasticsearch": {
			collect: esScopeSamples,
			metrics: slices.Concat(probes, []alertDefinition{
				{alertMetric: alertMetric{"clusterStatus", "集群健康状态（红0/黄1/绿2）", "", "<", 2}},
				{alertMetric: alertMetric{"nodes", "节点数量", "", "<", 1}},
				{alertMetric: alertMetric{"unassignedShards", "未分配分片", "", ">=", 1}},
				{alertMetric: alertMetric{"jvmHeapUsedPercent", "JVM 堆占用", "%", ">=", 80}, issues: []string{"stats"}},
				{alertMetric: alertMetric{"diskUsedPercent", "磁盘占用", "%", ">=", 80}, issues: []string{"stats"}},
				{alertMetric: alertMetric{"nodeDiskUsedPercent", "单节点 · 磁盘占用", "%", ">=", 80}, target: alertESNode},
				{alertMetric: alertMetric{"nodeJvmHeapUsedPercent", "单节点 · JVM 堆占用", "%", ">=", 80}, target: alertESNode},
			}),
		},
		"kafka": {
			collect: kafkaScopeSamples,
			metrics: slices.Concat(probes, []alertDefinition{
				{alertMetric: alertMetric{"brokers", "Broker 数量", "", "<", 1}, issues: []string{"metadata"}},
				{alertMetric: alertMetric{"underReplicated", "副本不足分区", "", ">=", 1}, issues: []string{"metadata"}},
				{alertMetric: alertMetric{"offlinePartitions", "离线分区", "", ">=", 1}, issues: []string{"metadata"}},
				{alertMetric: alertMetric{"messages", "消息写入速率", "/s", ">=", 1000}, issues: []string{"offsets", "metadata"}},
				{alertMetric: alertMetric{"groupLag", "消费组积压", "条", ">=", 10000}, target: alertKafkaGroup},
				{alertMetric: alertMetric{"groupStalled", "有积压且消费位点停滞", "", ">=", 1}, target: alertKafkaGroup, issues: []string{"baseline"}, fixed: "消费停滞的条件固定为 ≥ 1"},
			}),
		},
		"mongodb": {metrics: slices.Concat(probes, []alertDefinition{
			{alertMetric: alertMetric{"connections", "当前连接", "", ">=", 500}},
			{alertMetric: alertMetric{"active", "运行中操作", "", ">=", 100}, issues: []string{"operations"}},
			{alertMetric: alertMetric{"slowActive", "当前慢操作（≥5秒）", "", ">=", 1}, issues: []string{"operations"}},
			{alertMetric: alertMetric{"replicationLag", "复制延迟", "秒", ">=", 10}, issues: []string{"replication"}},
		})},
		"rabbitmq": {
			collect: rabbitScopeSamples,
			metrics: slices.Concat(probes, []alertDefinition{
				{alertMetric: alertMetric{"connections", "当前连接", "", ">=", 1000}},
				{alertMetric: alertMetric{"queues", "队列数量", "", ">=", 1000}},
				{alertMetric: alertMetric{"messagesReady", "就绪消息", "", ">=", 10000}, issues: []string{"queues"}},
				{alertMetric: alertMetric{"messagesUnacknowledged", "未确认消息", "", ">=", 10000}, issues: []string{"queues"}},
				{alertMetric: alertMetric{"alarms", "资源告警数量", "", ">=", 1}},
				{alertMetric: alertMetric{"queueReady", "单队列 · 就绪积压", "条", ">=", 1000}, target: alertRabbitQueue},
				{alertMetric: alertMetric{"queueUnacked", "单队列 · 未确认", "条", ">=", 1000}, target: alertRabbitQueue},
				{alertMetric: alertMetric{"queueConsumers", "单队列 · 消费者数量", "", "<", 1}, target: alertRabbitQueue},
				{alertMetric: alertMetric{"queueDeadLetters", "死信队列 · 消息总数", "条", ">=", 1}, target: alertRabbitQueue},
			}),
		},
		"rocketmq": {
			collect: rocketScopeSamples,
			metrics: slices.Concat(probes, []alertDefinition{
				{alertMetric: alertMetric{"brokers", "Broker 数量", "", "<", 1}, issues: []string{"cluster"}},
				{alertMetric: alertMetric{"topics", "Topic 数量", "", ">=", 1000}},
				{alertMetric: alertMetric{"consumerGroups", "消费组数量", "", ">=", 1000}, issues: []string{"cluster"}},
				{alertMetric: alertMetric{"backlog", "消息积压", "", ">=", 10000}, issues: []string{"cluster"}},
				{alertMetric: alertMetric{"groupLag", "消费组积压", "条", ">=", 10000}, target: alertRocketGroup},
				{alertMetric: alertMetric{"deadLetters", "消费组死信消息", "条", ">=", 1}, target: alertRocketDLQ},
			}),
		},
	}
}

func alertMetrics(kind string) []alertMetric {
	defs := alertCatalog[kind].metrics
	if len(defs) == 0 {
		return nil
	}
	metrics := make([]alertMetric, len(defs))
	for i, d := range defs {
		metrics[i] = d.alertMetric
	}
	return metrics
}

func lookupAlertMetric(kind, key string) (alertDefinition, bool) {
	for _, d := range alertCatalog[kind].metrics {
		if d.Key == key {
			return d, true
		}
	}
	return alertDefinition{}, false
}

// Collectors may receive untrusted diagnostics containing addresses, request
// text or credentials. Use only the presence of known issue keys, never values.
var alertIssueHints = map[string]string{
	"connection":     "连接探测失败，请检查连接池、网络和访问权限",
	"timeout":        "本轮采样超时，请检查连接和采集负载",
	"baseline":       "检测消费停滞需要连续两次相同分区的有效位点",
	"metadata":       "无法取得完整的 Kafka 元数据，请检查 Broker 和主题权限",
	"offsets":        "无法取得完整的分区末端偏移，请检查分区状态和读取权限",
	"stats":          "无法取得 Elasticsearch 集群统计，请检查 monitor 权限",
	"operations":     "无法取得 MongoDB 当前操作统计，请检查 currentOp 权限",
	"replication":    "无法取得复制延迟，请检查副本集状态和读取权限",
	"queues":         "未取得完整的队列统计，请检查监控权限和统计配置",
	"alarms":         "未取得完整的节点告警，请检查节点状态和监控权限",
	"cluster":        rocketClusterIssue,
	"topics":         rocketTopicsIssue,
	"consumerGroups": rocketGroupsIssue,
	"backlog":        rocketBacklogIssue,
}

var alertTargetHints = map[alertTarget]string{
	alertESNode:      "未取得完整的节点统计，请核对节点 ID 或名称和监控权限",
	alertRabbitQueue: "未取得完整的队列统计，请核对 vhost、队列名称和监控权限",
	alertKafkaGroup:  "未取得完整的消费位点，请核对消费组、Topic 和分区权限",
	alertRocketGroup: "未取得完整的消费进度，请核对消费组、Topic 和主 Broker 状态",
	alertRocketDLQ:   "未取得完整的死信队列统计，请核对消费组、路由和 Broker 状态",
}

func (d alertDefinition) missing(issues map[string]string) string {
	for _, key := range slices.Concat([]string{"connection", "timeout", d.Key}, d.issues) {
		if hint := alertIssueHints[key]; hint != "" && issues[key] != "" {
			return hint
		}
	}
	if hint := alertTargetHints[d.target]; hint != "" {
		return hint
	}
	if d.Unit == "/s" && issues[d.Key] == "" && issues["metrics"] == "" {
		return "速率需要连续两次有效采样"
	}
	return "未取得指标，请核对权限及统计配置"
}
