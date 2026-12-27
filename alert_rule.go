package main

import (
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const alertPeriod = 10 * time.Second

type alertMetric struct {
	Key       string  `json:"key"`
	Label     string  `json:"label"`
	Unit      string  `json:"unit"`
	Op        string  `json:"op"`
	Threshold float64 `json:"threshold"`
}

func alertMetrics(kind string) []alertMetric {
	m := []alertMetric{
		{"unavailable", "连接探测失败", "", ">=", 1},
		{"latency", "探测延迟", "ms", ">=", 200},
		{"connections", "连接数", "", ">=", 50},
		{"usage", "连接占用", "%", ">=", 80},
	}
	switch kind {
	case "sqlite":
		return append(m, alertMetric{"active", "执行中请求", "", ">=", 1}, alertMetric{"qps", "工作台请求速率", "/s", ">=", 10}, alertMetric{"avgMs", "工作台平均耗时", "ms", ">=", 100}, alertMetric{"failed", "累计失败请求", "", ">=", 1}, alertMetric{"completed", "累计请求", "", ">=", 100})
	case "postgres", "mysql":
		m = append(m, alertMetric{"waiting", "锁等待", "", ">=", 1}, alertMetric{"cacheHit", "缓存命中率", "%", "<", 90})
		if kind == "postgres" {
			return append(m, alertMetric{"active", "活跃会话", "", ">=", 30}, alertMetric{"slowActive", "当前慢查询（≥5 秒）", "", ">=", 1}, alertMetric{"tps", "事务速率", "/s", ">=", 500})
		}
		return append(m, alertMetric{"active", "运行线程", "", ">=", 30}, alertMetric{"qps", "QPS", "/s", ">=", 1000}, alertMetric{"tps", "显式事务 TPS", "/s", ">=", 500}, alertMetric{"slowRate", "慢查询增长速率", "/s", ">=", 1})
	case "redis":
		return append(m, alertMetric{"blocked", "阻塞客户端", "", ">=", 1}, alertMetric{"memory", "已用内存", "MiB", ">=", 1024}, alertMetric{"cacheHit", "键空间命中率", "%", "<", 80}, alertMetric{"qps", "命令速率", "/s", ">=", 10000}, alertMetric{"slowTotal", "慢日志条数", "", ">=", 10})
	case "clickhouse":
		return append(m,
			alertMetric{"active", "运行中查询", "", ">=", 30},
			alertMetric{"slowActive", "当前慢查询（≥5秒）", "", ">=", 1},
			alertMetric{"qps", "查询速率", "/s", ">=", 1000},
			alertMetric{"memory", "已用内存", "MiB", ">=", 1024},
			alertMetric{"parts", "活跃 Parts", "", ">=", 10000},
			alertMetric{"mutations", "未完成 Mutation", "", ">=", 1})
	case "doris":
		return append(m,
			alertMetric{"active", "运行中查询", "", ">=", 30},
			alertMetric{"slowActive", "当前慢查询（≥5秒）", "", ">=", 1})
	case "elasticsearch":
		return []alertMetric{
			{"unavailable", "连接探测失败", "", ">=", 1},
			{"latency", "探测延迟", "ms", ">=", 200},
			{"clusterStatus", "集群健康状态（红0/黄1/绿2）", "", "<", 2},
			{"nodes", "节点数量", "", "<", 1},
			{"unassignedShards", "未分配分片", "", ">=", 1},
			{"jvmHeapUsedPercent", "JVM 堆占用", "%", ">=", 80},
			{"diskUsedPercent", "磁盘占用", "%", ">=", 80},
			{"nodeDiskUsedPercent", "单节点 · 磁盘占用", "%", ">=", 80},
			{"nodeJvmHeapUsedPercent", "单节点 · JVM 堆占用", "%", ">=", 80},
		}
	case "kafka":
		return []alertMetric{
			{"unavailable", "连接探测失败", "", ">=", 1},
			{"latency", "探测延迟", "ms", ">=", 200},
			{"brokers", "Broker 数量", "", "<", 1},
			{"underReplicated", "副本不足分区", "", ">=", 1},
			{"offlinePartitions", "离线分区", "", ">=", 1},
			{"messages", "消息写入速率", "/s", ">=", 1000},
			{"groupLag", "消费组积压", "条", ">=", 10000},
			{"groupStalled", "有积压且消费位点停滞", "", ">=", 1},
		}
	case "mongodb":
		return []alertMetric{
			{"unavailable", "连接探测失败", "", ">=", 1},
			{"latency", "探测延迟", "ms", ">=", 200},
			{"connections", "当前连接", "", ">=", 500},
			{"active", "运行中操作", "", ">=", 100},
			{"slowActive", "当前慢操作（≥5秒）", "", ">=", 1},
			{"replicationLag", "复制延迟", "秒", ">=", 10},
		}
	case "rabbitmq":
		return []alertMetric{
			{"unavailable", "连接探测失败", "", ">=", 1},
			{"latency", "探测延迟", "ms", ">=", 200},
			{"connections", "当前连接", "", ">=", 1000},
			{"queues", "队列数量", "", ">=", 1000},
			{"messagesReady", "就绪消息", "", ">=", 10000},
			{"messagesUnacknowledged", "未确认消息", "", ">=", 10000},
			{"alarms", "资源告警数量", "", ">=", 1},
			{"queueReady", "单队列 · 就绪积压", "条", ">=", 1000},
			{"queueUnacked", "单队列 · 未确认", "条", ">=", 1000},
			{"queueConsumers", "单队列 · 消费者数量", "", "<", 1},
			{"queueDeadLetters", "死信队列 · 消息总数", "条", ">=", 1},
		}
	case "rocketmq":
		return []alertMetric{
			{"unavailable", "连接探测失败", "", ">=", 1},
			{"latency", "探测延迟", "ms", ">=", 200},
			{"brokers", "Broker 数量", "", "<", 1},
			{"topics", "Topic 数量", "", ">=", 1000},
			{"consumerGroups", "消费组数量", "", ">=", 1000},
			{"backlog", "消息积压", "", ">=", 10000},
			{"groupLag", "消费组积压", "条", ">=", 10000},
			{"deadLetters", "消费组死信消息", "条", ">=", 1},
		}
	}
	return nil
}

type alertConfig struct {
	Scope         alertScope `json:"scope,omitzero"`
	Name          string     `json:"name"`
	Metric        string     `json:"metric"`
	Op            string     `json:"op"`
	Threshold     float64    `json:"threshold"`
	ForSeconds    int        `json:"forSeconds"`
	RepeatMinutes int        `json:"repeatMinutes"`
	Severity      string     `json:"severity"`
	Notify        bool       `json:"notify"`
	Recovery      bool       `json:"recovery"`
}

func (c alertConfig) validate(kind string) error {
	if strings.TrimSpace(c.Name) == "" || utf8.RuneCountInString(c.Name) > 60 || strings.ContainsAny(c.Name, "\r\n\x00") {
		return errors.New("规则名应为 1 至 60 个字符")
	}
	if c.Severity != "warning" && c.Severity != "critical" {
		return errors.New("请选择告警等级")
	}
	if c.ForSeconds < 0 || c.ForSeconds > 86400 || c.RepeatMinutes < 0 || c.RepeatMinutes > 1440 {
		return errors.New("持续时间需在 0 到 86400 秒，提醒间隔需在 0 到 1440 分钟")
	}
	if !slices.Contains([]string{">", ">=", "<", "<="}, c.Op) {
		return errors.New("不支持的比较方式")
	}
	for _, m := range alertMetrics(kind) {
		if m.Key != c.Metric {
			continue
		}
		if err := c.Scope.validate(kind, c.Metric); err != nil {
			return err
		}
		if c.Metric == "groupStalled" && (c.Op != ">=" || c.Threshold != 1) {
			return errors.New("消费停滞的条件固定为 ≥ 1")
		}
		if c.Metric == "unavailable" && (c.Op != ">=" || c.Threshold != 1) {
			return errors.New("探测失败条件固定为 ≥ 1")
		}
		if math.IsNaN(c.Threshold) || math.IsInf(c.Threshold, 0) || c.Threshold < 0 || c.Threshold > 1e12 || m.Unit == "%" && c.Threshold > 100 {
			return errors.New("告警阈值超出有效范围")
		}
		return nil
	}
	return errors.New("当前引擎不支持该指标")
}

func (c alertConfig) matches(v float64) bool {
	switch c.Op {
	case ">":
		return v > c.Threshold
	case ">=":
		return v >= c.Threshold
	case "<":
		return v < c.Threshold
	case "<=":
		return v <= c.Threshold
	}
	return false
}

type alertRule struct {
	ResumeProfile string `json:"resumeProfile,omitempty"`
	alertConfig
	ID         string     `json:"id"`
	Identity   string     `json:"identity,omitempty"`
	Kind       string     `json:"kind"`
	SourceName string     `json:"sourceName"`
	MutedUntil *time.Time `json:"mutedUntil,omitempty"`
}

type alertRuntime struct {
	Trend            []scopePoint `json:"trend,omitempty"`
	layout, position string
	Source           string     `json:"source"`
	Last             *time.Time `json:"last,omitempty"`
	Value            *float64   `json:"value,omitempty"`
	Since            *time.Time `json:"since,omitempty"`
	Fired            *time.Time `json:"fired,omitempty"`
	Missing          string     `json:"missing,omitempty"`
	lastNotice       time.Time
	delivered        time.Time
}

type alertEvent struct {
	Scope      alertScope `json:"scope,omitzero"`
	ID         string     `json:"id"`
	RuleID     string     `json:"ruleId"`
	Name       string     `json:"name"`
	SourceName string     `json:"sourceName"`
	Kind       string     `json:"kind"`
	Severity   string     `json:"severity"`
	Metric     string     `json:"metric"`
	Op         string     `json:"op"`
	Threshold  float64    `json:"threshold"`
	Value      *float64   `json:"value,omitempty"`
	At         time.Time  `json:"at"`
	Since      time.Time  `json:"since"`
	Action     string     `json:"action"`
	Delivery   string     `json:"delivery"`
	Error      string     `json:"error,omitempty"`
}

func (r alertRule) muted(now time.Time) bool { return r.MutedUntil != nil && now.Before(*r.MutedUntil) }

func (r alertRule) event(run *alertRuntime, at time.Time, action string) *alertEvent {
	delivery := "local"
	if action != "ended" && r.Notify && (action != "recovered" || r.Recovery) {
		switch {
		case r.muted(at):
			delivery = "muted"
		case action == "recovered" && run.lastNotice.IsZero():
			delivery = "suppressed"
		default:
			delivery = "pending"
		}
	}
	return &alertEvent{
		ID: rand.Text(), Scope: r.Scope, RuleID: r.ID, Name: r.Name, SourceName: r.SourceName,
		Kind: r.Kind, Severity: r.Severity, Metric: r.Metric, Op: r.Op,
		Threshold: r.Threshold, Value: run.Value, At: at, Since: *run.Since,
		Action: action, Delivery: delivery,
	}
}

// Missing or stale samples break a pending interval. An open incident
// remains open until an actual, valid measurement proves recovery.
func (r alertRule) evaluate(run *alertRuntime, s liveSnapshot) *alertEvent {
	at := s.At
	if run.Last != nil {
		if !at.After(*run.Last) {
			return nil
		}
		if at.Sub(*run.Last) > 2*alertPeriod && run.Fired == nil {
			run.Since = nil
		}
	}
	run.Last = &at
	v, ok := s.Values[r.Metric]
	run.Missing = ""
	if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
		run.Value = nil
		if run.Fired == nil {
			run.Since = nil
		}
		run.Missing = "未取得指标，请核对权限及统计配置"
		if r.Metric == "qps" || r.Metric == "tps" || r.Metric == "slowRate" {
			run.Missing = "速率需要连续两次有效采样"
		}
		for _, key := range []string{"connection", "timeout", r.Metric, "metrics", alertIssueKey(r.Kind, r.Metric)} {
			if s.Issues[key] != "" {
				run.Missing = s.Issues[key]
				break
			}
		}
		return nil
	}
	run.Value = &v
	if !r.matches(v) {
		var e *alertEvent
		if run.Fired != nil {
			e = r.event(run, at, "recovered")
		}
		run.Since, run.Fired, run.lastNotice = nil, nil, time.Time{}
		return e
	}
	if run.Since == nil {
		run.Since = &at
	}
	if at.Sub(*run.Since) < time.Duration(r.ForSeconds)*time.Second {
		return nil
	}
	action := "firing"
	if run.Fired == nil {
		run.Fired = &at
	} else {
		if r.muted(at) {
			return nil
		}
		if !run.lastNotice.IsZero() && (r.RepeatMinutes == 0 || at.Sub(run.lastNotice) < time.Duration(r.RepeatMinutes)*time.Minute) {
			return nil
		}
		action = "reminder"
	}
	e := r.event(run, at, action)
	if !r.muted(at) {
		run.lastNotice = at
	}
	return e
}

// Free-form names, connection parameters and diagnostic values stay local.
func (e alertEvent) message() string {
	action := map[string]string{"firing": "告警触发", "reminder": "持续告警", "recovered": "告警恢复"}[e.Action]
	severity := map[string]string{"critical": "严重", "warning": "警告"}[e.Severity]
	for _, m := range alertMetrics(e.Kind) {
		if m.Key == e.Metric {
			return fmt.Sprintf("DataDeck 数据库%s · %s\n规则 ID %s\n引擎 %s · %s\n当前值 %.6g%s · 条件 %s %.6g%s\n持续 %s · %s", action, severity, e.RuleID, e.Kind, m.Label, *e.Value, m.Unit, e.Op, e.Threshold, m.Unit, e.At.Sub(e.Since).Round(time.Second), e.At.Format(time.RFC3339))
		}
	}
	return ""
}
