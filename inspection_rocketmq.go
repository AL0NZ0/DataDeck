package main

import (
	"context"
	"fmt"
	"strconv"
)

var rocketInspectionItems = []string{
	"Broker 数量", "Topic 数量", "消费组数量", "消息总积压", "Broker 磁盘使用率", "Broker 版本",
}

// inspectRocket performs read-only RocketMQ cluster checks: registered broker
// count, topic count, consumer group count, total consumer lag, commitLog
// disk usage and broker version. Optional checks degrade to unavailable with
// an explanation instead of failing the whole inspection.
func (r *inspectionReport) inspectRocket(ctx context.Context, src *source) {
	if src == nil || src.rocket == nil {
		for _, name := range rocketInspectionItems {
			r.unavailable(name, "RocketMQ 连接未初始化")
		}
		return
	}
	c := src.rocket
	info, err := c.clusterInfo(ctx)
	if err != nil {
		for _, name := range rocketInspectionItems {
			r.unavailable(name, "读取 RocketMQ 集群信息失败，请检查 NameServer 地址、ACL 配置和采集超时")
		}
		return
	}
	masters := rocketMasterBrokers(info)

	if len(masters) == 0 {
		r.add("Broker 数量", "critical", "0", "NameServer 未返回任何可用的 Broker 地址；请检查 Broker 是否已注册到当前 NameServer。")
	} else {
		r.add("Broker 数量", "ok", strconv.Itoa(len(masters)), "NameServer 返回的 Broker 数量（按 Broker 名称去重）。")
	}

	if names, err := c.topicList(ctx); err != nil {
		r.unavailable("Topic 数量", "读取 Topic 列表失败，请检查 NameServer 可达性和采集超时")
	} else {
		r.add("Topic 数量", "info", strconv.Itoa(len(names)), "名称服务器返回的 Topic 数量，包含系统 Topic。")
	}

	if groups, _, err := c.allGroups(ctx, masters); err != nil {
		r.unavailable("消费组数量", "读取消费组配置失败，请检查 Broker 可达性和采集超时")
	} else {
		r.add("消费组数量", "info", strconv.Itoa(len(groups)), "各 Broker 订阅组配置的并集数量，包含系统消费组。")
	}

	if backlog, ok, err := c.rocketBacklogTotals(ctx, masters); err != nil || !ok {
		r.unavailable("消息总积压", "未能从 Broker 读取消费积压统计，可能尚无消费组提交消费位点或采集超时")
	} else {
		status := "ok"
		switch {
		case backlog >= 100000:
			status = "critical"
		case backlog >= 10000:
			status = "warning"
		}
		r.add("消息总积压", status, strconv.FormatInt(backlog, 10), "各 Broker 上报的消费组未消费消息数总和（GET_BROKER_CONSUME_STATS 的 totalDiff）；尚无已提交位点的消费组不计入，积压阈值 10000 / 100000。")
	}

	// Runtime info: commitLog disk ratio (worst broker) and broker version.
	tables := c.runtimeInfos(ctx, masters)
	maxRatio := -1.0
	version := ""
	for _, table := range tables {
		if table == nil {
			continue
		}
		if v, ok := rocketFirstFloat(table["commitLogDiskRatio"]); ok && v > maxRatio {
			maxRatio = v
		}
		if version == "" {
			version = rocketParseVersion(table["brokerVersionDesc"])
		}
	}
	if maxRatio < 0 {
		r.unavailable("Broker 磁盘使用率", "未能从 Broker 运行时信息读取 commitLog 磁盘占比，请检查采集超时或版本兼容性")
	} else {
		status := "ok"
		switch {
		case maxRatio >= 0.95:
			status = "critical"
		case maxRatio >= 0.80:
			status = "warning"
		}
		r.add("Broker 磁盘使用率", status, fmt.Sprintf("%.1f%%", maxRatio*100), "各 Broker 运行时上报的 commitLog 磁盘使用率最大值；阈值 80% / 95%。")
	}
	if version == "" {
		r.unavailable("Broker 版本", "未能从 Broker 运行时信息解析版本号")
	} else {
		r.add("Broker 版本", "info", version, "来自 Broker 运行时信息 brokerVersionDesc 的版本号。")
	}
}
