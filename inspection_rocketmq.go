package main

import (
	"context"
	"fmt"
	"strconv"
)

var rocketInspectionItems = []string{
	"Broker 数量", "Topic 数量", "消费组数量", "消息总积压", "Broker 磁盘使用率", "Broker 版本",
}

func (r *inspectionReport) inspectRocket(ctx context.Context, src *source) {
	if src == nil || src.rocket == nil {
		for _, name := range rocketInspectionItems {
			r.unavailable(name, "RocketMQ 连接未初始化")
		}
		return
	}
	collectRocketSample(ctx, src.rocket).inspect(r)
}

func (s rocketSample) inspect(r *inspectionReport) {
	switch {
	case s.brokers == nil:
		r.unavailable("Broker 数量", rocketClusterIssue)
	case *s.brokers == 0:
		r.add("Broker 数量", "critical", "0", "NameServer 未返回任何可用的 Broker 地址；请检查 Broker 是否已注册到当前 NameServer。")
	default:
		r.add("Broker 数量", "ok", strconv.Itoa(*s.brokers), "NameServer 返回的 Broker 数量（按 Broker 名称去重）。")
	}
	if s.topics == nil {
		r.unavailable("Topic 数量", rocketTopicsIssue)
	} else {
		r.add("Topic 数量", "info", strconv.Itoa(*s.topics), "名称服务器返回的 Topic 数量，包含系统 Topic。")
	}
	if s.groups == nil {
		r.unavailable("消费组数量", rocketGroupsIssue)
	} else {
		r.add("消费组数量", "info", strconv.Itoa(*s.groups), "各 Broker 订阅组配置的并集数量，包含系统消费组。")
	}
	if s.backlog == nil {
		r.unavailable("消息总积压", rocketBacklogIssue)
	} else {
		status := "ok"
		switch {
		case *s.backlog >= 100000:
			status = "critical"
		case *s.backlog >= 10000:
			status = "warning"
		}
		r.add("消息总积压", status, strconv.FormatInt(*s.backlog, 10), "各 Broker 上报的消费组未消费消息数总和（GET_BROKER_CONSUME_STATS 的 totalDiff）；尚无已提交位点的消费组不计入，积压阈值 10000 / 100000。")
	}
	if s.diskRatio == nil {
		r.unavailable("Broker 磁盘使用率", "未取得所有主 Broker 的有效 commitLog 磁盘占比")
	} else {
		status := "ok"
		switch {
		case *s.diskRatio >= 0.95:
			status = "critical"
		case *s.diskRatio >= 0.80:
			status = "warning"
		}
		r.add("Broker 磁盘使用率", status, fmt.Sprintf("%.1f%%", *s.diskRatio*100), "各 Broker 运行时上报的 commitLog 磁盘使用率最大值；阈值 80% / 95%。")
	}
	if s.version == "" {
		r.unavailable("Broker 版本", "未能从所有主 Broker 的运行时信息解析版本号")
	} else {
		r.add("Broker 版本", "info", s.version, "来自 Broker 运行时信息 brokerVersionDesc 的版本号。")
	}
}
