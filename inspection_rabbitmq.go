package main

import (
	"context"
	"fmt"
	"strconv"
)

const (
	rabbitBacklogWarning  int64 = 10_000
	rabbitBacklogCritical int64 = 100_000
)

// inspectRabbit runs fixed read-only checks against the Management API. It only
// reads cluster/node/queue counters and never returns message payloads,
// credentials, connection secrets or user-supplied object names.
func (r *inspectionReport) inspectRabbit(ctx context.Context, src *source) {
	names := []string{"节点运行状态", "资源告警", "队列数量", "连接数", "消息积压", "vhost 数量"}
	if src == nil || src.rabbit == nil {
		for _, name := range names {
			r.unavailable(name, "RabbitMQ 连接未初始化")
		}
		return
	}
	c := src.rabbit

	nodes, nodesErr := c.listNodes(ctx)
	if nodesErr != nil {
		note := "无法读取 RabbitMQ 节点信息，请检查 monitor 权限、管理接口可用性和采集超时"
		r.unavailable("节点运行状态", note)
		r.unavailable("资源告警", note)
	} else {
		running := 0
		for _, n := range nodes {
			if n.Running {
				running++
			}
		}
		status := "ok"
		switch {
		case len(nodes) == 0 || running == 0:
			status = "critical"
		case running < len(nodes):
			status = "warning"
		}
		r.add("节点运行状态", status, fmt.Sprintf("%d/%d", running, len(nodes)),
			"运行中的节点数 / 已注册节点总数；有节点未运行时请检查节点进程与集群网络。")

		alarms := rabbitNodeAlarms(nodes)
		alarmStatus := "ok"
		alarmNote := "当前没有内存、磁盘剩余空间或网络分区告警。"
		if len(alarms) > 0 {
			alarmStatus = "critical"
			alarmNote = fmt.Sprintf("存在 %d 项资源告警（内存/磁盘剩余空间/网络分区），请使用 ALARMS 命令或 Management 界面定位节点。", len(alarms))
		}
		r.add("资源告警", alarmStatus, strconv.Itoa(len(alarms)), alarmNote)
	}

	ov, ovErr := c.overview(ctx)
	if ovErr != nil {
		note := "无法读取 RabbitMQ 概览，请检查 monitor 权限、管理接口可用性和采集超时"
		r.unavailable("队列数量", note)
		r.unavailable("连接数", note)
	} else {
		queueStatus := "info"
		queueNote := fmt.Sprintf("当前队列 %d 个、消费者 %d 个、交换机 %d 个（object_totals 计数）。",
			ov.ObjectTotals.Queues, ov.ObjectTotals.Consumers, ov.ObjectTotals.Exchanges)
		if ov.ObjectTotals.Queues > 0 && ov.ObjectTotals.Consumers == 0 {
			queueStatus = "warning"
			queueNote += "存在队列但没有消费者，消息可能持续积压。"
		}
		r.add("队列数量", queueStatus, strconv.FormatInt(ov.ObjectTotals.Queues, 10), queueNote)
		r.add("连接数", "info", strconv.FormatInt(ov.ObjectTotals.Connections, 10),
			fmt.Sprintf("当前客户端连接 %d 个、通道 %d 个。", ov.ObjectTotals.Connections, ov.ObjectTotals.Channels))
	}

	// /api/overview may omit queue_totals on brokers with queue totals
	// disabled; rabbitFetchTotals then sums /api/queues and may still work even
	// when the overview request failed.
	if ready, unack, total, err := rabbitFetchTotals(ctx, c, &ov); err != nil {
		r.unavailable("消息积压", "无法读取队列消息统计，请检查 Management 插件版本、vhost 访问权限和采集超时")
	} else {
		backlog := ready + unack
		status := "ok"
		switch {
		case backlog >= rabbitBacklogCritical:
			status = "critical"
		case backlog >= rabbitBacklogWarning:
			status = "warning"
		}
		r.add("消息积压", status, strconv.FormatInt(backlog, 10),
			fmt.Sprintf("待消费(ready) %d + 未确认(unacknowledged) %d；达到 %d 触发 warning，达到 %d 触发 critical。队列消息总数 %d（含其他状态）。",
				ready, unack, rabbitBacklogWarning, rabbitBacklogCritical, total))
	}

	if vhosts, err := c.listVHosts(ctx); err != nil {
		r.unavailable("vhost 数量", "无法读取 vhost 列表，请检查 monitor 权限、管理接口可用性和采集超时")
	} else {
		r.add("vhost 数量", "info", strconv.Itoa(len(vhosts)), "当前账号可见的 vhost 总数（包含默认 vhost /）。")
	}
}
