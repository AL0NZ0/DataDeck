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
	running := 0
	known := nodesErr == nil && len(nodes) > 0
	for _, n := range nodes {
		if n.Running == nil {
			known = false
		} else if *n.Running {
			running++
		}
	}
	if !known {
		r.unavailable("节点运行状态", "RabbitMQ 节点运行状态不完整，请检查监控权限和节点状态")
	} else {
		status := "ok"
		switch {
		case running == 0:
			status = "critical"
		case running < len(nodes):
			status = "warning"
		}
		r.add("节点运行状态", status, fmt.Sprintf("%d/%d", running, len(nodes)),
			"运行中的节点数 / 已注册节点总数。有节点未运行时请检查节点进程与集群网络。")
	}
	if alarms, complete := rabbitNodeAlarms(nodes); nodesErr != nil || !complete {
		r.unavailable("资源告警", "RabbitMQ 节点告警信息不完整，请检查节点状态和监控权限")
	} else {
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
		ov = rabbitOverview{}
	}
	c.fillQueueTotals(ctx, &ov)
	obj := ov.ObjectTotals
	if !obj.Queues.valid {
		r.unavailable("队列数量", "无法读取队列数量，请检查监控权限和统计配置")
	} else {
		queueStatus := "info"
		queueNote := fmt.Sprintf("当前队列 %d 个。", obj.Queues.n)
		if obj.Consumers.valid {
			queueNote += fmt.Sprintf("消费者 %d 个。", obj.Consumers.n)
			if obj.Queues.n > 0 && obj.Consumers.n == 0 {
				queueStatus = "warning"
				queueNote += "存在队列但没有消费者，消息可能持续积压。"
			}
		}
		if obj.Exchanges.valid {
			queueNote += fmt.Sprintf("交换机 %d 个。", obj.Exchanges.n)
		}
		r.add("队列数量", queueStatus, obj.Queues.text(), queueNote)
	}
	if !obj.Connections.valid {
		r.unavailable("连接数", "无法读取连接数，请检查监控权限和统计配置")
	} else {
		note := fmt.Sprintf("当前客户端连接 %d 个。", obj.Connections.n)
		if obj.Channels.valid {
			note += fmt.Sprintf("通道 %d 个。", obj.Channels.n)
		}
		r.add("连接数", "info", obj.Connections.text(), note)
	}

	msg := ov.QueueTotals
	ready, unack := msg.MessagesReady, msg.MessagesUnacknowledged
	if backlog := ready.plus(unack); !backlog.valid {
		r.unavailable("消息积压", "无法读取完整队列消息统计，请检查 Management 插件版本、vhost 访问权限和采集超时")
	} else {
		status := "ok"
		switch {
		case backlog.n >= rabbitBacklogCritical:
			status = "critical"
		case backlog.n >= rabbitBacklogWarning:
			status = "warning"
		}
		note := fmt.Sprintf("待消费(ready) %d + 未确认(unacknowledged) %d。达到 %d 触发 warning，达到 %d 触发 critical。", ready.n, unack.n, rabbitBacklogWarning, rabbitBacklogCritical)
		if msg.Messages.valid {
			note += fmt.Sprintf("队列消息总数 %d（含其他状态）。", msg.Messages.n)
		}
		r.add("消息积压", status, backlog.text(), note)
	}

	if vhosts, err := c.listVHosts(ctx); err != nil {
		r.unavailable("vhost 数量", "无法读取 vhost 列表，请检查 monitor 权限、管理接口可用性和采集超时")
	} else {
		r.add("vhost 数量", "info", strconv.Itoa(len(vhosts)), "当前账号可见的 vhost 总数（包含默认 vhost /）。")
	}
}
