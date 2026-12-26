package main

import (
	"context"
	"math"
	"strconv"
	"strings"
	"time"
)

// sampleRabbit fills live metrics from the read-only RabbitMQ Management API.
// The overview is the primary source; queue totals fall back to summing
// /api/queues because brokers with queue_totals disabled return {} there.
// Partial failures are degraded (missing keys) rather than fatal.
func sampleRabbit(ctx context.Context, src *source, r *liveSnapshot) {
	if src == nil || src.rabbit == nil || r == nil {
		return
	}
	c := src.rabbit
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	setCount := func(key string, c rabbitCount) {
		if c.valid {
			r.Values[key] = float64(c.n)
		} else {
			r.Issues[key] = "RabbitMQ 未返回完整有效的统计数据，请检查监控权限和统计配置"
		}
	}

	ov, ovErr := c.overview(sctx)
	if ovErr == nil || r.mode == sampleInteractive {
		if ovErr != nil {
			// A decode error can leave partially populated data. Only use
			// separately successful requests for interactive diagnostics.
			ov = rabbitOverview{}
			if xs, err := c.listExchanges(sctx, ""); err == nil {
				ov.ObjectTotals.Exchanges = rabbitCount{n: int64(len(xs)), valid: true}
			}
			if chs, err := c.listChannels(sctx); err == nil {
				ov.ObjectTotals.Channels = rabbitCount{n: int64(len(chs)), valid: true}
			}
		} else {
			setCount("connections", ov.ObjectTotals.Connections)
		}
		c.fillQueueTotals(sctx, &ov)
		r.Epoch = strings.TrimSpace(ov.ClusterName)
		setCount("channels", ov.ObjectTotals.Channels)
		setCount("queues", ov.ObjectTotals.Queues)
		setCount("consumers", ov.ObjectTotals.Consumers)
		setCount("exchanges", ov.ObjectTotals.Exchanges)
		setCount("messagesReady", ov.QueueTotals.MessagesReady)
		setCount("messagesUnacknowledged", ov.QueueTotals.MessagesUnacknowledged)
		setCount("messages", ov.QueueTotals.Messages)
		if total, ok := rabbitStatTotal(ov.MessageStats, "publish"); ok {
			r.Counters["messageRate"] = uint64(total)
		}
		if rate, ok := rabbitStatRate(ov.MessageStats, "publish"); ok && rate >= 0 && !math.IsNaN(rate) && !math.IsInf(rate, 0) {
			r.Values["messageRate"] = rate
		}
	} else {
		r.Issues["metrics"] = "无法读取 RabbitMQ 概览，请检查 Management 插件和访问权限"
	}

	// Only interactive diagnostics need connection identities. Background
	// samplers must not fetch or cache per-client rows, even on overview failure.
	if r.mode == sampleInteractive {
		if conns, err := c.listConnections(sctx); err == nil {
			if ovErr != nil {
				r.Values["connections"] = float64(len(conns))
			}
			limit := min(len(conns), rabbitMaxSessions)
			r.Sessions = make([]liveSession, 0, limit)
			for _, cn := range conns[:limit] {
				r.Sessions = append(r.Sessions, rabbitSession(cn))
			}
		} else {
			r.Issues["sessions"] = "无法读取 RabbitMQ 连接明细，请检查权限或采集超时"
		}
	}

	if nodes, err := c.listNodes(sctx); err != nil {
		r.Issues["alarms"] = "无法读取 RabbitMQ 节点资源告警，请检查监控权限"
	} else {
		if alarms, ok := rabbitNodeAlarms(nodes); ok {
			r.Values["alarms"] = float64(len(alarms))
		} else {
			r.Issues["alarms"] = "RabbitMQ 节点告警信息不完整，请检查节点状态和监控权限"
		}
		var uptime int64
		for _, n := range nodes {
			if n.Uptime > uptime {
				uptime = n.Uptime
			}
		}
		if uptime > 0 {
			r.Uptime = uint64(uptime)
		}
	}
}

// rabbitSession maps one Management connection object to a live session row.
// Credentials are never part of the connection payload or the mapping.
func rabbitSession(cn rabbitConnection) liveSession {
	host := cn.Host
	if host == "" {
		host = cn.PeerHost
	}
	sql := cn.User + "@" + host + ":" + strconv.FormatInt(cn.Port, 10)
	id := cn.Name
	if id == "" {
		id = sql
	}
	return liveSession{
		ID:      id,
		State:   cn.State,
		Wait:    cn.VHost + "/" + cn.User,
		Seconds: 0,
		SQL:     sql,
	}
}
