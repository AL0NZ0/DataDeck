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

	setCount := func(key string, n int64) {
		if n < 0 {
			n = 0
		}
		r.Values[key] = float64(n)
	}

	var conns []rabbitConnection
	connsOK := false

	ov, ovErr := c.overview(sctx)
	if ovErr == nil {
		r.Epoch = strings.TrimSpace(ov.ClusterName)
		setCount("connections", ov.ObjectTotals.Connections)
		setCount("channels", ov.ObjectTotals.Channels)
		setCount("queues", ov.ObjectTotals.Queues)
		setCount("consumers", ov.ObjectTotals.Consumers)
		setCount("exchanges", ov.ObjectTotals.Exchanges)
		if ready, unack, total, err := rabbitFetchTotals(sctx, c, &ov); err == nil {
			setCount("messagesReady", ready)
			setCount("messagesUnacknowledged", unack)
			setCount("messages", total)
		}
		if total, ok := rabbitStatTotal(ov.MessageStats, "publish"); ok {
			r.Counters["messageRate"] = uint64(total)
		}
		if rate, ok := rabbitStatRate(ov.MessageStats, "publish"); ok && rate >= 0 && !math.IsNaN(rate) && !math.IsInf(rate, 0) {
			r.Values["messageRate"] = rate
		}
	} else {
		// Degraded path: the overview can be unavailable while list endpoints
		// still answer (for example a restricted monitoring user). Fill what
		// we can from the lists; unavailable keys stay absent.
		if qs, err := c.listQueues(sctx, ""); err == nil {
			var consumers, ready, unack, total int64
			for _, q := range qs {
				consumers += q.Consumers
				ready += q.MessagesReady
				unack += q.MessagesUnacknowledged
				m := q.Messages
				if m == 0 && (q.MessagesReady > 0 || q.MessagesUnacknowledged > 0) {
					m = q.MessagesReady + q.MessagesUnacknowledged
				}
				total += m
			}
			setCount("queues", int64(len(qs)))
			setCount("consumers", consumers)
			setCount("messagesReady", ready)
			setCount("messagesUnacknowledged", unack)
			setCount("messages", total)
		}
		if xs, err := c.listExchanges(sctx, ""); err == nil {
			setCount("exchanges", int64(len(xs)))
		}
		if chs, err := c.listChannels(sctx); err == nil {
			setCount("channels", int64(len(chs)))
		}
		if cs, err := c.listConnections(sctx); err == nil {
			conns, connsOK = cs, true
			setCount("connections", int64(len(cs)))
		}
	}

	if !connsOK {
		if cs, err := c.listConnections(sctx); err == nil {
			conns, connsOK = cs, true
		}
	}
	if connsOK {
		limit := len(conns)
		if limit > rabbitMaxSessions {
			limit = rabbitMaxSessions
		}
		sessions := make([]liveSession, 0, limit)
		for _, cn := range conns[:limit] {
			sessions = append(sessions, rabbitSession(cn))
		}
		r.Sessions = sessions
	}

	if nodes, err := c.listNodes(sctx); err == nil {
		setCount("alarms", int64(len(rabbitNodeAlarms(nodes))))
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
