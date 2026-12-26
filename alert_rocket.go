package main

import (
	"context"
	"errors"
	"math"
	"strings"
)

// Group rules share one GET_CONSUME_STATS per master, regardless of how
// many topics/thresholds are watched. No message body or topic-list fallback
// is needed. Preserve the service deadline and bound per-tick fanout.
const rocketScopeBrokerLimit = 64

func rocketScopeSamples(ctx context.Context, src *source, scopes []alertScope) map[alertScope]scopeReading {
	if len(scopes) == 0 || src == nil || src.rocket == nil || ctx.Err() != nil {
		return nil
	}
	c := src.rocket
	out := make(map[alertScope]scopeReading)
	var info rocketClusterInfo
	var masters []rocketBrokerEntry
	clusterRead := false
	budget := rocketScopeBrokerLimit
	for _, a := range scopes {
		if _, done := out[a]; done {
			continue
		}
		if len(out) >= maxAlertTargets || ctx.Err() != nil {
			break
		}
		if a.Group == "" {
			continue
		}
		if a.DeadLetters {
			out[a] = c.rocketDeadLetters(ctx, a.Group, &budget)
			continue
		}
		if !clusterRead {
			clusterRead = true
			if cluster, err := c.clusterInfo(ctx); err == nil {
				info = cluster
				masters = rocketScopeMasters(info)
			}
		}
		var totals map[string]int64
		issue := "未能完整获取各主 Broker 的消费进度，请检查权限、连接和位点"
		switch {
		case len(masters) > budget:
			issue = "本轮消费进度请求超出采集上限，请减少监控对象"
		case len(masters) > 0:
			budget -= len(masters)
			if progress, _, err := c.rocketGroupLagByBroker(ctx, info, masters, a.Group, false); err == nil {
				totals = rocketLagTotals(progress)
				issue = "消费组或 Topic 没有完整的已提交位点"
			}
		}
		for _, target := range scopes {
			if !target.DeadLetters && target.Group == a.Group {
				if n, ok := totals[target.Topic]; ok {
					out[target] = scopeReading{Values: map[string]float64{"groupLag": float64(n)}}
				} else {
					out[target] = scopeReading{Issue: issue}
				}
			}
		}
	}
	return out
}

// Interactive commands can display replica data, but a missing master cannot
// prove that an incident has recovered.
func rocketScopeMasters(info rocketClusterInfo) []rocketBrokerEntry {
	masters := rocketMasterBrokers(info)
	if len(masters) != len(info.BrokerAddrTable) {
		return nil
	}
	for _, b := range masters {
		if b.Name == "" || b.ID != "0" || info.BrokerAddrTable[b.Name].BrokerAddrs["0"] != b.Addr {
			return nil
		}
	}
	for _, members := range info.ClusterAddrTable {
		for _, name := range members {
			if _, ok := info.BrokerAddrTable[name]; !ok {
				return nil
			}
		}
	}
	return masters
}

// Empty stats on every master means no committed positions, not zero lag.
// The empty topic key represents all topics with committed positions.
func rocketLagTotals(progress map[string]map[string]*rocketTopicLag) map[string]int64 {
	totals := make(map[string]int64)
	for _, broker := range progress {
		for topic, st := range broker {
			if topic == "" || st.Lag < 0 || st.Lag > math.MaxInt64-totals[""] {
				return nil
			}
			totals[topic] += st.Lag
			totals[""] += st.Lag
		}
	}
	return totals
}

func (c *rocketConn) rocketDeadLetters(ctx context.Context, group string, budget *int) scopeReading {
	topic := "%DLQ%" + group
	count := func(n int64) scopeReading {
		return scopeReading{Values: map[string]float64{"deadLetters": float64(n)}}
	}
	missing := scopeReading{Issue: "未取得完整的死信队列路由或消息统计，请检查权限和 Broker 状态"}
	route, err := c.topicRoute(ctx, topic)
	if err != nil {
		// Only an explicit TOPIC_NOT_EXIST can establish an absent DLQ.
		// Do not infer absence from error text or an empty successful body.
		var be *rocketBrokerError
		if errors.As(err, &be) && be.Code == 17 {
			return count(0)
		}
		return missing
	}
	if len(route.QueueDatas) == 0 || len(route.QueueDatas) != len(route.BrokerDatas) {
		return missing
	}
	if len(route.QueueDatas) > *budget {
		return scopeReading{Issue: "本轮死信队列请求超出采集上限，请减少监控对象"}
	}
	*budget -= len(route.QueueDatas)
	masters := make(map[string]string)
	for _, b := range route.BrokerDatas {
		addr := strings.TrimSpace(b.BrokerAddrs["0"])
		if b.BrokerName == "" || masters[b.BrokerName] != "" || addr == "" {
			return missing
		}
		masters[b.BrokerName] = addr
	}
	var total int64
	for _, q := range route.QueueDatas {
		addr := masters[q.BrokerName]
		if addr == "" || q.ReadQueueNums <= 0 || ctx.Err() != nil {
			return missing
		}
		delete(masters, q.BrokerName)
		stats, err := c.topicStats(ctx, addr, topic)
		if err != nil {
			return missing
		}
		messages, _, valid := stats.retained(topic, q)
		if !valid || messages > math.MaxInt64-total {
			return missing
		}
		total += messages
	}
	return count(total)
}
