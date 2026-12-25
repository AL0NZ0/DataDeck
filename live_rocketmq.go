package main

import "context"

// sampleRocket fills the live snapshot with read-only RocketMQ cluster
// statistics. Every optional call degrades independently: a slow or failing
// broker only drops its own metric, and the caller's 6s context is always
// respected. The metric keys match the RocketMQ alert rules:
// brokers, topics, consumerGroups and backlog (plus optional tps).
func sampleRocket(ctx context.Context, src *source, r *liveSnapshot) {
	if src == nil || src.rocket == nil || r == nil {
		return
	}
	if r.Values == nil {
		r.Values = map[string]float64{}
	}
	if r.Issues == nil {
		r.Issues = map[string]string{}
	}
	c := src.rocket
	info, err := c.clusterInfo(ctx)
	if err != nil {
		r.Issues["cluster"] = rocketShortError(err)
		return
	}
	masters := rocketMasterBrokers(info)
	r.Values["brokers"] = float64(len(masters))

	if names, err := c.topicList(ctx); err != nil {
		r.Issues["topics"] = rocketShortError(err)
	} else {
		r.Values["topics"] = float64(len(names))
	}

	if groups, _, err := c.allGroups(ctx, masters); err != nil {
		r.Issues["consumerGroups"] = rocketShortError(err)
	} else {
		r.Values["consumerGroups"] = float64(len(groups))
	}

	// Backlog: sum of each broker's reported totalDiff from
	// GET_BROKER_CONSUME_STATS. Only written when at least one broker
	// answered with a valid stats document.
	backlog, backlogOK, backlogErr := c.rocketBacklogTotals(ctx, masters)
	if len(masters) > 0 && backlogOK {
		r.Values["backlog"] = float64(backlog)
	} else if backlogErr != nil {
		r.Issues["backlog"] = rocketShortError(backlogErr)
	}

	// Write TPS: first window of each master's putTps runtime metric.
	var tps float64
	tpsOK := false
	for _, table := range c.runtimeInfos(ctx, masters) {
		if table == nil {
			continue
		}
		if v, ok := rocketFirstFloat(table["putTps"]); ok {
			tps += v
			tpsOK = true
		}
	}
	if tpsOK {
		r.Values["tps"] = tps
	}
}
