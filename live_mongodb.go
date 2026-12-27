package main

import (
	"cmp"
	"context"
	"slices"
)

func sampleMongo(ctx context.Context, src *source, r *liveSnapshot) {
	if src == nil || src.mongo == nil || src.mongo.client == nil {
		r.Issues["metrics"] = "MongoDB 连接不可用"
		return
	}
	collectMongoSample(ctx, src.mongo.sampleCommand, r.mode == sampleInteractive).live(r)
}

func (s mongoSample) live(r *liveSnapshot) {
	if s.current == nil {
		r.Issues["metrics"] = mongoStatusIssue
	} else {
		r.Values["connections"] = float64(*s.current)
	}
	if s.qps != nil {
		r.Counters["qps"] = *s.qps
	} else if s.current != nil {
		r.Issues["metrics"] = "serverStatus 的 opcounters 不完整，无法计算操作速率"
	}
	r.Uptime, r.Epoch = s.uptime, s.epoch
	if s.active == nil {
		r.Issues["operations"] = mongoOpsIssue
	} else {
		r.Values["active"] = float64(*s.active)
		if s.slow == nil {
			r.Issues["operations"] = mongoDurationIssue
		} else {
			r.Values["slowActive"] = float64(*s.slow)
		}
	}
	if s.bytes == nil {
		r.Issues["storage"] = mongoSizeIssue
	} else {
		r.Values["dataBytes"] = float64(*s.bytes)
	}
	switch {
	case s.standalone:
		// Standalone servers have neither a lag nor a replication failure.
	case s.replicaIssue != "":
		r.Issues["replication"] = s.replicaIssue
	case s.lag == nil:
		r.Issues["replication"] = mongoLagIssue
	default:
		r.Values["replicationLag"] = *s.lag
	}
	if r.mode != sampleInteractive || len(s.sessions) == 0 {
		return
	}
	slow := map[string]*liveStatement{}
	for _, op := range s.sessions {
		if op.Seconds < 5 {
			continue
		}
		entry := slow[op.SQL]
		if entry == nil {
			entry = &liveStatement{SQL: op.SQL}
			slow[op.SQL] = entry
		}
		ms := op.Seconds * 1000
		entry.Calls++
		entry.TotalMs += ms
		entry.MaxMs = max(entry.MaxMs, ms)
	}
	for _, entry := range slow {
		entry.AvgMs = entry.TotalMs / float64(entry.Calls)
		r.Slow = append(r.Slow, *entry)
	}
	sortLiveStatements(r)
	slices.SortFunc(s.sessions, func(a, b liveSession) int {
		return cmp.Or(cmp.Compare(b.Seconds, a.Seconds), cmp.Compare(a.ID, b.ID))
	})
	r.Sessions = append(r.Sessions, s.sessions[:min(100, len(s.sessions))]...)
}
