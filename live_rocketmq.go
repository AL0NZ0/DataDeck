package main

import "context"

func sampleRocket(ctx context.Context, src *source, r *liveSnapshot) {
	if src == nil || src.rocket == nil || r == nil {
		return
	}
	collectRocketSample(ctx, src.rocket).live(r)
}

func (s rocketSample) live(r *liveSnapshot) {
	if r.Values == nil {
		r.Values = map[string]float64{}
	}
	if r.Issues == nil {
		r.Issues = map[string]string{}
	}
	if s.topics != nil {
		r.Values["topics"] = float64(*s.topics)
	} else {
		r.Issues["topics"] = rocketTopicsIssue
	}
	if s.brokers == nil {
		r.Issues["cluster"] = rocketClusterIssue
		return
	}
	r.Values["brokers"] = float64(*s.brokers)
	if *s.brokers == 0 {
		r.Issues["cluster"] = "NameServer 未注册 Broker，无法采集消费组、消息积压和写入 TPS"
		return
	}
	if s.groups != nil {
		r.Values["consumerGroups"] = float64(*s.groups)
	} else {
		r.Issues["consumerGroups"] = rocketGroupsIssue
	}
	if s.backlog != nil {
		r.Values["backlog"] = float64(*s.backlog)
	} else {
		r.Issues["backlog"] = rocketBacklogIssue
	}
	if s.tps != nil {
		r.Values["tps"] = *s.tps
	} else {
		r.Issues["tps"] = "未取得所有主 Broker 的有效写入 TPS"
	}
}
