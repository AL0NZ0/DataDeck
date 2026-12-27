package main

import (
	"context"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// Nil means unknown, even for counts. Never use a smaller sum or peak from
// a subset of masters as evidence that the cluster is healthy.
type rocketSample struct {
	brokers, topics, groups *int
	backlog                 *int64
	tps, diskRatio          *float64
	version                 string
}

const (
	rocketClusterIssue = "主 Broker 列表缺失或不完整，请检查 NameServer 注册信息"
	rocketTopicsIssue  = "未取得完整的 Topic 列表"
	rocketGroupsIssue  = "未取得所有主 Broker 的消费组配置"
	rocketBacklogIssue = "未取得所有主 Broker 的有效积压统计 totalDiff"
)

// All sections share the caller's deadline. Independent metadata requests
// may finish even when one broker is slow. Do not retain addresses, group
// names, topic names or raw broker errors in the sample.
func collectRocketSample(ctx context.Context, c *rocketConn) rocketSample {
	ctx, cancel := context.WithTimeout(ctx, rocketMQRequestTimeout)
	defer cancel()
	var s rocketSample
	var wg sync.WaitGroup
	wg.Go(func() { s.topics = c.rocketTopicCount(ctx) })
	info, err := c.clusterInfo(ctx)
	if err == nil && info.BrokerAddrTable != nil {
		masters := rocketScopeMasters(info)
		if masters != nil {
			s.brokers = new(len(masters))
		}
		if len(masters) > 0 {
			wg.Go(func() { s.groups = c.rocketGroupCount(ctx, masters) })
			wg.Go(func() {
				if backlog, err := c.rocketBacklogTotals(ctx, masters); err == nil {
					s.backlog = &backlog
				}
			})
			s.runtime(c.runtimeInfos(ctx, masters))
		}
	}
	wg.Wait()
	return s
}

// The interactive list commands tolerate absent lists. Sampling must distinguish
// an explicitly empty list/table from a missing or malformed response.
func (c *rocketConn) rocketTopicCount(ctx context.Context) *int {
	obj, err := c.call(ctx, c.addr, rocketCodeAllTopicList, nil, nil)
	topics, ok := obj["topicList"].([]any)
	if err != nil || !ok {
		return nil
	}
	names := make(map[string]struct{}, len(topics))
	for _, item := range topics {
		name, _ := item.(string)
		name = strings.TrimSpace(name)
		if name == "" {
			return nil
		}
		names[name] = struct{}{}
	}
	return new(len(names))
}

func (c *rocketConn) rocketGroupCount(ctx context.Context, masters []rocketBrokerEntry) *int {
	names := make(map[string]struct{})
	for _, b := range masters {
		obj, err := c.call(ctx, b.Addr, rocketCodeAllSubscriptionGroup, nil, nil)
		groups, ok := obj["subscriptionGroupTable"].(map[string]any)
		if err != nil || !ok {
			return nil
		}
		for name, item := range groups {
			if _, ok := item.(map[string]any); !ok || strings.TrimSpace(name) == "" {
				return nil
			}
			names[name] = struct{}{}
		}
	}
	return new(len(names))
}

func (s *rocketSample) runtime(tables []map[string]string) {
	if len(tables) == 0 {
		return
	}
	var tps, peak float64
	tpsOK, diskOK := true, true
	var versions []string
	for _, table := range tables {
		// putTps has multiple windows. Do not substitute a later window
		// when the first is invalid or absent.
		var first string
		for field := range strings.FieldsSeq(table["putTps"]) {
			first = field
			break
		}
		v, err := strconv.ParseFloat(first, 64)
		if err != nil || v < 0 || math.IsNaN(v) || math.IsInf(tps+v, 0) {
			tpsOK = false
		} else {
			tps += v
		}
		ratio, err := strconv.ParseFloat(strings.TrimSpace(table["commitLogDiskRatio"]), 64)
		if err != nil || !(ratio >= 0 && ratio <= 1) {
			diskOK = false
		} else {
			peak = max(peak, ratio)
		}
		if v := rocketParseVersion(table["brokerVersionDesc"]); v != "" {
			versions = append(versions, v)
		}
	}
	if tpsOK {
		s.tps = &tps
	}
	if diskOK {
		s.diskRatio = &peak
	}
	if len(versions) == len(tables) {
		slices.Sort(versions)
		s.version = strings.Join(slices.Compact(versions), " / ")
	}
}
