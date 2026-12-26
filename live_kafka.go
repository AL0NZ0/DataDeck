package main

import (
	"context"
	"math"
	"strconv"

	"github.com/twmb/franz-go/pkg/kadm"
)

// Keep incomplete metadata out of both the alert evaluator and inspection.
// A partition explicitly missing a leader still contributes to the alarm.
type kafkaTotals struct{ topics, partitions, underReplicated, offline int }

func kafkaSummary(topics kadm.TopicDetails) (kafkaTotals, bool) {
	var counts kafkaTotals
	for _, t := range topics {
		if t.IsInternal {
			continue
		}
		if t.Err != nil || len(t.Partitions) == 0 {
			return kafkaTotals{}, false
		}
		counts.topics++
		for _, p := range t.Partitions {
			if p.Err != nil && p.Leader >= 0 {
				return kafkaTotals{}, false
			}
			counts.partitions++
			if len(p.Replicas) > 0 && len(p.ISR) < len(p.Replicas) {
				counts.underReplicated++
			}
			if p.Leader < 0 {
				counts.offline++
			}
		}
	}
	return counts, true
}

// Every user partition must contribute to the baseline, even an empty one.
// Summing just the readable partitions creates a false spike on recovery.
func kafkaEndTotal(topics kadm.TopicDetails, ends kadm.ListedOffsets) (uint64, bool) {
	var total uint64
	for name, t := range topics {
		if t.IsInternal {
			continue
		}
		for id := range t.Partitions {
			offset, ok := ends.Lookup(name, id)
			if !ok || offset.Err != nil || offset.Offset < 0 || uint64(offset.Offset) > math.MaxUint64-total {
				return 0, false
			}
			total += uint64(offset.Offset)
		}
	}
	return total, true
}

// sampleKafka reads cluster metadata and end offsets. Message throughput is
// derived from the sum of end offsets; no consumer group is created.
func sampleKafka(ctx context.Context, src *source, r *liveSnapshot) {
	meta, err := src.kafka.Metadata(ctx)
	if err != nil {
		r.Issues["metadata"] = "无法读取集群元数据，请检查 Broker 可达性和集群权限"
		return
	}
	r.Values["brokers"] = float64(len(meta.Brokers))
	counts, ok := kafkaSummary(meta.Topics)
	if !ok {
		r.Issues["metadata"] = "部分主题或分区元数据不可用，已跳过本轮分区和速率统计"
		return
	}
	r.Values["topics"] = float64(counts.topics)
	r.Values["partitions"] = float64(counts.partitions)
	r.Values["underReplicated"] = float64(counts.underReplicated)
	r.Values["offlinePartitions"] = float64(counts.offline)
	r.Epoch = meta.Cluster
	if r.Epoch == "" {
		r.Epoch = src.endpoint
	}
	r.Uptime = 0
	ends, err := src.kafka.ListEndOffsets(ctx)
	if err != nil {
		r.Issues["offsets"] = "无法读取消息末端偏移，消息写入速率暂不可用"
		return
	}
	total, ok := kafkaEndTotal(meta.Topics, ends)
	if !ok {
		r.Issues["offsets"] = "部分分区缺少有效末端偏移，消息写入速率暂不可用"
		return
	}
	r.Counters["messages"] = total
}

func (r *inspectionReport) inspectKafka(ctx context.Context, src *source) {
	meta, err := src.kafka.Metadata(ctx)
	if err != nil {
		for _, name := range []string{"Broker 数量", "Controller", "主题数量", "分区数量", "副本不足分区", "离线分区"} {
			r.unavailable(name, "读取集群元数据失败，请检查 Broker 地址、SASL 认证和采集超时")
		}
	} else {
		controller := "无"
		if meta.Controller >= 0 {
			controller = strconv.FormatInt(int64(meta.Controller), 10)
		}
		r.add("Broker 数量", "info", strconv.Itoa(len(meta.Brokers)), "集群已注册的 Broker 数量，不含仅作为引导地址的节点。")
		r.add("Controller", "info", controller, "当前集群控制器 Broker ID；Controller 不可用会影响分区调度与元数据变更。")
		if counts, ok := kafkaSummary(meta.Topics); !ok {
			for _, name := range []string{"主题数量", "分区数量", "副本不足分区", "离线分区"} {
				r.unavailable(name, "部分主题或分区元数据不可用，请检查 Broker 状态和权限")
			}
		} else {
			r.add("主题数量", "info", strconv.Itoa(counts.topics), "不含内部主题（如 __consumer_offsets）的用户主题数量。")
			r.add("分区数量", "info", strconv.Itoa(counts.partitions), "用户主题的分区总数。")
			underStatus := "ok"
			if counts.underReplicated > 0 {
				underStatus = "warning"
			}
			r.add("副本不足分区", underStatus, strconv.Itoa(counts.underReplicated), "ISR 副本数少于总副本数的分区数量；副本不足会降低持久性，请检查 Broker 与网络。")
			offlineStatus := "ok"
			if counts.offline > 0 {
				offlineStatus = "critical"
			}
			r.add("离线分区", offlineStatus, strconv.Itoa(counts.offline), "当前没有 Leader 的分区数量，请优先检查 Broker 存活状态和 Controller。")
		}
	}
	if groups, err := src.kafka.ListGroups(ctx); err != nil {
		r.unavailable("消费组数量", "读取消费组列表失败，请检查集群权限和采集超时")
	} else {
		r.add("消费组数量", "info", strconv.Itoa(len(groups)), "当前集群已登记的消费组数量。")
	}
}
