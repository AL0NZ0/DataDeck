package main

import (
	"context"
	"strconv"
)

// sampleKafka reads cluster metadata and end offsets. Message throughput is
// derived from the sum of end offsets; no consumer group is created.
func sampleKafka(ctx context.Context, src *source, r *liveSnapshot) {
	meta, err := src.kafka.Metadata(ctx)
	if err != nil {
		r.Issues["metadata"] = "无法读取集群元数据，请检查 Broker 可达性和集群权限"
		return
	}
	r.Values["brokers"] = float64(len(meta.Brokers))
	var topics, partitions, underReplicated, offline int
	for _, t := range meta.Topics {
		if t.IsInternal || t.Err != nil {
			continue
		}
		topics++
		for _, p := range t.Partitions {
			partitions++
			if len(p.Replicas) > 0 && len(p.ISR) < len(p.Replicas) {
				underReplicated++
			}
			if p.Leader < 0 {
				offline++
			}
		}
	}
	r.Values["topics"] = float64(topics)
	r.Values["partitions"] = float64(partitions)
	r.Values["underReplicated"] = float64(underReplicated)
	r.Values["offlinePartitions"] = float64(offline)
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
	var total int64
	for _, parts := range ends {
		for _, o := range parts {
			if o.Err == nil && o.Offset > 0 {
				total += o.Offset
			}
		}
	}
	if total > 0 {
		r.Counters["messages"] = uint64(total)
	}
}

func (r *inspectionReport) inspectKafka(ctx context.Context, src *source) {
	meta, err := src.kafka.Metadata(ctx)
	if err != nil {
		for _, name := range []string{"Broker 数量", "Controller", "主题数量", "分区数量", "副本不足分区", "离线分区"} {
			r.unavailable(name, "读取集群元数据失败，请检查 Broker 地址、SASL 认证和采集超时")
		}
	} else {
		var topics, partitions, underReplicated, offline int
		for _, t := range meta.Topics {
			if t.IsInternal || t.Err != nil {
				continue
			}
			topics++
			for _, p := range t.Partitions {
				partitions++
				if len(p.Replicas) > 0 && len(p.ISR) < len(p.Replicas) {
					underReplicated++
				}
				if p.Leader < 0 {
					offline++
				}
			}
		}
		controller := "无"
		if meta.Controller >= 0 {
			controller = strconv.FormatInt(int64(meta.Controller), 10)
		}
		r.add("Broker 数量", "info", strconv.Itoa(len(meta.Brokers)), "集群已注册的 Broker 数量，不含仅作为引导地址的节点。")
		r.add("Controller", "info", controller, "当前集群控制器 Broker ID；Controller 不可用会影响分区调度与元数据变更。")
		r.add("主题数量", "info", strconv.Itoa(topics), "不含内部主题（如 __consumer_offsets）的用户主题数量。")
		r.add("分区数量", "info", strconv.Itoa(partitions), "用户主题的分区总数。")
		underStatus := "ok"
		if underReplicated > 0 {
			underStatus = "warning"
		}
		r.add("副本不足分区", underStatus, strconv.Itoa(underReplicated), "ISR 副本数少于总副本数的分区数量；副本不足会降低持久性，请检查 Broker 与网络。")
		offlineStatus := "ok"
		if offline > 0 {
			offlineStatus = "critical"
		}
		r.add("离线分区", offlineStatus, strconv.Itoa(offline), "当前没有 Leader 的分区数量，请优先检查 Broker 存活状态和 Controller。")
	}
	if groups, err := src.kafka.ListGroups(ctx); err != nil {
		r.unavailable("消费组数量", "读取消费组列表失败，请检查集群权限和采集超时")
	} else {
		r.add("消费组数量", "info", strconv.Itoa(len(groups)), "当前集群已登记的消费组数量。")
	}
}
