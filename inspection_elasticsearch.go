package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// All inspection calls are fixed read-only cluster metadata endpoints. They
// never read document content or index settings that could contain secrets.
func (r *inspectionReport) inspectElasticsearch(ctx context.Context, src *source) {
	health, err := src.es.health(ctx)
	if err != nil {
		note := "无法读取 Elasticsearch 集群健康状态，请检查 monitor 权限和采集超时"
		for _, name := range []string{"集群状态", "节点数量", "活跃分片", "未分配分片", "重定位/初始化分片", "索引数量", "文档数量", "JVM 堆占用（字节）", "磁盘占用（字节）"} {
			r.unavailable(name, note)
		}
		return
	}
	status := strings.ToLower(strings.TrimSpace(health.Status))
	switch status {
	case "green":
		r.add("集群状态", "ok", "green", "所有主分片和副本分片均已分配，集群健康。")
	case "yellow":
		r.add("集群状态", "warning", "yellow", "所有主分片已分配，但存在未分配的副本分片；单节点或副本设置可能导致此状态。")
	case "red":
		r.add("集群状态", "critical", "red", "存在未分配的主分片，部分数据不可用，请优先排查节点与分片分配。")
	default:
		r.unavailable("集群状态", "无法识别集群健康状态")
	}
	const missing = "统计字段缺失或无效"
	count := func(name string, value *int64, level, note string) {
		if value == nil || *value < 0 {
			r.unavailable(name, missing)
			return
		}
		r.add(name, level, strconv.FormatInt(*value, 10), note)
	}
	nodeStatus := "ok"
	if health.NumberOfNodes != nil && *health.NumberOfNodes == 0 {
		nodeStatus = "critical"
	}
	count("节点数量", health.NumberOfNodes, nodeStatus, "集群已注册的节点总数，包含非数据节点；节点失联时请检查网络和进程。")
	count("活跃分片", health.ActiveShards, "info", "当前已分配的活跃分片总数，包含主分片与副本分片。")
	unassignedStatus := "ok"
	if health.UnassignedShards != nil && *health.UnassignedShards > 0 {
		unassignedStatus = "warning"
		if status == "red" {
			unassignedStatus = "critical"
		}
	}
	count("未分配分片", health.UnassignedShards, unassignedStatus, "尚未分配的分片数；持续大于 0 可能影响可用性和集群健康状态。")
	if a, b := health.RelocatingShards, health.InitializingShards; a != nil && b != nil && *a >= 0 && *b >= 0 {
		r.add("重定位/初始化分片", "info", fmt.Sprintf("%d/%d", *a, *b), "正在重定位 / 初始化的分片数；大量分片迁移可能影响查询性能。")
	} else {
		r.unavailable("重定位/初始化分片", missing)
	}

	stats, err := src.es.stats(ctx, health.NumberOfNodes)
	if err != nil {
		for _, name := range []string{"索引数量", "文档数量", "JVM 堆占用（字节）", "磁盘占用（字节）"} {
			r.unavailable(name, "无法读取 Elasticsearch 集群统计，请检查 monitor 权限和采集超时")
		}
		return
	}
	count("索引数量", stats.Indices.Count, "info", "当前索引总数，包含系统索引。")
	count("文档数量", stats.Indices.Docs.Count, "info", "当前全部索引的文档总数（含嵌套与副本统计口径以集群统计为准）。")
	used, total := stats.heapUsage()
	r.usage("JVM 堆占用（字节）", used, total)
	used, total = stats.diskUsage()
	r.usage("磁盘占用（字节）", used, total)
}
