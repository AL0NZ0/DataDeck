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
	nodeStatus := "ok"
	if health.NumberOfNodes <= 0 {
		nodeStatus = "critical"
	}
	r.add("节点数量", nodeStatus, strconv.Itoa(health.NumberOfNodes), "集群已注册的节点总数，包含非数据节点；节点失联时请检查网络和进程。")
	r.add("活跃分片", "info", strconv.Itoa(health.ActiveShards), "当前已分配的活跃分片总数，包含主分片与副本分片。")
	unassignedStatus := "ok"
	if health.UnassignedShards > 0 {
		unassignedStatus = "warning"
		if status == "red" {
			unassignedStatus = "critical"
		}
	}
	r.add("未分配分片", unassignedStatus, strconv.Itoa(health.UnassignedShards), "尚未分配的分片数；持续大于 0 可能影响可用性和集群健康状态。")
	r.add("重定位/初始化分片", "info", fmt.Sprintf("%d/%d", health.RelocatingShards, health.InitializingShards), "正在重定位 / 初始化的分片数；大量分片迁移可能影响查询性能。")

	stats, err := src.es.stats(ctx)
	if err != nil {
		for _, name := range []string{"索引数量", "文档数量", "JVM 堆占用（字节）", "磁盘占用（字节）"} {
			r.unavailable(name, "无法读取 Elasticsearch 集群统计，请检查 monitor 权限和采集超时")
		}
		return
	}
	r.add("索引数量", "info", strconv.FormatInt(stats.Indices.Count, 10), "当前索引总数，包含系统索引。")
	r.add("文档数量", "info", strconv.FormatInt(stats.Indices.Docs.Count, 10), "当前全部索引的文档总数（含嵌套与副本统计口径以集群统计为准）。")
	r.usage("JVM 堆占用（字节）", stats.Nodes.JVM.Mem.HeapUsedInBytes, stats.Nodes.JVM.Mem.HeapMaxInBytes)
	used := stats.Nodes.FS.TotalInBytes - stats.Nodes.FS.AvailableInBytes
	r.usage("磁盘占用（字节）", used, stats.Nodes.FS.TotalInBytes)
}
