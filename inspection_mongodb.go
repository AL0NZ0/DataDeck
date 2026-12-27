package main

import (
	"context"
	"fmt"
	"strconv"
)

const mongoInspectStorageWarnBytes = int64(10) << 30

func (r *inspectionReport) inspectMongo(ctx context.Context, src *source) {
	if src == nil || src.mongo == nil || src.mongo.client == nil {
		for _, name := range []string{"副本集状态", "主节点", "复制延迟", "慢操作（≥5 秒）", "连接占用", "集合数量与数据大小"} {
			r.unavailable(name, "MongoDB 连接不可用")
		}
		return
	}
	collectMongoSample(ctx, src.mongo.sampleCommand, false).inspect(r)
}

func (s mongoSample) inspect(r *inspectionReport) {
	s.inspectReplication(r)
	switch {
	case s.active == nil:
		r.unavailable("慢操作（≥5 秒）", mongoOpsIssue)
	case s.slow == nil:
		r.unavailable("慢操作（≥5 秒）", mongoDurationIssue)
	case *s.slow > 0:
		r.add("慢操作（≥5 秒）", "warning", strconv.Itoa(*s.slow), "当前运行至少 5 秒的操作数，来自 currentOp。")
	default:
		r.add("慢操作（≥5 秒）", "ok", "0", "当前没有运行至少 5 秒的操作。")
	}
	if s.current == nil || s.capacity == nil {
		r.unavailable("连接占用", mongoStatusIssue)
	} else {
		r.usage("连接占用", *s.current, *s.capacity)
	}
	if s.bytes == nil || s.collections == nil {
		r.unavailable("集合数量与数据大小", "dbStats 未返回有效的集合数量、数据大小或索引大小")
		return
	}
	status := "info"
	note := "当前库的集合数量及 dataSize + indexSize 合计。"
	if *s.bytes >= mongoInspectStorageWarnBytes {
		status = "warning"
		note += " 数据与索引合计已达 10 GiB 以上，建议关注容量与索引效率。"
	}
	r.add("集合数量与数据大小", status, fmt.Sprintf("%d 个集合 · %s", *s.collections, mongoFormatBytes(*s.bytes)), note)
}

func (s mongoSample) inspectReplication(r *inspectionReport) {
	if s.standalone {
		r.add("副本集状态", "info", "standalone", "当前实例为单机（standalone）模式，未启用副本集。")
		r.add("主节点", "info", "不适用", "单机模式没有主从角色。")
		r.add("复制延迟", "info", "不适用", "单机模式无复制延迟。")
		return
	}
	if s.replicaIssue != "" {
		for _, name := range []string{"副本集状态", "主节点", "复制延迟"} {
			r.unavailable(name, s.replicaIssue)
		}
		return
	}
	members := fmt.Sprintf("%d 个成员", s.members)
	switch s.primaries {
	case 0:
		r.add("副本集状态", "critical", members, "副本集未发现 PRIMARY 节点。")
		r.add("主节点", "critical", "无", "请检查副本集选举与成员健康。")
	case 1:
		r.add("副本集状态", "ok", members, "已发现唯一的 PRIMARY 节点。")
		if s.primaryID == nil {
			r.unavailable("主节点", "未取得 PRIMARY 节点编号")
		} else {
			r.add("主节点", "ok", strconv.FormatInt(*s.primaryID, 10), "当前 PRIMARY 节点的成员编号。")
		}
	default:
		r.add("副本集状态", "critical", members, "发现多个 PRIMARY 节点，请检查副本集选举。")
		r.unavailable("主节点", "无法确定唯一的 PRIMARY 节点")
	}
	if s.lag == nil {
		r.unavailable("复制延迟", mongoLagIssue)
		return
	}
	status := "ok"
	switch {
	case *s.lag >= 60:
		status = "critical"
	case *s.lag >= 10:
		status = "warning"
	}
	r.add("复制延迟", status, fmt.Sprintf("%.1fs", *s.lag), "从节点相对主节点的最大复制延迟；10 秒以上需关注，60 秒以上需优先处理。")
}

func mongoFormatBytes(n int64) string {
	if n < 0 {
		n = 0
	}
	const unit = int64(1024)
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	units := []string{"KiB", "MiB", "GiB", "TiB", "PiB"}
	value := float64(n)
	i := -1
	for value >= float64(unit) && i < len(units)-1 {
		value /= float64(unit)
		i++
	}
	return fmt.Sprintf("%.1f %s", value, units[i])
}
