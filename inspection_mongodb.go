package main

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const mongoInspectStorageWarnBytes = int64(10) << 30

// inspectMongo runs fixed, read-only metadata commands only. It never reads
// collection documents, never returns filter values and never echoes raw
// server error bodies or credentials.
func (r *inspectionReport) inspectMongo(ctx context.Context, src *source) {
	if src == nil || src.mongo == nil || src.mongo.client == nil {
		for _, name := range []string{"副本集状态", "主节点", "复制延迟", "慢操作（≥5 秒）", "连接占用", "集合数量与数据大小"} {
			r.unavailable(name, "MongoDB 连接不可用")
		}
		return
	}
	r.inspectMongoReplication(ctx, src)
	r.inspectMongoOperations(ctx, src)
	r.inspectMongoConnections(ctx, src)
	r.inspectMongoStorage(ctx, src)
}

func (r *inspectionReport) inspectMongoReplication(ctx context.Context, src *source) {
	const unavailableNote = "无法读取副本集状态，请检查 clusterMonitor 权限和采集超时"
	q, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var doc bson.D
	err := src.mongo.admin().RunCommand(q, bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&doc)
	if err != nil {
		if !mongoIsNoReplSet(err) {
			r.unavailable("副本集状态", unavailableNote)
			r.unavailable("主节点", unavailableNote)
			r.unavailable("复制延迟", unavailableNote)
			return
		}
		r.add("副本集状态", "info", "standalone", "当前实例为单机（standalone）模式，未启用副本集。")
		r.add("主节点", "info", "不适用", "单机模式没有主从角色。")
		r.add("复制延迟", "info", "不适用", "单机模式无复制延迟。")
		return
	}

	setName := mongoSafeText(mongoStringField(doc, "set"), 64)
	if setName == "" {
		setName = "副本集"
	}
	rawMembers, _ := mongoLookup(doc, "members")
	members := mongoArrayDocs(rawMembers)
	primary := mongoSafeText(mongoStringField(doc, "primary"), 120)
	if primary == "" {
		for _, m := range members {
			if mongoStringField(m, "stateStr") == "PRIMARY" {
				primary = mongoSafeText(mongoStringField(m, "name"), 120)
				break
			}
		}
	}
	if len(members) == 0 {
		r.add("副本集状态", "warning", setName, "已读到副本集配置，但没有成员信息。")
		r.unavailable("主节点", "副本集状态缺少成员列表")
	} else if primary == "" {
		r.add("副本集状态", "critical", setName, fmt.Sprintf("副本集共 %d 个成员，但未发现 PRIMARY 节点。", len(members)))
		r.add("主节点", "critical", "无", "未发现处于 PRIMARY 状态的节点，请检查副本集选举与成员健康。")
	} else {
		r.add("副本集状态", "ok", setName, fmt.Sprintf("副本集共 %d 个成员，已发现主节点。", len(members)))
		r.add("主节点", "ok", primary, "当前 PRIMARY 节点的名称。")
	}

	lag, ok := mongoReplicationLag(doc)
	if !ok {
		r.unavailable("复制延迟", "无法计算复制延迟，请检查主从节点状态及 optimeDate 是否完整")
		return
	}
	value := fmt.Sprintf("%.1fs", lag)
	note := "从节点相对主节点的最大复制延迟；10 秒以上需关注，60 秒以上需优先处理。"
	switch {
	case lag >= 60:
		r.add("复制延迟", "critical", value, note)
	case lag >= 10:
		r.add("复制延迟", "warning", value, note)
	default:
		r.add("复制延迟", "ok", value, note)
	}
}

func (r *inspectionReport) inspectMongoOperations(ctx context.Context, src *source) {
	q, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var doc bson.D
	if err := src.mongo.admin().RunCommand(q, bson.D{{Key: "currentOp", Value: 1}, {Key: "active", Value: true}}).Decode(&doc); err != nil {
		r.unavailable("慢操作（≥5 秒）", "无法读取 currentOp，请检查权限和采集超时")
		return
	}
	slow := 0
	for _, op := range mongoInprog(doc) {
		if mongoOpActive(op) && mongoOpSeconds(op) >= 5 {
			slow++
		}
	}
	if slow > 0 {
		r.add("慢操作（≥5 秒）", "warning", fmt.Sprintf("%d", slow), "当前运行超过 5 秒的操作数（来自 currentOp，不含命令参数和过滤值）。")
		return
	}
	r.add("慢操作（≥5 秒）", "ok", "0", "当前没有运行超过 5 秒的操作（来自 currentOp）。")
}

func (r *inspectionReport) inspectMongoConnections(ctx context.Context, src *source) {
	q, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var doc bson.D
	if err := src.mongo.admin().RunCommand(q, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&doc); err != nil {
		r.unavailable("连接占用", "无法读取 serverStatus 连接统计，请检查权限和采集超时")
		return
	}
	raw, ok := mongoLookup(doc, "connections")
	if !ok {
		r.unavailable("连接占用", "serverStatus 缺少 connections 字段")
		return
	}
	conns, ok := mongoAsDoc(raw)
	if !ok {
		r.unavailable("连接占用", "serverStatus 的 connections 字段格式异常")
		return
	}
	current, okCurrent := mongoIntField(conns, "current")
	available, okAvailable := mongoIntField(conns, "available")
	if !okCurrent || !okAvailable || current < 0 || available < 0 {
		r.unavailable("连接占用", "serverStatus 缺少 connections.current 或 connections.available")
		return
	}
	r.usage("连接占用", current, current+available)
}

func (r *inspectionReport) inspectMongoStorage(ctx context.Context, src *source) {
	q, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	dbName := mongoSafeText(src.mongo.database().Name(), 64)
	var doc bson.D
	if err := src.mongo.database().RunCommand(q, bson.D{{Key: "dbStats", Value: 1}}).Decode(&doc); err != nil {
		r.unavailable("集合数量与数据大小", "无法读取数据库统计，请检查权限和采集超时")
		return
	}
	collections, okCollections := mongoIntField(doc, "collections")
	data, okData := mongoIntField(doc, "dataSize")
	index, _ := mongoIntField(doc, "indexSize")
	if !okCollections || !okData || collections < 0 || data < 0 {
		r.unavailable("集合数量与数据大小", "数据库统计缺少 collections 或 dataSize")
		return
	}
	if index < 0 {
		index = 0
	}
	total := data + index
	status := "info"
	extra := ""
	if total >= mongoInspectStorageWarnBytes {
		status = "warning"
		extra = " 数据与索引合计已达 10 GiB 以上，建议关注容量与索引效率。"
	}
	value := fmt.Sprintf("%d 个集合 · %s", collections, mongoFormatBytes(total))
	note := fmt.Sprintf("配置库 %s 的集合数量，以及 dataSize + indexSize 合计（%s）。%s", dbName, mongoFormatBytes(total), extra)
	r.add("集合数量与数据大小", status, value, note)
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
