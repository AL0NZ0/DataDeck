package main

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// sampleMongo collects only aggregate, read-only telemetry. It never reads
// collection documents, never returns filter values and tolerates partial
// failures: each section records its own issue and leaves missing keys absent.
func sampleMongo(ctx context.Context, src *source, r *liveSnapshot) {
	if src == nil || src.mongo == nil || src.mongo.client == nil {
		r.Issues["metrics"] = "MongoDB 连接不可用"
		return
	}
	admin := src.mongo.admin()
	db := src.mongo.database()

	// serverStatus: connections, cumulative opcounters (for qps) and uptime/pid.
	var status bson.D
	if err := admin.RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&status); err != nil {
		r.Issues["metrics"] = "无法读取 serverStatus，请检查权限、服务版本或采样超时"
	} else {
		mongoLiveServerStatus(status, r)
	}

	// currentOp: active / slowActive counters, plus per-operation details only
	// for interactive sampling. Command labels never include filter values.
	var opDoc bson.D
	if err := admin.RunCommand(ctx, bson.D{{Key: "currentOp", Value: 1}, {Key: "active", Value: true}}).Decode(&opDoc); err != nil {
		r.Issues["operations"] = "无法读取 currentOp，请检查权限、服务版本或采样超时"
	} else {
		mongoLiveCurrentOp(opDoc, r)
	}

	// dbStats: data + index bytes for the configured database (capacity view).
	var statsDoc bson.D
	if err := db.RunCommand(ctx, bson.D{{Key: "dbStats", Value: 1}}).Decode(&statsDoc); err != nil {
		r.Issues["storage"] = "无法读取数据库存储统计，请检查权限或采样超时"
	} else if data, okData := mongoIntField(statsDoc, "dataSize"); okData && data >= 0 {
		index, _ := mongoIntField(statsDoc, "indexSize")
		if index < 0 {
			index = 0
		}
		r.Values["dataBytes"] = float64(data) + float64(index)
	} else {
		r.Issues["storage"] = "数据库统计缺少 dataSize 字段"
	}

	// replSetGetStatus: only present for replica sets. Standalone (code 76)
	// is normal and must not create a replicationLag key or an issue.
	var repl bson.D
	if err := admin.RunCommand(ctx, bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&repl); err != nil {
		if !mongoIsNoReplSet(err) {
			if ctx.Err() != nil {
				r.Issues["replication"] = "读取副本集状态超时，请稍后重试"
			} else if code, ok := mongoCommandErrorCode(err); ok && (code == 13 || code == 18) {
				r.Issues["replication"] = "无法读取副本集状态，请检查账号权限"
			} else {
				r.Issues["replication"] = "无法读取副本集状态，请检查服务版本或连接"
			}
		}
	} else {
		mongoLiveReplication(repl, r)
	}
}

func mongoLiveReplication(repl bson.D, r *liveSnapshot) {
	if lag, ok := mongoReplicationLag(repl); ok {
		r.Values["replicationLag"] = lag
	} else {
		r.Issues["replication"] = "无法计算复制延迟，请检查主从节点状态及 optimeDate 是否完整"
	}
}

func mongoLiveServerStatus(status bson.D, r *liveSnapshot) {
	connRaw, ok := mongoLookup(status, "connections")
	if !ok {
		r.Issues["metrics"] = "serverStatus 缺少 connections 字段"
	} else if conns, ok := mongoAsDoc(connRaw); ok {
		if current, ok := mongoIntField(conns, "current"); ok && current >= 0 {
			r.Values["connections"] = float64(current)
		} else {
			r.Issues["metrics"] = "serverStatus 缺少 connections.current 字段"
		}
	}
	if raw, ok := mongoLookup(status, "opcounters"); ok {
		if counters, ok := mongoAsDoc(raw); ok {
			var total uint64
			found := false
			for _, key := range []string{"query", "getmore", "insert", "update", "delete", "command"} {
				if n, ok := mongoIntField(counters, key); ok && n >= 0 {
					total += uint64(n)
					found = true
				}
			}
			if found {
				r.Counters["qps"] = total
			}
		}
	}
	if uptime, ok := mongoIntField(status, "uptime"); ok && uptime >= 0 {
		r.Uptime = uint64(uptime)
	}
	epoch := ""
	if pid, ok := mongoLookup(status, "pid"); ok {
		epoch = mongoIDString(pid)
	}
	if epoch == "" {
		epoch = mongoSafeText(mongoStringField(status, "host"), 64)
	}
	if epoch != "" {
		r.Epoch = epoch
	}
}

func mongoLiveCurrentOp(doc bson.D, r *liveSnapshot) {
	ops := mongoInprog(doc)
	active := make([]bson.D, 0, len(ops))
	slowCount := 0
	for _, op := range ops {
		if !mongoOpActive(op) {
			continue
		}
		active = append(active, op)
		if mongoOpSeconds(op) >= 5 {
			slowCount++
		}
	}
	r.Values["active"] = float64(len(active))
	r.Values["slowActive"] = float64(slowCount)
	if r.mode != sampleInteractive {
		return
	}

	type slowAgg struct {
		calls   uint64
		totalMs float64
		maxMs   float64
	}
	slow := map[string]*slowAgg{}
	sessions := make([]liveSession, 0, len(active))
	for i, op := range active {
		label := mongoOpLabel(op)
		seconds := mongoOpSeconds(op)
		if seconds < 0 {
			seconds = 0
		}
		id := mongoOpID(op)
		if id == "" {
			id = fmt.Sprintf("op-%d", i+1)
		}
		state := mongoStringField(op, "op")
		if state == "" {
			state = mongoStringField(op, "type")
		}
		sessions = append(sessions, liveSession{
			ID:      id,
			State:   mongoSafeText(state, 32),
			Wait:    mongoOpWait(op),
			Seconds: seconds,
			SQL:     label,
		})
		if seconds >= 5 {
			entry := slow[label]
			if entry == nil {
				entry = &slowAgg{}
				slow[label] = entry
			}
			ms := seconds * 1000
			entry.calls++
			entry.totalMs += ms
			if ms > entry.maxMs {
				entry.maxMs = ms
			}
		}
	}
	// Longest running operations first; cap displayed rows.
	for i := 1; i < len(sessions); i++ {
		for j := i; j > 0; j-- {
			if sessions[j].Seconds > sessions[j-1].Seconds ||
				(sessions[j].Seconds == sessions[j-1].Seconds && sessions[j].ID < sessions[j-1].ID) {
				sessions[j], sessions[j-1] = sessions[j-1], sessions[j]
			} else {
				break
			}
		}
	}
	if len(sessions) > 100 {
		sessions = sessions[:100]
	}
	r.Sessions = sessions
	for label, agg := range slow {
		if agg.calls == 0 {
			continue
		}
		r.Slow = append(r.Slow, liveStatement{
			SQL:     label,
			Calls:   agg.calls,
			AvgMs:   agg.totalMs / float64(agg.calls),
			MaxMs:   agg.maxMs,
			TotalMs: agg.totalMs,
		})
	}
	sortLiveStatements(r)
}
