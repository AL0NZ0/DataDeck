package main

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	mongoDiagnosticLimit       = 200
	mongoDiagnosticCollections = 20
)

func diagnosticMongo(ctx context.Context, src *source, view string) (result, error) {
	if src == nil || src.mongo == nil || src.mongo.client == nil {
		return result{}, errors.New("MongoDB 连接不可用")
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	m := src.mongo
	switch view {
	case "replica":
		var doc bson.D
		if err := m.admin().RunCommand(ctx, bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&doc); err != nil {
			return result{}, mongoExecError(err, "无法读取副本集状态")
		}
		return mongoReplicaResult(doc)
	case "slow":
		// Only operations currently running in the selected database. No
		// profiling changes, command text, filters, user identities or hosts.
		db := m.database().Name()
		cur, err := m.admin().Aggregate(ctx, mongoSlowPipeline(db))
		if err != nil {
			return result{}, mongoExecError(err, "无法读取 MongoDB 当前慢操作")
		}
		defer cur.Close(ctx)
		out := result{Columns: []field{{Name: "collection", Type: "String"}, {Name: "operation", Type: "String"}, {Name: "running_seconds", Type: "Float64"}, {Name: "wait", Type: "String"}}, Rows: [][]any{}}
		err = mongoDiagnosticRows(ctx, cur, &out, func(d bson.D) []any { return mongoSlowRow(db, d) })
		if err != nil {
			return result{}, err
		}
		return out, nil
	case "indexes":
		return mongoIndexUsage(ctx, m.database())
	default:
		return result{}, errors.New("不支持的 MongoDB 诊断视图")
	}
}

func mongoReplicaResult(doc bson.D) (result, error) {
	raw, _ := mongoLookup(doc, "members")
	members, ok := mongoAsArray(raw)
	if !ok || len(members) == 0 || len(members) > mongoDiagnosticLimit {
		return result{}, errors.New("副本集成员列表不完整或超过读取上限")
	}
	// Use member IDs only. The name, sync source and heartbeat diagnostics
	// may all contain internal addresses or raw server errors.
	seen := map[int64]bool{}
	var primary time.Time
	primaryCount := 0
	var rows [][]any
	var timestamps []time.Time
	for _, raw := range members {
		m, ok := mongoAsDoc(raw)
		id, valid := mongoIntField(m, "_id")
		if !ok || !valid || id < 0 || seen[id] {
			return result{}, errors.New("副本集成员编号缺失或重复")
		}
		seen[id] = true
		state := mongoStringField(m, "stateStr")
		switch state {
		case "STARTUP", "PRIMARY", "SECONDARY", "RECOVERING", "STARTUP2", "UNKNOWN", "ARBITER", "DOWN", "ROLLBACK", "REMOVED":
		default:
			state = "UNKNOWN"
		}
		var health any
		if n, ok := mongoIntField(m, "health"); ok && (n == 0 || n == 1) {
			health = n
		}
		rawTime, _ := mongoLookup(m, "optimeDate")
		at, ok := mongoToTime(rawTime)
		if !ok || at.UnixMilli() <= 0 || health != int64(1) {
			at = time.Time{}
		}
		if state == "PRIMARY" {
			primaryCount++
			primary = at
		}
		timestamps = append(timestamps, at)
		rows = append(rows, []any{id, state, health, nil})
	}
	if primaryCount == 1 && !primary.IsZero() {
		for i, r := range rows {
			if r[1] == "SECONDARY" && !timestamps[i].IsZero() {
				r[3] = max(0, primary.Sub(timestamps[i]).Seconds())
			}
		}
	}
	return mongoFixedResult([]field{{Name: "member_id", Type: "Int64"}, {Name: "state", Type: "String"}, {Name: "health", Type: "Int64"}, {Name: "lag_seconds", Type: "Float64"}}, rows, mongoDiagnosticLimit, false), nil
}

func mongoSlowPipeline(db string) mongo.Pipeline {
	return mongo.Pipeline{
		{{Key: "$currentOp", Value: bson.D{{Key: "allUsers", Value: true}, {Key: "idleConnections", Value: false}}}},
		{{Key: "$match", Value: bson.D{{Key: "active", Value: true}, {Key: "ns", Value: bson.Regex{Pattern: "^" + regexp.QuoteMeta(db) + `\.`}}, {Key: "secs_running", Value: bson.D{{Key: "$gte", Value: 5}}}}}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: 0}, {Key: "ns", Value: 1}, {Key: "op", Value: 1}, {Key: "secs_running", Value: 1}, {Key: "waitingForLock", Value: 1}, {Key: "waitingForFlowControl", Value: 1}}}},
		{{Key: "$sort", Value: bson.D{{Key: "secs_running", Value: -1}}}},
		{{Key: "$limit", Value: mongoDiagnosticLimit + 1}},
	}
}

func mongoSlowRow(database string, d bson.D) []any {
	name, ok := strings.CutPrefix(mongoStringField(d, "ns"), database+".")
	seconds := mongoOpSeconds(d)
	if !ok || name == "" || !mongoOpActive(d) || seconds < 5 {
		return nil
	}
	op := mongoStringField(d, "op")
	switch op {
	case "query", "insert", "update", "remove", "getmore", "command":
	default:
		op = "other"
	}
	return []any{mongoSafeText(name, mongoMaxCollectionName), op, seconds, mongoOpWait(d)}
}

func mongoDiagnosticRows(ctx context.Context, cur *mongo.Cursor, out *result, row func(bson.D) []any) error {
	for cur.Next(ctx) {
		var d bson.D
		if err := cur.Decode(&d); err != nil {
			return errors.New("MongoDB 诊断结果解析失败")
		}
		cells := row(d)
		if cells == nil {
			return errors.New("MongoDB 诊断结果不完整")
		}
		if !out.add(cells, mongoDiagnosticLimit) {
			break
		}
	}
	return mongoExecError(cur.Err(), "读取 MongoDB 诊断结果失败")
}

func mongoIndexRow(collection string, d bson.D) []any {
	name := mongoSafeText(mongoStringField(d, "name"), mongoMaxCollectionName)
	raw, _ := mongoLookup(d, "accesses")
	accesses, _ := mongoAsDoc(raw)
	ops, ok := mongoIntField(accesses, "ops")
	sinceRaw, _ := mongoLookup(accesses, "since")
	since, valid := mongoToTime(sinceRaw)
	if name == "" || !ok || ops < 0 || !valid || since.UnixMilli() <= 0 {
		return nil
	}
	return []any{collection, name, ops, since.UTC().Format(time.RFC3339)}
}

func mongoIndexUsage(ctx context.Context, db *mongo.Database) (result, error) {
	// Fetch only names, and no more than one extra collection to detect
	// truncation. Skip views and internal collections.
	sel := bson.D{{Key: "type", Value: "collection"}, {Key: "name", Value: bson.D{{Key: "$not", Value: bson.Regex{Pattern: `^system\.`}}}}}
	cur, err := db.ListCollections(ctx, sel, options.ListCollections().SetNameOnly(true).SetBatchSize(mongoDiagnosticCollections+1))
	if err != nil {
		return result{}, mongoExecError(err, "无法枚举 MongoDB 集合")
	}
	defer cur.Close(ctx)
	out := result{Columns: []field{{Name: "collection", Type: "String"}, {Name: "index", Type: "String"}, {Name: "accesses", Type: "Int64"}, {Name: "since_utc", Type: "String"}}, Rows: [][]any{}}
	for i := 0; cur.Next(ctx); i++ {
		if i >= mongoDiagnosticCollections || len(out.Rows) >= mongoDiagnosticLimit {
			out.Truncated = true
			break
		}
		var spec struct {
			Name string `bson:"name"`
		}
		if err := cur.Decode(&spec); err != nil || spec.Name == "" || strings.HasPrefix(spec.Name, "system.") {
			return result{}, errors.New("集合清单不完整")
		}
		pipe := mongo.Pipeline{
			{{Key: "$indexStats", Value: bson.D{}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: 0}, {Key: "name", Value: 1}, {Key: "accesses.ops", Value: 1}, {Key: "accesses.since", Value: 1}}}},
			{{Key: "$limit", Value: mongoDiagnosticLimit - len(out.Rows) + 1}},
		}
		stats, err := db.Collection(spec.Name).Aggregate(ctx, pipe)
		if err != nil {
			return result{}, mongoExecError(err, "无法读取 MongoDB 索引访问统计")
		}
		label := mongoSafeText(spec.Name, mongoMaxCollectionName)
		err = mongoDiagnosticRows(ctx, stats, &out, func(d bson.D) []any { return mongoIndexRow(label, d) })
		stats.Close(ctx)
		if err != nil {
			return result{}, err
		}
		if out.Truncated {
			break
		}
	}
	if err := cur.Err(); err != nil {
		return result{}, mongoExecError(err, "无法枚举 MongoDB 集合")
	}
	return out, nil
}
