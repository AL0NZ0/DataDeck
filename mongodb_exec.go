package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func mongoHelpResult(limit int) result {
	rows := [][]any{
		{"help", "显示本说明"},
		{"show dbs | show databases", "列出数据库名称与大小"},
		{"show collections | show tables", "列出当前数据库的集合"},
		{"db / db.getName()", "显示当前配置的数据库名"},
		{"db.version()", "显示 MongoDB 服务版本"},
		{"db.stats()", "显示当前数据库统计信息"},
		{"db.getCollectionNames()", "列出当前数据库的集合名称"},
		{"db.getCollectionInfos()", "列出当前数据库的集合信息（名称、类型等）"},
		{"db.serverStatus()", "显示服务状态（连接、操作计数等）"},
		{"db.currentOp({active: true})", "查看当前运行中的操作"},
		{"db.<coll>.find(filter, projection)", "查询文档；可链式 .sort(spec).skip(n).limit(n)"},
		{"db.<coll>.findOne(filter, projection)", "查询第一条匹配文档"},
		{"db.<coll>.countDocuments(filter) | count(filter)", "统计匹配文档数"},
		{"db.<coll>.estimatedDocumentCount()", "估算集合文档总数"},
		{"db.<coll>.distinct(\"field\", filter)", "列出字段的去重值"},
		{"db.<coll>.aggregate([{$match: {...}}, ...])", "执行只读聚合管道（禁止 $out/$merge/$function/$lookup 内嵌危险阶段等）"},
		{"db.<coll>.getIndexes()", "查看集合索引"},
		{"db.<coll>.stats()", "查看集合统计信息"},
		{"db.runCommand({ping: 1})", "仅允许只读白名单命令，如 ping / serverStatus / buildInfo / listCollections / listIndexes / collStats / dbStats / replSetGetStatus"},
		{"filter/projection/sort 字面量", "支持 {}、[]、单双引号、数字、true/false/null、ObjectId(\"24hex\")、ISODate(\"RFC3339\")、new Date(...)、NumberLong(\"n\")，以及 /pattern/flags 正则"},
		{"db.getCollection(\"name\")", "名称含点号、空格或横线时，用此写法再调用只读方法"},
	}
	return mongoFixedResult([]field{{Name: "命令", Type: "String"}, {Name: "说明", Type: "String"}}, rows, limit, len(rows) > limit)
}

func mongoFilterOrEmpty(filter bson.D) bson.D {
	if filter == nil {
		return bson.D{}
	}
	return filter
}

// mongoOpActive decides whether a currentOp inprog entry is a real running op.
// Idle sessions/cursors and internal "op: none" maintenance entries are skipped.
func mongoOpActive(doc bson.D) bool {
	if v, ok := mongoLookup(doc, "active"); ok {
		if active, isBool := v.(bool); isBool && !active {
			return false
		}
	}
	if v, ok := mongoLookup(doc, "idleSession"); ok {
		if idle, isBool := v.(bool); isBool && idle {
			return false
		}
	}
	if v, ok := mongoLookup(doc, "idleCursor"); ok {
		if idle, isBool := v.(bool); isBool && idle {
			return false
		}
	}
	if op := mongoStringField(doc, "op"); op == "none" {
		return false
	}
	return true
}

func mongoOpSeconds(doc bson.D) float64 {
	if n, ok := mongoIntField(doc, "secs_running"); ok && n >= 0 {
		return float64(n)
	}
	if n, ok := mongoIntField(doc, "microsecs_running"); ok && n >= 0 {
		return float64(n) / 1e6
	}
	return 0
}

// mongoOpLabel builds a short, non-sensitive summary of an operation:
// command name plus namespace only. Filter values are never included.
func mongoOpLabel(doc bson.D) string {
	label := ""
	ns := mongoSafeText(mongoStringField(doc, "ns"), 120)
	if raw, ok := mongoLookup(doc, "command"); ok {
		if cmdDoc, ok := mongoAsDoc(raw); ok {
			for _, e := range cmdDoc {
				if e.Key == "" || strings.HasPrefix(e.Key, "$") {
					continue
				}
				// The collection/command name may be a string; never show a
				// value that could carry a filter, only its key (command name).
				label = mongoSafeText(e.Key, 40)
				break
			}
		}
	}
	if label == "" {
		label = mongoSafeText(mongoStringField(doc, "op"), 40)
	}
	if label == "" {
		label = "操作"
	}
	if ns == "" {
		return label
	}
	return mongoSafeText(label+" "+ns, 160)
}

func mongoOpID(doc bson.D) string {
	v, _ := mongoLookup(doc, "opid")
	if id := mongoIDString(v); id != "" {
		return id
	}
	v, _ = mongoLookup(doc, "_id")
	return mongoIDString(v)
}

func mongoOpWait(doc bson.D) string {
	if v, ok := mongoLookup(doc, "waitingForLock"); ok {
		if waiting, isBool := v.(bool); isBool && waiting {
			return "等待锁"
		}
	}
	if v, ok := mongoLookup(doc, "waitingForFlowControl"); ok {
		if waiting, isBool := v.(bool); isBool && waiting {
			return "等待流控"
		}
	}
	return ""
}

func mongoInprog(doc bson.D) []bson.D {
	raw, ok := mongoLookup(doc, "inprog")
	if !ok {
		return nil
	}
	return mongoArrayDocs(raw)
}

func mongoArrayDocs(raw any) []bson.D {
	arr, ok := mongoAsArray(raw)
	if !ok {
		return nil
	}
	out := make([]bson.D, 0, len(arr))
	for _, item := range arr {
		if doc, ok := mongoAsDoc(item); ok {
			out = append(out, doc)
		}
	}
	return out
}

// mongoReplicationLag returns the maximum secondary lag in seconds, derived
// from replSetGetStatus optimeDate values. ok is false for non-replica sets
// or responses without a usable primary timestamp.
func mongoReplicationLag(doc bson.D) (float64, bool) {
	raw, ok := mongoLookup(doc, "members")
	if !ok {
		return 0, false
	}
	members := mongoArrayDocs(raw)
	if len(members) == 0 {
		return 0, false
	}
	primaryName := mongoStringField(doc, "primary")
	var primaryTime any
	foundPrimary := false
	for _, m := range members {
		isPrimary := mongoStringField(m, "stateStr") == "PRIMARY"
		if primaryName != "" && mongoStringField(m, "name") == primaryName {
			isPrimary = true
		}
		if isPrimary {
			if v, ok := mongoLookup(m, "optimeDate"); ok {
				primaryTime = v
				foundPrimary = true
				break
			}
		}
	}
	if !foundPrimary || primaryTime == nil {
		return 0, false
	}
	maxLag := 0.0
	seenSecondary := false
	for _, m := range members {
		state := mongoStringField(m, "stateStr")
		if state != "SECONDARY" {
			continue
		}
		v, ok := mongoLookup(m, "optimeDate")
		if !ok {
			continue
		}
		p, ok1 := mongoToTime(primaryTime)
		s, ok2 := mongoToTime(v)
		if !ok1 || !ok2 {
			continue
		}
		seenSecondary = true
		lag := p.Sub(s).Seconds()
		if lag < 0 {
			lag = 0
		}
		if lag > maxLag {
			maxLag = lag
		}
	}
	if !seenSecondary {
		return 0, true
	}
	return maxLag, true
}

func mongoCursorResult(ctx context.Context, cur *mongo.Cursor, limit int, skipSystem bool) (result, error) {
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = cur.Close(closeCtx)
	}()
	t := newMongoDocTable()
	truncated := false
	count := 0
	for cur.Next(ctx) {
		var doc bson.D
		if err := cur.Decode(&doc); err != nil {
			return result{}, mongoExecError(err, "无法解析 MongoDB 返回的文档")
		}
		if skipSystem && strings.HasPrefix(mongoStringField(doc, "name"), "system.") {
			continue
		}
		if count >= limit {
			truncated = true
			break
		}
		if !t.add(doc) {
			truncated = true
			break
		}
		count++
	}
	if err := cur.Err(); err != nil {
		return result{}, mongoExecError(err, "读取 MongoDB 查询结果失败，请检查权限与连接")
	}
	out := t.result(limit)
	if truncated {
		out.Truncated = true
	}
	return out, nil
}

func mongoSingleDocResult(doc bson.D, limit int) result {
	t := newMongoDocTable()
	t.add(doc)
	return t.result(limit)
}

func mongoDocsResult(ctx context.Context, cur *mongo.Cursor, limit int) (result, error) {
	return mongoCursorResult(ctx, cur, limit, false)
}

func mongoArrayTableResult(docs []bson.D, limit int) result {
	t := newMongoDocTable()
	truncated := false
	for _, doc := range docs {
		if len(t.rows) >= limit {
			truncated = true
			break
		}
		if !t.add(doc) {
			truncated = true
			break
		}
	}
	out := t.result(limit)
	if truncated {
		out.Truncated = true
	}
	return out
}

func mongoRunOnAdmin(command string) bool {
	switch command {
	case "ping", "serverStatus", "buildInfo", "currentOp", "listDatabases", "replSetGetStatus",
		"getParameter", "getLog", "hostInfo", "connectionStatus":
		return true
	}
	return false
}

func mongoListDatabasesResult(ctx context.Context, db *mongo.Database, limit int) (result, error) {
	var doc bson.D
	if err := db.RunCommand(ctx, bson.D{{Key: "listDatabases", Value: 1}}).Decode(&doc); err != nil {
		return result{}, mongoExecError(err, "无法读取 MongoDB 数据库列表，请检查权限与连接")
	}
	raw, _ := mongoLookup(doc, "databases")
	return mongoArrayTableResult(mongoArrayDocs(raw), limit), nil
}

func (s *source) mongoExec(ctx context.Context, cmd mongoCommand, limit int) (result, error) {
	if s == nil || s.mongo == nil || s.mongo.client == nil {
		return result{}, errors.New("MongoDB 连接不可用")
	}
	limit = mongoLimit(limit)
	db := s.mongo.database()
	admin := s.mongo.admin()

	switch cmd.kind {
	case mongoKindHelp:
		return mongoHelpResult(limit), nil
	case mongoKindShowDbs:
		return mongoListDatabasesResult(ctx, admin, limit)
	case mongoKindShowCollections:
		names, err := db.ListCollectionNames(ctx, bson.D{})
		if err != nil {
			return result{}, mongoExecError(err, "无法读取 MongoDB 集合列表，请检查权限与连接")
		}
		visible := make([]string, 0, len(names))
		for _, name := range names {
			if strings.HasPrefix(name, "system.") {
				continue
			}
			visible = append(visible, name)
		}
		sort.Strings(visible)
		rows := make([][]any, 0, len(visible))
		for _, name := range visible {
			rows = append(rows, []any{name})
		}
		return mongoFixedResult([]field{{Name: "name", Type: "String"}}, rows, limit, len(rows) > limit), nil
	case mongoKindDBName:
		return mongoFixedResult([]field{{Name: "name", Type: "String"}}, [][]any{{db.Name()}}, limit, false), nil
	case mongoKindDBVersion:
		version, err := s.mongoVersion(ctx)
		if err != nil {
			return result{}, err
		}
		return mongoFixedResult([]field{{Name: "version", Type: "String"}}, [][]any{{version}}, limit, false), nil
	case mongoKindDBStats:
		var doc bson.D
		if err := db.RunCommand(ctx, bson.D{{Key: "dbStats", Value: 1}}).Decode(&doc); err != nil {
			return result{}, mongoExecError(err, "无法读取 MongoDB 数据库统计信息，请检查权限与连接")
		}
		return mongoSingleDocResult(doc, limit), nil
	case mongoKindCollectionNames:
		names, err := db.ListCollectionNames(ctx, bson.D{})
		if err != nil {
			return result{}, mongoExecError(err, "无法读取 MongoDB 集合列表，请检查权限与连接")
		}
		sort.Strings(names)
		rows := make([][]any, 0, len(names))
		for _, name := range names {
			rows = append(rows, []any{name})
		}
		return mongoFixedResult([]field{{Name: "name", Type: "String"}}, rows, limit, len(rows) > limit), nil
	case mongoKindCollectionInfos:
		cur, err := db.ListCollections(ctx, bson.D{})
		if err != nil {
			return result{}, mongoExecError(err, "无法读取 MongoDB 集合信息，请检查权限与连接")
		}
		return mongoCursorResult(ctx, cur, limit, true)
	case mongoKindServerStatus:
		var doc bson.D
		if err := admin.RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&doc); err != nil {
			return result{}, mongoExecError(err, "无法读取 MongoDB 服务状态，请检查权限与连接")
		}
		return mongoSingleDocResult(doc, limit), nil
	case mongoKindCurrentOp:
		command := cmd.command
		if len(command) == 0 {
			command = bson.D{{Key: "currentOp", Value: 1}}
		}
		return mongoCurrentOpResult(ctx, admin, command, limit)
	case mongoKindFind:
		coll := db.Collection(cmd.collection)
		eff := int64(limit)
		if cmd.hasLimit && cmd.limit < eff {
			eff = cmd.limit
		}
		serverLimit := eff
		// Only ask for one extra document when the framework limit (not a
		// smaller user supplied .limit()) is what bounds the output.
		overflow := eff == int64(limit)
		if overflow {
			serverLimit = eff + 1
		}
		opts := options.Find().SetLimit(serverLimit)
		if len(cmd.projection) > 0 {
			opts.SetProjection(cmd.projection)
		}
		if len(cmd.sort) > 0 {
			opts.SetSort(cmd.sort)
		}
		if cmd.hasSkip && cmd.skip > 0 {
			opts.SetSkip(cmd.skip)
		}
		cur, err := coll.Find(ctx, mongoFilterOrEmpty(cmd.filter), opts)
		if err != nil {
			return result{}, mongoExecError(err, "MongoDB 查询失败，请检查过滤条件与投影")
		}
		return mongoFindCursorResult(ctx, cur, limit, int(eff), overflow)
	case mongoKindFindOne:
		opts := options.FindOne()
		if len(cmd.projection) > 0 {
			opts.SetProjection(cmd.projection)
		}
		var doc bson.D
		err := db.Collection(cmd.collection).FindOne(ctx, mongoFilterOrEmpty(cmd.filter), opts).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return result{Columns: []field{}, Rows: [][]any{}}, nil
		}
		if err != nil {
			return result{}, mongoExecError(err, "MongoDB 查询失败，请检查过滤条件与投影")
		}
		return mongoSingleDocResult(doc, limit), nil
	case mongoKindCountDocuments:
		n, err := db.Collection(cmd.collection).CountDocuments(ctx, mongoFilterOrEmpty(cmd.filter))
		if err != nil {
			return result{}, mongoExecError(err, "MongoDB 统计文档数失败，请检查过滤条件")
		}
		return mongoFixedResult([]field{{Name: "count", Type: "Int64"}}, [][]any{{n}}, limit, false), nil
	case mongoKindEstimatedCount:
		n, err := db.Collection(cmd.collection).EstimatedDocumentCount(ctx)
		if err != nil {
			return result{}, mongoExecError(err, "MongoDB 估算文档数失败，请检查集合名称与权限")
		}
		return mongoFixedResult([]field{{Name: "count", Type: "Int64"}}, [][]any{{n}}, limit, false), nil
	case mongoKindDistinct:
		var values bson.A
		err := db.Collection(cmd.collection).Distinct(ctx, cmd.field, mongoFilterOrEmpty(cmd.filter)).Decode(&values)
		if err != nil {
			return result{}, mongoExecError(err, "MongoDB distinct 查询失败，请检查字段名与过滤条件")
		}
		colName := mongoSafeText(cmd.field, 120)
		if colName == "" {
			colName = "distinct"
		}
		rows := make([][]any, 0, len(values))
		truncated := false
		for _, v := range values {
			cell, trimmed := mongoCellValue(v)
			if trimmed {
				truncated = true
			}
			rows = append(rows, []any{cell})
		}
		out := mongoFixedResult([]field{{Name: colName, Type: "Mixed"}}, rows, limit, len(rows) > limit)
		out.Truncated = out.Truncated || truncated
		return out, nil
	case mongoKindAggregate:
		// Cap server output by appending $limit; the parser already rejected
		// $out/$merge and server-side JavaScript anywhere in the pipeline.
		pipeline := make(bson.A, 0, len(cmd.pipeline)+1)
		pipeline = append(pipeline, cmd.pipeline...)
		pipeline = append(pipeline, bson.D{{Key: "$limit", Value: limit + 1}})
		cur, err := db.Collection(cmd.collection).Aggregate(ctx, pipeline)
		if err != nil {
			return result{}, mongoExecError(err, "MongoDB 聚合查询失败，请检查管道阶段")
		}
		return mongoFindCursorResult(ctx, cur, limit, limit, true)
	case mongoKindGetIndexes:
		cur, err := db.Collection(cmd.collection).Indexes().List(ctx)
		if err != nil {
			return result{}, mongoExecError(err, "无法读取 MongoDB 索引信息，请检查权限与连接")
		}
		return mongoCursorResult(ctx, cur, limit, false)
	case mongoKindCollStats:
		var doc bson.D
		if err := db.RunCommand(ctx, bson.D{{Key: "collStats", Value: cmd.collection}}).Decode(&doc); err != nil {
			return result{}, mongoExecError(err, "无法读取 MongoDB 集合统计信息，请检查集合名称与权限")
		}
		return mongoSingleDocResult(doc, limit), nil
	case mongoKindRunCommand:
		if len(cmd.command) == 0 {
			return result{}, errors.New("MongoDB 命令为空")
		}
		target := db
		if mongoRunOnAdmin(cmd.name) {
			target = admin
		}
		switch cmd.name {
		case "currentOp":
			return mongoCurrentOpResult(ctx, admin, cmd.command, limit)
		case "listDatabases":
			var doc bson.D
			if err := admin.RunCommand(ctx, cmd.command).Decode(&doc); err != nil {
				return result{}, mongoExecError(err, "无法读取 MongoDB 数据库列表，请检查权限与连接")
			}
			raw, _ := mongoLookup(doc, "databases")
			return mongoArrayTableResult(mongoArrayDocs(raw), limit), nil
		case "listCollections", "listIndexes":
			cur, err := target.RunCommandCursor(ctx, cmd.command)
			if err != nil {
				return result{}, mongoExecError(err, "无法执行 MongoDB 只读命令，请检查命令参数与权限")
			}
			return mongoCursorResult(ctx, cur, limit, cmd.name == "listCollections")
		default:
			var doc bson.D
			if err := target.RunCommand(ctx, cmd.command).Decode(&doc); err != nil {
				return result{}, mongoExecError(err, "无法执行 MongoDB 只读命令，请检查命令参数与权限")
			}
			return mongoSingleDocResult(doc, limit), nil
		}
	}
	return result{}, fmt.Errorf("MongoDB 不支持的命令类型")
}

func mongoCurrentOpResult(ctx context.Context, admin *mongo.Database, command bson.D, limit int) (result, error) {
	var doc bson.D
	if err := admin.RunCommand(ctx, command).Decode(&doc); err != nil {
		return result{}, mongoExecError(err, "无法读取 MongoDB 当前操作，请检查权限与连接")
	}
	ops := mongoInprog(doc)
	active := make([]bson.D, 0, len(ops))
	for _, op := range ops {
		if mongoOpActive(op) {
			active = append(active, op)
		}
	}
	return mongoArrayTableResult(active, limit), nil
}

// mongoFindCursorResult consumes a cursor whose server-side limit is eff+1,
// so seeing one extra document reliably marks the output as truncated.
func mongoFindCursorResult(ctx context.Context, cur *mongo.Cursor, limit, eff int, overflow bool) (result, error) {
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = cur.Close(closeCtx)
	}()
	t := newMongoDocTable()
	truncated := false
	count := 0
	for cur.Next(ctx) {
		if count >= eff {
			if overflow {
				truncated = true
			}
			break
		}
		var doc bson.D
		if err := cur.Decode(&doc); err != nil {
			return result{}, mongoExecError(err, "无法解析 MongoDB 返回的文档")
		}
		if !t.add(doc) {
			truncated = true
			break
		}
		count++
	}
	if err := cur.Err(); err != nil {
		return result{}, mongoExecError(err, "读取 MongoDB 查询结果失败，请检查权限与连接")
	}
	out := t.result(limit)
	if truncated {
		out.Truncated = true
	}
	return out, nil
}
