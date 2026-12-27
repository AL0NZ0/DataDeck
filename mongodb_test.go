package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func mongoTestLookup(t *testing.T, doc bson.D, key string) any {
	t.Helper()
	v, ok := mongoLookup(doc, key)
	if !ok {
		t.Fatalf("字段 %q 不存在（文档：%v）", key, doc)
	}
	return v
}

func mongoTestDoc(t *testing.T, v any) bson.D {
	t.Helper()
	doc, ok := mongoAsDoc(v)
	if !ok {
		t.Fatalf("期望文档对象，实际为 %T", v)
	}
	return doc
}

func mongoTestInt(t *testing.T, v any) int64 {
	t.Helper()
	n, ok := mongoToInt64(v)
	if !ok {
		t.Fatalf("期望整数，实际为 %T（%v）", v, v)
	}
	return n
}

func mongoTestCols(res result) []string {
	out := make([]string, 0, len(res.Columns))
	for _, f := range res.Columns {
		out = append(out, f.Name)
	}
	return out
}

func mongoTestColIndex(t *testing.T, res result, name string) int {
	t.Helper()
	for i, f := range res.Columns {
		if f.Name == name {
			return i
		}
	}
	t.Fatalf("结果列 %q 不存在，现有列：%v", name, mongoTestCols(res))
	return -1
}

func mongoTestValue(t *testing.T, res result, column string, row int) any {
	t.Helper()
	idx := mongoTestColIndex(t, res, column)
	if row < 0 || row >= len(res.Rows) {
		t.Fatalf("第 %d 行不存在，结果共 %d 行", row, len(res.Rows))
	}
	if idx >= len(res.Rows[row]) {
		t.Fatalf("第 %d 行缺少列 %q", row, column)
	}
	return res.Rows[row][idx]
}

func mongoTestRow(t *testing.T, res result, column, value string) []any {
	t.Helper()
	idx := mongoTestColIndex(t, res, column)
	for _, row := range res.Rows {
		if idx < len(row) && mongoToString(row[idx]) == value {
			return row
		}
	}
	t.Fatalf("未找到 %s=%q 的行，结果列：%v", column, value, mongoTestCols(res))
	return nil
}

func mongoTestCell(t *testing.T, row []any, res result, column string) any {
	t.Helper()
	idx := mongoTestColIndex(t, res, column)
	if idx >= len(row) {
		t.Fatalf("行缺少列 %q", column)
	}
	return row[idx]
}

func mongoTestExecute(t *testing.T, ctx context.Context, src *source, text string, limit int) result {
	t.Helper()
	cmd, err := parseMongo(text)
	if err != nil {
		t.Fatalf("解析 %q 失败: %v", text, err)
	}
	res, err := src.mongoExec(ctx, cmd, limit)
	if err != nil {
		t.Fatalf("执行 %q 失败: %v", text, err)
	}
	return res
}

func TestMongoConfigAndGuards(t *testing.T) {
	c := config{Kind: "mongodb", Name: " m ", Host: " 127.0.0.1 ", Port: 27017, Database: "  demo  ", User: "u", Password: "p"}
	if err := c.normalize(); err != nil {
		t.Fatalf("归一化失败: %v", err)
	}
	if c.Name != "m" || c.Host != "127.0.0.1" || c.Database != "demo" {
		t.Fatalf("归一化结果不正确: %+v", c)
	}
	if mongoDatabaseName("") != "test" || mongoDatabaseName("   ") != "test" || mongoDatabaseName(" demo ") != "demo" {
		t.Fatal("MongoDB 默认数据库应为 test，并去除首尾空白")
	}
	if err := validMongoDatabaseName("bad/name"); err == nil {
		t.Fatal("包含斜杠的 MongoDB 数据库名应被拒绝")
	}
	if err := validMongoDatabaseName("test"); err != nil {
		t.Fatalf("合法数据库名被拒绝: %v", err)
	}

	writable := c
	writable.Writable = true
	if err := writable.normalize(); err == nil || !strings.Contains(err.Error(), "MongoDB 当前仅支持只读接入，不支持写入与变更工单") {
		t.Fatalf("Writable 应被拒绝，实际: %v", err)
	}

	userOnly := c
	userOnly.Password = ""
	if err := userOnly.normalize(); err == nil || !strings.Contains(err.Error(), "同时填写") {
		t.Fatalf("只填用户名应提示同时填写用户名和密码，实际: %v", err)
	}
	passOnly := c
	passOnly.User = ""
	if err := passOnly.normalize(); err == nil || !strings.Contains(err.Error(), "同时填写") {
		t.Fatalf("只填密码应提示同时填写用户名和密码，实际: %v", err)
	}

	secret := "s3cret-DD-pass-9182"
	bad := c
	bad.Password = secret
	bad.Port = 0
	if _, err := newMongoConn(bad); err == nil {
		t.Fatal("无效端口应导致构造连接失败")
	} else if strings.Contains(err.Error(), secret) {
		t.Fatalf("连接错误不应泄露密码: %v", err)
	}
	bad.Port = 27017
	bad.Host = ""
	if _, err := newMongoConn(bad); err == nil {
		t.Fatal("空主机应导致构造连接失败")
	} else if strings.Contains(err.Error(), secret) {
		t.Fatalf("连接错误不应泄露密码: %v", err)
	}

	for name, err := range map[string]error{
		"比对": errMongoCompare,
		"同步": errMongoSync,
		"变更": errMongoChange,
	} {
		if err == nil || !strings.Contains(err.Error(), "MongoDB") || !strings.Contains(err.Error(), "只读") {
			t.Fatalf("%s guard 错误信息不符合只读约定: %v", name, err)
		}
	}

	// Forged commands are never accepted by the executor dispatch: only the
	// parser's read-only command kinds are handled.
	if _, err := parseMongo("db.orders.insertOne({a: 1})"); err == nil || !strings.HasPrefix(err.Error(), "MongoDB 仅支持只读查询") {
		t.Fatalf("写命令必须以只读错误拒绝，实际: %v", err)
	}
}

func TestMongoParserAccepts(t *testing.T) {
	cases := []struct {
		name       string
		text       string
		kind       string
		collection string
	}{
		{name: "help", text: "help", kind: mongoKindHelp},
		{name: "show dbs", text: "show dbs", kind: mongoKindShowDbs},
		{name: "show databases", text: "show databases", kind: mongoKindShowDbs},
		{name: "show collections", text: "show collections", kind: mongoKindShowCollections},
		{name: "show tables", text: "show tables", kind: mongoKindShowCollections},
		{name: "db", text: "db", kind: mongoKindDBName},
		{name: "db.getName", text: "db.getName()", kind: mongoKindDBName},
		{name: "db.version", text: "db.version()", kind: mongoKindDBVersion},
		{name: "db.stats", text: "db.stats()", kind: mongoKindDBStats},
		{name: "getCollectionNames", text: "db.getCollectionNames()", kind: mongoKindCollectionNames},
		{name: "getCollectionInfos", text: "db.getCollectionInfos()", kind: mongoKindCollectionInfos},
		{name: "serverStatus", text: "db.serverStatus()", kind: mongoKindServerStatus},
		{name: "currentOp", text: "db.currentOp()", kind: mongoKindCurrentOp},
		{name: "currentOp opts", text: "db.currentOp({active: true, secs_running: {$gt: 5}})", kind: mongoKindCurrentOp},
		{name: "find empty", text: "db.orders.find()", kind: mongoKindFind, collection: "orders"},
		{name: "find empty doc", text: "db.orders.find({})", kind: mongoKindFind, collection: "orders"},
		{name: "findOne empty", text: "db.orders.findOne()", kind: mongoKindFindOne, collection: "orders"},
		{name: "findOne projection", text: "db.orders.findOne({}, {orderNo: 1})", kind: mongoKindFindOne, collection: "orders"},
		{name: "countDocuments empty", text: "db.orders.countDocuments()", kind: mongoKindCountDocuments, collection: "orders"},
		{name: "countDocuments filter", text: `db.orders.countDocuments({status: "paid"})`, kind: mongoKindCountDocuments, collection: "orders"},
		{name: "count empty", text: "db.orders.count()", kind: mongoKindCountDocuments, collection: "orders"},
		{name: "estimatedDocumentCount", text: "db.orders.estimatedDocumentCount()", kind: mongoKindEstimatedCount, collection: "orders"},
		{name: "distinct field", text: `db.orders.distinct("status")`, kind: mongoKindDistinct, collection: "orders"},
		{name: "distinct filter", text: `db.orders.distinct("status", {status: "paid"})`, kind: mongoKindDistinct, collection: "orders"},
		{name: "aggregate empty", text: "db.orders.aggregate([])", kind: mongoKindAggregate, collection: "orders"},
		{name: "aggregate one stage", text: "db.orders.aggregate([{$match: {}}])", kind: mongoKindAggregate, collection: "orders"},
		{name: "aggregate quoted key", text: `db.orders.aggregate([{"$match": {status: 'paid'}}])`, kind: mongoKindAggregate, collection: "orders"},
		{name: "getIndexes", text: "db.orders.getIndexes()", kind: mongoKindGetIndexes, collection: "orders"},
		{name: "stats", text: "db.orders.stats()", kind: mongoKindCollStats, collection: "orders"},
		{name: "getCollection quoted name", text: `db.getCollection("weird-name.v1").find({})`, kind: mongoKindFind, collection: "weird-name.v1"},
		{name: "getCollection single quotes", text: `db.getCollection('a b.c').countDocuments({})`, kind: mongoKindCountDocuments, collection: "a b.c"},
		{name: "find chain sort skip limit", text: "db.orders.find({}).sort({orderNo: 1}).skip(1).limit(2)", kind: mongoKindFind, collection: "orders"},
		{name: "find chain limit skip sort", text: "db.orders.find({}).limit(2).skip(1).sort({orderNo: -1})", kind: mongoKindFind, collection: "orders"},
		{name: "find multiline semicolon", text: "  db.orders.find({})\n  .sort({orderNo: 1});  ", kind: mongoKindFind, collection: "orders"},
		{name: "find NumberLong limit", text: `db.orders.find({a: 1}, {a: 1}).sort({a: -1}).limit(NumberLong("2"))`, kind: mongoKindFind, collection: "orders"},
		{name: "find semicolon projection", text: "db.orders.find({}, {_id: 0});", kind: mongoKindFind, collection: "orders"},
		{name: "runCommand ping", text: "db.runCommand({ping: 1})", kind: mongoKindRunCommand},
		{name: "runCommand buildInfo", text: "db.runCommand({buildInfo: 1})", kind: mongoKindRunCommand},
		{name: "runCommand listCollections", text: "db.runCommand({listCollections: 1, nameOnly: true})", kind: mongoKindRunCommand},
		{name: "runCommand listIndexes", text: `db.runCommand({listIndexes: "orders"})`, kind: mongoKindRunCommand},
		{name: "runCommand getIndexes", text: `db.runCommand({getIndexes: "orders"})`, kind: mongoKindRunCommand},
		{name: "runCommand getParameter", text: "db.runCommand({getParameter: 1, featureCompatibilityVersion: 1})", kind: mongoKindRunCommand},
		{name: "runCommand uppercase", text: "db.runCommand({SERVERSTATUS: 1})", kind: mongoKindRunCommand},
		{name: "mixed numeric literal", text: `db.orders.find({a: -1.5, b: .5, c: 1e3, d: -0x10, e: NumberInt(7), f: NumberDecimal("12.50"), g: new Date("2026-02-03T04:05:06Z"), h: RegExp("^a", "i")})`, kind: mongoKindFind, collection: "orders"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			cmd, err := parseMongo(tt.text)
			if err != nil {
				t.Fatalf("解析 %q 失败: %v", tt.text, err)
			}
			if cmd.kind != tt.kind {
				t.Fatalf("kind=%q，期望 %q", cmd.kind, tt.kind)
			}
			if tt.collection != "" && cmd.collection != tt.collection {
				t.Fatalf("collection=%q，期望 %q", cmd.collection, tt.collection)
			}
		})
	}
}

func TestMongoParserValuesAndChains(t *testing.T) {
	cmd, err := parseMongo(`db.orders.find({status: 'paid', total: {$gte: 100, $lt: NumberLong("9007199254740993")}, _id: ObjectId("507f1f77bcf86cd799439011"), createdAt: {$gte: ISODate("2026-01-02T03:04:05Z")}, tags: {$in: ["a", "b"]}, note: /foo.*bar/i}, {_id: 0, status: 1}).sort({createdAt: -1, _id: 1}).skip(NumberLong("5")).limit(2);`)
	if err != nil {
		t.Fatalf("解析失败: %v", err)
	}
	if cmd.kind != mongoKindFind || cmd.collection != "orders" {
		t.Fatalf("命令解析错误: kind=%q collection=%q", cmd.kind, cmd.collection)
	}
	if got := mongoToString(mongoTestLookup(t, cmd.filter, "status")); got != "paid" {
		t.Fatalf("status=%q", got)
	}
	total := mongoTestDoc(t, mongoTestLookup(t, cmd.filter, "total"))
	if got := mongoTestInt(t, mongoTestLookup(t, total, "$gte")); got != 100 {
		t.Fatalf("$gte=%d", got)
	}
	if got := mongoTestInt(t, mongoTestLookup(t, total, "$lt")); got != 9007199254740993 {
		t.Fatalf("$lt=%d", got)
	}
	if id, ok := mongoTestLookup(t, cmd.filter, "_id").(bson.ObjectID); !ok || id.Hex() != "507f1f77bcf86cd799439011" {
		t.Fatalf("ObjectId 解析错误: %#v", mongoTestLookup(t, cmd.filter, "_id"))
	}
	created := mongoTestDoc(t, mongoTestLookup(t, cmd.filter, "createdAt"))
	when, ok := mongoToTime(mongoTestLookup(t, created, "$gte"))
	if !ok || when.UTC().Format(time.RFC3339) != "2026-01-02T03:04:05Z" {
		t.Fatalf("ISODate 解析错误: %v", mongoTestLookup(t, created, "$gte"))
	}
	tags := mongoTestDoc(t, mongoTestLookup(t, cmd.filter, "tags"))
	values, ok := mongoAsArray(mongoTestLookup(t, tags, "$in"))
	if !ok || len(values) != 2 || values[0] != "a" || values[1] != "b" {
		t.Fatalf("数组字面量解析错误: %#v", mongoTestLookup(t, tags, "$in"))
	}
	re, ok := mongoTestLookup(t, cmd.filter, "note").(bson.Regex)
	if !ok || re.Pattern != "foo.*bar" || re.Options != "i" {
		t.Fatalf("正则字面量解析错误: %#v", mongoTestLookup(t, cmd.filter, "note"))
	}
	if len(cmd.projection) != 2 {
		t.Fatalf("投影长度=%d", len(cmd.projection))
	}
	if got := mongoTestInt(t, mongoTestLookup(t, cmd.projection, "_id")); got != 0 {
		t.Fatalf("投影 _id=%d", got)
	}
	if got := mongoTestInt(t, mongoTestLookup(t, cmd.projection, "status")); got != 1 {
		t.Fatalf("投影 status=%d", got)
	}
	if len(cmd.sort) != 2 || cmd.sort[0].Key != "createdAt" || cmd.sort[1].Key != "_id" {
		t.Fatalf("排序字段错误: %v", cmd.sort)
	}
	if got := mongoTestInt(t, cmd.sort[0].Value); got != -1 {
		t.Fatalf("排序 createdAt=%d", got)
	}
	if got := mongoTestInt(t, cmd.sort[1].Value); got != 1 {
		t.Fatalf("排序 _id=%d", got)
	}
	if !cmd.hasSkip || cmd.skip != 5 || !cmd.hasLimit || cmd.limit != 2 {
		t.Fatalf("skip/limit 解析错误: hasSkip=%v skip=%d hasLimit=%v limit=%d", cmd.hasSkip, cmd.skip, cmd.hasLimit, cmd.limit)
	}

	// Duplicate keys: last value wins and the key appears once.
	cmd, err = parseMongo("db.orders.find({a: 1, a: 2})")
	if err != nil {
		t.Fatalf("重复键解析失败: %v", err)
	}
	if len(cmd.filter) != 1 || mongoTestInt(t, cmd.filter[0].Value) != 2 {
		t.Fatalf("重复键应取最后值: %v", cmd.filter)
	}

	cmd, err = parseMongo(`db.orders.distinct("status", {status: "paid"})`)
	if err != nil {
		t.Fatalf("distinct 解析失败: %v", err)
	}
	if cmd.field != "status" || cmd.kind != mongoKindDistinct {
		t.Fatalf("distinct 解析错误: %+v", cmd)
	}
	if got := mongoToString(mongoTestLookup(t, cmd.filter, "status")); got != "paid" {
		t.Fatalf("distinct 过滤错误: %q", got)
	}

	cmd, err = parseMongo(`db.orders.aggregate([{$match: {status: "paid"}}, {$group: {_id: "$status", total: {$sum: "$amount"}, n: {$sum: 1}}}, {$sort: {_id: 1}}])`)
	if err != nil {
		t.Fatalf("aggregate 解析失败: %v", err)
	}
	if cmd.kind != mongoKindAggregate || cmd.collection != "orders" || len(cmd.pipeline) != 3 {
		t.Fatalf("aggregate 解析错误: kind=%q collection=%q pipeline=%d", cmd.kind, cmd.collection, len(cmd.pipeline))
	}
	stage := mongoTestDoc(t, cmd.pipeline[0])
	if _, ok := mongoLookup(stage, "$match"); !ok {
		t.Fatalf("第一个阶段应为 $match: %v", stage)
	}
	group := mongoTestDoc(t, mongoTestLookup(t, mongoTestDoc(t, cmd.pipeline[1]), "$group"))
	if got := mongoToString(mongoTestLookup(t, group, "_id")); got != "$status" {
		t.Fatalf("聚合 _id 应保留 $status 字符串: %q", got)
	}
	totalSum := mongoTestDoc(t, mongoTestLookup(t, group, "total"))
	if got := mongoToString(mongoTestLookup(t, totalSum, "$sum")); got != "$amount" {
		t.Fatalf("$sum 解析错误: %q", got)
	}

	cmd, err = parseMongo(`db.runCommand({getIndexes: "orders"})`)
	if err != nil {
		t.Fatalf("getIndexes runCommand 解析失败: %v", err)
	}
	if cmd.kind != mongoKindRunCommand || cmd.name != "listIndexes" || len(cmd.command) != 1 || cmd.command[0].Key != "listIndexes" || cmd.command[0].Value != "orders" {
		t.Fatalf("getIndexes 应转换为 listIndexes 命令: %+v", cmd)
	}
	cmd, err = parseMongo(`db.runCommand({SERVERSTATUS: 1, extra: true})`)
	if err != nil {
		t.Fatalf("serverStatus runCommand 解析失败: %v", err)
	}
	if cmd.name != "serverStatus" || cmd.command[0].Key != "serverStatus" || len(cmd.command) != 2 {
		t.Fatalf("serverStatus runCommand 解析错误: %+v", cmd)
	}

	cmd, err = parseMongo(`db.c.find({d: new Date("2026-02-03T04:05:06Z"), n: NumberDecimal("12.50"), i: NumberInt(7), l: NumberLong("9007199254740993"), q: RegExp("^a", "m")})`)
	if err != nil {
		t.Fatalf("构造器/数值解析失败: %v", err)
	}
	if when, ok := mongoToTime(mongoTestLookup(t, cmd.filter, "d")); !ok || when.UTC().Format(time.RFC3339) != "2026-02-03T04:05:06Z" {
		t.Fatalf("new Date 解析错误: %v", mongoTestLookup(t, cmd.filter, "d"))
	}
	if dec, ok := mongoTestLookup(t, cmd.filter, "n").(bson.Decimal128); !ok || dec.String() != "12.50" {
		t.Fatalf("NumberDecimal 解析错误: %#v", mongoTestLookup(t, cmd.filter, "n"))
	}
	if n, ok := mongoTestLookup(t, cmd.filter, "i").(int32); !ok || n != 7 {
		t.Fatalf("NumberInt 解析错误: %#v", mongoTestLookup(t, cmd.filter, "i"))
	}
	if n, ok := mongoTestLookup(t, cmd.filter, "l").(int64); !ok || n != 9007199254740993 {
		t.Fatalf("NumberLong 解析错误: %#v", mongoTestLookup(t, cmd.filter, "l"))
	}
	if re, ok := mongoTestLookup(t, cmd.filter, "q").(bson.Regex); !ok || re.Pattern != "^a" || re.Options != "m" {
		t.Fatalf("RegExp 解析错误: %#v", mongoTestLookup(t, cmd.filter, "q"))
	}
}

func TestMongoParserRejects(t *testing.T) {
	cases := []struct {
		name string
		text string
		want string
	}{
		{name: "empty", text: "   ", want: "请输入 MongoDB 命令"},
		{name: "help trailing", text: "help me", want: "末尾"},
		{name: "show users", text: "show users", want: "show 仅支持"},
		{name: "use", text: "use admin", want: "不支持 use"},
		{name: "trailing statement", text: "db.orders.find({}); db.orders.find({})", want: "末尾"},
		{name: "unknown top level", text: "orders.find({})", want: "不支持的 MongoDB 命令"},
		{name: "unknown db method", text: "db.foo()", want: "MongoDB 仅支持只读查询"},
		{name: "adminCommand", text: "db.adminCommand({shutdown: 1})", want: "MongoDB 仅支持只读查询"},
		{name: "dropDatabase", text: "db.dropDatabase()", want: "MongoDB 仅支持只读查询"},
		{name: "createCollection", text: `db.createCollection("x")`, want: "MongoDB 仅支持只读查询"},
		{name: "insertOne", text: "db.orders.insertOne({a: 1})", want: "MongoDB 仅支持只读查询"},
		{name: "insertMany", text: "db.orders.insertMany([{a: 1}])", want: "MongoDB 仅支持只读查询"},
		{name: "updateOne", text: "db.orders.updateOne({}, {$set: {a: 1}})", want: "MongoDB 仅支持只读查询"},
		{name: "updateMany", text: "db.orders.updateMany({}, {$set: {a: 1}})", want: "MongoDB 仅支持只读查询"},
		{name: "deleteOne", text: "db.orders.deleteOne({})", want: "MongoDB 仅支持只读查询"},
		{name: "deleteMany", text: "db.orders.deleteMany({})", want: "MongoDB 仅支持只读查询"},
		{name: "replaceOne", text: "db.orders.replaceOne({}, {a: 1})", want: "MongoDB 仅支持只读查询"},
		{name: "drop", text: "db.orders.drop()", want: "MongoDB 仅支持只读查询"},
		{name: "dropIndex", text: `db.orders.dropIndex("x")`, want: "MongoDB 仅支持只读查询"},
		{name: "createIndex", text: "db.orders.createIndex({a: 1})", want: "MongoDB 仅支持只读查询"},
		{name: "bulkWrite", text: "db.orders.bulkWrite([])", want: "MongoDB 仅支持只读查询"},
		{name: "findOneAndUpdate", text: "db.orders.findOneAndUpdate({}, {$set: {a: 1}})", want: "MongoDB 仅支持只读查询"},
		{name: "findOneAndDelete", text: "db.orders.findOneAndDelete({})", want: "MongoDB 仅支持只读查询"},
		{name: "findOneAndReplace", text: "db.orders.findOneAndReplace({}, {})", want: "MongoDB 仅支持只读查询"},
		{name: "renameCollection", text: `db.orders.renameCollection("x")`, want: "MongoDB 仅支持只读查询"},
		{name: "copyTo", text: `db.orders.copyTo("x")`, want: "MongoDB 仅支持只读查询"},
		{name: "mapReduce", text: "db.orders.mapReduce()", want: "MongoDB 仅支持只读查询"},
		{name: "db.eval", text: `db.eval("1")`, want: "MongoDB 仅支持只读查询"},
		{name: "runCommand insert", text: `db.runCommand({insert: "orders", documents: [{a: 1}]})`, want: "MongoDB 仅支持只读查询"},
		{name: "runCommand update", text: `db.runCommand({update: "orders", updates: []})`, want: "MongoDB 仅支持只读查询"},
		{name: "runCommand drop", text: `db.runCommand({drop: "orders"})`, want: "MongoDB 仅支持只读查询"},
		{name: "runCommand eval", text: `db.runCommand({eval: "1"})`, want: "MongoDB 仅支持只读查询"},
		{name: "runCommand mapReduce", text: `db.runCommand({mapReduce: "orders"})`, want: "MongoDB 仅支持只读查询"},
		{name: "runCommand explain", text: `db.runCommand({explain: {find: "orders"}})`, want: "MongoDB 仅支持只读查询"},
		{name: "runCommand setParameter", text: `db.runCommand({setParameter: 1, logLevel: 0})`, want: "MongoDB 仅支持只读查询"},
		{name: "runCommand dangerous sibling", text: `db.runCommand({serverStatus: 1, $where: "1"})`, want: "MongoDB 仅支持只读查询"},
		{name: "runCommand empty object", text: `db.runCommand({})`, want: "非空对象"},
		{name: "runCommand no args", text: `db.runCommand()`, want: "需要一个对象"},
		{name: "find $where", text: `db.orders.find({$where: "this.a == 1"})`, want: "MongoDB 仅支持只读查询"},
		{name: "find nested $where", text: `db.orders.find({$and: [{$where: "1"}]})`, want: "MongoDB 仅支持只读查询"},
		{name: "findOne $where", text: `db.orders.findOne({$where: "1"})`, want: "MongoDB 仅支持只读查询"},
		{name: "count $where", text: `db.orders.find({$and: [{$where: "1"}]}).count()`, want: "MongoDB 仅支持只读查询"},
		{name: "find $function", text: `db.orders.find({$expr: {$function: {body: "1", args: [], lang: "js"}}})`, want: "MongoDB 仅支持只读查询"},
		{name: "find $accumulator", text: `db.orders.find({x: {$accumulator: {init: 0, accumulate: "1", accumulateArgs: [], merge: "1", lang: "js"}}})`, want: "MongoDB 仅支持只读查询"},
		{name: "find $eval", text: `db.orders.find({x: {$eval: "1"}})`, want: "MongoDB 仅支持只读查询"},
		{name: "find new Function", text: `db.orders.find({x: new Function("1")})`, want: "MongoDB 命令格式有误"},
		{name: "aggregate object", text: `db.orders.aggregate({$match: {}})`, want: "必须是数组"},
		{name: "aggregate extra arg", text: `db.orders.aggregate([{$match: {}}], {allowDiskUse: true})`, want: "需要一个数组"},
		{name: "aggregate $out", text: `db.orders.aggregate([{$out: "x"}])`, want: "MongoDB 仅支持只读查询"},
		{name: "aggregate $merge", text: `db.orders.aggregate([{$merge: {into: "x"}}])`, want: "MongoDB 仅支持只读查询"},
		{name: "aggregate $where", text: `db.orders.aggregate([{$match: {$where: "1"}}])`, want: "MongoDB 仅支持只读查询"},
		{name: "aggregate $function", text: `db.orders.aggregate([{$match: {$expr: {$function: {body: "1", args: [], lang: "js"}}}}])`, want: "MongoDB 仅支持只读查询"},
		{name: "aggregate $accumulator", text: `db.orders.aggregate([{$group: {_id: null, x: {$accumulator: {init: 0, accumulate: "1", accumulateArgs: [], merge: "1", lang: "js"}}}}])`, want: "MongoDB 仅支持只读查询"},
		{name: "aggregate $lookup pipeline $where", text: `db.orders.aggregate([{$lookup: {from: "orders", pipeline: [{$match: {$where: "1"}}], as: "y"}}])`, want: "MongoDB 仅支持只读查询"},
		{name: "aggregate $lookup pipeline $out", text: `db.orders.aggregate([{$lookup: {from: "orders", pipeline: [{$out: "x"}], as: "y"}}])`, want: "MongoDB 仅支持只读查询"},
		{name: "aggregate $facet nested $out", text: `db.orders.aggregate([{$facet: {a: [{$out: "x"}]}}])`, want: "MongoDB 仅支持只读查询"},
		{name: "aggregate $unionWith nested $merge", text: `db.orders.aggregate([{$unionWith: {coll: "x", pipeline: [{$merge: "y"}]}}])`, want: "MongoDB 仅支持只读查询"},
		{name: "aggregate $changeStream", text: `db.orders.aggregate([{$changeStream: {}}])`, want: "MongoDB 仅支持只读查询"},
		{name: "aggregate bad stage", text: `db.orders.aggregate([{match: {}}])`, want: "阶段"},
		{name: "find chain toArray", text: `db.orders.find({}).sort({a: 1}).limit(1).toArray()`, want: "不支持链式方法"},
		{name: "find too many args", text: `db.orders.find({}, {}, {})`, want: "最多接受"},
		{name: "findOne too many args", text: `db.orders.findOne({}, {}, {})`, want: "最多接受"},
		{name: "sort missing spec", text: `db.orders.find({}).sort()`, want: "需要一个排序对象"},
		{name: "sort non object", text: `db.orders.find({}).sort("name")`, want: "必须是对象"},
		{name: "skip negative", text: `db.orders.find({}).skip(-1)`, want: "skip() 需要一个"},
		{name: "skip string", text: `db.orders.find({}).skip("1")`, want: "skip() 需要一个"},
		{name: "limit negative", text: `db.orders.find({}).limit(-2)`, want: "limit() 需要一个"},
		{name: "limit float", text: `db.orders.find({}).limit(1.5)`, want: "limit() 需要一个"},
		{name: "chain unknown", text: `db.orders.find({}).forEach(printjson)`, want: "不支持链式方法"},
		{name: "distinct missing field", text: `db.orders.distinct()`, want: "需要字段名"},
		{name: "distinct non string", text: `db.orders.distinct(1)`, want: "必须是字段名字符串"},
		{name: "distinct bad filter", text: `db.orders.distinct("x", 1)`, want: "必须是对象"},
		{name: "unterminated string", text: `db.orders.find({a: "x})`, want: "MongoDB 命令格式有误"},
		{name: "unterminated object", text: `db.orders.find({a: 1`, want: "MongoDB 命令格式有误"},
		{name: "unterminated regex", text: `db.orders.find({a: /foo})`, want: "MongoDB 命令格式有误"},
		{name: "bad regex flag", text: `db.orders.find({a: /x/zz})`, want: "标志"},
		{name: "bad ObjectId", text: `db.orders.find({_id: ObjectId("xyz")})`, want: "ObjectId"},
		{name: "bad date", text: `db.orders.find({at: ISODate("not-a-date")})`, want: "日期"},
		{name: "bad NumberLong", text: `db.orders.find({n: NumberLong("12.5")})`, want: "NumberLong"},
		{name: "unknown constructor", text: `db.orders.find({a: new Foo()})`, want: "构造函数"},
		{name: "unknown function", text: `db.orders.find({a: foo("x")})`, want: "不支持函数调用"},
		{name: "bare unknown value", text: `db.orders.find({a: someName})`, want: "无法识别的值"},
		{name: "undefined", text: `db.orders.find({a: undefined})`, want: "不支持 undefined"},
		{name: "dollar collection", text: `db.$cmd.find({})`, want: "MongoDB 命令格式有误"},
		{name: "dot collection", text: `db.a.b.find({})`, want: "MongoDB 命令格式有误"},
		{name: "getCollection empty", text: `db.getCollection("").find({})`, want: "集合名不能为空"},
		{name: "getCollection dollar", text: `db.getCollection("$cmd").find({})`, want: "不能以 $ 开头"},
		{name: "getCollection nul", text: `db.getCollection("bad\u0000x").find({})`, want: "不允许"},
		{name: "getCollection no method", text: `db.getCollection("x")`, want: "后需要调用只读方法"},
		{name: "help extra", text: `help()`, want: "末尾"},
		{name: "db currentOp non object", text: `db.currentOp(true)`, want: "仅支持传入一个查询对象"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			cmd, err := parseMongo(tt.text)
			if err == nil {
				t.Fatalf("命令 %q 应被拒绝，却解析为 %+v", tt.text, cmd)
			}
			if tt.want != "" && !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("错误信息 %q 不含期望片段 %q", err.Error(), tt.want)
			}
		})
	}

	_, err := parseMongo(`db.orders.find({email: "top-secret@example.com", $where: "1"})`)
	if err == nil {
		t.Fatal("带 $where 和敏感值的过滤条件应被拒绝")
	}
	if strings.Contains(err.Error(), "top-secret@example.com") {
		t.Fatalf("错误信息不应回显过滤值: %v", err)
	}
}

func TestMongoLiveHelpers(t *testing.T) {
	r := newLiveSnapshot()
	status := bson.D{
		{Key: "connections", Value: bson.D{{Key: "current", Value: int32(7)}, {Key: "available", Value: int32(93)}, {Key: "totalCreated", Value: int32(12)}}},
		{Key: "opcounters", Value: bson.D{{Key: "insert", Value: int64(1)}, {Key: "query", Value: int64(10)}, {Key: "update", Value: int64(2)}, {Key: "delete", Value: int64(1)}, {Key: "getmore", Value: int64(3)}, {Key: "command", Value: int64(5)}}},
		{Key: "uptime", Value: int64(1234)},
		{Key: "pid", Value: int64(999)},
		{Key: "host", Value: "test-host"},
	}
	var sample mongoSample
	sample.serverStatus(status)
	sample.live(&r)
	if r.Values["connections"] != 7 {
		t.Fatalf("connections=%v", r.Values["connections"])
	}
	if r.Counters["qps"] != 22 {
		t.Fatalf("opcounters 总计数=%d，期望 22", r.Counters["qps"])
	}
	if r.Uptime != 1234 || r.Epoch != "999" {
		t.Fatalf("uptime=%d epoch=%q", r.Uptime, r.Epoch)
	}

	// Missing fields degrade into issues, never panics.
	empty := newLiveSnapshot()
	mongoSample{}.live(&empty)
	if empty.Issues["metrics"] == "" {
		t.Fatal("缺少 connections 时应记录 metrics 问题")
	}
	if len(empty.Values) != 0 {
		t.Fatalf("空 serverStatus 不应写入指标: %v", empty.Values)
	}

	// Replication lag helper.
	base := time.Date(2026, 1, 1, 0, 0, 10, 0, time.UTC)
	repl := bson.D{{Key: "members", Value: bson.A{
		bson.D{{Key: "stateStr", Value: "PRIMARY"}, {Key: "name", Value: "p1"}, {Key: "optimeDate", Value: bson.NewDateTimeFromTime(base)}},
		bson.D{{Key: "stateStr", Value: "SECONDARY"}, {Key: "name", Value: "s1"}, {Key: "optimeDate", Value: bson.NewDateTimeFromTime(base.Add(-4 * time.Second))}},
		bson.D{{Key: "stateStr", Value: "SECONDARY"}, {Key: "name", Value: "s2"}, {Key: "optimeDate", Value: bson.NewDateTimeFromTime(base.Add(-7 * time.Second))}},
	}}}
	lag, ok := mongoReplicationLag(repl)
	if !ok || lag != 7 {
		t.Fatalf("replicationLag=%v ok=%v，期望 7 秒", lag, ok)
	}
	if _, ok := mongoReplicationLag(bson.D{{Key: "members", Value: bson.A{}}}); ok {
		t.Fatal("空成员列表不应得出复制延迟")
	}

	// currentOp: active operations, slow aggregation, and non-sensitive labels.
	ops := bson.D{{Key: "inprog", Value: bson.A{
		bson.D{
			{Key: "opid", Value: int32(101)}, {Key: "op", Value: "query"}, {Key: "secs_running", Value: int32(12)},
			{Key: "ns", Value: "shop.orders"}, {Key: "waitingForLock", Value: true},
			{Key: "command", Value: bson.D{{Key: "find", Value: "orders"}, {Key: "filter", Value: bson.D{{Key: "email", Value: "secret@example.com"}}}}},
		},
		bson.D{
			{Key: "opid", Value: int32(102)}, {Key: "op", Value: "getmore"}, {Key: "secs_running", Value: int64(6)},
			{Key: "ns", Value: "shop.orders"}, {Key: "command", Value: bson.D{{Key: "getMore", Value: int64(1)}}},
		},
		bson.D{
			{Key: "opid", Value: int32(103)}, {Key: "op", Value: "query"}, {Key: "secs_running", Value: int32(5)},
			{Key: "ns", Value: "shop.orders"}, {Key: "command", Value: bson.D{{Key: "find", Value: "orders"}}},
		},
		bson.D{
			{Key: "opid", Value: int32(104)}, {Key: "op", Value: "query"}, {Key: "secs_running", Value: int32(1)},
			{Key: "ns", Value: "shop.users"}, {Key: "command", Value: bson.D{{Key: "find", Value: "users"}}},
		},
		bson.D{
			{Key: "opid", Value: int32(105)}, {Key: "op", Value: "none"}, {Key: "active", Value: false},
			{Key: "idleSession", Value: true}, {Key: "secs_running", Value: int32(0)},
			{Key: "ns", Value: "shop.orders"}, {Key: "command", Value: bson.D{{Key: "find", Value: "orders"}}},
		},
	}}}
	live := newLiveSnapshot()
	live.mode = sampleInteractive
	var operations mongoSample
	operations.currentOp(ops, true)
	operations.live(&live)
	if live.Values["active"] != 4 || live.Values["slowActive"] != 3 {
		t.Fatalf("active=%v slowActive=%v，期望 4/3", live.Values["active"], live.Values["slowActive"])
	}
	if len(live.Sessions) != 4 {
		t.Fatalf("Sessions=%d，期望 4", len(live.Sessions))
	}
	if live.Sessions[0].ID != "101" || live.Sessions[0].Seconds != 12 || live.Sessions[0].State != "query" {
		t.Fatalf("首个会话应是最长操作: %+v", live.Sessions[0])
	}
	if live.Sessions[0].Wait != "等待锁" {
		t.Fatalf("等待信息=%q", live.Sessions[0].Wait)
	}
	if live.Sessions[0].SQL != "find shop.orders" || live.Sessions[1].SQL != "getMore shop.orders" {
		t.Fatalf("会话摘要应只包含命令名和命名空间: %+v / %+v", live.Sessions[0], live.Sessions[1])
	}
	for _, s := range live.Sessions {
		if strings.Contains(s.SQL, "secret@example.com") || strings.Contains(s.SQL, "filter") {
			t.Fatalf("会话摘要泄露过滤条件: %+v", s)
		}
	}
	if len(live.Slow) != 2 {
		t.Fatalf("Slow=%d，期望 2 组: %+v", len(live.Slow), live.Slow)
	}
	if live.Slow[0].SQL != "find shop.orders" || live.Slow[0].Calls != 2 || live.Slow[0].MaxMs != 12000 || live.Slow[0].TotalMs != 17000 || live.Slow[0].AvgMs != 8500 {
		t.Fatalf("慢操作聚合错误: %+v", live.Slow[0])
	}
	if live.Slow[1].SQL != "getMore shop.orders" || live.Slow[1].Calls != 1 || live.Slow[1].MaxMs != 6000 {
		t.Fatalf("第二个慢操作聚合错误: %+v", live.Slow[1])
	}
	raw, err := json.Marshal(live)
	if err != nil {
		t.Fatalf("快照序列化失败: %v", err)
	}
	if strings.Contains(string(raw), "secret@example.com") {
		t.Fatalf("快照 JSON 泄露过滤值: %s", raw)
	}

	// Summary/history modes keep counters but drop per-session details.
	summary := newLiveSnapshot()
	summary.mode = sampleSummary
	var counts mongoSample
	counts.currentOp(ops, false)
	counts.live(&summary)
	if summary.Values["active"] != 4 || summary.Values["slowActive"] != 3 {
		t.Fatalf("summary 模式仍应产生活跃计数: %v", summary.Values)
	}
	if len(summary.Sessions) != 0 || len(summary.Slow) != 0 {
		t.Fatalf("summary 模式不应输出会话或慢语句明细: %+v %+v", summary.Sessions, summary.Slow)
	}
}

func TestMongoReplicationAlertRequiresCompleteSample(t *testing.T) {
	const metric = "replicationLag"
	ts := bson.DateTime(1700000000000)
	member := func(state string, at bson.DateTime) bson.D {
		return bson.D{{Key: "stateStr", Value: state}, {Key: "optimeDate", Value: at}}
	}
	primary := member("PRIMARY", ts)
	secondary := member("SECONDARY", ts)
	arbiter := bson.D{{Key: "stateStr", Value: "ARBITER"}}
	rule := alertRule{Kind: "mongodb", alertConfig: alertConfig{Metric: metric, Op: ">=", Threshold: 10}}
	var run alertRuntime
	now := time.Now()
	sample := func(members ...any) liveSnapshot {
		now = now.Add(alertPeriod)
		r := newLiveSnapshot()
		r.At = now
		var s mongoSample
		s.replication(bson.D{{Key: "members", Value: bson.A(members)}})
		s.live(&r)
		return r
	}
	lagging := sample(primary, member("SECONDARY", ts-12000), arbiter)
	if event := rule.evaluate(&run, lagging); event == nil || event.Action != "firing" {
		t.Fatal("12 秒延迟应触发告警")
	}
	for _, r := range []liveSnapshot{
		sample(primary, arbiter),
		sample(secondary),
		sample(primary, primary, secondary),
		sample(primary, secondary, member("RECOVERING", ts)),
		sample(primary, secondary, bson.D{{Key: "stateStr", Value: "SECONDARY"}}),
		sample(primary, secondary, member("SECONDARY", 0)),
		sample(primary, append(member("SECONDARY", ts), bson.E{Key: "health", Value: 0.0})),
	} {
		if _, ok := r.Values[metric]; ok || r.Issues["replication"] == "" {
			t.Fatal("不完整的副本集状态不能作为完整的复制延迟样本")
		}
		if event := rule.evaluate(&run, r); event != nil || run.Fired == nil {
			t.Fatal("不完整的副本集状态不应解除告警")
		}
	}
	healthy := sample(secondary, arbiter, primary)
	if event := rule.evaluate(&run, healthy); event == nil || event.Action != "recovered" || healthy.Values[metric] != 0 {
		t.Fatal("有效的零延迟样本应解除告警")
	}
}

func mongoTestSetup(t *testing.T) (*source, context.Context, string) {
	t.Helper()
	uri := strings.TrimSpace(os.Getenv("DATADECK_TEST_MONGO_URI"))
	if uri == "" {
		t.Skip("未设置 DATADECK_TEST_MONGO_URI，跳过 MongoDB 集成测试")
	}
	u, err := url.Parse(uri)
	if err != nil || u.Scheme != "mongodb" || u.Hostname() == "" || strings.Contains(u.Host, ",") {
		t.Fatal("DATADECK_TEST_MONGO_URI 需指定单个 MongoDB 测试实例")
	}
	port := 27017
	if p := u.Port(); p != "" {
		n, perr := strconv.Atoi(p)
		if perr != nil || n < 1 || n > 65535 {
			t.Fatal("DATADECK_TEST_MONGO_URI 端口无效")
		}
		port = n
	}
	user, pass := "", ""
	if u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	dbName := fmt.Sprintf("dd_mongo_test_%d", time.Now().UnixNano())
	cfg := config{Kind: "mongodb", Name: "mongo-test", Host: u.Hostname(), Port: port, User: user, Password: pass, Database: dbName}
	switch strings.ToLower(u.Query().Get("tls")) {
	case "true":
		cfg.TLS = true
	case "", "false":
	default:
		t.Fatal("DATADECK_TEST_MONGO_URI 的 tls 参数无效")
	}
	if err := cfg.normalize(); err != nil {
		t.Fatal("MongoDB 测试配置无效")
	}
	mc, err := newMongoConn(cfg)
	if err != nil {
		t.Fatal("无法构造 MongoDB 测试连接")
	}
	pingCtx, pingCancel := context.WithTimeout(context.Background(), 4*time.Second)
	err = mc.ping(pingCtx)
	pingCancel()
	if err != nil {
		mc.close()
		t.Fatal("MongoDB 测试实例不可用，请检查连接与认证配置")
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if derr := mc.client.Database(dbName).Drop(cctx); derr != nil {
			t.Errorf("清理 MongoDB 临时测试库 %s 失败", dbName)
		}
		mc.close()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	src := &source{Info: info{ID: "mongo-test", Name: "mongo-test", Kind: "mongodb", Database: dbName}, mongo: mc}
	return src, ctx, dbName
}

func TestMongoIntegration(t *testing.T) {
	src, ctx, dbName := mongoTestSetup(t)
	db := src.mongo.client.Database(dbName)

	oid1, oid2, oid3, oid4, oid5 := bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	dec, err := bson.ParseDecimal128("12.34")
	if err != nil {
		t.Fatalf("构造 Decimal128 失败: %v", err)
	}
	day := func(y int, m time.Month, d, hh, mm, ss int) time.Time {
		return time.Date(y, m, d, hh, mm, ss, 0, time.UTC)
	}
	orders := []any{
		bson.D{
			{Key: "_id", Value: oid1}, {Key: "orderNo", Value: "A-001"}, {Key: "status", Value: "paid"}, {Key: "amount", Value: int32(120)},
			{Key: "customer", Value: bson.D{{Key: "name", Value: "Alice"}, {Key: "tier", Value: "gold"}, {Key: "address", Value: bson.D{{Key: "city", Value: "Shanghai"}, {Key: "zip", Value: "200000"}}}}},
			{Key: "tags", Value: bson.A{"vip", "fast"}}, {Key: "createdAt", Value: day(2026, 1, 1, 8, 0, 0)},
			{Key: "secretNote", Value: "INSPECTION-SECRET-9f3a"},
		},
		bson.D{
			{Key: "_id", Value: oid2}, {Key: "orderNo", Value: "A-002"}, {Key: "status", Value: "pending"}, {Key: "amount", Value: int64(80)},
			{Key: "customer", Value: bson.D{{Key: "name", Value: "Bob"}, {Key: "tier", Value: "silver"}}},
			{Key: "tags", Value: bson.A{"standard"}}, {Key: "createdAt", Value: day(2025, 12, 30, 10, 0, 0)},
			{Key: "secretNote", Value: "INSPECTION-SECRET-9f3a-2"},
		},
		bson.D{
			{Key: "_id", Value: oid3}, {Key: "orderNo", Value: "A-003"}, {Key: "status", Value: "paid"}, {Key: "amount", Value: 99.5},
			{Key: "customer", Value: bson.D{{Key: "name", Value: "Cara"}, {Key: "tier", Value: "gold"}}},
			{Key: "createdAt", Value: day(2026, 1, 3, 12, 0, 0)},
		},
		bson.D{
			{Key: "_id", Value: oid4}, {Key: "orderNo", Value: "A-004"}, {Key: "status", Value: "paid"}, {Key: "amount", Value: int32(150)},
			{Key: "customer", Value: bson.D{{Key: "name", Value: "Dan"}, {Key: "tier", Value: "gold"}}},
			{Key: "tags", Value: bson.A{}}, {Key: "createdAt", Value: day(2026, 1, 2, 0, 0, 0)},
		},
	}
	if _, err := db.Collection("orders").InsertMany(ctx, orders); err != nil {
		t.Fatalf("写入 orders 测试数据失败: %v", err)
	}
	typesDoc := bson.D{
		{Key: "_id", Value: oid5}, {Key: "s", Value: "paid"}, {Key: "i32", Value: int32(1)}, {Key: "i64", Value: int64(2)}, {Key: "d", Value: 1.5}, {Key: "b", Value: true},
		{Key: "dt", Value: day(2026, 2, 3, 4, 5, 6)}, {Key: "obj", Value: bson.D{{Key: "k", Value: "v"}}}, {Key: "arr", Value: bson.A{int32(1), "two"}},
		{Key: "dec", Value: dec}, {Key: "bin", Value: bson.Binary{Subtype: 0, Data: []byte{1, 2, 3}}}, {Key: "re", Value: bson.Regex{Pattern: "^a", Options: "i"}},
		{Key: "ts", Value: bson.Timestamp{T: 1700000000, I: 1}}, {Key: "n", Value: nil},
	}
	if _, err := db.Collection("types").InsertOne(ctx, typesDoc); err != nil {
		t.Fatalf("写入 types 测试数据失败: %v", err)
	}
	if _, err := db.Collection("weird-name.v1").InsertOne(ctx, bson.D{{Key: "_id", Value: bson.NewObjectID()}, {Key: "x", Value: int32(1)}, {Key: "label", Value: "weird"}}); err != nil {
		t.Fatalf("写入 weird-name.v1 测试数据失败: %v", err)
	}
	if _, err := db.Collection("orders").Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "orderNo", Value: 1}}}); err != nil {
		t.Fatalf("创建 orderNo 索引失败: %v", err)
	}

	ver, err := src.mongoVersion(ctx)
	if err != nil {
		t.Fatalf("mongoVersion 失败: %v", err)
	}
	if ver == "" || len(ver) > 64 {
		t.Fatalf("mongoVersion 返回异常: %q", ver)
	}

	// Seed source-level data-independent assertions.
	t.Run("schema", func(t *testing.T) {
		tables, err := src.mongoSchema(ctx)
		if err != nil {
			t.Fatalf("mongoSchema 失败: %v", err)
		}
		wantNames := []string{"orders", "types", "weird-name.v1"}
		if len(tables) != len(wantNames) {
			t.Fatalf("表数量=%d，期望 %d: %+v", len(tables), len(wantNames), tables)
		}
		for i, want := range wantNames {
			if tables[i].Name != want {
				t.Fatalf("第 %d 个表名=%q，期望 %q（应按名称排序）", i, tables[i].Name, want)
			}
			if tables[i].Namespace != dbName || tables[i].View || tables[i].Engine != "collection" {
				t.Fatalf("表元数据不合约定: %+v", tables[i])
			}
		}
		fieldMap := func(tb table) map[string]field {
			out := map[string]field{}
			for _, f := range tb.Fields {
				out[f.Name] = f
			}
			return out
		}
		ordersFields := fieldMap(tables[0])
		if !ordersFields["_id"].Primary {
			t.Fatal("orders._id 应标记 Primary")
		}
		for _, name := range []string{"orderNo", "status", "amount", "customer", "customer.name", "customer.tier", "customer.address", "customer.address.city", "customer.address.zip", "tags", "createdAt", "secretNote"} {
			if _, ok := ordersFields[name]; !ok {
				t.Fatalf("orders 结构缺少字段 %q: %v", name, ordersFields)
			}
		}
		if _, ok := ordersFields["tags.0"]; ok {
			t.Fatal("数组元素不应展开为点号字段")
		}
		if ordersFields["customer"].Type != "object" || ordersFields["customer.address.city"].Type != "string" || ordersFields["tags"].Type != "array" || ordersFields["createdAt"].Type != "date" {
			t.Fatalf("orders 字段类型错误: customer=%q city=%q tags=%q createdAt=%q",
				ordersFields["customer"].Type, ordersFields["customer.address.city"].Type, ordersFields["tags"].Type, ordersFields["createdAt"].Type)
		}
		if ordersFields["amount"].Type != "double | int32 | int64" {
			t.Fatalf("amount 类型并集=%q，期望 double | int32 | int64", ordersFields["amount"].Type)
		}
		typesFields := fieldMap(tables[1])
		wantTypes := map[string]string{
			"_id": "objectId", "s": "string", "i32": "int32", "i64": "int64", "d": "double", "b": "bool", "dt": "date",
			"obj": "object", "obj.k": "string", "arr": "array", "dec": "decimal", "bin": "binData", "re": "regex", "ts": "timestamp", "n": "null",
		}
		for name, want := range wantTypes {
			if got := typesFields[name].Type; got != want {
				t.Fatalf("types.%s 类型=%q，期望 %q", name, got, want)
			}
		}
		if !typesFields["_id"].Primary {
			t.Fatal("types._id 应标记 Primary")
		}

		raw, err := json.Marshal(tables)
		if err != nil {
			t.Fatalf("schema 序列化失败: %v", err)
		}
		for _, secret := range []string{"Alice", "INSPECTION-SECRET", "ddpass"} {
			if strings.Contains(string(raw), secret) {
				t.Fatalf("schema JSON 不应包含业务数据或密码（发现 %q）", secret)
			}
		}

		emptySrc := &source{Info: info{Kind: "mongodb", Database: dbName + "_empty"}, mongo: src.mongo}
		emptyTables, err := emptySrc.mongoSchema(ctx)
		if err != nil {
			t.Fatalf("空库 mongoSchema 失败: %v", err)
		}
		if len(emptyTables) != 0 {
			t.Fatalf("空库应返回 0 个集合，实际 %d", len(emptyTables))
		}
	})

	t.Run("findAndProjection", func(t *testing.T) {
		res := mongoTestExecute(t, ctx, src, `db.orders.find({}).sort({orderNo: 1})`, 10)
		if len(res.Columns) == 0 || res.Columns[0].Name != "_id" {
			t.Fatalf("结果列应把 _id 放在最前: %v", mongoTestCols(res))
		}
		if len(res.Rows) != 4 || res.Truncated {
			t.Fatalf("行数=%d truncated=%v，期望 4/false", len(res.Rows), res.Truncated)
		}
		if got := mongoToString(mongoTestValue(t, res, "_id", 0)); got != oid1.Hex() {
			t.Fatalf("首行 _id=%q，期望 %q", got, oid1.Hex())
		}
		if got := mongoToString(mongoTestValue(t, res, "orderNo", 1)); got != "A-002" {
			t.Fatalf("第二行 orderNo=%q", got)
		}
		customer := mongoToString(mongoTestValue(t, res, "customer", 0))
		if !strings.Contains(customer, `"city"`) || !strings.Contains(customer, "Shanghai") || !json.Valid([]byte(customer)) {
			t.Fatalf("嵌套对象应被扁平化为紧凑 JSON: %q", customer)
		}
		tags := mongoToString(mongoTestValue(t, res, "tags", 0))
		if !strings.Contains(tags, "vip") || !strings.Contains(tags, "fast") || !json.Valid([]byte(tags)) {
			t.Fatalf("数组应被扁平化为紧凑 JSON: %q", tags)
		}

		res = mongoTestExecute(t, ctx, src, `db.orders.find({status: "paid"}, {orderNo: 1, amount: 1, _id: 0}).sort({orderNo: 1})`, 10)
		if got := strings.Join(mongoTestCols(res), ","); got != "orderNo,amount" {
			t.Fatalf("投影列=%q", got)
		}
		if len(res.Rows) != 3 {
			t.Fatalf("paid 订单数=%d，期望 3", len(res.Rows))
		}
		wantAmounts := []string{"120", "99.5", "150"}
		for i, want := range wantAmounts {
			if got := fmt.Sprint(mongoTestValue(t, res, "amount", i)); got != want {
				t.Fatalf("第 %d 行 amount=%q，期望 %q", i, got, want)
			}
		}

		res = mongoTestExecute(t, ctx, src, `db.orders.findOne({_id: ObjectId("`+oid3.Hex()+`")}, {orderNo: 1, _id: 0})`, 10)
		if len(res.Rows) != 1 || mongoToString(mongoTestValue(t, res, "orderNo", 0)) != "A-003" {
			t.Fatalf("ObjectId 查询结果错误: %+v", res)
		}

		res = mongoTestExecute(t, ctx, src, `db.orders.find({createdAt: {$gte: ISODate("2026-01-01T00:00:00Z")}}, {orderNo: 1, _id: 0}).sort({orderNo: 1})`, 10)
		wantOrders := []string{"A-001", "A-003", "A-004"}
		if len(res.Rows) != len(wantOrders) {
			t.Fatalf("ISODate 过滤行数=%d，期望 %d", len(res.Rows), len(wantOrders))
		}
		for i, want := range wantOrders {
			if got := mongoToString(mongoTestValue(t, res, "orderNo", i)); got != want {
				t.Fatalf("ISODate 过滤第 %d 行=%q，期望 %q", i, got, want)
			}
		}

		res = mongoTestExecute(t, ctx, src, `db.orders.find({orderNo: /^A-00[12]$/}, {orderNo: 1, _id: 0}).sort({orderNo: 1})`, 10)
		if len(res.Rows) != 2 || mongoToString(mongoTestValue(t, res, "orderNo", 0)) != "A-001" || mongoToString(mongoTestValue(t, res, "orderNo", 1)) != "A-002" {
			t.Fatalf("正则查询结果错误: %+v", res)
		}

		res = mongoTestExecute(t, ctx, src, `db.orders.find({}).sort({orderNo: 1}).skip(1).limit(2)`, 10)
		if len(res.Rows) != 2 || res.Truncated || mongoToString(mongoTestValue(t, res, "orderNo", 0)) != "A-002" || mongoToString(mongoTestValue(t, res, "orderNo", 1)) != "A-003" {
			t.Fatalf("skip/limit 结果错误: rows=%d truncated=%v", len(res.Rows), res.Truncated)
		}

		res = mongoTestExecute(t, ctx, src, `db.orders.find({}).sort({orderNo: -1}).limit(2).skip(1)`, 10)
		if len(res.Rows) != 2 || res.Truncated || mongoToString(mongoTestValue(t, res, "orderNo", 0)) != "A-003" || mongoToString(mongoTestValue(t, res, "orderNo", 1)) != "A-002" {
			t.Fatalf("任意顺序链式 skip/limit/sort 结果错误: rows=%d truncated=%v", len(res.Rows), res.Truncated)
		}

		// Framework limit truncation vs an explicit smaller .limit().
		res = mongoTestExecute(t, ctx, src, `db.orders.find({}).sort({orderNo: 1})`, 2)
		if len(res.Rows) != 2 || !res.Truncated {
			t.Fatalf("达到 limit 时应截断: rows=%d truncated=%v", len(res.Rows), res.Truncated)
		}
		res = mongoTestExecute(t, ctx, src, `db.orders.find({}).sort({orderNo: 1}).limit(2)`, 10)
		if len(res.Rows) != 2 || res.Truncated {
			t.Fatalf("用户显式 limit(2) 不应被标记为截断: rows=%d truncated=%v", len(res.Rows), res.Truncated)
		}

		res = mongoTestExecute(t, ctx, src, `db.orders.find({orderNo: "missing"})`, 10)
		if len(res.Columns) != 0 || len(res.Rows) != 0 {
			t.Fatalf("空结果集合应返回 Columns=[] Rows=[]: %+v", res)
		}
		res = mongoTestExecute(t, ctx, src, `db.orders.findOne({orderNo: "missing"})`, 10)
		if len(res.Columns) != 0 || len(res.Rows) != 0 {
			t.Fatalf("findOne 空结果应返回 Columns=[] Rows=[]: %+v", res)
		}
		res = mongoTestExecute(t, ctx, src, `db.orders.find({}).sort({orderNo: 1})`, 1)
		if len(res.Rows) != 1 || !res.Truncated {
			t.Fatalf("limit=1 应截断: rows=%d truncated=%v", len(res.Rows), res.Truncated)
		}
	})

	t.Run("countsDistinctFindOne", func(t *testing.T) {
		res := mongoTestExecute(t, ctx, src, `db.orders.countDocuments({status: "paid"})`, 10)
		if len(res.Rows) != 1 || mongoTestInt(t, res.Rows[0][0]) != 3 {
			t.Fatalf("countDocuments={%v}", res.Rows)
		}
		res = mongoTestExecute(t, ctx, src, `db.orders.count({status: "paid", amount: {$gte: NumberInt("100")}})`, 10)
		if len(res.Rows) != 1 || mongoTestInt(t, res.Rows[0][0]) != 2 {
			t.Fatalf("count={%v}", res.Rows)
		}
		res = mongoTestExecute(t, ctx, src, `db.orders.estimatedDocumentCount()`, 10)
		if len(res.Rows) != 1 || mongoTestInt(t, res.Rows[0][0]) != 4 {
			t.Fatalf("estimatedDocumentCount={%v}", res.Rows)
		}

		res = mongoTestExecute(t, ctx, src, `db.orders.distinct("status")`, 10)
		if res.Columns[0].Name != "status" || len(res.Rows) != 2 {
			t.Fatalf("distinct 结果错误: cols=%v rows=%v", mongoTestCols(res), res.Rows)
		}
		seen := map[string]bool{}
		for _, row := range res.Rows {
			seen[mongoToString(row[0])] = true
		}
		if !seen["paid"] || !seen["pending"] {
			t.Fatalf("distinct status 值=%v", seen)
		}
		res = mongoTestExecute(t, ctx, src, `db.orders.distinct("status", {status: "paid"})`, 10)
		if len(res.Rows) != 1 || mongoToString(res.Rows[0][0]) != "paid" {
			t.Fatalf("distinct 带过滤结果错误: %v", res.Rows)
		}

		res = mongoTestExecute(t, ctx, src, `db.orders.findOne({orderNo: "A-002"}, {orderNo: 1, status: 1, _id: 0})`, 10)
		if got := strings.Join(mongoTestCols(res), ","); got != "orderNo,status" {
			t.Fatalf("findOne 投影列=%q", got)
		}
		if len(res.Rows) != 1 || mongoToString(mongoTestValue(t, res, "status", 0)) != "pending" {
			t.Fatalf("findOne 结果错误: %+v", res)
		}
	})

	t.Run("aggregate", func(t *testing.T) {
		res := mongoTestExecute(t, ctx, src, `db.orders.aggregate([{$group: {_id: "$status", total: {$sum: "$amount"}, n: {$sum: 1}}}, {$sort: {_id: 1}}])`, 10)
		if len(res.Columns) < 3 || res.Columns[0].Name != "_id" {
			t.Fatalf("聚合结果列错误: %v", mongoTestCols(res))
		}
		if len(res.Rows) != 2 {
			t.Fatalf("聚合分组数=%d，期望 2: %v", len(res.Rows), res.Rows)
		}
		paid := mongoTestRow(t, res, "_id", "paid")
		if got := fmt.Sprint(mongoTestCell(t, paid, res, "total")); got != "369.5" {
			t.Fatalf("paid 总金额=%q，期望 369.5", got)
		}
		if got := mongoTestInt(t, mongoTestCell(t, paid, res, "n")); got != 3 {
			t.Fatalf("paid 数量=%d，期望 3", got)
		}
		pending := mongoTestRow(t, res, "_id", "pending")
		if got := fmt.Sprint(mongoTestCell(t, pending, res, "total")); got != "80" {
			t.Fatalf("pending 总金额=%q，期望 80", got)
		}

		// $lookup is a regular read-only stage and is allowed (including a
		// nested pipeline); its array result must be flattened, not leaked raw.
		res = mongoTestExecute(t, ctx, src, `db.orders.aggregate([{$match: {orderNo: "A-001"}}, {$lookup: {from: "types", localField: "status", foreignField: "s", as: "joined"}}, {$project: {orderNo: 1, joined: 1, _id: 0}}])`, 10)
		if len(res.Rows) != 1 {
			t.Fatalf("$lookup 结果行数=%d", len(res.Rows))
		}
		joined := mongoToString(mongoTestValue(t, res, "joined", 0))
		if !strings.HasPrefix(joined, "[") || !strings.Contains(joined, `"paid"`) || !json.Valid([]byte(joined)) {
			t.Fatalf("$lookup 结果应扁平化为 JSON 数组: %q", joined)
		}
		res = mongoTestExecute(t, ctx, src, `db.orders.aggregate([{$match: {orderNo: "A-001"}}, {$lookup: {from: "types", pipeline: [{$match: {s: "paid"}}, {$project: {s: 1, _id: 0}}], as: "nested"}}, {$project: {nested: 1, _id: 0}}])`, 10)
		if len(res.Rows) != 1 {
			t.Fatalf("$lookup pipeline 结果行数=%d", len(res.Rows))
		}
		nested := mongoToString(mongoTestValue(t, res, "nested", 0))
		if !strings.Contains(nested, `"paid"`) || !json.Valid([]byte(nested)) {
			t.Fatalf("$lookup 子管道结果错误: %q", nested)
		}

		res = mongoTestExecute(t, ctx, src, `db.orders.aggregate([{$sort: {orderNo: 1}}, {$project: {orderNo: 1, _id: 0}}])`, 2)
		if len(res.Rows) != 2 || !res.Truncated {
			t.Fatalf("聚合应受 limit 截断: rows=%d truncated=%v", len(res.Rows), res.Truncated)
		}
		res = mongoTestExecute(t, ctx, src, `db.orders.aggregate([{$sort: {orderNo: 1}}, {$project: {orderNo: 1, _id: 0}}])`, 10)
		if len(res.Rows) != 4 || res.Truncated {
			t.Fatalf("聚合 limit 足够时不应截断: rows=%d truncated=%v", len(res.Rows), res.Truncated)
		}
		res = mongoTestExecute(t, ctx, src, `db.orders.aggregate([{$match: {orderNo: "missing"}}])`, 10)
		if len(res.Columns) != 0 || len(res.Rows) != 0 {
			t.Fatalf("空聚合结果应返回 Columns=[] Rows=[]: %+v", res)
		}
	})

	t.Run("indexesAndStats", func(t *testing.T) {
		res := mongoTestExecute(t, ctx, src, `db.orders.getIndexes()`, 20)
		if len(res.Rows) < 2 {
			t.Fatalf("应至少返回 _id_ 与 orderNo_1 两个索引: %+v", res)
		}
		mongoTestRow(t, res, "name", "_id_")
		mongoTestRow(t, res, "name", "orderNo_1")

		res = mongoTestExecute(t, ctx, src, `db.orders.stats()`, 10)
		if len(res.Rows) != 1 {
			t.Fatalf("collStats 应返回一行: rows=%d", len(res.Rows))
		}
		if got := mongoTestInt(t, mongoTestValue(t, res, "count", 0)); got != 4 {
			t.Fatalf("collStats count=%d，期望 4", got)
		}
		if got := mongoToString(mongoTestValue(t, res, "ns", 0)); got != dbName+".orders" {
			t.Fatalf("collStats ns=%q", got)
		}

		res = mongoTestExecute(t, ctx, src, `db.stats()`, 10)
		if len(res.Rows) != 1 {
			t.Fatalf("db.stats 应返回一行: rows=%d", len(res.Rows))
		}
		if got := mongoToString(mongoTestValue(t, res, "db", 0)); got != dbName {
			t.Fatalf("db.stats db=%q，期望 %q", got, dbName)
		}
		if got := mongoTestInt(t, mongoTestValue(t, res, "collections", 0)); got != 3 {
			t.Fatalf("db.stats collections=%d，期望 3", got)
		}
		if got := mongoTestInt(t, mongoTestValue(t, res, "dataSize", 0)); got <= 0 {
			t.Fatalf("db.stats dataSize=%d，期望 >0", got)
		}

		res = mongoTestExecute(t, ctx, src, `db.serverStatus()`, 10)
		if len(res.Rows) != 1 {
			t.Fatalf("serverStatus 应返回一行: rows=%d", len(res.Rows))
		}
		for _, col := range []string{"connections", "opcounters", "uptime", "pid"} {
			mongoTestColIndex(t, res, col)
		}
		if got := mongoTestInt(t, mongoTestValue(t, res, "uptime", 0)); got <= 0 {
			t.Fatalf("serverStatus uptime=%d", got)
		}

		if _, err := src.mongoExec(ctx, mongoCommand{kind: mongoKindCurrentOp, command: bson.D{{Key: "currentOp", Value: 1}, {Key: "active", Value: true}}}, 20); err != nil {
			t.Fatalf("currentOp 执行失败: %v", err)
		}
		res = mongoTestExecute(t, ctx, src, `db.currentOp()`, 20)
		if len(res.Rows) > 0 && len(res.Columns) == 0 {
			t.Fatal("currentOp 有行时应有列")
		}
	})

	t.Run("runCommandAndShow", func(t *testing.T) {
		res := mongoTestExecute(t, ctx, src, `db.runCommand({ping: 1})`, 10)
		if len(res.Rows) != 1 {
			t.Fatalf("ping 应返回一行: %+v", res)
		}
		mongoTestColIndex(t, res, "ok")

		res = mongoTestExecute(t, ctx, src, `db.runCommand({buildInfo: 1})`, 10)
		if len(res.Rows) != 1 || mongoToString(mongoTestValue(t, res, "version", 0)) != ver {
			t.Fatalf("buildInfo version 与 mongoVersion 不一致: %+v vs %q", res.Rows, ver)
		}

		res = mongoTestExecute(t, ctx, src, `db.runCommand({dbStats: 1})`, 10)
		if got := mongoToString(mongoTestValue(t, res, "db", 0)); got != dbName {
			t.Fatalf("runCommand dbStats db=%q", got)
		}

		res = mongoTestExecute(t, ctx, src, `db.runCommand({collStats: "orders"})`, 10)
		if got := mongoTestInt(t, mongoTestValue(t, res, "count", 0)); got != 4 {
			t.Fatalf("runCommand collStats count=%d", got)
		}

		res = mongoTestExecute(t, ctx, src, `db.runCommand({listCollections: 1, nameOnly: true, filter: {name: "orders"}})`, 10)
		if len(res.Rows) != 1 || mongoToString(mongoTestValue(t, res, "name", 0)) != "orders" {
			t.Fatalf("runCommand listCollections 结果错误: %+v", res)
		}
		res = mongoTestExecute(t, ctx, src, `db.runCommand({listIndexes: "orders"})`, 20)
		if len(res.Rows) < 2 {
			t.Fatalf("runCommand listIndexes 行数=%d", len(res.Rows))
		}
		mongoTestRow(t, res, "name", "_id_")
		res = mongoTestExecute(t, ctx, src, `db.runCommand({getIndexes: "orders"})`, 20)
		if len(res.Rows) < 2 {
			t.Fatalf("runCommand getIndexes 行数=%d", len(res.Rows))
		}
		mongoTestRow(t, res, "name", "orderNo_1")

		res = mongoTestExecute(t, ctx, src, `db.runCommand({getParameter: 1, featureCompatibilityVersion: 1})`, 10)
		if len(res.Rows) != 1 || len(res.Columns) == 0 {
			t.Fatalf("runCommand getParameter 结果为空: %+v", res)
		}

		res = mongoTestExecute(t, ctx, src, `db.runCommand({listDatabases: 1, nameOnly: true})`, 1000)
		mongoTestColIndex(t, res, "name")
		mongoTestRow(t, res, "name", dbName)

		res = mongoTestExecute(t, ctx, src, `show dbs`, 1000)
		mongoTestRow(t, res, "name", dbName)
		if _, err := src.mongoExec(ctx, mustMongoParse(t, "show databases"), 1000); err != nil {
			t.Fatalf("show databases 执行失败: %v", err)
		}

		wantCollections := map[string]bool{"orders": false, "types": false, "weird-name.v1": false}
		for _, text := range []string{"show collections", "show tables"} {
			res = mongoTestExecute(t, ctx, src, text, 100)
			if len(res.Rows) != 3 {
				t.Fatalf("%s 行数=%d，期望 3（系统集合应隐藏）: %v", text, len(res.Rows), res.Rows)
			}
			for i := range res.Rows {
				name := mongoToString(res.Rows[i][0])
				if _, ok := wantCollections[name]; !ok {
					t.Fatalf("%s 返回了非预期集合 %q", text, name)
				}
				wantCollections[name] = true
			}
		}
		for name, seen := range wantCollections {
			if !seen {
				t.Fatalf("集合列表缺少 %q", name)
			}
		}

		for _, text := range []string{"db", "db.getName()"} {
			res = mongoTestExecute(t, ctx, src, text, 10)
			if len(res.Rows) != 1 || len(res.Rows[0]) != 1 || mongoToString(res.Rows[0][0]) != dbName {
				t.Fatalf("%s 结果=%v，期望 %q", text, res.Rows, dbName)
			}
		}

		res = mongoTestExecute(t, ctx, src, `db.version()`, 10)
		if len(res.Rows) != 1 || mongoToString(res.Rows[0][0]) != ver {
			t.Fatalf("db.version()=%v，期望 %q", res.Rows, ver)
		}

		res = mongoTestExecute(t, ctx, src, `db.getCollectionNames()`, 100)
		if len(res.Rows) != 3 {
			t.Fatalf("getCollectionNames 行数=%d", len(res.Rows))
		}
		res = mongoTestExecute(t, ctx, src, `db.getCollectionInfos()`, 100)
		if len(res.Rows) != 3 {
			t.Fatalf("getCollectionInfos 行数=%d", len(res.Rows))
		}
		for _, name := range []string{"orders", "types", "weird-name.v1"} {
			mongoTestRow(t, res, "name", name)
		}

		cmd := mongoCommand{kind: mongoKindHelp}
		res, err := src.mongoExec(ctx, cmd, 10)
		if err != nil {
			t.Fatalf("help 执行失败: %v", err)
		}
		if len(res.Columns) != 2 || len(res.Rows) < 5 {
			t.Fatalf("help 应返回两列命令说明: cols=%v rows=%d", mongoTestCols(res), len(res.Rows))
		}

		res = mongoTestExecute(t, ctx, src, `db.getCollection("weird-name.v1").find({})`, 10)
		if len(res.Rows) != 1 || mongoTestInt(t, mongoTestValue(t, res, "x", 0)) != 1 || mongoToString(mongoTestValue(t, res, "label", 0)) != "weird" {
			t.Fatalf("getCollection 查询结果错误: %+v", res)
		}

		// Standalone (code 76) must produce a clear error; replica set envs may succeed.
		cmd, err = parseMongo(`db.runCommand({replSetGetStatus: 1})`)
		if err != nil {
			t.Fatalf("replSetGetStatus 解析失败: %v", err)
		}
		if res, err := src.mongoExec(ctx, cmd, 10); err != nil {
			if !mongoIsNoReplSet(err) && !strings.Contains(err.Error(), "副本集") {
				t.Fatalf("standalone replSetGetStatus 错误信息不清晰: %v", err)
			}
		} else if len(res.Columns) == 0 {
			t.Fatalf("副本集 replSetGetStatus 应返回列: %+v", res)
		}
	})

	t.Run("readOnlyRejections", func(t *testing.T) {
		res := mongoTestExecute(t, ctx, src, `db.orders.countDocuments({})`, 10)
		before := mongoTestInt(t, res.Rows[0][0])
		reject := []string{
			`db.orders.insertOne({orderNo: "X"})`,
			`db.orders.updateMany({}, {$set: {status: "hacked"}})`,
			`db.orders.deleteOne({orderNo: "A-001"})`,
			`db.orders.replaceOne({orderNo: "A-001"}, {orderNo: "A-001"})`,
			`db.orders.drop()`,
			`db.dropDatabase()`,
			`db.runCommand({insert: "orders", documents: [{orderNo: "X"}]})`,
			`db.runCommand({drop: "orders"})`,
			`db.orders.aggregate([{$out: "evil"}])`,
			`db.orders.aggregate([{$merge: {into: "evil"}}])`,
			`db.orders.aggregate([{$match: {$where: "1"}}])`,
			`db.orders.aggregate([{$lookup: {from: "orders", pipeline: [{$out: "evil"}], as: "x"}}])`,
			`db.orders.find({$where: "1"})`,
			`db.eval("1")`,
			`db.orders.mapReduce()`,
		}
		for _, text := range reject {
			if _, err := parseMongo(text); err == nil {
				t.Fatalf("只读模式下应拒绝 %q", text)
			} else if !strings.HasPrefix(err.Error(), "MongoDB 仅支持只读查询") {
				t.Fatalf("拒绝信息应以只读说明开头（%q）: %v", text, err)
			}
		}
		res = mongoTestExecute(t, ctx, src, `db.orders.count({})`, 10)
		if got := mongoTestInt(t, res.Rows[0][0]); got != before || got != 4 {
			t.Fatalf("被拒绝的写命令不应改变数据: before=%d after=%d", before, got)
		}
	})

	t.Run("liveValues", func(t *testing.T) {
		standalone := false
		var repl bson.D
		if err := src.mongo.client.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&repl); err != nil {
			if mongoIsNoReplSet(err) {
				standalone = true
			} else {
				t.Logf("当前环境 replSetGetStatus 不可用: %v", err)
			}
		}
		started := time.Now()
		snap := src.collectLive(ctx, sampleInteractive)
		if elapsed := time.Since(started); elapsed > 7*time.Second {
			t.Errorf("collectLive 耗时 %s，应受 6 秒采样超时约束", elapsed)
		}
		if snap.Issues["connection"] != "" {
			t.Fatalf("collectLive 连接失败: %v", snap.Issues)
		}
		for _, key := range []string{"connections", "active", "slowActive", "dataBytes", "latency"} {
			if _, ok := snap.Values[key]; !ok {
				t.Fatalf("live 快照缺少指标 %q: %v", key, snap.Values)
			}
		}
		if snap.Values["connections"] < 1 || snap.Values["active"] < 0 || snap.Values["slowActive"] < 0 || snap.Values["dataBytes"] <= 0 {
			t.Fatalf("live 指标数值异常: %v", snap.Values)
		}
		if _, ok := snap.Counters["qps"]; !ok || snap.Uptime == 0 || snap.Epoch == "" {
			t.Fatalf("qps 计数/Uptime/Epoch 未正确设置: counters=%v uptime=%d epoch=%q", snap.Counters, snap.Uptime, snap.Epoch)
		}
		if standalone {
			if _, ok := snap.Values["replicationLag"]; ok {
				t.Fatalf("standalone 实例不应写入 replicationLag: %v", snap.Values)
			}
			if snap.Issues["replication"] != "" {
				t.Fatalf("standalone 实例不应记录复制问题: %v", snap.Issues)
			}
		}
		raw, err := json.Marshal(snap)
		if err != nil {
			t.Fatalf("live 快照序列化失败: %v", err)
		}
		for _, secret := range []string{"ddpass", "INSPECTION-SECRET", "secret@example.com"} {
			if strings.Contains(string(raw), secret) {
				t.Fatalf("live 快照 JSON 不应包含密码或业务敏感内容（发现 %q）: %s", secret, raw)
			}
		}

		summary := src.collectLive(ctx, sampleSummary)
		if summary.Issues["connection"] != "" {
			t.Fatalf("summary 采样连接失败: %v", summary.Issues)
		}
		if _, ok := summary.Values["active"]; !ok {
			t.Fatalf("summary 模式缺少 active: %v", summary.Values)
		}
		if _, ok := summary.Values["slowActive"]; !ok {
			t.Fatalf("summary 模式缺少 slowActive: %v", summary.Values)
		}
		if len(summary.Sessions) != 0 || len(summary.Slow) != 0 {
			t.Fatalf("summary 模式不应带会话/慢语句明细: sessions=%d slow=%d", len(summary.Sessions), len(summary.Slow))
		}

		// Two samples at least one second apart let the framework turn the
		// monotonic opcounters counter into a qps rate.
		time.Sleep(1100 * time.Millisecond)
		next := src.collectLive(ctx, sampleInteractive)
		if next.Issues["connection"] != "" {
			t.Fatalf("第二次采样连接失败: %v", next.Issues)
		}
		base := measureRates(snap, &next)
		if base.Epoch == "" {
			t.Fatal("measureRates 未记录基线 Epoch")
		}
		if qps, ok := next.Values["qps"]; !ok || qps < 0 {
			t.Fatalf("measureRates 未计算 qps: values=%v counters=%v", next.Values, next.Counters)
		}
		if _, ok := next.Values["connections"]; !ok {
			t.Fatalf("速率采样后 connections 丢失: %v", next.Values)
		}
		if len(next.Sessions) > 0 {
			for _, s := range next.Sessions {
				if len(s.SQL) > 160 || strings.Contains(s.SQL, "filter") || strings.Contains(s.SQL, "INSPECTION-SECRET") {
					t.Fatalf("真实 currentOp 会话摘要包含过多或敏感信息: %+v", s)
				}
			}
		}
	})

	t.Run("inspection", func(t *testing.T) {
		report := inspectSource(ctx, src, "test")
		if report.Kind != "mongodb" {
			t.Fatalf("report.Kind=%q", report.Kind)
		}
		byName := map[string]inspectionItem{}
		for _, item := range report.Items {
			byName[item.Name] = item
		}
		want := []string{"连接探测", "副本集状态", "主节点", "复制延迟", "慢操作（≥5 秒）", "连接占用", "集合数量与数据大小"}
		for _, name := range want {
			item, ok := byName[name]
			if !ok {
				t.Fatalf("inspection 缺少检查项 %q，现有：%v", name, byName)
			}
			if item.Status == "unavailable" {
				t.Fatalf("本地可用的检查项 %q 不应为 unavailable: %+v", name, item)
			}
		}
		if byName["连接探测"].Status != "ok" {
			t.Fatalf("连接探测状态=%q", byName["连接探测"].Status)
		}
		if !strings.Contains(byName["集合数量与数据大小"].Value, "3") {
			t.Fatalf("集合数量检查值=%q，期望包含 3 个集合", byName["集合数量与数据大小"].Value)
		}
		for name, item := range byName {
			for _, secret := range []string{"ddpass", "INSPECTION-SECRET-9f3a", "secret@example.com", "Alice"} {
				if strings.Contains(item.Value+item.Note, secret) {
					t.Fatalf("检查项 %q 泄露敏感内容: %+v", name, item)
				}
			}
		}
		raw, err := json.Marshal(report)
		if err != nil {
			t.Fatalf("inspection 序列化失败: %v", err)
		}
		for _, secret := range []string{"ddpass", "INSPECTION-SECRET-9f3a", "secret@example.com", "Alice"} {
			if strings.Contains(string(raw), secret) {
				t.Fatalf("inspection JSON 不应包含业务数据或密码（发现 %q）: %s", secret, raw)
			}
		}
	})
}

func mustMongoParse(t *testing.T, text string) mongoCommand {
	t.Helper()
	cmd, err := parseMongo(text)
	if err != nil {
		t.Fatalf("解析 %q 失败: %v", text, err)
	}
	return cmd
}
