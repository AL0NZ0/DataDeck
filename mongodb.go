package main

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// MongoDB is exposed through a deliberately small read-only command parser.
// The driver is never asked to run arbitrary JavaScript or write commands;
// permissions enforced inside MongoDB remain the final security boundary.
const (
	mongoDefaultDatabase = "test"
	mongoAuthSource      = "admin"

	mongoDefaultLimit = 200
	mongoMaxLimit     = 1000
	mongoMaxColumns   = 512
	mongoMaxCellBytes = 256 << 10
	mongoMaxRowBytes  = 8 << 20

	mongoMaxCollections    = 5000
	mongoMaxSchemaFields   = 20000
	mongoMaxSchemaDocs     = 50
	mongoMaxCollectionName = 200
)

type mongoConn struct {
	client *mongo.Client
	dbName string
}

func mongoDatabaseName(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return mongoDefaultDatabase
	}
	return name
}

func validMongoDatabaseName(name string) error {
	if name == "" || len(name) > 256 {
		return errors.New("MongoDB 数据库名不能为空且不能超过 256 字节")
	}
	if strings.ContainsAny(name, "/\\. \"$*<>:|?\x00\r\n") {
		return errors.New("MongoDB 数据库名包含不允许的字符")
	}
	return nil
}

func newMongoConn(c config) (*mongoConn, error) {
	host := strings.TrimSpace(c.Host)
	if host == "" || c.Port < 1 || c.Port > 65535 {
		return nil, errors.New("MongoDB 主机或端口无效")
	}
	if (c.User == "") != (c.Password == "") {
		return nil, errors.New("MongoDB 请同时填写用户名和密码，或都留空使用无认证接入")
	}
	dbName := mongoDatabaseName(c.Database)
	if err := validMongoDatabaseName(dbName); err != nil {
		return nil, err
	}
	opts := options.Client().
		SetHosts([]string{net.JoinHostPort(host, strconv.Itoa(c.Port))}).
		SetDirect(true).
		SetAppName("DataDeck").
		SetServerSelectionTimeout(6 * time.Second).
		SetConnectTimeout(6 * time.Second).
		// Driver v2 has no socket-timeout option; SetTimeout is its per-operation
		// timeout (honoring shorter context deadlines), used as the 60s guard.
		SetTimeout(60 * time.Second).
		SetMaxPoolSize(4).
		SetRetryWrites(false)
	if c.TLS {
		opts.SetTLSConfig(&tls.Config{ServerName: host, MinVersion: tls.VersionTLS12})
	}
	if c.User != "" {
		opts.SetAuth(options.Credential{Username: c.User, Password: c.Password, AuthSource: mongoAuthSource})
	}
	client, err := mongo.Connect(opts)
	if err != nil {
		if client != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = client.Disconnect(ctx)
			cancel()
		}
		return nil, errors.New("MongoDB 连接参数无效，请检查地址、账号、密码、认证库与 TLS 配置")
	}
	return &mongoConn{client: client, dbName: dbName}, nil
}

func (m *mongoConn) close() {
	if m == nil || m.client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = m.client.Disconnect(ctx)
}

func (m *mongoConn) admin() *mongo.Database {
	return m.client.Database(mongoAuthSource)
}

func (m *mongoConn) database() *mongo.Database {
	return m.client.Database(mongoDatabaseName(m.dbName))
}

// ping uses the admin database because Ping/hello are cluster-level metadata
// operations; the configured database may be empty or not exist yet.
func (m *mongoConn) ping(ctx context.Context) error {
	if m == nil || m.client == nil {
		return errors.New("MongoDB 连接不可用")
	}
	if err := m.admin().RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Err(); err != nil {
		return mongoExecError(err, "无法连接 MongoDB，请检查地址、账号、密码、认证库与 TLS 配置")
	}
	return nil
}

func mongoCommandErrorCode(err error) (int32, bool) {
	var value mongo.CommandError
	if errors.As(err, &value) {
		return value.Code, true
	}
	var pointer *mongo.CommandError
	if errors.As(err, &pointer) && pointer != nil {
		return pointer.Code, true
	}
	return 0, false
}

// mongoExecError maps driver and server failures to short Chinese messages.
// Raw server responses can echo query values, so they are never returned.
func mongoExecError(err error, fallback string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("MongoDB 请求超时，请检查网络或缩小查询范围")
	}
	if errors.Is(err, context.Canceled) {
		return errors.New("MongoDB 请求已取消")
	}
	if code, ok := mongoCommandErrorCode(err); ok {
		switch code {
		case 13, 18:
			return errors.New("MongoDB 认证失败或权限不足，请检查账号与角色权限")
		case 26, 73:
			return errors.New("MongoDB 数据库或集合不存在，请检查集合名称")
		case 50, 262:
			return errors.New("MongoDB 查询超过执行时限，请缩小查询范围")
		case 76:
			return errors.New("MongoDB 当前实例未启用副本集")
		case 2, 9, 14, 72, 40415:
			return errors.New("MongoDB 拒绝了查询参数，请检查过滤条件、字段名和聚合阶段")
		case 59:
			return errors.New("MongoDB 不支持该命令，请检查服务版本")
		case 6, 7, 91, 189, 10107, 11600, 11602, 13435, 13436:
			return errors.New("MongoDB 当前节点不可写或正在故障切换，请稍后重试")
		}
		return fmt.Errorf("MongoDB 执行失败（错误码 %d），请检查命令与权限", code)
	}
	if mongo.IsNetworkError(err) {
		return errors.New("无法连接 MongoDB，请检查网络、主机、端口与 TLS 配置")
	}
	return errors.New(fallback)
}

func mongoIsNoReplSet(err error) bool {
	code, ok := mongoCommandErrorCode(err)
	return ok && code == 76
}

func (s *source) mongoVersion(ctx context.Context) (string, error) {
	if s == nil || s.mongo == nil || s.mongo.client == nil {
		return "", errors.New("MongoDB 连接不可用")
	}
	var doc bson.D
	if err := s.mongo.admin().RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&doc); err != nil {
		return "", mongoExecError(err, "无法读取 MongoDB 版本信息，请检查权限")
	}
	raw, _ := mongoLookup(doc, "version")
	version := strings.TrimSpace(mongoToString(raw))
	version = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, version)
	version = strings.TrimSpace(version)
	if version == "" {
		return "", errors.New("MongoDB 未返回版本信息")
	}
	// Keep the stored/reported identifier short; never echo large server data.
	if runes := []rune(version); len(runes) > 64 {
		version = string(runes[:64])
	}
	return version, nil
}

func (s *source) mongoSchema(ctx context.Context) ([]table, error) {
	if s == nil || s.mongo == nil || s.mongo.client == nil {
		return nil, errors.New("MongoDB 连接不可用")
	}
	dbName := mongoDatabaseName(s.Info.Database)
	db := s.mongo.client.Database(dbName)
	names, err := db.ListCollectionNames(ctx, bson.D{})
	if err != nil {
		return nil, mongoExecError(err, "无法读取 MongoDB 集合列表，请检查权限与连接")
	}
	visible := make([]string, 0, len(names))
	for _, name := range names {
		if strings.HasPrefix(name, "system.") {
			continue
		}
		visible = append(visible, name)
	}
	if len(visible) > mongoMaxCollections {
		return nil, fmt.Errorf("MongoDB 集合超过 %d 个，已停止加载结构，请在连接中填写默认数据库以缩小范围", mongoMaxCollections)
	}
	sort.Strings(visible)
	out := make([]table, 0, len(visible))
	totalFields := 0
	for _, name := range visible {
		if err := ctx.Err(); err != nil {
			return nil, mongoExecError(err, "读取 MongoDB 结构超时")
		}
		fields, err := s.mongoCollectionFields(ctx, db, name)
		if err != nil {
			return nil, err
		}
		totalFields += len(fields)
		if totalFields > mongoMaxSchemaFields {
			return nil, fmt.Errorf("MongoDB 字段超过 %d 个，已停止加载结构，仍可手动执行只读命令", mongoMaxSchemaFields)
		}
		out = append(out, table{Name: name, Namespace: dbName, View: false, Fields: fields, Engine: "collection"})
	}
	return out, nil
}

type mongoFieldAcc struct {
	order []string
	types map[string]map[string]bool
}

func (a *mongoFieldAcc) add(path, typ string) {
	if _, ok := a.types[path]; !ok {
		a.order = append(a.order, path)
		a.types[path] = map[string]bool{}
	}
	a.types[path][typ] = true
}

func (s *source) mongoCollectionFields(ctx context.Context, db *mongo.Database, collection string) ([]field, error) {
	cursor, err := db.Collection(collection).Find(ctx, bson.D{}, options.Find().SetLimit(mongoMaxSchemaDocs))
	if err != nil {
		return nil, mongoExecError(err, "无法读取集合 "+mongoSafeText(collection, 120)+" 的结构，请检查权限与连接")
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = cursor.Close(closeCtx)
	}()
	acc := &mongoFieldAcc{types: map[string]map[string]bool{}}
	seen := 0
	for cursor.Next(ctx) && seen < mongoMaxSchemaDocs {
		var doc bson.D
		if err := cursor.Decode(&doc); err != nil {
			return nil, mongoExecError(err, "无法解析集合 "+mongoSafeText(collection, 120)+" 的文档结构")
		}
		mongoAccumulateFields(acc, "", doc, 0)
		seen++
	}
	if err := cursor.Err(); err != nil {
		return nil, mongoExecError(err, "读取集合 "+mongoSafeText(collection, 120)+" 的结构失败，请检查权限与连接")
	}
	order := acc.order
	if idx := indexOfString(order, "_id"); idx > 0 {
		order = append([]string{"_id"}, append(append([]string{}, order[:idx]...), order[idx+1:]...)...)
	}
	out := make([]field, 0, len(order))
	for _, path := range order {
		types := make([]string, 0, len(acc.types[path]))
		for typ := range acc.types[path] {
			types = append(types, typ)
		}
		sort.Strings(types)
		out = append(out, field{Name: path, Type: strings.Join(types, " | "), Primary: path == "_id"})
	}
	return out, nil
}

func indexOfString(list []string, want string) int {
	for i, item := range list {
		if item == want {
			return i
		}
	}
	return -1
}

func mongoAccumulateFields(acc *mongoFieldAcc, prefix string, doc bson.D, depth int) {
	if depth > 16 {
		return
	}
	for _, e := range doc {
		path := e.Key
		if prefix != "" {
			path = prefix + "." + e.Key
		}
		acc.add(path, mongoSchemaType(e.Value))
		switch nested := e.Value.(type) {
		case bson.D:
			mongoAccumulateFields(acc, path, nested, depth+1)
		case bson.M:
			mongoAccumulateFields(acc, path, mongoMapToDoc(nested), depth+1)
		}
	}
}

func mongoMapToDoc(m bson.M) bson.D {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make(bson.D, 0, len(keys))
	for _, k := range keys {
		out = append(out, bson.E{Key: k, Value: m[k]})
	}
	return out
}

// mongoSchemaType returns the readable BSON type names used by the schema UI.
func mongoSchemaType(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case string:
		return "string"
	case bool:
		return "bool"
	case int32:
		return "int32"
	case int64:
		return "int64"
	case int:
		return "int32"
	case float64:
		return "double"
	case bson.DateTime, time.Time:
		return "date"
	case bson.ObjectID:
		return "objectId"
	case bson.A:
		return "array"
	case bson.D, bson.M, bson.Raw:
		return "object"
	case bson.Decimal128:
		return "decimal"
	case bson.Binary:
		return "binData"
	case bson.Regex:
		return "regex"
	case bson.Timestamp:
		return "timestamp"
	default:
		return "object"
	}
}

func mongoLimit(limit int) int {
	if limit <= 0 {
		return mongoDefaultLimit
	}
	if limit > mongoMaxLimit {
		return mongoMaxLimit
	}
	return limit
}

// ---- BSON lookup/conversion helpers shared by console, live and inspection ----

func mongoLookup(doc bson.D, key string) (any, bool) {
	for _, e := range doc {
		if e.Key == key {
			return e.Value, true
		}
	}
	return nil, false
}

func mongoAsDoc(v any) (bson.D, bool) {
	switch x := v.(type) {
	case bson.D:
		return x, true
	case bson.M:
		return mongoMapToDoc(x), true
	}
	return nil, false
}

func mongoAsArray(v any) (bson.A, bool) {
	x, ok := v.(bson.A)
	return x, ok
}

func mongoToString(v any) string {
	s, _ := v.(string)
	return s
}

func mongoStringField(doc bson.D, key string) string {
	v, _ := mongoLookup(doc, key)
	return mongoToString(v)
}

func mongoToInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case int:
		return int64(x), true
	case float64:
		if x != x || x > 1<<62 || x < -(1<<62) {
			return 0, false
		}
		return int64(x), x == float64(int64(x))
	}
	return 0, false
}

func mongoToUint64(v any) (uint64, bool) {
	n, ok := mongoToInt64(v)
	if !ok || n < 0 {
		return 0, false
	}
	return uint64(n), true
}

func mongoToFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	case float64:
		return x, true
	}
	return 0, false
}

func mongoIntField(doc bson.D, key string) (int64, bool) {
	v, ok := mongoLookup(doc, key)
	if !ok {
		return 0, false
	}
	return mongoToInt64(v)
}

func mongoToTime(v any) (time.Time, bool) {
	switch x := v.(type) {
	case bson.DateTime:
		return x.Time(), true
	case time.Time:
		return x, true
	}
	return time.Time{}, false
}

// mongoIDString renders opid/pid style numbers or strings as a short text id.
func mongoIDString(v any) string {
	switch x := v.(type) {
	case string:
		return mongoSafeText(x, 64)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		if x == float64(int64(x)) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bson.ObjectID:
		return x.Hex()
	}
	return ""
}

// mongoSafeText strips control characters, collapses whitespace and truncates
// to a bounded number of runes. Used for namespaces and short summaries only.
func mongoSafeText(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	var b strings.Builder
	count := 0
	lastSpace := false
	for _, r := range s {
		if r == '\u2028' || r == '\u2029' || unicode.IsControl(r) {
			r = ' '
		}
		if unicode.IsSpace(r) {
			if lastSpace || b.Len() == 0 {
				continue
			}
			lastSpace = true
			b.WriteByte(' ')
		} else {
			lastSpace = false
			b.WriteRune(r)
		}
		count++
		if count >= maxRunes {
			break
		}
	}
	return strings.TrimSpace(b.String())
}

// mongoCellValue converts one BSON value into a display cell. Nested values
// are compact Extended JSON strings; the bool reports whether the value had
// to be shortened to respect the cell size cap.
func mongoCellValue(v any) (any, bool) {
	switch x := v.(type) {
	case nil, string, bool, int32, int64, float64:
		if s, ok := x.(string); ok {
			return mongoTruncateText(s), len(s) > mongoMaxCellBytes
		}
		return x, false
	case int:
		return int64(x), false
	case bson.ObjectID:
		return x.Hex(), false
	case bson.DateTime:
		return x.Time().UTC(), false
	case time.Time:
		return x.UTC(), false
	case bson.Decimal128:
		return x.String(), false
	case bson.Binary:
		encoded := base64.StdEncoding.EncodeToString(x.Data)
		return mongoTruncateText(encoded), len(encoded) > mongoMaxCellBytes
	case bson.Regex:
		return x.String(), false
	case bson.Timestamp:
		return fmt.Sprintf("Timestamp(%d, %d)", x.T, x.I), false
	default:
		text, over := mongoJSONText(v)
		return text, over
	}
}

func mongoTruncateText(s string) string {
	if len(s) <= mongoMaxCellBytes {
		return s
	}
	cut := mongoMaxCellBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "…（内容超过 256 KiB，已截断）"
}

// mongoJSONText marshals documents/arrays to compact Extended JSON without
// HTML escaping. Oversized values become a short marker instead of raw data.
func mongoJSONText(v any) (string, bool) {
	// MarshalExtJSON only accepts documents at the top level; wrap arrays in
	// a one-key document and unwrap the value to keep the array shape.
	payload := v
	array := false
	if _, isArray := v.(bson.A); isArray {
		array = true
		payload = bson.D{{Key: "v", Value: v}}
	}
	b, err := bson.MarshalExtJSON(payload, false, false)
	if err != nil {
		return "<无法序列化的 BSON 值>", true
	}
	if array {
		const prefix = `{"v":`
		if len(b) <= len(prefix)+1 || !strings.HasPrefix(string(b), prefix) || b[len(b)-1] != '}' {
			return "<无法序列化的 BSON 值>", true
		}
		b = b[len(prefix) : len(b)-1]
	}
	if len(b) > mongoMaxCellBytes {
		return "…（嵌套内容超过 256 KiB，已省略）", true
	}
	return string(b), false
}

func mongoColumnType(v any) string {
	switch v.(type) {
	case nil:
		return "Null"
	case string:
		return "String"
	case bool:
		return "Boolean"
	case int32:
		return "Int32"
	case int64:
		return "Int64"
	case float64:
		return "Double"
	case bson.DateTime, time.Time:
		return "Date"
	case bson.ObjectID:
		return "ObjectId"
	case bson.A:
		return "Array"
	case bson.D, bson.M:
		return "Object"
	case bson.Decimal128:
		return "Decimal128"
	case bson.Binary:
		return "Binary"
	case bson.Regex:
		return "Regex"
	case bson.Timestamp:
		return "Timestamp"
	default:
		return "Unknown"
	}
}

// mongoDocTable builds a top-level field union across result documents in
// first-appearance order. _id is moved to the front when present.
type mongoDocTable struct {
	cols      []string
	types     []string
	pos       map[string]int
	rows      [][]any
	bytes     int
	truncated bool
}

func newMongoDocTable() *mongoDocTable {
	return &mongoDocTable{pos: map[string]int{}}
}

func (t *mongoDocTable) add(doc bson.D) bool {
	for _, e := range doc {
		if _, ok := t.pos[e.Key]; ok {
			continue
		}
		if len(t.cols) >= mongoMaxColumns {
			t.truncated = true
			continue
		}
		t.pos[e.Key] = len(t.cols)
		t.cols = append(t.cols, e.Key)
		t.types = append(t.types, mongoColumnType(e.Value))
	}
	row := make([]any, len(t.cols))
	rowBytes := 16 * len(row)
	for _, e := range doc {
		i, ok := t.pos[e.Key]
		if !ok {
			continue
		}
		cell, trimmed := mongoCellValue(e.Value)
		if trimmed {
			t.truncated = true
		}
		if t.types[i] == "Null" && e.Value != nil {
			t.types[i] = mongoColumnType(e.Value)
		}
		row[i] = cell
		if s, ok := cell.(string); ok {
			rowBytes += len(s)
		}
	}
	if len(t.rows) > 0 && t.bytes+rowBytes > mongoMaxRowBytes {
		t.truncated = true
		return false
	}
	t.bytes += rowBytes
	t.rows = append(t.rows, row)
	return true
}

func (t *mongoDocTable) result(limit int) result {
	order := make([]int, 0, len(t.cols))
	idIndex := -1
	if i, ok := t.pos["_id"]; ok {
		idIndex = i
		order = append(order, i)
	}
	for i := range t.cols {
		if i != idIndex {
			order = append(order, i)
		}
	}
	cols := make([]field, 0, len(order))
	for _, i := range order {
		cols = append(cols, field{Name: t.cols[i], Type: t.types[i]})
	}
	rows := t.rows
	truncated := t.truncated
	if len(rows) > limit {
		rows = rows[:limit]
		truncated = true
	}
	out := result{Columns: cols, Rows: [][]any{}}
	for _, row := range rows {
		aligned := make([]any, len(order))
		for k, i := range order {
			if i < len(row) {
				aligned[k] = row[i]
			}
		}
		if !out.add(aligned, limit) {
			break
		}
	}
	out.Truncated = out.Truncated || truncated
	return out
}

// mongoFixedResult builds a table with a fixed column set, applying row limit
// and the shared byte cap from result.add.
func mongoFixedResult(cols []field, rows [][]any, limit int, truncated bool) result {
	out := result{Columns: cols, Rows: [][]any{}}
	if len(rows) > limit {
		rows = rows[:limit]
		truncated = true
	}
	for _, row := range rows {
		if !out.add(row, limit) {
			break
		}
	}
	out.Truncated = out.Truncated || truncated
	return out
}
