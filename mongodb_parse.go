package main

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// mongoCommand is the parsed, read-only form of a mongosh-style command.
type mongoCommand struct {
	kind       string
	collection string
	filter     bson.D
	projection bson.D
	sort       bson.D
	skip       int64
	hasSkip    bool
	limit      int64
	hasLimit   bool
	field      string
	pipeline   bson.A
	command    bson.D
	name       string
}

const (
	mongoKindHelp            = "help"
	mongoKindShowDbs         = "showDbs"
	mongoKindShowCollections = "showCollections"
	mongoKindDBName          = "dbName"
	mongoKindDBVersion       = "dbVersion"
	mongoKindDBStats         = "dbStats"
	mongoKindCollectionNames = "getCollectionNames"
	mongoKindCollectionInfos = "getCollectionInfos"
	mongoKindServerStatus    = "serverStatus"
	mongoKindCurrentOp       = "currentOp"
	mongoKindFind            = "find"
	mongoKindFindOne         = "findOne"
	mongoKindCountDocuments  = "countDocuments"
	mongoKindEstimatedCount  = "estimatedDocumentCount"
	mongoKindDistinct        = "distinct"
	mongoKindAggregate       = "aggregate"
	mongoKindGetIndexes      = "getIndexes"
	mongoKindCollStats       = "collStats"
	mongoKindRunCommand      = "runCommand"
)

// Whitelisted db.runCommand() names. Keys are lower-case; the canonical
// server spelling is stored so case-insensitive input still runs.
var mongoRunCommandWhitelist = map[string]string{
	"ping":             "ping",
	"serverstatus":     "serverStatus",
	"buildinfo":        "buildInfo",
	"currentop":        "currentOp",
	"listdatabases":    "listDatabases",
	"listcollections":  "listCollections",
	"collstats":        "collStats",
	"dbstats":          "dbStats",
	"replsetgetstatus": "replSetGetStatus",
	"getparameter":     "getParameter",
	"getlog":           "getLog",
	"hostinfo":         "hostInfo",
	"connectionstatus": "connectionStatus",
	"listindexes":      "listIndexes",
	"getindexes":       "getIndexes",
}

// Dangerous operators/commands that must never reach the server. $out and
// $merge write; $where/$function/$accumulator/$eval execute JavaScript.
var mongoDangerousKeys = map[string]bool{
	"$where":        true,
	"$function":     true,
	"$accumulator":  true,
	"$eval":         true,
	"$out":          true,
	"$merge":        true,
	"$changestream": true,
	"eval":          true,
	"mapreduce":     true,
}

func mongoReadOnlyError(format string, args ...any) error {
	return errors.New("MongoDB 仅支持只读查询，" + fmt.Sprintf(format, args...))
}

// mongoRejectDangerous walks every parsed object/array and rejects server-side
// JavaScript or write stages anywhere (including $lookup/$facet sub-pipelines).
func mongoRejectDangerous(v any) error {
	switch x := v.(type) {
	case bson.D:
		for _, e := range x {
			lower := strings.ToLower(e.Key)
			if mongoDangerousKeys[lower] {
				switch lower {
				case "$changestream":
					return mongoReadOnlyError("不支持 $changeStream 流式监听")
				case "$out", "$merge":
					return mongoReadOnlyError("不允许使用 %s 写入集合", e.Key)
				default:
					return mongoReadOnlyError("不允许使用 %s（服务端 JavaScript 或危险阶段）", e.Key)
				}
			}
			if err := mongoRejectDangerous(e.Value); err != nil {
				return err
			}
		}
	case bson.A:
		for _, item := range x {
			if err := mongoRejectDangerous(item); err != nil {
				return err
			}
		}
	case bson.M:
		for k, val := range x {
			if err := mongoRejectDangerous(bson.D{{Key: k, Value: val}}); err != nil {
				return err
			}
		}
	}
	return nil
}

// validMongoCollectionName validates names used in db.<collection> syntax.
func validMongoCollectionName(name string) error {
	if name == "" {
		return errors.New("集合名不能为空")
	}
	if len(name) > mongoMaxCollectionName {
		return fmt.Errorf("集合名过长（最多 %d 字节）", mongoMaxCollectionName)
	}
	if strings.ContainsRune(name, 0) || strings.ContainsAny(name, "\r\n") {
		return errors.New("集合名包含不允许的字符")
	}
	if strings.HasPrefix(name, "$") {
		return errors.New("集合名不能以 $ 开头")
	}
	if strings.Contains(name, ".") {
		return errors.New("db.<集合> 语法中的集合名不能包含点号，请使用 db.getCollection(\"name\")")
	}
	return nil
}

// mongoQuotedCollectionName validates a name passed to db.getCollection().
// Dots, dashes and spaces are allowed because that helper exists for names
// that cannot be written with dot syntax; NUL, $ prefix and length stay banned.
func mongoQuotedCollectionName(name string) error {
	if name == "" {
		return errors.New("集合名不能为空")
	}
	if len(name) > mongoMaxCollectionName {
		return fmt.Errorf("集合名过长（最多 %d 字节）", mongoMaxCollectionName)
	}
	if strings.ContainsRune(name, 0) || strings.ContainsAny(name, "\r\n") {
		return errors.New("集合名包含不允许的字符")
	}
	if strings.HasPrefix(name, "$") {
		return errors.New("集合名不能以 $ 开头")
	}
	return nil
}

func mongoValidFieldName(name string) error {
	if name == "" {
		return errors.New("字段名不能为空")
	}
	if strings.ContainsRune(name, 0) || strings.ContainsAny(name, "\r\n") {
		return errors.New("字段名包含不允许的字符")
	}
	if len(name) > mongoMaxCollectionName {
		return errors.New("字段名过长")
	}
	return nil
}

type mongoParser struct {
	src string
	pos int
}

func parseMongo(text string) (mongoCommand, error) {
	p := &mongoParser{src: strings.TrimSpace(text)}
	if p.src == "" {
		return mongoCommand{}, errors.New("请输入 MongoDB 命令，或输入 help 查看支持的命令")
	}
	cmd, err := p.parseCommand()
	if err != nil {
		return mongoCommand{}, err
	}
	p.skipSpace()
	if p.peek() == ';' {
		p.pos++
		p.skipSpace()
	}
	if !p.eof() {
		return mongoCommand{}, p.errorf("命令末尾存在无法识别的内容，每次只能执行一条命令")
	}
	return cmd, nil
}

func (p *mongoParser) errorf(format string, args ...any) error {
	return fmt.Errorf("MongoDB 命令格式有误：%s", fmt.Sprintf(format, args...))
}

func (p *mongoParser) eof() bool {
	return p.pos >= len(p.src)
}

func (p *mongoParser) peek() byte {
	if p.eof() {
		return 0
	}
	return p.src[p.pos]
}

func (p *mongoParser) consume(c byte) bool {
	if p.peek() == c {
		p.pos++
		return true
	}
	return false
}

func (p *mongoParser) skipSpace() {
	for p.pos < len(p.src) {
		switch p.src[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func mongoIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func mongoIdentPart(c byte) bool {
	return mongoIdentStart(c) || (c >= '0' && c <= '9')
}

// readName reads an identifier. Dollar signs are only accepted when allowDollar.
func (p *mongoParser) readName(allowDollar bool) string {
	if p.eof() {
		return ""
	}
	c := p.peek()
	if !(mongoIdentStart(c) || (allowDollar && c == '$')) {
		return ""
	}
	start := p.pos
	p.pos++
	for !p.eof() {
		c = p.peek()
		if mongoIdentPart(c) || (allowDollar && c == '$') {
			p.pos++
			continue
		}
		break
	}
	return p.src[start:p.pos]
}

// keywordFold consumes a case-insensitive keyword at a word boundary.
func (p *mongoParser) keywordFold(word string) bool {
	if p.pos+len(word) > len(p.src) {
		return false
	}
	if !strings.EqualFold(p.src[p.pos:p.pos+len(word)], word) {
		return false
	}
	end := p.pos + len(word)
	if end < len(p.src) && (mongoIdentPart(p.src[end]) || p.src[end] == '$') {
		return false
	}
	p.pos = end
	return true
}

func (p *mongoParser) parseCommand() (mongoCommand, error) {
	p.skipSpace()
	if p.keywordFold("help") {
		return mongoCommand{kind: mongoKindHelp}, nil
	}
	if p.keywordFold("show") {
		p.skipSpace()
		word := strings.ToLower(p.readName(false))
		switch word {
		case "dbs", "databases":
			return mongoCommand{kind: mongoKindShowDbs}, nil
		case "collections", "tables":
			return mongoCommand{kind: mongoKindShowCollections}, nil
		}
		if word == "" {
			return mongoCommand{}, p.errorf("show 后需要指定 dbs、databases、collections 或 tables")
		}
		return mongoCommand{}, p.errorf("show 仅支持 dbs / databases / collections / tables")
	}
	if p.keywordFold("db") {
		return p.parseDB()
	}
	if p.keywordFold("use") {
		return mongoCommand{}, errors.New("MongoDB 连接固定使用配置的数据库，不支持 use 切换数据库")
	}
	return mongoCommand{}, p.errorf("不支持的 MongoDB 命令，请输入 help 查看支持的命令")
}

func (p *mongoParser) parseDB() (mongoCommand, error) {
	p.skipSpace()
	if p.eof() {
		return mongoCommand{kind: mongoKindDBName}, nil
	}
	if !p.consume('.') {
		return mongoCommand{}, p.errorf("db 后应为 . 或直接结束")
	}
	p.skipSpace()
	name := p.readName(false)
	if name == "" {
		return mongoCommand{}, p.errorf("db. 后需要方法名或集合名")
	}
	p.skipSpace()
	switch p.peek() {
	case '(':
		return p.parseDBMethod(name)
	case '.':
		if err := validMongoCollectionName(name); err != nil {
			return mongoCommand{}, err
		}
		p.pos++
		p.skipSpace()
		method := p.readName(false)
		if method == "" {
			return mongoCommand{}, p.errorf("集合 %s 后需要只读方法名，例如 find / aggregate", name)
		}
		p.skipSpace()
		if p.peek() != '(' {
			return mongoCommand{}, p.errorf("集合方法 %s 缺少括号", method)
		}
		return p.parseCollectionMethod(name, method)
	}
	if p.eof() {
		return mongoCommand{}, p.errorf("请指定 db 或 db.<集合>.<只读方法>()")
	}
	return mongoCommand{}, p.errorf("无法解析 db.%s 后的内容", name)
}

func (p *mongoParser) noArgs(name string) error {
	args, err := p.parseCallArgs()
	if err != nil {
		return err
	}
	if len(args) != 0 {
		return p.errorf("%s() 不支持参数", name)
	}
	return nil
}

func (p *mongoParser) parseDBMethod(name string) (mongoCommand, error) {
	switch name {
	case "getName":
		if err := p.noArgs("db.getName"); err != nil {
			return mongoCommand{}, err
		}
		return mongoCommand{kind: mongoKindDBName}, nil
	case "version":
		if err := p.noArgs("db.version"); err != nil {
			return mongoCommand{}, err
		}
		return mongoCommand{kind: mongoKindDBVersion}, nil
	case "stats":
		if err := p.noArgs("db.stats"); err != nil {
			return mongoCommand{}, err
		}
		return mongoCommand{kind: mongoKindDBStats}, nil
	case "getCollectionNames":
		if err := p.noArgs("db.getCollectionNames"); err != nil {
			return mongoCommand{}, err
		}
		return mongoCommand{kind: mongoKindCollectionNames}, nil
	case "getCollectionInfos":
		if err := p.noArgs("db.getCollectionInfos"); err != nil {
			return mongoCommand{}, err
		}
		return mongoCommand{kind: mongoKindCollectionInfos}, nil
	case "serverStatus":
		if err := p.noArgs("db.serverStatus"); err != nil {
			return mongoCommand{}, err
		}
		return mongoCommand{kind: mongoKindServerStatus}, nil
	case "currentOp":
		return p.parseCurrentOp()
	case "getCollection":
		return p.parseGetCollection()
	case "runCommand":
		return p.parseRunCommand()
	case "eval", "mapReduce":
		return mongoCommand{}, mongoReadOnlyError("不允许执行 db.%s()（服务端 JavaScript）", name)
	}
	return mongoCommand{}, mongoReadOnlyError("不支持 db.%s()", name)
}

func (p *mongoParser) parseCurrentOp() (mongoCommand, error) {
	args, err := p.parseCallArgs()
	if err != nil {
		return mongoCommand{}, err
	}
	cmd := bson.D{{Key: "currentOp", Value: 1}}
	switch len(args) {
	case 0:
	case 1:
		extra, ok := mongoAsDoc(args[0])
		if !ok {
			return mongoCommand{}, p.errorf("db.currentOp() 仅支持传入一个查询对象，例如 db.currentOp({active: true})")
		}
		if err := mongoRejectDangerous(extra); err != nil {
			return mongoCommand{}, err
		}
		for _, e := range extra {
			if e.Key == "currentOp" {
				continue
			}
			cmd = append(cmd, e)
		}
	default:
		return mongoCommand{}, p.errorf("db.currentOp() 最多接受一个对象参数")
	}
	return mongoCommand{kind: mongoKindCurrentOp, command: cmd}, nil
}

func (p *mongoParser) parseGetCollection() (mongoCommand, error) {
	args, err := p.parseCallArgs()
	if err != nil {
		return mongoCommand{}, err
	}
	if len(args) != 1 {
		return mongoCommand{}, p.errorf("db.getCollection() 需要一个集合名字符串参数")
	}
	name, ok := args[0].(string)
	if !ok {
		return mongoCommand{}, p.errorf("db.getCollection() 的参数必须是字符串")
	}
	if err := mongoQuotedCollectionName(name); err != nil {
		return mongoCommand{}, err
	}
	p.skipSpace()
	if !p.consume('.') {
		return mongoCommand{}, p.errorf("db.getCollection(%q) 后需要调用只读方法，例如 .find()", mongoSafeText(name, 60))
	}
	p.skipSpace()
	method := p.readName(false)
	if method == "" {
		return mongoCommand{}, p.errorf("db.getCollection(%q) 后需要只读方法名", mongoSafeText(name, 60))
	}
	p.skipSpace()
	if p.peek() != '(' {
		return mongoCommand{}, p.errorf("集合方法 %s 缺少括号", method)
	}
	return p.parseCollectionMethod(name, method)
}

func (p *mongoParser) parseRunCommand() (mongoCommand, error) {
	args, err := p.parseCallArgs()
	if err != nil {
		return mongoCommand{}, err
	}
	if len(args) != 1 {
		return mongoCommand{}, p.errorf("db.runCommand() 需要一个对象参数，例如 db.runCommand({ping: 1})")
	}
	doc, ok := mongoAsDoc(args[0])
	if !ok || len(doc) == 0 {
		return mongoCommand{}, p.errorf("db.runCommand() 需要一个非空对象参数，例如 db.runCommand({ping: 1})")
	}
	if err := mongoRejectDangerous(doc); err != nil {
		return mongoCommand{}, err
	}
	first := doc[0].Key
	canonical, allowed := mongoRunCommandWhitelist[strings.ToLower(first)]
	if !allowed {
		return mongoCommand{}, mongoReadOnlyError("不允许 db.runCommand({%s: ...})；仅开放 ping、serverStatus、buildInfo、currentOp、listDatabases、listCollections、collStats、dbStats、replSetGetStatus、getParameter、getLog、hostInfo、connectionStatus、listIndexes、getIndexes", mongoSafeText(first, 40))
	}
	// getIndexes is a shell helper rather than a server command; translate it
	// to the equivalent listIndexes cursor command.
	if canonical == "getIndexes" {
		canonical = "listIndexes"
	}
	command := make(bson.D, 0, len(doc))
	command = append(command, bson.E{Key: canonical, Value: doc[0].Value})
	command = append(command, doc[1:]...)
	return mongoCommand{kind: mongoKindRunCommand, name: canonical, command: command}, nil
}

func (p *mongoParser) parseCollectionMethod(collection, method string) (mongoCommand, error) {
	cmd := mongoCommand{collection: collection}
	switch method {
	case "find":
		args, err := p.parseCallArgs()
		if err != nil {
			return mongoCommand{}, err
		}
		filter, projection, err := p.filterProjection(args, "find")
		if err != nil {
			return mongoCommand{}, err
		}
		cmd.kind = mongoKindFind
		cmd.filter = filter
		cmd.projection = projection
		for {
			p.skipSpace()
			if p.peek() != '.' {
				break
			}
			p.pos++
			p.skipSpace()
			sub := p.readName(false)
			if sub == "" {
				return mongoCommand{}, p.errorf("find() 后的链式方法名无效")
			}
			p.skipSpace()
			if p.peek() != '(' {
				return mongoCommand{}, p.errorf("链式方法 %s 缺少括号", sub)
			}
			switch sub {
			case "sort":
				sargs, err := p.parseCallArgs()
				if err != nil {
					return mongoCommand{}, err
				}
				if len(sargs) != 1 {
					return mongoCommand{}, p.errorf("sort() 需要一个排序对象参数")
				}
				spec, ok := mongoAsDoc(sargs[0])
				if !ok {
					return mongoCommand{}, p.errorf("sort() 的参数必须是对象，例如 {createdAt: -1}")
				}
				if err := mongoRejectDangerous(spec); err != nil {
					return mongoCommand{}, err
				}
				cmd.sort = spec
			case "skip":
				sargs, err := p.parseCallArgs()
				if err != nil {
					return mongoCommand{}, err
				}
				if len(sargs) != 1 {
					return mongoCommand{}, p.errorf("skip() 需要一个非负整数参数")
				}
				n, ok := mongoNonNegInt(sargs[0])
				if !ok || n > 1e12 {
					return mongoCommand{}, p.errorf("skip() 需要一个 0–1e12 的整数")
				}
				cmd.skip = n
				cmd.hasSkip = true
			case "limit":
				sargs, err := p.parseCallArgs()
				if err != nil {
					return mongoCommand{}, err
				}
				if len(sargs) != 1 {
					return mongoCommand{}, p.errorf("limit() 需要一个非负整数参数")
				}
				n, ok := mongoNonNegInt(sargs[0])
				if !ok || n > 1e12 {
					return mongoCommand{}, p.errorf("limit() 需要一个 0–1e12 的整数")
				}
				if n == 0 {
					cmd.hasLimit = false
					cmd.limit = 0
				} else {
					cmd.limit = n
					cmd.hasLimit = true
				}
			default:
				return mongoCommand{}, p.errorf("find() 不支持链式方法 %s()", sub)
			}
		}
		return cmd, nil
	case "findOne":
		args, err := p.parseCallArgs()
		if err != nil {
			return mongoCommand{}, err
		}
		filter, projection, err := p.filterProjection(args, "findOne")
		if err != nil {
			return mongoCommand{}, err
		}
		cmd.kind = mongoKindFindOne
		cmd.filter = filter
		cmd.projection = projection
		return cmd, nil
	case "countDocuments", "count":
		args, err := p.parseCallArgs()
		if err != nil {
			return mongoCommand{}, err
		}
		filter, err := p.optionalFilter(args, method)
		if err != nil {
			return mongoCommand{}, err
		}
		cmd.kind = mongoKindCountDocuments
		cmd.filter = filter
		return cmd, nil
	case "estimatedDocumentCount":
		if err := p.noArgs("estimatedDocumentCount"); err != nil {
			return mongoCommand{}, err
		}
		cmd.kind = mongoKindEstimatedCount
		return cmd, nil
	case "distinct":
		args, err := p.parseCallArgs()
		if err != nil {
			return mongoCommand{}, err
		}
		if len(args) < 1 || len(args) > 2 {
			return mongoCommand{}, p.errorf("distinct() 需要字段名，可选过滤对象")
		}
		fieldName, ok := args[0].(string)
		if !ok {
			return mongoCommand{}, p.errorf("distinct() 的第一个参数必须是字段名字符串")
		}
		if err := mongoValidFieldName(fieldName); err != nil {
			return mongoCommand{}, err
		}
		var filter bson.D
		if len(args) == 2 {
			filter, ok = mongoAsDoc(args[1])
			if !ok {
				return mongoCommand{}, p.errorf("distinct() 的过滤条件必须是对象")
			}
			if err := mongoRejectDangerous(filter); err != nil {
				return mongoCommand{}, err
			}
		}
		cmd.kind = mongoKindDistinct
		cmd.field = fieldName
		cmd.filter = filter
		return cmd, nil
	case "aggregate":
		args, err := p.parseCallArgs()
		if err != nil {
			return mongoCommand{}, err
		}
		if len(args) != 1 {
			return mongoCommand{}, p.errorf("aggregate() 需要一个数组形式的聚合管道参数")
		}
		pipeline, ok := args[0].(bson.A)
		if !ok {
			return mongoCommand{}, p.errorf("aggregate() 的参数必须是数组，例如 aggregate([{$match: {...}}])")
		}
		for i, stage := range pipeline {
			doc, ok := mongoAsDoc(stage)
			if !ok || len(doc) != 1 || !strings.HasPrefix(doc[0].Key, "$") {
				return mongoCommand{}, p.errorf("聚合管道第 %d 个阶段必须是只包含一个 $ 阶段的对象", i+1)
			}
		}
		if err := mongoRejectDangerous(pipeline); err != nil {
			return mongoCommand{}, err
		}
		cmd.kind = mongoKindAggregate
		cmd.pipeline = pipeline
		return cmd, nil
	case "getIndexes":
		if err := p.noArgs("getIndexes"); err != nil {
			return mongoCommand{}, err
		}
		cmd.kind = mongoKindGetIndexes
		return cmd, nil
	case "stats":
		if err := p.noArgs("stats"); err != nil {
			return mongoCommand{}, err
		}
		cmd.kind = mongoKindCollStats
		return cmd, nil
	case "mapReduce", "eval":
		return mongoCommand{}, mongoReadOnlyError("不允许执行 %s()（服务端 JavaScript）", method)
	}
	return mongoCommand{}, mongoReadOnlyError("不支持 db.%s.%s()", collection, method)
}

func (p *mongoParser) filterProjection(args []any, method string) (bson.D, bson.D, error) {
	if len(args) > 2 {
		return nil, nil, p.errorf("%s() 最多接受过滤条件和投影两个对象参数", method)
	}
	var filter, projection bson.D
	if len(args) >= 1 {
		doc, ok := mongoAsDoc(args[0])
		if !ok {
			return nil, nil, p.errorf("%s() 的过滤条件必须是对象，例如 {}", method)
		}
		if err := mongoRejectDangerous(doc); err != nil {
			return nil, nil, err
		}
		filter = doc
	}
	if len(args) == 2 {
		doc, ok := mongoAsDoc(args[1])
		if !ok {
			return nil, nil, p.errorf("%s() 的投影必须是对象，例如 {name: 1}", method)
		}
		if err := mongoRejectDangerous(doc); err != nil {
			return nil, nil, err
		}
		projection = doc
	}
	return filter, projection, nil
}

func (p *mongoParser) optionalFilter(args []any, method string) (bson.D, error) {
	if len(args) > 1 {
		return nil, p.errorf("%s() 最多接受一个过滤对象参数", method)
	}
	if len(args) == 0 {
		return nil, nil
	}
	doc, ok := mongoAsDoc(args[0])
	if !ok {
		return nil, p.errorf("%s() 的过滤条件必须是对象", method)
	}
	if err := mongoRejectDangerous(doc); err != nil {
		return nil, err
	}
	return doc, nil
}

func mongoNonNegInt(v any) (int64, bool) {
	switch x := v.(type) {
	case int32:
		return int64(x), x >= 0
	case int64:
		return x, x >= 0
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || x != math.Trunc(x) || x < 0 || x > 1<<53 {
			return 0, false
		}
		return int64(x), true
	}
	return 0, false
}

// parseCallArgs parses a parenthesised, comma-separated argument list. The
// caller must have verified that the current byte is '('.
func (p *mongoParser) parseCallArgs() ([]any, error) {
	p.skipSpace()
	if !p.consume('(') {
		return nil, p.errorf("缺少左括号")
	}
	var args []any
	p.skipSpace()
	if p.consume(')') {
		return args, nil
	}
	for {
		p.skipSpace()
		v, err := p.parseValue(0)
		if err != nil {
			return nil, err
		}
		args = append(args, v)
		p.skipSpace()
		if p.consume(')') {
			break
		}
		if !p.consume(',') {
			return nil, p.errorf("参数之间缺少逗号或右括号")
		}
		p.skipSpace()
		if p.consume(')') {
			break // trailing comma
		}
	}
	return args, nil
}

func (p *mongoParser) parseValue(depth int) (any, error) {
	if depth > 64 {
		return nil, p.errorf("表达式嵌套层级过深")
	}
	p.skipSpace()
	c := p.peek()
	switch {
	case c == '{':
		return p.parseObject(depth)
	case c == '[':
		return p.parseArray(depth)
	case c == '"' || c == '\'':
		return p.parseString()
	case c == '/':
		return p.parseRegex()
	case c == '-' || c == '+':
		negative := c == '-'
		p.pos++
		p.skipSpace()
		v, err := p.parseNumber(negative)
		if err != nil {
			return nil, err
		}
		return v, nil
	case c >= '0' && c <= '9':
		return p.parseNumber(false)
	case c == '.' && p.pos+1 < len(p.src) && p.src[p.pos+1] >= '0' && p.src[p.pos+1] <= '9':
		return p.parseNumber(false)
	case mongoIdentStart(c):
		return p.parseIdentValue(depth)
	}
	return nil, p.errorf("无法解析的值（第 %d 个字符）", p.pos+1)
}

func (p *mongoParser) parseIdentValue(depth int) (any, error) {
	word := p.readName(false)
	switch word {
	case "true":
		return true, nil
	case "false":
		return false, nil
	case "null":
		return nil, nil
	case "undefined":
		return nil, p.errorf("不支持 undefined，请使用 null")
	case "new":
		p.skipSpace()
		ctor := p.readName(false)
		if ctor == "" {
			return nil, p.errorf("new 后需要构造器名，例如 new Date(\"...\")")
		}
		p.skipSpace()
		if p.peek() != '(' {
			return nil, p.errorf("new %s 缺少括号", ctor)
		}
		args, err := p.parseCallArgs()
		if err != nil {
			return nil, err
		}
		return mongoConstructor(ctor, args)
	}
	p.skipSpace()
	if p.peek() == '(' {
		args, err := p.parseCallArgs()
		if err != nil {
			return nil, err
		}
		return mongoBuiltin(word, args)
	}
	return nil, p.errorf("无法识别的值 %s；仅支持字面量、ObjectId/ISODate/Date/NumberLong/NumberInt/NumberDecimal/RegExp", word)
}

func (p *mongoParser) parseObject(depth int) (bson.D, error) {
	p.pos++ // '{'
	out := bson.D{}
	p.skipSpace()
	if p.consume('}') {
		return out, nil
	}
	for {
		p.skipSpace()
		var key string
		var err error
		if c := p.peek(); c == '"' || c == '\'' {
			key, err = p.parseString()
			if err != nil {
				return nil, err
			}
		} else {
			key = p.readName(true)
			if key == "" {
				return nil, p.errorf("对象键名无效（第 %d 个字符）", p.pos+1)
			}
		}
		if key == "" || strings.ContainsRune(key, 0) || strings.ContainsAny(key, "\r\n") {
			return nil, p.errorf("对象键名不能为空或包含控制字符")
		}
		p.skipSpace()
		if !p.consume(':') {
			return nil, p.errorf("键 %s 后缺少冒号", mongoSafeText(key, 40))
		}
		p.skipSpace()
		v, err := p.parseValue(depth + 1)
		if err != nil {
			return nil, err
		}
		// JavaScript object literals keep the last value for duplicate keys
		// and the first insertion position; mirror that to avoid duplicate
		// BSON keys being sent to the server.
		replaced := false
		for i := range out {
			if out[i].Key == key {
				out[i].Value = v
				replaced = true
				break
			}
		}
		if !replaced {
			out = append(out, bson.E{Key: key, Value: v})
		}
		p.skipSpace()
		if p.consume('}') {
			break
		}
		if !p.consume(',') {
			return nil, p.errorf("对象成员之间缺少逗号或右花括号")
		}
		p.skipSpace()
		if p.consume('}') {
			break // trailing comma
		}
	}
	return out, nil
}

func (p *mongoParser) parseArray(depth int) (bson.A, error) {
	p.pos++ // '['
	out := bson.A{}
	p.skipSpace()
	if p.consume(']') {
		return out, nil
	}
	for {
		p.skipSpace()
		v, err := p.parseValue(depth + 1)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
		p.skipSpace()
		if p.consume(']') {
			break
		}
		if !p.consume(',') {
			return nil, p.errorf("数组元素之间缺少逗号或右方括号")
		}
		p.skipSpace()
		if p.consume(']') {
			break // trailing comma
		}
	}
	return out, nil
}

func (p *mongoParser) parseString() (string, error) {
	quote := p.peek()
	p.pos++
	var b strings.Builder
	for {
		if p.eof() {
			return "", p.errorf("字符串缺少结束引号")
		}
		c := p.src[p.pos]
		p.pos++
		if c == '\\' {
			if p.eof() {
				return "", p.errorf("字符串转义不完整")
			}
			e := p.src[p.pos]
			p.pos++
			switch e {
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			case 'b':
				b.WriteByte('\b')
			case 'f':
				b.WriteByte('\f')
			case 'v':
				b.WriteByte('\v')
			case '0':
				b.WriteByte(0)
			case '\\', '"', '\'', '/':
				b.WriteByte(e)
			case 'u':
				r, err := p.readHexRune(4)
				if err != nil {
					return "", err
				}
				if utf16.IsSurrogate(r) {
					if p.pos+1 >= len(p.src) || p.src[p.pos] != '\\' || p.src[p.pos+1] != 'u' {
						return "", p.errorf("字符串包含不完整的 Unicode 代理对")
					}
					p.pos += 2
					low, err := p.readHexRune(4)
					if err != nil {
						return "", err
					}
					combined := utf16.DecodeRune(r, low)
					if combined == utf8.RuneError {
						return "", p.errorf("字符串包含无效的 Unicode 代理对")
					}
					b.WriteRune(combined)
				} else {
					b.WriteRune(r)
				}
			case 'x':
				n, err := p.readHex(2)
				if err != nil {
					return "", err
				}
				b.WriteRune(rune(n))
			default:
				return "", p.errorf("不支持的字符串转义 \\%c", e)
			}
			continue
		}
		if c == quote {
			s := b.String()
			if !utf8.ValidString(s) {
				return "", p.errorf("字符串包含无效的 UTF-8 字节")
			}
			return s, nil
		}
		if c == '\n' || c == '\r' {
			return "", p.errorf("字符串不能跨行，请使用 \\n 转义")
		}
		if c < 0x20 {
			return "", p.errorf("字符串包含未转义的控制字符")
		}
		b.WriteByte(c)
	}
}

func (p *mongoParser) readHex(n int) (uint32, error) {
	if p.pos+n > len(p.src) {
		return 0, p.errorf("十六进制转义不完整")
	}
	text := p.src[p.pos : p.pos+n]
	value, err := strconv.ParseUint(text, 16, 32)
	if err != nil {
		return 0, p.errorf("十六进制转义无效：%s", mongoSafeText(text, 16))
	}
	p.pos += n
	return uint32(value), nil
}

func (p *mongoParser) readHexRune(n int) (rune, error) {
	value, err := p.readHex(n)
	if err != nil {
		return 0, err
	}
	return rune(value), nil
}

func (p *mongoParser) parseNumber(negative bool) (any, error) {
	start := p.pos
	if p.peek() == '0' && p.pos+1 < len(p.src) && (p.src[p.pos+1] == 'x' || p.src[p.pos+1] == 'X') {
		p.pos += 2
		hexStart := p.pos
		for !p.eof() {
			c := p.peek()
			if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') {
				p.pos++
				continue
			}
			break
		}
		if p.pos == hexStart {
			return nil, p.errorf("十六进制数字无效")
		}
		value, err := strconv.ParseUint(p.src[hexStart:p.pos], 16, 64)
		if err != nil || value > math.MaxInt64 {
			return nil, p.errorf("整数字面量超出范围")
		}
		n := int64(value)
		if negative {
			n = -n
		}
		if n >= math.MinInt32 && n <= math.MaxInt32 {
			return int32(n), nil
		}
		return n, nil
	}
	hasDigit := false
	for !p.eof() && p.peek() >= '0' && p.peek() <= '9' {
		p.pos++
		hasDigit = true
	}
	isFloat := false
	if p.peek() == '.' {
		p.pos++
		isFloat = true
		for !p.eof() && p.peek() >= '0' && p.peek() <= '9' {
			p.pos++
			hasDigit = true
		}
	}
	if p.peek() == 'e' || p.peek() == 'E' {
		isFloat = true
		p.pos++
		if p.peek() == '+' || p.peek() == '-' {
			p.pos++
		}
		expStart := p.pos
		for !p.eof() && p.peek() >= '0' && p.peek() <= '9' {
			p.pos++
		}
		if p.pos == expStart {
			return nil, p.errorf("指数部分缺少数字")
		}
	}
	if !hasDigit {
		return nil, p.errorf("数字字面量无效")
	}
	text := p.src[start:p.pos]
	if negative {
		text = "-" + text
	}
	if !isFloat {
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return nil, p.errorf("整数字面量超出 64 位范围，请使用字符串或 NumberLong")
		}
		if n >= math.MinInt32 && n <= math.MaxInt32 {
			return int32(n), nil
		}
		return n, nil
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
		return nil, p.errorf("浮点数字面量无效")
	}
	return f, nil
}

func (p *mongoParser) parseRegex() (any, error) {
	p.pos++ // '/'
	var b strings.Builder
	inClass := false
	for {
		if p.eof() {
			return nil, p.errorf("正则表达式缺少结束的 /")
		}
		c := p.src[p.pos]
		p.pos++
		if c == '\\' {
			if p.eof() {
				return nil, p.errorf("正则表达式转义不完整")
			}
			b.WriteByte(c)
			b.WriteByte(p.src[p.pos])
			p.pos++
			continue
		}
		if c == '\n' || c == '\r' {
			return nil, p.errorf("正则表达式不能跨行")
		}
		if c == '[' {
			inClass = true
		} else if c == ']' {
			inClass = false
		}
		if c == '/' && !inClass {
			break
		}
		b.WriteByte(c)
	}
	flagStart := p.pos
	for !p.eof() {
		c := p.peek()
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
			p.pos++
			continue
		}
		break
	}
	flags := p.src[flagStart:p.pos]
	for _, f := range flags {
		if !strings.ContainsRune("imsx", f) {
			return nil, p.errorf("正则表达式标志仅支持 i、m、s、x")
		}
	}
	return bson.Regex{Pattern: b.String(), Options: flags}, nil
}

func mongoBuiltin(name string, args []any) (any, error) {
	switch name {
	case "ObjectId":
		if len(args) != 1 {
			return nil, errors.New("MongoDB 命令格式有误：ObjectId() 需要一个 24 位十六进制字符串")
		}
		text, ok := args[0].(string)
		if !ok || len(text) != 24 {
			return nil, errors.New("MongoDB 命令格式有误：ObjectId() 需要一个 24 位十六进制字符串")
		}
		oid, err := bson.ObjectIDFromHex(text)
		if err != nil {
			return nil, errors.New("MongoDB 命令格式有误：ObjectId() 的十六进制字符串无效")
		}
		return oid, nil
	case "ISODate", "Date":
		if len(args) != 1 {
			return nil, errors.New("MongoDB 命令格式有误：ISODate() 需要一个日期字符串或毫秒数")
		}
		return mongoDateArg(args[0], name)
	case "NumberLong":
		if len(args) != 1 {
			return nil, errors.New("MongoDB 命令格式有误：NumberLong() 需要一个整数或字符串")
		}
		switch v := args[0].(type) {
		case string:
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return nil, errors.New("MongoDB 命令格式有误：NumberLong() 的字符串不是有效的 64 位整数")
			}
			return n, nil
		case int32:
			return int64(v), nil
		case int64:
			return v, nil
		case float64:
			if v == math.Trunc(v) && v >= math.MinInt64 && v <= math.MaxInt64 {
				return int64(v), nil
			}
		}
		return nil, errors.New("MongoDB 命令格式有误：NumberLong() 需要 64 位整数")
	case "NumberInt":
		if len(args) != 1 {
			return nil, errors.New("MongoDB 命令格式有误：NumberInt() 需要一个整数或字符串")
		}
		switch v := args[0].(type) {
		case string:
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 32)
			if err != nil {
				return nil, errors.New("MongoDB 命令格式有误：NumberInt() 的字符串不是有效的 32 位整数")
			}
			return int32(n), nil
		case int32:
			return v, nil
		case int64:
			if v >= math.MinInt32 && v <= math.MaxInt32 {
				return int32(v), nil
			}
		case float64:
			if v == math.Trunc(v) && v >= math.MinInt32 && v <= math.MaxInt32 {
				return int32(v), nil
			}
		}
		return nil, errors.New("MongoDB 命令格式有误：NumberInt() 需要 32 位整数")
	case "NumberDecimal":
		if len(args) != 1 {
			return nil, errors.New("MongoDB 命令格式有误：NumberDecimal() 需要一个十进制字符串或数字")
		}
		var text string
		switch v := args[0].(type) {
		case string:
			text = strings.TrimSpace(v)
		case int32:
			text = strconv.FormatInt(int64(v), 10)
		case int64:
			text = strconv.FormatInt(v, 10)
		case float64:
			text = strconv.FormatFloat(v, 'f', -1, 64)
		default:
			return nil, errors.New("MongoDB 命令格式有误：NumberDecimal() 参数无效")
		}
		d, err := bson.ParseDecimal128(text)
		if err != nil {
			return nil, errors.New("MongoDB 命令格式有误：NumberDecimal() 的十进制数无效")
		}
		return d, nil
	case "RegExp":
		if len(args) < 1 || len(args) > 2 {
			return nil, errors.New("MongoDB 命令格式有误：RegExp() 需要模式和可选的标志字符串")
		}
		pattern, ok := args[0].(string)
		if !ok {
			return nil, errors.New("MongoDB 命令格式有误：RegExp() 的模式必须是字符串")
		}
		flags := ""
		if len(args) == 2 {
			flags, ok = args[1].(string)
			if !ok {
				return nil, errors.New("MongoDB 命令格式有误：RegExp() 的标志必须是字符串")
			}
			for _, f := range flags {
				if !strings.ContainsRune("imsx", f) {
					return nil, errors.New("MongoDB 命令格式有误：正则表达式标志仅支持 i、m、s、x、u")
				}
			}
		}
		return bson.Regex{Pattern: pattern, Options: flags}, nil
	}
	return nil, fmt.Errorf("MongoDB 命令格式有误：不支持函数调用 %s()，仅支持 ObjectId/ISODate/Date/NumberLong/NumberInt/NumberDecimal/RegExp", mongoSafeText(name, 40))
}

func mongoConstructor(name string, args []any) (any, error) {
	switch name {
	case "Date":
		if len(args) == 0 {
			return bson.NewDateTimeFromTime(time.Now().UTC()), nil
		}
		if len(args) != 1 {
			return nil, errors.New("MongoDB 命令格式有误：new Date() 最多接受一个日期字符串或毫秒数")
		}
		return mongoDateArg(args[0], "Date")
	case "RegExp":
		return mongoBuiltin("RegExp", args)
	}
	return nil, fmt.Errorf("MongoDB 命令格式有误：不支持构造函数 new %s()", mongoSafeText(name, 40))
}

func mongoDateArg(v any, label string) (any, error) {
	switch x := v.(type) {
	case string:
		t, ok := mongoParseDate(strings.TrimSpace(x))
		if !ok {
			return nil, fmt.Errorf("MongoDB 命令格式有误：%s() 的日期格式无效，请使用 RFC3339 或 2006-01-02T15:04:05Z", label)
		}
		return bson.NewDateTimeFromTime(t.UTC()), nil
	case int32:
		return bson.NewDateTimeFromTime(time.UnixMilli(int64(x)).UTC()), nil
	case int64:
		return bson.NewDateTimeFromTime(time.UnixMilli(x).UTC()), nil
	case float64:
		if x != math.Trunc(x) || math.IsInf(x, 0) || math.IsNaN(x) {
			return nil, fmt.Errorf("MongoDB 命令格式有误：%s() 的毫秒数必须是整数", label)
		}
		return bson.NewDateTimeFromTime(time.UnixMilli(int64(x)).UTC()), nil
	}
	return nil, fmt.Errorf("MongoDB 命令格式有误：%s() 需要一个日期字符串或毫秒数", label)
}

func mongoParseDate(text string) (time.Time, bool) {
	if text == "" {
		return time.Time{}, false
	}
	layouts := []string{
		time.RFC3339Nano,
		"2006-01-02T15:04:05.999999999",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, text); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}
