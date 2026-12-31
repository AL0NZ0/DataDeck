package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// The input is a small DML language. Rebuild SQL from catalog identifiers
// and bound values, never execute the string supplied by the browser.
var changeLex = regexp.MustCompile(`^([a-zA-Z_][a-zA-Z0-9_]*|[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|'(?:[^'\\]|'')*'|[(),.=])`)
var changeName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
var invalidChange = errors.New("仅支持单表 INSERT 指定列和单组 VALUES，或带 WHERE 的 UPDATE、DELETE。条件用列名 = 常量，可用 AND 连接")
var changedTarget = errors.New("目标连接、表结构或数据已变化，请重新评估")
var readOnlyChange = errors.New("生产资产和只读连接禁止变更，请选择可写的非生产 SQL 连接或 sync_demo")
var errElasticsearchChange = errors.New("Elasticsearch 不支持变更工单：当前仅支持只读查询与命令控制台")
var errMongoChange = errors.New("MongoDB 不支持变更工单：当前仅支持只读查询与命令控制台")
var errRabbitChange = errors.New("RabbitMQ 不支持变更工单：当前仅支持只读查询与命令控制台")
var errRocketChange = errors.New("RocketMQ 不支持变更工单：当前仅支持只读查询与命令控制台")

const changeLimit = 1000

type changeParser struct {
	kind, tail string
}

func (p *changeParser) take() string {
	p.tail = strings.TrimSpace(p.tail)
	word := changeLex.FindString(p.tail)
	p.tail = p.tail[len(word):]
	return word
}
func (p *changeParser) accept(w string) bool {
	saved := p.tail
	if strings.EqualFold(p.take(), w) {
		return true
	}
	p.tail = saved
	return false
}
func (p *changeParser) name() string {
	word := p.take()
	if !changeName.MatchString(word) {
		return ""
	}
	if p.kind == "postgres" {
		return strings.ToLower(word)
	}
	return word
}
func (p *changeParser) value() (any, bool) {
	w := p.take()
	switch {
	case w == "":
		return nil, false
	case w[0] == '\'':
		return strings.ReplaceAll(w[1:len(w)-1], "''", "'"), true
	case strings.EqualFold(w, "NULL"):
		return nil, true
	case !numberLiteral.MatchString(w):
		return nil, false
	default:
		return w, true
	}
}

type changePlan struct {
	verb                string
	target              selection
	columns, predicates []string
	values, filters     []any
}

func parseChange(kind, text string) (changePlan, error) {
	var c changePlan
	if kind == "elasticsearch" {
		return c, errElasticsearchChange
	}
	if kind == "mongodb" {
		return c, errMongoChange
	}
	if kind == "rabbitmq" {
		return c, errRabbitChange
	}
	if kind == "rocketmq" {
		return c, errRocketChange
	}
	if len(text) > 32768 || strings.ContainsRune(text, 0) || forbiddenSQL.MatchString(text) {
		return c, invalidChange
	}
	stmt, err := trimSQLComments(strings.TrimSpace(text))
	if err != nil {
		return c, invalidChange
	}
	p := changeParser{kind, strings.TrimSuffix(stmt, ";")}
	c.verb = strings.ToUpper(p.take())
	switch c.verb {
	case "INSERT":
		if !p.accept("INTO") {
			return c, invalidChange
		}
	case "UPDATE":
	case "DELETE":
		if !p.accept("FROM") {
			return c, invalidChange
		}
	case "ALTER", "TRUNCATE", "DROP", "CREATE":
		return c, errors.New("已拦截手写 DDL，请使用结构比对或同步建表的预览流程")
	default:
		return c, invalidChange
	}
	c.target.Name = p.name()
	if kind == "postgres" {
		c.target.Namespace = "public"
		if p.accept(".") {
			c.target.Namespace, c.target.Name = c.target.Name, p.name()
		}
		if c.target.Namespace == "" {
			return c, invalidChange
		}
	}
	if c.target.Name == "" {
		return c, invalidChange
	}
	if c.verb == "INSERT" {
		if !p.accept("(") {
			return c, invalidChange
		}
		for {
			col := p.name()
			if col == "" || len(c.columns) >= 128 {
				return c, invalidChange
			}
			c.columns = append(c.columns, col)
			if !p.accept(",") {
				break
			}
		}
		if !p.accept(")") || !p.accept("VALUES") || !p.accept("(") {
			return c, invalidChange
		}
		for i := range c.columns {
			if i > 0 && !p.accept(",") {
				return c, invalidChange
			}
			v, ok := p.value()
			if !ok {
				return c, invalidChange
			}
			c.values = append(c.values, v)
		}
		if !p.accept(")") {
			return c, invalidChange
		}
	} else {
		if c.verb == "UPDATE" {
			if !p.accept("SET") {
				return c, invalidChange
			}
			for {
				col := p.name()
				if col == "" || len(c.columns) >= 128 || !p.accept("=") {
					return c, invalidChange
				}
				v, ok := p.value()
				if !ok {
					return c, invalidChange
				}
				c.columns = append(c.columns, col)
				c.values = append(c.values, v)
				if !p.accept(",") {
					break
				}
			}
		}
		if !p.accept("WHERE") {
			return c, errors.New("高危 SQL 已拦截，UPDATE 和 DELETE 必须有明确的 WHERE 条件")
		}
		for {
			col := p.name()
			if col == "" || len(c.predicates) >= 32 || !p.accept("=") {
				return c, invalidChange
			}
			v, ok := p.value()
			if !ok || v == nil {
				return c, invalidChange
			}
			c.predicates = append(c.predicates, col)
			c.filters = append(c.filters, v)
			if !p.accept("AND") {
				break
			}
		}
	}
	if strings.TrimSpace(p.tail) != "" {
		return c, invalidChange
	}
	return c, nil
}
func (c changePlan) where(kind string, offset int) string {
	if len(c.predicates) == 0 {
		return ""
	}
	var parts []string
	for i, name := range c.predicates {
		parts = append(parts, identifier(kind, name)+" = "+marker(kind, offset+i+1))
	}
	return " WHERE " + strings.Join(parts, " AND ")
}
func (c changePlan) statement(kind string, t table) string {
	var cols, params, sets []string
	for i, name := range c.columns {
		col, m := identifier(kind, name), marker(kind, i+1)
		cols = append(cols, col)
		params = append(params, m)
		sets = append(sets, col+" = "+m)
	}
	ref := qualified(kind, t)
	switch c.verb {
	case "INSERT":
		return "INSERT INTO " + ref + " (" + strings.Join(cols, ", ") + ") VALUES (" + strings.Join(params, ", ") + ")"
	case "UPDATE":
		if kind == "clickhouse" {
			return "ALTER TABLE " + ref + " UPDATE " + strings.Join(sets, ", ") + c.where(kind, len(c.values)) + " SETTINGS mutations_sync = 2"
		}
		return "UPDATE " + ref + " SET " + strings.Join(sets, ", ") + c.where(kind, len(c.values))
	default:
		if kind == "clickhouse" {
			return "ALTER TABLE " + ref + " DELETE" + c.where(kind, 0) + " SETTINGS mutations_sync = 2"
		}
		return "DELETE FROM " + ref + c.where(kind, 0)
	}
}
func (c changePlan) validate(t table) (bool, error) {
	fields := map[string]field{}
	for _, f := range t.Fields {
		fields[f.Name] = f
	}
	keys := map[string]bool{}
	for _, f := range t.Fields {
		if f.Primary {
			keys[f.Name] = true
		}
	}
	hasKey := len(keys) > 0
	for _, names := range [][]string{c.columns, c.predicates} {
		seen := map[string]bool{}
		for _, name := range names {
			if _, ok := fields[name]; !ok || seen[name] {
				return false, errors.New("列名不存在或重复，请核对目标结构")
			}
			seen[name] = true
		}
	}
	for _, name := range c.predicates {
		delete(keys, name)
	}
	if c.verb == "UPDATE" {
		for _, name := range c.columns {
			if fields[name].Primary {
				return false, errors.New("禁止直接修改主键")
			}
		}
	}
	return hasKey && len(keys) == 0, nil
}

type changeRisk struct {
	Verb         string `json:"verb"`
	Table        string `json:"table"`
	Shape        string `json:"shape"`
	Risk         string `json:"risk"`
	Matched      int64  `json:"matched"`
	Rows         int64  `json:"rows"`
	Keyed        bool   `json:"keyed"`
	MatchColumns string `json:"matchColumns,omitempty"`
}
type changeAssessment struct {
	changeRisk
	plan   changePlan
	table  table
	shape  ddlShape
	sum    [32]byte
	digest string
	verify directVerification
}

func directChangeKind(kind string) bool {
	return engineSupports(kind, "direct")
}
func eligibleChange(s *source) bool {
	if !s.supportsDB("change") || s.Info.Environment == "prod" {
		return false
	}
	if s.Info.Demo {
		return s.Info.Kind == "sqlite" && s.Info.SyncOnly && s.writer != nil
	}
	return s.Info.Writable
}

// Restoring a snapshot requires replacing all rows. Even a restrictive
// inbound FK can prevent that, and ON UPDATE CASCADE can modify other tables.
func checkChangeReferences(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, kind string, t table) error {
	var refs bool
	var err error
	switch kind {
	case "mysql":
		err = db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM information_schema.referential_constraints WHERE unique_constraint_schema=DATABASE() AND referenced_table_name=?)", t.Name).Scan(&refs)
	case "postgres":
		err = db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE confrelid=$1::regclass AND contype='f')", qualified(kind, t)).Scan(&refs)
	}
	if refs || err != nil {
		return errors.New("无法排除外键引用，整表回滚可能被阻止")
	}
	return nil
}
func assessChange(ctx context.Context, src *source, text string) (changeAssessment, error) {
	var a changeAssessment
	if elasticsearchKind(src) {
		return a, errElasticsearchChange
	}
	if mongodbKind(src) {
		return a, errMongoChange
	}
	if rabbitKind(src) {
		return a, errRabbitChange
	}
	if rocketKind(src) {
		return a, errRocketChange
	}
	if !eligibleChange(src) {
		return a, readOnlyChange
	}
	kind := src.Info.Kind
	if directChangeKind(kind) {
		return assessDirectChange(ctx, src, text)
	}
	c, err := parseChange(kind, text)
	if err != nil {
		return a, err
	}
	list, err := chooseTables(ctx, src, "selected", []selection{c.target})
	if err != nil {
		return a, err
	}
	t := list[0]
	if err = validatePlan(ctx, src, &copyPlan{From: t, To: t}, "full"); err != nil {
		return a, errors.New("此表不符合安全恢复条件，请检查字段类型、触发器、外键和权限")
	}
	if err := checkChangeReferences(ctx, src.db, kind, t); err != nil {
		return a, err
	}
	keyed, err := c.validate(t)
	if err != nil {
		return a, err
	}
	d := ddlDialect{from: kind, to: kind}
	mode, err := d.sessionMode(ctx, src, nil)
	if err != nil || kind == "mysql" && !strings.Contains(mode, "STRICT_") {
		return a, errors.New("请检查 MySQL 严格模式和字符集")
	}
	shape, err := readShape(ctx, src, t)
	if err != nil {
		return a, errors.New("无法读取目标结构")
	}
	if err := c.bindDecimals(kind, t, shape); err != nil {
		return a, err
	}
	if _, err = d.render(t, shape); err != nil {
		return a, errors.New("该表无法生成可恢复的备份")
	}
	tx, release, err := archiveSnapshot(ctx, src)
	if err != nil {
		return a, err
	}
	defer release()
	defer tx.Rollback()
	a.table, a.plan, a.shape = t, c, shape
	a.changeRisk = changeRisk{Verb: c.verb, Table: tableTitle(t.Namespace, t.Name), Shape: c.statement(kind, t), Risk: "medium", Matched: 1, Keyed: keyed}
	if c.verb != "INSERT" {
		if kind == "mysql" {
			// Column names are already public in Shape. Never add literals or row values.
			a.MatchColumns = strings.Join(c.predicates, ", ")
		}
		query := "SELECT COUNT(*) FROM (SELECT 1 FROM " + qualified(kind, t) + c.where(kind, 0) + " LIMIT 1001) dd_matches"
		if tx.QueryRowContext(ctx, query, c.filters...).Scan(&a.Matched) != nil {
			return a, errors.New("无法估算影响行数，请检查条件和参数类型")
		}
		if a.Matched == 0 {
			return a, errors.New("当前条件未命中数据")
		}
		if a.Matched > changeLimit {
			return a, errors.New("命中超过 1000 行，请缩小范围或拆单")
		}
		if !keyed || c.verb == "DELETE" {
			a.Risk = "high"
		}
	}
	a.Rows, a.sum, err = archiveRows(ctx, tx, kind, t, nil, false, nil)
	if err != nil {
		return a, err
	}
	if c.verb != "INSERT" && !keyed && a.Rows == a.Matched {
		return a, errors.New("条件覆盖整表且未指定完整主键，已拦截")
	}
	raw, err := json.Marshal([]any{src.Info.ID, text, shape, t, a.changeRisk, a.sum, mode})
	if err != nil {
		return a, invalidChange
	}
	a.digest = fmt.Sprintf("%x", sha256.Sum256(raw))
	return a, nil
}

// Use the same lock and row fingerprint as restore. Check the backup under
// lock and calculate the rollback guard before releasing that lock.
func (a changeAssessment) apply(ctx context.Context, src *source) (int64, [32]byte, error) {
	var zero [32]byte
	kind := src.Info.Kind
	writer := src.db
	if src.Info.SyncOnly {
		writer = src.writer
	}
	conn, release, err := archiveConnection(ctx, writer, kind)
	if err != nil {
		return 0, zero, err
	}
	defer release()
	if kind == "mysql" {
		d := ddlDialect{to: kind}
		if mode, err := d.sessionMode(ctx, src, conn); err != nil || !strings.Contains(mode, "STRICT_") {
			return 0, zero, changedTarget
		}
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return 0, zero, errors.New("无法开启变更事务")
	}
	defer tx.Rollback()
	if err := lockArchiveTarget(ctx, tx, kind, a.table); err != nil {
		return 0, zero, errors.New("无法锁定目标表")
	}
	if err := verifyArchiveTarget(ctx, tx, kind, a.table, a.shape); err != nil {
		return 0, zero, err
	}
	n, before, err := archiveRows(ctx, tx, kind, a.table, nil, true, nil)
	if err != nil || n != a.Rows || before != a.sum {
		return 0, zero, changedTarget
	}
	if err := checkChangeReferences(ctx, tx, kind, a.table); err != nil {
		return 0, zero, err
	}
	rollback := func(cause error) (int64, [32]byte, error) {
		if tx.Rollback() != nil {
			return 0, zero, errChangeUnknown
		}
		return 0, zero, cause
	}
	res, err := tx.ExecContext(ctx, a.Shape, append(a.plan.values, a.plan.filters...)...)
	if err != nil {
		return rollback(errors.New("写入失败，已回滚，请检查权限、约束和数据类型"))
	}
	count, err := res.RowsAffected()
	if err != nil || count < 0 || count > a.Matched || (a.Verb != "UPDATE" || kind != "mysql") && count != a.Matched {
		return rollback(errors.New("实际影响行数与评估不符，已回滚"))
	}
	_, after, err := archiveRows(ctx, tx, kind, a.table, nil, false, nil)
	if err != nil {
		return rollback(err)
	}
	if err = tx.Commit(); err != nil {
		return 0, zero, errChangeUnknown
	}
	return count, after, nil
}
