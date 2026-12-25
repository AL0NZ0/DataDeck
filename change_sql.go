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
var changeLex = regexp.MustCompile(`^([a-zA-Z_][a-zA-Z0-9_]*|-?[0-9]+(?:\.[0-9]+)?|'(?:[^'\\]|'')*'|[(),.=])`)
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
	case changeName.MatchString(w):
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
	Verb    string `json:"verb"`
	Table   string `json:"table"`
	Shape   string `json:"shape"`
	Risk    string `json:"risk"`
	Matched int64  `json:"matched"`
	Rows    int64  `json:"rows"`
	Keyed   bool   `json:"keyed"`
}
type changeAssessment struct {
	changeRisk
	plan   changePlan
	table  table
	shape  ddlShape
	sum    [32]byte
	digest string
}

func directChangeKind(kind string) bool {
	return kind == "clickhouse" || kind == "doris"
}
func eligibleChange(s *source) bool {
	if s == nil || s.db == nil || s.Info.Environment == "prod" {
		return false
	}
	switch s.Info.Kind {
	case "mysql", "postgres", "sqlite":
		return (s.Info.Writable && !s.Info.Demo) || (s.Info.SyncOnly && s.writer != nil && s.Info.Demo)
	case "clickhouse", "doris":
		return s.Info.Writable && !s.Info.Demo
	default:
		return false
	}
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
	if kind == "postgres" {
		if _, err = tx.ExecContext(ctx, "LOCK TABLE "+archiveRelation(kind, a.table)+" IN SHARE ROW EXCLUSIVE MODE"); err != nil {
			return 0, zero, errors.New("无法锁定目标表")
		}
	}
	n, before, err := archiveRows(ctx, tx, kind, a.table, nil, true, nil)
	if err != nil || n != a.Rows || before != a.sum {
		return 0, zero, changedTarget
	}
	if err := checkChangeReferences(ctx, tx, kind, a.table); err != nil {
		return 0, zero, err
	}
	res, err := tx.ExecContext(ctx, a.Shape, append(a.plan.values, a.plan.filters...)...)
	if err != nil {
		return 0, zero, errors.New("写入失败，已请求回滚，请检查权限、约束和数据类型")
	}
	count, err := res.RowsAffected()
	if err != nil || count < 0 || count > a.Matched || (a.Verb != "UPDATE" || kind != "mysql") && count != a.Matched {
		return 0, zero, errors.New("实际影响行数与评估不符，已请求回滚")
	}
	_, after, err := archiveRows(ctx, tx, kind, a.table, nil, false, nil)
	if err != nil {
		return 0, zero, err
	}
	if err = tx.Commit(); err != nil {
		return 0, zero, errChangeUnknown
	}
	return count, after, nil
}

// changeTable resolves a single target from the live catalog. ClickHouse and
// Doris have no cross-database target syntax in the ticket parser, so the
// namespace is the connection's current database.
func changeTable(ctx context.Context, src *source, target selection) (table, error) {
	list, err := src.schema(ctx)
	if err != nil {
		return table{}, errors.New("无法读取目标表结构，请检查连接与权限")
	}
	var found table
	n := 0
	for _, t := range list {
		if t.Namespace != target.Namespace || t.Name != target.Name {
			continue
		}
		if t.View {
			return table{}, errors.New("变更目标不能是视图")
		}
		found = t
		n++
	}
	if n == 0 {
		return table{}, errors.New("目标表不存在，请核对表名")
	}
	if n > 1 {
		return table{}, errors.New("目标表不唯一，请核对库名或刷新结构")
	}
	return found, nil
}

func directMatched(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, kind string, t table, c changePlan, filters []any) (int64, error) {
	var n int64
	query := "SELECT COUNT(*) FROM (SELECT 1 FROM " + qualified(kind, t) + c.where(kind, 0) + " LIMIT 1001) dd_matches"
	err := q.QueryRowContext(ctx, query, filters...).Scan(&n)
	return n, err
}

func directCount(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, kind string, t table) (int64, error) {
	var n int64
	err := q.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+qualified(kind, t)).Scan(&n)
	return n, err
}

// Doris Unique Key INSERT is an upsert. Require the complete key in the
// statement and reject an existing row so an approved INSERT always means
// exactly one new row.
func directInsertKeyCount(ctx context.Context, db *sql.DB, kind string, t table, c changePlan) (int64, error) {
	values := map[string]any{}
	for i, name := range c.columns {
		values[name] = c.values[i]
	}
	var parts []string
	var args []any
	for _, f := range t.Fields {
		if !f.Primary {
			continue
		}
		v, ok := values[f.Name]
		if !ok {
			return 0, errors.New("SelectDB / Doris Unique Key 表 INSERT 必须显式填写完整 Key 列")
		}
		parts = append(parts, identifier(kind, f.Name)+" = ?")
		args = append(args, v)
	}
	if len(parts) == 0 {
		return 0, errors.New("无法识别目标表的 Key 列")
	}
	var n int64
	query := "SELECT COUNT(*) FROM (SELECT 1 FROM " + qualified(kind, t) + " WHERE " + strings.Join(parts, " AND ") + " LIMIT 1) dd_key"
	if err := db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
		return 0, errors.New("无法校验目标主键是否已存在")
	}
	return n, nil
}

func assessDirectChange(ctx context.Context, src *source, text string) (changeAssessment, error) {
	var a changeAssessment
	kind := src.Info.Kind
	c, err := parseChange(kind, text)
	if err != nil {
		return a, err
	}
	t, err := changeTable(ctx, src, c.target)
	if err != nil {
		return a, err
	}
	fields := map[string]field{}
	for _, f := range t.Fields {
		fields[f.Name] = f
	}
	for _, name := range c.columns {
		if fields[name].Generated {
			return a, fmt.Errorf("不能写入生成列 %s，请从语句中移除", name)
		}
	}
	keyed, err := c.validate(t)
	if err != nil {
		return a, err
	}
	hasKey := false
	for _, f := range t.Fields {
		if f.Primary {
			hasKey = true
			break
		}
	}
	if kind == "doris" {
		if c.verb != "INSERT" && !keyed {
			return a, errors.New("SelectDB / Doris 仅支持 Unique Key 表的 UPDATE、DELETE，且 WHERE 必须覆盖完整 Key 列")
		}
		if c.verb == "INSERT" && hasKey {
			n, err := directInsertKeyCount(ctx, src.db, kind, t, c)
			if err != nil {
				return a, err
			}
			if n > 0 {
				return a, errors.New("目标 Unique Key 表已存在相同主键，请改用 UPDATE 或核对数据")
			}
		}
	}
	total, err := directCount(ctx, src.db, kind, t)
	if err != nil {
		return a, errors.New("无法读取目标表行数，请检查权限与连接")
	}
	matched := int64(1)
	risk := "medium"
	if c.verb != "INSERT" {
		matched, err = directMatched(ctx, src.db, kind, t, c, c.filters)
		if err != nil {
			return a, errors.New("无法估算影响行数，请检查条件和参数类型")
		}
		if matched == 0 {
			return a, errors.New("当前条件未命中数据")
		}
		if matched > changeLimit {
			return a, errors.New("命中超过 1000 行，请缩小范围或拆单")
		}
		if !keyed || c.verb == "DELETE" {
			risk = "high"
		}
		if !keyed && matched == total {
			return a, errors.New("条件覆盖整表且未指定完整主键，已拦截")
		}
	}
	a.table, a.plan = t, c
	a.changeRisk = changeRisk{Verb: c.verb, Table: tableTitle(t.Namespace, t.Name), Shape: c.statement(kind, t), Risk: risk, Matched: matched, Rows: total, Keyed: keyed}
	raw, err := json.Marshal([]any{src.Info.ID, text, t, a.changeRisk, "direct"})
	if err != nil {
		return a, invalidChange
	}
	a.digest = fmt.Sprintf("%x", sha256.Sum256(raw))
	return a, nil
}

// applyDirect executes an approved ClickHouse or Doris DML statement without
// a transaction or automatic backup. Any failure after dispatch is reported
// as an unknown outcome so the order is never retried automatically.
func (a changeAssessment) applyDirect(ctx context.Context, src *source) (int64, error) {
	kind := src.Info.Kind
	if src.db == nil {
		return 0, errors.New("目标连接不可用")
	}
	conn, err := src.db.Conn(ctx)
	if err != nil {
		return 0, errors.New("无法获取数据库连接，未执行写入")
	}
	defer conn.Close()
	args := append(append([]any{}, a.plan.values...), a.plan.filters...)
	if _, err := conn.ExecContext(ctx, a.Shape, args...); err != nil {
		return 0, errChangeUnknown
	}
	total, err := directCount(ctx, conn, kind, a.table)
	if err != nil {
		return 0, errChangeUnknown
	}
	want := a.Rows
	switch a.Verb {
	case "INSERT":
		want = a.Rows + 1
	case "DELETE":
		want = a.Rows - a.Matched
	}
	if total != want {
		return 0, errChangeUnknown
	}
	if a.Verb == "UPDATE" {
		overlap := false
		for _, col := range a.plan.columns {
			for _, pred := range a.plan.predicates {
				if col == pred {
					overlap = true
				}
			}
		}
		if !overlap {
			left, err := directMatched(ctx, conn, kind, a.table, a.plan, a.plan.filters)
			if err != nil || left != a.Matched {
				return 0, errChangeUnknown
			}
		}
	}
	return a.Matched, nil
}
