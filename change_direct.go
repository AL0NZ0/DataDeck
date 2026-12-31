package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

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

var errDirectDefinition = errors.New("无法核对目标表定义，请检查表结构和元数据读取权限")

// The catalog used by the explorer omits defaults and generation expressions.
// Keep only a hash of the definition. Neither DDL nor a driver's diagnostic
// (which can include default values) may be exposed in a ticket or audit event.
func directDefinition(ctx context.Context, src *source, t table) ([32]byte, error) {
	var ddl string
	switch src.Info.Kind {
	case "clickhouse":
		err := src.db.QueryRowContext(ctx, `SELECT create_table_query FROM system.tables
			WHERE database=currentDatabase() AND name=?`, t.Name).Scan(&ddl)
		if err != nil {
			return [32]byte{}, errDirectDefinition
		}
	case "doris":
		var name string
		err := src.db.QueryRowContext(ctx, "SHOW CREATE TABLE "+qualified("doris", t)).Scan(&name, &ddl)
		if err != nil || name != t.Name {
			return [32]byte{}, errDirectDefinition
		}
	default:
		return [32]byte{}, errDirectDefinition
	}
	return directDefinitionSum(src.Info.Kind, ddl)
}

func directDefinitionSum(kind, ddl string) ([32]byte, error) {
	ddl = strings.TrimSpace(ddl)
	start := strings.IndexByte(ddl, '(')
	if !strings.HasPrefix(ddl, "CREATE TABLE ") || start <= len("CREATE TABLE ") {
		return [32]byte{}, errDirectDefinition
	}
	// Doris SHOW CREATE includes automatically managed partitions and
	// storage properties after the column list. Hash the column definitions
	// verbatim, keeping parentheses inside expressions and quoted literals.
	// Engine and key flags are also bound separately via the table catalog.
	depth := 0
	var quote byte
	for i := start; i < len(ddl); i++ {
		ch := ddl[i]
		if quote != 0 {
			switch {
			case ch == '\\':
				i++
			case ch == quote && i+1 < len(ddl) && ddl[i+1] == quote:
				i++
			case ch == quote:
				quote = 0
			}
			continue
		}
		switch ch {
		case '\'', '"', '`':
			quote = ch
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				if strings.TrimSpace(ddl[start+1:i]) == "" {
					return [32]byte{}, errDirectDefinition
				}
				if kind == "doris" {
					ddl = ddl[:i+1]
				}
				return sha256.Sum256([]byte(ddl)), nil
			}
		}
	}
	return [32]byte{}, errDirectDefinition
}

// Use a bounded, order-independent fingerprint of the rows in scope. A
// concurrent replacement can keep both COUNT(*) and the number of matches
// unchanged. No row values are kept in the ticket or written to the audit log.
func directSnapshot(ctx context.Context, db *sql.DB, kind string, t table, c changePlan) (int64, [32]byte, error) {
	var sum [32]byte
	var count int64
	errRead := errors.New("无法核对命中行，请检查列类型、查询条件与读取权限")
	query := fmt.Sprintf("SELECT * FROM %s%s LIMIT %d", qualified(kind, t), c.where(kind, 0), changeLimit+1)
	rows, err := db.QueryContext(ctx, query, c.filters...)
	if err != nil {
		return 0, sum, errRead
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil || len(cols) == 0 || len(cols) > 512 {
		return 0, sum, errRead
	}
	vals := make([]any, len(cols))
	dest := make([]any, len(cols))
	for i := range vals {
		dest[i] = &vals[i]
	}
	budget := 16 << 20
	for rows.Next() {
		count++
		if count > changeLimit {
			return 0, sum, errors.New("命中超过 1000 行，请缩小范围或拆单")
		}
		if err := rows.Scan(dest...); err != nil {
			return 0, sum, errRead
		}
		// ClickHouse String can hold arbitrary bytes. Encode them losslessly,
		// including invalid UTF-8, just like MySQL protocol byte slices.
		for i, v := range vals {
			switch x := v.(type) {
			case string:
				vals[i] = []byte(x)
			case *string:
				if x != nil {
					vals[i] = []byte(*x)
				}
			}
		}
		raw, err := json.Marshal(vals)
		if err != nil {
			return 0, sum, errRead
		}
		budget -= len(raw)
		if budget < 0 {
			return 0, sum, errors.New("命中数据超过 16 MiB 校验上限，请缩小范围或拆单")
		}
		addRowFingerprint(&sum, raw)
	}
	if err := rows.Err(); err != nil {
		return 0, sum, errRead
	}
	return count, sum, nil
}

// A successful driver return alone says nothing about which values are
// visible. Count the rows that must satisfy the postcondition after dispatch.
type directVerification struct {
	query string
	args  []any
	want  int64
}

func verifyDirectPlan(ctx context.Context, db *sql.DB, kind string, t table, c changePlan, matched int64) (directVerification, error) {
	base := "SELECT COUNT(*) FROM " + qualified(kind, t)
	if c.verb == "DELETE" {
		return directVerification{query: base + c.where(kind, 0), args: c.filters}, nil
	}
	var parts []string
	var args []any
	overlap := false
	for i, col := range c.predicates {
		if slices.Contains(c.columns, col) {
			overlap = true
			continue
		}
		parts = append(parts, identifier(kind, col)+" = ?")
		args = append(args, c.filters[i])
	}
	for i, col := range c.columns {
		if c.values[i] == nil {
			parts = append(parts, identifier(kind, col)+" IS NULL")
		} else {
			parts = append(parts, identifier(kind, col)+" = ?")
			args = append(args, c.values[i])
		}
	}
	check := directVerification{query: base + " WHERE " + strings.Join(parts, " AND "), args: args, want: matched}
	if c.verb == "INSERT" || overlap {
		// Existing rows outside the old predicate can already have the new
		// values. NULL predicates also count as outside the original scope.
		before, params := check.query, slices.Clone(args)
		if overlap {
			before += " AND NOT COALESCE((" + strings.TrimPrefix(c.where(kind, 0), " WHERE ") + "), FALSE)"
			params = append(params, c.filters...)
		}
		var existing int64
		if err := db.QueryRowContext(ctx, before, params...).Scan(&existing); err != nil {
			return directVerification{}, errors.New("无法核对写入值，请检查字段类型和参数")
		}
		check.want += existing
	}
	return check, nil
}

func directCount(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, kind string, t table) (int64, error) {
	var n int64
	err := q.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+qualified(kind, t)).Scan(&n)
	return n, err
}

// Doris Unique Key INSERT is an upsert. Require the complete key in the
// statement and reject an existing row before dispatch. Concurrent external
// writers cannot be excluded on this non-transactional path.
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
		if !ok || v == nil {
			return 0, errors.New("SelectDB / Doris Unique Key 表 INSERT 必须显式填写完整 Key 列且不能为 NULL")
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
	if err := c.bindDecimals(kind, t, ddlShape{}); err != nil {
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
	// A ClickHouse primary key is a sparse index, not a uniqueness guarantee.
	if kind == "clickhouse" {
		keyed = false
	}
	if c.verb != "INSERT" {
		matched, a.sum, err = directSnapshot(ctx, src.db, kind, t, c)
		if err != nil {
			return a, err
		}
		if matched == 0 {
			return a, errors.New("当前条件未命中数据")
		}
		if matched > total {
			return a, changedTarget
		}
		if !keyed && matched == total {
			return a, errors.New("条件覆盖整表且没有唯一键保护，已拦截")
		}
	}
	a.verify, err = verifyDirectPlan(ctx, src.db, kind, t, c, matched)
	if err != nil {
		return a, err
	}
	definition, err := directDefinition(ctx, src, t)
	if err != nil {
		return a, err
	}
	a.table, a.plan = t, c
	a.changeRisk = changeRisk{Verb: c.verb, Table: tableTitle(t.Namespace, t.Name), Shape: c.statement(kind, t), Risk: "high", Matched: matched, Rows: total, Keyed: keyed}
	raw, err := json.Marshal([]any{src.Info.ID, text, t, definition, a.changeRisk, a.sum, a.verify.want, "direct"})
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
	var verified int64
	if err := conn.QueryRowContext(ctx, a.verify.query, a.verify.args...).Scan(&verified); err != nil || verified != a.verify.want {
		return 0, errChangeUnknown
	}
	return a.Matched, nil
}
