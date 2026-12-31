package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

type tableRun struct {
	Table  string `json:"table"`
	Rows   int64  `json:"rows"`
	Cursor string `json:"cursor,omitempty"`
}

// syncReader is the read side of copyMonitored. *sql.Tx is used for snapshot
// capable engines; ClickHouse, which has no transactions, uses *sql.DB.
type syncReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func copyTables(ctx context.Context, src, dst *source, plans []copyPlan, previous map[string]string, progress func(string, int64)) ([]tableRun, map[string]string, error) {
	return copyMonitored(ctx, src, dst, plans, previous, func(event copyProgress) {
		if progress != nil && event.Stage == "copying" {
			progress(event.Table, event.Rows)
		}
	})
}

func copyMonitored(ctx context.Context, src, dst *source, plans []copyPlan, previous map[string]string, progress func(copyProgress)) (results []tableRun, next map[string]string, err error) {
	if err = validSyncPair(src, dst); err != nil {
		return nil, nil, err
	}
	if progress == nil {
		progress = func(copyProgress) {}
	}
	defer func() {
		if err != nil && ctx.Err() != nil && !unknownSyncCommit(err) && !unknownSyncRollback(err) {
			err = ctx.Err()
		}
	}()
	var read syncReader
	if clickHouseSyncSource(src) {
		// ClickHouse has no client transactions; read directly from the pool.
		read = src.db
	} else {
		options := &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead}
		if src.Info.Kind == "sqlite" {
			options = nil
		}
		tx, beginErr := src.db.BeginTx(ctx, options)
		if beginErr != nil {
			return nil, nil, syncFailure("无法开启源库只读快照", beginErr)
		}
		defer tx.Rollback()
		read = tx
	}

	// Count only this attempt's cursor range before opening the target
	// transaction. ClickHouse has no shared snapshot between COUNT and SELECT.
	counts := make([]int64, len(plans))
	var total int64
	for i, p := range plans {
		name := tableTitle(p.From.Namespace, p.From.Name)
		progress(copyProgress{Stage: "counting", Table: name, Index: i + 1})
		from, args := rowSource(src.Info.Kind, p, previous[p.Key])
		if err = read.QueryRowContext(ctx, "SELECT COUNT(*)"+from, args...).Scan(&counts[i]); err != nil {
			return nil, nil, syncFailure(name+" 无法统计源表行数，请检查权限和游标", err)
		}
		if counts[i] < 0 || counts[i] > math.MaxInt64-total {
			return nil, nil, errors.New("同步行数超出统计范围")
		}
		total += counts[i]
	}

	writer := dst.db
	if dst.Info.SyncOnly {
		writer = dst.writer
	}
	write, err := writer.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, syncFailure("无法开启目标库事务", err)
	}
	writeAttempted := false
	defer func() {
		// When cancellation wins the race, database/sql returns ErrTxDone
		// before its rollback finishes and never reports the driver's result.
		// Only a confirmed rollback makes attempted writes safe to replay.
		if rollbackErr := write.Rollback(); rollbackErr != nil && err != nil && !unknownSyncCommit(err) {
			if writeAttempted || ctx.Err() == nil || !errors.Is(rollbackErr, sql.ErrTxDone) {
				err = errUnknownSyncRollback
			}
		}
	}()
	kind := dst.Info.Kind
	if kind == "mysql" {
		var mode string
		if err = write.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&mode); err != nil {
			return nil, nil, syncFailure("无法检查目标 MySQL 会话模式", err)
		}
		if !strings.Contains(mode, "STRICT_") {
			return nil, nil, errors.New("目标 MySQL 需启用严格 SQL 模式")
		}
	}
	// Pin target metadata before checking again. Planning and source counts
	// may be separated from this transaction by a lengthy safety backup.
	for _, p := range plans {
		if err = lockSyncTable(ctx, write, kind, p.To); err != nil {
			return nil, nil, syncFailure("无法锁定目标表以复核结构和外键", err)
		}
	}
	for _, p := range plans {
		mode := "full"
		if p.Cursor != "" {
			mode = "incremental"
		}
		if err = checkEffects(ctx, write, kind, p.To, mode); err != nil {
			return nil, nil, err
		}
		if err = p.verifyTarget(ctx, write, kind); err != nil {
			return nil, nil, fmt.Errorf("%s：%w", tableTitle(p.To.Namespace, p.To.Name), err)
		}
	}
	var processed int64
	emit := func(stage string, i int, rows int64) {
		t := plans[i].From
		progress(copyProgress{
			Stage: stage, Table: tableTitle(t.Namespace, t.Name), Index: i + 1,
			Rows: processed + rows, Total: &total, TableRows: rows, TableTotal: counts[i],
		})
	}
	// Delete children before parents. All target changes share one transaction.
	for i := len(plans) - 1; i >= 0; i-- {
		p := plans[i]
		if p.Cursor != "" {
			continue
		}
		emit("clearing", i, 0)
		if err = ctx.Err(); err != nil {
			return nil, nil, err
		}
		writeAttempted = true
		if _, err = write.ExecContext(ctx, "DELETE FROM "+qualified(kind, p.To)); err != nil {
			return nil, nil, syncFailure(p.To.Name+" 无法清理目标数据，请检查外键依赖、权限和锁", err)
		}
	}
	next = map[string]string{}
	for i, p := range plans {
		name := tableTitle(p.From.Namespace, p.From.Name)
		emit("copying", i, 0)
		n, position := int64(0), previous[p.Key]
		var check *copyCheck
		if clickHouseSyncSource(src) {
			check = newClickHouseCopyCheck(p.From.Fields)
		} else if relationalSync(src.Info.Kind) && relationalSync(kind) {
			check = &copyCheck{fields: p.From.Fields}
		}
		// A ClickHouse table may have gained rows even if COUNT returned zero.
		if counts[i] > 0 || clickHouseSyncSource(src) {
			n, position, err = copyRows(ctx, read, write, &writeAttempted, src.Info.Kind, kind, p, position, counts[i], check, func(count int64) { emit("copying", i, count) })
			if err != nil {
				return nil, nil, fmt.Errorf("%s：%w", name, err)
			}
		}
		emit("verifying", i, n)
		if n != counts[i] {
			return nil, nil, fmt.Errorf("%s 处理行数与源表统计不符", name)
		}
		if check != nil && p.Cursor == "" {
			if err = check.verify(ctx, write, kind, p.To, n, nil); err != nil {
				return nil, nil, fmt.Errorf("%s：%w", name, err)
			}
		} else if p.Cursor == "" {
			var count int64
			if err = write.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+qualified(kind, p.To)).Scan(&count); err != nil || count != n {
				return nil, nil, syncFailure(name+" 目标行数校验失败", err)
			}
		} else if position != "" {
			next[p.Key] = position
		}
		processed += n
		results = append(results, tableRun{Table: name, Rows: n, Cursor: position})
	}
	progress(copyProgress{Stage: "committing", Rows: processed, Total: &total})
	if err = ctx.Err(); err != nil {
		return nil, nil, err
	}
	if err = write.Commit(); err != nil {
		return nil, nil, errUnknownSyncCommit
	}
	return results, next, nil
}

func marker(kind string, n int) string {
	if kind == "postgres" {
		return "$" + strconv.Itoa(n)
	}
	return "?"
}

// COUNT(*) and SELECT must include exactly the same rows, including invalid
// NULL cursors, which the copy phase explicitly rejects.
func rowSource(kind string, p copyPlan, last string) (string, []any) {
	from := " FROM " + qualified(kind, p.From) + " AS dd_src"
	if p.Cursor == "" || last == "" {
		return from, nil
	}
	op := " >= "
	if p.Strict {
		op = " > "
	}
	col := identifier(kind, p.Cursor)
	return from + " WHERE " + col + op + marker(kind, 1) + " OR " + col + " IS NULL", []any{last}
}

func rowQuery(kind string, p copyPlan, last string) (string, []any) {
	var cols []string
	for _, f := range p.From.Fields {
		col := identifier(kind, f.Name)
		if kind == "sqlite" && typeFamily(f.Type) == "date" {
			col = "CAST(" + col + " AS TEXT)"
		}
		cols = append(cols, col)
	}
	col := identifier(kind, p.Cursor)
	if p.Cursor != "" {
		cast := "TEXT"
		if kind == "mysql" {
			cast = "CHAR"
		} else if kind == "clickhouse" {
			// ClickHouse has no TEXT type; String is its text type.
			cast = "String"
		}
		cols = append(cols, "CAST("+col+" AS "+cast+")")
	}
	from, args := rowSource(kind, p, last)
	stmt := "SELECT " + strings.Join(cols, ",") + from
	if p.Cursor != "" {
		stmt += " ORDER BY dd_src." + col
	}
	return stmt, args
}

func clickHouseCopyValue(typ string, value any) any {
	switch v := value.(type) {
	case float32:
		return float64(v)
	case uint64:
		// Keep the full unsigned range, even for drivers with signed parameters.
		return strconv.FormatUint(v, 10)
	case time.Time:
		switch clickHouseTypeBase(typ) {
		case "date", "date32":
			// A calendar day has no offset. Converting the instant to UTC can
			// move local midnight into the previous day.
			return time.Date(v.Year(), v.Month(), v.Day(), 0, 0, 0, 0, time.UTC)
		default:
			return v.UTC()
		}
	case fmt.Stringer:
		// Driver wrappers such as UUID, Decimal and net.IP have portable text.
		return v.String()
	}
	return value
}

func copyRows(ctx context.Context, read syncReader, write *sql.Tx, writeAttempted *bool, sourceKind, targetKind string, p copyPlan, last string, expected int64, check *copyCheck, progress func(int64)) (int64, string, error) {
	stmt, args := rowQuery(sourceKind, p, last)
	rows, err := read.QueryContext(ctx, stmt, args...)
	if err != nil {
		return 0, "", syncFailure("源表查询失败，请检查权限和游标", err)
	}
	defer rows.Close()
	n := len(p.From.Fields)
	width := n
	if p.Cursor != "" {
		width++
	}
	values := make([]any, width)
	ptrs := make([]any, width)
	for i := range values {
		ptrs[i] = &values[i]
	}
	limit := min(200, 30000/n)
	var count int64
	batch := make([]any, 0, limit*n)
	size := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		*writeAttempted = true
		if err := writeBatch(ctx, write, targetKind, p, batch); err != nil {
			return syncFailure("写入失败，请检查字段类型、唯一约束、外键和目标权限", err)
		}
		if check != nil && p.Cursor != "" {
			if err := check.verify(ctx, write, targetKind, p.To, int64(len(batch)/n), batch); err != nil {
				return err
			}
			check.sum = [32]byte{}
		}
		count += int64(len(batch) / n)
		progress(count)
		batch = batch[:0]
		size = 0
		return nil
	}
	for rows.Next() {
		if count+int64(len(batch)/n) >= expected {
			return 0, "", errors.New("源表行数超过同步前统计，已停止同步")
		}
		if err = rows.Scan(ptrs...); err != nil {
			return 0, "", syncFailure("源数据读取失败", err)
		}
		if p.Cursor != "" {
			switch v := values[n].(type) {
			case string:
				last = v
			case []byte:
				last = string(v)
			default:
				return 0, "", errors.New("游标含 NULL 或格式不受支持，请选择非空递增字段")
			}
			if last == "" || len(last) > 128 {
				return 0, "", errors.New("无效的游标值")
			}
		}
		for i, v := range values[:n] {
			if sourceKind == "clickhouse" {
				v = clickHouseCopyValue(p.From.Fields[i].Type, v)
			}
			switch data := v.(type) {
			case []byte:
				size += len(data)
				if typeFamily(p.From.Fields[i].Type) != "binary" {
					v = string(data)
				}
			case string:
				size += len(data)
			case time.Time:
				if targetKind == "mysql" {
					if check != nil && check.fields[i].Type == "date" {
						v = data.Format(time.DateOnly)
					} else {
						v = data.Format("2006-01-02 15:04:05.999999")
					}
				}
			}
			batch = append(batch, v)
		}
		if check != nil {
			expectedRow := values[:n]
			if sourceKind == "clickhouse" {
				expectedRow = batch[len(batch)-n:]
			}
			if err := check.add(expectedRow); err != nil {
				return 0, "", err
			}
		}
		if len(batch) >= limit*n || size >= 2<<20 {
			if err = flush(); err != nil {
				return 0, "", err
			}
		}
	}
	if err = rows.Err(); err != nil {
		return 0, "", syncFailure("源表读取中断", err)
	}
	if err = flush(); err != nil {
		return 0, "", err
	}
	return count, last, nil
}

func writeBatch(ctx context.Context, tx *sql.Tx, kind string, p copyPlan, args []any) error {
	var cols, keys, updates []string
	for _, f := range p.From.Fields {
		col := identifier(kind, f.Name)
		cols = append(cols, col)
		if f.Primary {
			keys = append(keys, col)
		} else {
			updates = append(updates, col+"=excluded."+col)
		}
	}
	into := "INSERT INTO " + qualified(kind, p.To) + " (" + strings.Join(cols, ",") + ") "
	if p.Cursor != "" && kind == "mysql" {
		return mergeMySQL(ctx, tx, p, into, args)
	}
	stmt := strings.Builder{}
	stmt.WriteString(into + "VALUES ")
	for i := 0; i < len(args); i += len(cols) {
		if i > 0 {
			stmt.WriteString(",")
		}
		stmt.WriteString("(")
		for j := range cols {
			if j > 0 {
				stmt.WriteString(",")
			}
			stmt.WriteString(marker(kind, i+j+1))
		}
		stmt.WriteString(")")
	}
	if p.Cursor != "" {
		stmt.WriteString(" ON CONFLICT (" + strings.Join(keys, ",") + ") DO ")
		if len(updates) == 0 {
			stmt.WriteString("NOTHING")
		} else {
			stmt.WriteString("UPDATE SET " + strings.Join(updates, ","))
		}
	}
	_, err := tx.ExecContext(ctx, stmt.String(), args...)
	return err
}

// MySQL ON DUPLICATE KEY may match a secondary UNIQUE index and overwrite another
// primary key. Lock and update by PK only, then insert absent rows explicitly.
func mergeMySQL(ctx context.Context, tx *sql.Tx, p copyPlan, into string, args []any) error {
	var conditions, assignments []string
	for _, f := range p.From.Fields {
		part := identifier("mysql", f.Name) + "=?"
		if f.Primary {
			conditions = append(conditions, part)
		} else {
			assignments = append(assignments, part)
		}
	}
	target := qualified("mysql", p.To)
	where := " WHERE " + strings.Join(conditions, " AND ")
	width := len(p.From.Fields)
	insert := into + "VALUES (" + strings.Repeat("?,", width-1) + "?)"
	for i := 0; i < len(args); i += width {
		row := args[i : i+width]
		var key, data []any
		for j, f := range p.From.Fields {
			if f.Primary {
				key = append(key, row[j])
			} else {
				data = append(data, row[j])
			}
		}
		var existing int
		err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+target+where+" FOR UPDATE", key...).Scan(&existing)
		if errors.Is(err, sql.ErrNoRows) {
			_, err = tx.ExecContext(ctx, insert, row...)
		} else if err == nil && len(data) != 0 {
			_, err = tx.ExecContext(ctx, "UPDATE "+target+" SET "+strings.Join(assignments, ",")+where, append(data, key...)...)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func lockSyncTable(ctx context.Context, tx *sql.Tx, kind string, t table) error {
	switch kind {
	case "postgres":
		// Serialize changes to both ordinary inheritance and partition trees
		// while allowing independent row writers.
		_, err := tx.ExecContext(ctx, "LOCK TABLE "+qualified(kind, t)+" IN SHARE UPDATE EXCLUSIVE MODE")
		return err
	case "mysql":
		// Hold the metadata lock for this transaction without reading rows.
		rows, err := tx.QueryContext(ctx, "SELECT 1 FROM "+qualified(kind, t)+" LIMIT 0")
		if err != nil {
			return err
		}
		return rows.Close()
	}
	return nil
}
