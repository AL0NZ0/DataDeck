package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

// Fingerprint the rows actually copied, never a second source scan. Retain
// only a multiset digest for the full table or the current incremental batch.
type copyCheck struct {
	fields []field
	sum    [32]byte
}

func (c *copyCheck) add(values []any) error {
	row := make(cells, len(values))
	for i, v := range values {
		// pgx returns REAL as float64; the MySQL driver returns float32.
		if x, ok := v.(float32); ok {
			v = float64(x)
		}
		cell, err := normalizeCell(c.fields[i], v)
		if err != nil {
			return errors.New("无法无损校验同步值，请检查字段类型和编码")
		}
		if cell != nil && isSyncTime(c.fields[i].Type) && strings.Contains(*cell, ".") && !strings.ContainsAny(*cell, "+-") {
			*cell = strings.TrimSuffix(strings.TrimRight(*cell, "0"), ".")
		}
		if cell != nil && typeFamily(c.fields[i].Type) == "float" {
			// MySQL text protocol can return the shortest decimal for the
			// source FLOAT32. Recover its exact value before widening it.
			bits := 64
			if t := strings.ToLower(c.fields[i].Type); t == "float" || t == "real" {
				bits = 32
			}
			if n, err := strconv.ParseFloat(*cell, bits); err == nil {
				*cell = strconv.FormatFloat(n, 'g', -1, 64)
			}
		}
		row[i] = cell
	}
	encoded, err := json.Marshal(row)
	if err != nil {
		return errors.New("无法生成同步校验摘要")
	}
	addRowFingerprint(&c.sum, encoded)
	return nil
}

func (c *copyCheck) verify(ctx context.Context, tx *sql.Tx, kind string, target table, count int64, batch []any) error {
	// Project source order explicitly. Row order is immaterial, and duplicate
	// rows contribute separately to the same multiset digest used by backups.
	cols := make([]string, len(c.fields))
	values := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i, f := range c.fields {
		cols[i] = identifier(kind, f.Name)
		ptrs[i] = &values[i]
	}
	const msg = "目标表回读失败，请检查读取权限和连接"
	stmt := "SELECT " + strings.Join(cols, ",") + " FROM " + qualified(kind, target)
	var args []any
	if batch != nil {
		where, keys, err := c.batchFilter(kind, batch)
		if err != nil {
			return err
		}
		stmt += where
		args = keys
	}
	rows, err := tx.QueryContext(ctx, stmt, args...)
	if err != nil {
		return syncFailure(msg, err)
	}
	defer rows.Close()
	actual := copyCheck{fields: c.fields}
	var seen int64
	for rows.Next() {
		seen++
		if seen > count {
			return errors.New("目标行数校验失败")
		}
		if err := rows.Scan(ptrs...); err != nil {
			return syncFailure(msg, err)
		}
		if err := actual.add(values); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return syncFailure(msg, err)
	}
	if seen != count {
		return errors.New("目标行数校验失败")
	}
	if actual.sum != c.sum {
		return errors.New("目标表回读值与同步数据不一致，请核查字段类型、精度和编码")
	}
	return nil
}

// Restrict incremental verification to the exact source keys just written.
// Reading a whole cursor range would include unrelated pre-existing target
// rows. The copy batch already bounds both the keys and parameter count.
func (c *copyCheck) batchFilter(kind string, batch []any) (string, []any, error) {
	var keys []string
	var indexes []int
	for i, f := range c.fields {
		if f.Primary {
			keys = append(keys, identifier(kind, f.Name))
			indexes = append(indexes, i)
		}
	}
	width := len(c.fields)
	if len(keys) == 0 || len(batch) == 0 || len(batch)%width != 0 {
		return "", nil, errors.New("增量回读缺少完整主键")
	}
	args := make([]any, 0, len(keys)*(len(batch)/width))
	values := make([]string, 0, len(batch)/width)
	for start := 0; start < len(batch); start += width {
		params := make([]string, len(keys))
		for j, index := range indexes {
			key := batch[start+index]
			if key == nil {
				return "", nil, errors.New("增量回读主键为空")
			}
			params[j] = marker(kind, len(args)+1)
			args = append(args, key)
		}
		value := strings.Join(params, ",")
		if len(keys) > 1 {
			value = "(" + value + ")"
		}
		values = append(values, value)
	}
	return " WHERE (" + strings.Join(keys, ",") + ") IN (" + strings.Join(values, ",") + ")", args, nil
}
