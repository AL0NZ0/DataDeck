package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// The explorer already has MySQL's full COLUMN_TYPE. PostgreSQL's data_type
// omits precision and scale, so fetch the formatted types once per selected
// table, without changing the stored signature of older sync jobs.
func checkClickHousePrecision(ctx context.Context, dst *source, p *copyPlan) error {
	types := make(map[string]string, len(p.To.Fields))
	if dst.Info.Kind == "postgres" {
		const query = `SELECT attname,pg_catalog.format_type(atttypid,atttypmod)
			FROM pg_catalog.pg_attribute WHERE attrelid=$1::regclass AND attnum>0 AND NOT attisdropped`
		const msg = "无法核查 PostgreSQL 目标列精度"
		rows, err := dst.db.QueryContext(ctx, query, qualified("postgres", p.To))
		if err != nil {
			return syncFailure(msg, err)
		}
		defer rows.Close()
		for rows.Next() {
			var name, typ string
			if err := rows.Scan(&name, &typ); err != nil {
				return syncFailure(msg, err)
			}
			types[name] = typ
		}
		if err := rows.Err(); err != nil {
			return syncFailure(msg, err)
		}
	} else {
		for _, f := range p.To.Fields {
			types[f.Name] = f.Type
		}
	}
	d := ddlDialect{from: "clickhouse", to: dst.Info.Kind}
	for _, f := range p.From.Fields {
		switch typeFamily(f.Type) {
		case "int", "decimal", "float", "date":
			need, err := d.typeSQL(ddlColumn{Type: f.Type})
			if err != nil || !clickHousePrecisionFits(need, types[f.Name], d.to) {
				return fmt.Errorf("字段 %s 的目标类型、数值范围或时间精度不足，源类型 %s 需要 %s 或兼容的无损类型", f.Name, f.Type, need)
			}
		}
	}
	return nil
}

// Compare the target-dialect type produced by the DDL mapper to the actual
// target. Equal type families alone allow rounding, truncation and sign loss.
func clickHousePrecisionFits(mapped, actual, kind string) bool {
	want := typeParts.FindStringSubmatch(strings.ToLower(mapped))
	have := typeParts.FindStringSubmatch(strings.ToLower(actual))
	if want == nil || have == nil {
		return false
	}
	switch want[1] {
	case "numeric", "decimal":
		if have[1] != want[1] || have[3] != "" {
			return false
		}
		if kind == "postgres" && have[2] == "" {
			return true // Unconstrained NUMERIC.
		}
		var p, s, targetP, targetS int
		_, srcErr := fmt.Sscanf(want[2], "(%d,%d)", &p, &s)
		_, dstErr := fmt.Sscanf(have[2], "(%d,%d)", &targetP, &targetS)
		return srcErr == nil && dstErr == nil && targetS >= s && targetP-targetS >= p-s
	case "date":
		return have[1] == "date"
	case "timestamp", "datetime":
		// ClickHouse instants are written in UTC. A MySQL TIMESTAMP performs
		// implicit session conversions and has a narrower range than DATETIME.
		if have[1] != want[1] {
			return false
		}
		precision := func(args string, fallback int) int {
			if args == "" {
				return fallback
			}
			var n int
			if _, err := fmt.Sscanf(args, "(%d)", &n); err != nil {
				return -1
			}
			return n
		}
		defaultPrecision := 0
		if kind == "postgres" {
			defaultPrecision = 6
		}
		return precision(have[2], defaultPrecision) >= precision(want[2], 0)
	case "real", "float", "double precision", "double":
		if have[2] != "" || have[3] != "" {
			return false // MySQL FLOAT(M,D) and DOUBLE(M,D) round on assignment.
		}
		return have[1] == want[1] || have[1] == "double" || have[1] == "double precision"
	default:
		bits := map[string]int{"tinyint": 8, "smallint": 16, "mediumint": 24, "int": 32, "integer": 32, "bigint": 64}
		src, dst := bits[want[1]], bits[have[1]]
		if src == 0 || dst == 0 {
			return false
		}
		if want[3] == " unsigned" && have[3] == "" {
			return dst > src
		}
		return want[3] == have[3] && dst >= src
	}
}

// The source is not transactional. Fingerprint the actual parameters as they
// are copied, never a second read of a potentially different ClickHouse table.
type clickHouseCopyCheck struct {
	fields []field
	sum    [32]byte
}

func newClickHouseCopyCheck(fields []field) *clickHouseCopyCheck {
	cols := slices.Clone(fields)
	for i, f := range cols {
		switch typeFamily(f.Type) {
		case "int":
			// PostgreSQL can return UInt64 as exact NUMERIC with trailing zeros.
			cols[i].Type = "decimal"
		case "date":
			switch clickHouseTypeBase(f.Type) {
			case "date", "date32":
				cols[i].Type = "date"
			default:
				cols[i].Type = "timestamptz"
			}
		}
	}
	return &clickHouseCopyCheck{fields: cols}
}

func (c *clickHouseCopyCheck) add(values []any) error {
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
		row[i] = cell
	}
	encoded, err := json.Marshal(row)
	if err != nil {
		return errors.New("无法生成同步校验摘要")
	}
	addRowFingerprint(&c.sum, encoded)
	return nil
}

func (c *clickHouseCopyCheck) verify(ctx context.Context, tx *sql.Tx, kind string, target table, count int64) error {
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
	rows, err := tx.QueryContext(ctx, "SELECT "+strings.Join(cols, ",")+" FROM "+qualified(kind, target))
	if err != nil {
		return syncFailure(msg, err)
	}
	defer rows.Close()
	actual := clickHouseCopyCheck{fields: c.fields}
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
