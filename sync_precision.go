package main

import (
	"context"
	"fmt"
	"strings"
)

// PostgreSQL information_schema.data_type omits scale and temporal precision.
// Fetch the modifiers at preflight without changing the persisted signatures
// of existing jobs. MySQL COLUMN_TYPE already includes them.
func syncColumnTypes(ctx context.Context, db *source, t table) (map[string]string, error) {
	types := make(map[string]string, len(t.Fields))
	if db.Info.Kind != "postgres" {
		for _, f := range t.Fields {
			types[f.Name] = f.Type
		}
		return types, nil
	}
	const query = `SELECT attname,pg_catalog.format_type(atttypid,atttypmod)
		FROM pg_catalog.pg_attribute WHERE attrelid=$1::regclass AND attnum>0 AND NOT attisdropped`
	const msg = "无法核查 PostgreSQL 字段精度"
	rows, err := db.db.QueryContext(ctx, query, qualified("postgres", t))
	if err != nil {
		return nil, syncFailure(msg, err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return nil, syncFailure(msg, err)
		}
		types[name] = typ
	}
	if err := rows.Err(); err != nil {
		return nil, syncFailure(msg, err)
	}
	return types, nil
}

func relationalSync(kind string) bool {
	return kind == "postgres" || kind == "mysql"
}

func checkSyncPrecision(ctx context.Context, src, dst *source, p copyPlan) error {
	from, err := syncColumnTypes(ctx, src, p.From)
	if err != nil {
		return err
	}
	to, err := syncColumnTypes(ctx, dst, p.To)
	if err != nil {
		return err
	}
	for _, f := range p.From.Fields {
		a, b := from[f.Name], to[f.Name]
		if a == "" || b == "" {
			return fmt.Errorf("字段 %s 的精度信息不完整，请刷新表结构", f.Name)
		}
		if !syncPrecisionFits(src.Info.Kind, dst.Info.Kind, a, b) {
			return fmt.Errorf("字段 %s 的目标范围、精度或时间语义不兼容（%s → %s），已停止同步", f.Name, a, b)
		}
	}
	return nil
}

func syncPrecisionFits(src, dst, from, to string) bool {
	from, to = strings.ToLower(from), strings.ToLower(to)
	// The same specification on the same engine has the same domain, even
	// for unusual PostgreSQL numeric scales and legacy MySQL FLOAT(M,D).
	if src == dst && from == to {
		return true
	}
	switch typeFamily(from) {
	case "int", "float":
		return storageTypeFits(from, to, dst)
	case "decimal":
		if strings.HasSuffix(to, " unsigned") && !strings.HasSuffix(from, " unsigned") {
			return false
		}
		if dst == "postgres" && to == "numeric" {
			return true
		}
		from = strings.Replace(strings.TrimSuffix(from, " unsigned"), "numeric", "decimal", 1)
		to = strings.Replace(strings.TrimSuffix(to, " unsigned"), "numeric", "decimal", 1)
		return storageTypeFits(from, to, dst)
	case "date":
		if temporalKind(from) != temporalKind(to) {
			return false
		}
	}
	// MySQL defaults to zero fractional digits, PostgreSQL to six.
	// A TIMESTAMP and a DATETIME use the same wall-clock representation
	// in the existing MySQL driver (ParseTime is off).
	if typeFamily(from) == "date" || isSyncTime(from) {
		a, b := typeParts.FindStringSubmatch(from), typeParts.FindStringSubmatch(to)
		if a == nil || b == nil || temporalKind(from) != temporalKind(to) || isSyncTime(from) != isSyncTime(to) {
			return false
		}
		if a[1] == "date" {
			return b[1] == "date"
		}
		return temporalPrecision(a[2], src) <= temporalPrecision(b[2], dst)
	}
	return true
}

func isSyncTime(typ string) bool {
	return typ == "time" || strings.HasPrefix(typ, "time(") || strings.HasPrefix(typ, "time ")
}

func temporalPrecision(args, kind string) int {
	if args == "" {
		if kind == "postgres" {
			return 6
		}
		return 0
	}
	var n int
	if _, err := fmt.Sscanf(args, "(%d)", &n); err != nil {
		return -1
	}
	return n
}

// Compare the target-dialect type produced by the DDL mapper to the actual
// target. Equal type families alone allow rounding, truncation and sign loss.
func storageTypeFits(mapped, actual, kind string) bool {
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
		return temporalPrecision(have[2], kind) >= temporalPrecision(want[2], "mysql")
	case "real", "float", "double precision", "double":
		if have[2] != "" || have[3] != "" {
			return false // MySQL FLOAT(M,D) and DOUBLE(M,D) round on assignment.
		}
		return have[1] == "double" || have[1] == "double precision" ||
			(want[1] == "real" || want[1] == "float") && (have[1] == "real" || have[1] == "float")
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
