package main

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var fixedDecimalType = regexp.MustCompile(`^(?:decimal(?:v[23])?|numeric)\s*\(\s*([0-9]+)\s*(?:,\s*(-?[0-9]+)\s*)?\)\s*(unsigned)?$`)

// Use the catalog declaration bound to the approval. In particular, the
// PostgreSQL explorer only supplies "numeric", without its type modifiers.
// Preview, submission and execution all build a fresh plan through this path.
func (c changePlan) bindDecimals(kind string, t table, shape ddlShape) error {
	if kind == "sqlite" {
		return nil
	}
	types := make(map[string]string, len(t.Fields))
	if relationalSync(kind) {
		for _, col := range shape.Columns {
			types[col.Name] = col.Type
		}
	} else {
		for _, f := range t.Fields {
			types[f.Name] = f.Type
		}
	}
	bind := func(names []string, args []any) error {
		for i, name := range names {
			if args[i] == nil {
				continue
			}
			typ := clickHouseTypeBase(types[name])
			if typ == "" {
				return changedTarget
			}
			if kind == "postgres" && typ == "numeric" {
				continue // no declared precision or scale
			}
			if typeFamily(typ) != "decimal" && !strings.HasPrefix(typ, "decimalv") {
				continue
			}
			if kind == "clickhouse" {
				// Reuse the scalar mapping for Decimal32/64/128/256 aliases.
				mapped, _ := (ddlDialect{from: "clickhouse", to: "postgres"}).clickHouseTypeSQL(ddlColumn{Type: typ})
				typ = strings.ToLower(mapped)
			}
			m := fixedDecimalType.FindStringSubmatch(typ)
			if m == nil {
				return fmt.Errorf("无法核实字段 %s 的定点数精度，已停止变更", name)
			}
			precision, err := strconv.Atoi(m[1])
			scale := 0
			if err == nil && m[2] != "" {
				scale, err = strconv.Atoi(m[2])
			}
			if err != nil || precision < 1 || precision > 1000 || scale < -1000 || scale > 1000 {
				return fmt.Errorf("无法核实字段 %s 的定点数精度，已停止变更", name)
			}
			raw, _ := args[i].(string)
			exact, ok := exactChangeDecimal(raw, precision, scale, m[3] != "")
			if !ok {
				return fmt.Errorf("字段 %s 仅接受可精确表示的 %s 数值，请核对格式、范围和小数位数", name, strings.ToUpper(typ))
			}
			args[i] = exact
		}
		return nil
	}
	if err := bind(c.columns, c.values); err != nil {
		return err
	}
	return bind(c.predicates, c.filters)
}

// Compare the first and last non-zero digit positions with the column's
// allowed window. Never pass through floating point or allocate an exponent-
// sized buffer. Only expand a bounded value after it is known to fit.
func exactChangeDecimal(raw string, precision, scale int, unsigned bool) (string, bool) {
	raw = strings.TrimSpace(raw)
	if !numberLiteral.MatchString(raw) {
		return "", false
	}
	negative := raw[0] == '-'
	raw = strings.TrimLeft(raw, "+-")
	var exp int64
	if i := strings.IndexAny(raw, "eE"); i >= 0 {
		var err error
		exp, err = strconv.ParseInt(raw[i+1:], 10, 32)
		if err != nil {
			return "", false
		}
		raw = raw[:i]
	}
	whole, fraction, _ := strings.Cut(raw, ".")
	digits := strings.TrimLeft(whole+fraction, "0")
	if digits == "" {
		return "0", true
	}
	if negative && unsigned {
		return "", false
	}
	point := int64(len(digits)-len(fraction)) + exp
	digits = strings.TrimRight(digits, "0")
	if point > int64(precision-scale) || int64(len(digits))-point > int64(scale) {
		return "", false
	}
	switch n := int(point); {
	case n <= 0:
		digits = "0." + strings.Repeat("0", -n) + digits
	case n >= len(digits):
		digits += strings.Repeat("0", n-len(digits))
	default:
		digits = digits[:n] + "." + digits[n:]
	}
	if negative {
		digits = "-" + digits
	}
	return digits, true
}
