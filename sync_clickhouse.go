package main

import (
	"context"
	"fmt"
	"slices"
)

func checkClickHousePrecision(ctx context.Context, dst *source, p *copyPlan) error {
	types, err := syncColumnTypes(ctx, dst, p.To)
	if err != nil {
		return err
	}
	d := ddlDialect{from: "clickhouse", to: dst.Info.Kind}
	for _, f := range p.From.Fields {
		switch typeFamily(f.Type) {
		case "int", "decimal", "float", "date":
			need, err := d.typeSQL(ddlColumn{Type: f.Type})
			if err != nil || !storageTypeFits(need, types[f.Name], d.to) {
				return fmt.Errorf("字段 %s 的目标类型、数值范围或时间精度不足，源类型 %s 需要 %s 或兼容的无损类型", f.Name, f.Type, need)
			}
		}
	}
	return nil
}

func newClickHouseCopyCheck(fields []field) *copyCheck {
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
	return &copyCheck{fields: cols}
}
