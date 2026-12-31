package main

import (
	"context"
	"errors"
	"slices"
)

// Keep this detail local to an attempt. Job signatures must remain compatible
// with existing jobs, and the schema explorer intentionally omits modifiers.
type syncTargetColumn struct {
	name, typ, extra, collation string
	pk                          int
	notNull                     bool
}

var errSyncShapeChanged = errors.New("目标表结构已变化，请重新预检后再同步")

func readSyncTarget(ctx context.Context, db syncReader, kind string, t table) ([]syncTargetColumn, error) {
	var query string
	name := qualified(kind, t)
	switch kind {
	case "postgres":
		// Include modifiers, even for partition roots and types that cannot
		// be reproduced by the DDL generator. INCLUDE columns are not keys.
		query = `SELECT a.attname,c.data_type,pg_catalog.format_type(a.atttypid,a.atttypmod),
			coalesce((SELECT k.pos FROM pg_catalog.pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(num,pos)
				WHERE i.indrelid=a.attrelid AND i.indisprimary AND k.pos<=i.indnkeyatts AND k.num=a.attnum),0),
			a.attnotnull,a.attidentity::text||a.attgenerated::text,a.attcollation::text,
			a.attgenerated<>'' OR a.attidentity='a'
			FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class r ON r.oid=a.attrelid
			JOIN pg_catalog.pg_namespace n ON n.oid=r.relnamespace
			LEFT JOIN information_schema.columns c ON c.table_schema=n.nspname AND c.table_name=r.relname AND c.column_name=a.attname
			WHERE a.attrelid=$1::regclass AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`
	case "mysql":
		name = t.Name
		query = `SELECT c.column_name,c.column_type,c.column_type,coalesce(i.seq_in_index,0),c.is_nullable='NO',
			c.extra,coalesce(c.collation_name,''),coalesce(c.generation_expression,'')<>''
			FROM information_schema.columns c LEFT JOIN information_schema.statistics i
			ON i.table_schema=c.table_schema AND i.table_name=c.table_name AND i.column_name=c.column_name AND i.index_name='PRIMARY'
			WHERE c.table_schema=DATABASE() AND BINARY c.table_name=BINARY ? ORDER BY c.ordinal_position`
	case "sqlite":
		name = t.Name
		query = `SELECT name,type,type,pk,"notnull",'','',hidden<>0 FROM pragma_table_xinfo(?) ORDER BY cid`
	default:
		return nil, errSyncShapeChanged
	}
	const msg = "无法复核目标表字段和主键"
	rows, err := db.QueryContext(ctx, query, name)
	if err != nil {
		return nil, syncFailure(msg, err)
	}
	defer rows.Close()
	cols := make([]syncTargetColumn, 0, len(t.Fields))
	for rows.Next() {
		var col syncTargetColumn
		var base string
		var generated bool
		if err := rows.Scan(&col.name, &base, &col.typ, &col.pk, &col.notNull, &col.extra, &col.collation, &generated); err != nil {
			return nil, syncFailure(msg, err)
		}
		if len(cols) >= len(t.Fields) || generated || t.Fields[len(cols)] != (field{Name: col.name, Type: base, Primary: col.pk > 0}) {
			return nil, errSyncShapeChanged
		}
		cols = append(cols, col)
	}
	if err := rows.Err(); err != nil {
		return nil, syncFailure(msg, err)
	}
	if len(cols) == 0 || len(cols) != len(t.Fields) {
		return nil, errSyncShapeChanged
	}
	return cols, nil
}

func (p copyPlan) targetTypes() map[string]string {
	m := make(map[string]string, len(p.target))
	for _, col := range p.target {
		m[col.name] = col.typ
	}
	return m
}

func (p copyPlan) verifyTarget(ctx context.Context, db syncReader, kind string) error {
	current, err := readSyncTarget(ctx, db, kind, p.To)
	if err != nil {
		return err
	}
	if !slices.Equal(current, p.target) {
		return errSyncShapeChanged
	}
	return nil
}
