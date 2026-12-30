package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// DDL metadata is read only for explicitly selected tables. The regular explorer
// never returns column defaults or comments, which may contain private data.
type ddlColumn struct {
	Name, Type                string
	NotNull                   bool
	Default                   sql.NullString
	Comment                   string
	Auto                      bool
	Extra, Charset, Collation string
}
type ddlPart struct {
	Name                      string
	Desc, NullsFirst, Include bool
	Prefix                    int
}
type ddlIndex struct {
	Name, Method                           string
	Primary, Unique, Invisible, NullsEqual bool
	Parts                                  []ddlPart
}
type ddlShape struct {
	Columns []ddlColumn
	Indexes []ddlIndex
}

func readShape(ctx context.Context, s *source, t table) (ddlShape, error) {
	return readShapeFrom(ctx, s.db, s.Info.Kind, t)
}

func readShapeFrom(ctx context.Context, db syncReader, kind string, t table) (ddlShape, error) {
	var shape ddlShape
	var err error
	switch kind {
	case "mysql":
		err = readMySQLShape(ctx, db, t, &shape)
	case "postgres":
		err = readPGShape(ctx, db, t, &shape)
	case "sqlite":
		err = readSQLiteShape(ctx, db, t, &shape)
	case "clickhouse":
		err = readClickHouseShape(ctx, db, t, &shape)
	case "doris":
		return shape, errors.New("SelectDB / Doris 暂不支持自动建表与结构迁移")
	case "elasticsearch":
		return shape, errors.New("Elasticsearch 暂不支持自动建表与结构迁移")
	case "mongodb", "rabbitmq", "rocketmq":
		return shape, errors.New("该引擎暂不支持自动建表与结构迁移")
	}
	if err != nil {
		return shape, err
	}
	if len(shape.Columns) == 0 || len(shape.Columns) != len(t.Fields) || len(shape.Columns) > 512 {
		return shape, errors.New("字段数量异常或超出 512 列，请核对源表权限")
	}
	for i, c := range shape.Columns {
		if c.Name != t.Fields[i].Name {
			return shape, errors.New("源表字段已变化，请刷新后重试")
		}
		if strings.ContainsRune(c.Comment, 0) || strings.ContainsRune(c.Default.String, 0) {
			return shape, fmt.Errorf("列 %s 含无法迁移的零字节", c.Name)
		}
	}
	return shape, nil
}

func (d *ddlShape) addPart(index ddlIndex, part ddlPart) {
	if len(d.Indexes) == 0 || d.Indexes[len(d.Indexes)-1].Name != index.Name {
		d.Indexes = append(d.Indexes, index)
	}
	i := &d.Indexes[len(d.Indexes)-1]
	i.Parts = append(i.Parts, part)
}

var errColumns = errors.New("无法完整读取源字段、注释和默认值，请检查元数据权限")
var errIndexes = errors.New("无法完整读取源索引，请检查版本和元数据权限")

func readMySQLShape(ctx context.Context, db syncReader, t table, d *ddlShape) error {
	rows, err := db.QueryContext(ctx, `SELECT column_name,column_type,is_nullable='NO',column_default,column_comment,
		extra,coalesce(character_set_name,''),coalesce(collation_name,''),coalesce(generation_expression,'')<>''
		FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name=? ORDER BY ordinal_position`, t.Name)
	if err != nil {
		return errColumns
	}
	defer rows.Close()
	for rows.Next() {
		var c ddlColumn
		var generated bool
		if rows.Scan(&c.Name, &c.Type, &c.NotNull, &c.Default, &c.Comment, &c.Extra, &c.Charset, &c.Collation, &generated) != nil {
			return errColumns
		}
		if generated || strings.Contains(strings.ToLower(c.Extra), "invisible") {
			return fmt.Errorf("列 %s 为生成列或隐藏列，需手工建表", c.Name)
		}
		c.Auto = strings.Contains(strings.ToLower(c.Extra), "auto_increment")
		d.Columns = append(d.Columns, c)
	}
	if rows.Err() != nil {
		return errColumns
	}
	indexes, err := db.QueryContext(ctx, `SELECT index_name,non_unique=0,index_type,coalesce(column_name,''),coalesce(collation,'A')='D',
		coalesce(sub_part,0),is_visible='NO' FROM information_schema.statistics
		WHERE table_schema=DATABASE() AND table_name=? ORDER BY index_name,seq_in_index`, t.Name)
	if err != nil {
		return errIndexes
	}
	defer indexes.Close()
	for indexes.Next() {
		var ix ddlIndex
		var part ddlPart
		if indexes.Scan(&ix.Name, &ix.Unique, &ix.Method, &part.Name, &part.Desc, &part.Prefix, &ix.Invisible) != nil {
			return errIndexes
		}
		if part.Name == "" {
			return fmt.Errorf("索引 %s 含表达式，请手工建表", ix.Name)
		}
		ix.Primary = ix.Name == "PRIMARY"
		ix.Method = strings.ToLower(ix.Method)
		d.addPart(ix, part)
	}
	if indexes.Err() != nil {
		return errIndexes
	}
	return nil
}

func readPGShape(ctx context.Context, db syncReader, t table, d *ddlShape) error {
	if t.Engine != "r" {
		return errors.New("仅支持从 PostgreSQL 普通表自动建表")
	}
	name := qualified("postgres", t)
	rows, err := db.QueryContext(ctx, `SELECT a.attname,pg_catalog.format_type(a.atttypid,a.atttypmod),a.attnotnull,
		pg_catalog.pg_get_expr(def.adbin,def.adrelid),coalesce(pg_catalog.col_description(a.attrelid,a.attnum),''),
		a.attidentity::text,a.attgenerated<>'',pg_catalog.pg_get_serial_sequence($1,a.attname) IS NOT NULL,
		ty.typnamespace='pg_catalog'::regnamespace, a.attcollation=ty.typcollation
		FROM pg_catalog.pg_attribute a
		JOIN pg_catalog.pg_type ty ON ty.oid=a.atttypid
		LEFT JOIN pg_catalog.pg_attrdef def ON def.adrelid=a.attrelid AND def.adnum=a.attnum
		WHERE a.attrelid=$1::regclass AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`, name)
	if err != nil {
		return errColumns
	}
	defer rows.Close()
	for rows.Next() {
		var c ddlColumn
		var generated, owned, builtin, defaultCollation bool
		if rows.Scan(&c.Name, &c.Type, &c.NotNull, &c.Default, &c.Comment, &c.Extra, &generated, &owned, &builtin, &defaultCollation) != nil {
			return errColumns
		}
		if generated || !builtin || !defaultCollation {
			return fmt.Errorf("列 %s 使用生成表达式、自定义类型或指定排序规则，需手工建表", c.Name)
		}
		c.Auto = c.Extra != "" || (owned && strings.HasPrefix(c.Default.String, "nextval(") && strings.HasSuffix(c.Default.String, "'::regclass)"))
		d.Columns = append(d.Columns, c)
	}
	if rows.Err() != nil {
		return errColumns
	}
	indexes, err := db.QueryContext(ctx, `SELECT idx.relname,i.indisprimary,i.indisunique,am.amname,coalesce(a.attname,''),
		(i.indoption[k.pos] & 1)<>0, (i.indoption[k.pos] & 2)<>0,k.pos>=i.indnkeyatts,
		coalesce((to_jsonb(i)->>'indnullsnotdistinct')::boolean,false),
		i.indpred IS NOT NULL OR i.indexprs IS NOT NULL OR NOT i.indisvalid OR i.indisexclusion
		  OR NOT i.indimmediate OR (k.pos<i.indnkeyatts AND (NOT op.opcdefault OR i.indcollation[k.pos]<>a.attcollation))
		FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class idx ON idx.oid=i.indexrelid
		JOIN pg_catalog.pg_am am ON am.oid=idx.relam
		CROSS JOIN LATERAL generate_series(0,i.indnatts-1) AS k(pos)
		LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[k.pos]
		LEFT JOIN pg_catalog.pg_opclass op ON op.oid=i.indclass[k.pos]
		WHERE i.indrelid=$1::regclass ORDER BY idx.relname,k.pos`, name)
	if err != nil {
		return errIndexes
	}
	defer indexes.Close()
	for indexes.Next() {
		var ix ddlIndex
		var p ddlPart
		var unsupported bool
		var desc, first sql.NullBool
		if indexes.Scan(&ix.Name, &ix.Primary, &ix.Unique, &ix.Method, &p.Name, &desc, &first, &p.Include, &ix.NullsEqual, &unsupported) != nil {
			return errIndexes
		}
		if p.Name == "" || unsupported {
			return fmt.Errorf("索引 %s 含表达式、条件、非默认操作符或特殊约束，需手工建表", ix.Name)
		}
		p.Desc, p.NullsFirst = desc.Bool, first.Bool
		d.addPart(ix, p)
	}
	if indexes.Err() != nil {
		return errIndexes
	}
	return nil
}

func readSQLiteShape(ctx context.Context, db syncReader, t table, d *ddlShape) error {
	rows, err := db.QueryContext(ctx, `SELECT name,type,"notnull",dflt_value,pk,hidden FROM pragma_table_xinfo(?) ORDER BY cid`, t.Name)
	if err != nil {
		return errColumns
	}
	defer rows.Close()
	pk := make([]ddlPart, len(t.Fields))
	for rows.Next() {
		var c ddlColumn
		var order, hidden int
		if rows.Scan(&c.Name, &c.Type, &c.NotNull, &c.Default, &order, &hidden) != nil || hidden != 0 || order > len(pk) {
			return errColumns
		}
		if order > 0 {
			pk[order-1] = ddlPart{Name: c.Name}
		}
		d.Columns = append(d.Columns, c)
	}
	if rows.Err() != nil {
		return errColumns
	}
	for _, part := range pk {
		if part.Name != "" {
			d.addPart(ddlIndex{Name: "PRIMARY", Primary: true, Unique: true, Method: "btree"}, part)
		}
	}
	indexes, err := db.QueryContext(ctx, `SELECT i.name,i."unique",i.partial,coalesce(x.name,''),x.desc,x.coll
		FROM pragma_index_list(?) i JOIN pragma_index_xinfo(i.name) x
		WHERE i.origin<>'pk' AND x.key=1 ORDER BY i.name,x.seqno`, t.Name)
	if err != nil {
		return errIndexes
	}
	defer indexes.Close()
	for indexes.Next() {
		ix := ddlIndex{Method: "btree"}
		var p ddlPart
		var partial bool
		var coll string
		if indexes.Scan(&ix.Name, &ix.Unique, &partial, &p.Name, &p.Desc, &coll) != nil {
			return errIndexes
		}
		if partial || p.Name == "" || coll != "BINARY" {
			return fmt.Errorf("不支持复制特殊索引 %s", ix.Name)
		}
		d.addPart(ix, p)
	}
	if indexes.Err() != nil {
		return errIndexes
	}
	return nil
}

func readClickHouseShape(ctx context.Context, db syncReader, t table, d *ddlShape) error {
	rows, err := db.QueryContext(ctx, `SELECT name,type,comment,default_kind,default_expression
		FROM system.columns WHERE database=currentDatabase() AND table=? ORDER BY position`, t.Name)
	if err != nil {
		return errColumns
	}
	defer rows.Close()
	for rows.Next() {
		var c ddlColumn
		var kind, expr string
		if rows.Scan(&c.Name, &c.Type, &c.Comment, &kind, &expr) != nil {
			return errColumns
		}
		switch kind {
		case "", "DEFAULT":
		case "MATERIALIZED", "ALIAS", "EPHEMERAL":
			return fmt.Errorf("列 %s 为 %s 列，请手工建表", c.Name, kind)
		default:
			return fmt.Errorf("列 %s 含无法识别的默认值类型，请手工建表", c.Name)
		}
		if kind == "DEFAULT" && strings.TrimSpace(expr) != "" {
			c.Default = sql.NullString{String: expr, Valid: true}
		}
		c.NotNull = !clickHouseNullable(c.Type)
		d.Columns = append(d.Columns, c)
	}
	if rows.Err() != nil {
		return errColumns
	}
	return nil
}

// clickHouseNullable reports whether the outer Nullable wrapper is present,
// looking through LowCardinality wrappers.
func clickHouseNullable(typ string) bool {
	t := strings.ToLower(strings.TrimSpace(typ))
	for {
		if _, ok := unwrapClickHouseWrapper(t, "nullable("); ok {
			return true
		}
		inner, ok := unwrapClickHouseWrapper(t, "lowcardinality(")
		if !ok {
			return false
		}
		t = inner
	}
}
