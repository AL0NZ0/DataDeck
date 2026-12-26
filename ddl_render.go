package main

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

type ddlTable struct {
	Name       string   `json:"name"`
	Statements []string `json:"statements"`
	Warnings   []string `json:"warnings,omitempty"`
	Columns    int      `json:"columns"`
	Indexes    int      `json:"indexes"`
	Comments   int      `json:"comments"`
	Defaults   int      `json:"defaults"`
	Primary    []string `json:"primary,omitempty"`
}
type ddlDialect struct {
	from, to    string
	noBackslash bool
}

func (d ddlDialect) quote(v string) string {
	prefix := ""
	if strings.Contains(v, "\\") && (d.to == "postgres" || d.to == "mysql" && !d.noBackslash) {
		v = strings.ReplaceAll(v, "\\", "\\\\")
		if d.to == "postgres" {
			prefix = "E"
		}
	}
	return prefix + "'" + strings.ReplaceAll(v, "'", "''") + "'"
}

func (d ddlDialect) ident(v string) (string, error) {
	if v == "" || strings.ContainsRune(v, 0) || !utf8.ValidString(v) {
		return "", errors.New("无效的数据库标识符")
	}
	if d.to == "postgres" && len(v) > 63 || d.to == "mysql" && utf8.RuneCountInString(v) > 64 {
		return "", fmt.Errorf("标识符 %s 超出目标库长度限制", v)
	}
	return identifier(d.to, v), nil
}

var (
	typeParts      = regexp.MustCompile(`^([a-z][a-z0-9 ]*?)(\([0-9]+(?:,[0-9]+)?\))?( unsigned| with time zone| without time zone)?$`)
	charsetName    = regexp.MustCompile(`^[a-zA-Z0-9_]+$`)
	numberLiteral  = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$`)
	stringLiteral  = regexp.MustCompile(`^'((?:[^']|'')*)'(?:::[a-zA-Z][a-zA-Z0-9 ]*(?:\([0-9]+(?:,[0-9]+)?\))?)?$`)
	timeDefault    = regexp.MustCompile(`(?i)^current_timestamp(?:\(([0-6]?)\))?$`)
	updateTime     = regexp.MustCompile(`(?i)(?:^| )on update (current_timestamp(?:\([0-6]?\))?)$`)
	clickHouseZone = regexp.MustCompile(`^'[a-z0-9_+.-]+(?:/[a-z0-9_+.-]+)*'$`)
)

func (d ddlDialect) typeSQL(c ddlColumn) (string, error) {
	if d.from == "clickhouse" {
		return d.clickHouseTypeSQL(c)
	}
	t := strings.ToLower(c.Type)
	m := typeParts.FindStringSubmatch(t)
	if m == nil {
		return "", fmt.Errorf("不支持自动映射类型 %s", c.Type)
	}
	base, args, suffix := m[1], m[2], m[3]
	switch base {
	case "integer", "int", "bigint", "smallint", "tinyint", "mediumint", "decimal", "numeric", "double precision", "double", "real", "float",
		"varchar", "character varying", "char", "character", "text", "tinytext", "mediumtext", "longtext",
		"date", "timestamp", "datetime", "time", "year", "boolean", "uuid", "bytea", "blob", "tinyblob", "mediumblob", "longblob", "binary", "varbinary", "bit", "json", "jsonb":
	default:
		return "", fmt.Errorf("不支持自动映射类型 %s", c.Type)
	}
	if d.to == d.from {
		result := strings.ToUpper(t)
		if d.to == "mysql" && c.Charset != "" {
			if !charsetName.MatchString(c.Charset) || !charsetName.MatchString(c.Collation) {
				return "", errors.New("字符集或排序规则无效")
			}
			result += " CHARACTER SET " + c.Charset + " COLLATE " + c.Collation
		}
		return result, nil
	}
	if d.to == "postgres" {
		switch base {
		case "tinyint":
			return "SMALLINT", nil
		case "smallint":
			if suffix == " unsigned" {
				return "INTEGER", nil
			}
			return "SMALLINT", nil
		case "mediumint":
			return "INTEGER", nil
		case "int", "integer":
			if suffix == " unsigned" {
				return "BIGINT", nil
			}
			return "INTEGER", nil
		case "bigint":
			return "BIGINT", nil
		case "decimal", "numeric":
			return "NUMERIC" + args, nil
		case "double":
			return "DOUBLE PRECISION", nil
		case "float":
			return "REAL", nil
		case "varchar", "char":
			return strings.ToUpper(base) + args, nil
		case "text", "longtext", "mediumtext", "tinytext":
			return "TEXT", nil
		case "binary", "varbinary", "blob", "tinyblob", "mediumblob", "longblob":
			return "BYTEA", nil
		case "datetime", "timestamp":
			if args == "" {
				args = "(0)"
			}
			return "TIMESTAMP" + args + " WITHOUT TIME ZONE", nil
		case "date", "json":
			return strings.ToUpper(base), nil
		case "time":
			return "TIME" + args, nil
		}
	}
	if d.to == "mysql" {
		switch base {
		case "smallint", "integer", "bigint", "date", "json":
			return strings.ToUpper(base), nil
		case "character varying", "character":
			if args == "" {
				return "LONGTEXT", nil
			}
			if base == "character" {
				return "CHAR" + args, nil
			}
			return "VARCHAR" + args, nil
		case "text":
			return "LONGTEXT", nil
		case "bytea":
			return "LONGBLOB", nil
		case "numeric":
			if args != "" {
				return "DECIMAL" + args, nil
			}
		case "boolean":
			return "TINYINT(1)", nil
		case "uuid":
			return "CHAR(36)", nil
		case "jsonb":
			return "JSON", nil
		case "double precision":
			return "DOUBLE", nil
		case "real":
			return "FLOAT", nil
		case "timestamp", "time":
			if suffix == " with time zone" {
				return "", errors.New("带时区的时间字段需手工确定转换规则")
			}
			if args == "" {
				args = "(6)"
			}
			if base == "time" {
				return "TIME" + args, nil
			}
			return "DATETIME" + args, nil
		}
	}
	return "", fmt.Errorf("无法无歧义转换 %s，请手工建表", c.Type)
}

// clickHouseTypeSQL maps the scalar ClickHouse types accepted by the sync
// validator onto MySQL or PostgreSQL columns. Composite, generated and wide
// integer types stay manual until their value round-trip is verified.
func (d ddlDialect) clickHouseTypeSQL(c ddlColumn) (string, error) {
	bad := fmt.Errorf("不支持自动映射类型 %s，请手工建表", c.Type)
	t := clickHouseTypeBase(c.Type)
	base, args := t, ""
	if i := strings.IndexByte(t, '('); i >= 0 {
		if !strings.HasSuffix(t, ")") {
			return "", bad
		}
		base, args = strings.TrimSpace(t[:i]), strings.TrimSpace(t[i+1:len(t)-1])
	}
	if args == "" && strings.ContainsAny(base, " \t") {
		return "", bad
	}
	split := func() []string {
		out := []string{}
		for _, p := range strings.Split(args, ",") {
			out = append(out, strings.TrimSpace(p))
		}
		return out
	}
	integer := func() (string, bool, int) {
		// returns target-neutral kind and whether it is unsigned
		switch base {
		case "int8", "uint8":
			return "8", strings.HasPrefix(base, "u"), 0
		case "int16", "uint16":
			return "16", strings.HasPrefix(base, "u"), 0
		case "int32", "uint32":
			return "32", strings.HasPrefix(base, "u"), 0
		case "int64", "uint64":
			return "64", strings.HasPrefix(base, "u"), 0
		}
		return "", false, 0
	}
	if width, unsigned, _ := integer(); width != "" {
		if args != "" {
			return "", bad
		}
		if d.to == "mysql" {
			name := map[string]string{"8": "TINYINT", "16": "SMALLINT", "32": "INT", "64": "BIGINT"}[width]
			if unsigned {
				name += " UNSIGNED"
			}
			return name, nil
		}
		if d.to == "postgres" {
			if width == "64" && unsigned {
				return "NUMERIC(20,0)", nil
			}
			name := map[string]string{"8": "SMALLINT", "16": "SMALLINT", "32": "INTEGER", "64": "BIGINT"}[width]
			if unsigned && (width == "16" || width == "32") {
				name = map[string]string{"16": "INTEGER", "32": "BIGINT"}[width]
			}
			return name, nil
		}
		return "", bad
	}
	switch base {
	case "float32", "float64":
		if args != "" {
			return "", bad
		}
		if d.to == "mysql" {
			if base == "float32" {
				return "FLOAT", nil
			}
			return "DOUBLE", nil
		}
		if d.to == "postgres" {
			if base == "float32" {
				return "REAL", nil
			}
			return "DOUBLE PRECISION", nil
		}
	case "bool", "boolean":
		if args != "" {
			return "", bad
		}
		if d.to == "mysql" {
			return "TINYINT(1)", nil
		}
		if d.to == "postgres" {
			return "BOOLEAN", nil
		}
	case "string":
		if args != "" {
			return "", bad
		}
		if d.to == "mysql" {
			return "LONGTEXT", nil
		}
		if d.to == "postgres" {
			return "TEXT", nil
		}
	case "enum8", "enum16":
		if !strings.HasPrefix(args, "'") {
			return "", bad
		}
		if d.to == "mysql" {
			return "LONGTEXT", nil
		}
		if d.to == "postgres" {
			return "TEXT", nil
		}
	case "ipv4", "ipv6":
		if args != "" {
			return "", bad
		}
		if d.to == "mysql" || d.to == "postgres" {
			return "VARCHAR(45)", nil
		}
	case "uuid":
		if args != "" {
			return "", bad
		}
		if d.to == "mysql" {
			return "CHAR(36)", nil
		}
		if d.to == "postgres" {
			return "UUID", nil
		}
	case "date", "date32":
		if args != "" {
			return "", bad
		}
		if d.to == "mysql" || d.to == "postgres" {
			return "DATE", nil
		}
	case "datetime", "datetime64":
		precision := "0"
		var zone []string
		if args != "" {
			zone = split()
		}
		if base == "datetime64" {
			precision = "3"
			if len(zone) > 0 {
				precision, zone = zone[0], zone[1:]
			}
			if len(precision) != 1 || precision[0] < '0' || precision[0] > '9' {
				return "", bad
			}
		}
		// The driver returns the instant in the column's zone. The copy
		// normalizes it to UTC instead of interpolating a zone into target DDL.
		if len(zone) > 1 || len(zone) == 1 && !clickHouseZone.MatchString(zone[0]) {
			return "", bad
		}
		if precision > "6" {
			return "", fmt.Errorf("时间精度 %s 超过目标库 6 位，请手工建表", precision)
		}
		if d.to == "mysql" {
			if precision == "0" {
				return "DATETIME", nil
			}
			return "DATETIME(" + precision + ")", nil
		}
		if d.to == "postgres" {
			if precision == "0" {
				return "TIMESTAMP WITHOUT TIME ZONE", nil
			}
			return "TIMESTAMP(" + precision + ") WITHOUT TIME ZONE", nil
		}
	}
	if strings.HasPrefix(base, "decimal") {
		parts := split()
		precision, scale := 0, 0
		var err error
		switch base {
		case "decimal":
			if len(parts) != 2 {
				return "", bad
			}
			precision, err = strconv.Atoi(parts[0])
			if err != nil {
				return "", bad
			}
			scale, err = strconv.Atoi(parts[1])
			if err != nil {
				return "", bad
			}
		case "decimal32", "decimal64", "decimal128", "decimal256":
			if len(parts) != 1 {
				return "", bad
			}
			precision = map[string]int{"decimal32": 9, "decimal64": 18, "decimal128": 38, "decimal256": 76}[base]
			scale, err = strconv.Atoi(parts[0])
			if err != nil {
				return "", bad
			}
		default:
			return "", bad
		}
		if precision < 1 || scale < 0 || scale > precision || precision > 76 {
			return "", bad
		}
		if d.to == "mysql" {
			if precision > 65 || scale > 30 {
				return "", fmt.Errorf("Decimal 精度 %d,%d 超出 MySQL 上限，请手工建表", precision, scale)
			}
			return fmt.Sprintf("DECIMAL(%d,%d)", precision, scale), nil
		}
		if d.to == "postgres" {
			return fmt.Sprintf("NUMERIC(%d,%d)", precision, scale), nil
		}
	}
	return "", bad
}

// Source expressions are never concatenated as executable SQL. Parse only
// supported constants and built-ins and re-encode them with the target dialect.
func (d ddlDialect) defaultSQL(c ddlColumn, typ string) (string, error) {
	if c.Auto {
		if typeFamily(c.Type) != "int" {
			return "", errors.New("自增列必须为整数")
		}
		if d.to == "postgres" {
			return " GENERATED BY DEFAULT AS IDENTITY", nil
		}
		if d.to == "mysql" {
			return " AUTO_INCREMENT", nil
		}
		return "", errors.New("不支持的自增类型")
	}
	if !c.Default.Valid {
		return "", nil
	}
	raw := c.Default.String
	family := typeFamily(c.Type)
	literal := func(s string) string {
		v := d.quote(s)
		if d.to == "mysql" && (strings.Contains(typ, "TEXT") || strings.Contains(typ, "BLOB") || typ == "JSON") {
			v = "(" + v + ")"
		}
		return " DEFAULT " + v
	}
	if d.from == "mysql" && !strings.Contains(strings.ToLower(c.Extra), "default_generated") {
		if family == "int" || family == "decimal" || family == "float" {
			if !numberLiteral.MatchString(raw) {
				return "", errors.New("数值默认值无效")
			}
			return " DEFAULT " + raw, nil
		}
		if family == "binary" || strings.HasPrefix(c.Type, "bit") {
			return "", errors.New("二进制默认值需要手工确认")
		}
		if family != "date" || !timeDefault.MatchString(raw) {
			return literal(raw), nil
		}
	}
	v := strings.TrimSpace(raw)
	if m := stringLiteral.FindStringSubmatch(v); m != nil {
		if family == "binary" {
			return "", errors.New("二进制默认值需要手工确认")
		}
		return literal(strings.ReplaceAll(m[1], "''", "'")), nil
	}
	if numberLiteral.MatchString(v) {
		return " DEFAULT " + v, nil
	}
	if strings.HasPrefix(v, "(") && strings.HasSuffix(v, ")") && numberLiteral.MatchString(v[1:len(v)-1]) {
		return " DEFAULT " + v[1:len(v)-1], nil
	}
	switch strings.ToUpper(v) {
	case "TRUE", "FALSE", "NULL":
		return " DEFAULT " + strings.ToUpper(v), nil
	case "CURRENT_DATE", "CURDATE()":
		if d.to == "mysql" {
			return " DEFAULT (CURRENT_DATE)", nil
		}
		return " DEFAULT CURRENT_DATE", nil
	case "NOW()", "CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP()":
		if d.to == "mysql" && strings.HasPrefix(typ, "DATETIME(") {
			return " DEFAULT CURRENT_TIMESTAMP" + strings.TrimPrefix(typ, "DATETIME"), nil
		}
		return " DEFAULT CURRENT_TIMESTAMP", nil
	}
	if timeDefault.MatchString(v) {
		return " DEFAULT " + strings.ToUpper(v), nil
	}
	return "", errors.New("默认表达式无法安全转换，请手工建表")
}

// Reuse the same identifier, type and literal checks for CREATE and ALTER.
func (d ddlDialect) columnSQL(name string, c ddlColumn, out *ddlTable) (def, comment string, err error) {
	key, err := d.ident(c.Name)
	if err != nil {
		return "", "", err
	}
	typ, err := d.typeSQL(c)
	if err != nil {
		return "", "", fmt.Errorf("列 %s：%w", c.Name, err)
	}
	def = key + " " + typ
	if c.NotNull {
		def += " NOT NULL"
	} else if d.to == "mysql" {
		def += " NULL"
	}
	value, err := d.defaultSQL(c, typ)
	if err != nil {
		return "", "", fmt.Errorf("列 %s：%w", c.Name, err)
	}
	def += value
	if value != "" {
		out.Defaults++
	}
	if c.Auto && d.to == "postgres" {
		out.Warnings = append(out.Warnings, c.Name+" 使用 BY DEFAULT 身份列。同步写入显式 ID 后，独立写入前需校准目标序列。")
	}
	if d.from == "mysql" && strings.Contains(strings.ToLower(c.Extra), "on update") {
		update := updateTime.FindStringSubmatch(c.Extra)
		if d.to != "mysql" || update == nil {
			return "", "", fmt.Errorf("列 %s 的 ON UPDATE 无法在目标库复现，请手工建表", c.Name)
		}
		def += " ON UPDATE " + strings.ToUpper(update[1])
	}
	if d.from == "mysql" && d.to == "postgres" && strings.Contains(c.Type, "unsigned") {
		out.Warnings = append(out.Warnings, c.Name+" 转为有符号类型，请核对范围，特别是 BIGINT 上限。")
	}
	if d.from == "clickhouse" && d.to == "postgres" && clickHouseTypeBase(c.Type) == "uint64" {
		out.Warnings = append(out.Warnings, c.Name+" 为无符号 64 位整数，转为 NUMERIC(20,0)，请核对下游读写。")
	}
	if c.Comment != "" {
		out.Comments++
		switch d.to {
		case "postgres":
			comment = "COMMENT ON COLUMN " + name + "." + key + " IS " + d.quote(c.Comment)
		case "mysql":
			if utf8.RuneCountInString(c.Comment) > 1024 {
				return "", "", fmt.Errorf("列 %s 注释超出 MySQL 1024 字符限制", c.Name)
			}
			def += " COMMENT " + d.quote(c.Comment)
		default:
			return "", "", errors.New("目标库不支持字段注释")
		}
	}
	return def, comment, nil
}

func (d ddlDialect) render(t table, shape ddlShape) (ddlTable, error) {
	out := ddlTable{Name: tableTitle(t.Namespace, t.Name), Columns: len(shape.Columns)}
	if _, err := d.ident(t.Name); err != nil {
		return out, err
	}
	if t.Namespace != "" {
		if _, err := d.ident(t.Namespace); err != nil {
			return out, err
		}
	}
	name := qualified(d.to, t)
	var defs, comments, post []string
	for _, c := range shape.Columns {
		def, comment, err := d.columnSQL(name, c, &out)
		if err != nil {
			return out, err
		}
		if comment != "" {
			comments = append(comments, comment)
		}
		defs = append(defs, def)
	}
	for _, ix := range shape.Indexes {
		if ix.Primary {
			for _, part := range ix.Parts {
				if !part.Include {
					out.Primary = append(out.Primary, part.Name)
				}
			}
		} else {
			out.Indexes++
		}
		sql, inline, err := d.indexSQL(name, ix)
		if err != nil {
			return out, fmt.Errorf("索引 %s：%w", ix.Name, err)
		}
		if inline {
			defs = append(defs, sql)
		} else {
			post = append(post, sql)
		}
	}
	stmt := "CREATE TABLE " + name + " (\n  " + strings.Join(defs, ",\n  ") + "\n)"
	if d.to == "mysql" {
		stmt += " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
	}
	out.Statements = append([]string{stmt}, post...)
	out.Statements = append(out.Statements, comments...)
	if d.from == "clickhouse" {
		out.Warnings = append(out.Warnings, "ClickHouse 的排序键不是唯一约束，未生成主键或二级索引。")
		for _, c := range shape.Columns {
			base := clickHouseTypeBase(c.Type)
			if strings.HasPrefix(base, "datetime") {
				out.Warnings = append(out.Warnings, "时间字段将按 UTC 写入目标库，请核对目标库会话时区。")
				break
			}
		}
	}
	return out, nil
}

func (d ddlDialect) indexSQL(name string, ix ddlIndex) (string, bool, error) {
	quoted, err := d.ident(ix.Name)
	if err != nil {
		return "", false, err
	}
	if ix.Invisible && d.to != "mysql" || ix.NullsEqual && d.to != "postgres" {
		return "", false, errors.New("目标引擎不支持该索引特性")
	}
	var parts, include []string
	for _, p := range ix.Parts {
		part, err := d.ident(p.Name)
		if err != nil {
			return "", false, err
		}
		if p.Include {
			if d.to != "postgres" {
				return "", false, errors.New("目标引擎不支持 INCLUDE")
			}
			include = append(include, part)
			continue
		}
		if p.Prefix != 0 {
			if d.to != "mysql" || p.Prefix < 0 {
				return "", false, errors.New("前缀索引需要手工转换")
			}
			part += fmt.Sprintf("(%d)", p.Prefix)
		}
		if p.Desc {
			part += " DESC"
		}
		if d.from == "postgres" && p.NullsFirst != p.Desc {
			if d.to != "postgres" {
				return "", false, errors.New("无法转换 NULL 排序规则")
			}
			if p.NullsFirst {
				part += " NULLS FIRST"
			} else {
				part += " NULLS LAST"
			}
		}
		parts = append(parts, part)
	}
	if len(parts) == 0 {
		return "", false, errors.New("索引列为空")
	}
	body := " (" + strings.Join(parts, ", ") + ")"
	if len(include) > 0 {
		body += " INCLUDE (" + strings.Join(include, ", ") + ")"
	}
	if ix.NullsEqual {
		body += " NULLS NOT DISTINCT"
	}
	if ix.Primary {
		return "PRIMARY KEY" + body, true, nil
	}
	unique := ""
	if ix.Unique {
		unique = "UNIQUE "
	}
	switch d.to {
	case "mysql":
		if ix.Method == "fulltext" {
			unique = "FULLTEXT "
		} else if ix.Method != "btree" {
			return "", false, errors.New("目标引擎不支持该索引方法")
		}
		if ix.Invisible {
			body += " INVISIBLE"
		}
		return unique + "KEY " + quoted + body, true, nil
	case "sqlite":
		if strings.HasPrefix(ix.Name, "sqlite_autoindex_") {
			return "UNIQUE" + body, true, nil
		}
	}
	method := ""
	if ix.Method != "btree" {
		if d.to != "postgres" || !slices.Contains([]string{"hash", "gin", "gist", "brin", "spgist"}, ix.Method) {
			return "", false, errors.New("索引方法不兼容")
		}
		method = " USING " + ix.Method
	}
	return "CREATE " + unique + "INDEX " + quoted + " ON " + name + method + body, false, nil
}
