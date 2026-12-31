package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

type schemaChange struct {
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	Source string `json:"source"`
	Target string `json:"target"`
	Action string `json:"action"`
}

type schemaReport struct {
	Changes    []schemaChange `json:"changes"`
	Statements []string       `json:"statements"`
	Warnings   []string       `json:"warnings"`
	// Include even identical columns in the approval digest, but never expose
	// unchanged defaults or comments in the response.
	Digest [32]byte `json:"-"`
	target ddlShape
}

func compareSchema(ctx context.Context, src, dst *source, from, to table, d ddlDialect) (schemaReport, error) {
	if from.View || to.View || d.from != src.Info.Kind || d.to != dst.Info.Kind {
		return schemaReport{}, errors.New("请核对两端的数据库类型和表")
	}
	a, err := readShape(ctx, src, from)
	if err != nil {
		return schemaReport{}, fmt.Errorf("读取源表结构失败：%w", err)
	}
	b, err := readShape(ctx, dst, to)
	if err != nil {
		return schemaReport{}, fmt.Errorf("读取目标表结构失败：%w", err)
	}
	// Unlike MySQL, PostgreSQL and SQLite share index names across tables.
	occupied := func(index string) (bool, error) {
		var exists bool
		var err error
		switch d.to {
		case "postgres":
			err = dst.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_class c
				 JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
				 WHERE n.nspname=$1 AND c.relname=$2)`, to.Namespace, index).Scan(&exists)
		case "sqlite":
			err = dst.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=? COLLATE NOCASE)", index).Scan(&exists)
		}
		if err != nil {
			return false, errors.New("无法核查目标索引名")
		}
		return exists, nil
	}
	return diffShapes(a, b, to, d, occupied)
}

// Display the source and destination in their own dialects. No display text
// (in particular no unknown expression) is ever copied into executable SQL.
func describeColumn(kind string, c ddlColumn) string {
	if c.Name == "" {
		return ""
	}
	d := ddlDialect{from: kind, to: kind}
	typ, err := d.typeSQL(c)
	if err != nil {
		typ = c.Type
	}
	value, err := d.defaultSQL(c, typ)
	if err != nil {
		value = " DEFAULT " + c.Default.String
	}
	if c.NotNull {
		typ += " NOT NULL"
	}
	if kind == "postgres" && c.Extra == "a" {
		value = " GENERATED ALWAYS AS IDENTITY"
	}
	typ += value
	if m := updateTime.FindStringSubmatch(c.Extra); m != nil {
		typ += " ON UPDATE " + strings.ToUpper(m[1])
	}
	if c.Comment != "" {
		typ += " COMMENT " + d.quote(c.Comment)
	}
	return typ
}

// Normalize only the catalog aliases produced by our CREATE TABLE renderer.
// Literal case, primary key order and index sort direction remain significant.
func (d ddlDialect) normalizedColumn(c ddlColumn) (ddlColumn, error) {
	typ, err := d.typeSQL(c)
	if err != nil {
		return c, err
	}
	def, err := d.defaultSQL(c, typ)
	if err != nil {
		return c, err
	}
	c.Type, _, _ = strings.Cut(typ, " CHARACTER SET ")
	if d.to == "postgres" {
		c.Type = strings.Replace(c.Type, "CHARACTER VARYING", "VARCHAR", 1)
		c.Type = strings.Replace(c.Type, "CHARACTER(", "CHAR(", 1)
		if strings.HasPrefix(c.Type, "TIME(") || strings.HasPrefix(c.Type, "TIME ") {
			c.Type = strings.TrimSuffix(c.Type, " WITHOUT TIME ZONE")
		}
	}
	if d.to == "mysql" {
		if c.Type == "INTEGER" {
			c.Type = "INT"
		}
		switch def {
		case " DEFAULT TRUE":
			def = " DEFAULT 1"
		case " DEFAULT FALSE":
			def = " DEFAULT 0"
		}
	}
	if def == " DEFAULT NULL" {
		def = ""
	}
	c.Default = sql.NullString{String: def, Valid: def != ""}
	// DEFAULT_GENERATED and auto_increment are already represented above.
	if d.from == "mysql" {
		c.Extra = strings.TrimSpace(strings.NewReplacer("DEFAULT_GENERATED", "", "AUTO_INCREMENT", "").Replace(strings.ToUpper(c.Extra)))
	} else if d.from == "postgres" && c.Extra == "d" {
		c.Extra = ""
	}
	return c, nil
}

func widerType(want, have string) bool {
	wantBase, wantArgs, _ := strings.Cut(strings.TrimSuffix(want, ")"), "(")
	haveBase, haveArgs, _ := strings.Cut(strings.TrimSuffix(have, ")"), "(")
	if wantBase == haveBase && (wantBase == "VARCHAR" || wantBase == "DECIMAL" || wantBase == "NUMERIC") {
		w, ws, _ := strings.Cut(wantArgs, ",")
		h, hs, _ := strings.Cut(haveArgs, ",")
		x, ex := strconv.Atoi(w)
		y, ey := strconv.Atoi(h)
		return ex == nil && ey == nil && x > y && ws == hs
	}
	if strings.HasSuffix(want, " UNSIGNED") != strings.HasSuffix(have, " UNSIGNED") {
		return false
	}
	rank := func(typ string) int {
		switch strings.TrimSuffix(typ, " UNSIGNED") {
		case "TINYINT":
			return 1
		case "SMALLINT":
			return 2
		case "MEDIUMINT":
			return 3
		case "INT", "INTEGER":
			return 4
		case "BIGINT":
			return 5
		}
		return 0
	}
	return rank(have) > 0 && rank(want) > rank(have)
}

func schemaPrimaryColumns(shape ddlShape) map[string]bool {
	pk := map[string]bool{}
	for _, ix := range shape.Indexes {
		if ix.Primary {
			for _, p := range ix.Parts {
				if !p.Include {
					pk[p.Name] = true
				}
			}
		}
	}
	return pk
}

// Adding values to existing rows is limited to NULL and static defaults.
func safeAddition(c ddlColumn) bool {
	if c.Auto || c.Extra != "" {
		return false
	}
	if !c.Default.Valid {
		return !c.NotNull
	}
	return !strings.HasPrefix(c.Default.String, " DEFAULT CURRENT_") && !strings.HasPrefix(c.Default.String, " DEFAULT (CURRENT_")
}

type schemaPlan struct {
	schemaReport
	d         ddlDialect
	name      string
	available map[string]bool
	mysql     []string
}

func (out *schemaPlan) alter(clause string) {
	switch out.d.to {
	case "mysql":
		out.mysql = append(out.mysql, clause)
	case "postgres":
		out.Statements = append(out.Statements, "ALTER TABLE ONLY "+out.name+" "+clause)
	default:
		out.Statements = append(out.Statements, "ALTER TABLE "+out.name+" "+clause)
	}
}

func (out *schemaPlan) catalogName(n string) string {
	if out.d.to == "postgres" {
		return n
	}
	return strings.ToLower(n)
}

func diffShapes(a, b ddlShape, to table, d ddlDialect, occupied func(string) (bool, error)) (schemaReport, error) {
	body, err := json.Marshal([2]ddlShape{a, b})
	if err != nil {
		return schemaReport{}, err
	}
	out := schemaPlan{d: d, name: qualified(d.to, to), available: map[string]bool{},
		schemaReport: schemaReport{Changes: []schemaChange{}, Statements: []string{}, Warnings: []string{}, Digest: sha256.Sum256(body), target: b}}
	out.compareColumns(a, b)
	if err := out.compareIndexes(a, b, occupied); err != nil {
		return schemaReport{}, err
	}
	if len(out.mysql) > 0 {
		out.Statements = append(out.Statements, "ALTER TABLE "+out.name+" "+strings.Join(out.mysql, ",\n  "))
	}
	if slices.ContainsFunc(out.Changes, func(c schemaChange) bool { return c.Action == "review" }) {
		out.Warnings = append(out.Warnings, "需人工核对的差异不会生成变更 SQL。不会删除列、替换索引或调整主键和唯一约束。")
	}
	if d.from != d.to {
		out.Warnings = append(out.Warnings, "跨引擎按目标类型比较，请另行核对字符集、排序规则、时区和取值范围。")
	}
	return out.schemaReport, nil
}

func (out *schemaPlan) compareColumns(a, b ddlShape) {
	d := out.d
	local := ddlDialect{from: d.to, to: d.to, noBackslash: d.noBackslash}
	taken := map[string]bool{}
	target := map[string]ddlColumn{}
	for _, col := range b.Columns {
		target[col.Name] = col
		taken[out.catalogName(col.Name)] = true
		out.available[col.Name] = true
	}
	srcPK, dstPK := schemaPrimaryColumns(a), schemaPrimaryColumns(b)
	for _, col := range a.Columns {
		current, exists := target[col.Name]
		delete(target, col.Name)
		if exists && d.from == d.to && current == col {
			continue
		}
		want, ew := d.normalizedColumn(col)
		have, eh := local.normalizedColumn(current)
		if d.from != d.to {
			// Cross-engine mapping has no equivalent collation. A MySQL
			// MODIFY must keep the target's original charset and collation.
			want.Charset, want.Collation = have.Charset, have.Collation
		}
		if exists && ew == nil && eh == nil && want == have {
			continue
		}
		change := schemaChange{"column", col.Name, describeColumn(d.from, col), describeColumn(d.to, current), "review"}
		key := out.catalogName(col.Name)
		same := have
		same.Type = want.Type
		var details ddlTable
		switch {
		case ew != nil:
			out.Warnings = append(out.Warnings, fmt.Sprintf("列 %s 需人工处理，%v", col.Name, ew))
		case !exists && !taken[key] && !srcPK[col.Name] && safeAddition(want):
			def, comment, err := d.columnSQL(out.name, col, &details)
			if err != nil {
				out.Warnings = append(out.Warnings, err.Error())
				break
			}
			out.alter("ADD COLUMN " + def)
			if comment != "" {
				out.Statements = append(out.Statements, comment)
			}
			if want.Default.Valid {
				out.Warnings = append(out.Warnings, "新增列 "+col.Name+" 的默认值将用于目标表已有数据。")
			}
			out.Warnings = append(out.Warnings, details.Warnings...)
			taken[key], out.available[col.Name] = true, true
			change.Action = "add"
		case exists && eh == nil && d.to != "sqlite" && same == want && !have.Auto && have.Extra == "" &&
			!srcPK[col.Name] && !dstPK[col.Name] && widerType(want.Type, have.Type):
			if d.to == "mysql" {
				current.Type = want.Type
				def, _, err := local.columnSQL(out.name, current, &details)
				if err != nil {
					out.Warnings = append(out.Warnings, err.Error())
					break
				}
				out.alter("MODIFY COLUMN " + def)
			} else {
				out.alter("ALTER COLUMN " + identifier(d.to, col.Name) + " TYPE " + want.Type)
			}
			change.Action = "widen"
		}
		out.Changes = append(out.Changes, change)
	}
	for _, col := range b.Columns {
		if _, ok := target[col.Name]; ok {
			out.Changes = append(out.Changes, schemaChange{"column", col.Name, "", describeColumn(d.to, col), "review"})
		}
	}
}

func (out *schemaPlan) compareIndexes(a, b ddlShape, occupied func(string) (bool, error)) error {
	d := out.d
	// First match names (or the primary key). Also accept equivalent
	// definitions under names generated by cross-engine table creation.
	used := make([]bool, len(b.Indexes))
	sameName := func(ix, other ddlIndex) bool {
		return ix.Primary == other.Primary && (ix.Primary || out.catalogName(ix.Name) == out.catalogName(other.Name))
	}
	added := []ddlIndex{}
	for _, ix := range a.Indexes {
		change := schemaChange{"index", ix.Name, describeIndex(d.from, ix), "", "review"}
		if ix.Primary {
			change.Kind = "primary"
		}
		i := slices.IndexFunc(b.Indexes, func(other ddlIndex) bool { return sameName(ix, other) })
		if i < 0 {
			i = slices.IndexFunc(b.Indexes, func(other ddlIndex) bool { return equivalentIndex(d, ix, other) })
		}
		if i >= 0 {
			if !used[i] && equivalentIndex(d, ix, b.Indexes[i]) {
				used[i] = true
				continue
			}
			used[i] = true
			change.Target = describeIndex(d.to, b.Indexes[i])
		} else if !slices.ContainsFunc(added, func(other ddlIndex) bool {
			return sameName(ix, other) || equivalentIndex(ddlDialect{from: d.from, to: d.from}, ix, other)
		}) {
			ok, err := out.addIndex(ix, occupied)
			if err != nil {
				return err
			}
			if ok {
				change.Action = "add"
				added = append(added, ix)
			}
		}
		out.Changes = append(out.Changes, change)
	}
	for i, ix := range b.Indexes {
		if used[i] {
			continue
		}
		kind := "index"
		if ix.Primary {
			kind = "primary"
		}
		out.Changes = append(out.Changes, schemaChange{kind, ix.Name, "", describeIndex(d.to, ix), "review"})
	}
	return nil
}

func (out *schemaPlan) addIndex(ix ddlIndex, occupied func(string) (bool, error)) (bool, error) {
	if ix.Primary || ix.Unique || ix.Method != "btree" || slices.ContainsFunc(ix.Parts, func(p ddlPart) bool { return !out.available[p.Name] }) {
		return false, nil
	}
	sqlText, inline, err := out.d.indexSQL(out.name, ix)
	if err != nil {
		out.Warnings = append(out.Warnings, fmt.Sprintf("索引 %s 需人工处理，%v", ix.Name, err))
		return false, nil
	}
	exists, err := occupied(ix.Name)
	if err != nil {
		return false, err
	}
	if exists {
		out.Warnings = append(out.Warnings, "目标库已占用索引名 "+ix.Name+"，请人工核对。")
		return false, nil
	}
	if inline {
		out.alter("ADD " + sqlText)
	} else {
		out.Statements = append(out.Statements, sqlText)
	}
	return true, nil
}

func describeIndex(kind string, ix ddlIndex) string {
	d := ddlDialect{from: kind, to: kind}
	desc, _, err := d.indexSQL("…", ix)
	if err != nil {
		return fmt.Sprintf("%s %v", ix.Method, ix.Parts)
	}
	return desc
}

func equivalentIndex(d ddlDialect, a, b ddlIndex) bool {
	if a.Primary != b.Primary || a.Unique != b.Unique || a.Method != b.Method {
		return false
	}
	if d.from == d.to {
		return a.Invisible == b.Invisible && a.NullsEqual == b.NullsEqual && slices.Equal(a.Parts, b.Parts)
	}
	a.Name, b.Name = "idx", "idx"
	x, _, ex := d.indexSQL("t", a)
	d.from = d.to
	y, _, ey := d.indexSQL("t", b)
	return ex == nil && ey == nil && x == y
}
