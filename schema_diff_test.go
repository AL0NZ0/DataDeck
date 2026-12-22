package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
)

func TestSchemaDiffSQLite(t *testing.T) {
	ctx := context.Background()
	h, _ := testSync(t, "")
	src, dst := h.get("shop_demo"), h.get("sync_demo")
	if _, err := src.db.Exec(`PRAGMA query_only=OFF;
		CREATE TABLE check_schema(id INTEGER PRIMARY KEY, note TEXT NOT NULL DEFAULT 'a''b');
		CREATE INDEX idx_schema ON check_schema(note DESC,id);
		PRAGMA query_only=ON`); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.writer.Exec(`CREATE TABLE check_schema(id INTEGER PRIMARY KEY); INSERT INTO check_schema VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	diff := func() schemaReport {
		t.Helper()
		load := func(s *source) table {
			t.Helper()
			m, err := loadTables(ctx, s)
			if err != nil {
				t.Fatal(err)
			}
			return m[tableKey("", "check_schema")]
		}
		r, err := compareSchema(ctx, src, dst, load(src), load(dst), ddlDialect{from: "sqlite", to: "sqlite"})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	first := diff()
	if len(first.Changes) != 2 || len(first.Statements) != 2 || first.Changes[0].Action != "add" || first.Changes[1].Kind != "index" {
		t.Fatal(first)
	}
	countRows(t, dst, "SELECT count(*) FROM pragma_table_info('check_schema')", 1)
	if _, err := dst.writer.Exec("CREATE INDEX idx_schema ON orders(id)"); err != nil {
		t.Fatal(err)
	}
	collision := diff()
	if len(collision.Statements) != 1 || collision.Changes[1].Action != "review" {
		t.Fatal(collision)
	}
	if _, err := dst.writer.Exec("DROP INDEX idx_schema"); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range first.Statements {
		if _, err := dst.writer.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	countRows(t, dst, "SELECT count(*) FROM check_schema WHERE id=1 AND note='a''b'", 1)
	after := diff()
	if first.Digest == after.Digest || len(after.Changes)+len(after.Statements) != 0 {
		t.Fatal(after)
	}
	raw, err := json.Marshal(after)
	if err != nil || strings.Contains(string(raw), "Digest") || strings.Contains(string(raw), "a''b") {
		t.Fatal(string(raw), err)
	}
}

func compareFakeShapes(t *testing.T, a, b ddlShape, d ddlDialect) schemaReport {
	t.Helper()
	dest := table{Name: "reports"}
	if d.to == "postgres" {
		dest.Namespace = "public"
	}
	result, err := diffShapes(a, b, dest, d, func(string) (bool, error) { return false, nil })
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestSchemaDiffDialects(t *testing.T) {
	pgCol := ddlColumn{Name: "note", Type: "character varying(80)", NotNull: true,
		Default: sql.NullString{String: "'O''Brien'::character varying", Valid: true}, Comment: "名称 '别名'"}
	myCol := ddlColumn{Name: "note", Type: "varchar(80)", NotNull: true, Charset: "utf8mb4", Collation: "utf8mb4_bin",
		Default: sql.NullString{String: "O'Brien", Valid: true}, Comment: pgCol.Comment}
	index := ddlIndex{Name: "ix_note", Method: "btree", Parts: []ddlPart{{Name: "note"}}}
	for _, d := range []ddlDialect{{from: "mysql", to: "postgres"}, {from: "postgres", to: "mysql"}, {from: "mysql", to: "mysql"}, {from: "postgres", to: "postgres"}} {
		t.Run(d.from+"-"+d.to, func(t *testing.T) {
			col := func(kind string) ddlColumn {
				if kind == "mysql" {
					return myCol
				}
				return pgCol
			}
			label := func(kind string, narrow bool) ddlColumn {
				c := col(kind)
				c.Name = "label"
				if narrow {
					c.Type = strings.Replace(c.Type, "80", "20", 1)
				}
				return c
			}
			a := ddlShape{Columns: []ddlColumn{label(d.from, false), col(d.from)}, Indexes: []ddlIndex{index}}
			b := ddlShape{Columns: []ddlColumn{label(d.to, true)}}
			result := compareFakeShapes(t, a, b, d)
			statements := strings.Join(result.Statements, "\n")
			if len(result.Changes) != 3 || result.Changes[0].Action != "widen" || !strings.Contains(statements, "O''Brien") || !strings.Contains(statements, "名称 ''别名''") || !strings.Contains(statements, "(80)") {
				t.Fatal(result)
			}
			if d.to == "mysql" {
				if len(result.Statements) != 1 || !strings.Contains(statements, "COLLATE utf8mb4_bin") || !strings.Contains(statements, "MODIFY COLUMN") || !strings.Contains(statements, "ADD KEY") {
					t.Fatal(result)
				}
			} else if len(result.Statements) != 4 || !strings.Contains(statements, "COMMENT ON COLUMN") || !strings.Contains(statements, "CREATE INDEX") {
				t.Fatal(result)
			}
			b.Columns = []ddlColumn{label(d.to, false), col(d.to)}
			b.Indexes = []ddlIndex{index}
			b.Indexes[0].Name = "ix_renamed"
			if got := compareFakeShapes(t, a, b, d); len(got.Changes) != 0 {
				t.Fatal(got)
			}
		})
	}
}

func TestSchemaDiffReviewOnly(t *testing.T) {
	col := func(n, typ string) ddlColumn { return ddlColumn{Name: n, Type: typ} }
	index := func(n, c string) ddlIndex { return ddlIndex{Name: n, Method: "btree", Parts: []ddlPart{{Name: c}}} }
	srcPK := index("pk", "id")
	srcPK.Primary, srcPK.Unique = true, true
	dstPK := index("old_pk", "id")
	dstPK.Primary, dstPK.Unique = true, true
	dstPK.Parts = append(dstPK.Parts, ddlPart{Name: "extra"})
	unique := index("uq_label", "label")
	unique.Unique = true
	a := ddlShape{Columns: []ddlColumn{
		col("id", "bigint"), col("label", "character varying(10)"), col("amount", "numeric(9,4)"),
		{Name: "flag", Type: "integer", Default: sql.NullString{String: "0", Valid: true}},
		{Name: "summary", Type: "text", Comment: "new"},
		{Name: "created", Type: "timestamp without time zone", Default: sql.NullString{String: "CURRENT_TIMESTAMP", Valid: true}},
		{Name: "required", Type: "text", NotNull: true},
		{Name: "unsafe", Type: "text", Default: sql.NullString{String: "f()", Valid: true}},
	}, Indexes: []ddlIndex{srcPK, unique, index("ix_required", "required"), index("same", "label")}}
	b := ddlShape{Columns: []ddlColumn{
		col("id", "integer"), col("label", "character varying(80)"), col("amount", "numeric(8,2)"),
		col("flag", "integer"), col("summary", "text"), col("extra", "integer"),
	}, Indexes: []ddlIndex{dstPK, index("same", "id"), index("ix_extra", "extra")}}
	r := compareFakeShapes(t, a, b, ddlDialect{from: "postgres", to: "postgres"})
	if len(r.Statements) != 0 || len(r.Changes) != 14 || len(r.Warnings) == 0 {
		t.Fatal(r)
	}
	for _, change := range r.Changes {
		if change.Action != "review" {
			t.Fatal(change)
		}
	}
}

func TestSchemaDiffWidening(t *testing.T) {
	for _, tc := range []struct {
		want string
		have string
		ok   bool
	}{
		{"BIGINT", "INTEGER", true},
		{"BIGINT UNSIGNED", "INT UNSIGNED", true},
		{"BIGINT UNSIGNED", "INT", false},
		{"INT", "BIGINT", false},
		{"DECIMAL(14,2)", "DECIMAL(10,2)", true},
		{"NUMERIC(20,4)", "NUMERIC(10,2)", false},
		{"VARCHAR(4096)", "VARCHAR", false},
		{"VARCHAR(128)", "CHAR(64)", false},
	} {
		if got := widerType(tc.want, tc.have); got != tc.ok {
			t.Errorf("widerType(%q,%q) = %t", tc.want, tc.have, got)
		}
	}
}

func TestSchemaDiffIndexes(t *testing.T) {
	col := ddlColumn{Name: "id", Type: "bigint"}
	index := ddlIndex{Name: "idx", Method: "btree", Parts: []ddlPart{{Name: "id", Desc: true}}}
	pgIndex := ddlIndex{Name: "idx2", Method: "btree", Parts: []ddlPart{{Name: "id", Desc: true, NullsFirst: true}}}
	d := ddlDialect{from: "mysql", to: "postgres"}
	a := ddlShape{Columns: []ddlColumn{col}, Indexes: []ddlIndex{index}}
	b := ddlShape{Columns: []ddlColumn{col}, Indexes: []ddlIndex{pgIndex}}
	if got := compareFakeShapes(t, a, b, d); len(got.Changes) != 0 {
		t.Fatal(got)
	}
	b.Indexes[0].Name = "idx"
	b.Indexes[0].Parts[0].NullsFirst = false
	if got := compareFakeShapes(t, a, b, d); len(got.Changes) != 1 || len(got.Statements) != 0 {
		t.Fatal(got)
	}
	index.Name = "duplicate"
	a.Indexes = append(a.Indexes, index)
	b.Indexes = nil
	if got := compareFakeShapes(t, a, b, d); len(got.Changes) != 2 || len(got.Statements) != 1 {
		t.Fatal(got)
	}
}
