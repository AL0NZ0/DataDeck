package main

import (
	"database/sql"
	"strings"
	"testing"
)

func TestClickHouseDDLTypeMapping(t *testing.T) {
	cases := []struct {
		typ, mysql, postgres string
	}{
		{"Int8", "TINYINT", "SMALLINT"},
		{"UInt8", "TINYINT UNSIGNED", "SMALLINT"},
		{"UInt16", "SMALLINT UNSIGNED", "INTEGER"},
		{"Int32", "INT", "INTEGER"},
		{"UInt32", "INT UNSIGNED", "BIGINT"},
		{"Nullable(Int64)", "BIGINT", "BIGINT"},
		{"UInt64", "BIGINT UNSIGNED", "NUMERIC(20,0)"},
		{"Float32", "FLOAT", "REAL"},
		{"Nullable(Float64)", "DOUBLE", "DOUBLE PRECISION"},
		{"Bool", "TINYINT(1)", "BOOLEAN"},
		{"String", "LONGTEXT", "TEXT"},
		{"LowCardinality(Nullable(String))", "LONGTEXT", "TEXT"},
		{"Enum8('a' = 1, 'b' = 2)", "LONGTEXT", "TEXT"},
		{"IPv4", "VARCHAR(45)", "VARCHAR(45)"},
		{"Nullable(IPv6)", "VARCHAR(45)", "VARCHAR(45)"},
		{"UUID", "CHAR(36)", "UUID"},
		{"Date", "DATE", "DATE"},
		{"Date32", "DATE", "DATE"},
		{"DateTime", "DATETIME", "TIMESTAMP WITHOUT TIME ZONE"},
		{"DateTime('Asia/Shanghai')", "DATETIME", "TIMESTAMP WITHOUT TIME ZONE"},
		{"DateTime64(3, 'UTC')", "DATETIME(3)", "TIMESTAMP(3) WITHOUT TIME ZONE"},
		{"DateTime64(6, 'Etc/GMT+8')", "DATETIME(6)", "TIMESTAMP(6) WITHOUT TIME ZONE"},
		{"Nullable(DateTime64(6))", "DATETIME(6)", "TIMESTAMP(6) WITHOUT TIME ZONE"},
		{"Decimal(18, 2)", "DECIMAL(18,2)", "NUMERIC(18,2)"},
		{"Decimal32(4)", "DECIMAL(9,4)", "NUMERIC(9,4)"},
		{"Decimal64(2)", "DECIMAL(18,2)", "NUMERIC(18,2)"},
		{"Decimal128(10)", "DECIMAL(38,10)", "NUMERIC(38,10)"},
		{"Decimal256(9)", "", "NUMERIC(76,9)"},
	}
	for _, c := range cases {
		col := ddlColumn{Name: "v", Type: c.typ}
		mysql := ddlDialect{from: "clickhouse", to: "mysql"}
		if got, err := mysql.typeSQL(col); c.mysql == "" {
			if err == nil {
				t.Errorf("mysql accepted %s as %q", c.typ, got)
			}
		} else if err != nil || got != c.mysql {
			t.Errorf("mysql %s = %q, %v; want %q", c.typ, got, err, c.mysql)
		}
		postgres := ddlDialect{from: "clickhouse", to: "postgres"}
		if got, err := postgres.typeSQL(col); err != nil || got != c.postgres {
			t.Errorf("postgres %s = %q, %v; want %q", c.typ, got, err, c.postgres)
		}
	}
	rejected := []string{
		"FixedString(16)", "Int128", "UInt256", "Time", "Time64(3)", "JSON", "Array(UInt8)",
		"Map(String, UInt64)", "Tuple(UInt8, String)", "Datetime64(9)", "DateTime(3)",
		"DateTime64(3, UTC)", "DateTime64(3, 'UTC', 'GMT')", "DateTime64(6, '')",
		"Decimal(76, 10)", "Decimal(18)", "Decimal(0,0)", "Decimal(18, 20)", "Decimal32(10)",
	}
	for _, typ := range rejected {
		col := ddlColumn{Name: "v", Type: typ}
		if got, err := (ddlDialect{from: "clickhouse", to: "mysql"}).typeSQL(col); err == nil {
			t.Errorf("mysql accepted %s as %q", typ, got)
		}
		if typ == "Decimal(76, 10)" {
			if got, err := (ddlDialect{from: "clickhouse", to: "postgres"}).typeSQL(col); err != nil || got != "NUMERIC(76,10)" {
				t.Errorf("postgres should accept 76-digit decimal, got %q %v", got, err)
			}
			continue
		}
		if got, err := (ddlDialect{from: "clickhouse", to: "postgres"}).typeSQL(col); err == nil {
			t.Errorf("postgres accepted %s as %q", typ, got)
		}
	}
}

func TestClickHouseNullableAndDefaults(t *testing.T) {
	for typ, want := range map[string]bool{
		"Nullable(String)": true, "LowCardinality(Nullable(String))": true,
		"LowCardinality(String)": false, "String": false, "Nullable(Array(UInt8))": true,
	} {
		if got := clickHouseNullable(typ); got != want {
			t.Errorf("clickHouseNullable(%q)=%v want %v", typ, got, want)
		}
	}
	def := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	d := ddlDialect{from: "clickhouse", to: "mysql"}
	for raw, want := range map[string]string{
		"'abc'": " DEFAULT ('abc')", "0": " DEFAULT 0", "true": " DEFAULT TRUE",
		"now()": " DEFAULT CURRENT_TIMESTAMP", "CURRENT_DATE": " DEFAULT (CURRENT_DATE)",
	} {
		got, err := d.defaultSQL(ddlColumn{Type: "String", Default: def(raw)}, "LONGTEXT")
		if err != nil || got != want {
			t.Errorf("defaultSQL(%q)=%q,%v want %q", raw, got, err, want)
		}
	}
	for _, raw := range []string{"now64(3)", "toString(id)", "dictGet('x','y',id)", "rand()"} {
		if _, err := d.defaultSQL(ddlColumn{Type: "String", Default: def(raw)}, "LONGTEXT"); err == nil {
			t.Errorf("defaultSQL accepted %q", raw)
		}
	}
}

func TestClickHouseDDLRender(t *testing.T) {
	def := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	shape := ddlShape{Columns: []ddlColumn{
		{Name: "id", Type: "UInt64", NotNull: true},
		{Name: "name", Type: "LowCardinality(Nullable(String))", Comment: "名称"},
		{Name: "amount", Type: "Decimal(18, 2)", NotNull: true, Default: def("0")},
		{Name: "created_at", Type: "DateTime64(3, 'UTC')", NotNull: true, Default: def("now()")},
		{Name: "flag", Type: "Bool", NotNull: true, Default: def("true")},
	}}
	for _, to := range []string{"mysql", "postgres"} {
		d := ddlDialect{from: "clickhouse", to: to}
		plan, err := d.render(table{Name: "orders", Namespace: ""}, shape)
		if err != nil {
			t.Fatal(to, err)
		}
		sqlText := strings.Join(plan.Statements, "\n")
		if plan.Name != "orders" || plan.Columns != 5 || plan.Primary != nil || plan.Indexes != 0 {
			t.Fatalf("%s plan=%+v", to, plan)
		}
		if strings.Contains(strings.ToUpper(plan.Statements[0]), "PRIMARY KEY") {
			t.Fatalf("%s generated a primary key: %s", to, sqlText)
		}
		if !strings.Contains(sqlText, `"id"`) && to == "postgres" {
			t.Fatalf("postgres identifier quoting missing: %s", sqlText)
		}
		warnings := strings.Join(plan.Warnings, " ")
		for _, want := range []string{"排序键不是唯一约束", "UTC"} {
			if !strings.Contains(warnings, want) {
				t.Errorf("%s missing warning %q: %v", to, want, plan.Warnings)
			}
		}
		if to == "postgres" {
			if !strings.Contains(sqlText, `"id" NUMERIC(20,0) NOT NULL`) || !strings.Contains(warnings, "无符号 64 位整数") {
				t.Errorf("postgres uint64 handling: %s / %v", sqlText, plan.Warnings)
			}
		} else if !strings.Contains(sqlText, "`id` BIGINT UNSIGNED NOT NULL") || !strings.Contains(sqlText, "ENGINE=InnoDB") || !strings.Contains(sqlText, "`amount` DECIMAL(18,2) NOT NULL DEFAULT 0") {
			t.Errorf("mysql render: %s", sqlText)
		}
	}
}

func TestClickHouseDDLRejectsGeneratedAndComposite(t *testing.T) {
	gen := table{Name: "events", Fields: []field{{Name: "id", Type: "UInt64"}, {Name: "day", Type: "Date", Generated: true}}}
	if err := validateClickHouseSyncTable(gen, "postgres"); err == nil {
		t.Fatal("generated column accepted")
	}
	arr := table{Name: "t", Fields: []field{{Name: "tags", Type: "Array(String)"}}}
	if err := validateClickHouseSyncTable(arr, "mysql"); err == nil || !strings.Contains(err.Error(), "Array/Map/Tuple/Nested") {
		t.Fatalf("composite error = %v", err)
	}
}
