package main

import (
	"context"
	"database/sql"
	"math"
	"strings"
	"testing"
	"time"
)

// No external services: pure validators and in-memory SQLite fixtures.

func TestClickHouseCopyValues(t *testing.T) {
	zone := time.FixedZone("UTC+8", 8*60*60)
	local := time.Date(2026, 1, 2, 0, 4, 5, 678123000, zone)
	for _, typ := range []string{"DateTime", "Nullable(DateTime64(6, 'Asia/Shanghai'))"} {
		if got := clickHouseCopyValue(typ, local); got != local.UTC() {
			t.Errorf("%s changed the instant or failed to convert to UTC: %v", typ, got)
		}
	}
	for _, typ := range []string{"Date", "Nullable(Date32)"} {
		if got := clickHouseCopyValue(typ, local); got != time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC) {
			t.Errorf("%s changed the calendar day: %v", typ, got)
		}
	}
	if got := clickHouseCopyValue("Nullable(UInt64)", uint64(math.MaxUint64)); got != "18446744073709551615" {
		t.Fatalf("UInt64 was narrowed: %v", got)
	}
	if got := clickHouseCopyValue("Nullable(UInt64)", nil); got != nil {
		t.Fatalf("NULL became %v", got)
	}
	if compatibleColumn("bigint", "numeric") || compatibleColumn("UInt64", "decimal(19,0)") {
		t.Fatal("generic compatibility must not widen integer columns to arbitrary decimals")
	}
}

func TestClickHousePrecisionFits(t *testing.T) {
	for _, tc := range []struct {
		engine, source, target string
		safe                   bool
	}{
		{"postgres", "UInt64", "numeric", true},
		{"postgres", "UInt64", "numeric(24,4)", true},
		{"postgres", "UInt64", "numeric(20,1)", false},
		{"postgres", "UInt64", "bigint", false},
		{"postgres", "Nullable(UInt32)", "integer", false},
		{"postgres", "Int16", "integer", true},
		{"mysql", "UInt16", "mediumint", true},
		{"mysql", "Int32", "bigint unsigned", false},
		{"mysql", "UInt32", "int(10) unsigned", true},
		{"mysql", "Int64", "int", false},
		{"postgres", "Decimal64(4)", "numeric(18,2)", false},
		{"postgres", "Decimal(18,4)", "numeric(18,6)", false},
		{"postgres", "Decimal(18,4)", "numeric(20,6)", true},
		{"postgres", "Decimal(18,4)", "numeric(25,-1)", false},
		{"mysql", "Decimal(18,4)", "decimal(20,6) unsigned", false},
		{"mysql", "Float64", "float", false},
		{"mysql", "Float32", "double(18,3)", false},
		{"postgres", "Float32", "double precision", true},
		{"postgres", "DateTime64(6)", "timestamp without time zone", true},
		{"postgres", "DateTime64(6)", "timestamp(3) with time zone", false},
		{"postgres", "DateTime", "date", false},
		{"mysql", "Date32", "date", true},
		{"mysql", "DateTime64(6)", "datetime", false},
		{"mysql", "DateTime64(3)", "datetime(6)", true},
		{"mysql", "DateTime64(3)", "timestamp(6)", false},
	} {
		d := ddlDialect{from: "clickhouse", to: tc.engine}
		mapped, err := d.typeSQL(ddlColumn{Type: tc.source})
		if err != nil {
			t.Fatal(err)
		}
		if got := storageTypeFits(mapped, tc.target, tc.engine); got != tc.safe {
			t.Errorf("%s %s mapped to %s, actual %s: safe=%t", tc.engine, tc.source, mapped, tc.target, got)
		}
	}
}

func TestClickHouseCopyCheckDriverValues(t *testing.T) {
	fields := []field{{Type: "UInt64"}, {Type: "Nullable(String)"}, {Type: "Decimal(24,6)"}, {Type: "Float32"}, {Type: "Bool"}, {Type: "DateTime64(6)"}}
	tm := time.Date(2026, 1, 2, 0, 4, 5, 678123000, time.UTC)
	src := []any{"18446744073709551615", nil, "123456789012345678.1234", float32(0.1), true, tm}
	dst := []any{[]byte("18446744073709551615.0000"), nil, []byte("123456789012345678.123400"), float64(float32(0.1)), int64(1), tm.In(time.FixedZone("UTC-8", -8*3600))}
	empty := []any{"0", "", "-1.3", 0.0, false, tm}
	digest := func(rows ...[]any) [32]byte {
		t.Helper()
		check := newClickHouseCopyCheck(fields)
		for _, row := range rows {
			if err := check.add(row); err != nil {
				t.Fatal(err)
			}
		}
		return check.sum
	}
	want := digest(src, empty, src)
	if want != digest(empty, dst, dst) {
		t.Fatal("row ordering or driver representations changed equivalent values")
	}
	if want == digest(empty, dst, empty) {
		t.Fatal("duplicate multiplicity ignored")
	}
	dst[1] = ""
	if want == digest(empty, dst, dst) {
		t.Fatal("empty string confused with NULL")
	}
	dst[1], dst[2] = nil, []byte("123456789012345678.123401")
	if want == digest(empty, dst, dst) {
		t.Fatal("low decimal digit lost")
	}
}

func TestClickHouseEmptyCountDriftRollsBack(t *testing.T) {
	// The ClickHouse reader uses plain SELECTs on a pool, so two independent
	// SQLite databases can reproduce a source insert between COUNT and SELECT.
	open := func(id, kind string) *source {
		t.Helper()
		db, err := sql.Open("sqlite3", ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		db.SetMaxOpenConns(1)
		if _, err := db.Exec("CREATE TABLE probe (id INTEGER)"); err != nil {
			t.Fatal(err)
		}
		return &source{Info: info{ID: id, Kind: kind, Writable: kind == "sqlite"}, db: db}
	}
	src, dst := open("src", "clickhouse"), open("dst", "sqlite")
	if _, err := dst.db.Exec("INSERT INTO probe VALUES (7)"); err != nil {
		t.Fatal(err)
	}
	p := copyPlan{From: table{Name: "probe", Fields: []field{{Name: "id", Type: "UInt64"}}}, To: table{Name: "probe", Fields: []field{{Name: "id", Type: "INTEGER"}}}, target: []syncTargetColumn{{name: "id", typ: "INTEGER"}}}
	plans := []copyPlan{p}
	_, next, err := copyMonitored(t.Context(), src, dst, plans, nil, func(event copyProgress) {
		if event.Stage == "clearing" {
			if _, err := src.db.Exec("INSERT INTO probe VALUES (9)"); err != nil {
				t.Fatal(err)
			}
		}
	})
	if err == nil || !strings.Contains(err.Error(), "行数") || next != nil || retryableSyncError(err) {
		t.Fatalf("expected non-retryable count mismatch, got %v / %v", err, next)
	}
	countRows(t, dst, "SELECT COUNT(*) FROM probe WHERE id=7", 1)
	if _, err := src.db.Exec("DELETE FROM probe"); err != nil {
		t.Fatal(err)
	}
	if _, _, err = copyMonitored(t.Context(), src, dst, plans, nil, nil); err != nil {
		t.Fatal(err)
	}
	countRows(t, dst, "SELECT COUNT(*) FROM probe", 0)
}

func TestClickHouseTypeFamily(t *testing.T) {
	cases := []struct{ in, want string }{
		// ClickHouse scalars and Nullable/LowCardinality wrappers.
		{"Nullable(Int64)", "int"},
		{"Int8", "int"},
		{"Int256", "int"},
		{"Nullable(UInt32)", "int"},
		{"UInt64", "int"},
		{"UInt256", "int"},
		{"LowCardinality(String)", "text"},
		{"Nullable(LowCardinality(String))", "text"},
		{"LowCardinality(Nullable(String))", "text"},
		{"String", "text"},
		{"FixedString(16)", "text"},
		{"Enum8('a' = 1, 'b' = 2)", "text"},
		{"Enum16('x' = 1)", "text"},
		{"IPv4", "text"},
		{"Nullable(IPv6)", "text"},
		{"Date", "date"},
		{"Date32", "date"},
		{"DateTime", "date"},
		{"DateTime('UTC')", "date"},
		{"DateTime64(3)", "date"},
		{"Nullable(DateTime64(3, 'UTC'))", "date"},
		{"Float32", "float"},
		{"Float64", "float"},
		{"Decimal(18, 2)", "decimal"},
		{"Decimal64(4)", "decimal"},
		{"Decimal256(76)", "decimal"},
		{"Bool", "boolean"},
		{"Nullable(Bool)", "boolean"},
		{"UUID", "uuid"},
		{"Nullable(UUID)", "uuid"},
		// Existing MySQL/PostgreSQL/SQLite families must not move.
		{"tinyint(1)", "int"},
		{"bigint unsigned", "int"},
		{"character varying(255)", "text"},
		{"timestamp without time zone", "date"},
		{"numeric(18,2)", "decimal"},
		{"double precision", "float"},
		{"bytea", "binary"},
		{"jsonb", "jsonb"},
		// Composite types fall through unchanged; plan validation rejects them.
		{"Array(UInt8)", "array(uint8)"},
		{"Map(String, UInt64)", "map(string, uint64)"},
	}
	for _, c := range cases {
		if got := typeFamily(c.in); got != c.want {
			t.Errorf("typeFamily(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestClickHouseCompatibleColumns(t *testing.T) {
	compatible := [][2]string{
		{"Nullable(Int64)", "bigint"},
		{"UInt64", "bigint unsigned"},
		{"Int32", "int"},
		{"String", "varchar(255)"},
		{"Nullable(String)", "longtext"},
		{"LowCardinality(String)", "text"},
		{"FixedString(16)", "char(16)"},
		{"DateTime64(3)", "datetime(6)"},
		{"Nullable(DateTime64(3, 'UTC'))", "datetime"},
		{"Date32", "date"},
		{"Decimal(18, 2)", "decimal(18,2)"},
		{"Decimal64(4)", "numeric(10,4)"},
		{"Float64", "double"},
		{"Nullable(Float32)", "float"},
		{"Bool", "tinyint(1)"},
		{"Nullable(Bool)", "tinyint(1)"},
		{"Bool", "boolean"},
		{"UUID", "uuid"},
		{"UUID", "char(36)"},
		{"Enum8('a' = 1)", "varchar(20)"},
		{"IPv4", "varchar(45)"},
	}
	for _, c := range compatible {
		if !compatibleColumn(c[0], c[1]) {
			t.Errorf("compatibleColumn(%q, %q) = false, want true", c[0], c[1])
		}
	}
	incompatible := [][2]string{
		{"Array(UInt8)", "varchar(255)"},
		{"Map(String, UInt64)", "text"},
		{"String", "bigint"},
		{"UUID", "varchar(36)"},
		{"Bool", "bigint"},
	}
	for _, c := range incompatible {
		if compatibleColumn(c[0], c[1]) {
			t.Errorf("compatibleColumn(%q, %q) = true, want false", c[0], c[1])
		}
	}
}

func TestClickHouseCompositeTypesRejected(t *testing.T) {
	composite := []string{
		"Array(String)",
		"Nullable(Array(UInt8))",
		"LowCardinality(Nullable(Tuple(UInt8, String)))",
		"Map(String, UInt64)",
		"Tuple(String, UInt8)",
		"Nested(a UInt8, b String)",
		"JSON",
		"Variant(String, UInt64)",
		"SimpleAggregateFunction(sum, UInt64)",
		"AggregateFunction(sum, UInt64)",
	}
	for _, typ := range composite {
		if !isClickHouseCompositeType(typ) {
			t.Errorf("isClickHouseCompositeType(%q) = false, want true", typ)
		}
	}
	scalar := []string{
		"String", "Nullable(Int64)", "LowCardinality(String)",
		"DateTime64(3, 'UTC')", "Decimal(18, 2)", "UUID", "Bool", "IPv4",
		"FixedString(16)", "Enum8('a' = 1)", "Int256", "UInt128",
	}
	for _, typ := range scalar {
		if isClickHouseCompositeType(typ) {
			t.Errorf("isClickHouseCompositeType(%q) = true, want false", typ)
		}
	}
	err := validateClickHouseSyncTable(table{Name: "events", Fields: []field{
		{Name: "id", Type: "Nullable(Int64)"},
		{Name: "tags", Type: "Array(String)"},
	}}, "mysql")
	if err == nil || !strings.Contains(err.Error(), "ClickHouse 的 Array/Map/Tuple/Nested 等复合类型暂不支持同步") {
		t.Fatalf("validateClickHouseSyncTable composite error = %v", err)
	}
	if err := validateClickHouseSyncTable(table{Name: "events", Fields: []field{
		{Name: "id", Type: "Nullable(Int64)"},
		{Name: "name", Type: "String"},
		{Name: "at", Type: "DateTime64(3)"},
	}}, "postgres"); err != nil {
		t.Fatalf("validateClickHouseSyncTable scalar fields: %v", err)
	}
}

func TestClickHouseExistingTableTypeLimits(t *testing.T) {
	for _, kind := range []string{"mysql", "postgres"} {
		for _, typ := range []string{"FixedString(16)", "Int128", "Nullable(UInt256)", "Time64(3)", "DateTime64(9)", "Unknown"} {
			tbl := table{Name: "probe", Fields: []field{{Name: "v", Type: typ}}}
			if err := validateClickHouseSyncTable(tbl, kind); err == nil {
				t.Errorf("%s accepted unsupported existing-table source type %s", kind, typ)
			}
		}
		tbl := table{Name: "probe", Fields: []field{{Name: "v", Type: "Decimal(76, 10)"}}}
		if err := validateClickHouseSyncTable(tbl, kind); (err == nil) != (kind == "postgres") {
			t.Errorf("%s Decimal(76,10) validation disagrees with DDL: %v", kind, err)
		}
	}
}

func TestClickHousePairValidation(t *testing.T) {
	// The zero *sql.DB is only a non-nil marker; validation never queries it.
	ch := &source{Info: info{ID: "ch", Name: "ch", Kind: "clickhouse", Database: "default"}, db: &sql.DB{}}
	mysqlSrc := &source{Info: info{ID: "my1", Name: "my1", Kind: "mysql", Writable: true, Database: "app"}, db: &sql.DB{}}
	mysqlDst := &source{Info: info{ID: "my2", Name: "my2", Kind: "mysql", Writable: true, Database: "dw"}, db: &sql.DB{}}
	pgSrc := &source{Info: info{ID: "pg1", Name: "pg1", Kind: "postgres", Writable: true, Database: "app"}, db: &sql.DB{}}
	chDst := &source{Info: info{ID: "ch2", Name: "ch2", Kind: "clickhouse", Database: "dw"}, db: &sql.DB{}}

	if err := validSyncPair(ch, mysqlDst); err != nil {
		t.Errorf("ClickHouse source to MySQL target: %v", err)
	}
	if err := validSyncPair(ch, pgSrc); err != nil {
		t.Errorf("ClickHouse source to PostgreSQL target: %v", err)
	}
	if err := validReadPair(mysqlSrc, pgSrc); err != nil {
		t.Errorf("existing MySQL/PostgreSQL pair must stay valid: %v", err)
	}
	if err := validSyncPair(mysqlSrc, chDst); err != errClickHouseSyncTarget {
		t.Errorf("ClickHouse target = %v, want %v", err, errClickHouseSyncTarget)
	}
	if err := validSyncPair(ch, chDst); err != errClickHouseSyncTarget {
		t.Errorf("ClickHouse to ClickHouse target = %v, want %v", err, errClickHouseSyncTarget)
	}
	// Compare and automation compare share validReadPair and must reject
	// ClickHouse on either side.
	if err := validReadPair(ch, mysqlDst); err != errClickHouseCompare {
		t.Errorf("validReadPair(ClickHouse, MySQL) = %v, want %v", err, errClickHouseCompare)
	}
	if err := validReadPair(pgSrc, ch); err != errClickHouseCompare {
		t.Errorf("validReadPair(PostgreSQL, ClickHouse) = %v, want %v", err, errClickHouseCompare)
	}
	if err := validPair(ch, mysqlDst); err != errClickHouseCompare {
		t.Errorf("validPair(ClickHouse, MySQL) = %v, want %v", err, errClickHouseCompare)
	}
	if _, err := openComparison(context.Background(), ch, mysqlDst, selection{Name: "events"}); err != errClickHouseCompare {
		t.Errorf("openComparison(ClickHouse) = %v, want %v", err, errClickHouseCompare)
	}
}

func TestClickHousePlanRejectsIncrementalAndTarget(t *testing.T) {
	ch := &source{Info: info{ID: "ch", Name: "ch", Kind: "clickhouse", Database: "default"}, db: &sql.DB{}}
	mysqlDst := &source{Info: info{ID: "my2", Name: "my2", Kind: "mysql", Writable: true, Database: "dw"}, db: &sql.DB{}}
	_, _, err := planSync(context.Background(), ch, mysqlDst, syncSpec{
		Name: "ch-sync", Source: "ch", Target: "my2", Mode: "incremental",
		Tables: []selection{{Namespace: "default", Name: "events"}},
	})
	if err != errClickHouseIncremental {
		t.Fatalf("ClickHouse incremental plan error = %v, want %v", err, errClickHouseIncremental)
	}
	_, _, err = planSync(context.Background(), mysqlDst, ch, syncSpec{
		Name: "ch-target", Source: "my2", Target: "ch", Mode: "full",
		Tables: []selection{{Name: "events"}},
	})
	if err != errClickHouseSyncTarget {
		t.Fatalf("ClickHouse target plan error = %v, want %v", err, errClickHouseSyncTarget)
	}
}

func TestClickHouseBackupBlocked(t *testing.T) {
	ch := &source{Info: info{ID: "ch", Name: "ch", Kind: "clickhouse", Database: "default"}, db: &sql.DB{}}
	if _, err := chooseTables(context.Background(), ch, "all", nil); err != errClickHouseBackup {
		t.Errorf("chooseTables(ClickHouse) = %v, want %v", err, errClickHouseBackup)
	}
	if err := validRestore(backupEntry{Kind: "clickhouse"}, ch); err != errClickHouseBackup {
		t.Errorf("validRestore(ClickHouse backup) = %v, want %v", err, errClickHouseBackup)
	}
	if err := validRestore(backupEntry{Kind: "mysql"}, ch); err != errClickHouseBackup {
		t.Errorf("validRestore(ClickHouse target) = %v, want %v", err, errClickHouseBackup)
	}
}

func TestClickHouseChangeBlocked(t *testing.T) {
	ch := &source{Info: info{ID: "ch", Name: "ch", Kind: "clickhouse", Database: "default"}, db: &sql.DB{}}
	if eligibleChange(ch) {
		t.Error("eligibleChange(read-only ClickHouse) = true, want false")
	}
	if _, err := parseChange("clickhouse", "INSERT INTO events (id) VALUES (1)"); err != nil {
		t.Errorf("parseChange(clickhouse) = %v, want parsed DML", err)
	}
	if got := parseStatementForTest(t, "clickhouse", "UPDATE events SET tenant = 'x' WHERE id = 7"); got != "ALTER TABLE \"events\" UPDATE \"tenant\" = ? WHERE \"id\" = ? SETTINGS mutations_sync = 2" {
		t.Errorf("clickhouse update shape = %q", got)
	}
	if got := parseStatementForTest(t, "clickhouse", "DELETE FROM events WHERE id = 7"); got != "ALTER TABLE \"events\" DELETE WHERE \"id\" = ? SETTINGS mutations_sync = 2" {
		t.Errorf("clickhouse delete shape = %q", got)
	}
	if _, err := assessChange(context.Background(), ch, "INSERT INTO events (id) VALUES (1)"); err != readOnlyChange {
		t.Errorf("assessChange(read-only ClickHouse) = %v, want %v", err, readOnlyChange)
	}
	writable := &source{Info: info{ID: "ch", Name: "ch", Kind: "clickhouse", Database: "default", Writable: true}, db: &sql.DB{}}
	if !eligibleChange(writable) {
		t.Error("eligibleChange(writable ClickHouse) = false, want true")
	}
}

func parseStatementForTest(t *testing.T, kind, text string) string {
	t.Helper()
	c, err := parseChange(kind, text)
	if err != nil {
		t.Fatal(err)
	}
	return c.statement(kind, table{Name: "events"})
}
