package main

import (
	"strings"
	"testing"
)

func TestChangeDecimalBoundaries(t *testing.T) {
	// An empty expectation means rejection. Accepted values are canonical
	// strings suited to bound parameters, including beyond float64 precision.
	for _, tc := range []struct {
		raw              string
		precision, scale int
		unsigned         bool
		want             string
	}{
		{"1.239", 10, 2, false, ""},
		{"1.230000", 10, 2, false, "1.23"},
		{"  -000001.2300  ", 10, 2, false, "-1.23"},
		{"-.12", 2, 2, false, "-0.12"},
		{"0000.999", 3, 3, false, "0.999"},
		{"1", 3, 3, false, ""},
		{"1.2", 4, 0, false, ""},
		{"0010.0", 2, 0, false, "10"},
		{"+1.2300E+0002", 3, 0, false, "123"},
		{"123e-2", 3, 2, false, "1.23"},
		{"-123e-2", 3, 2, true, ""},
		{"-0.000", 3, 2, true, "0"},
		{"-0.001", 3, 2, false, ""},
		{"-99999999.99", 10, 2, false, "-99999999.99"},
		{"100000000", 10, 2, false, ""},
		{"9.99e+7", 10, 2, false, "99900000"},
		{"1.00e-3", 10, 2, false, ""},
		{"0.0099", 2, 4, false, "0.0099"},
		{"0.01", 2, 4, false, ""},
		{"1200", 2, -2, false, "1200"},
		{"1201", 2, -2, false, ""},
		{"10100", 2, -2, false, ""},
		{"9007199254740993.1234567890123456789", 35, 19, false, "9007199254740993.1234567890123456789"},
		{"1e2147483647", 10, 2, false, ""},
		{"1e-2147483648", 10, 2, false, ""},
		{"1e" + strings.Repeat("9", 31000), 10, 2, false, ""},
		{"1" + strings.Repeat("0", 30000) + "e-30000", 1, 0, false, "1"},
		{"NaN", 10, 2, false, ""},
		{"Infinity", 10, 2, false, ""},
		{"3 5", 10, 2, false, ""},
		{"1_0", 10, 2, false, ""},
		{"1e", 10, 2, false, ""},
		{"", 10, 2, false, ""},
	} {
		got, ok := exactChangeDecimal(tc.raw, tc.precision, tc.scale, tc.unsigned)
		if ok != (tc.want != "") || got != tc.want {
			t.Errorf("incorrect handling of input length %d for (%d,%d)", len(tc.raw), tc.precision, tc.scale)
		}
	}
}

func TestChangeDecimalBinding(t *testing.T) {
	for _, tc := range []struct{ kind, typ string }{
		{"mysql", "DECIMAL(10,2) unsigned"},
		{"postgres", "numeric(10,2)"},
		{"clickhouse", "LowCardinality(Nullable(Decimal(10, 2)))"},
		{"clickhouse", "Decimal32(2)"},
		{"doris", "decimalv3(10, 2)"},
		{"doris", "DECIMAL(10,2)"},
	} {
		tbl := table{Fields: []field{{Name: "amount", Type: tc.typ}, {Name: "memo", Type: "text"}}}
		shape := ddlShape{}
		if relationalSync(tc.kind) {
			shape.Columns = []ddlColumn{{Name: "amount", Type: tc.typ}, {Name: "memo", Type: "text"}}
			if tc.kind == "postgres" {
				tbl.Fields[0].Type = "numeric"
			}
		}
		bind := func(stmt string) (changePlan, error) {
			t.Helper()
			c, err := parseChange(tc.kind, stmt)
			if err != nil {
				t.Fatal(err)
			}
			return c, c.bindDecimals(tc.kind, tbl, shape)
		}
		for _, stmt := range []string{
			"UPDATE sample SET amount='1.239' WHERE memo='text'",
			"INSERT INTO sample (memo, amount) VALUES ('text',1.239)",
			"DELETE FROM sample WHERE amount=1239e-3",
			"UPDATE sample SET memo='text' WHERE amount='invalid'",
		} {
			_, err := bind(stmt)
			if err == nil || !strings.Contains(err.Error(), "amount") || !strings.Contains(err.Error(), ",2)") && !strings.Contains(err.Error(), ", 2)") || strings.Contains(err.Error(), "1.239") || strings.Contains(err.Error(), "invalid") {
				t.Fatalf("incomplete, leaking or missing error for %s: %v", tc.kind, err)
			}
		}
		c, err := bind("UPDATE sample SET amount=+1200E-3, memo='1.239' WHERE amount='003.4000'")
		if err != nil || c.values[0] != "1.2" || c.values[1] != "1.239" || c.filters[0] != "3.4" {
			t.Fatalf("incorrect decimal binding for %s: %v", tc.kind, err)
		}
		c, err = bind("INSERT INTO sample(amount) VALUES(NULL)")
		if err != nil || c.values[0] != nil {
			t.Fatal("NULL changed")
		}
	}
}
