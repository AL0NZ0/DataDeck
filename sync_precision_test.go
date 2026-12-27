package main

import (
	"reflect"
	"testing"
	"time"
)

func TestSyncPrecisionMatrix(t *testing.T) {
	for _, tc := range []struct {
		src, dst, from, to string
		ok                 bool
	}{
		{"mysql", "postgres", "decimal(14,4)", "numeric(14,2)", false},
		{"postgres", "mysql", "numeric(14,4)", "decimal(14,6)", false},
		{"postgres", "mysql", "numeric(14,4)", "decimal(16,6)", true},
		{"mysql", "mysql", "decimal(14,4)", "decimal(14,4) unsigned", false},
		{"mysql", "postgres", "decimal(14,4) unsigned", "numeric", true},
		{"postgres", "mysql", "numeric", "decimal(65,30)", false},
		{"postgres", "postgres", "numeric(19,3)", "numeric(19,2)", false},
		{"mysql", "postgres", "bigint unsigned", "bigint", false},
		{"mysql", "postgres", "int unsigned", "bigint", true},
		{"postgres", "mysql", "bigint", "int", false},
		{"postgres", "mysql", "integer", "int unsigned", false},
		{"mysql", "postgres", "double", "real", false},
		{"postgres", "mysql", "real", "float", true},
		{"postgres", "mysql", "double precision", "double(14,4)", false},
		{"mysql", "postgres", "timestamp(6)", "timestamp(3) without time zone", false},
		{"mysql", "postgres", "datetime(6)", "timestamp without time zone", true},
		{"postgres", "mysql", "timestamp without time zone", "datetime", false},
		{"postgres", "mysql", "timestamp(3) with time zone", "datetime(6)", false},
		{"postgres", "postgres", "timestamp with time zone", "timestamp without time zone", false},
		{"postgres", "postgres", "time without time zone", "time(2) without time zone", false},
		{"mysql", "mysql", "datetime", "date", false},
		{"mysql", "mysql", "date", "datetime", false},
	} {
		if got := syncPrecisionFits(tc.src, tc.dst, tc.from, tc.to); got != tc.ok {
			t.Errorf("%s %s -> %s %s: got %t", tc.src, tc.from, tc.dst, tc.to, got)
		}
	}
}

func TestSyncBatchFilter(t *testing.T) {
	c := copyCheck{fields: []field{{Name: "k", Primary: true}, {Name: "body"}, {Name: "key", Primary: true}}}
	where, args, err := c.batchFilter("postgres", []any{1, "a", 2, 3, "b", 4})
	if err != nil || where != " WHERE (\"k\",\"key\") IN (($1,$2),($3,$4))" || !reflect.DeepEqual(args, []any{1, 2, 3, 4}) {
		t.Fatalf("unexpected key projection %s %v", where, err)
	}
	for _, bad := range [][]any{nil, {1, "bad"}, {nil, "empty", 5}} {
		if _, _, err := c.batchFilter("mysql", bad); err == nil {
			t.Fatal("invalid key accepted")
		}
	}
}

func TestSyncRowDigest(t *testing.T) {
	fields := []field{{Type: "decimal(14,4)"}, {Type: "datetime(6)"}, {Type: "text"}, {Type: "blob"}, {Type: "date"}, {Type: "time(6)"}}
	day := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	tm := day.Add(120 * time.Millisecond)
	src := copyCheck{fields: fields}
	if err := src.add([]any{[]byte("12.3456"), []byte("2026-01-02 00:00:00.120000"), nil, []byte{255, 0}, []byte("2026-01-02"), "01:02:03.120000"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		amount string
		stamp  time.Time
		note   any
		same   bool
	}{
		{"12.345600", tm, nil, true}, {"12.35", tm, nil, false}, {"12.3456", tm, "", false}, {"12.3456", tm.Add(time.Microsecond), nil, false},
	} {
		dst := copyCheck{fields: fields}
		if err := dst.add([]any{tc.amount, tc.stamp, tc.note, []byte{255, 0}, day, "01:02:03.12"}); err != nil {
			t.Fatal(err)
		}
		if (dst.sum == src.sum) != tc.same {
			t.Error("incorrect normalized readback")
		}
	}
}
