package main

import (
	"strings"
	"testing"
)

func TestLiveCommand(t *testing.T) {
	for raw, want := range map[string]string{
		"   /* private */ -- 本机示例\nselect * from products": "SELECT",
		"UPDATE t SET a = 3":                    "UPDATE",
		"ALTER USER DBA WITH PASSWORD 'hidden'": "ALTER",
		"PRAGMA quick_check(1)":                 "PRAGMA",
		"SELECTOR hidden":                       "OTHER",
		"/* truncated":                          "OTHER",
		"":                                      "OTHER",
	} {
		if got := liveCommand(raw); got != want {
			t.Errorf("command = %q, want %q", got, want)
		}
	}
}

func TestLiveSQLShape(t *testing.T) {
	for _, tt := range []struct{ kind, raw, want string }{
		{"postgres", `select "items".name, price FROM public.items WHERE id = $1 AND price >= -1.52e-3;`, "SELECT items.name, price FROM public.items WHERE id = ? AND price >= - ?"},
		{"postgres", `SELECT $$test 'secret' -- text$$, $Message$中文 $other$ $Message$, $12::integer;`, "SELECT ?, ?, ?::integer"},
		{"mysql", "/* hints */ SELECT `name`,`price` FROM `inventory` WHERE `id` = ? LIMIT 100", "SELECT name, price FROM inventory WHERE id = ? LIMIT ?"},
		{"mysql", "# redacted\r\nSELECT \"hello\", 'secret''and more', 0xDEAD, 0b110, .34, 8E+9", "SELECT ?, ?, ?, ?, ?, ?"},
		{"mysql", "INSERT INTO orders (id, email, enabled) VALUES (12345, 'report@example.invalid', TRUE)", "INSERT INTO orders (id, email, enabled) VALUES (?, ?, ?)"},
		{"postgres", "UPDATE users SET email='匿名用户', city=NULL WHERE id IN (1, 2, 3) -- tracking\n RETURNING id", "UPDATE users SET email = ?, city = ? WHERE id IN (?, ?, ?) RETURNING id"},
		{"postgres", "SELECT /* internal */ pg_sleep(999) -- comment", "SELECT pg_sleep (?)"},
		{"postgres", "SELECT 'http://example.invalid', 'a@b', '192.0.2.10', '::1'", "SELECT ?, ?, ?, ?"},
		{"mysql", "SELECT 'prefix \n/**/ -- inner ; text' FROM users", "SELECT ? FROM users"},
		{"mysql", "SELECT 'foo';  /* trailing */", "SELECT ?"},
		{"postgres", "", ""},
	} {
		if got := liveSQL(tt.kind, tt.raw); got != tt.want {
			t.Errorf("%s shape = %q, want %q", tt.kind, got, tt.want)
		}
	}
}

func TestLiveSQLFallback(t *testing.T) {
	for _, tc := range []struct{ kind, raw, want string }{
		{"postgres", "SELECT 'private", "SELECT"},
		{"mysql", "SELECT \"private", "SELECT"},
		{"postgres", "SELECT $$private", "SELECT"},
		{"postgres", "SELECT $a$inside $A$ private", "SELECT"},
		{"postgres", "SELECT foo$tag$private$tag$", "SELECT"},
		{"postgres", "SELECT E'abc\\'private'", "SELECT"},
		{"mysql", "SELECT 'abc\\'private'", "SELECT"},
		{"postgres", "SELECT 1 /* inline /* deep */ private */", "SELECT"},
		{"postgres", "SELECT 1 /* /*/ private */ */", "SELECT"},
		{"mysql", "SELECT 1 /*!12345 private */", "SELECT"},
		{"mysql", "SELECT 1--private\n, 'data'", "SELECT"},
		{"mysql", "SELECT 1; SELECT private", "SELECT"},
		{"mysql", "SELECT '\\n' FROM private", "SELECT"},
		{"postgres", "SELECT '\xffprivate'", "SELECT"},
		{"mysql", "SELECT 'private\x00tail'", "SELECT"},
		{"postgres", "UPDATE users SET access_token=private", "UPDATE"},
		{"mysql", "UPDATE `users` SET `password`=private", "UPDATE"},
		{"postgres", "ALTER ROLE someone PASSWORD 'private'", "ALTER"},
		{"mysql", "SET PASSWORD FOR user = 'private'", "SET"},
		{"mysql", "GRANT SELECT ON t TO someone@host", "GRANT"},
		{"mysql", "SELECT @@hostname, @private", "SELECT"},
		{"postgres", "SELECT private::text FROM secret_store", "SELECT"},
		{"mysql", "SELECT " + strings.Repeat("x", 9000), "SELECT"},
		{"sqlite", "SELECT id FROM sample", "SELECT"},
		{"postgres", "unrecognized-verb details", "OTHER"},
	} {
		if got := liveSQL(tc.kind, tc.raw); got != tc.want {
			t.Errorf("%s fallback = %q, want %q", tc.kind, got, tc.want)
		}
	}
}

func TestLiveSQLBounded(t *testing.T) {
	if got := liveSQL("postgres", "SELECT "+strings.Repeat("name, ", 200)+"price FROM products"); len(got) > liveSQLLimit || !strings.HasSuffix(got, "...") {
		t.Fatalf("unexpected truncation, len = %d", len(got))
	}
}

func FuzzLiveSQL(f *testing.F) {
	for _, seed := range []string{"'quoted'", "/*", "line\r\n", "\\", "$tag$", "\xff", "汉字", "\x00"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, value string) {
		quoted := "'" + strings.ReplaceAll(value, "'", "''") + "'"
		for _, kind := range []string{"mysql", "postgres"} {
			if got := liveSQL(kind, "SELECT "+quoted); got != "SELECT ?" && got != "SELECT" {
				t.Fatal("quoted value was not masked")
			}
			if got := liveSQL(kind, "SELECT "+value); len(got) > liveSQLLimit || strings.ContainsAny(got, "'\"\x60\r\n\t") {
				t.Fatal("invalid display output")
			}
		}
	})
}
