package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestDemo(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	ctx := context.Background()
	for _, i := range h.list() {
		s := h.get(i.ID)
		if i.SyncOnly {
			continue
		}
		testCommands(t, s, i.ID)
		tables, err := s.schema(ctx)
		if err != nil || len(tables) < 4 {
			t.Fatalf("schema: %v %v", tables, err)
		}
		for _, tbl := range tables {
			r, err := s.run(ctx, query{Text: "SELECT * FROM " + tbl.Name, Limit: 2})
			if err != nil || len(r.Rows) != 2 || len(r.Columns) != len(tbl.Fields) {
				t.Fatalf("table %s: %v %+v", tbl.Name, err, r)
			}
		}
	}
	s := h.get("shop_demo")
	r, err := s.run(ctx, query{Text: "-- 近期订单\nSELECT * FROM orders ORDER BY created_at DESC LIMIT 100;", Limit: 30})
	if err != nil || len(r.Rows) != 30 || !r.Truncated || r.Rows[0][0] != int64(10360) {
		t.Fatalf("result: %v %+v", err, r)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Millisecond*5)
	defer cancel()
	if _, err = s.run(ctx, query{Text: "SELECT count(*) FROM orders a, orders b, orders c, orders d", Limit: 1}); err == nil {
		t.Fatal("timeout not enforced")
	}
	if _, err = s.run(context.Background(), query{Text: "SELECT * FROM orders", Limit: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("DELETE FROM orders"); err == nil {
		t.Fatal("query_only was not enabled")
	}
}

func TestReadOnly(t *testing.T) {
	s := source{Info: info{ID: "ro", Name: "demo"}}
	for _, stmt := range []string{"DROP TABLE x", "delete from x", "insert into x values(1)", "UPDATE x SET a=1", "SET ROLE x", "SELECT 1; DELETE FROM x", "/* test */ TRUNCATE x", "WITH x AS (DELETE FROM y RETURNING *) SELECT * FROM x", "EXPLAIN ANALYZE DELETE FROM x", "SELECT 1 INTO OUTFILE 'x'", "/*!50000 DROP */ SELECT 1", "/*M! SET x */ SELECT 2", "ATTACH DATABASE 'file' AS db", "PRAGMA query_only = OFF", "SELECT load_extension('x')"} {
		if _, err := s.run(context.Background(), query{Text: stmt, Confirm: "demo", Token: "x"}); err == nil {
			t.Fatalf("allowed %q", stmt)
		}
	}
	for _, stmt := range []string{"select * from x;", "-- 注释\n/* ok */\nshow tables;", "EXPLAIN SELECT 1", "WITH test AS (SELECT 1) SELECT * FROM test"} {
		if write, err := classifySQL(stmt); err != nil || write {
			t.Fatalf("read %s: %v", stmt, err)
		}
	}
}

func TestChallenge(t *testing.T) {
	s := source{Info: info{Name: "dev", Writable: true}}
	q := query{Text: "DELETE FROM x"}
	key, err := s.authorize(q)
	if err != nil || key == "" {
		t.Fatal("challenge missing")
	}
	q.Token = key
	q.Confirm = "dev"
	if next, err := s.authorize(q); err != nil || next != "" {
		t.Fatal("confirmation failed")
	}
	if _, err := s.authorize(q); err == nil {
		t.Fatal("token reused")
	}
	q.Token, _ = s.authorize(query{Text: "DROP TABLE x"})
	if _, err := s.authorize(q); err == nil {
		t.Fatal("accepted changed statement")
	}
	q.Token, _ = s.authorize(query{Text: q.Text})
	s.pending[q.Token] = challenge{text: q.Text, expires: time.Now().Add(-time.Second)}
	if _, err := s.authorize(q); err == nil {
		t.Fatal("expired token")
	}
}

func TestRedisCommands(t *testing.T) {
	args, write, err := parseRedis(`set "foo bar" 'a b' EX 30`)
	if err != nil || !write || len(args) != 5 || args[1] != "foo bar" || args[2] != "a b" {
		t.Fatal(args, err)
	}
	for _, line := range []string{"keys *", "flushall", "CONFIG GET *", "EVAL x", "GET a\nDEL b", "lrange x 0 -1", "SCAN 0 COUNT 50000", "get 'test"} {
		if _, _, err := parseRedis(line); err == nil {
			t.Fatalf("accepted %s", line)
		}
	}
}

func TestHTTP(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	api := handler(h)
	for _, tc := range []struct {
		host, origin, header string
		want                 int
	}{
		{"localhost:7788", "http://localhost:7788", "1", 200},
		{"localhost:7788", "https://example.com", "1", 403},
		{"example.com:7788", "", "1", 403},
		{"localhost:7788", "", "", 403},
	} {
		req := httptest.NewRequest(http.MethodPost, "http://"+tc.host+"/api/query", strings.NewReader(`{"source":"shop_demo","text":"SELECT 1 AS ok"}`))
		req.Header.Set("X-DataDeck", tc.header)
		req.Header.Set("Origin", tc.origin)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, req)
		if w.Code != tc.want {
			t.Fatal(tc, w.Body.String())
		}
		if w.Code == 200 {
			var data result
			if json.Unmarshal(w.Body.Bytes(), &data) != nil || len(data.Rows) != 1 || data.Rows[0][0] != float64(1) {
				t.Fatal(w.Body.String())
			}
		}
	}
}

func TestTableExport(t *testing.T) {
	s, err := createDemo("shop_demo")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	data, n, err := s.exportCSV(context.Background(), exportRequest{Table: "orders"})
	if err != nil || n != 360 || !strings.HasPrefix(string(data), "\ufeffid,order_no,customer") {
		t.Fatalf("rows=%d err=%v", n, err)
	}
	if strings.Count(string(data), "\n") != 361 {
		t.Fatal("incomplete CSV")
	}
	if _, _, err = s.exportCSV(context.Background(), exportRequest{Table: "orders LIMIT 1"}); err == nil {
		t.Fatal("unknown table exported")
	}
	if safeCell("  =1+1") != "'  =1+1" || safeCell("ordinary") != "ordinary" {
		t.Fatal("CSV formula handling")
	}
}

func testCommands(t *testing.T, s *source, key string) {
	t.Helper()
	data, err := os.ReadFile("web/src/commands.json")
	if err != nil {
		t.Fatal(err)
	}
	var cmds map[string]map[string]string
	if err = json.Unmarshal(data, &cmds); err != nil || len(cmds[key]) == 0 {
		t.Fatal("no commands for", key)
	}
	for label, stmt := range cmds[key] {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		res, err := s.run(ctx, query{Text: stmt, Limit: 100})
		cancel()
		if err != nil || res.Token != "" || len(res.Columns) == 0 {
			t.Errorf("command %s: %v", label, err)
		}
	}
}

func TestExportRefusesPartialFiles(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`CREATE VIEW oversized AS
		WITH RECURSIVE seq(n) AS (VALUES (1) UNION ALL SELECT n+1 FROM seq WHERE n <= 100000)
		SELECT n FROM seq; PRAGMA query_only=ON;`)
	if err != nil {
		t.Fatal(err)
	}
	s := source{db: db, Info: info{Kind: "sqlite", Demo: true}}
	data, n, err := s.exportCSV(context.Background(), exportRequest{Table: "oversized"})
	if !errors.Is(err, errExportSize) || data != nil || n != 0 {
		t.Fatalf("partial export returned, size %d rows %d error %v", len(data), n, err)
	}
}

func TestValuesAndLimits(t *testing.T) {
	var out result
	if !out.add([]any{nil, int64(9223372036854775807), []byte{0xff}}, 2) {
		t.Fatal("missing row")
	}
	if out.Rows[0][0] != nil || out.Rows[0][1] != "9223372036854775807" || out.Rows[0][2] != "base64:/w==" {
		t.Fatalf("conversion failed: %v", out.Rows)
	}
	if out.add([]any{strings.Repeat("a", 8<<20)}, 2) || !out.Truncated || len(out.Rows) != 1 {
		t.Fatal("invalid size limit")
	}
}

func TestLocalHealthProbe(t *testing.T) {
	srv := httptest.NewServer(handler(&hub{}))
	defer srv.Close()
	if err := (accessConfig{}).probe(srv.Listener.Addr().(*net.TCPAddr).Port); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.org:7788/healthz", nil)
	w := httptest.NewRecorder()
	srv.Config.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatal("health endpoint must retain Host checks")
	}
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, srv.URL+"/healthz", http.StatusTemporaryRedirect)
	}))
	defer other.Close()
	if err := (accessConfig{}).probe(other.Listener.Addr().(*net.TCPAddr).Port); err == nil {
		t.Fatal("redirect unexpectedly accepted")
	}
}
