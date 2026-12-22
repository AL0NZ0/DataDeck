package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

var productsCheck = compareRequest{"shop_demo", "sync_demo", selection{Name: "products"}}

func testRepairPreview(t *testing.T, s *syncService, kind string) repairPlan {
	t.Helper()
	p, err := s.previewRepair(context.Background(), repairRequest{productsCheck, kind})
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func TestCompareHTTP(t *testing.T) {
	h, s := testSync(t, "")
	api := handler(h)
	send := func(path string, body any, want int, out any) {
		t.Helper()
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest("POST", "http://localhost:7788/api/sync/compare"+path, strings.NewReader(string(raw)))
		req.Header.Set("X-DataDeck", "1")
		w := httptest.NewRecorder()
		api.ServeHTTP(w, req)
		if w.Code != want || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		if out != nil && json.Unmarshal(w.Body.Bytes(), out) != nil {
			t.Fatal("invalid response")
		}
	}
	var r comparisonResult
	send("", productsCheck, 200, &r)
	if !r.CanRepairData || !r.CanRepairSchema || r.Matched != 10 || r.Missing != 1 || r.Changed != 1 || r.Extra != 1 || r.SourceRows != 12 || r.TargetRows != 12 || r.DifferentBlocks != 1 {
		t.Fatalf("initial %+v", r)
	}
	var p repairPlan
	send("/preview", repairRequest{productsCheck, "data"}, 200, &p)
	if p.Affected != 2 || len(p.Statements) != 2 || strings.Contains(strings.Join(p.Statements, " "), "DELETE") {
		t.Fatal("unexpected preview")
	}
	send("/apply", map[string]any{"token": p.Token, "confirm": "sync_demo", "sql": "DELETE FROM products"}, 400, nil)
	dst := h.get("sync_demo")
	countRows(t, dst, "SELECT COUNT(*) FROM products WHERE price=1999", 1)
	c := syncConfirmation{Token: p.Token, Confirm: "sync_demo"}
	send("/apply", c, 200, nil)
	send("/apply", c, 409, nil)
	countRows(t, dst, "SELECT COUNT(*) FROM products WHERE id=99", 1)
	countRows(t, dst, "SELECT COUNT(*) FROM products WHERE price=1899", 1)
	countRows(t, h.get("shop_demo"), "SELECT COUNT(*) FROM products", 12)
	p = testRepairPreview(t, s, "schema")
	send("/apply", syncConfirmation{Token: p.Token, Confirm: "sync_demo"}, 200, nil)
	send("", productsCheck, 200, &r)
	if r.CanRepairData || r.CanRepairSchema || r.Extra != 1 || r.Matched != 12 || len(r.Schema.Changes) != 0 {
		t.Fatal(r)
	}
	send("/preview", repairRequest{productsCheck, "delete"}, 409, nil)
	send("/preview", repairRequest{productsCheck, "data"}, 409, nil)
	req := productsCheck
	req.Table.Name = "products; DELETE FROM products"
	send("", req, 409, nil)
	req.Table.Name = "inventory"
	send("", req, 409, nil)
	req.Table.Name = "daily_sales"
	send("", req, 409, nil)
	req.Target = req.Source
	send("", req, 409, nil)
}

func TestCompareStalePreview(t *testing.T) {
	h, s := testSync(t, "")
	ctx := context.Background()
	dst := h.get("sync_demo")
	reject := func(p repairPlan, confirm string) {
		t.Helper()
		if _, err := s.applyRepair(ctx, syncConfirmation{Token: p.Token, Confirm: confirm}); err == nil {
			t.Fatal("unexpected approval")
		}
	}
	p := testRepairPreview(t, s, "data")
	reject(p, "wrong")
	reject(p, "sync_demo")
	p = testRepairPreview(t, s, "data")
	s.mu.Lock()
	ticket := s.changeTickets[p.Token]
	ticket.expires = time.Now().Add(-time.Second)
	s.changeTickets[p.Token] = ticket
	s.mu.Unlock()
	reject(p, "sync_demo")
	p = testRepairPreview(t, s, "data")
	if _, err := s.applyDDL(ctx, syncConfirmation{Token: p.Token, Confirm: "sync_demo"}); err == nil {
		t.Fatal("wrong endpoint accepted")
	}
	create, err := s.previewDDL(ctx, sampleDDL())
	if err != nil {
		t.Fatal(err)
	}
	reject(repairPlan{Token: create.Token}, "sync_demo")
	p = testRepairPreview(t, s, "data")
	// SQL would still show the same new value; the old value changed.
	if _, err := dst.writer.Exec("UPDATE products SET price=2199 WHERE id=2"); err != nil {
		t.Fatal(err)
	}
	reject(p, "sync_demo")
	countRows(t, dst, "SELECT COUNT(*) FROM products WHERE price=2199", 1)
	countRows(t, dst, "SELECT COUNT(*) FROM products WHERE id=12", 0)
	p = testRepairPreview(t, s, "schema")
	if _, err := dst.writer.Exec("CREATE INDEX another ON products(name)"); err != nil {
		t.Fatal(err)
	}
	reject(p, "sync_demo")
	countRows(t, dst, "SELECT COUNT(*) FROM pragma_index_list('products') WHERE name='idx_products_category'", 0)
}

func TestCompareRollbackAndLock(t *testing.T) {
	h, s := testSync(t, "")
	ctx := context.Background()
	a, b := h.get("shop_demo"), h.get("sync_demo")
	if _, err := b.writer.Exec("UPDATE products SET name='AirTag' WHERE id=99; CREATE UNIQUE INDEX collision ON products(name)"); err != nil {
		t.Fatal(err)
	}
	plan := testRepairPreview(t, s, "data")
	_, err := s.applyRepair(ctx, syncConfirmation{Token: plan.Token, Confirm: "sync_demo"})
	if err == nil || !strings.Contains(err.Error(), "回滚") {
		t.Fatal("conflict not rolled back", err)
	}
	countRows(t, b, "SELECT COUNT(*) FROM products WHERE price=1999", 1)
	countRows(t, b, "SELECT COUNT(*) FROM products WHERE id=12", 0)
	p, err := openComparison(ctx, a, b, productsCheck.Table)
	if err != nil {
		t.Fatal(err)
	}
	p.align()
	if _, err = b.writer.Exec("UPDATE products SET price=7 WHERE id=2"); err != nil {
		t.Fatal(err)
	}
	tx, err := b.writer.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := p.writeRepairs(ctx, tx, plan.rows); err == nil || !strings.Contains(err.Error(), "锁定") {
		t.Fatal("concurrent edit missed", err)
	}
}

func TestCompareBlocks(t *testing.T) {
	h, s := testSync(t, "")
	ctx := context.Background()
	req := compareRequest{"ops_demo", "sync_demo", selection{Name: "request_logs"}}
	check := func(want int64, blocks int) {
		t.Helper()
		r, err := s.compare(ctx, req)
		if err != nil || r.Blocks != 2 || r.SourceRows != 600 || r.Missing != want || r.Matched != 600-want || r.DifferentBlocks != blocks || int64(len(r.Rows)) != min(want, maxDiffSamples) {
			t.Fatalf("missing=%d matched=%d samples=%d blocks=%d err=%v", r.Missing, r.Matched, len(r.Rows), r.DifferentBlocks, err)
		}
	}
	for i := range 3 {
		check(int64(600-200*i), 2)
		p, err := s.previewRepair(ctx, repairRequest{req, "data"})
		if err != nil || p.Affected != 200 {
			t.Fatal(err, p.Affected)
		}
		if n, err := s.applyRepair(ctx, syncConfirmation{Token: p.Token, Confirm: "sync_demo"}); err != nil || n != 200 {
			t.Fatal(err, n)
		}
	}
	check(0, 0)
	b := h.get("sync_demo")
	if _, err := b.writer.Exec("DELETE FROM request_logs WHERE id=2"); err != nil {
		t.Fatal(err)
	}
	check(1, 1)
}

func TestCompareValues(t *testing.T) {
	h, s := testSync(t, "")
	ctx := context.Background()
	src := h.get("shop_demo")
	dst := h.get("sync_demo")
	stmt := "CREATE TABLE tricky (a TEXT, b INTEGER, payload TEXT, x BLOB, PRIMARY KEY(b,a)); CREATE TABLE unkeyed (id INT); INSERT INTO unkeyed VALUES(1);"
	if _, err := src.db.Exec("PRAGMA query_only=OFF;" + stmt + `
		INSERT INTO tricky VALUES ('a',-100,'a''; DELETE FROM products; --',x'FF00'),('a',-2,NULL,NULL),('a',99,'',x'00'),('中',4,'ok',x'');
		PRAGMA query_only=ON;`); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.writer.Exec(stmt + `INSERT INTO tricky VALUES ('a',-2,'',NULL),('a',-100,'before',x'FF00');`); err != nil {
		t.Fatal(err)
	}
	req := compareRequest{"shop_demo", "sync_demo", selection{Name: "unkeyed"}}
	r, err := s.compare(ctx, req)
	if err != nil || r.SourceRows != 1 || r.TargetRows != 1 || r.DataError == "" || r.CanRepairData {
		t.Fatal(err, r)
	}
	req.Table.Name = "tricky"
	r, err = s.compare(ctx, req)
	if err != nil || r.Changed != 2 || r.Missing != 2 || len(r.Primary) != 2 {
		t.Fatal(err, r)
	}
	p, err := s.previewRepair(ctx, repairRequest{req, "data"})
	if err != nil || !strings.Contains(p.Statements[0], "a''; DELETE") {
		t.Fatal("quoting", err)
	}
	if _, err = s.applyRepair(ctx, syncConfirmation{Token: p.Token, Confirm: "sync_demo"}); err != nil {
		t.Fatal(err)
	}
	r, err = s.compare(ctx, req)
	if err != nil || r.Matched != 4 || r.DifferentBlocks != 0 {
		t.Fatal(err, r)
	}
	countRows(t, dst, "SELECT COUNT(*) FROM products", 12)
	var payload sql.NullString
	if err := dst.db.QueryRow("SELECT payload FROM tricky WHERE b=-2").Scan(&payload); err != nil || payload.Valid {
		t.Fatal(err, payload)
	}
}

func TestCompareTemporalKeys(t *testing.T) {
	p := comparison{
		from: table{Fields: []field{{Name: "seen", Type: "date", Primary: true}}},
		to:   table{Fields: []field{{Name: "seen", Type: "timestamp without time zone", Primary: true}}},
	}
	if p.align() == nil {
		t.Fatal("would truncate a timestamp to a calendar day")
	}
	p.from.Fields[0].Type = "timestamp with time zone"
	if p.align() == nil {
		t.Fatal("a local time cannot imply an instant")
	}
	p.to.Fields[0].Type = p.from.Fields[0].Type
	if err := p.align(); err != nil {
		t.Fatal(err)
	}
	f := p.from.Fields[0]
	start := time.Unix(1700000000, 0)
	a, _ := normalizeCell(f, start)
	b, _ := normalizeCell(f, start.Add(time.Millisecond))
	c, _ := normalizeCell(f, start.In(time.FixedZone("UTC+8", 8*3600)))
	if p.orderKeys(cells{a}, cells{b}) >= 0 || !sameCell(a, c) {
		t.Fatal("timestamp ordering or normalization failed")
	}
}

func TestCompareSourceDrift(t *testing.T) {
	h, s := testSync(t, "")
	p := testRepairPreview(t, s, "data")
	if _, err := h.get("shop_demo").db.Exec("PRAGMA query_only=OFF; UPDATE products SET price=1111 WHERE id=2; PRAGMA query_only=ON;"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.applyRepair(context.Background(), syncConfirmation{Token: p.Token, Confirm: "sync_demo"}); err == nil {
		t.Fatal("stale repair accepted")
	}
	countRows(t, h.get("sync_demo"), "SELECT COUNT(*) FROM products WHERE id=2 AND price=1999", 1)
}
