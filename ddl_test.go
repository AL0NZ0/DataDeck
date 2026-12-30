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

func sampleDDL() ddlRequest {
	return ddlRequest{Source: "shop_demo", Target: "sync_demo", Tables: []selection{{Name: "inventory"}, {Name: "warehouses"}}}
}
func TestDDLApproval(t *testing.T) {
	h, s := testSync(t, "")
	req := sampleDDL()
	ctx := context.Background()
	d := h.get("sync_demo")
	preview := func() ddlPreview {
		t.Helper()
		p, err := s.previewDDL(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	token := preview().Token
	for _, confirm := range []string{"wrong", "sync_demo"} {
		if _, err := s.applyDDL(ctx, syncConfirmation{Token: token, Confirm: confirm}); err == nil {
			t.Fatal("incorrect or reused approval accepted")
		}
	}
	token = preview().Token
	s.mu.Lock()
	ticket := s.changeTickets[token]
	ticket.expires = time.Now().Add(-time.Second)
	s.changeTickets[token] = ticket
	s.mu.Unlock()
	if _, err := s.applyDDL(ctx, syncConfirmation{Token: token, Confirm: "sync_demo"}); err == nil {
		t.Fatal("expired preview accepted")
	}
	p := preview()
	if p.Tables[0].Indexes != 2 || p.Tables[0].Defaults != 3 || len(p.Tables[0].Primary) != 2 {
		t.Fatal(p.Tables)
	}
	countRows(t, d, "SELECT count(*) FROM sqlite_master WHERE name IN ('inventory','warehouses')", 0)
	if _, err := s.put(ctx, "", syncSpec{Name: "not ready", Mode: "full", Schedule: schedule{Type: "manual"}, Source: req.Source, Target: req.Target, Tables: req.Tables}); err == nil {
		t.Fatal("unconfirmed job created tables")
	}
	c := syncConfirmation{Token: p.Token, Confirm: "sync_demo"}
	if n, err := s.applyDDL(ctx, c); err != nil || n != 2 {
		t.Fatalf("apply=%d %v", n, err)
	}
	if _, err := s.applyDDL(ctx, c); err == nil {
		t.Fatal("replayed")
	}
	countRows(t, d, "SELECT count(*) FROM inventory", 0)
	countRows(t, d, "SELECT count(*) FROM pragma_index_list('inventory')", 3)
	countRows(t, d, "SELECT count(*) FROM pragma_index_list('warehouses') WHERE \"unique\"=1", 1)
	if _, err := d.writer.Exec("INSERT INTO inventory(warehouse_id,product_id) VALUES(1,1)"); err != nil {
		t.Fatal(err)
	}
	countRows(t, d, "SELECT count(*) FROM inventory WHERE quantity=0 AND status='在库' AND updated_at IS NOT NULL", 1)
	id, err := s.put(ctx, "", syncSpec{Name: "new", Mode: "full", Schedule: schedule{Type: "manual"}, Source: req.Source, Target: req.Target, Tables: req.Tables})
	if err != nil {
		t.Fatal(err)
	}
	runJob(t, s, id, "run")
	if j := waitRun(t, s, "success"); j.Runs[0].Rows != 6 {
		t.Fatal(j)
	}
}
func TestDDLDriftAndConflicts(t *testing.T) {
	h, s := testSync(t, "")
	ctx := context.Background()
	src, d := h.get("shop_demo"), h.get("sync_demo")
	req := sampleDDL()
	p, err := s.previewDDL(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = src.db.Exec("PRAGMA query_only=OFF; CREATE INDEX later ON inventory(quantity); PRAGMA query_only=ON;"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.applyDDL(ctx, syncConfirmation{Token: p.Token, Confirm: "sync_demo"}); err == nil {
		t.Fatal("changed source accepted")
	}
	p, err = s.previewDDL(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.writer.Exec("CREATE TABLE warehouses(placeholder TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.applyDDL(ctx, syncConfirmation{Token: p.Token, Confirm: "sync_demo"}); err == nil {
		t.Fatal("existing target accepted")
	}
	countRows(t, d, "SELECT count(*) FROM sqlite_master WHERE name='inventory'", 0)
	countRows(t, d, "SELECT count(*) FROM pragma_table_info('warehouses') WHERE name='placeholder'", 1)
	for _, name := range []string{"orders", "daily_sales", "inventory; DROP TABLE orders", "bad_name"} {
		req.Tables = []selection{{Name: name}}
		if _, err = s.previewDDL(ctx, req); err == nil {
			t.Fatal("accepted", name)
		}
	}
	req = sampleDDL()
	req.Target = "ops_demo"
	if _, err = s.previewDDL(ctx, req); err == nil {
		t.Fatal("read-only target")
	}
}
func TestDDLRollback(t *testing.T) {
	h, s := testSync(t, "")
	d := h.get("sync_demo")
	ctx := context.Background()
	req := sampleDDL()
	req.Tables[0], req.Tables[1] = req.Tables[1], req.Tables[0]
	p, err := s.previewDDL(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.writer.Exec("CREATE INDEX idx_inventory_status ON orders(id)"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.applyDDL(ctx, syncConfirmation{Token: p.Token, Confirm: "sync_demo"}); err == nil {
		t.Fatal("index conflict unexpectedly succeeded")
	}
	if rows := s.writeList(); len(rows) != 1 || rows[0].Status != "failed" || s.guardWrite(d, req.Tables) != nil {
		t.Fatal("confirmed rollback left a write guard")
	}
	countRows(t, d, "SELECT count(*) FROM sqlite_master WHERE name IN ('inventory','warehouses')", 0)
}
func TestDDLHTTP(t *testing.T) {
	h, _ := testSync(t, "")
	api := handler(h)
	send := func(path string, body any, want int) []byte {
		raw, _ := json.Marshal(body)
		r := httptest.NewRequest("POST", "http://localhost:7788/api/sync/ddl/"+path, strings.NewReader(string(raw)))
		r.Header.Set("X-DataDeck", "1")
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatal(w.Code, w.Body.String())
		}
		return w.Body.Bytes()
	}
	var p ddlPreview
	if err := json.Unmarshal(send("preview", sampleDDL(), 200), &p); err != nil || p.Token == "" {
		t.Fatal("invalid preview")
	}
	send("apply", map[string]string{"token": p.Token, "confirm": "sync_demo", "sql": "DELETE FROM orders"}, 400)
	send("apply", syncConfirmation{Token: p.Token, Confirm: "sync_demo"}, 200)
}
func TestDDLRendering(t *testing.T) {
	def := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	d := ddlDialect{from: "postgres", to: "postgres"}
	for _, raw := range []string{"custom_func()", "now(); SELECT 1", "'abc'::text || arbitrary()", "nextval('unowned'::regclass)"} {
		if _, err := d.defaultSQL(ddlColumn{Type: "text", Default: def(raw)}, "TEXT"); err == nil {
			t.Fatal("accepted expression", raw)
		}
	}
	if _, err := d.typeSQL(ddlColumn{Type: "int); SELECT 1; --"}); err == nil {
		t.Fatal("accepted unknown type")
	}
	for _, target := range []string{"postgres", "mysql"} {
		d = ddlDialect{from: "mysql", to: target}
		src := ddlShape{Columns: []ddlColumn{{Name: "title", Type: "varchar(40)", Default: def("O'Brien"), Comment: "x'; --"}}}
		plan, err := d.render(table{Name: "items"}, src)
		if err != nil || !strings.Contains(strings.Join(plan.Statements, " "), "x''; --") || !strings.Contains(plan.Statements[0], "O''Brien") {
			t.Fatal(err, plan)
		}
	}
}
