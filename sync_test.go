package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testSync(t *testing.T, path string) (*hub, *syncService) {
	t.Helper()
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	s, err := newSyncService(h, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.close)
	return h, s
}
func demoSpec() syncSpec {
	return syncSpec{Name: "orders mirror", Source: "shop_demo", Target: "sync_demo", Mode: "full", Tables: []selection{{Name: "orders"}, {Name: "customers"}}, Schedule: schedule{Type: "interval", Minutes: 1}}
}

func runJob(t *testing.T, s *syncService, id, action string) {
	t.Helper()
	token, err := s.action(id, action, syncConfirmation{})
	if err != nil || token == "" {
		t.Fatalf("challenge %v", err)
	}
	if _, err = s.action(id, action, syncConfirmation{Token: token, Confirm: "sync_demo"}); err != nil {
		t.Fatal(err)
	}
}
func waitRun(t *testing.T, s *syncService, status string) jobView {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		j := s.list()[0]
		if len(j.Runs) > 0 && !j.Running {
			if j.Runs[0].Status != status {
				t.Fatalf("unexpected result: %+v", j.Runs[0])
			}
			return j
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timeout")
	return jobView{}
}
func countRows(t *testing.T, dst *source, stmt string, want int) {
	t.Helper()
	var n int
	if err := dst.db.QueryRow(stmt).Scan(&n); err != nil || n != want {
		t.Fatalf("count=%d want=%d err=%v", n, want, err)
	}
}
func TestFullScheduleAndFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.json")
	h, s := testSync(t, path)
	d := h.get("sync_demo")
	id, err := s.put(context.Background(), "", demoSpec())
	if err != nil {
		t.Fatal(err)
	}
	countRows(t, d, "SELECT count(*) FROM orders", 0)
	if _, err = d.db.Exec("DELETE FROM orders"); err == nil {
		t.Fatal("console connection can write to demo")
	}
	token, _ := s.action(id, "run", syncConfirmation{})
	if _, err = s.action(id, "enable", syncConfirmation{Token: token, Confirm: "sync_demo"}); err == nil {
		t.Fatal("token for different action accepted")
	}
	if _, err = s.action(id, "run", syncConfirmation{Token: token, Confirm: "sync_demo"}); err == nil {
		t.Fatal("replay accepted")
	}
	runJob(t, s, id, "enable")
	j := s.list()[0]
	if j.Next == nil || len(j.Runs) > 0 {
		t.Fatal("unexpected immediate run")
	}
	s.tick(j.Next.Add(time.Second))
	j = waitRun(t, s, "success")
	if j.Runs[0].Trigger != "scheduled" || j.Runs[0].Rows != 377 || j.Next == nil {
		t.Fatal("missing schedule")
	}
	countRows(t, d, "SELECT count(*) FROM orders", 360)
	if err = s.remove(id); err == nil {
		t.Fatal("deleted enabled task")
	}
	if _, err = d.writer.Exec("DELETE FROM orders WHERE id=10360; CREATE TRIGGER stop_copy BEFORE INSERT ON customers BEGIN SELECT RAISE(ABORT, 'test'); END"); err != nil {
		t.Fatal(err)
	}
	runJob(t, s, id, "run")
	j = waitRun(t, s, "failed")
	if j.Next != nil {
		t.Fatal("failure did not pause schedule")
	}
	countRows(t, d, "SELECT count(*) FROM orders", 359)
	countRows(t, d, "SELECT count(*) FROM customers", 17)
	if _, err = d.writer.Exec("DROP TRIGGER stop_copy"); err != nil {
		t.Fatal(err)
	}
	runJob(t, s, id, "run")
	waitRun(t, s, "success")
	countRows(t, d, "SELECT count(*) FROM orders", 360)
	runJob(t, s, id, "enable")
	_, restored := testSync(t, path)
	j = restored.list()[0]
	if j.Next != nil || len(j.Runs) != 3 || !j.Connected {
		t.Fatal("restore failed")
	}
	if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0600 {
		t.Fatal("state file permissions")
	}
}

func TestIncrementalPositions(t *testing.T) {
	h, s := testSync(t, "")
	src := h.get("shop_demo")
	d := h.get("sync_demo")
	spec := demoSpec()
	spec.Mode = "incremental"
	spec.Tables[0].Cursor = "id"
	spec.Tables[1].Cursor = "created_at"
	id, err := s.put(context.Background(), "", spec)
	if err != nil {
		t.Fatal(err)
	}
	runJob(t, s, id, "run")
	j := waitRun(t, s, "success")
	if j.Cursors[0] != "10360" || j.Cursors[1] == "" {
		t.Fatal(j.Cursors)
	}
	if _, err = src.db.Exec(`PRAGMA query_only=OFF;
	INSERT INTO orders(id) VALUES(10361);
	UPDATE customers SET name='new',created_at=(SELECT MAX(created_at) FROM customers) WHERE id=2;
	PRAGMA query_only=ON`); err != nil {
		t.Fatal(err)
	}
	runJob(t, s, id, "run")
	j = waitRun(t, s, "success")
	if j.Runs[0].Rows != 3 || j.Cursors[0] != "10361" {
		t.Fatal(j)
	}
	countRows(t, d, "SELECT COUNT(*) FROM customers WHERE id=2 AND name='new'", 1)
	countRows(t, d, "SELECT COUNT(*) FROM orders", 361)
	if _, err = src.db.Exec("PRAGMA query_only=OFF;INSERT INTO orders(id) VALUES(10362);INSERT INTO customers(id) VALUES(33);PRAGMA query_only=ON"); err != nil {
		t.Fatal(err)
	}
	runJob(t, s, id, "run")
	j = waitRun(t, s, "failed")
	if j.Cursors[0] != "10361" {
		t.Fatal("position advanced on failure")
	}
	countRows(t, d, "SELECT count(*) FROM orders", 361)
	spec.Schedule = schedule{Type: "daily", At: "02:05"}
	if _, err = s.put(context.Background(), id, spec); err != nil {
		t.Fatal(err)
	}
	if s.list()[0].Cursors[0] != "10361" {
		t.Fatal("lost position on edit")
	}
	if err = s.remove(id); err != nil || len(s.list()) != 0 {
		t.Fatal("delete failed")
	}
}

func TestSyncValidation(t *testing.T) {
	_, s := testSync(t, "")
	cases := []func(*syncSpec){
		func(q *syncSpec) { q.Target = q.Source }, func(q *syncSpec) { q.Target = "ops_demo" },
		func(q *syncSpec) { q.Tables = nil }, func(q *syncSpec) { q.Tables[0].Name = "daily_sales" },
		func(q *syncSpec) { q.Tables[0].Name = "orders; SELECT 1" },
		func(q *syncSpec) { q.Tables[1] = q.Tables[0] }, func(q *syncSpec) { q.Schedule.Minutes = 0 },
		func(q *syncSpec) { q.Mode = "incremental"; q.Tables[0].Cursor = "customer" },
		func(q *syncSpec) { q.Mode = "unknown" },
	}
	for i, change := range cases {
		spec := demoSpec()
		change(&spec)
		if _, err := s.put(context.Background(), "", spec); err == nil {
			t.Fatalf("case %d accepted", i)
		}
	}
	now := time.Date(2026, 1, 30, 12, 31, 0, 0, time.Local)
	next, err := (schedule{Type: "daily", At: "12:30"}).next(now)
	if err != nil || next.Day() != 31 || next.Hour() != 12 || next.Minute() != 30 {
		t.Fatal(next, err)
	}
}
func TestSyncAPI(t *testing.T) {
	h, _ := testSync(t, "")
	api := handler(h)
	request := func(method, path string, body any) string {
		raw, _ := json.Marshal(body)
		r := httptest.NewRequest(method, "http://localhost:7788/api/sync"+path, strings.NewReader(string(raw)))
		r.Header.Set("X-DataDeck", "1")
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatalf("request: %s %s", path, w.Body.String())
		}
		return w.Body.String()
	}
	id := struct {
		ID string `json:"id"`
	}{}
	if err := json.Unmarshal([]byte(request(http.MethodPost, "", demoSpec())), &id); err != nil || id.ID == "" {
		t.Fatal("missing id")
	}
	list := request(http.MethodGet, "", nil)
	if strings.Contains(list, "Identity") || !strings.Contains(list, id.ID) {
		t.Fatal("wrong public fields")
	}
	request(http.MethodDelete, "/"+id.ID, nil)
}

func TestSyncBlockedAndCancellation(t *testing.T) {
	h, s := testSync(t, "")
	spec := demoSpec()
	id, err := s.put(context.Background(), "", spec)
	if err != nil {
		t.Fatal(err)
	}
	spec.Name = "same target"
	other, err := s.put(context.Background(), "", spec)
	if err != nil {
		t.Fatal(err)
	}
	// Hold the only connection so that the first run cannot finish preflight.
	conn, err := h.get("shop_demo").db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	runJob(t, s, id, "run")
	if _, err := s.action(id, "run", syncConfirmation{}); err == nil {
		t.Fatal("overlapping run")
	}
	if err := s.disconnect("shop_demo"); err == nil || !strings.Contains(err.Error(), "同步") {
		t.Fatal("disconnect not blocked")
	}
	token, err := s.action(other, "run", syncConfirmation{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.action(other, "run", syncConfirmation{Token: token, Confirm: "sync_demo"}); !errors.Is(err, errBusy) {
		t.Fatal("concurrent target write", err)
	}
	if _, err = s.action(id, "cancel", syncConfirmation{}); err != nil {
		t.Fatal(err)
	}
	if err = s.remove(other); err != nil {
		t.Fatal(err)
	}
	j := waitRun(t, s, "canceled")
	if j.Next != nil {
		t.Fatal("canceled job still enabled")
	}
}
func TestSyncCanceledBeforeCommit(t *testing.T) {
	h, _ := testSync(t, "")
	a, b := h.get("shop_demo"), h.get("sync_demo")
	plans, _, err := planSync(context.Background(), a, b, demoSpec())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, _, err = copyTables(ctx, a, b, plans, nil, func(_ string, n int64) {
		if n > 0 {
			cancel()
		}
	})
	if err == nil {
		t.Fatal("canceled operation committed")
	}
	// Wait for database/sql to finish rolling back the target transaction.
	conn, err := b.writer.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	countRows(t, b, "SELECT count(*) FROM orders", 0)
}
