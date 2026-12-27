package main

import (
	"crypto/rand"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSyncReconciliation(t *testing.T) {
	h, sync := testSync(t, "")
	path := filepath.Join(t.TempDir(), "test")
	password := rand.Text()
	var err error
	h.team, err = newTeam(path+".sqlite", password, true)
	if err != nil {
		t.Fatal(err)
	}
	h.automation, err = newAutomation(h, path)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	admin := teamSignIn(t, app, "admin", password)
	v := demoSpec()
	v.Mode = "incremental"
	v.Tables = []selection{{Name: "products", Cursor: "id"}}
	id, err := sync.put(t.Context(), "", v)
	if err != nil {
		t.Fatal(err)
	}
	path = "/api/sync/" + id + "/reconcile"
	testMember{}.request(t, app, "GET", path, nil, 401)
	reader := teamEdit{Name: "analyst", Role: "analyst", Password: rand.Text(), Grants: []string{grantKey(h.get(v.Source))}}
	admin.request(t, app, "POST", "/api/team/users", reader, 200)
	teamSignIn(t, app, reader.Name, reader.Password).request(t, app, "GET", path, nil, 403)
	admin.request(t, app, "GET", "/api/sync/unknown/reconcile", nil, 404)
	raw := admin.request(t, app, "GET", path, nil, 200)
	var preview reconcilePreview
	if json.Unmarshal(raw.Body.Bytes(), &preview) != nil || raw.Header().Get("Cache-Control") != "no-store" ||
		preview.Source != v.Source || preview.Target != v.Target || len(preview.Tables) != 1 ||
		preview.Tables[0] != (reconcileTable{selection: selection{Name: "products"}}) {
		t.Fatal("reconciliation leaked a cursor or returned the wrong table scope")
	}
	check := automationSpec{Kind: "compare", Name: "reconcile", Schedule: schedule{Type: "interval", Minutes: 5},
		Source: preview.Source, Target: preview.Target, Tables: []selection{preview.Tables[0].selection}}
	response := admin.request(t, app, "POST", "/api/automation", check, 200)
	var task string
	if json.Unmarshal(response.Body.Bytes(), &task) != nil || task == "" {
		t.Fatal("no check id")
	}
	if view := waitAutomation(t, h.automation, task); view.Enabled || view.Next != nil || len(view.Runs) != 0 {
		t.Fatal("saving a reconciliation activated a schedule")
	}
	admin.request(t, app, "POST", "/api/automation/"+task+"/enable", struct{}{}, 200)
	h.automation.tick(time.Now().Add(6 * time.Minute))
	view := waitAutomation(t, h.automation, task)
	if len(view.Runs) != 1 || view.Runs[0].Trigger != "scheduled" || view.Runs[0].Status != "issue" || len(view.Runs[0].Tables) != 1 {
		t.Fatal("expected a scheduled comparison to report drift")
	}
	diff := view.Runs[0].Tables[0]
	if diff.Missing != 1 || diff.Extra != 1 || diff.Changed != 1 || diff.Left != diff.Right {
		t.Fatal("same-sized tables hid a missing, extra or changed row")
	}
	admin.request(t, app, "POST", "/api/automation/"+task+"/pause", struct{}{}, 200)
	target := h.get(v.Target)
	countRows(t, target, "SELECT COUNT(*) FROM products WHERE id=99", 1)
	countRows(t, target, "SELECT COUNT(*) FROM products WHERE id=12", 0)
	countRows(t, target, "SELECT COUNT(*) FROM products WHERE price=1999", 1)
	if job := sync.list()[0]; len(job.Runs) > 0 || job.Next != nil || job.Cursors[0] != "" {
		t.Fatal("read-only check advanced the sync job")
	}
	full := demoSpec()
	full.Name = "full"
	fullID, err := sync.put(t.Context(), "", full)
	if err != nil {
		t.Fatal(err)
	}
	admin.request(t, app, "GET", "/api/sync/"+fullID+"/reconcile", nil, 400)
	sync.mu.Lock()
	_, j := sync.find(id)
	j.TargetIdentity = "changed"
	sync.mu.Unlock()
	admin.request(t, app, "GET", path, nil, 409)
}

func TestSyncReconciliationMissingKeys(t *testing.T) {
	h, _ := testSync(t, "")
	a, b := h.get("shop_demo"), h.get("sync_demo")
	if _, err := b.writer.Exec("DROP TABLE products; CREATE TABLE products(id INTEGER, name TEXT, category TEXT, price DECIMAL)"); err != nil {
		t.Fatal(err)
	}
	items, err := reconcileTables(t.Context(), a, b, []selection{{Name: "products"}, {Name: "inventory"}, {Name: "absent"}, {Name: "orders"}})
	if err != nil || len(items) != 4 || !strings.Contains(items[0].Reason, "主键") || !strings.Contains(items[1].Reason, "目标表") || !strings.Contains(items[2].Reason, "源表") || items[3].Reason != "" {
		t.Fatal("unexpected reconciliation availability for schema drift")
	}
}
