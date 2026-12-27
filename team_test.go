package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testMember struct {
	id     string
	cookie *http.Cookie
}

func (m testMember) request(t *testing.T, app http.Handler, method, path string, input any, want int) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(method, "http://localhost:7788"+path, bytes.NewReader(raw))
	r.Header.Set("X-DataDeck", "1")
	if m.cookie != nil {
		r.AddCookie(m.cookie)
	}
	if m.id != "" {
		r.Header.Set("X-DataDeck-Session", m.id)
	}
	w := httptest.NewRecorder()
	app.ServeHTTP(w, r)
	if w.Code != want {
		t.Fatalf("%s %s expected %d got %d", method, path, want, w.Code)
	}
	return w
}
func teamSignIn(t *testing.T, app http.Handler, name, password string) testMember {
	t.Helper()
	w := testMember{}.request(t, app, "POST", "/api/team/login", map[string]string{"name": name, "password": password}, 200)
	var result struct{ Session string }
	cookies := w.Result().Cookies()
	if json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Session == "" || len(cookies) != 1 || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteStrictMode {
		t.Fatal("invalid login")
	}
	return testMember{result.Session, cookies[0]}
}

func TestTeamPolicy(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	changes := setupChanges(t, h)
	bootstrap, secret := rand.Text(), rand.Text()
	h.team, err = newTeam(filepath.Join(t.TempDir(), "test.sqlite"), bootstrap, true)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	anon := testMember{}
	anon.request(t, app, "GET", "/healthz", nil, 204)
	anon.request(t, app, "GET", "/api/sources", nil, 401)
	anon.request(t, app, "GET", "/api/diagnostics/shop_demo/slow", nil, 401)
	anon.request(t, app, "POST", "/api/query", nil, 401)
	admin := teamSignIn(t, app, "admin", bootstrap)
	testMember{id: admin.id}.request(t, app, "GET", "/api/team", nil, 401)
	testMember{cookie: admin.cookie}.request(t, app, "GET", "/api/team", nil, 401)
	admin.request(t, app, "PUT", "/api/team/users/admin", teamEdit{Name: "admin", Role: "observer"}, 400)
	reader := teamEdit{Name: "fixture", Role: "analyst", Password: secret, Grants: []string{grantKey(h.get("shop_demo"))}}
	admin.request(t, app, "POST", "/api/team/users", reader, 200)
	list := admin.request(t, app, "GET", "/api/team", nil, 200).Body.String()
	if strings.Contains(list, "salt") || strings.Contains(list, "digest") || strings.Contains(list, secret) {
		t.Fatal("password material in admin response")
	}
	m := teamSignIn(t, app, reader.Name, secret)
	raw := m.request(t, app, "GET", "/api/sources", nil, 200).Body.String()
	if !strings.Contains(raw, "shop_demo") || strings.Contains(raw, "sync_demo") || strings.Contains(raw, "ops_demo") {
		t.Fatal("bad source scope")
	}
	m.request(t, app, "GET", "/api/sources/shop_demo/schema", nil, 200)
	m.request(t, app, "GET", "/api/sources/ops_demo/schema", nil, 403)
	m.request(t, app, "GET", "/api/live/ops_demo", nil, 403)
	m.request(t, app, "POST", "/api/query", query{Source: "shop_demo", Text: "SELECT 'fixture-private'"}, 200)
	m.request(t, app, "POST", "/api/query", query{Source: "ops_demo", Text: "SELECT 1"}, 403)
	m.request(t, app, "POST", "/api/query", query{Source: "shop_demo", Text: "DELETE FROM orders"}, 403)
	for _, path := range []string{"/api/team", "/api/team/audit", "/api/changes", "/api/backups", "/api/sync", "/api/profiles/runtime", "/api/alerts", "/api/automation", "/api/profiles", "/api/performance/shop_demo", "/api/inspection/shop_demo", "/api/diagnostics/shop_demo/slow", "/api/%74eam"} {
		m.request(t, app, "GET", path, nil, 403)
	}
	for _, path := range []string{"/api/team/users", "/api/changes", "/api/sources", "/api/sources/shop_demo/es-logs", "/api/test", "/api/export", "/api/automation", "/api/sync/compare", "/api/profiles/import", "/api/changes/preview"} {
		m.request(t, app, "POST", path, nil, 403)
	}
	reader.Role = "observer"
	reader.Password = ""
	admin.request(t, app, "PUT", "/api/team/users/fixture", reader, 200)
	m.request(t, app, "GET", "/api/sources", nil, 401)
	observer := teamSignIn(t, app, reader.Name, secret)
	observer.request(t, app, "POST", "/api/query", query{Source: "shop_demo", Text: "SELECT 1"}, 403)
	observer.request(t, app, "GET", "/api/sources/shop_demo/schema", nil, 403)
	metrics := observer.request(t, app, "GET", "/api/live/shop_demo", nil, 200).Body.String()
	if !strings.Contains(metrics, "values") || strings.Contains(metrics, "sessions") || strings.Contains(metrics, "slow\"") || strings.Contains(metrics, "fixture-private") {
		t.Fatal("unexpected metric details")
	}
	reader.Disabled = true
	admin.request(t, app, "PUT", "/api/team/users/fixture", reader, 200)
	observer.request(t, app, "GET", "/api/live/shop_demo", nil, 401)
	anon.request(t, app, "POST", "/api/team/login", map[string]string{"name": reader.Name, "password": secret}, 401)
	stmt := "UPDATE products SET price=199 WHERE id=2"
	a, err := assessChange(t.Context(), h.get("sync_demo"), stmt)
	if err != nil {
		t.Fatal(err)
	}
	req := changeRequest{Actor: "spoofed", Source: "sync_demo", Note: "review fixture", Digest: a.digest, SQL: stmt}
	w := admin.request(t, app, "POST", "/api/changes", req, 200)
	var order changeOrder
	if json.Unmarshal(w.Body.Bytes(), &order) != nil || order.Events[0].Actor != "admin" {
		t.Fatal("untrusted actor")
	}
	admin.request(t, app, "POST", "/api/changes/"+order.ID, changeRequest{Actor: "another", Key: changes.approvalKey, Action: "approve", Note: "checked"}, 409)
	reviewer := teamEdit{Name: "reviewer", Role: "admin", Password: rand.Text()}
	admin.request(t, app, "POST", "/api/team/users", reviewer, 200)
	partner := teamSignIn(t, app, reviewer.Name, reviewer.Password)
	partner.request(t, app, "POST", "/api/changes/"+order.ID, changeRequest{Action: "approve", Key: changes.approvalKey, Note: "checked"}, 200)
	at := time.Now().Add(time.Minute)
	admin.request(t, app, "POST", "/api/changes/"+order.ID, changeRequest{Action: "schedule", Confirm: "sync_demo", Source: "sync_demo", RunAt: &at}, 200)
	reviewer.Password = ""
	reviewer.Disabled = true
	admin.request(t, app, "PUT", "/api/team/users/reviewer", reviewer, 200)
	reviewer.Disabled = false
	admin.request(t, app, "PUT", "/api/team/users/reviewer", reviewer, 200)
	partner.request(t, app, "GET", "/api/team", nil, 401)
	if r, err := changes.find(order.ID); err != nil || r.Status != "expired" {
		t.Fatal("demoted signer retained a scheduled change")
	}
	audit := admin.request(t, app, "GET", "/api/team/audit", nil, 200).Body.String()
	for _, private := range []string{admin.id, admin.cookie.Value, secret, bootstrap, changes.approvalKey, "fixture-private", "SELECT", "UPDATE", "DELETE FROM"} {
		if strings.Contains(audit, private) {
			t.Fatal("audit leaked private data")
		}
	}
	if !strings.Contains(audit, "fixture") || !strings.Contains(audit, "403") || !strings.Contains(audit, "approve") {
		t.Fatal("audit missing actor/status/action")
	}
	admin.request(t, app, "POST", "/api/team/logout", nil, 200)
	admin.request(t, app, "GET", "/api/team", nil, 401)
}

func TestTeamPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "team.sqlite")
	if s, err := newTeam(path, "", false); s != nil || err == nil {
		t.Fatal("personal mode requires bootstrap")
	}
	if _, err := newTeam(path, "", true); err == nil {
		t.Fatal("required mode started without database")
	}
	if _, err := newTeam(path, "short", false); err == nil {
		t.Fatal("weak bootstrap")
	}
	secret, next := rand.Text(), rand.Text()
	s, err := newTeam(path, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	id, _, _, _, err := s.login("admin", secret)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.changePassword("admin", secret, next); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.sessions[id]; ok {
		t.Fatal("session not revoked")
	}
	s.db.Close()
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm() != 0600 {
		t.Fatal("database permissions")
	}
	raw, err := os.ReadFile(path)
	if err != nil || bytes.Contains(raw, []byte(secret)) || bytes.Contains(raw, []byte(next)) {
		t.Fatal("password stored in plaintext")
	}
	s, err = newTeam(path, "", false)
	if err != nil || s == nil {
		t.Fatal("lost login requirement")
	}
	if _, _, _, _, err = s.login("admin", secret); err != teamLoginError {
		t.Fatal("accepted old password")
	}
	if _, _, _, _, err = s.login("admin", next); err != nil {
		t.Fatal(err)
	}
	s.failures["admin"] = loginFailures{5, time.Now().Add(time.Minute)}
	if _, _, _, _, err = s.login("admin", next); err != errLoginLimited {
		t.Fatal("missing throttle")
	}
	s.db.Close()
	if err = os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = newTeam(path, "", false); err == nil {
		t.Fatal("open permissions accepted")
	}
	if err = os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = newTeam(path, secret, true); err == nil {
		t.Fatal("replaced corrupt database")
	}
}
func TestTeamGrants(t *testing.T) {
	cfg := config{Name: "fixture", Kind: "redis", Host: "localhost", Port: 6379, Database: "0"}
	src := &source{Info: info{ID: "session", ProfileID: "asset", Kind: cfg.Kind, Name: cfg.Name, Environment: "dev"}, identity: connectionIdentity(cfg)}
	u := teamUser{Name: "reader", Role: "analyst", Grants: []string{grantKey(src)}}
	if !u.canQuery(src, query{Text: "PING"}) || u.canQuery(src, query{Text: "SET key value"}) {
		t.Fatal("Redis scope")
	}
	src.Info.ID = "newsession"
	if !u.allows(src) {
		t.Fatal("reconnect lost grant")
	}
	src.Info.Writable = true
	if u.allows(src) {
		t.Fatal("writable asset granted")
	}
	src.Info.Writable = false
	cfg.Database = "2"
	src.identity = connectionIdentity(cfg)
	if u.allows(src) {
		t.Fatal("changed database inherited grant")
	}
	src.identity = connectionIdentity(config{Name: cfg.Name, Kind: cfg.Kind, Host: cfg.Host, Port: cfg.Port, Database: "0"})
	src.Info.ProfileID = ""
	if u.allows(src) {
		t.Fatal("temporary connection inherited grant")
	}
}
