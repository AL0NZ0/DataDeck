package main

import (
	"crypto/rand"
	"crypto/tls"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestPersonalAccount(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	changes := setupChanges(t, h)
	changes.approvalKey = ""
	path := filepath.Join(t.TempDir(), "accounts.sqlite")
	password, other := rand.Text(), rand.Text()
	legacy, err := newTeam(path, password, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = legacy.edit("admin", teamEdit{Name: "other", Password: other, Role: "admin"}, true, nil); err != nil {
		t.Fatal(err)
	}
	legacy.db.Close()
	h.team, err = newTeam(path, "", false)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	anon := testMember{}
	anon.request(t, app, "GET", "/api/sources", nil, 401)
	anon.request(t, app, "POST", "/api/team/login", map[string]string{"name": "other", "password": other}, 401)
	admin := teamSignIn(t, app, "admin", password)
	admin.request(t, app, "GET", "/api/team", nil, 404)
	admin.request(t, app, "POST", "/api/team/users", teamEdit{Name: "fixture", Role: "admin", Password: rand.Text()}, 405)
	admin.request(t, app, "PUT", "/api/team/users/other", teamEdit{Name: "other", Role: "observer"}, 405)
	admin.request(t, app, "GET", "/api/team/audit", nil, 200)
	if len(h.team.users) != 2 || h.team.users["other"].Role != "admin" {
		t.Fatal("changed dormant accounts")
	}
	const stmt = "UPDATE products SET price=199 WHERE id=2"
	a, err := assessChange(t.Context(), h.get("sync_demo"), stmt)
	if err != nil {
		t.Fatal(err)
	}
	admin.request(t, app, "POST", "/api/changes", changeRequest{Source: "sync_demo", SQL: stmt, Digest: a.digest, Actor: "fake", Note: "fixture"}, 200)
	id := changes.records[0].ID
	review := changeRequest{Action: "approve", Actor: "fake", Note: "checked"}
	admin.request(t, app, "POST", "/api/changes/"+id, review, 409)
	review.Key = password
	admin.request(t, app, "POST", "/api/changes/"+id, review, 200)
	if r := changes.records[0]; r.Status != "approved" || r.Events[0].Actor != "admin" || r.Events[1].Actor != "admin" || r.Backup != "" {
		t.Fatal("incorrect personal approval")
	}
}

func TestAccessConfiguration(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state")
	for _, ip := range []string{"0.0.0.0", "0.0.0.1", "::", "*", "localhost", "192.0.2.3:7788", "224.0.0.1", "255.255.255.255"} {
		if _, err := newAccess(state, ip, "", false); err == nil {
			t.Fatal("accepted invalid bind address", ip)
		}
	}
	cfg, err := newAccess(state, "192.0.2.3", "", false)
	if err != nil || cfg.address(7788) != "192.0.2.3:7788" {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		url, origin string
		ok          bool
	}{
		{"https://192.0.2.3:7788/", "https://192.0.2.3:7788", true},
		{"https://192.0.2.3/", "https://192.0.2.3", true},
		{"http://192.0.2.3:7788/", "", false},
		{"https://192.0.2.3:7788/", "http://192.0.2.3:7788", false},
		{"https://192.0.2.3:7788/", "https://192.0.2.3:8888", false},
		{"https://192.0.2.3:7788/", "null", false},
		{"https://example.org:7788/", "", false},
		{"https://127.0.0.1:7788/", "", false},
	} {
		r := httptest.NewRequest(http.MethodGet, tc.url, nil)
		if tc.origin != "" {
			r.Header.Set("Origin", tc.origin)
		}
		if cfg.allowed(r) != tc.ok {
			t.Fatal(tc)
		}
	}
	cfg.bridge = true
	if cfg.address(7788) != "0.0.0.0:7788" {
		t.Fatal("wrong bridge address")
	}
	if _, err = cfg.certificate(false); err == nil {
		t.Fatal("probe created certificate")
	}
	cert, err := cfg.certificate(true)
	if err != nil {
		t.Fatal(err)
	}
	reuse, err := cfg.certificate(true)
	if err != nil || !cert.Leaf.Equal(reuse.Leaf) {
		t.Fatal("unexpected certificate replacement")
	}
	srv := httptest.NewUnstartedServer(handler(&hub{access: cfg}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	defer srv.Close()
	port := srv.Listener.Addr().(*net.TCPAddr).Port
	if err = cfg.probe(port); err != nil {
		t.Fatal(err)
	}
	changed := cfg
	changed.ip = "192.0.2.4"
	if _, err := changed.certificate(false); err == nil {
		t.Fatal("incorrect certificate IP accepted")
	}
	if err = os.Chmod(cfg.bundle, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.certificate(true); err == nil {
		t.Fatal("insecure private key file accepted")
	}
}
