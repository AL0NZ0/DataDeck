package main

import (
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPlatformProbes(t *testing.T) {
	base := filepath.Join(t.TempDir(), "state")
	h, _ := testSync(t, base)
	var err error
	password := rand.Text()
	if h.team, err = newTeam(base+".team.sqlite", password, true); err != nil {
		t.Fatal(err)
	}
	if h.performance, err = newPerformance(h, base+".performance.sqlite"); err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	anon := testMember{}
	for _, url := range []string{"/healthz", "/readyz"} {
		if w := anon.request(t, app, "GET", url, nil, 204); w.Body.Len() != 0 {
			t.Fatal("public details")
		}
	}
	anon.request(t, app, "GET", "/api/platform/status", nil, 401)
	admin := teamSignIn(t, app, "admin", password)
	admin.request(t, app, "POST", "/api/team/users", teamEdit{Name: "reader", Role: "observer", Password: password}, 200)
	teamSignIn(t, app, "reader", password).request(t, app, "GET", "/api/platform/status", nil, 403)
	w := admin.request(t, app, "GET", "/api/platform/status", nil, 200)
	var out platformStatus
	if json.Unmarshal(w.Body.Bytes(), &out) != nil || !out.Ready || len(out.Issues) != 0 || strings.Contains(w.Body.String(), base) {
		t.Fatal("bad platform response")
	}
	srv := httptest.NewServer(app)
	defer srv.Close()
	port := srv.Listener.Addr().(*net.TCPAddr).Port
	if err := (accessConfig{}).probePath(port, "/readyz"); err != nil {
		t.Fatal(err)
	}
	cfg, err := newAccess(base, "192.0.2.3", "", true)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := cfg.certificate(true)
	if err != nil {
		t.Fatal(err)
	}
	// Exercise TLS pinning and the container's loopback connection with
	// the configured IP as Host, without binding to an external address.
	secure := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !cfg.allowed(r) || r.URL.Path != "/readyz" {
			w.WriteHeader(403)
			return
		}
		w.WriteHeader(204)
	}))
	secure.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	secure.StartTLS()
	defer secure.Close()
	if err := cfg.probePath(secure.Listener.Addr().(*net.TCPAddr).Port, "/readyz"); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(base+".performance.sqlite", 0400); err != nil {
		t.Fatal(err)
	}
	app = handler(h)
	anon.request(t, app, "GET", "/healthz", nil, 204)
	if resp := anon.request(t, app, "GET", "/readyz", nil, 503); resp.Body.Len() != 0 {
		t.Fatal("probe exposed storage info")
	}
	w = admin.request(t, app, "GET", "/api/platform/status", nil, 200)
	if json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Ready || len(out.Issues) != 1 || strings.Contains(w.Body.String(), base) {
		t.Fatal("storage warning")
	}
	if err := os.Chmod(base+".performance.sqlite", 0600); err != nil {
		t.Fatal(err)
	}
	monitor := &platformMonitor{h: h, started: time.Now()}
	monitor.routes(http.NewServeMux())
	if _, issues := monitor.storage(); len(issues) != 0 {
		t.Fatal("did not recover readiness")
	}
	name := base + ".performance.sqlite"
	if err := os.Rename(name, name+".moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte("not a database"), 0600); err != nil {
		t.Fatal(err)
	}
	monitor.checked = time.Time{}
	if _, issues := monitor.storage(); len(issues) == 0 {
		t.Fatal("replaced SQLite inode still ready")
	}
}

func TestPlatformTasks(t *testing.T) {
	now := time.Now()
	h := &hub{alerts: &alertService{issue: "private-fixture", book: alertBook{rejected: 4, Events: []alertEvent{{Delivery: "sent"}}, queue: []alertEvent{
		{Delivery: "pending", RetryAt: &now, Name: "private-fixture"},
		{Delivery: "pending", inFlight: true},
	}}}, automation: &automationService{warning: "private-fixture", active: 2}}
	h.changes = &changeService{records: []changeRecord{
		{changeOrder: changeOrder{Status: "scheduled", Name: "private-fixture"}},
		{changeOrder: changeOrder{Status: "restoring"}},
		{changeOrder: changeOrder{Status: "approved"}},
	}}
	p := &platformMonitor{h: h, started: now}
	h.workload.queries.Store(2)
	h.workload.exports.Store(1)
	h.workload.rejected.Store(3)
	out := p.status()
	if out.Load.Queries != 2 || out.Load.Exports != 1 || out.Load.Rejected != 3 || out.Load.QueryLimit != maxActiveQueries || out.Load.ExportLimit != maxActiveExports {
		t.Fatal("wrong query and export counters")
	}
	data, _ := json.Marshal(out)
	if out.Ready || out.Queue == nil || out.Queue.Capacity != maxQueuedNotices || out.Queue.Rejected != 4 || out.Queue.InFlight != 1 || *out.Pending != 2 || *out.Retrying != 1 || strings.Contains(string(data), "private-fixture") || out.Tasks[0].Active != 2 || out.Tasks[1].Enabled != 1 || out.Tasks[1].Active != 1 {
		t.Fatal("unexpected platform metrics")
	}
	h.alerts.mu.Lock()
	defer h.alerts.mu.Unlock()
	if got := p.status(); got.Queue != nil || got.Pending != nil || !got.Tasks[2].Unavailable {
		t.Fatal("busy scheduler reported zero")
	}
}
