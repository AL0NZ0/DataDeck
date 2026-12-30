package main

import (
	"crypto/rand"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPlatformMetricsAccess(t *testing.T) {
	for _, bad := range []string{"short", strings.Repeat("x", 257), rand.Text() + "\n", strings.Repeat("=", 64), rand.Text() + " " + rand.Text()} {
		if key, err := metricsKey(bad); err == nil || key != nil || strings.Contains(err.Error(), bad) {
			t.Fatal("invalid configuration or error disclosure")
		}
	}
	h, _ := testSync(t, filepath.Join(t.TempDir(), "state"))
	password := rand.Text()
	var err error
	h.team, err = newTeam(h.jobs.path+".team.sqlite", password, true)
	if err != nil {
		t.Fatal(err)
	}
	h.performance, err = newPerformance(h, h.jobs.path+".performance.sqlite")
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	admin := teamSignIn(t, app, "admin", password)
	admin.request(t, app, "GET", "/metrics", nil, 404)
	token := rand.Text() + rand.Text()
	h.metricsKey, err = metricsKey(token)
	if err != nil {
		t.Fatal(err)
	}
	admin.request(t, app, "GET", "/metrics", nil, 401)
	bearer := "Bearer " + token
	scrape := func(path string, headers []string, edit func(*http.Request), status int) string {
		t.Helper()
		r := httptest.NewRequest("GET", "http://localhost:7788"+path, nil)
		for _, v := range headers {
			r.Header.Add("Authorization", v)
		}
		if edit != nil {
			edit(r)
		}
		w := httptest.NewRecorder()
		app.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("scrape status %d, want %d", w.Code, status)
		}
		if status == 200 && (!strings.Contains(w.Header().Get("Content-Type"), "version=0.0.4") || w.Header().Get("Cache-Control") != "no-store") {
			t.Fatal("bad scrape headers")
		}
		if status != 200 && strings.Contains(w.Body.String(), "datadeck_") {
			t.Fatal("stats before authentication")
		}
		return w.Body.String()
	}
	for _, values := range [][]string{nil, {token}, {"Bearer " + rand.Text()}, {bearer, bearer}, {"Basic " + token}} {
		scrape("/metrics", values, nil, 401)
	}
	auth := []string{bearer}
	scrape("/metrics?token=forbidden", auth, nil, 401)
	scrape("/metrics", auth, func(r *http.Request) { r.Header.Set("Origin", "https://untrusted.invalid") }, 403)
	h.access.ip = "192.0.2.3"
	scrape("/metrics", auth, func(r *http.Request) { r.Host = h.access.ip }, 403)
	scrape("/metrics", auth, func(r *http.Request) { r.Host = h.access.ip; r.TLS = &tls.ConnectionState{} }, 200)
	h.access.ip = ""
	body := scrape("/metrics", auth, nil, 200)
	for _, want := range []string{"datadeck_ready 1\n", "datadeck_pools_supported 4\n", "datadeck_tasks_available{kind=\"sync\"} 1\n", "datadeck_sync_pending_reviews 0\n", "# TYPE datadeck_workload_rejected_total counter"} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %s", want)
		}
	}
	for _, name := range []string{token, password, h.jobs.path, "shop_demo", "sync_demo", "sqlite", "localhost"} {
		if strings.Contains(body, name) {
			t.Fatal("unexpected metric label or content")
		}
	}
	h.jobs.mu.Lock()
	h.mu.Lock()
	busy := scrape("/metrics", auth, nil, 200)
	h.mu.Unlock()
	h.jobs.mu.Unlock()
	if strings.Contains(busy, "datadeck_tasks_active{kind=\"sync\"}") || strings.Contains(busy, "datadeck_sync_pending_reviews") || strings.Contains(busy, "datadeck_pools_supported") || !strings.Contains(busy, "datadeck_pools_available 0") || !strings.Contains(busy, "datadeck_tasks_available{kind=\"sync\"} 0") {
		t.Fatal("busy measurements reported as zero")
	}
}

func TestPlatformMetricsAggregation(t *testing.T) {
	p := &platformMonitor{h: &hub{alerts: &alertService{book: alertBook{queue: []alertEvent{{inFlight: true, Name: "fixture-private"}}, totals: deliveryTotals{Sent: 20, Failed: 9, Unknown: 3}, rejected: 9}}}}
	report := poolReport{Pools: []poolSample{{Name: "fixture-private", Supported: true, Pressure: true, Sustained: true, WaitMS: 550}, {Supported: true, WaitMS: 950}, {}}}
	body := platformMetrics(p.status(), report, true)
	if strings.Contains(body, "fixture-private") {
		t.Fatal("private details in metrics")
	}
	for _, want := range []string{"ready 0", "alert_queue_pending 1", "alert_queue_capacity 400", "alert_queue_inflight 1", "alert_queue_rejected_total 9", "alert_delivery_sent_total 20", "alert_delivery_failed_total 9", "alert_delivery_unknown_total 3", "alert_queue_oldest_seconds 0", "pools_supported 2", "pools_unsupported 1", "pools_wait_seconds 1.5", "pools_sustained_pressure 1"} {
		if !strings.Contains(body, "datadeck_"+want+"\n") {
			t.Fatalf("missing %s", want)
		}
	}
}

func TestPlatformPendingWrites(t *testing.T) {
	review := &syncResolution{Actor: "admin", At: time.Now(), Outcome: "consistent", Note: "private-fixture"}
	write := func(kind, status string, review *syncResolution) writeRecord {
		return writeRecord{writeView: writeView{Kind: kind, Status: status, Review: review, TargetName: "private-fixture"}}
	}
	h := &hub{
		jobs: &syncService{
			jobs: []*syncJob{
				{jobData: jobData{Runs: []syncRecord{{Status: "failed", Uncertain: true}}}},
				{jobData: jobData{Runs: []syncRecord{{Status: "interrupted"}}}},
				{jobData: jobData{Runs: []syncRecord{{Status: "running"}, {Status: "interrupted"}}}},
				{jobData: jobData{Runs: []syncRecord{{Status: "interrupted", Review: review}}}},
			},
			writes: []writeRecord{
				write("create", "unknown", nil), write("create", "running", nil),
				write("schema", "unknown", nil), write("schema", "unknown", review),
				write("data", "unknown", nil), write("data", "unknown", nil),
				write("data", "failed", nil), write("private-fixture", "unknown", nil),
			},
		},
		backups: &backupService{restores: []writeRecord{
			write("", "unknown", nil), write("", "unknown", review), write("", "running", nil),
		}},
		changes: &changeService{records: []changeRecord{
			{changeOrder: changeOrder{Status: "unknown", Name: "private-fixture"}},
			{changeOrder: changeOrder{Status: "reviewed"}},
			{changeOrder: changeOrder{Status: "restoring"}},
			{changeOrder: changeOrder{Status: "running"}},
		}},
	}
	p := &platformMonitor{h: h}
	scrape := func() string { return platformMetrics(p.status(), poolReport{}, false) }
	body := scrape()
	if strings.Contains(body, "private-fixture") || strings.Count(body, "\ndatadeck_pending_writes{") != 6 {
		t.Fatal("unexpected pending write labels")
	}
	for _, sample := range []string{
		"# TYPE datadeck_pending_writes gauge", "datadeck_sync_pending_reviews 2",
		`datadeck_pending_writes{kind="sync"} 2`, `datadeck_pending_writes{kind="create"} 1`,
		`datadeck_pending_writes{kind="schema"} 1`, `datadeck_pending_writes{kind="data"} 2`,
		`datadeck_pending_writes{kind="restore"} 1`, `datadeck_pending_writes{kind="change"} 1`,
	} {
		if !strings.Contains(body, sample+"\n") {
			t.Errorf("missing %s", sample)
		}
	}
	h.jobs.mu.Lock()
	busy := scrape()
	h.jobs.mu.Unlock()
	if strings.Count(busy, "\ndatadeck_pending_writes{") != 2 || !strings.Contains(busy, `datadeck_pending_writes{kind="restore"} 1`) || !strings.Contains(busy, `datadeck_pending_writes{kind="change"} 1`) {
		t.Fatal("busy sync scheduler changed unrelated metrics or published stale counts")
	}
	h.backups.mu.Lock()
	h.changes.mu.Lock()
	busy = scrape()
	h.changes.mu.Unlock()
	h.backups.mu.Unlock()
	if strings.Count(busy, "\ndatadeck_pending_writes{") != 4 || strings.Contains(busy, `datadeck_pending_writes{kind="restore"}`) || strings.Contains(busy, `datadeck_pending_writes{kind="change"}`) {
		t.Fatal("busy archive or order scheduler reported pending writes")
	}
}
