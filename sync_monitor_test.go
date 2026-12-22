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

	"github.com/mattn/go-sqlite3"
)

type captureNotifier struct {
	alerts  chan syncAlert
	failure error
}

func (c *captureNotifier) Notify(_ context.Context, a syncAlert) error {
	c.alerts <- a
	return c.failure
}

func TestSyncMonitorRate(t *testing.T) {
	start := time.Now()
	r := syncRecord{Started: start, Attempts: 1}
	f := inFlight{}
	total := int64(2000)
	f.update(copyProgress{Stage: "counting", Index: 1}, start)
	if view := f.snapshot(start, r); view.Total != nil || view.ETASeconds != nil || view.RowsPerSecond != 0 {
		t.Fatal("invented initial total or speed", view)
	}
	for i := 0; i <= 12; i++ {
		f.update(copyProgress{Stage: "copying", Table: "orders", Index: 1, Rows: 100 * int64(i), Total: &total, TableRows: 100 * int64(i), TableTotal: total}, start.Add(time.Duration(i)*time.Second))
	}
	m := f.snapshot(start.Add(12*time.Second), r)
	if m.RowsPerSecond != 100 || m.ETASeconds == nil || *m.ETASeconds != 8 || m.TableRows != 1200 || m.ElapsedMs != 12000 || m.TableIndex != 1 {
		t.Fatalf("rate/ETA %+v", m)
	}
	if stalled := f.snapshot(start.Add(25*time.Second), r); stalled.ETASeconds != nil || stalled.RowsPerSecond != 0 {
		t.Fatal("stale estimate", stalled)
	}
	f.update(copyProgress{Stage: "committing", Rows: total, Total: &total}, start.Add(26*time.Second))
	if complete := f.snapshot(start.Add(26*time.Second), r); complete.ETASeconds != nil || complete.Stage != "committing" {
		t.Fatal("commit stage", complete)
	}
}

func TestSyncRetryPolicy(t *testing.T) {
	setAlertEnv(t, "", "", "")
	_, s := testSync(t, "")
	for _, c := range [][2]int{{-1, 5}, {4, 10}, {1, -1}, {1, 4}, {2, 301}} {
		spec := demoSpec()
		spec.MaxRetries, spec.RetryDelay = c[0], c[1]
		if _, err := s.put(context.Background(), "", spec); err == nil {
			t.Fatal("accepted invalid retry policy", c)
		}
	}
	spec := demoSpec()
	spec.NotifyFailure = true
	if _, err := s.put(context.Background(), "", spec); err == nil {
		t.Fatal("unconfigured notification allowed")
	}
	spec.NotifyFailure = false
	spec.MaxRetries = 3
	spec.RetryDelay = 100
	for i, want := range []int{100, 200, 300} {
		if got := spec.backoff(i + 1); got != time.Duration(want)*time.Second {
			t.Fatal(got)
		}
	}
}

func awaitMonitor(t *testing.T, s *syncService, match func(jobView) bool) jobView {
	t.Helper()
	end := time.Now().Add(12 * time.Second)
	var j jobView
	for time.Now().Before(end) {
		j = s.list()[0]
		if match(j) {
			return j
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("last run %+v, monitor %+v", j.Runs, j.Monitor)
	return jobView{}
}

func retryFixture(t *testing.T) (*hub, *syncService, *captureNotifier, string) {
	t.Helper()
	setAlertEnv(t, "", "", "")
	h, s := testSync(t, filepath.Join(t.TempDir(), "jobs.json"))
	notifier := &captureNotifier{alerts: make(chan syncAlert, 8)}
	s.notifier = notifier
	s.alertStatus = dingTalkStatus{Configured: true}
	spec := demoSpec()
	spec.MaxRetries = 1
	spec.RetryDelay = 5
	spec.NotifyFailure = true
	id, err := s.put(context.Background(), "", spec)
	if err != nil {
		t.Fatal(err)
	}
	return h, s, notifier, id
}

// A real shared-cache SQLite read lock on the target fails the second DELETE.
// Keep a second read-only connection available for metadata preflight.
func holdOrders(t *testing.T, b *source) func() {
	t.Helper()
	b.db.SetMaxOpenConns(2)
	lock, err := b.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lock.Rollback() })
	var count int
	if err := lock.QueryRow("SELECT COUNT(*) FROM orders").Scan(&count); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := lock.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
}
func waitingRetry(j jobView) bool {
	return j.Running && j.Monitor != nil && j.Monitor.Stage == "retrying"
}

func TestSyncRetryAfterRollback(t *testing.T) {
	h, s, n, id := retryFixture(t)
	b := h.get("sync_demo")
	if _, err := b.writer.Exec("INSERT INTO customers(id) VALUES(200)"); err != nil {
		t.Fatal(err)
	}
	release := holdOrders(t, b)
	runJob(t, s, id, "enable")
	s.tick(s.list()[0].Next.Add(time.Second))
	j := awaitMonitor(t, s, waitingRetry)
	if j.Monitor.Attempt != 1 || j.Monitor.RetryAt == nil || j.Monitor.Error == "" || j.Monitor.Total != nil || j.Processed != 0 || len(j.Runs[0].Failures) != 1 {
		t.Fatal(j.Monitor)
	}
	countRows(t, b, "SELECT COUNT(*) FROM customers WHERE id=200", 1)
	if _, err := s.action(id, "run", syncConfirmation{}); err == nil {
		t.Fatal("overlapping run allowed during backoff")
	}
	plan, err := s.previewRepair(context.Background(), repairRequest{productsCheck, "data"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.applyRepair(context.Background(), syncConfirmation{Token: plan.Token, Confirm: "sync_demo"}); !errors.Is(err, errBusy) {
		t.Fatal("target reservation lost during backoff", err)
	}
	release()
	j = awaitMonitor(t, s, func(j jobView) bool { return !j.Running })
	r := j.Runs[0]
	if len(j.Runs) != 1 || r.Status != "success" || r.Trigger != "scheduled" || j.Next == nil || r.Attempts != 2 || r.Rows != 377 || r.DurationMs < 5000 || r.RowsPerSecond <= 0 || r.Notification != "" || len(n.alerts) > 0 {
		t.Fatal(j)
	}
	countRows(t, b, "SELECT COUNT(*) FROM customers WHERE id=200", 0)
	_, restored := testSync(t, s.path)
	saved := restored.list()[0]
	if saved.Running || saved.Next != nil || saved.Runs[0].Attempts != 2 || len(saved.Runs[0].Failures) != 1 || !saved.NotifyFailure || saved.RetryDelay != 5 {
		t.Fatal("restart did not preserve history without resuming")
	}
}

func TestSyncRetryExhaustion(t *testing.T) {
	h, s, n, id := retryFixture(t)
	release := holdOrders(t, h.get("sync_demo"))
	defer release()
	runJob(t, s, id, "enable")
	runJob(t, s, id, "run")
	awaitMonitor(t, s, waitingRetry)
	if len(n.alerts) != 0 {
		t.Fatal("alert emitted on transient failure")
	}
	j := awaitMonitor(t, s, func(j jobView) bool { return !j.Running && j.Runs[0].Notification == "sent" })
	r := j.Runs[0]
	if j.Next != nil || r.Status != "failed" || r.Attempts != 2 || r.Rows != 0 || len(n.alerts) != 1 {
		t.Fatal(j)
	}
	alert := <-n.alerts
	if alert.JobID != id || alert.Category != "临时故障重试耗尽" || alert.Attempts != 2 {
		t.Fatal(alert)
	}
}

func TestSyncRetryCancel(t *testing.T) {
	h, s, n, id := retryFixture(t)
	release := holdOrders(t, h.get("sync_demo"))
	runJob(t, s, id, "enable")
	runJob(t, s, id, "run")
	awaitMonitor(t, s, waitingRetry)
	if _, err := s.action(id, "cancel", syncConfirmation{}); err != nil {
		t.Fatal(err)
	}
	release()
	j := waitRun(t, s, "canceled")
	if j.Runs[0].Attempts != 1 || j.Next != nil || j.Runs[0].Notification != "" || len(n.alerts) > 0 {
		t.Fatal(j)
	}
	countRows(t, h.get("sync_demo"), "SELECT COUNT(*) FROM orders", 0)
}

func TestSyncTerminalFailureAndNotification(t *testing.T) {
	h, s, n, id := retryFixture(t)
	n.failure = errors.New("模拟机器人拒绝")
	if _, err := h.get("sync_demo").writer.Exec("CREATE TRIGGER reject BEFORE INSERT ON orders BEGIN SELECT RAISE(ABORT,'secret'); END"); err != nil {
		t.Fatal(err)
	}
	runJob(t, s, id, "run")
	j := awaitMonitor(t, s, func(j jobView) bool { return !j.Running && j.Runs[0].Notification == "failed" })
	r := j.Runs[0]
	if r.Status != "failed" || r.Attempts != 1 || r.NotificationError == "" || strings.Contains(r.Error, "secret") || len(n.alerts) != 1 {
		t.Fatal(j)
	}
	alert := <-n.alerts
	if alert.Category != "同步失败" || alert.Attempts != 1 {
		t.Fatal(alert)
	}
}

func TestSyncInterruptedDeliveryAndNoSecrets(t *testing.T) {
	setAlertEnv(t, demoHook, "mock_secret", "")
	path := filepath.Join(t.TempDir(), "jobs.json")
	h, s := testSync(t, path)
	id, err := s.put(context.Background(), "", demoSpec())
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	_, job := s.find(id)
	job.Runs = []syncRecord{{Status: "failed", Attempts: 1, Notification: "pending", Started: time.Now(), Finished: time.Now()}}
	err = s.save()
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "http://localhost:7788/api/sync", nil)
	r.Header.Set("X-DataDeck", "1")
	w := httptest.NewRecorder()
	handler(h).ServeHTTP(w, r)
	var snapshot struct {
		DingTalk dingTalkStatus `json:"dingTalk"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &snapshot) != nil || !snapshot.DingTalk.Configured {
		t.Fatal("invalid notifier status")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{"access_token", "mock_secret", "oapi.dingtalk.com"} {
		if strings.Contains(w.Body.String(), part) || strings.Contains(string(raw), part) {
			t.Fatal("secret in response or state file")
		}
	}
	setAlertEnv(t, "", "", "")
	_, restored := testSync(t, path)
	if restored.list()[0].Runs[0].Notification != "interrupted" {
		t.Fatal("alert was replayed on restart")
	}
}

// Block a real write inside the second batch, then poll the same endpoint as
// the browser. This checks that progress is visible before target commit.
func TestSyncLiveSnapshot(t *testing.T) {
	setAlertEnv(t, "", "", "")
	h, s := testSync(t, "")
	dst := h.get("sync_demo")
	reached := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	conn, err := dst.writer.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	err = conn.Raw(func(c any) error {
		return c.(*sqlite3.SQLiteConn).RegisterFunc("pause_batch", func() int {
			close(reached)
			<-release
			return 1
		}, false)
	})
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = dst.writer.Exec(`CREATE TRIGGER slow_batch BEFORE INSERT ON orders
		WHEN (SELECT COUNT(*) FROM orders)=200 BEGIN SELECT pause_batch(); END;`); err != nil {
		t.Fatal(err)
	}
	id, err := s.put(context.Background(), "", demoSpec())
	if err != nil {
		t.Fatal(err)
	}
	runJob(t, s, id, "run")
	select {
	case <-reached:
	case <-time.After(4 * time.Second):
		t.Fatal("second batch not reached")
	}
	req := httptest.NewRequest("GET", "http://localhost:7788/api/sync", nil)
	req.Header.Set("X-DataDeck", "1")
	w := httptest.NewRecorder()
	handler(h).ServeHTTP(w, req)
	var snapshot struct {
		Jobs []jobView `json:"jobs"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &snapshot); err != nil || len(snapshot.Jobs) != 1 {
		t.Fatal("monitoring endpoint", err)
	}
	job := snapshot.Jobs[0]
	m := job.Monitor
	if !job.Running || job.Current != "orders" || job.Processed != 200 || job.Runs[0].Rows != 0 || m == nil || m.Total == nil || *m.Total != 377 || m.TableRows != 200 || m.TableTotal != 360 || m.RowsPerSecond <= 0 || m.ETASeconds == nil || *m.ETASeconds < 1 || m.Stage != "copying" {
		t.Fatalf("unexpected batch snapshot %+v %+v", job, m)
	}
	close(release)
	j := waitRun(t, s, "success")
	if j.Monitor != nil || j.Runs[0].Rows != 377 {
		t.Fatal("uncommitted progress after completion", j)
	}
}
