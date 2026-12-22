//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// This test uses only an ephemeral loopback container. Separate connections
// make the holder idle in an open transaction while another client waits.
func TestLiveMySQL(t *testing.T) {
	t.Parallel()
	cfg := config{Kind: "mysql", Name: "mysql-live", Database: "ddlive", Host: "127.0.0.1", User: "root", Password: rand.Text()}
	restricted := cfg
	restricted.User, restricted.Password = "scoped_reader", rand.Text()
	cfg.Port = startContainer(t, "mysql:8.4", 3306, []string{
		"MYSQL_DATABASE=" + cfg.Database, "MYSQL_ROOT_PASSWORD=" + cfg.Password, "MYSQL_ROOT_HOST=%",
		"MYSQL_USER=" + restricted.User, "MYSQL_PASSWORD=" + restricted.Password,
	})
	restricted.Port = cfg.Port
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()
	var src *source
	for ctx.Err() == nil {
		var err error
		src, err = openSource(ctx, cfg)
		if err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if src == nil {
		t.Fatal("MySQL fixture unavailable")
	}
	defer src.close()
	checkAlertSample(t, src)
	exec := func(stmt string) {
		t.Helper()
		if _, err := src.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE locks_fixture (id INT PRIMARY KEY, val INT) ENGINE=InnoDB")
	exec("INSERT INTO locks_fixture VALUES (12345678,0)")
	checkPerformanceAdapter(t, ctx, src, "SELECT val FROM locks_fixture WHERE id=1", true)
	exec("SELECT SLEEP(0.06), 'private_literal'")
	initial := src.sampleLive(ctx)
	if len(initial.Issues) > 0 {
		t.Fatalf("initial sample: %v", initial.Issues)
	}
	for _, key := range []string{"waiting", "active", "maxConnections", "connections", "slowTotal"} {
		if _, ok := initial.Values[key]; !ok {
			t.Fatalf("missing %s", key)
		}
	}
	if _, ok := initial.Counters["tps"]; !ok || initial.Counters["qps"] == 0 {
		t.Fatal("missing counters")
	}
	if len(initial.Sessions) > 0 || len(initial.Locks) > 0 {
		t.Fatal("sampler saw itself or phantom waits")
	}
	connection := func() (*sql.Conn, string) {
		t.Helper()
		conn, err := src.db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var id string
		if err = conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
			t.Fatal(err)
		}
		return conn, id
	}
	holder, holderID := connection()
	defer holder.Close()
	tx, err := holder.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "UPDATE locks_fixture SET val=val+1 WHERE id=12345678"); err != nil {
		t.Fatal(err)
	}
	waiter, waiterID := connection()
	defer waiter.Close()
	sleeper, sleepID := connection()
	defer sleeper.Close()
	work, stop := context.WithCancel(ctx)
	defer stop()
	updated := make(chan error, 1)
	go func() {
		_, err := waiter.ExecContext(work, "UPDATE locks_fixture SET val=val+2 WHERE id=12345678")
		updated <- err
	}()
	slept := make(chan error, 1)
	go func() {
		_, err := sleeper.ExecContext(work, "SELECT SLEEP(20), 'private_literal'")
		slept <- err
	}()
	var r liveSnapshot
	for deadline := time.Now().Add(8 * time.Second); time.Now().Before(deadline); {
		r = src.sampleLive(ctx)
		if len(r.Locks) > 0 && len(r.Sessions) >= 3 && r.Locks[0].Seconds >= 1 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if len(r.Issues) > 0 {
		t.Fatal(r.Issues)
	}
	checkOpenTransaction(t, ctx, src, holderID, "12345678")
	if len(r.Locks) != 1 || r.Locks[0].Waiting != waiterID || r.Locks[0].Blocking != holderID || r.Locks[0].Seconds < 1 || r.Values["waiting"] < 1 {
		t.Fatalf("wrong lock or wait time: %+v wait count %v", r.Locks, r.Values["waiting"])
	}
	if !strings.Contains(r.Locks[0].Resource, "locks_fixture") {
		t.Fatal("missing table")
	}
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{"private_literal", "12345678", cfg.Host, cfg.Password, restricted.Password} {
		if strings.Contains(string(raw), private) {
			t.Fatal("live diagnostics leaked a literal, row key or connection metadata")
		}
	}
	sessions := map[string]liveSession{}
	for _, s := range r.Sessions {
		sessions[s.ID] = s
	}
	if len(sessions) != 3 || sessions[holderID].State != "Sleep" || sessions[waiterID].Wait == "" || !strings.Contains(strings.ToUpper(sessions[sleepID].SQL), "SLEEP") {
		t.Fatal("expected idle holder, blocked writer and active query")
	}
	found := false
	for i, d := range r.Slow {
		if i > 0 && d.AvgMs > r.Slow[i-1].AvgMs {
			t.Fatal("digest ranking out of order")
		}
		if strings.Contains(d.SQL, "private_literal") || strings.Contains(strings.ToLower(d.SQL), "dd_live_") {
			t.Fatal("raw query or sampler in digest list")
		}
		if strings.Contains(strings.ToUpper(d.SQL), "SLEEP") && d.Calls > 0 && d.AvgMs >= 50 && d.MaxMs >= 50 && d.TotalMs >= 50 {
			found = true
		}
	}
	if !found {
		t.Fatal("expected timed statement digest")
	}
	limited, err := openSource(ctx, restricted)
	if err != nil {
		t.Fatal("restricted fixture unavailable")
	}
	defer limited.close()
	partial := limited.sampleLive(ctx)
	if partial.Issues["sessions"] == "" || partial.Issues["locks"] == "" || partial.Issues["slow"] == "" || len(partial.Sessions)+len(partial.Locks)+len(partial.Slow) > 0 {
		t.Fatal("restricted connection should report unavailable diagnostics")
	}
	// The restricted account belongs to this disposable container only.
	// Grant access to the three lock tables without the global PROCESS privilege.
	for _, name := range []string{"threads", "data_locks", "data_lock_waits"} {
		exec("GRANT SELECT ON performance_schema." + name + " TO 'scoped_reader'@'%'")
	}
	partial = limited.sampleLive(ctx)
	if len(partial.Locks) != 1 || partial.Locks[0].Blocking != holderID ||
		partial.Locks[0].Seconds != -1 || !strings.Contains(partial.Issues["locks"], "PROCESS") {
		t.Fatalf("missing lock edges without PROCESS privilege: %+v / %+v", partial.Locks, partial.Issues)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err = <-updated; err != nil {
		t.Fatal(err)
	}
	stop()
	<-slept
	end := src.sampleLive(ctx)
	if len(end.Locks) != 0 || end.Counters["qps"] <= initial.Counters["qps"] || end.Counters["tps"] <= initial.Counters["tps"] {
		t.Fatal("lock remained or counters did not advance")
	}
}
