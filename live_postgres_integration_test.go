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

func TestLivePostgres(t *testing.T) {
	// This fixture owns a disposable PostgreSQL server. Production sampling
	// never changes roles, installs extensions or issues workload statements.
	cfg := config{Kind: "postgres", Host: "127.0.0.1", Name: "local-live-pg", Database: "ddlive", User: "dd_fixture_pg", Password: rand.Text()}
	cfg.Port = startContainer(t, "postgres:16-alpine", 5432, []string{
		"POSTGRES_USER=" + cfg.User, "POSTGRES_PASSWORD=" + cfg.Password, "POSTGRES_DB=" + cfg.Database,
	}, "-c", "shared_preload_libraries=pg_stat_statements")
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	var src *source
	for ctx.Err() == nil {
		var err error
		if src, err = openSource(ctx, cfg); err == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if src == nil {
		t.Fatal("isolated PostgreSQL fixture unavailable")
	}
	defer src.close()
	checkAlertSample(t, src)
	exec := func(stmt string) {
		t.Helper()
		if _, err := src.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE live_rows (id integer primary key, label text)")
	exec("INSERT INTO live_rows VALUES (1,'initial'), (2,'untouched')")
	initial := src.sampleLive(ctx)
	if initial.Values["connections"] != 0 || initial.Values["active"] != 0 || initial.Values["maxConnections"] <= 0 ||
		len(initial.Sessions) != 0 || len(initial.Locks) != 0 || len(initial.Issues) != 1 || !strings.Contains(initial.Issues["slow"], "pg_stat_statements") {
		t.Fatalf("unexpected idle sample; issues %v", initial.Issues)
	}
	if _, ok := initial.Counters["tps"]; !ok || initial.Epoch == "" {
		t.Fatal("no transaction baseline")
	}

	t.Run("blocking chain and long SQL", func(t *testing.T) {
		// Three sessions participate in A <- B <- C, plus an independent slow SELECT.
		src.db.SetMaxOpenConns(6)
		defer src.db.SetMaxOpenConns(4)
		load, stop := context.WithCancel(ctx)
		defer stop()
		start := func() (*sql.Tx, string) {
			t.Helper()
			tx, err := src.db.BeginTx(load, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tx.Rollback() })
			var pid string
			if err = tx.QueryRowContext(load, "SELECT pg_backend_pid()::text").Scan(&pid); err != nil {
				t.Fatal(err)
			}
			return tx, pid
		}
		a, aPID := start()
		b, bPID := start()
		c, cPID := start()
		long, longPID := start()
		if _, err := a.ExecContext(load, "UPDATE live_rows SET label='hidden-holder' WHERE id=1"); err != nil {
			t.Fatal(err)
		}
		if _, err := b.ExecContext(load, "UPDATE live_rows SET label='hidden-middle' WHERE id=2"); err != nil {
			t.Fatal(err)
		}
		results := make(chan error, 3)
		run := func(tx *sql.Tx, stmt string) {
			_, err := tx.ExecContext(load, stmt)
			results <- err
		}
		go run(b, "UPDATE live_rows SET label='hidden-waiter-b' WHERE id=1")
		go run(c, "UPDATE live_rows SET label='hidden-waiter-c' WHERE id=2")
		go run(long, "SELECT pg_sleep(16), 'hidden-literal'")
		deadline := time.Now().Add(12 * time.Second)
		time.Sleep(5 * time.Second)
		for {
			r := src.sampleLive(ctx)
			if len(r.Issues) != 1 || r.Issues["slow"] == "" {
				t.Fatalf("missing optional stats or failed live views; issues %v", r.Issues)
			}
			if r.Values["slowActive"] >= 3 {
				if r.Values["active"] != 3 || r.Values["waiting"] != 2 || len(r.Locks) != 2 || len(r.Sessions) != 4 {
					t.Fatalf("activity mismatch; metrics %v", r.Values)
				}
				edges := map[string]string{}
				for _, edge := range r.Locks {
					if edge.Seconds < 0 || edge.Resource == "" {
						t.Fatal("no actual lock timing or type")
					}
					edges[edge.Waiting] = edge.Blocking
				}
				if edges[cPID] != bPID || edges[bPID] != aPID {
					t.Fatal("wrong blocking chain")
				}
				sessions := map[string]liveSession{}
				for _, s := range r.Sessions {
					sessions[s.ID] = s
				}
				if sessions[aPID].State != "idle in transaction" || !strings.HasPrefix(sessions[bPID].Wait, "Lock/") ||
					sessions[longPID].State != "active" || sessions[longPID].Seconds < 5 {
					t.Fatal("incorrect session state or duration")
				}
				checkOpenTransaction(t, ctx, src, aPID, "hidden-")
				raw, err := json.Marshal(r)
				if err != nil {
					t.Fatal(err)
				}
				for _, private := range []string{"hidden-", cfg.Host, cfg.User, cfg.Password} {
					if strings.Contains(string(raw), private) {
						t.Fatal("sensitive details leaked")
					}
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("long query not observed; metrics %v", r.Values)
			}
			time.Sleep(100 * time.Millisecond)
		}
		stop()
		for i := 0; i < 3; i++ {
			select {
			case <-results:
			case <-ctx.Done():
				t.Fatal("workload did not stop")
			}
		}
	})

	// Install only in the disposable fixture and verify non-public namespaces.
	exec(`CREATE SCHEMA "dd""stats"`)
	exec(`CREATE EXTENSION pg_stat_statements WITH SCHEMA "dd""stats"`)
	exec("SELECT pg_sleep(0.04), 'unshared-value'")
	exec("SELECT pg_sleep(0.03), 'unshared-value'")
	top := src.sampleLive(ctx)
	if len(top.Slow) == 0 || len(top.Issues) != 0 || len(top.Locks) != 0 || top.Values["waiting"] != 0 {
		t.Fatalf("unexpected extension stats; issues %v", top.Issues)
	}
	if v, ok := top.Values["cacheHit"]; !ok || v < 0 || v > 100 {
		t.Fatal("invalid cache hit ratio")
	}
	found := false
	for i, s := range top.Slow {
		if i > 0 && top.Slow[i-1].AvgMs < s.AvgMs {
			t.Fatal("top not sorted by mean runtime")
		}
		if strings.Contains(s.SQL, "pg_stat_activity") || strings.Contains(s.SQL, "unshared-value") {
			t.Fatal("collector SQL or literal leaked into workload summary")
		}
		if strings.Contains(s.SQL, "pg_sleep") && s.Calls >= 2 && s.AvgMs >= 30 && s.MaxMs >= s.AvgMs && s.TotalMs >= 60 {
			found = true
		}
	}
	if !found {
		t.Fatal("controlled workload missing from top statements")
	}

	exec("CREATE ROLE dd_restricted")
	low, err := openSource(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer low.close()
	low.db.SetMaxOpenConns(1)
	if _, err = low.db.ExecContext(ctx, "SET ROLE dd_restricted"); err != nil {
		t.Fatal(err)
	}
	restricted := low.sampleLive(ctx)
	for _, key := range []string{"connections", "active", "waiting", "slowActive"} {
		if _, ok := restricted.Values[key]; ok {
			t.Fatalf("metric %s falsely reported under restricted role", key)
		}
	}
	for _, key := range []string{"metrics", "sessions", "locks", "slow"} {
		if !strings.Contains(restricted.Issues[key], "pg_read_all_stats") {
			t.Fatalf("missing privilege warning %s", key)
		}
	}
	if len(restricted.Sessions)+len(restricted.Slow)+len(restricted.Locks) != 0 {
		t.Fatal("restricted results not withheld")
	}
	exec("GRANT pg_read_all_stats TO dd_restricted")
	exec(`GRANT USAGE ON SCHEMA "dd""stats" TO dd_restricted`)
	exec("REVOKE SELECT ON pg_catalog.pg_locks FROM PUBLIC")
	partial := low.sampleLive(ctx)
	if !strings.Contains(partial.Issues["locks"], "pg_locks") || len(partial.Slow) == 0 || partial.Issues["sessions"] != "" {
		t.Fatalf("lock privilege failure affected unrelated views; issues %v", partial.Issues)
	}
}
