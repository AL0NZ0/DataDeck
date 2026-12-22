//go:build integration

package main

import (
	"crypto/rand"
	"testing"
	"time"
)

func TestAutomationPostgresStreaming(t *testing.T) {
	cfg := config{Kind: "postgres", Name: "fixture", Database: "ddinspect", User: "ddinspection", Password: rand.Text(), Host: "127.0.0.1"}
	ports, inside := startDatabaseContainer(t, "postgres:16-alpine", []int{5432, 55432}, []string{"POSTGRES_DB=" + cfg.Database, "POSTGRES_USER=" + cfg.User, "POSTGRES_PASSWORD=" + cfg.Password})
	connect := func(port int) *source {
		t.Helper()
		cfg.Port = port
		deadline := time.Now().Add(40 * time.Second)
		for time.Now().Before(deadline) {
			if src, err := openSource(t.Context(), cfg); err == nil {
				t.Cleanup(src.close)
				return src
			}
			time.Sleep(300 * time.Millisecond)
		}
		t.Fatal("PostgreSQL fixture not available")
		return nil
	}
	primary := connect(ports[0])
	// Both processes live inside one disposable container. No production endpoints.
	err := inside("sh", "-ec", `export PGPASSWORD="$POSTGRES_PASSWORD"
 pg_basebackup -h 127.0.0.1 -p 5432 -U "$POSTGRES_USER" -D /tmp/dd-standby -R -X stream
 pg_ctl -D /tmp/dd-standby -l /tmp/standby.log -o "-p 55432 -k /tmp" -w start`).Run()
	if err != nil {
		t.Fatal("start temporary standby", err)
	}
	standby := connect(ports[1])
	for role, src := range map[string]*source{"primary": primary, "standby": standby} {
		deadline := time.Now().Add(15 * time.Second)
		for {
			st, err := readReplica(t.Context(), "postgres", src.db)
			if err == nil && st.Role == role && st.Channels == 1 && st.Streaming == 1 && st.Bytes != nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("missing streaming metrics", role, st, err)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	if err := inside("pg_ctl", "-D", "/tmp/dd-standby", "-m", "fast", "-w", "stop").Run(); err != nil {
		t.Fatal(err)
	}
	v := automationSpec{Kind: "replication", Role: "primary", Minimum: 1, LagSeconds: 60, BacklogMiB: 256}
	r := runCheck(t.Context(), v, primary, nil, "scheduled")
	if r.Status != "issue" || r.Replica == nil || r.Replica.Channels != 0 {
		t.Fatal(r.Summary)
	}
}
