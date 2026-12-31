//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// These tests only target disposable local containers and never read real connection profiles.
func startContainer(t *testing.T, image string, port int, env []string, args ...string) int {
	t.Helper()
	ports, _ := startDatabaseContainer(t, image, []int{port}, env, args...)
	return ports[0]
}

func startDatabaseContainer(t *testing.T, image string, ports []int, env []string, args ...string) ([]int, func(...string) *exec.Cmd) {
	t.Helper()
	return startMappedDatabase(t, image, ports, nil, env, args...)
}

// Kafka must advertise the assigned host port before startup. Other services
// let Docker choose an unused port at publish time.
func startMappedDatabase(t *testing.T, image string, ports []int, bindings map[int]int, env []string, args ...string) ([]int, func(...string) *exec.Cmd) {
	t.Helper()
	contextName := "orbstack"
	if v := os.Getenv("DATADECK_TEST_DOCKER_CONTEXT"); v != "" {
		contextName = v
	}
	docker := func(args ...string) *exec.Cmd {
		return exec.Command("docker", append([]string{"--context", contextName}, args...)...)
	}
	endpoint, err := docker("context", "inspect", contextName, "--format", "{{.Endpoints.docker.Host}}").Output()
	if err != nil || !strings.HasPrefix(string(endpoint), "unix://") {
		t.Fatal("integration tests require a local Docker context")
	}
	run := []string{"run", "--detach", "--rm", "--pull=never"}
	if runID := os.Getenv("DATADECK_TEST_DOCKER_RUN"); runID != "" {
		run = append(run, "--label", "datadeck.integration="+runID)
	}
	for _, port := range ports {
		hostPort := ""
		if bindings[port] > 0 {
			hostPort = strconv.Itoa(bindings[port])
		}
		run = append(run, "--publish", fmt.Sprintf("127.0.0.1:%s:%d", hostPort, port))
	}
	for _, v := range env {
		name, _, _ := strings.Cut(v, "=")
		run = append(run, "--env", name)
	}
	cmd := docker(append(append(run, image), args...)...)
	cmd.Env = append(os.Environ(), env...)
	raw, err := cmd.Output()
	if err != nil {
		t.Fatalf("start local %s: %v", image, err)
	}
	id := strings.TrimSpace(string(raw))
	t.Cleanup(func() {
		if err := docker("stop", "--time", "3", id).Run(); err != nil {
			t.Errorf("stop %s test container: %v", image, err)
		}
	})
	var mapped []int
	for _, port := range ports {
		out, err := docker("port", id, strconv.Itoa(port)+"/tcp").Output()
		if err != nil {
			t.Fatal(err)
		}
		host, portStr, err := net.SplitHostPort(strings.TrimSpace(string(out)))
		if err != nil || host != "127.0.0.1" {
			t.Fatal("test port is not loopback")
		}
		n, err := strconv.Atoi(portStr)
		if err != nil {
			t.Fatal(err)
		}
		mapped = append(mapped, n)
	}
	return mapped, func(args ...string) *exec.Cmd {
		return docker(append([]string{"exec", "--user", "postgres", id}, args...)...)
	}
}

func TestAdapters(t *testing.T) {
	for _, kind := range []string{"postgres", "mysql", "redis"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			cfg := config{Kind: kind, Name: "local-test", User: "ddtest", Password: rand.Text(), Database: "sandbox", Host: "127.0.0.1", Writable: true}
			switch kind {
			case "mysql":
				cfg.Port = startContainer(t, "mysql:8.4", 3306, []string{"MYSQL_USER=" + cfg.User, "MYSQL_PASSWORD=" + cfg.Password, "MYSQL_DATABASE=" + cfg.Database, "MYSQL_ROOT_PASSWORD=" + rand.Text()}, "--default-time-zone=+08:00")
			case "postgres":
				cfg.Port = startContainer(t, "postgres:16-alpine", 5432, []string{"POSTGRES_USER=" + cfg.User, "POSTGRES_PASSWORD=" + cfg.Password, "POSTGRES_DB=" + cfg.Database})
			case "redis":
				cfg.User = ""
				cfg.Database = "0"
				cfg.Port = startContainer(t, "redis:7-alpine", 6379, []string{"DD_TEST_PASSWORD=" + cfg.Password}, "sh", "-c", `exec redis-server --requirepass "$DD_TEST_PASSWORD"`)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 80*time.Second)
			defer cancel()
			var s *source
			var err error
			for ctx.Err() == nil {
				s, err = openSource(ctx, cfg)
				if err == nil {
					break
				}
				time.Sleep(800 * time.Millisecond)
			}
			if err != nil || s == nil {
				t.Fatalf("connection failed: %v", err)
			}
			testProfileRestart(t, cfg)
			h := &hub{}
			defer h.close()
			if err = h.add(s); err != nil {
				t.Fatal(err)
			}
			profile, _ := json.Marshal(h.list())
			if strings.Contains(string(profile), cfg.Password) || strings.Contains(string(profile), cfg.Host) {
				t.Fatal("private fields leaked")
			}
			stmts := []string{"CREATE TABLE reports (id INTEGER PRIMARY KEY, label VARCHAR(20))", "INSERT INTO reports VALUES (1, 'OK')"}
			read := "SELECT label FROM reports WHERE id=1"
			if kind == "redis" {
				stmts = []string{"SET reports OK"}
				read = "GET reports"
			}
			for _, stmt := range stmts {
				if kind != "redis" {
					// Direct database access is limited to test fixture setup.
					if _, err := s.db.ExecContext(ctx, stmt); err != nil {
						t.Fatal("SQL fixture setup failed")
					}
					continue
				}
				q := query{Source: s.Info.ID, Text: stmt, Limit: 5}
				c, err := s.run(ctx, q)
				if err != nil || c.Token == "" {
					t.Fatalf("challenge failed: %v", err)
				}
				q.Token, q.Confirm = c.Token, cfg.Name
				if _, err := s.run(ctx, q); err != nil {
					t.Fatal(err)
				}
				if _, err := s.run(ctx, q); err == nil {
					t.Fatal("replay accepted")
				}
			}
			checkPerformanceAdapter(t, ctx, s, read, kind == "postgres")
			if kind != "redis" {
				exerciseChange(t, h, s, "UPDATE reports SET label='fixture-private' WHERE id=1")
				var value string
				if s.db.QueryRowContext(ctx, read).Scan(&value) != nil || value != "OK" {
					t.Fatal("change not restored")
				}
			}
			tables, err := s.schema(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if kind != "redis" && (len(tables) != 1 || len(tables[0].Fields) != 2 || tables[0].Name != "reports") {
				t.Fatal("incorrect schema")
			}
			if kind != "redis" {
				t.Run("decimal-precision", func(t *testing.T) { testChangePrecision(t, ctx, h.changes, s) })
			}
			if kind == "mysql" {
				t.Run("utc-workbench", func(t *testing.T) { testMySQLWorkbenchTime(t, ctx, h.changes, s) })
			}
			if err = h.remove(s.Info.ID); err != nil || h.get(s.Info.ID) != nil {
				t.Fatal("disconnect failed")
			}
			cfg.Writable = false
			ro, err := openSource(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer ro.close()
			testCommands(t, ro, kind)
			if kind != "redis" {
				_, n, err := ro.exportCSV(ctx, exportRequest{Table: "reports", Namespace: tables[0].Namespace})
				if err != nil || n != 1 {
					t.Fatalf("table export: %d %v", n, err)
				}
			}
			if _, err := ro.run(ctx, query{Text: stmts[0]}); err == nil {
				t.Fatal("write allowed")
			}
			res, err := ro.run(ctx, query{Text: read, Limit: 5})
			if err != nil || len(res.Rows) != 1 || res.Rows[0][0] != "OK" {
				t.Fatalf("query failure %v %v", res.Rows, err)
			}
			if kind == "redis" {
				res, err = ro.run(ctx, query{Text: "SCAN 0 COUNT 10", Limit: 10})
				if err != nil || len(res.Rows) != 1 || len(res.Rows[0]) != 2 || res.Rows[0][1] != "reports" {
					t.Fatalf("SCAN: %+v %v", res, err)
				}
			}
		})
	}
}

func testMySQLWorkbenchTime(t *testing.T, ctx context.Context, orders *changeService, s *source) {
	// Both zones match exactly one row for the same timestamp condition,
	// so checking only the count would miss a wrong-row update.
	for _, stmt := range []string{
		"CREATE TABLE readings (id BIGINT PRIMARY KEY, sampled_at TIMESTAMP NOT NULL, wall DATETIME, flag INT)",
		"INSERT INTO readings VALUES (1,'2026-01-02 08:00:00','2026-01-02 08:00:00',0),(2,'2026-01-02 16:00:00','2026-01-02 16:00:00',0)",
	} {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	const predicate = " WHERE sampled_at='2026-01-02 08:00:00'"
	out, err := s.run(ctx, query{Text: "SELECT id, wall, @@session.time_zone FROM readings" + predicate, Limit: 5})
	if err != nil || len(out.Rows) != 1 || fmt.Sprint(out.Rows[0][0]) != "2" || out.Rows[0][1] != "2026-01-02 16:00:00" || out.Rows[0][2] != "+00:00" {
		t.Fatalf("workbench did not use UTC or changed DATETIME: %v", err)
	}
	data, n, err := s.exportCSV(ctx, exportRequest{Table: "readings"})
	if err != nil || n != 2 || !strings.Contains(string(data), "2,2026-01-02 08:00:00,2026-01-02 16:00:00,0") {
		t.Fatalf("export did not use workbench zone: %v", err)
	}
	if _, err = s.run(ctx, query{Text: "SELECT missing_column FROM readings", Limit: 1}); err == nil {
		t.Fatal("invalid query succeeded")
	}
	var zone string
	if err := s.db.QueryRowContext(ctx, "SELECT @@session.time_zone").Scan(&zone); err != nil || zone != "+08:00" {
		t.Fatal("UTC leaked into the ordinary connection pool")
	}
	id := submitFixture(t, orders, s, "UPDATE readings SET flag=1"+predicate)
	approveFixture(t, orders, id)
	result, err := orders.execute(ctx, id, changeRequest{Action: "execute", Source: s.Info.ID, Confirm: s.Info.Name, Actor: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	order := result.(changeOrder)
	if order.Matched != 1 || order.Affected != 1 || order.Status != "success" || order.MatchColumns != "sampled_at" || order.Keyed {
		t.Fatal("wrong scope or outcome for UTC change")
	}
	countRows(t, s, "SELECT COUNT(*) FROM readings WHERE id=2 AND flag=1", 1)
}

// Exercise same-engine and cross-engine paths using isolated local instances.
func TestSyncAdapters(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 110*time.Second)
	defer cancel()
	newDB := func(kind string) *source {
		t.Helper()
		cfg := config{Kind: kind, Name: "sync-" + kind, User: "ddtest", Password: rand.Text(), Database: "ddsync", Host: "127.0.0.1", Writable: true}
		switch kind {
		case "mysql":
			cfg.Port = startContainer(t, "mysql:8.4", 3306, []string{"MYSQL_USER=" + cfg.User, "MYSQL_PASSWORD=" + cfg.Password, "MYSQL_DATABASE=" + cfg.Database, "MYSQL_ROOT_PASSWORD=" + rand.Text()})
		case "postgres":
			cfg.Port = startContainer(t, "postgres:16-alpine", 5432, []string{"POSTGRES_USER=" + cfg.User, "POSTGRES_PASSWORD=" + cfg.Password, "POSTGRES_DB=" + cfg.Database})
		}
		for ctx.Err() == nil {
			s, err := openSource(ctx, cfg)
			if err == nil {
				t.Cleanup(s.close)
				if _, err := s.db.ExecContext(ctx, "CREATE TABLE reports (id BIGINT PRIMARY KEY, label VARCHAR(100) UNIQUE, changed TIMESTAMP(6) NOT NULL, amount DECIMAL(14,4))"); err != nil {
					t.Fatal(err)
				}
				if err := checkServers(ctx, s, s); err == nil {
					t.Fatal("server alias check failed")
				}
				return s
			}
			time.Sleep(time.Second)
		}
		t.Fatal("test database unavailable")
		return nil
	}
	pg := newDB("postgres")
	my := newDB("mysql")
	for _, pair := range [][2]*source{{my, pg}, {pg, my}, {my, newDB("mysql")}, {pg, newDB("postgres")}} {
		a, b := pair[0], pair[1]
		t.Run(a.Info.Kind+"-to-"+b.Info.Kind, func(t *testing.T) {
			exec := func(s *source, stmt string) {
				t.Helper()
				if _, err := s.db.ExecContext(ctx, stmt); err != nil {
					t.Fatal(err)
				}
			}
			t.Run("cascade", func(t *testing.T) {
				exec(a, "DELETE FROM reports")
				exec(b, "DELETE FROM reports")
				exec(a, "INSERT INTO reports VALUES (1,'newref','2025-01-02 00:00:00',1)")
				exec(b, "INSERT INTO reports VALUES (1,'oldref','2025-01-01 00:00:00',1)")
				sel := selection{Name: "reports", Cursor: "changed"}
				if a.Info.Kind == "postgres" {
					sel.Namespace = "public"
				}
				spec := syncSpec{Mode: "incremental", Tables: []selection{sel}}
				plans, _, err := planSync(ctx, a, b, spec)
				if err != nil {
					t.Fatal(err)
				}
				if b.Info.Kind == "postgres" {
					// A foreign key can point directly to a leaf, not the root.
					exec(b, "CREATE TABLE parent_root(id BIGINT PRIMARY KEY, label TEXT) PARTITION BY RANGE(id)")
					exec(b, "CREATE TABLE leaf PARTITION OF parent_root DEFAULT")
					if err := checkEffects(ctx, b.db, "postgres", table{Name: "parent_root", Namespace: "public"}, "incremental"); err != nil {
						t.Fatalf("ordinary partition rejected: %v", err)
					}
					exec(b, "ALTER TABLE leaf ADD UNIQUE(label)")
					exec(b, "CREATE TABLE leaf_child(ref TEXT REFERENCES leaf(label) ON UPDATE CASCADE)")
					err := checkEffects(ctx, b.db, "postgres", table{Name: "parent_root", Namespace: "public"}, "incremental")
					if err == nil || !strings.Contains(err.Error(), "级联") {
						t.Fatalf("partition effect missed: %v", err)
					}
					exec(b, "DROP TABLE leaf_child, parent_root")
				}
				rules := []string{"CASCADE", "SET NULL"}
				if b.Info.Kind == "postgres" {
					rules = append(rules, "SET DEFAULT")
				}
				for _, rule := range rules {
					exec(b, "CREATE TABLE link_child (ref VARCHAR(100), FOREIGN KEY(ref) REFERENCES reports(label) ON UPDATE "+rule+")")
					exec(b, "INSERT INTO link_child VALUES ('oldref')")
					if _, _, err := planSync(ctx, a, b, spec); err == nil || !strings.Contains(err.Error(), "级联") {
						t.Fatalf("planning ON UPDATE %s: %v", rule, err)
					}
					// Reuse a plan made before the new constraint appeared.
					if _, _, err := copyTables(ctx, a, b, plans, nil, nil); err == nil || !strings.Contains(err.Error(), "级联") {
						t.Fatalf("stale plan ON UPDATE %s: %v", rule, err)
					}
					countRows(t, b, "SELECT COUNT(*) FROM link_child WHERE ref='oldref'", 1)
					countRows(t, b, "SELECT COUNT(*) FROM reports WHERE label='oldref'", 1)
					exec(b, "DROP TABLE link_child")
				}
				exec(b, "CREATE TABLE link_child (ref VARCHAR(100), FOREIGN KEY(ref) REFERENCES reports(label) ON UPDATE RESTRICT ON DELETE CASCADE)")
				if _, _, err := planSync(ctx, a, b, spec); err != nil {
					t.Fatal(err)
				}
				spec.Mode = "full"
				spec.Tables[0].Cursor = ""
				if _, _, err := planSync(ctx, a, b, spec); err == nil || !strings.Contains(err.Error(), "级联") {
					t.Fatalf("ON DELETE CASCADE: %v", err)
				}
				exec(b, "DROP TABLE link_child")
				exec(a, "DELETE FROM reports")
				exec(b, "DELETE FROM reports")
			})
			t.Run("target-drift", func(t *testing.T) {
				for _, db := range []*source{a, b} {
					exec(db, "CREATE TABLE guard_copy(id BIGINT PRIMARY KEY)")
					defer exec(db, "DROP TABLE guard_copy")
				}
				exec(a, "INSERT INTO guard_copy VALUES(1)")
				exec(b, "INSERT INTO guard_copy VALUES(2)")
				spec := syncSpec{Mode: "full", Tables: []selection{{Name: "guard_copy"}}}
				if a.Info.Kind == "postgres" {
					spec.Tables[0].Namespace = "public"
				}
				plans, _, err := planSync(ctx, a, b, spec)
				if err != nil {
					t.Fatal(err)
				}
				// Check both a fresh preflight and an earlier authorized plan.
				reject := func(reason string) {
					t.Helper()
					if _, _, err := planSync(ctx, a, b, spec); err == nil {
						t.Errorf("accepted %s during planning", reason)
					}
					clearing := false
					_, _, err := copyMonitored(ctx, a, b, plans, nil, func(p copyProgress) {
						if p.Stage == "clearing" {
							clearing = true
						}
					})
					if err == nil || clearing {
						t.Errorf("stale plan reached target writes after %s", reason)
					}
					countRows(t, b, "SELECT COUNT(*) FROM guard_copy WHERE id=2", 1)
				}
				exec(b, "ALTER TABLE guard_copy ADD COLUMN extra INT")
				exec(b, "UPDATE guard_copy SET extra=313")
				reject("new nullable column")
				countRows(t, b, "SELECT COUNT(*) FROM guard_copy WHERE extra=313", 1)
				exec(b, "ALTER TABLE guard_copy DROP COLUMN extra")
				if b.Info.Kind == "mysql" {
					exec(b, "ALTER TABLE guard_copy ENGINE=MyISAM")
					reject("non-transactional engine switch")
					return
				}
				exec(b, "CREATE TABLE legacy_child(extra TEXT) INHERITS (guard_copy)")
				exec(b, "INSERT INTO legacy_child VALUES(3,'preserved')")
				reject("traditional inheritance")
				countRows(t, b, "SELECT COUNT(*) FROM ONLY legacy_child WHERE id=3 AND extra='preserved'", 1)
				exec(b, "DROP TABLE legacy_child")
				exec(b, "CREATE TABLE insert_log(id BIGINT)")
				exec(b, "CREATE RULE extra_write AS ON INSERT TO guard_copy DO ALSO INSERT INTO insert_log VALUES(NEW.id)")
				reject("write rule")
				countRows(t, b, "SELECT COUNT(*) FROM insert_log", 0)
				exec(b, "DROP RULE extra_write ON guard_copy")
				exec(b, "DROP TABLE insert_log")
				exec(b, "ALTER TABLE guard_copy ENABLE ROW LEVEL SECURITY")
				reject("row-level security")
			})
			t.Run("precision", func(t *testing.T) { testSyncPrecision(t, ctx, a, b) })
			t.Run("create-missing", func(t *testing.T) { testDDLCopy(t, ctx, a, b) })
			t.Run("compare-repair", func(t *testing.T) { testComparison(t, ctx, a, b) })
			if a.Info.Kind == "mysql" && b.Info.Kind == "postgres" {
				t.Run("repair-lock", func(t *testing.T) { testRepairLock(t, ctx, a, b) })
			}
			if a.Info.Kind == b.Info.Kind {
				t.Run("backup-restore", func(t *testing.T) { testBackupAdapter(t, ctx, a, b) })
			}
			exec(a, "DELETE FROM reports")
			exec(b, "DELETE FROM reports")
			exec(a, "INSERT INTO reports VALUES (1,'alpha','2024-01-01 12:00:01.123456',12.3400),(2,'beta','2024-01-01 12:00:02.000001',NULL)")
			exec(b, "INSERT INTO reports VALUES (9,'old','2024-01-01 12:00:00',NULL)")
			spec := syncSpec{Mode: "full", Tables: []selection{{Name: "reports"}}}
			if a.Info.Kind == "postgres" {
				spec.Tables[0].Namespace = "public"
			}
			perform := func(last map[string]string, want int64) map[string]string {
				t.Helper()
				plans, _, err := planSync(ctx, a, b, spec)
				if err != nil {
					t.Fatal(err)
				}
				details, positions, err := copyTables(ctx, a, b, plans, last, func(string, int64) {})
				if err != nil || details[0].Rows != want {
					t.Fatalf("copy got=%v err=%v want=%d", details, err, want)
				}
				return positions
			}
			perform(nil, 2)
			countRows(t, b, "SELECT COUNT(*) FROM reports WHERE id=9", 0)
			countRows(t, b, "SELECT COUNT(*) FROM reports WHERE amount=12.34", 1)
			spec.Mode = "incremental"
			spec.Tables[0].Cursor = "id"
			positions := perform(nil, 2)
			exec(a, "INSERT INTO reports VALUES(3,'gamma','2024-01-01 12:00:03',0)")
			positions = perform(positions, 1)
			perform(positions, 0)
			spec.Tables[0].Cursor = "changed"
			positions = perform(nil, 3)
			exec(a, "UPDATE reports SET label='updated',changed='2024-02-03 12:00:03.123456' WHERE id=1")
			positions = perform(positions, 2)
			perform(positions, 1)
			countRows(t, b, "SELECT COUNT(*) FROM reports WHERE id=1 AND label='updated'", 1)
			exec(b, "INSERT INTO reports VALUES(11,'collision','2024-01-01 12:00:03',NULL)")
			exec(a, "INSERT INTO reports VALUES(12,'collision','2024-04-01 12:00:03',NULL)")
			plans, _, err := planSync(ctx, a, b, spec)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err = copyTables(ctx, a, b, plans, positions, func(string, int64) {}); err == nil {
				t.Fatal("unique collision was not rejected")
			}
			countRows(t, b, "SELECT COUNT(*) FROM reports WHERE id=11 AND label='collision'", 1)
		})
	}
}

func testDDLCopy(t *testing.T, ctx context.Context, a, b *source) {
	exec := func(q string) {
		t.Helper()
		if _, err := a.db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	name := "ddl_" + a.Info.Kind + "_" + b.Info.Kind
	note := "商品 '简称' / 库存"
	ns := ""
	extra := ""
	include := ""
	idType := "BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY"
	if a.Info.Kind == "mysql" {
		extra = " COMMENT '商品 ''简称'' / 库存'"
		idType = "BIGINT AUTO_INCREMENT PRIMARY KEY"
	} else {
		ns = "public"
		if b.Info.Kind == "postgres" {
			include = " INCLUDE (cost)"
		}
	}
	exec("CREATE TABLE " + name + ` (
		id BIGINT NOT NULL,tenant INTEGER NOT NULL,
		label VARCHAR(100) NOT NULL DEFAULT 'O''Brien'` + extra + `,
		cost DECIMAL(14,4) NOT NULL DEFAULT 12.3400,
		changed TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
		PRIMARY KEY(tenant,id)` + include + ")")
	if ns != "" {
		exec("COMMENT ON COLUMN " + name + ".label IS '商品 ''简称'' / 库存'")
	}
	exec("CREATE UNIQUE INDEX uq_" + name + " ON " + name + " (tenant, label)")
	exec("CREATE INDEX ix_" + name + " ON " + name + " (changed DESC, cost)")
	exec("CREATE TABLE " + name + "_ids (id " + idType + ", payload VARCHAR(80))")
	exec("INSERT INTO " + name + " (id,tenant) VALUES(1,9)")
	exec("INSERT INTO " + name + "_ids (payload) VALUES('sample')")
	h := &hub{sources: []*source{a, b}}
	s, err := newSyncService(h, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	req := ddlRequest{Source: a.Info.ID, Target: b.Info.ID, Tables: []selection{{Namespace: ns, Name: name}, {Namespace: ns, Name: name + "_ids"}}}
	p, err := s.previewDDL(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Tables) != 2 || p.Tables[0].Comments != 1 || p.Tables[0].Indexes != 2 || p.Tables[0].Defaults != 3 || strings.Join(p.Tables[0].Primary, ",") != "tenant,id" {
		t.Fatalf("preview %+v", p.Tables)
	}
	if _, err = b.db.ExecContext(ctx, "SELECT 1 FROM "+name); err == nil {
		t.Fatal("preview modified destination")
	}
	n, err := s.applyDDL(ctx, syncConfirmation{Token: p.Token, Confirm: b.Info.Name})
	if err != nil || n != 2 {
		t.Fatalf("apply %v, preview %+v", err, p.Tables)
	}
	catalog, err := loadTables(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	lookup := func(tableName string) ddlShape {
		t.Helper()
		tbl := catalog[tableKey(targetNamespace(ns, b), tableName)]
		shape, err := readShape(ctx, b, tbl)
		if err != nil {
			t.Fatal(err)
		}
		return shape
	}
	def := lookup(name)
	if len(def.Indexes) != 3 || def.Columns[2].Comment != note || !def.Columns[2].NotNull || !lookup(name + "_ids").Columns[0].Auto {
		t.Fatalf("metadata %+v", def)
	}
	checked := 0
	for _, ix := range def.Indexes {
		if ix.Primary && include != "" {
			if len(ix.Parts) != 3 || !ix.Parts[2].Include || ix.Parts[2].Name != "cost" || catalog[tableKey(ns, name)].Fields[3].Primary {
				t.Fatalf("INCLUDE column incorrectly treated as a key: %+v", ix)
			}
		} else if len(ix.Parts) != 2 {
			t.Fatal(ix)
		}
		if ix.Primary && ix.Parts[0].Name == "tenant" && ix.Parts[1].Name == "id" {
			checked++
		}
		if ix.Name == "uq_"+name && ix.Unique && ix.Parts[1].Name == "label" {
			checked++
		}
		if ix.Name == "ix_"+name && !ix.Unique && ix.Parts[0].Desc && ix.Parts[1].Name == "cost" {
			checked++
		}
	}
	if checked != 3 {
		t.Fatal(def.Indexes)
	}
	if _, err = b.db.ExecContext(ctx, "INSERT INTO "+name+" (id,tenant) VALUES(19,99)"); err != nil {
		t.Fatal(err)
	}
	countRows(t, b, "SELECT COUNT(*) FROM "+name+" WHERE label='O''Brien' AND cost=12.34 AND changed IS NOT NULL", 1)
	spec := syncSpec{Tables: req.Tables, Mode: "full"}
	plans, _, err := planSync(ctx, a, b, spec)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = copyTables(ctx, a, b, plans, nil, func(string, int64) {})
	if err != nil {
		t.Fatal(err)
	}
	countRows(t, b, "SELECT COUNT(*) FROM "+name+" WHERE tenant=9", 1)
	if _, err = s.previewDDL(ctx, req); err == nil {
		t.Fatal("existing target accepted")
	}
	if b.Info.Kind == "mysql" {
		// Simulate concurrent DDL creating the second table after validation.
		// The first CREATE auto-commits and the whole scope needs review.
		conn, err := b.db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		first := name + "_partial"
		scope := []selection{{Name: first}, {Name: name}}
		plan := []ddlTable{
			{Name: first, Statements: []string{"CREATE TABLE " + first + " (id INT)"}},
			{Name: name, Statements: []string{"CREATE TABLE " + name + " (id INT)"}},
		}
		done, err := s.trackedWrite(ctx, a, b, "create", scope, func() (int, error) { return createMySQLTables(ctx, conn, plan) })
		if done != 1 || !errors.Is(err, errWriteUnknown) || !strings.Contains(s.writeList()[0].Message, "前 1 张") {
			t.Fatal("partial DDL not reported", done, err)
		}
		for _, sel := range scope {
			if !errors.Is(s.guardWrite(b, []selection{sel}), errPendingDirect) {
				t.Fatal("partial DDL failed to protect batch")
			}
		}
		countRows(t, b, "SELECT COUNT(*) FROM "+first, 0)
	}
}

func testComparison(t *testing.T, ctx context.Context, a, b *source) {
	exec := func(db *source, stmt string) {
		t.Helper()
		if _, err := db.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	h := &hub{sources: []*source{a, b}}
	s, err := newSyncService(h, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	name := "cmp_" + a.Info.Kind + "_" + b.Info.Kind
	req := compareRequest{Source: a.Info.ID, Target: b.Info.ID, Table: selection{Name: name}}
	note := "商品说明"
	comment := " COMMENT '" + note + "'"
	if a.Info.Kind == "postgres" {
		req.Table.Namespace = "public"
		comment = ""
	}
	dateType := func(db *source) string {
		if db.Info.Kind == "mysql" {
			return "DATETIME(3)"
		}
		return "TIMESTAMP(3)"
	}
	exec(a, "CREATE TABLE "+name+" (id BIGINT NOT NULL, region VARCHAR(8) NOT NULL, label VARCHAR(80), charge DECIMAL(20,4), seen "+dateType(a)+", note VARCHAR(128) NOT NULL DEFAULT 'new'"+comment+", PRIMARY KEY(region,id))")
	if comment == "" {
		exec(a, "COMMENT ON COLUMN "+name+".note IS '"+note+"'")
	}
	exec(a, "CREATE INDEX ix_"+name+" ON "+name+" (note,label DESC)")
	exec(b, "CREATE TABLE "+name+" (region VARCHAR(8) NOT NULL, id BIGINT NOT NULL, charge DECIMAL(20,4), seen "+dateType(b)+", label VARCHAR(20), PRIMARY KEY(region,id))")
	exec(a, "INSERT INTO "+name+" (id,region,label,charge,seen) VALUES (-12,'east','old',12.3400,NULL), (9,'华东','O''Brien',-19.3000,'2025-03-01 01:02:03.120'), (9007199254740993,'west',NULL,9999999999999999.9999,NULL), (9,'east','ok',NULL,NULL)")
	exec(b, "INSERT INTO "+name+" (id,region,label,charge,seen) VALUES (-12,'east','old',12.34,NULL), (9,'华东','stale',0,NULL), (9007199254740994,'west',NULL,NULL,NULL), (9,'east','ok',NULL,NULL)")
	get := func() comparisonResult {
		t.Helper()
		r, err := s.compare(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	repair := func(kind string, want int) {
		t.Helper()
		preview, err := s.previewRepair(ctx, repairRequest{req, kind})
		if err != nil || preview.Affected != want {
			t.Fatalf("%s preview=%+v err=%v", kind, preview, err)
		}
		n, err := s.applyRepair(ctx, syncConfirmation{Token: preview.Token, Confirm: b.Info.Name})
		if err != nil || n != want {
			t.Fatalf("%s apply=%d err=%v plan=%v", kind, n, err, preview.Statements)
		}
	}
	r := get()
	if !r.CanRepairSchema || r.DataError == "" || r.CanRepairData || r.SourceRows != 4 || r.TargetRows != 4 {
		t.Fatalf("initial comparison %+v", r)
	}
	repair("schema", 3)
	r = get()
	if len(r.Schema.Changes) > 0 || r.SchemaError != "" || !r.CanRepairData || r.Missing != 1 || r.Extra != 1 || r.Changed != 1 || r.Matched != 2 {
		t.Fatalf("after structural repair %+v", r)
	}
	repair("data", 2)
	r = get()
	if r.CanRepairSchema || r.CanRepairData || r.Matched != 4 || r.Extra != 1 || r.Changed != 0 || r.Missing != 0 {
		t.Fatalf("after data repair %+v", r)
	}
	countRows(t, b, "SELECT COUNT(*) FROM "+name+" WHERE label='O''Brien' AND charge=-19.3 AND seen IS NOT NULL AND note='new'", 1)
	countRows(t, b, "SELECT COUNT(*) FROM "+name+" WHERE id=9007199254740993 AND charge=9999999999999999.9999", 1)
	countRows(t, b, "SELECT COUNT(*) FROM "+name+" WHERE id=9007199254740994", 1)
	countRows(t, a, "SELECT COUNT(*) FROM "+name, 4)

	// Simulate a separate connection with read-only console policy.
	ro := &source{Info: b.Info, db: b.db, endpoint: b.endpoint}
	ro.Info.Writable = false
	ro.Info.ID = "readonly"
	h.mu.Lock()
	h.sources = append(h.sources, ro)
	h.mu.Unlock()
	exec(b, "UPDATE "+name+" SET label='changed' WHERE id=-12")
	req.Target = ro.Info.ID
	if r = get(); r.Changed != 1 || r.CanRepairData || r.CanRepairSchema {
		t.Fatalf("readonly %+v", r)
	}
	if _, err = s.previewRepair(ctx, repairRequest{req, "data"}); err == nil {
		t.Fatal("read-only repair allowed")
	}
}

// Reuse the adapter fixtures to exercise a real restart for every engine.
func testProfileRestart(t *testing.T, c config) {
	t.Helper()
	base := t.TempDir() + "/state"
	start := func() *hub {
		h := &hub{}
		var err error
		h.alerts, err = newAlertService(h, base+".alerts.json")
		if err != nil {
			t.Fatal(err)
		}
		if err = startProfiles(h, base); err != nil {
			t.Fatal(err)
		}
		h.profiles.wg.Wait()
		return h
	}
	first := start()
	p := profile{config: c, Environment: "test", Startup: true, RestoreAlerts: true}
	p.Writable = false
	view, err := first.profiles.edit("", profileEdit{profile: p})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = first.profiles.run(t.Context(), view.ID, "", false); err != nil || len(first.list()) != 0 {
		t.Fatal("check registered a session")
	}
	src, err := first.profiles.run(t.Context(), view.ID, "", true)
	if err != nil || src.Writable || first.profiles.list()[0].Check.Version == "" {
		t.Fatal("no version or connection")
	}
	if first.profiles.remove(view.ID) == nil {
		t.Fatal("deleted connected profile")
	}
	in := alertInput{alertConfig: testAlertRule().alertConfig, Enabled: true, Source: src.ID}
	in.Notify = false
	in.ForSeconds = 0
	in.RepeatMinutes = 0
	in.Threshold = 0
	first.alerts.mu.Lock()
	id, err := first.alerts.update("", "create", in, 0)
	run1 := first.alerts.runs[id]
	first.alerts.next[src.ID] = time.Now().Add(time.Hour)
	first.alerts.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	sample := newLiveSnapshot()
	sample.Values["latency"] = 1
	first.alerts.apply(first.get(src.ID), map[string]*alertRuntime{id: run1}, sample)
	first.close()
	second := start()
	restored := second.list()
	if len(restored) != 1 || restored[0].ID == src.ID || restored[0].ProfileID != view.ID {
		t.Fatal("startup did not reconstruct session")
	}
	second.alerts.mu.Lock()
	run := second.alerts.runs[id]
	if run == nil || run.Fired == nil || !run.Fired.Equal(sample.At) || len(second.alerts.book.Events) != 1 {
		second.alerts.mu.Unlock()
		second.close()
		t.Fatal("existing incident was lost or retriggered on reconnect")
	}
	_, err = second.alerts.update(id, "pause", alertInput{}, 0)
	second.alerts.mu.Unlock()
	if run == nil || run.Source != restored[0].ID || err != nil {
		t.Fatal("rule restoration failed")
	}
	second.close()
	third := start()
	defer third.close()
	third.alerts.mu.Lock()
	defer third.alerts.mu.Unlock()
	if len(third.alerts.runs) > 0 {
		t.Fatal("manually paused alert resumed")
	}
}
