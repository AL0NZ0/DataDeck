//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestInspectionAdapters(t *testing.T) {
	for _, kind := range []string{"mysql", "postgres", "redis"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			cfg := config{Kind: kind, Host: "127.0.0.1", Name: "private-name", Database: "ddinspect", User: "ddinspection", Password: rand.Text()}
			switch kind {
			case "mysql":
				cfg.User = "root"
				cfg.Port = startContainer(t, "mysql:8.4", 3306, []string{"MYSQL_ROOT_PASSWORD=" + cfg.Password, "MYSQL_ROOT_HOST=%", "MYSQL_DATABASE=" + cfg.Database})
			case "postgres":
				cfg.Port = startContainer(t, "postgres:16-alpine", 5432, []string{"POSTGRES_USER=" + cfg.User, "POSTGRES_PASSWORD=" + cfg.Password, "POSTGRES_DB=" + cfg.Database})
			case "redis":
				cfg.User = ""
				cfg.Database = "0"
				cfg.Port = startContainer(t, "redis:7-alpine", 6379, []string{"DD_TEST_PASSWORD=" + cfg.Password}, "sh", "-c", `exec redis-server --requirepass "$DD_TEST_PASSWORD"`)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 80*time.Second)
			defer cancel()
			var src *source
			var err error
			for ctx.Err() == nil {
				src, err = openSource(ctx, cfg)
				if err == nil {
					break
				}
				time.Sleep(time.Second)
			}
			if err != nil || src == nil {
				t.Fatal("inspection fixture unavailable")
			}
			defer src.close()
			if src.db != nil {
				if _, err = src.db.ExecContext(ctx, "CREATE TABLE fixture (id INTEGER PRIMARY KEY, name varchar(20))"); err != nil {
					t.Fatal(err)
				}
				if _, err = src.db.ExecContext(ctx, "CREATE INDEX idx_fixture_name ON fixture(name)"); err != nil {
					t.Fatal(err)
				}
			}
			r := inspectSource(ctx, src, "manual")
			if len(r.Items) < 6 {
				t.Fatal("incomplete report", r)
			}
			for _, item := range r.Items {
				if item.Status == "critical" || item.Status == "unavailable" {
					t.Error(item)
				}
				if item.Name == "大表排行" && !strings.Contains(item.Note, "fixture") {
					t.Error(item)
				}
			}
			raw, _ := json.Marshal(r)
			for _, private := range []string{cfg.Name, cfg.Password, cfg.Host, "SELECT ", "CREATE TABLE"} {
				if strings.Contains(string(raw), private) {
					t.Fatal("leaked private field")
				}
			}
		})
	}
}
