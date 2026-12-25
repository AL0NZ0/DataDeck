package main

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"testing"
)

func TestMiddlewareConfigNormalize(t *testing.T) {
	valid := []struct {
		name string
		cfg  config
		want func(config) bool
	}{
		{"mongodb-noauth", config{Kind: "mongodb", Name: "m", Host: "127.0.0.1", Port: 27017}, func(c config) bool {
			return c.Database == "" && c.User == ""
		}},
		{"mongodb-db", config{Kind: "mongodb", Name: "m", Host: "127.0.0.1", Port: 27017, User: "u", Password: "p", Database: " demo "}, func(c config) bool {
			return c.Database == "demo" && c.User == "u"
		}},
		{"rabbitmq-vhost-default", config{Kind: "rabbitmq", Name: "r", Host: "127.0.0.1", Port: 15672, User: "guest", Password: "guest"}, func(c config) bool {
			return c.Database == "/"
		}},
		{"rabbitmq-vhost", config{Kind: "rabbitmq", Name: "r", Host: "127.0.0.1", Port: 15672, User: "u", Password: "p", Database: "prod"}, func(c config) bool {
			return c.Database == "prod"
		}},
		{"rocketmq-noauth", config{Kind: "rocketmq", Name: "q", Host: "127.0.0.1", Port: 9876}, func(c config) bool {
			return c.Database == "" && c.User == ""
		}},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.normalize(); err != nil {
				t.Fatalf("normalize() = %v", err)
			}
			if !tc.want(tc.cfg) {
				t.Fatalf("unexpected normalized config: %+v", tc.cfg)
			}
		})
	}

	bad := []struct {
		name string
		cfg  config
		want string
	}{
		{"mongodb-writable", config{Kind: "mongodb", Name: "m", Host: "127.0.0.1", Port: 27017, Writable: true}, "只读"},
		{"mongodb-user-only", config{Kind: "mongodb", Name: "m", Host: "127.0.0.1", Port: 27017, User: "u"}, "同时填写"},
		{"rabbitmq-writable", config{Kind: "rabbitmq", Name: "r", Host: "127.0.0.1", Port: 15672, User: "u", Password: "p", Writable: true}, "只读"},
		{"rabbitmq-no-password", config{Kind: "rabbitmq", Name: "r", Host: "127.0.0.1", Port: 15672, User: "u"}, "用户名和密码"},
		{"rabbitmq-no-user", config{Kind: "rabbitmq", Name: "r", Host: "127.0.0.1", Port: 15672, Password: "p"}, "用户名和密码"},
		{"rocketmq-writable", config{Kind: "rocketmq", Name: "q", Host: "127.0.0.1", Port: 9876, Writable: true}, "只读"},
		{"rocketmq-secret-only", config{Kind: "rocketmq", Name: "q", Host: "127.0.0.1", Port: 9876, Password: "p"}, "同时填写"},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.normalize()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("normalize() = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestMiddlewareAlertMetrics(t *testing.T) {
	want := map[string][]string{
		"mongodb":  {"unavailable", "latency", "connections", "active", "slowActive", "replicationLag"},
		"rabbitmq": {"unavailable", "latency", "connections", "queues", "messagesReady", "messagesUnacknowledged", "alarms"},
		"rocketmq": {"unavailable", "latency", "brokers", "topics", "consumerGroups", "backlog"},
	}
	for kind, keys := range want {
		metrics := alertMetrics(kind)
		got := make([]string, 0, len(metrics))
		for _, m := range metrics {
			got = append(got, m.Key)
		}
		for _, key := range keys {
			if !slices.Contains(got, key) {
				t.Errorf("alertMetrics(%s) missing %q: %v", kind, key, got)
			}
		}
	}
}

func TestMiddlewareExclusionGuards(t *testing.T) {
	mysqlDst := &source{Info: info{ID: "my2", Name: "my2", Kind: "mysql", Writable: true, Database: "dw"}, db: &sql.DB{}}
	cases := []struct {
		kind        string
		src         *source
		compare     error
		sync        error
		change      error
		writeReject string
	}{
		{"mongodb", &source{Info: info{ID: "m", Name: "m", Kind: "mongodb", Database: "demo"}}, errMongoCompare, errMongoSync, errMongoChange, "MongoDB"},
		{"rabbitmq", &source{Info: info{ID: "r", Name: "r", Kind: "rabbitmq", Database: "/"}}, errRabbitCompare, errRabbitSync, errRabbitChange, "RabbitMQ"},
		{"rocketmq", &source{Info: info{ID: "q", Name: "q", Kind: "rocketmq"}}, errRocketCompare, errRocketSync, errRocketChange, "RocketMQ"},
	}
	for _, tc := range cases {
		t.Run(tc.kind, func(t *testing.T) {
			if err := validReadPair(tc.src, mysqlDst); err != tc.compare {
				t.Errorf("validReadPair = %v, want %v", err, tc.compare)
			}
			if err := validReadPair(mysqlDst, tc.src); err != tc.compare {
				t.Errorf("validReadPair(dst) = %v, want %v", err, tc.compare)
			}
			if err := validSyncReadPair(tc.src, mysqlDst); err != tc.sync {
				t.Errorf("validSyncReadPair = %v, want %v", err, tc.sync)
			}
			if err := validSyncPair(tc.src, mysqlDst); err != tc.sync {
				t.Errorf("validSyncPair = %v, want %v", err, tc.sync)
			}
			if err := validSyncPair(mysqlDst, tc.src); err != tc.sync {
				t.Errorf("validSyncPair target = %v, want %v", err, tc.sync)
			}
			if err := validRestore(backupEntry{Kind: tc.kind}, mysqlDst); err == nil {
				t.Errorf("validRestore accepted %s", tc.kind)
			}
			if _, err := chooseTables(context.Background(), tc.src, "all", nil); err == nil {
				t.Errorf("chooseTables accepted %s", tc.kind)
			}
			if _, err := parseChange(tc.kind, "INSERT INTO orders (id) VALUES (1)"); err != tc.change {
				t.Errorf("parseChange = %v, want %v", err, tc.change)
			}
			if _, err := assessChange(context.Background(), tc.src, "INSERT INTO orders (id) VALUES (1)"); err != tc.change {
				t.Errorf("assessChange = %v, want %v", err, tc.change)
			}
			if _, err := readShape(context.Background(), tc.src, table{Name: "orders"}); err == nil || !strings.Contains(err.Error(), "暂不支持") {
				t.Errorf("readShape = %v, want unsupported", err)
			}
			check := automationSpec{Name: "check", Kind: "sql", Source: tc.kind, Schedule: schedule{Type: "interval", Minutes: 1},
				SQL: "SELECT 1", Measure: "scalar", Op: ">=", Limit: 1}
			if err := check.validate(tc.src, nil); err == nil || !strings.Contains(err.Error(), tc.writeReject) {
				t.Errorf("automation validate = %v, want engine-specific rejection", err)
			}
			compare := automationSpec{Name: "compare", Kind: "compare", Source: tc.kind, Target: "my2",
				Tables: []selection{{Name: "orders"}}, Schedule: schedule{Type: "daily", At: "09:05"}}
			if err := compare.validate(tc.src, mysqlDst); err == nil || !strings.Contains(err.Error(), tc.writeReject) {
				t.Errorf("automation compare validate = %v, want engine-specific rejection", err)
			}
		})
	}
}
