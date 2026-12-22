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

func TestLiveRedis(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	cfg := config{Kind: "redis", Host: "127.0.0.1", Database: "0", Password: rand.Text(), Name: "local-live-redis"}
	cfg.Port = startContainer(t, "redis:7-alpine", 6379, []string{"DD_TEST_PASSWORD=" + cfg.Password}, "sh", "-c", `exec redis-server --requirepass "$DD_TEST_PASSWORD"`)
	var src *source
	for ctx.Err() == nil {
		var err error
		src, err = openSource(ctx, cfg)
		if err == nil {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if src == nil {
		t.Fatal("redis not ready")
	}
	defer src.close()
	checkAlertSample(t, src)
	if err := src.cache.Set(ctx, "fixture-private-key", "private-value", time.Minute).Err(); err != nil {
		t.Fatal("seed failed")
	}
	if err := src.cache.Get(ctx, "fixture-private-key").Err(); err != nil {
		t.Fatal("cannot read fixture")
	}
	done := make(chan struct{})
	go func() { defer close(done); src.cache.BLPop(ctx, 4*time.Second, "fixture-blocked-key") }()
	defer func() { src.cache.LPush(ctx, "fixture-blocked-key", "release"); <-done }()
	for i := 0; i < 20; i++ {
		r := src.sampleLive(ctx)
		buf, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range []string{cfg.Password, cfg.Host, "private-value", "fixture-private-key", "fixture-blocked-key"} {
			if strings.Contains(string(buf), s) {
				t.Fatal("private value leaked")
			}
		}
		if len(r.Sessions) > 0 && r.Sessions[0].SQL == "BLPOP" && r.Sessions[0].Wait != "" && r.Values["blocked"] == 1 && len(r.Slow) > 0 && r.Counters["qps"] > 0 && len(r.Issues) == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("blocked client or command statistics missing")
}
