package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestPlatformPoolPressure(t *testing.T) {
	h, _ := testSync(t, "")
	db := h.get("shop_demo").db
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// Model a waiter without querying any external database.
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := db.Conn(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("fixture did not exhaust pool")
	}
	sampler := new(poolSampler)
	now := time.Now()
	snapshot := func(seconds int) poolSample {
		r, ok := sampler.sample(h, now.Add(time.Duration(seconds)*time.Second))
		if !ok || len(r.Pools) != 4 || r.Pools[3].Role != "writer" || r.Pools[3].Name != "sync_demo" {
			t.Fatal("missing separate writer pool")
		}
		return r.Pools[0]
	}
	if v := snapshot(0); !v.Pressure || v.Sustained || v.Limit != 1 || v.Open != 1 || v.InUse != 1 || v.Idle != 0 || v.WaitCount < 1 || v.WaitMS <= 0 {
		t.Fatal("invalid saturated reading")
	}
	snapshot(20)
	snapshot(40)
	if v := snapshot(60); !v.Sustained || v.PressureSeconds != 60 {
		t.Fatal("missed repeated pressure")
	}
	if v := snapshot(91); v.Sustained || v.PressureSeconds != 0 {
		t.Fatal("did not reset across stale samples")
	}
	conn.Close()
	if v := snapshot(92); v.Pressure || v.InUse != 0 || v.Idle != 1 || len(sampler.since) != 0 {
		t.Fatal("idle pool flagged")
	}
	h.mu.Lock()
	_, ok := sampler.sample(h, now)
	h.mu.Unlock()
	if ok {
		t.Fatal("busy read returned sample")
	}
}

func TestPlatformPoolDrivers(t *testing.T) {
	var dials atomic.Int32
	r := redis.NewClient(&redis.Options{PoolSize: 4, MaxActiveConns: 0, Dialer: func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New("unexpected connection")
	}})
	defer r.Close()
	h := &hub{sources: []*source{
		{Info: info{Kind: "redis", ID: "test"}, cache: r},
		{Info: info{Kind: "kafka", ID: "other"}},
	}}
	var sampler poolSampler
	out, ok := sampler.sample(h, time.Now())
	if !ok || len(out.Pools) != 2 || !out.Pools[0].Supported || out.Pools[0].Limit != 0 || out.Pools[0].Base != 4 || out.Pools[1].Supported || dials.Load() != 0 {
		t.Fatal("driver stats or unsupported reading")
	}
}

func TestPlatformPoolsAdmin(t *testing.T) {
	h, _ := testSync(t, "")
	password := rand.Text()
	var err error
	h.team, err = newTeam(filepath.Join(t.TempDir(), "team.sqlite"), password, true)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	const path = "/api/platform/pools"
	testMember{}.request(t, app, "GET", path, nil, 401)
	admin := teamSignIn(t, app, "admin", password)
	admin.request(t, app, "POST", "/api/team/users", teamEdit{Name: "reader", Role: "observer", Password: password}, 200)
	teamSignIn(t, app, "reader", password).request(t, app, "GET", path, nil, 403)
	w := admin.request(t, app, "GET", path, nil, 200)
	var v poolReport
	if json.Unmarshal(w.Body.Bytes(), &v) != nil || v.SampledAt.IsZero() || len(v.Pools) != 4 || w.Header().Get("Cache-Control") != "no-store" || strings.Contains(w.Body.String(), "identity") {
		t.Fatal("unexpected pool response")
	}
}
