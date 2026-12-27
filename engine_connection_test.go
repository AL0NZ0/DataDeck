package main

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func TestEngineConnectionRegistry(t *testing.T) {
	kinds := engineKinds()
	if len(engineConnections) != len(kinds) {
		t.Fatalf("missing registry coverage: got %d engines, want %d", len(engineConnections), len(kinds))
	}
	for _, kind := range kinds {
		t.Run(kind, func(t *testing.T) {
			conn, ok := engineConnections[kind]
			if !ok || conn.ping == nil || conn.close == nil || conn.connectError == nil || (conn.open == nil) != (kind == "sqlite") {
				t.Fatal("incomplete registry entry or incorrect external access")
			}
			s := &source{Info: info{Kind: kind}}
			if err := s.ping(t.Context()); err == nil {
				t.Fatal("probe succeeded without a driver")
			}
			s.close()
			s.close()
			raw := errors.New("sensitive-driver-detail")
			for _, err := range []error{raw, &net.OpError{Op: "dial", Err: raw}} {
				safe := conn.connectError(err)
				if safe == nil || strings.Contains(safe.Error(), raw.Error()) {
					t.Fatal("driver failure was hidden or unsanitized")
				}
			}
		})
	}
	for _, kind := range []string{"sqlite", "unregistered"} {
		cfg := config{Kind: kind, Name: "test", Host: "db.invalid", Port: 1234, Database: "test", User: "test"}
		if cfg.normalize() == nil || cfg.normalizeConfig(true) == nil {
			t.Fatalf("external connection allowed for %q", kind)
		}
	}
}

func TestEngineConnectionDemoClose(t *testing.T) {
	s := &source{Info: info{Kind: "sqlite", Demo: true}}
	t.Cleanup(s.close)
	for _, handle := range []**sql.DB{&s.db, &s.writer} {
		db, err := sql.Open("sqlite3", ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		*handle = db
		if err := db.PingContext(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.close()
	if s.db.PingContext(t.Context()) == nil || s.writer.PingContext(t.Context()) == nil {
		t.Fatal("demo pool left open")
	}
}

func TestEngineConnectionHTTP(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusUnauthorized} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var calls atomic.Int32
			closed := make(chan struct{}, 1)
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != http.MethodGet || r.URL.Path != "/api/overview" {
					t.Error("unexpected probe")
				}
				w.WriteHeader(status)
				_, _ = w.Write([]byte(`{"detail":"sensitive-server-detail"}`))
			}))
			srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateClosed {
					select {
					case closed <- struct{}{}:
					default:
					}
				}
			}
			srv.Start()
			defer srv.Close()
			addr := srv.Listener.Addr().(*net.TCPAddr)
			cfg := config{Kind: "rabbitmq", Name: " test ", Host: addr.IP.String(), Port: addr.Port, User: "tester", Password: "synthetic"}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			s, err := openSource(ctx, cfg)
			if status == http.StatusOK {
				if err != nil {
					t.Fatal(err)
				}
				defer s.close()
				if err := cfg.normalize(); err != nil || s.Info.Name != "test" || s.Info.Database != "/" || s.Info.ID == "" ||
					s.endpoint != endpointKey(cfg) || s.identity != connectionIdentity(cfg) {
					t.Fatal("source lost normalized metadata or connection identity")
				}
				expired, stop := context.WithTimeout(ctx, -1)
				defer stop()
				if !errors.Is(s.ping(expired), context.DeadlineExceeded) {
					t.Fatal("expired probe reported success")
				}
				s.close()
				if !errors.Is(s.ping(ctx), errConnectionUnavailable) {
					t.Fatal("closed HTTP connection accepted a new probe")
				}
			} else if s != nil || err == nil || strings.Contains(err.Error(), "sensitive-server-detail") {
				t.Fatal("initial probe failure must discard the source and response body")
			}
			if calls.Load() != 1 {
				t.Errorf("got %d requests, want one initial probe", calls.Load())
			}
			select {
			case <-closed:
			case <-ctx.Done():
				t.Fatal("HTTP connection left idle after cleanup")
			}
		})
	}
}

// Hold the successful response until close runs, without timing assumptions.
type pendingProbe struct {
	started chan struct{}
	closed  chan struct{}
}

func (p *pendingProbe) RoundTrip(req *http.Request) (*http.Response, error) {
	close(p.started)
	select {
	case <-p.closed:
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
}

func (p *pendingProbe) CloseIdleConnections() { close(p.closed) }

func TestEngineConnectionCloseDuringProbe(t *testing.T) {
	p := &pendingProbe{started: make(chan struct{}), closed: make(chan struct{})}
	s := &source{Info: info{Kind: "elasticsearch"}, es: &esClient{base: "https://db.invalid", client: &http.Client{Transport: p}}}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.ping(ctx) }()
	select {
	case <-p.started:
	case <-ctx.Done():
		t.Fatal("probe did not start")
	}
	var group sync.WaitGroup
	for range 4 {
		group.Go(s.close)
	}
	group.Wait()
	if !errors.Is(<-done, errConnectionUnavailable) {
		t.Fatal("probe accepted a response from a disconnected source")
	}
}

func TestEngineConnectionProtocols(t *testing.T) {
	for _, tc := range []struct {
		port     int
		protocol string
		want     clickhouse.Protocol
	}{
		{8123, "", clickhouse.HTTP},
		{8443, "", clickhouse.HTTP},
		{9000, "", clickhouse.Native},
		{8123, " Native ", clickhouse.Native},
		{9000, " HTTP ", clickhouse.HTTP},
	} {
		cfg := config{Kind: "clickhouse", Name: "test", Host: "db.invalid", Port: tc.port, User: "reader", Database: "test", Protocol: tc.protocol, TLS: true}
		if err := cfg.normalize(); err != nil {
			t.Fatal(err)
		}
		opts := clickHouseOptions(cfg)
		if opts.Protocol != tc.want || opts.TLS == nil || opts.TLS.ServerName != cfg.Host || opts.TLS.MinVersion < tls.VersionTLS12 || opts.TLS.InsecureSkipVerify ||
			opts.DialTimeout != 6*time.Second || opts.ReadTimeout != time.Minute || opts.MaxOpenConns != 4 || opts.MaxIdleConns != 2 || opts.ConnMaxLifetime != 10*time.Minute {
			t.Fatalf("ClickHouse protocol, TLS or pool changed on port %d, protocol %q", tc.port, tc.protocol)
		}
	}
	cfg := config{Kind: "redis", Name: "cache", Host: "::1", Port: 6379, Database: "3", TLS: true}
	s := &source{Info: info{Kind: cfg.Kind}}
	defer s.close()
	if err := engineConnections[cfg.Kind].open(s, cfg); err != nil {
		t.Fatal(err)
	}
	opts := s.cache.Options()
	if opts.Addr != "[::1]:6379" || opts.DB != 3 || opts.Protocol != 2 || opts.PoolSize != 4 || !opts.ContextTimeoutEnabled ||
		opts.DialTimeout != 5*time.Second || opts.ReadTimeout != time.Minute || opts.TLSConfig == nil || opts.TLSConfig.ServerName != cfg.Host {
		t.Fatal("Redis driver configuration changed")
	}
}
