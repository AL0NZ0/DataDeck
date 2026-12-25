package main

import (
	"context"
	"errors"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"
)

type livePoint struct {
	At     time.Time          `json:"at"`
	Values map[string]float64 `json:"values"`
}
type liveReport struct {
	liveSnapshot
	History []livePoint `json:"history"`
}

// Each open source owns its sampler. A second browser shares an in-flight
// collection. No worker or database query runs while no one is watching.
type liveSampler struct {
	mu       sync.Mutex
	inflight chan struct{}
	cached   *liveReport
	previous liveSnapshot
	history  []livePoint
}

const liveWindow = 15 * time.Minute
const liveInterval = 2 * time.Second

func (s *liveSampler) load(ctx context.Context, collect func(context.Context) liveSnapshot) (*liveReport, error) {
	for {
		s.mu.Lock()
		if current := s.cached; current != nil {
			s.mu.Unlock()
			return current, nil
		}
		if pending := s.inflight; pending != nil {
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-pending:
				continue
			}
		}
		s.inflight = make(chan struct{})
		s.mu.Unlock()
		next := collect(ctx)
		s.mu.Lock()
		close(s.inflight)
		s.inflight = nil
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		report := s.record(next)
		s.cached = report
		s.mu.Unlock()
		time.AfterFunc(liveInterval, func() {
			s.mu.Lock()
			if s.cached == report {
				s.cached = nil
			}
			s.mu.Unlock()
		})
		return report, nil
	}
}

// Keep an empty point for failed samples so a chart never joins across
// a collection failure. Counter decreases and long gaps start a new baseline.
func (s *liveSampler) record(next liveSnapshot) *liveReport {
	s.previous = measureRates(s.previous, &next)
	count := 0
	for count < len(s.history) && (next.At.Sub(s.history[count].At) > liveWindow || len(s.history)-count >= 451) {
		count++
	}
	s.history = append(slices.Delete(s.history, 0, count), livePoint{next.At, next.Values})
	return &liveReport{next, slices.Clone(s.history)}
}

func measureRates(prev liveSnapshot, next *liveSnapshot) liveSnapshot {
	return ratesWithin(prev, next, 75*time.Second)
}

func consecutive(prev, next liveSnapshot, window time.Duration) bool {
	elapsed := next.At.Sub(prev.At)
	return elapsed >= time.Second && elapsed <= window && next.Epoch == prev.Epoch && next.Uptime >= prev.Uptime
}

func ratesWithin(prev liveSnapshot, next *liveSnapshot, window time.Duration) liveSnapshot {
	elapsed := next.At.Sub(prev.At)
	continuous := consecutive(prev, *next, window)
	if continuous {
		for name, total := range next.Counters {
			if before, ok := prev.Counters[name]; ok && total >= before {
				next.Values[name] = float64(total-before) / elapsed.Seconds()
			}
		}
	}
	for name, n := range next.Values {
		if math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
			delete(next.Values, name)
		}
	}
	baseline := liveSnapshot{At: next.At, Counters: next.Counters, Epoch: next.Epoch, Uptime: next.Uptime}
	if count, ok := next.Values["deadlocks"]; ok {
		baseline.Values = map[string]float64{"deadlocks": count}
		if before, valid := prev.Values["deadlocks"]; valid && continuous && count >= before {
			next.Values["deadlockDelta"] = count - before
		}
	}
	return baseline
}

func (src *source) sampleLive(parent context.Context) liveSnapshot {
	return src.collectLive(parent, sampleInteractive)
}

func (src *source) collectLive(parent context.Context, mode sampleMode) liveSnapshot {
	ctx, cancel := context.WithTimeout(parent, 6*time.Second)
	defer cancel()
	r := newLiveSnapshot()
	r.mode = mode
	started := time.Now()
	probe, stop := context.WithTimeout(ctx, 2*time.Second)
	var err error
	if src.Info.Kind == "kafka" {
		err = src.kafkaRaw.Ping(probe)
	} else if src.Info.Kind == "redis" {
		err = src.cache.Ping(probe).Err()
	} else if src.Info.Kind == "elasticsearch" {
		err = src.es.ping(probe)
	} else if src.mongo != nil {
		err = src.mongo.ping(probe)
	} else if src.rabbit != nil {
		err = src.rabbit.ping(probe)
	} else if src.rocket != nil {
		err = src.rocket.ping(probe)
	} else {
		err = src.db.PingContext(probe)
	}
	stop()
	if err != nil {
		r.Issues["connection"] = "连接探测失败，可能是连接池忙、数据库不可达或权限不足"
		if src.Info.Kind == "sqlite" {
			// The single demo connection can be occupied by the very
			// request the user is trying to diagnose.
			src.workbench.sample(src, &r)
		}
		return r
	}
	r.Values["latency"] = float64(time.Since(started)) / float64(time.Millisecond)
	if mode == sampleProbe {
		return r
	}
	switch src.Info.Kind {
	case "mysql":
		sampleMySQL(ctx, src, &r)
	case "postgres":
		samplePostgres(ctx, src, &r)
	case "redis":
		sampleRedis(ctx, src, &r)
	case "sqlite":
		src.workbench.sample(src, &r)
	case "clickhouse":
		sampleClickHouse(ctx, src, &r)
	case "doris":
		sampleDoris(ctx, src, &r)
	case "kafka":
		sampleKafka(ctx, src, &r)
	case "elasticsearch":
		sampleElasticsearch(ctx, src, &r)
	case "mongodb":
		sampleMongo(ctx, src, &r)
	case "rabbitmq":
		sampleRabbit(ctx, src, &r)
	case "rocketmq":
		sampleRocket(ctx, src, &r)
	}
	if src.Info.Kind == "mysql" || src.Info.Kind == "postgres" || src.Info.Kind == "clickhouse" || src.Info.Kind == "doris" {
		// Raw SQL must never enter the shared cache, JSON or numeric history.
		for i, v := range r.Sessions {
			r.Sessions[i].SQL = liveSQL(src.Info.Kind, v.SQL)
		}
		for i, v := range r.Slow {
			r.Slow[i].SQL = liveSQL(src.Info.Kind, v.SQL)
		}
	}
	if ctx.Err() != nil {
		r.Issues["timeout"] = "本轮采样达到 6 秒上限，部分指标可能缺失"
	}
	return r
}

func liveHandler(h *hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("source")
		src := h.get(id)
		if u := teamIdentity(r); u.scoped() {
			if !u.allows(src) {
				fail(w, 403, teamDenied)
				return
			}
			report, err := src.memberMetrics.load(r.Context(), func(ctx context.Context) liveSnapshot { return src.collectLive(ctx, sampleSummary) })
			if err != nil || h.get(id) != src {
				fail(w, 409, errors.New("监控连接不可用"))
				return
			}
			respond(w, 200, map[string]any{"at": report.At, "values": report.Values, "issues": report.Issues})
			return
		}
		if src == nil {
			fail(w, 404, errors.New("找不到监控连接，请重新选择"))
			return
		}
		report, err := src.live.load(r.Context(), src.sampleLive)
		if err != nil {
			fail(w, 408, errors.New("监控请求已取消"))
			return
		}
		if h.get(id) != src {
			fail(w, 409, errors.New("监控连接已断开"))
			return
		}
		respond(w, 200, report)
	}
}
