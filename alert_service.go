package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"sync"
	"time"
)

const maxAlertRules = 100
const maxAlertEvents = 300

type alertBook struct {
	Open     map[string]alertCheckpoint `json:"open,omitempty"`
	Handling map[string]incidentHistory `json:"handling,omitempty"`
	Rules    []alertRule                `json:"rules"`
	Events   []alertEvent               `json:"events"`

	// Process-local only. History rolls over independently and never replays
	// notifications after restart. The oldest outstanding job comes first.
	queue    []alertEvent
	rejected uint64
	totals   deliveryTotals
}

type alertService struct {
	mu         sync.Mutex
	h          *hub
	path       string
	book       alertBook
	runs       map[string]*alertRuntime // A new instance on every enable or edit invalidates in-flight samples.
	prev       map[string]liveSnapshot
	busy       map[string]bool
	next       map[string]time.Time
	deliveries chan struct{}
	bot        *dingTalkNotifier
	status     dingTalkStatus
	issue      string
	retrySave  time.Time
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
}

func newAlertService(h *hub, path string) (*alertService, error) {
	s := &alertService{
		h: h, path: path,
		book:       alertBook{Rules: []alertRule{}, Events: []alertEvent{}},
		runs:       map[string]*alertRuntime{},
		prev:       map[string]liveSnapshot{},
		busy:       map[string]bool{},
		next:       map[string]time.Time{},
		deliveries: make(chan struct{}, 1),
	}
	if h.jobs != nil {
		s.bot, _ = h.jobs.notifier.(*dingTalkNotifier)
		s.status = h.jobs.alertStatus
		s.status.Configured = s.bot != nil
	}
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil && !os.IsNotExist(err) {
			return nil, errors.New("无法读取数据库告警文件")
		}
		invalid := errors.New("数据库告警文件格式无效，请检查备份")
		if err == nil {
			var b alertBook
			if json.Unmarshal(data, &b) != nil || b.Rules == nil || b.Events == nil || len(b.Rules) > maxAlertRules || len(b.Events) > maxAlertEvents || len(b.Open) > maxAlertRules || !b.validHandling() {
				return nil, invalid
			}
			seen := map[string]bool{}
			for _, r := range b.Rules {
				if !dingMessageID.MatchString(r.ID) || seen[r.ID] || r.Identity == "" || r.validate(r.Kind) != nil {
					return nil, invalid
				}
				seen[r.ID] = true
			}
			for i, e := range b.Events {
				if e.Delivery == "pending" {
					b.Events[i].finishDelivery("interrupted", "服务重启，未重发上次待投递的消息")
				}
			}
			s.book = b
		}
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.wg.Go(s.loop)
	s.wg.Go(s.deliver)
	return s, nil
}

func (s *alertService) stop() {
	s.cancel()
	s.wg.Wait()
}

func (b *alertBook) add(e alertEvent) {
	if e.Delivery == "pending" && e.owner != nil {
		if len(b.queue) >= maxQueuedNotices {
			b.rejected++
			b.totals.Failed++
			e.finishDelivery("failed", "告警通知队列已满，未发送")
		} else {
			b.queue = append(b.queue, e)
			e.owner = nil
		}
	}
	b.Events = append([]alertEvent{e}, b.Events[:min(len(b.Events), maxAlertEvents-1)]...)
}

func (s *alertService) save(b alertBook) error {
	return s.saveReplacing(b, "")
}

func (s *alertService) saveReplacing(b alertBook, replaced string) error {
	b.Open = s.checkpoints(b, replaced)
	s.pruneHandling(&b)
	if savePrivateJSON(s.path, b) != nil {
		// Retain only a deadline. b may contain a staged rule change or
		// incident edit that must remain rejected if this write fails.
		if s.retrySave.IsZero() {
			s.retrySave = time.Now().Add(alertPeriod)
		}
		s.issue = "告警记录写入失败，请检查存储空间和权限"
		return errors.New(s.issue)
	}
	s.issue = ""
	s.retrySave = time.Time{}
	s.book = b
	return nil
}

func (s *alertService) disconnect(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.prev, id)
	delete(s.next, id)
	changed := false
	for _, r := range s.book.Rules {
		if run := s.runs[r.ID]; run != nil && run.Source == id {
			if run.Fired != nil {
				s.book.add(*r.event(run, time.Now(), "ended"))
				changed = true
			}
			delete(s.runs, r.ID)
			delete(s.book.Open, r.ID)
		}
	}
	if changed {
		_ = s.save(s.book)
	}
}

func (s *alertService) loop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case now := <-ticker.C:
			s.schedule(now.Truncate(time.Second))
		}
	}
}

func (s *alertService) schedule(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A disconnect or recovery can be the last event for a long time.
	// Flush current state even without active rules. This never schedules
	// a notification or replays the operation that failed.
	if !s.retrySave.IsZero() && !now.Before(s.retrySave) {
		s.retrySave = now.Add(alertPeriod)
		_ = s.save(s.book)
	}
	groups := map[string]map[string]*alertRuntime{}
	for id, run := range s.runs {
		if s.busy[run.Source] || now.Before(s.next[run.Source]) {
			continue
		}
		if groups[run.Source] == nil {
			groups[run.Source] = map[string]*alertRuntime{}
		}
		groups[run.Source][id] = run
	}
	for id, runs := range groups {
		src := s.h.get(id)
		if src == nil {
			continue
		}
		mode := sampleProbe
		var scopes []alertScope
		for _, r := range s.book.Rules {
			if runs[r.ID] == nil {
				continue
			}
			if !r.Scope.empty() {
				if !slices.Contains(scopes, r.Scope) {
					scopes = append(scopes, r.Scope)
				}
			} else if r.Metric != "unavailable" && r.Metric != "latency" {
				mode = sampleSummary
			}
		}
		s.busy[id] = true
		s.next[id] = now.Add(alertPeriod)
		s.wg.Go(func() {
			ctx, cancel := context.WithTimeout(s.ctx, 8*time.Second)
			defer cancel()
			sample := src.collectLive(ctx, mode)
			var readings map[alertScope]scopeReading
			if sample.Issues["connection"] == "" {
				readings = collectAlertScopes(ctx, src, scopes)
			}
			// A few milliseconds of goroutine jitter should not turn a
			// 30-second hold into a 40-second hold.
			sample.At = sample.At.Truncate(time.Second)
			s.applyReadings(src, runs, sample, readings)
		})
	}
}

func alertValues(kind string, prev liveSnapshot, s *liveSnapshot) liveSnapshot {
	if s.Issues["connection"] != "" {
		s.Values["unavailable"] = 1
	} else if _, ok := s.Values["latency"]; ok {
		s.Values["unavailable"] = 0
	}
	if n, ok := s.Values["connections"]; ok && s.Values["maxConnections"] > 0 {
		s.Values["usage"] = 100 * n / s.Values["maxConnections"]
	}
	if v, ok := s.Values["memory"]; ok {
		s.Values["memory"] = v / (1 << 20)
	}
	if n, ok := s.Values["slowTotal"]; ok && kind == "mysql" {
		s.Counters["slowRate"] = uint64(n)
	}
	if s.At.Sub(prev.At) > 2*alertPeriod {
		prev = liveSnapshot{}
	}
	return measureRates(prev, s)
}

func (s *alertService) apply(src *source, runs map[string]*alertRuntime, sample liveSnapshot) {
	s.applyReadings(src, runs, sample, nil)
}
func (s *alertService) applyReadings(src *source, runs map[string]*alertRuntime, sample liveSnapshot, readings map[alertScope]scopeReading) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := src.Info.ID
	delete(s.busy, id)
	if s.ctx.Err() != nil || s.h.get(id) != src {
		return
	}
	// An edit or pause during the query invalidates its baseline too.
	valid := false
	for ruleID, run := range runs {
		if s.runs[ruleID] == run {
			valid = true
			break
		}
	}
	if !valid {
		return
	}
	s.prev[id] = alertValues(src.Info.Kind, s.prev[id], &sample)
	changed := false
	waiting := map[*alertRuntime]time.Time{}
	for _, e := range s.book.queue {
		if e.Action != "recovered" {
			waiting[e.owner] = e.Since
		}
	}
	queued := len(s.book.queue)
	for _, r := range s.book.Rules {
		run := runs[r.ID]
		if run == nil || s.runs[r.ID] != run {
			continue
		}
		measurement := sample
		if !r.Scope.empty() {
			if run.Last != nil && !sample.At.After(*run.Last) {
				continue
			}
			measurement = r.scopedSample(run, sample, readings[r.Scope])
		}
		hasPending := run.Since != nil && waiting[run].Equal(*run.Since)
		if e := r.evaluateSample(run, measurement, hasPending); e != nil {
			if e.Delivery == "pending" {
				e.owner = run
			}
			s.book.add(*e)
			changed = true
		}
	}
	if !changed {
		return
	}
	if err := s.save(s.book); err != nil {
		// Only this sample's additions failed to persist. Preserve all
		// previously accepted jobs, including an outstanding HTTP request.
		s.book.totals.Failed += uint64(len(s.book.queue) - queued)
		for _, job := range s.book.queue[queued:] {
			if e := s.book.findEvent(job.ID); e != nil {
				e.finishDelivery("failed", s.issue)
			}
		}
		s.book.queue = slices.Delete(s.book.queue, queued, len(s.book.queue))
		return
	}
	if len(s.book.queue) > queued {
		select {
		case s.deliveries <- struct{}{}:
		default:
		}
	}
}

func (b *alertBook) findEvent(id string) *alertEvent {
	for i, e := range b.Events {
		if e.ID == id {
			return &b.Events[i]
		}
	}
	return nil
}
