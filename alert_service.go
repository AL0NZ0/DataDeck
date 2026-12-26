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
	Rules  []alertRule  `json:"rules"`
	Events []alertEvent `json:"events"`
}

type alertDispatch struct {
	id  string
	run *alertRuntime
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
	deliveries chan alertDispatch
	bot        *dingTalkNotifier
	status     dingTalkStatus
	issue      string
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
		deliveries: make(chan alertDispatch, maxAlertRules),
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
			if json.Unmarshal(data, &b) != nil || b.Rules == nil || b.Events == nil || len(b.Rules) > maxAlertRules || len(b.Events) > maxAlertEvents {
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
					b.Events[i].Delivery = "interrupted"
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
	b.Events = append([]alertEvent{e}, b.Events[:min(len(b.Events), maxAlertEvents-1)]...)
}

func (s *alertService) save(b alertBook) error {
	if savePrivateJSON(s.path, b) != nil {
		s.issue = "告警记录写入失败，请检查存储空间和权限"
		return errors.New(s.issue)
	}
	s.issue = ""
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
	var pending []alertDispatch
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
		if e := r.evaluate(run, measurement); e != nil {
			s.book.add(*e)
			changed = true
			if e.Delivery == "pending" {
				pending = append(pending, alertDispatch{e.ID, run})
			}
		}
	}
	if !changed {
		return
	}
	err := s.save(s.book)
	dropped := false
	for _, job := range pending {
		if err == nil {
			select {
			case s.deliveries <- job:
				continue
			default:
			}
		}
		dropped = true
		e := s.findEvent(job.id)
		e.Delivery = "failed"
		e.Error = "通知队列已满"
		if err != nil {
			e.Error = s.issue
		}
	}
	if err == nil && dropped {
		_ = s.save(s.book)
	}
}

func (s *alertService) findEvent(id string) *alertEvent {
	for i, e := range s.book.Events {
		if e.ID == id {
			return &s.book.Events[i]
		}
	}
	return nil
}

func (s *alertService) deliver() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case job := <-s.deliveries:
			s.dispatch(job)
		}
	}
}

// Single consumer preserves trigger/recovery ordering. No network I/O under the lock.
func (s *alertService) dispatch(job alertDispatch) {
	s.mu.Lock()
	e := s.findEvent(job.id)
	if e == nil || e.Delivery != "pending" {
		s.mu.Unlock()
		return
	}
	run := s.runs[e.RuleID]
	switch {
	case run != job.run || s.ctx.Err() != nil || s.h.get(run.Source) == nil:
		e.Delivery = "interrupted"
	case slices.ContainsFunc(s.book.Rules, func(r alertRule) bool { return r.ID == e.RuleID && r.muted(time.Now()) }):
		e.Delivery = "muted"
		if e.Action == "firing" && run.Since != nil && run.Since.Equal(e.Since) && run.lastNotice.Equal(e.At) {
			run.lastNotice = time.Time{}
		}
	case e.Action == "recovered" && !run.delivered.Equal(e.Since):
		e.Delivery = "suppressed"
	default:
		msg := e.message()
		s.mu.Unlock()
		err := s.bot.send(s.ctx, msg)
		s.mu.Lock()
		e = s.findEvent(job.id)
		if e == nil {
			s.mu.Unlock()
			return
		}
		if err != nil {
			e.Delivery = "failed"
			e.Error = err.Error()
		} else {
			e.Delivery = "sent"
			if e.Action != "recovered" {
				run.delivered = e.Since
			}
		}
	}
	_ = s.save(s.book)
	s.mu.Unlock()
}

// Only an explicitly opted-in profile may restore rules that were active on
// that exact saved connection. A pause or a changed endpoint breaks the match.
func (s *alertService) resumeProfile(src *source) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if src.Info.ProfileID == "" || s.h.get(src.Info.ID) != src {
		return
	}
	key := inspectionKey(src)
	for _, rule := range s.book.Rules {
		if rule.ResumeProfile != src.Info.ProfileID || rule.Identity != key || s.runs[rule.ID] != nil || rule.Notify && s.bot == nil {
			continue
		}
		s.runs[rule.ID] = &alertRuntime{Source: src.Info.ID}
	}
}
