package main

import (
	"cmp"
	"net/http"
	"slices"
	"time"
)

const scheduleWindow = 5 * time.Minute

type scheduleRef struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

type scheduleEntry struct {
	scheduleRef
	Name       string        `json:"name"`
	SourceName string        `json:"sourceName"`
	TargetName string        `json:"targetName,omitempty"`
	Schedule   schedule      `json:"schedule"`
	Status     string        `json:"status"`
	Next       *time.Time    `json:"next,omitempty"`
	Conflict   *scheduleRef  `json:"conflict,omitempty"`
	Forecast   *taskForecast `json:"forecast,omitempty"`
	endpoints  [2]string
}

type scheduleOverview struct {
	ServerTime    time.Time                    `json:"serverTime"`
	WindowMinutes int                          `json:"windowMinutes"`
	Tasks         []scheduleEntry              `json:"tasks"`
	Hours         [forecastHours + 1]time.Time `json:"hours"`
	Limited       bool                         `json:"limited,omitempty"`
}

func scheduleEndpoint(s *source) string {
	if s == nil {
		return ""
	}
	if s.endpoint != "" {
		return s.endpoint
	}
	return "connection:" + s.Info.ID
}

// Take a value copy of the scheduled time while holding the owning lock.
// A running task may retain its previous start until it finishes. Never
// advertise that timestamp as another upcoming execution.
func (o *scheduleOverview) add(row scheduleEntry, a, b *source, next *time.Time, running, enabled, available bool) {
	switch {
	case running:
		row.Status = "running"
	case !available:
		row.Status = "unavailable"
	case !enabled || next == nil || next.IsZero():
		row.Status = "paused"
	default:
		row.Status = "enabled"
		when := next.Local()
		row.Next = &when
		row.endpoints = [2]string{scheduleEndpoint(a), scheduleEndpoint(b)}
	}
	o.Tasks = append(o.Tasks, row)
}

// Keep one service lock at a time. Reading the schedule must not initialize
// inspection state, expire orders, change timers or query a database.
func (o *scheduleOverview) syncTasks(s *syncService) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.Schedule.Type == "manual" {
			continue
		}
		row := scheduleEntry{scheduleRef: scheduleRef{"sync", j.ID}, Name: j.Name, SourceName: j.SourceName, TargetName: j.TargetName, Schedule: j.Schedule}
		if j.needsReview() {
			row.Status = "review"
			o.Tasks = append(o.Tasks, row)
			continue
		}
		row.Forecast = historicalEstimate(j.Runs, func(r syncRecord) int64 {
			if r.Status == "success" {
				return r.DurationMs
			}
			return 0
		})
		a, b := s.resolve(j)
		o.add(row, a, b, &j.next, j.running != nil, !j.next.IsZero(), validSyncPair(a, b) == nil)
	}
}

func (o *scheduleOverview) backupTasks(b *backupService) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// Creation is recorded at the start of archive capture. A successful
	// plan's Last timestamp also includes upload and retention. Never pair
	// an older daily archive with a new run whose file has been deleted.
	latest := make(map[string]time.Time)
	for _, e := range b.Backups {
		if e.PlanID != "" && e.Created.After(latest[e.PlanID]) {
			latest[e.PlanID] = e.Created
		}
	}
	for _, p := range b.Plans {
		var estimate *taskForecast
		if start := latest[p.ID]; !start.IsZero() && p.Last != nil && p.Error == "" {
			if d := p.Last.Sub(start); d > 0 && d <= 2*time.Hour {
				estimate = &taskForecast{DurationMS: max(1, d.Milliseconds()), Samples: 1}
			}
		}
		src := b.sourceFor(p)
		ready := src != nil && (!p.Enabled || src.Info.ID == p.Source) && (!p.Remote || b.store != nil)
		o.add(scheduleEntry{Forecast: estimate, scheduleRef: scheduleRef{"backup", p.ID}, Name: "每日备份", SourceName: p.SourceName, Schedule: schedule{Type: "daily", At: p.At}},
			src, nil, p.Next, b.active != nil && b.active.planID == p.ID, p.Enabled, ready)
	}
}

func (o *scheduleOverview) inspectionTasks(s *inspectionService) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, v := range s.states {
		// Merely visiting an inspection page creates a disabled default state.
		if !v.Enabled {
			continue
		}
		src := s.h.get(v.sourceID)
		if src == nil || key != inspectionKey(src) {
			continue
		}
		estimate := historicalEstimate(v.Reports, func(r inspectionReport) int64 { return r.Duration })
		o.add(scheduleEntry{Forecast: estimate, scheduleRef: scheduleRef{"inspection", v.sourceID}, Name: "每日巡检", SourceName: src.Info.Name, Schedule: schedule{Type: "daily", At: v.At}},
			src, nil, v.Next, v.Running, true, true)
	}
}

func (o *scheduleOverview) automationTasks(s *automationService) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.Schedule.Type == "manual" {
			continue
		}
		a, b := s.match(j.SourceKey), s.match(j.TargetKey)
		ready := a != nil && (!j.enabled || a.Info.ID == j.Source)
		if j.Kind == "compare" {
			ready = ready && b != nil && (!j.enabled || b.Info.ID == j.Target)
		}
		estimate := historicalEstimate(j.Runs, func(r checkRun) int64 {
			if r.Status == "ok" || r.Status == "issue" {
				return r.Millis
			}
			return 0
		})
		o.add(scheduleEntry{Forecast: estimate, scheduleRef: scheduleRef{"automation", j.ID}, Name: j.Name, SourceName: j.SourceName, TargetName: j.TargetName, Schedule: j.Schedule},
			a, b, j.next, j.cancel != nil, j.enabled, ready)
	}
}

func (o *scheduleOverview) changeTasks(s *changeService) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.records {
		if r.RunAt == nil || (r.Status != "scheduled" && r.Status != "running") {
			continue
		}
		src := s.h.get(r.Source)
		ready := eligibleChange(src) && r.Identity == historyKey(src) && o.ServerTime.Before(r.Expires) &&
			r.RunAt.Before(r.Expires) && o.ServerTime.Sub(*r.RunAt) <= 30*time.Second && s.h.team.validSigners(r.Events)
		o.add(scheduleEntry{scheduleRef: scheduleRef{"changes", r.ID}, Name: "预约工单", SourceName: r.Name, Schedule: schedule{Type: "once"}},
			src, nil, r.RunAt, r.Status == "running" || r.dispatching, true, ready)
	}
}

// Ordered starts only need the preceding neighbour on each endpoint. A
// collision marks both tasks with one example, even when a large number of
// jobs share a single start. Never serialize the endpoint identifiers.
func (o *scheduleOverview) markConflicts() {
	slices.SortFunc(o.Tasks, func(a, b scheduleEntry) int {
		switch {
		case a.Next != nil && b.Next != nil:
			if d := a.Next.Compare(*b.Next); d != 0 {
				return d
			}
		case a.Next != nil:
			return -1
		case b.Next != nil:
			return 1
		}
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.ID, b.ID))
	})
	last := make(map[string]*scheduleEntry)
	for i := range o.Tasks {
		row := &o.Tasks[i]
		if row.Next == nil {
			break
		}
		for _, key := range row.endpoints {
			if key == "" {
				continue
			}
			prev := last[key]
			if prev != nil && prev != row && row.Next.Sub(*prev.Next) <= scheduleWindow {
				if prev.Conflict == nil {
					prev.Conflict = &row.scheduleRef
				}
				if row.Conflict == nil {
					row.Conflict = &prev.scheduleRef
				}
			}
			last[key] = row
		}
	}
}

func (h *hub) scheduleOverview(now time.Time) scheduleOverview {
	out := scheduleOverview{ServerTime: now.Local(), WindowMinutes: int(scheduleWindow / time.Minute), Tasks: []scheduleEntry{}}
	if h.jobs != nil {
		out.syncTasks(h.jobs)
	}
	if h.backups != nil {
		out.backupTasks(h.backups)
	}
	if h.inspection != nil {
		out.inspectionTasks(h.inspection)
	}
	if h.automation != nil {
		out.automationTasks(h.automation)
	}
	if h.changes != nil {
		out.changeTasks(h.changes)
	}
	out.markConflicts()
	out.forecast(maxForecastRuns)
	return out
}

func (h *hub) schedulesHTTP(w http.ResponseWriter, r *http.Request) {
	if u := teamIdentity(r); u.Name == "" || u.Role != "admin" {
		fail(w, 403, teamDenied)
		return
	}
	respond(w, 200, h.scheduleOverview(time.Now()))
}
