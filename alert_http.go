package main

import (
	"crypto/rand"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"
)

type alertInput struct {
	alertConfig
	Source  string `json:"source"`
	Enabled bool   `json:"enabled"`
}
type alertView struct {
	alertRule
	alertRuntime
	Enabled bool `json:"enabled"`
}

func (s *alertService) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/alerts", s.list)
	mux.HandleFunc("GET /api/alerts/incidents/{id}", s.incidentHTTP)
	mux.HandleFunc("POST /api/alerts/incidents/{id}", s.incidentHTTP)
	for _, pattern := range []string{"POST /api/alerts", "PUT /api/alerts/{id}", "DELETE /api/alerts/{id}", "POST /api/alerts/{id}/{action}"} {
		mux.HandleFunc(pattern, s.change)
	}
}

func (s *alertService) list(w http.ResponseWriter, _ *http.Request) {
	sources := map[string]string{}
	for _, i := range s.h.list() {
		if src := s.h.get(i.ID); src != nil {
			sources[inspectionKey(src)] = i.ID
		}
	}
	metrics := make(map[string][]alertMetric, len(alertCatalog))
	for _, k := range engineKinds() {
		metrics[k] = alertMetrics(k)
	}
	s.mu.Lock()
	rules := make([]alertView, 0, len(s.book.Rules))
	for _, r := range s.book.Rules {
		run := alertRuntime{Source: sources[r.Identity]}
		active := s.runs[r.ID]
		if active != nil {
			run = *active
		}
		r.Identity = ""
		rules = append(rules, alertView{r, run, active != nil})
	}
	data := map[string]any{
		"rules": rules, "metrics": metrics, "events": slices.Clone(s.book.Events), "incidents": s.incidentLinks(),
		"queue": s.queueStats(), "warning": s.issue, "dingTalk": s.status, "serverTime": time.Now(),
	}
	s.mu.Unlock()
	respond(w, 200, data)
}

func (s *alertService) change(w http.ResponseWriter, r *http.Request) {
	id, action := r.PathValue("id"), r.PathValue("action")
	var in alertInput
	var mute struct {
		Minutes int `json:"minutes"`
	}
	switch r.Method {
	case "DELETE":
		action = "delete"
	case "PUT":
		action = "edit"
	case "POST":
		if id == "" {
			action = "create"
		} else if !slices.Contains([]string{"enable", "pause", "mute", "unmute"}, action) {
			fail(w, 400, errors.New("未知告警操作"))
			return
		}
	}
	if action == "create" || action == "edit" {
		if !decode(w, r, &in) {
			return
		}
	} else if action != "delete" && !decode(w, r, &mute) {
		return
	}
	s.mu.Lock()
	rID, err := s.update(id, action, in, mute.Minutes)
	s.mu.Unlock()
	if err != nil {
		fail(w, 400, err)
		return
	}
	respond(w, 200, map[string]string{"id": rID})
}

// Stage rule changes and any closing event together before replacing the active run.
func (s *alertService) update(id, action string, in alertInput, minutes int) (string, error) {
	b := s.book
	b.Rules = slices.Clone(s.book.Rules)
	i := slices.IndexFunc(b.Rules, func(r alertRule) bool { return r.ID == id })
	if action == "create" {
		if len(b.Rules) >= maxAlertRules {
			return "", errors.New("最多保存 100 条告警规则")
		}
		id = rand.Text()
		i = len(b.Rules)
		b.Rules = append(b.Rules, alertRule{ID: id})
	} else if i < 0 {
		return "", errors.New("告警规则不存在")
	}
	rule := &b.Rules[i]
	old := *rule
	run := s.runs[id]
	now := time.Now()
	switch action {
	case "create", "edit":
		src := s.h.get(in.Source)
		if src == nil {
			return "", errors.New("请先连接要监控的数据库")
		}
		in.Name = strings.TrimSpace(in.Name)
		if err := in.validate(src.Info.Kind); err != nil {
			return "", err
		}
		rule.alertConfig = in.alertConfig
		rule.SourceName, rule.Kind, rule.Identity = src.Info.Name, src.Info.Kind, inspectionKey(src)
		if !rule.Scope.empty() {
			targets := map[alertScope]bool{}
			for _, item := range b.Rules {
				if item.Identity == rule.Identity && !item.Scope.empty() {
					targets[item.Scope] = true
				}
			}
			if len(targets) > maxAlertTargets {
				return "", errors.New("每个连接最多配置 12 个不同监控对象，可对同一对象设置多个阈值")
			}
		}
		if old.Identity != rule.Identity {
			rule.MutedUntil = nil
		}
		run = nil
		if in.Enabled {
			run = &alertRuntime{Source: in.Source}
		}
	case "enable":
		if run != nil {
			return "", errors.New("规则已启用")
		}
		for _, info := range s.h.list() {
			if src := s.h.get(info.ID); src != nil && inspectionKey(src) == rule.Identity {
				run = &alertRuntime{Source: info.ID}
				break
			}
		}
		if run == nil {
			return "", errors.New("原连接不可用，请重新连接或编辑规则")
		}
	case "pause":
		run = nil
	case "delete":
		run = nil
	case "mute":
		if minutes < 1 || minutes > 10080 {
			return "", errors.New("静默需为 1 到 10080 分钟")
		}
		until := now.Add(time.Duration(minutes) * time.Minute)
		rule.MutedUntil = &until
	case "unmute":
		rule.MutedUntil = nil
	default:
		return "", errors.New("未知告警操作")
	}
	if action == "create" || action == "edit" || action == "pause" || action == "enable" {
		rule.ResumeProfile = ""
		if run != nil {
			src := s.h.get(run.Source)
			if src == nil {
				return "", errors.New("连接已断开")
			}
			rule.ResumeProfile = src.Info.ProfileID
		}
	}
	if run != nil && rule.Notify && s.bot == nil {
		return "", errors.New("请先配置钉钉机器人，或关闭钉钉推送")
	}
	prev := s.runs[id]
	if prev != nil && prev != run && prev.Fired != nil {
		b.add(*old.event(prev, now, "ended"))
	}
	if action == "delete" {
		b.Rules = slices.Delete(b.Rules, i, i+1)
	}
	replaced := ""
	if action != "mute" && action != "unmute" {
		replaced = id
	}
	// Checkpoints read the live run under s.mu. Roll back its only change
	// if the staged rule, queue and history cannot be persisted together.
	var lastNotice time.Time
	if action == "mute" && run != nil {
		lastNotice = run.lastNotice
		b.muteDeliveries(id, run)
	}
	if err := s.saveReplacing(b, replaced); err != nil {
		if action == "mute" && run != nil {
			run.lastNotice = lastNotice
		}
		return "", err
	}
	if run != nil {
		s.runs[id] = run
	} else {
		delete(s.runs, id)
	}
	if prev != nil && prev != run {
		used := false
		for _, other := range s.runs {
			if other.Source == prev.Source {
				used = true
				break
			}
		}
		if !used {
			delete(s.prev, prev.Source)
			delete(s.next, prev.Source)
		}
	}
	return id, nil
}
