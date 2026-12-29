package main

import (
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const alertPeriod = 10 * time.Second

type alertConfig struct {
	Scope         alertScope `json:"scope,omitzero"`
	Name          string     `json:"name"`
	Metric        string     `json:"metric"`
	Op            string     `json:"op"`
	Threshold     float64    `json:"threshold"`
	ForSeconds    int        `json:"forSeconds"`
	RepeatMinutes int        `json:"repeatMinutes"`
	Severity      string     `json:"severity"`
	Notify        bool       `json:"notify"`
	Recovery      bool       `json:"recovery"`
}

func (c alertConfig) validate(kind string) error {
	if strings.TrimSpace(c.Name) == "" || utf8.RuneCountInString(c.Name) > 60 || strings.ContainsAny(c.Name, "\r\n\x00") {
		return errors.New("规则名应为 1 至 60 个字符")
	}
	if c.Severity != "warning" && c.Severity != "critical" {
		return errors.New("请选择告警等级")
	}
	if c.ForSeconds < 0 || c.ForSeconds > 86400 || c.RepeatMinutes < 0 || c.RepeatMinutes > 1440 {
		return errors.New("持续时间需在 0 到 86400 秒，提醒间隔需在 0 到 1440 分钟")
	}
	if !slices.Contains([]string{">", ">=", "<", "<="}, c.Op) {
		return errors.New("不支持的比较方式")
	}
	m, ok := lookupAlertMetric(kind, c.Metric)
	if !ok {
		return errors.New("当前引擎不支持该指标")
	}
	if err := c.Scope.validate(m.target); err != nil {
		return err
	}
	if m.fixed != "" && (c.Op != m.Op || c.Threshold != m.Threshold) {
		return errors.New(m.fixed)
	}
	if math.IsNaN(c.Threshold) || math.IsInf(c.Threshold, 0) || c.Threshold < 0 || c.Threshold > 1e12 || m.Unit == "%" && c.Threshold > 100 {
		return errors.New("告警阈值超出有效范围")
	}
	return nil
}

func (c alertConfig) matches(v float64) bool {
	switch c.Op {
	case ">":
		return v > c.Threshold
	case ">=":
		return v >= c.Threshold
	case "<":
		return v < c.Threshold
	case "<=":
		return v <= c.Threshold
	}
	return false
}

type alertRule struct {
	ResumeProfile string `json:"resumeProfile,omitempty"`
	alertConfig
	ID         string     `json:"id"`
	Identity   string     `json:"identity,omitempty"`
	Kind       string     `json:"kind"`
	SourceName string     `json:"sourceName"`
	MutedUntil *time.Time `json:"mutedUntil,omitempty"`
}

type alertRuntime struct {
	Trend            []scopePoint `json:"trend,omitempty"`
	layout, position string
	Source           string     `json:"source"`
	Last             *time.Time `json:"last,omitempty"`
	Value            *float64   `json:"value,omitempty"`
	Since            *time.Time `json:"since,omitempty"`
	Fired            *time.Time `json:"fired,omitempty"`
	Missing          string     `json:"missing,omitempty"`
	lastNotice       time.Time
	delivered        time.Time
}

type alertEvent struct {
	Scope      alertScope    `json:"scope,omitzero"`
	ID         string        `json:"id"`
	RuleID     string        `json:"ruleId"`
	Name       string        `json:"name"`
	SourceName string        `json:"sourceName"`
	Kind       string        `json:"kind"`
	Severity   string        `json:"severity"`
	Metric     string        `json:"metric"`
	Op         string        `json:"op"`
	Threshold  float64       `json:"threshold"`
	Value      *float64      `json:"value,omitempty"`
	At         time.Time     `json:"at"`
	Since      time.Time     `json:"since"`
	Action     string        `json:"action"`
	Delivery   string        `json:"delivery"`
	Error      string        `json:"error,omitempty"`
	Attempts   int           `json:"attempts,omitempty"`
	RetryAt    *time.Time    `json:"retryAt,omitempty"`
	BatchSize  int           `json:"batchSize,omitempty"`
	Unknown    bool          `json:"unknown,omitempty"`
	owner      *alertRuntime // only set on pending events, never restored after a restart
	inFlight   bool
	muteRetry  bool // a mute reached this request before the transport returned
}

func (r alertRule) muted(now time.Time) bool { return r.MutedUntil != nil && now.Before(*r.MutedUntil) }

func (r alertRule) event(run *alertRuntime, at time.Time, action string) *alertEvent {
	delivery := "local"
	if action != "ended" && r.Notify && (action != "recovered" || r.Recovery) {
		switch {
		case r.muted(at):
			delivery = "muted"
		case action == "recovered" && run.lastNotice.IsZero():
			delivery = "suppressed"
		default:
			delivery = "pending"
		}
	}
	return &alertEvent{
		ID: rand.Text(), Scope: r.Scope, RuleID: r.ID, Name: r.Name, SourceName: r.SourceName,
		Kind: r.Kind, Severity: r.Severity, Metric: r.Metric, Op: r.Op,
		Threshold: r.Threshold, Value: run.Value, At: at, Since: *run.Since,
		Action: action, Delivery: delivery,
	}
}

func validAlertValue(v float64) bool {
	return v >= 0 && !math.IsNaN(v) && !math.IsInf(v, 0)
}

// Missing or stale samples break a pending interval. An open incident
// remains open until an actual, valid measurement proves recovery.
func (r alertRule) evaluate(run *alertRuntime, s liveSnapshot) *alertEvent {
	return r.evaluateSample(run, s, false)
}

func (r alertRule) evaluateSample(run *alertRuntime, s liveSnapshot, pending bool) *alertEvent {
	at := s.At
	if run.Last != nil {
		if !at.After(*run.Last) {
			return nil
		}
		if at.Sub(*run.Last) > 2*alertPeriod && run.Fired == nil {
			run.Since = nil
		}
	}
	run.Last = &at
	v, ok := s.Values[r.Metric]
	run.Missing = ""
	if !ok || !validAlertValue(v) {
		run.Value = nil
		if run.Fired == nil {
			run.Since = nil
		}
		m, _ := lookupAlertMetric(r.Kind, r.Metric)
		run.Missing = m.missing(s.Issues)
		return nil
	}
	run.Value = &v
	if !r.matches(v) {
		var e *alertEvent
		if run.Fired != nil {
			e = r.event(run, at, "recovered")
		}
		run.Since, run.Fired, run.lastNotice = nil, nil, time.Time{}
		return e
	}
	if run.Since == nil {
		run.Since = &at
	}
	if at.Sub(*run.Since) < time.Duration(r.ForSeconds)*time.Second {
		return nil
	}
	action := "firing"
	if run.Fired == nil {
		run.Fired = &at
	} else {
		if r.muted(at) || pending {
			return nil
		}
		if !run.lastNotice.IsZero() && (r.RepeatMinutes == 0 || at.Sub(run.lastNotice) < time.Duration(r.RepeatMinutes)*time.Minute) {
			return nil
		}
		action = "reminder"
	}
	e := r.event(run, at, action)
	if !r.muted(at) {
		run.lastNotice = at
	}
	return e
}

// Free-form names, connection parameters and diagnostic values stay local.
func (e alertEvent) message() string {
	action := map[string]string{"firing": "告警触发", "reminder": "持续告警", "recovered": "告警恢复"}[e.Action]
	severity := map[string]string{"critical": "严重", "warning": "警告"}[e.Severity]
	m, ok := lookupAlertMetric(e.Kind, e.Metric)
	if !ok || e.Value == nil {
		return ""
	}
	return fmt.Sprintf("DataDeck 数据库%s · %s\n规则 ID %s\n引擎 %s · %s\n当前值 %.6g%s · 条件 %s %.6g%s\n持续 %s · %s", action, severity, e.RuleID, e.Kind, m.Label, *e.Value, m.Unit, e.Op, e.Threshold, m.Unit, e.At.Sub(e.Since).Round(time.Second), e.At.Format(time.RFC3339))
}
