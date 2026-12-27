package main

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode"
)

// The scope is part of the rule and its local history, never a notification
// label. Comparable fields let multiple thresholds share one broker read.
type alertScope struct {
	DeadLetters bool   `json:"deadLetters,omitempty"`
	Group       string `json:"group,omitempty"`
	Topic       string `json:"topic,omitempty"`
	VHost       string `json:"vhost,omitempty"`
	Queue       string `json:"queue,omitempty"`
	Node        string `json:"node,omitempty"`
}

const maxAlertTargets = 12

type scopeReading struct {
	Values map[string]float64
	Issue  string
	// Only for Kafka stall detection. Never expose offsets to alert clients.
	layout, position string
}

type scopePoint struct {
	At    time.Time `json:"at"`
	Value *float64  `json:"value"`
}

func (a alertScope) empty() bool { return a == (alertScope{}) }

func (a alertScope) validate(target alertTarget) error {
	bad := errors.New("告警对象与指标不匹配，请核对连接和监控对象")
	switch target {
	case alertInstance:
		if !a.empty() {
			return bad
		}
	case alertESNode:
		if a != (alertScope{Node: a.Node}) || strings.TrimSpace(a.Node) == "" || len(a.Node) > 255 || strings.IndexFunc(a.Node, unicode.IsControl) >= 0 {
			return errors.New("请填写准确的节点名称或 ID")
		}
	case alertRabbitQueue:
		if a != (alertScope{VHost: a.VHost, Queue: a.Queue}) {
			return bad
		}
		_, err := rabbitQueuePath(a.VHost, a.Queue)
		return err
	case alertRocketGroup, alertRocketDLQ:
		if a != (alertScope{Group: a.Group, Topic: a.Topic, DeadLetters: target == alertRocketDLQ}) {
			return bad
		}
		maxGroup := 127
		if a.DeadLetters {
			if a.Topic != "" {
				return bad
			}
			maxGroup = 123
		}
		if rocketValidName(a.Group, maxGroup) != nil || a.Topic != "" && rocketValidName(a.Topic, 128) != nil {
			return errors.New("请核对 RocketMQ 消费组与 Topic 名称")
		}
	case alertKafkaGroup:
		if a != (alertScope{Group: a.Group, Topic: a.Topic}) || strings.TrimSpace(a.Group) == "" || len(a.Group) > 249 || strings.IndexFunc(a.Group, unicode.IsControl) >= 0 {
			return errors.New("请填写有效的 Kafka 消费组")
		}
		if a.Topic != "" {
			return validKafkaTopic(a.Topic)
		}
	default:
		return bad
	}
	return nil
}

// One bounded collection per connection, only when scoped rules are enabled.
func collectAlertScopes(ctx context.Context, src *source, scopes []alertScope) map[alertScope]scopeReading {
	if ctx.Err() != nil || len(scopes) == 0 || src == nil {
		return nil
	}
	if collect := alertCatalog[src.Info.Kind].collect; collect != nil {
		return collect(ctx, src, scopes)
	}
	return nil
}

// Keep per-rule baselines private, so changing a rule cannot inherit a stall
// or a graph from its previous source. The caller holds alertService.mu.
func (r alertRule) scopedSample(run *alertRuntime, base liveSnapshot, reading scopeReading) liveSnapshot {
	s := liveSnapshot{At: base.At, Values: map[string]float64{}, Issues: map[string]string{}}
	// Keep the reason category only. Remote diagnostics never enter the rule.
	issue := "metrics"
	if base.Issues["connection"] != "" {
		issue = "connection"
	} else if base.Issues["timeout"] != "" {
		issue = "timeout"
	}
	value, ok := reading.Values[r.Metric]
	if r.Metric == "groupStalled" {
		value = 0 // Derived from comparable positions, never a broker-supplied flag.
		lag, valid := reading.Values["groupLag"]
		ok = issue != "connection" && valid && validAlertValue(lag) && reading.position != "" && reading.layout != ""
		if !ok {
			run.layout, run.position = "", ""
		} else {
			if lag > 0 {
				if run.Last == nil || s.At.Sub(*run.Last) > 2*alertPeriod || run.position == "" || run.layout != reading.layout {
					ok = false
					issue = "baseline"
				} else if run.position == reading.position {
					value = 1
				}
			}
			run.layout, run.position = reading.layout, reading.position
		}
	}
	var v *float64
	if ok && validAlertValue(value) && issue != "connection" {
		s.Values[r.Metric] = value
		v = &value
	} else {
		s.Issues[issue] = "missing"
	}
	// Immutable slices can safely be encoded by a concurrent GET /alerts.
	first := 0
	for first < len(run.Trend) && (len(run.Trend)-first >= 90 || s.At.Sub(run.Trend[first].At) > liveWindow) {
		first++
	}
	run.Trend = append(append([]scopePoint(nil), run.Trend[first:]...), scopePoint{s.At, v})
	return s
}
