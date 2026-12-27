package main

import (
	"context"
	"errors"
	"math"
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

func (a alertScope) validate(kind, metric string) error {
	bad := errors.New("告警对象与指标不匹配，请核对连接和监控对象")
	switch kind {
	case "elasticsearch":
		if metric == "nodeDiskUsedPercent" || metric == "nodeJvmHeapUsedPercent" {
			if a != (alertScope{Node: a.Node}) || strings.TrimSpace(a.Node) == "" || len(a.Node) > 255 || strings.IndexFunc(a.Node, unicode.IsControl) >= 0 {
				return errors.New("请填写准确的节点名称或 ID")
			}
			return nil
		}
	case "rabbitmq":
		switch metric {
		case "queueReady", "queueUnacked", "queueConsumers", "queueDeadLetters":
			if a != (alertScope{VHost: a.VHost, Queue: a.Queue}) {
				return bad
			}
			_, err := rabbitQueuePath(a.VHost, a.Queue)
			return err
		}
	case "rocketmq":
		if metric == "groupLag" || metric == "deadLetters" {
			if a != (alertScope{Group: a.Group, Topic: a.Topic, DeadLetters: metric == "deadLetters"}) {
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
			return nil
		}
	case "kafka":
		switch metric {
		case "groupLag", "groupStalled":
			if a != (alertScope{Group: a.Group, Topic: a.Topic}) || strings.TrimSpace(a.Group) == "" || len(a.Group) > 249 || strings.IndexFunc(a.Group, unicode.IsControl) >= 0 {
				return errors.New("请填写有效的 Kafka 消费组")
			}
			if a.Topic != "" {
				return validKafkaTopic(a.Topic)
			}
			return nil
		}
	}
	if !a.empty() {
		return bad
	}
	return nil
}

// One bounded collection per connection, only when scoped rules are enabled.
func collectAlertScopes(ctx context.Context, src *source, scopes []alertScope) map[alertScope]scopeReading {
	if ctx.Err() != nil || len(scopes) == 0 {
		return nil
	}
	switch src.Info.Kind {
	case "elasticsearch":
		return esScopeSamples(ctx, src, scopes)
	case "rabbitmq":
		return rabbitScopeSamples(ctx, src, scopes)
	case "rocketmq":
		return rocketScopeSamples(ctx, src, scopes)
	case "kafka":
		return kafkaScopeSamples(ctx, src, scopes)
	}
	return nil
}

// Keep per-rule baselines private, so changing a rule cannot inherit a stall
// or a graph from its previous source. The caller holds alertService.mu.
func (r alertRule) scopedSample(run *alertRuntime, base liveSnapshot, reading scopeReading) liveSnapshot {
	s := liveSnapshot{At: base.At, Values: map[string]float64{}, Issues: map[string]string{}}
	reason := reading.Issue
	if reason == "" {
		reason = "没有取得完整的对象统计，请检查对象、权限或超时"
	}
	if base.Issues["connection"] != "" {
		reason = base.Issues["connection"]
	}
	value, ok := reading.Values[r.Metric]
	if r.Metric == "groupStalled" {
		lag, valid := reading.Values["groupLag"]
		ok = valid && lag >= 0 && reading.position != "" && reading.layout != "" && !math.IsNaN(lag) && !math.IsInf(lag, 0)
		if ok && lag > 0 {
			if run.Last == nil || s.At.Sub(*run.Last) > 2*alertPeriod || run.position == "" || run.layout != reading.layout {
				ok = false
				reason = "检测消费停滞需要连续两次相同分区的有效位点"
			} else if run.position == reading.position {
				value = 1
			}
		}
		run.layout, run.position = reading.layout, reading.position
	}
	var v *float64
	if ok && value >= 0 && !math.IsNaN(value) && !math.IsInf(value, 0) && base.Issues["connection"] == "" {
		s.Values[r.Metric] = value
		v = &value
	} else {
		s.Issues["metrics"] = reason
	}
	// Immutable slices can safely be encoded by a concurrent GET /alerts.
	first := 0
	for first < len(run.Trend) && (len(run.Trend)-first >= 90 || s.At.Sub(run.Trend[first].At) > liveWindow) {
		first++
	}
	run.Trend = append(append([]scopePoint(nil), run.Trend[first:]...), scopePoint{s.At, v})
	return s
}

func alertIssueKey(kind, metric string) string {
	switch kind {
	case "kafka":
		if metric == "messages" {
			return "offsets"
		}
		return "metadata"
	case "rabbitmq":
		if metric == "messagesReady" || metric == "messagesUnacknowledged" {
			return "queues"
		}
	case "elasticsearch":
		if metric == "diskUsedPercent" || metric == "jvmHeapUsedPercent" {
			return "stats"
		}
	}
	return ""
}
