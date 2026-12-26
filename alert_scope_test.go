package main

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

func TestAlertScopeValidation(t *testing.T) {
	for _, tc := range []struct {
		kind, key string
		target    alertScope
		ok        bool
	}{
		{"kafka", "groupLag", alertScope{}, false},
		{"kafka", "groupStalled", alertScope{Group: "x", Topic: "invalid name"}, false},
		{"kafka", "groupStalled", alertScope{Group: "x", Topic: "orders"}, true},
		{"rocketmq", "deadLetters", alertScope{Group: "workers", DeadLetters: true}, true},
		{"rocketmq", "deadLetters", alertScope{Group: "workers", DeadLetters: true, Topic: "in"}, false},
		{"rocketmq", "groupLag", alertScope{Group: "workers", Topic: "in"}, true},
		{"rabbitmq", "queueReady", alertScope{VHost: "/", Queue: "a / b"}, true},
		{"rabbitmq", "queueReady", alertScope{VHost: "..", Queue: "in"}, false},
		{"rabbitmq", "queueConsumers", alertScope{VHost: "/", Queue: ""}, false},
		{"mysql", "latency", alertScope{Group: "x"}, false},
	} {
		c := testAlertRule().alertConfig
		c.Metric, c.Scope, c.Threshold = tc.key, tc.target, 1
		if err := c.validate(tc.kind); (err == nil) != tc.ok {
			t.Fatalf("%s/%s validation: %v", tc.kind, tc.key, err)
		}
	}
}

func TestScopedKafkaThresholds(t *testing.T) {
	a := alertScope{Group: "private-group", Topic: "private-topic"}
	r := testAlertRule()
	r.Kind, r.Scope, r.Metric, r.Threshold = "kafka", a, "groupStalled", 1
	var run alertRuntime
	group := kadm.DescribedGroupLag{State: "Empty", Lag: kadm.GroupLag{a.Topic: {0: {Topic: a.Topic, Commit: kadm.Offset{At: 2}, End: kadm.ListedOffset{Offset: 12}, Lag: 10}}, "other": {0: {Topic: "other", Commit: kadm.Offset{At: 1}, End: kadm.ListedOffset{Offset: 6}, Lag: 5}}}}
	if got := kafkaGroupReading(group, "").Values["groupLag"]; got != 15 {
		t.Fatalf("aggregate = %v", got)
	}
	measured := kafkaGroupReading(group, a.Topic)
	if measured.Values["groupLag"] != 10 {
		t.Fatal("topic not isolated")
	}
	step := func(n int, v scopeReading, want string) {
		t.Helper()
		s := newLiveSnapshot()
		s.At = time.Unix(int64(100+n), 0)
		event := r.evaluate(&run, r.scopedSample(&run, s, v))
		if event == nil && want != "" || event != nil && event.Action != want {
			t.Fatalf("step %d: expected %q, got %+v", n, want, event)
		}
		if event != nil && (event.Scope != a || strings.Contains(event.message(), "private-")) {
			t.Fatal("scope audit or external notification privacy")
		}
	}
	step(0, measured, "")
	if run.Value != nil {
		t.Fatal("first sample claimed a stall or recovery")
	}
	step(10, measured, "")
	step(20, measured, "")
	step(30, measured, "firing")
	member := group.Lag[a.Topic][0]
	member.Err = errors.New("offset unavailable")
	group.Lag[a.Topic][0] = member
	step(40, kafkaGroupReading(group, a.Topic), "")
	step(50, measured, "")
	if run.Value != nil || run.Fired == nil {
		t.Fatal("unavailable sample cleared incident")
	}
	member.Err = nil
	member.Commit.At++
	member.Lag--
	group.Lag[a.Topic][0] = member
	step(60, kafkaGroupReading(group, a.Topic), "recovered")
	if len(run.Trend) != 7 || run.Trend[4].Value != nil || run.Fired != nil {
		t.Fatal("trend gaps lost")
	}
	for n := 70; n < 1200; n += 10 {
		step(n, scopeReading{}, "")
	}
	if len(run.Trend) != 90 {
		t.Fatal("trend not bounded")
	}
}

func TestScopedAlertsRoundTrip(t *testing.T) {
	src := &source{Info: info{ID: "k", Name: "kafka-local", Kind: "kafka"}}
	h := &hub{sources: []*source{src}}
	file := t.TempDir() + "/rules.json"
	s, err := newAlertService(h, file)
	if err != nil {
		t.Fatal(err)
	}
	// No scheduler or external client needed to drive samples deterministically.
	s.stop()
	config := testAlertRule().alertConfig
	config.Metric, config.Notify = "groupLag", false
	targets := []string{}
	for i := 0; i <= maxAlertTargets; i++ {
		config.Scope = alertScope{Group: "workers", Topic: strings.Repeat("t", i+1)}
		_, err := s.update("", "create", alertInput{alertConfig: config, Source: "k"}, 0)
		if (err == nil) != (i < maxAlertTargets) {
			t.Fatalf("target limit: %d %v", i, err)
		}
		if err == nil {
			targets = append(targets, config.Scope.Topic)
		}
	}
	config.Scope.Topic = targets[0]
	if _, err := s.update("", "create", alertInput{alertConfig: config, Source: "k"}, 0); err != nil {
		t.Fatal("same target should be shared")
	}
	other, err := newAlertService(h, file)
	if err != nil {
		t.Fatal(err)
	}
	other.stop()
	if len(other.runs) != 0 || other.book.Rules[0].Scope != config.Scope {
		t.Fatal("restart restored wrong scope or activated rule")
	}
	old, _ := json.Marshal(testAlertRule())
	if strings.Contains(string(old), "scope") {
		t.Fatal("legacy format changed")
	}
}
