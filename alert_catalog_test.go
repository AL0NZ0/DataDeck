package main

import (
	"encoding/json"
	"math"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestAlertCatalog(t *testing.T) {
	// Keys identify persisted rules. The form also relies on stable ordering.
	keys := map[string]string{
		"sqlite":        "unavailable latency connections usage active qps avgMs failed completed",
		"postgres":      "unavailable latency connections usage waiting cacheHit active slowActive tps",
		"mysql":         "unavailable latency connections usage waiting cacheHit active qps tps slowRate",
		"redis":         "unavailable latency connections usage blocked memory cacheHit qps slowTotal",
		"clickhouse":    "unavailable latency connections usage active slowActive qps memory parts mutations",
		"doris":         "unavailable latency connections usage active slowActive",
		"elasticsearch": "unavailable latency clusterStatus nodes unassignedShards jvmHeapUsedPercent diskUsedPercent nodeDiskUsedPercent nodeJvmHeapUsedPercent",
		"kafka":         "unavailable latency brokers underReplicated offlinePartitions messages groupLag groupStalled",
		"mongodb":       "unavailable latency connections active slowActive replicationLag",
		"rabbitmq":      "unavailable latency connections queues messagesReady messagesUnacknowledged alarms queueReady queueUnacked queueConsumers queueDeadLetters",
		"rocketmq":      "unavailable latency brokers topics consumerGroups backlog groupLag deadLetters",
	}
	targets := map[alertTarget]alertScope{
		alertESNode:      {Node: "private-node"},
		alertRabbitQueue: {VHost: "/", Queue: "private-queue"},
		alertKafkaGroup:  {Group: "private-group", Topic: "private-topic"},
		alertRocketGroup: {Group: "private-group", Topic: "private-topic"},
		alertRocketDLQ:   {Group: "private-group", DeadLetters: true},
	}
	kinds := engineKinds()
	if len(kinds) != len(alertCatalog) || len(kinds) != len(keys) || alertMetrics("unknown") != nil {
		t.Fatal("engine coverage differs between capabilities and alert catalog")
	}
	for _, kind := range kinds {
		t.Run(kind, func(t *testing.T) {
			metrics := alertMetrics(kind)
			want := strings.Fields(keys[kind])
			if len(metrics) == 0 || len(metrics) != len(want) {
				t.Fatal("missing or unexpected metrics")
			}
			scoped := false
			seen := map[string]bool{}
			for i, m := range metrics {
				d, ok := lookupAlertMetric(kind, m.Key)
				if !ok || d.alertMetric != m || m.Key != want[i] || seen[m.Key] || m.Label == "" {
					t.Fatalf("invalid registration at %d for %q", i, m.Key)
				}
				seen[m.Key] = true
				for _, issue := range d.issues {
					if alertIssueHints[issue] == "" {
						t.Fatalf("missing safe hint for %q", issue)
					}
				}
				c := alertConfig{Name: "private-rule", Metric: m.Key, Scope: targets[d.target], Op: m.Op, Threshold: m.Threshold, Severity: "critical"}
				if err := c.validate(kind); err != nil {
					t.Fatalf("%s default: %v", m.Key, err)
				}
				if d.target != alertInstance {
					scoped = true
					if c.Scope.empty() || alertTargetHints[d.target] == "" {
						t.Fatalf("missing target or hint for %s", m.Key)
					}
				}
				wrong := c
				wrong.Scope = alertScope{}
				if c.Scope.empty() {
					wrong.Scope = targets[alertESNode]
				}
				if wrong.validate(kind) == nil {
					t.Fatalf("accepted mismatched target for %s", m.Key)
				}
				c.Threshold++
				if fixed := m.Key == "unavailable" || m.Key == "groupStalled"; fixed != (c.validate(kind) != nil) {
					t.Fatalf("condition mutability changed for %s", m.Key)
				}
				e := alertEvent{
					Action: "firing", RuleID: strings.Repeat("A", 26), Kind: kind, Metric: m.Key,
					Op: m.Op, Value: &m.Threshold, Severity: c.Severity, Name: c.Name,
					SourceName: "private-source", Scope: c.Scope, Error: "private-error",
				}
				if msg := e.message(); !strings.Contains(msg, m.Label) || strings.Contains(msg, "private-") {
					t.Fatalf("unsafe or incomplete notification for %s", m.Key)
				}
			}
			if scoped != (alertCatalog[kind].collect != nil) {
				t.Fatal("scope collector does not match metrics")
			}
			metrics[0].Key = "changed"
			if alertMetrics(kind)[0].Key != want[0] {
				t.Fatal("catalog mutated through caller slice")
			}
		})
	}
}

func TestAlertCatalogMissing(t *testing.T) {
	const raw = "private-driver-diagnostic"
	for _, tc := range []struct{ kind, metric, issues, want string }{
		{"mysql", "tps", "", "连续两次"},
		{"mysql", "tps", "metrics", "权限"},
		{"kafka", "messages", "", "连续两次"},
		{"kafka", "messages", "metadata", "元数据"},
		{"kafka", "messages", "offsets metadata", "末端偏移"},
		{"kafka", "messages", "timeout offsets", "超时"},
		{"kafka", "messages", "connection timeout offsets", "连接探测"},
		{"elasticsearch", "diskUsedPercent", "stats", "monitor"},
		{"mongodb", "replicationLag", "replication", "副本集"},
		{"mongodb", "slowActive", "operations metrics", "currentOp"},
		{"rabbitmq", "messagesReady", "messagesReady queues", "队列"},
		{"rocketmq", "consumerGroups", "cluster", "Broker"},
		{"redis", "memory", "memory", "权限"},
	} {
		r := testAlertRule()
		r.Kind, r.Metric = tc.kind, tc.metric
		s := newLiveSnapshot()
		for _, key := range strings.Fields(tc.issues) {
			s.Issues[key] = raw
		}
		run := alertRuntime{Fired: &s.At, Since: &s.At}
		if e := r.evaluate(&run, s); e != nil || run.Value != nil || run.Fired == nil || strings.Contains(run.Missing, raw) || !strings.Contains(run.Missing, tc.want) {
			t.Fatalf("%s/%s missing reason or firing state invalid", tc.kind, tc.metric)
		}
	}
}

func TestAlertCatalogInvalidValues(t *testing.T) {
	r := testAlertRule()
	for _, v := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		s := newLiveSnapshot()
		s.Values[r.Metric] = v
		run := alertRuntime{Fired: &s.At, Since: &s.At}
		if e := r.evaluate(&run, s); e != nil || run.Value != nil || run.Fired == nil || run.Missing == "" {
			t.Fatal("invalid measurement changed incident state")
		}
	}
}

func TestAlertCatalogScopedGaps(t *testing.T) {
	r := testAlertRule()
	r.Kind, r.Metric, r.Scope = "kafka", "groupStalled", alertScope{Group: "workers"}
	r.Threshold, r.ForSeconds = 1, 0
	run := alertRuntime{}
	s := newLiveSnapshot()
	const raw = "private-collector-message"
	step := func(lag float64, want string) {
		t.Helper()
		s.At = s.At.Add(alertPeriod)
		reading := scopeReading{Values: map[string]float64{"groupLag": lag}, layout: "layout", position: "position", Issue: raw}
		sample := r.scopedSample(&run, s, reading)
		if e := r.evaluate(&run, sample); e != nil || run.Value != nil || !strings.Contains(run.Missing, want) || strings.Contains(run.Missing, raw) {
			t.Fatal("bad stall baseline or unredacted missing reason")
		}
		for _, v := range sample.Issues {
			if strings.Contains(v, raw) {
				t.Fatal("raw scope issue reached the evaluator")
			}
		}
	}
	step(2, "连续两次")
	step(math.NaN(), "消费位点")
	step(2, "连续两次")
	s.Issues["connection"] = raw
	step(2, "连接探测")
	delete(s.Issues, "connection")
	step(2, "连续两次")
}

func TestAlertCatalogLegacyState(t *testing.T) {
	// Legacy files predate scope and resumeProfile.
	const legacy = `{
		"rules":[{"id":"AAAAAAAAAAAAAAAAAAAAAAAAAA","name":"legacy","identity":"private-identity","kind":"postgres","metric":"tps","op":"<","threshold":7,"severity":"warning","forSeconds":20,"repeatMinutes":5,"notify":true,"recovery":true,"mutedUntil":"2020-01-01T00:00:00Z"}],
		"events":[{"ruleId":"AAAAAAAAAAAAAAAAAAAAAAAAAA","metric":"tps","kind":"postgres","action":"firing","delivery":"pending","value":0}]
	}`
	path := filepath.Join(t.TempDir(), "alerts.json")
	if err := os.WriteFile(path, []byte(legacy), 0600); err != nil {
		t.Fatal(err)
	}
	s, err := newAlertService(&hub{}, path)
	if err != nil {
		t.Fatal(err)
	}
	s.stop()
	if len(s.runs) != 0 || len(s.book.Rules) != 1 || len(s.book.Events) != 1 || s.book.Events[0].Delivery != "interrupted" {
		t.Fatal("old state was lost, reactivated or queued for delivery")
	}
	r := s.book.Rules[0]
	if !r.Scope.empty() || r.MutedUntil == nil || r.MutedUntil.Year() != 2020 || r.ForSeconds != 20 || !r.Recovery || r.Threshold != 7 || r.Op != "<" {
		t.Fatal("old rule fields changed")
	}
	rec := httptest.NewRecorder()
	s.list(rec, nil)
	var body struct{ Metrics map[string][]alertMetric }
	if json.Unmarshal(rec.Body.Bytes(), &body) != nil || strings.Contains(rec.Body.String(), "private-identity") {
		t.Fatal("alert response malformed or connection identity leaked")
	}
	for _, kind := range engineKinds() {
		if !slices.Equal(body.Metrics[kind], alertMetrics(kind)) {
			t.Fatalf("API and catalog differ for %s", kind)
		}
	}
}
