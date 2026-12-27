package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestKafkaTargetDrift(t *testing.T) {
	cmd, _ := parseKafka("ALTER TOPIC orders PARTITIONS 5")
	a := &kafkaTestAdmin{after: kafkaTestTopic(2)}
	ticket := kafkaTestTicket(t, a, cmd)
	for _, tc := range []struct {
		name   string
		modify func(*kadm.TopicDetail)
	}{
		{"same name, another ID", func(d *kadm.TopicDetail) { d.ID = kadm.TopicID{2} }},
		{"ID-less broker", func(d *kadm.TopicDetail) { d.ID = kadm.TopicID{} }},
		{"internal", func(d *kadm.TopicDetail) { d.IsInternal = true }},
		{"authorization", func(d *kadm.TopicDetail) { d.Err = kerr.TopicAuthorizationFailed }},
		{"new partition", func(d *kadm.TopicDetail) { d.Partitions = kafkaTestTopic(3)["orders"].Partitions }},
		{"missing partition", func(d *kadm.TopicDetail) { delete(d.Partitions, 0) }},
		{"assignment", func(d *kadm.TopicDetail) { d.Partitions[0].Replicas[1] = 3 }},
		{"duplicate replica", func(d *kadm.TopicDetail) { d.Partitions[0].Replicas[1] = 1 }},
		{"partition error", func(d *kadm.TopicDetail) { p := d.Partitions[0]; p.Err = kerr.LeaderNotAvailable; d.Partitions[0] = p }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := kafkaTestTopic(2)["orders"]
			tc.modify(&d)
			a.after["orders"] = d
			_, err := kafkaChangeTopic(t.Context(), a, cmd, ticket)
			if err == nil || a.writes != 0 {
				t.Fatal("stale or incomplete target allowed")
			}
			if tc.name == "ID-less broker" && !errors.Is(err, errKafkaID) {
				t.Fatal("missing ID explanation")
			}
		})
	}
	a.after = kafkaTestTopic(2)
	p := a.after["orders"].Partitions[0]
	p.Leader, p.ISR = 2, []int32{2}
	a.after["orders"].Partitions[0] = p
	if got := kafkaTestTicket(t, a, cmd); got.kafka != ticket.kafka {
		t.Fatal("leader change altered structural fingerprint")
	}
	ticket.expires = time.Now().Add(-time.Second)
	if _, err := kafkaChangeTopic(t.Context(), a, cmd, ticket); err == nil || a.writes != 0 {
		t.Fatal("expired ticket accepted after read")
	}
}

func TestKafkaPreviewBindsOnlyAffectedConfiguration(t *testing.T) {
	cmd, _ := parseKafka("ALTER TOPIC orders CONFIG retention.ms=9000 min.insync.replicas=2")
	retention := kadm.Config{Key: "retention.ms", Value: new("8000"), Source: kmsg.ConfigSourceDynamicTopicConfig}
	replicas := kadm.Config{Key: "min.insync.replicas", Value: new("1"), Source: kmsg.ConfigSourceDefaultConfig}
	a := &kafkaTestAdmin{after: kafkaTestTopic(1), configs: kadm.ResourceConfigs{{Name: "orders", Configs: []kadm.Config{retention, replicas}}}}
	ticket := kafkaTestTicket(t, a, cmd)
	encoded, err := json.Marshal(ticket.kafka)
	if err != nil || strings.Contains(string(encoded), "8000") || strings.Contains(string(encoded), "digest") {
		t.Fatal("preview retained configuration data")
	}
	a.configs[0].Configs = []kadm.Config{replicas, {Key: "cleanup.policy", Value: new("compact")}, retention}
	if got := kafkaTestTicket(t, a, cmd); got.kafka != ticket.kafka {
		t.Fatal("unrelated or reordered property changed the target")
	}
	for _, tc := range []struct {
		name    string
		configs []kadm.Config
	}{
		{"missing", []kadm.Config{retention}},
		{"duplicate", []kadm.Config{replicas, retention, retention}},
		{"different value", []kadm.Config{replicas, {Key: retention.Key, Value: new("5000"), Source: retention.Source}}},
		{"different source", []kadm.Config{replicas, {Key: retention.Key, Value: retention.Value, Source: kmsg.ConfigSourceDefaultConfig}}},
		{"redacted", []kadm.Config{replicas, {Key: retention.Key, Value: retention.Value, Source: retention.Source, Sensitive: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a.configs[0].Configs = tc.configs
			if _, err := kafkaChangeTopic(t.Context(), a, cmd, ticket); err == nil || strings.Contains(err.Error(), "8000") {
				t.Fatal("stale configuration accepted or disclosed")
			}
		})
	}
}

func TestKafkaCreateBindsExplicitAbsence(t *testing.T) {
	cmd, _ := parseKafka("CREATE TOPIC orders")
	a := &kafkaTestAdmin{after: kadm.TopicDetails{"orders": {Topic: "orders", Err: kerr.UnknownTopicOrPartition}}}
	ticket := kafkaTestTicket(t, a, cmd)
	for _, topics := range []kadm.TopicDetails{
		nil, kafkaTestTopic(1), {"orders": {Topic: "orders", Err: kerr.TopicAuthorizationFailed}},
		{"orders": {Topic: "orders", ID: kadm.TopicID{1}, Err: kerr.UnknownTopicOrPartition}},
	} {
		a.after = topics
		if _, err := kafkaChangeTopic(t.Context(), a, cmd, ticket); err == nil {
			t.Fatal("ambiguous or existing topic passed create")
		}
	}
}

type kafkaDeleteRequest struct {
	t     *testing.T
	id    kadm.TopicID
	calls int
	res   *kmsg.DeleteTopicsResponse
}

func (r *kafkaDeleteRequest) Request(_ context.Context, request kmsg.Request) (kmsg.Response, error) {
	r.calls++
	req, ok := request.(*kmsg.DeleteTopicsRequest)
	if !ok || len(req.TopicNames) != 0 || len(req.Topics) != 1 || req.Topics[0].Topic != nil || req.Topics[0].TopicID != r.id {
		r.t.Fatal("delete was not restricted to the intended ID")
	}
	return r.res, nil
}

func TestKafkaDeleteByID(t *testing.T) {
	id := kadm.TopicID{1}
	rpc := &kafkaDeleteRequest{t: t, id: id, res: &kmsg.DeleteTopicsResponse{Version: 6, Topics: []kmsg.DeleteTopicsResponseTopic{{TopicID: id}}}}
	admin := kafkaIDAdmin{raw: rpc}
	if err := admin.deleteTopicID(t.Context(), "orders", kadm.TopicID{}); !errors.Is(err, errKafkaID) || rpc.calls != 0 {
		t.Fatal("missing ID sent to broker")
	}
	if err := admin.deleteTopicID(t.Context(), "orders", id); err != nil || rpc.calls != 1 {
		t.Fatal("valid by-ID ack rejected")
	}
	for _, res := range []*kmsg.DeleteTopicsResponse{
		nil, {Version: 5}, {Version: 6, Topics: []kmsg.DeleteTopicsResponseTopic{{TopicID: kadm.TopicID{2}}}},
		{Version: 6, Topics: []kmsg.DeleteTopicsResponseTopic{{TopicID: id, Topic: new("other")}}},
		{Version: 6, Topics: []kmsg.DeleteTopicsResponseTopic{{TopicID: id, ErrorCode: kerr.UnknownTopicID.Code}}},
		{Version: 6, Topics: []kmsg.DeleteTopicsResponseTopic{{TopicID: id, ErrorCode: kerr.UnsupportedVersion.Code}}},
	} {
		rpc.res = res
		rpc.calls = 0
		if err := admin.deleteTopicID(t.Context(), "orders", id); err == nil || rpc.calls != 1 {
			t.Fatal("unexpected delete ack accepted or replayed")
		}
	}
}
