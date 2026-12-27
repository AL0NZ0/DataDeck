package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

type kafkaTestAdmin struct {
	kafkaTopicAdmin
	reads, writes int
	before, after kadm.TopicDetails
	readErr       error
	configs       kadm.ResourceConfigs
	update        kadm.CreatePartitionsResponses
	writeErr      error
}

func (a *kafkaTestAdmin) ListTopics(_ context.Context, _ ...string) (kadm.TopicDetails, error) {
	a.reads++
	if a.before != nil && a.reads <= 2 {
		return a.before, nil
	}
	return a.after, a.readErr
}

func (a *kafkaTestAdmin) UpdatePartitions(context.Context, int, ...string) (kadm.CreatePartitionsResponses, error) {
	a.writes++
	return a.update, a.writeErr
}

func (a *kafkaTestAdmin) DescribeTopicConfigs(context.Context, ...string) (kadm.ResourceConfigs, error) {
	return a.configs, nil
}

func kafkaTestTopic(n int) kadm.TopicDetails {
	d := kadm.TopicDetail{Topic: "orders", ID: kadm.TopicID{1}, Partitions: kadm.PartitionDetails{}}
	for i := range int32(n) {
		d.Partitions[i] = kadm.PartitionDetail{Topic: d.Topic, Partition: i, Leader: 1, Replicas: []int32{1, 2}}
	}
	return kadm.TopicDetails{d.Topic: d}
}

func kafkaTestTicket(t *testing.T, a kafkaTopicReader, cmd kafkaCommand) challenge {
	t.Helper()
	snapshot, err := kafkaPreviewTopic(t.Context(), a, cmd)
	if err != nil {
		t.Fatal(err)
	}
	return challenge{kafka: snapshot, expires: time.Now().Add(time.Minute)}
}

func TestKafkaVerifyOnlyRetriesReads(t *testing.T) {
	cmd, _ := parseKafka("ALTER TOPIC orders PARTITIONS 2")
	newAdmin := func() *kafkaTestAdmin {
		return &kafkaTestAdmin{before: kafkaTestTopic(1), after: kafkaTestTopic(2),
			update: kadm.CreatePartitionsResponses{"orders": {Topic: "orders"}}}
	}
	ticket := kafkaTestTicket(t, newAdmin(), cmd)
	a := newAdmin()
	if _, err := kafkaChangeTopic(t.Context(), a, cmd, ticket); err != nil || a.writes != 1 || a.reads != 3 {
		t.Fatalf("stale result: %d writes, %d reads: %v", a.writes, a.reads, err)
	}
	for _, tc := range []struct {
		name    string
		prepare func(*kafkaTestAdmin)
	}{
		{"missing ack", func(a *kafkaTestAdmin) { a.update = nil }},
		{"other ack", func(a *kafkaTestAdmin) { a.update["orders"] = kadm.CreatePartitionsResponse{Topic: "other"} }},
		{"lost connection", func(a *kafkaTestAdmin) { a.writeErr = errors.New("sensitive text") }},
		{"broker timeout", func(a *kafkaTestAdmin) {
			a.update["orders"] = kadm.CreatePartitionsResponse{Topic: "orders", Err: kerr.RequestTimedOut, ErrMessage: "sensitive text"}
		}},
		{"metadata lag", func(a *kafkaTestAdmin) { a.after = a.before }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAdmin()
			tc.prepare(a)
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			if msg, err := kafkaChangeTopic(ctx, a, cmd, ticket); msg != "" || !errors.Is(err, errKafkaUnconfirmed) || a.writes != 1 || strings.Contains(err.Error(), "sensitive") {
				t.Fatalf("unconfirmed response: %d writes: %v", a.writes, err)
			}
		})
	}
	a = newAdmin()
	a.before = nil
	if _, err := kafkaChangeTopic(t.Context(), a, cmd, ticket); err == nil || a.writes != 0 {
		t.Fatal("unchanged partition count caused a write")
	}
}

func TestKafkaVerifyDeleteRequiresExplicitAbsence(t *testing.T) {
	cmd, _ := parseKafka("DELETE TOPIC orders")
	a := &kafkaTestAdmin{after: kadm.TopicDetails{}}
	for _, tc := range []struct {
		status    error
		transport error
		want      bool
	}{
		{nil, nil, false},
		{kerr.TopicAuthorizationFailed, nil, false},
		{kerr.UnknownTopicOrPartition, context.DeadlineExceeded, false},
		{kerr.UnknownTopicOrPartition, nil, true},
	} {
		a.after["orders"] = kadm.TopicDetail{Topic: "orders", Err: tc.status}
		a.readErr = tc.transport
		if kafkaTopicMatches(t.Context(), a, cmd, kadm.TopicID{1}) != tc.want {
			t.Fatal("incorrect delete result")
		}
	}
	delete(a.after, "orders")
	if kafkaTopicMatches(t.Context(), a, cmd, kadm.TopicID{1}) {
		t.Fatal("missing reply was interpreted as delete")
	}
}

func TestKafkaVerifyReadbackContent(t *testing.T) {
	cmd, _ := parseKafka("CREATE TOPIC orders REPLICATION 2 PARTITIONS 2 CONFIG retention.ms=60000")
	key := "retention.ms"
	val := "60000"
	good := kadm.Config{Key: key, Value: &val, Source: 1} // DYNAMIC_TOPIC_CONFIG
	a := &kafkaTestAdmin{after: kafkaTestTopic(2), configs: kadm.ResourceConfigs{{Name: "orders", Configs: []kadm.Config{good}}}}
	matches := func() bool { return kafkaTopicMatches(t.Context(), a, cmd, kadm.TopicID{1}) }
	if !matches() || kafkaTopicMatches(t.Context(), a, cmd, kadm.TopicID{2}) {
		t.Fatal("expected matching topic IDs only")
	}
	for _, p := range []kadm.PartitionDetail{
		{Partition: 1, Leader: 1, Replicas: []int32{1}},
		{Partition: 1, Leader: -1, Replicas: []int32{1, 2}},
		{Partition: 1, Leader: 1, Replicas: []int32{1, 2}, Err: kerr.LeaderNotAvailable},
	} {
		a.after["orders"].Partitions[1] = p
		if matches() {
			t.Fatal("incomplete replica or leader metadata passed")
		}
	}
	a.after = kafkaTestTopic(2)
	bad := "60001"
	for _, cfgs := range [][]kadm.Config{
		nil, {good, good}, {{Key: key, Value: &bad, Source: 1}}, {{Key: key, Source: 1}},
		{{Key: key, Value: &val, Source: 5}}, {{Key: key, Value: &val, Source: 1, Sensitive: true}},
	} {
		a.configs[0].Configs = cfgs
		if matches() {
			t.Fatal("ambiguous configuration accepted")
		}
	}
	for _, key := range []string{"sasl.jaas.config", "access-key", "api.key", "ssl.keystore.password"} {
		if !kafkaSecretConfig(kadm.Config{Key: key}) {
			t.Fatal("sensitive key accepted")
		}
	}
}
