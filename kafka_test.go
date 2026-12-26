package main

import (
	"crypto/tls"
	"encoding/base64"
	"strings"
	"testing"

	"errors"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKafkaTLSUsesAdvertisedBrokerName(t *testing.T) {
	opts, err := kafkaClientOpts(config{Host: "seed.example.invalid", Port: 9093, TLS: true})
	if err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cfg, _ := cl.OptValue(kgo.DialTLSConfig).(*tls.Config)
	if cfg == nil || cfg.ServerName != "" || cfg.InsecureSkipVerify || cfg.MinVersion < tls.VersionTLS12 {
		t.Fatal("Kafka 必须按实际连接的 Broker 校验证书并启用 TLS 1.2 或以上版本")
	}
}

func TestKafkaTokens(t *testing.T) {
	toks, err := kafkaTokens(`CREATE TOPIC "my topic" CONFIG "a=b=c\ d"`)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"CREATE", "TOPIC", "my topic", "CONFIG", "a=b=c d"}
	if len(toks) != len(want) {
		t.Fatalf("tokens=%q want=%q", toks, want)
	}
	for i := range want {
		if toks[i] != want[i] {
			t.Fatalf("token[%d]=%q want %q", i, toks[i], want[i])
		}
	}
	for _, bad := range []string{"MESSAGES t \"unterminated", "MESSAGES t \"open\\", "MESSAGES t\x00x"} {
		if _, err := kafkaTokens(bad); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
	if _, err := kafkaTokens(strings.Repeat("a", 8193)); err == nil {
		t.Error("oversized command accepted")
	}
}

func TestParseKafka(t *testing.T) {
	ok := []struct {
		in   string
		verb string
	}{
		{"HELP", "HELP"}, {"help", "HELP"},
		{"TOPICS", "TOPICS"},
		{"CLUSTER", "BROKERS"}, {"brokers", "BROKERS"},
		{"DESCRIBE orders", "DESCRIBE"}, {"DESCRIBE TOPIC orders", "DESCRIBE"},
		{"GROUPS", "GROUPS"}, {"LAG", "LAG"}, {"LAG my-group", "LAG"},
		{"CONFIGS TOPIC orders", "CONFIGS_TOPIC"}, {"CONFIGS BROKER 1", "CONFIGS_BROKER"},
		{"MESSAGES orders", "MESSAGES"},
		{"MESSAGES orders LIMIT 20 PARTITION 2 FROM earliest", "MESSAGES"},
		{"CREATE TOPIC orders", "CREATE"},
		{"CREATE TOPIC orders PARTITIONS 2 REPLICATION 3 CONFIG a=1 b=2", "CREATE"},
		{"DELETE TOPIC orders", "DELETE"},
		{"ALTER TOPIC orders PARTITIONS 4", "ALTER_PARTITIONS"},
		{"ALTER TOPIC orders CONFIG a=1 b=2", "ALTER_CONFIG"},
	}
	for _, tc := range ok {
		cmd, err := parseKafka(tc.in)
		if err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if cmd.verb != tc.verb {
			t.Errorf("%q verb=%q want %q", tc.in, cmd.verb, tc.verb)
		}
	}
	cmd, err := parseKafka("MESSAGES orders LIMIT 20 PARTITION 2 FROM earliest")
	if err != nil || cmd.limit != 20 || cmd.partition != 2 || !cmd.hasPart || cmd.from != "earliest" || cmd.topic != "orders" {
		t.Errorf("messages cmd=%+v err=%v", cmd, err)
	}
	cmd, err = parseKafka("CREATE TOPIC orders PARTITIONS 2 REPLICATION 3 CONFIG a=1 b=\"x y\"")
	if err != nil || cmd.partitions != 2 || cmd.replication != 3 || cmd.configs["a"] == nil || *cmd.configs["a"] != "1" || cmd.configs["b"] == nil || *cmd.configs["b"] != "x y" {
		t.Errorf("create cmd=%+v err=%v", cmd, err)
	}
	if cmd, _ := parseKafka("DELETE TOPIC orders"); !cmd.write {
		t.Error("DELETE not marked as write")
	}
	if cmd, _ := parseKafka("MESSAGES orders"); cmd.write {
		t.Error("MESSAGES marked as write")
	}
	bad := []string{
		"", "EXPLAIN orders", "TOPICS extra", "HELP extra",
		"DESCRIBE", "DESCRIBE a b", "DESCRIBE .", "DESCRIBE a/b", "DESCRIBE " + strings.Repeat("x", 250),
		"CONFIGS", "CONFIGS TABLE orders", "CONFIGS TOPIC .", "CONFIGS BROKER x", "CONFIGS BROKER -1",
		"MESSAGES", "MESSAGES .", "MESSAGES orders LIMIT 0", "MESSAGES orders LIMIT 101", "MESSAGES orders LIMIT x",
		"MESSAGES orders PARTITION -1", "MESSAGES orders FROM head", "MESSAGES orders LIMIT",
		"CREATE TABLE orders", "CREATE TOPIC __consumer_offsets", "CREATE TOPIC orders PARTITIONS 0",
		"CREATE TOPIC orders REPLICATION 0", "CREATE TOPIC orders CONFIG a=b bad", "CREATE TOPIC orders FOO 1",
		"DELETE orders", "ALTER TOPIC orders", "ALTER TOPIC orders CONFIG", "ALTER TOPIC orders PARTITIONS 0",
		"ALTER TOPIC orders OFFSET 1",
		"DELETE TOPIC __consumer_offsets", "ALTER TOPIC __consumer_offsets PARTITIONS 2",
		"ALTER TOPIC __consumer_offsets CONFIG cleanup.policy=compact",
	}
	for _, in := range bad {
		if _, err := parseKafka(in); err == nil {
			t.Errorf("expected error for %q", in)
		}
	}
}

func TestKafkaText(t *testing.T) {
	if got := kafkaText(nil); got != "" {
		t.Errorf("nil=%q", got)
	}
	if got := kafkaText([]byte("你好, kafka")); got != "你好, kafka" {
		t.Errorf("utf8=%q", got)
	}
	raw := []byte{0xff, 0xfe, 0x00, 0x01}
	got := kafkaText(raw)
	if got != "base64://4AAQ==" {
		t.Errorf("binary=%q", got)
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(got, "base64:"))
	if err != nil || string(decoded) != string(raw) {
		t.Errorf("binary decode=%v %v", decoded, err)
	}
	large := strings.Repeat("a", kafkaCellLimit+10)
	got = kafkaText([]byte(large))
	if !strings.HasPrefix(got, strings.Repeat("a", kafkaCellLimit)) || !strings.HasSuffix(got, "…（已截断，共 65546 字节）") {
		t.Errorf("large suffix=%q", got[len(got)-40:])
	}
	// Cut exactly through a multi-byte rune at the cell boundary.
	multi := strings.Repeat("a", kafkaCellLimit-1) + "中"
	got = kafkaText([]byte(multi))
	if !strings.HasPrefix(got, strings.Repeat("a", kafkaCellLimit-1)) || !strings.HasSuffix(got, "…（已截断，共 65538 字节）") {
		t.Errorf("multibyte boundary=%q", got[len(got)-40:])
	}
}

func TestKafkaAlertMetrics(t *testing.T) {
	names := []string{}
	for _, m := range alertMetrics("kafka") {
		names = append(names, m.Key)
	}
	want := []string{"unavailable", "latency", "brokers", "underReplicated", "offlinePartitions", "messages", "groupLag", "groupStalled"}
	if strings.Join(names, ",") != strings.Join(want, ",") {
		t.Fatalf("metrics=%v want %v", names, want)
	}
}

func TestKafkaIncompleteSamples(t *testing.T) {
	p := kadm.PartitionDetails{0: {Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1}}, 1: {Leader: -1, Err: errors.New("no leader")}}
	topics := kadm.TopicDetails{"test": {Partitions: p}, "internal": {IsInternal: true}}
	if counts, ok := kafkaSummary(topics); !ok || counts != (kafkaTotals{topics: 1, partitions: 2, underReplicated: 1, offline: 1}) {
		t.Fatal("lost offline partition")
	}
	ends := kadm.ListedOffsets{"test": {0: {Offset: 4}}}
	if _, ok := kafkaEndTotal(topics, ends); ok {
		t.Fatal("accepted partial offsets")
	}
	ends["test"][1] = kadm.ListedOffset{Offset: -1}
	if _, ok := kafkaEndTotal(topics, ends); ok {
		t.Fatal("accepted negative offset")
	}
	ends["test"][1] = kadm.ListedOffset{Offset: 0}
	if n, ok := kafkaEndTotal(topics, ends); !ok || n != 4 {
		t.Fatal("lost valid zero")
	}
	topics["missing"] = kadm.TopicDetail{Err: errors.New("metadata")}
	if _, ok := kafkaSummary(topics); ok {
		t.Fatal("accepted partial metadata")
	}
}
