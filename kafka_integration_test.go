package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Kafka integration tests run against a real broker and create/delete their
// own topics. Enable with DATADECK_TEST_KAFKA=1; the broker defaults to
// 127.0.0.1:19092 and can be overridden with DATADECK_TEST_KAFKA_BROKER.
func kafkaTestAddr(t *testing.T) (string, int) {
	t.Helper()
	v := os.Getenv("DATADECK_TEST_KAFKA_BROKER")
	if v == "" {
		v = "127.0.0.1:19092"
	}
	host, p, err := net.SplitHostPort(v)
	if err != nil {
		t.Fatalf("DATADECK_TEST_KAFKA_BROKER=%q: %v", v, err)
	}
	port, err := strconv.Atoi(p)
	if err != nil {
		t.Fatalf("DATADECK_TEST_KAFKA_BROKER=%q: %v", v, err)
	}
	return host, port
}

func kafkaTestConfig(t *testing.T, writable bool) config {
	host, port := kafkaTestAddr(t)
	return config{Kind: "kafka", Name: "kafka-test", Host: host, Port: port, SASL: "none", Writable: writable}
}

func TestKafkaIntegration(t *testing.T) {
	if os.Getenv("DATADECK_TEST_KAFKA") != "1" {
		t.Skip("set DATADECK_TEST_KAFKA=1 with a reachable Kafka broker to run")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	suffix := strings.ToLower(strings.ReplaceAll(rand.Text(), "_", ""))[:8]
	topic := "dd-test-" + suffix
	binTopic := "dd-test-bin-" + suffix

	ro, err := openSource(ctx, kafkaTestConfig(t, false))
	if err != nil {
		t.Fatalf("open read-only: %v", err)
	}
	defer ro.close()
	rw, err := openSource(ctx, kafkaTestConfig(t, true))
	if err != nil {
		t.Fatalf("open writable: %v", err)
	}
	defer rw.close()
	if ro.Info.Kind != "kafka" || ro.Info.Writable || rw.Info.Database != "" || ro.Info.SASL != "none" {
		t.Fatalf("info ro=%+v rw=%+v", ro.Info, rw.Info)
	}

	baseOpts, err := kafkaClientOpts(kafkaTestConfig(t, false))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := kgo.NewClient(append(append([]kgo.Opt{}, baseOpts...), kgo.ClientID("dd-test-admin"), kgo.RecordPartitioner(kgo.ManualPartitioner()))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)
	adm := kadm.NewClient(raw)
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = adm.DeleteTopics(c, topic, binTopic)
	})

	run := func(src *source, text string) result {
		t.Helper()
		res, err := src.run(ctx, query{Text: text, Source: src.Info.ID, Limit: 500, Timeout: 15})
		if err != nil {
			t.Fatalf("%q: %v", text, err)
		}
		return res
	}
	write := func(text string) result {
		t.Helper()
		first, err := rw.run(ctx, query{Text: text, Source: rw.Info.ID, Limit: 500, Timeout: 15})
		if err != nil {
			t.Fatalf("%q request: %v", text, err)
		}
		if first.Token == "" || len(first.Rows) != 0 || first.KafkaTopic == nil {
			t.Fatal("mutation preview missing target or token")
		}
		if !strings.HasPrefix(text, "CREATE ") && (first.KafkaTopic.ID == (kadm.TopicID{}) || first.KafkaTopic.Partitions < 1) {
			t.Fatal("mutation preview did not include the existing topic ID and partition count")
		}
		res, err := rw.run(ctx, query{Text: text, Source: rw.Info.ID, Token: first.Token, Confirm: rw.Info.Name, Limit: 500, Timeout: 15})
		if err != nil {
			t.Fatalf("%q confirm: %v", text, err)
		}
		if len(res.Rows) != 1 || len(res.Rows[0]) != 1 || !strings.HasSuffix(fmt.Sprint(res.Rows[0][0]), "，回读已确认") {
			t.Fatal("confirmed mutation did not report verified readback")
		}
		if _, err := rw.run(ctx, query{Text: text, Source: rw.Info.ID, Token: first.Token, Confirm: rw.Info.Name}); err == nil || !strings.Contains(err.Error(), "确认信息") {
			t.Error("successful mutation token was reusable")
		}
		return res
	}
	cell := func(res result, row, col int) string {
		t.Helper()
		if row >= len(res.Rows) || col >= len(res.Rows[row]) {
			t.Fatalf("missing cell [%d,%d] in %+v", row, col, res.Rows)
		}
		return fmt.Sprint(res.Rows[row][col])
	}
	findCol := func(res result, name string) int {
		t.Helper()
		for i, c := range res.Columns {
			if c.Name == name {
				return i
			}
		}
		t.Fatalf("column %s missing in %+v", name, res.Columns)
		return -1
	}

	// Read-only commands and basic cluster metadata.
	if res := run(ro, "HELP"); len(res.Rows) < 10 {
		t.Errorf("HELP rows=%d", len(res.Rows))
	}
	for _, q := range []string{"BROKERS", "CLUSTER", "TOPICS", "GROUPS", "LAG"} {
		_ = run(ro, q)
	}
	// Writes are refused on a read-only connection before any token is issued.
	if res, err := ro.run(ctx, query{Text: "CREATE TOPIC " + topic}); err == nil || !strings.Contains(err.Error(), "只读") || res.Token != "" {
		t.Fatalf("read-only create: res=%+v err=%v", res, err)
	}

	// CREATE with confirmation, including multiple CONFIG pairs.
	create := fmt.Sprintf("CREATE TOPIC %s PARTITIONS 2 REPLICATION 1 CONFIG cleanup.policy=delete retention.ms=3600000", topic)
	first, err := rw.run(ctx, query{Text: create, Source: rw.Info.ID})
	if err != nil || first.Token == "" {
		t.Fatalf("create request: %+v %v", first, err)
	}
	if _, err := rw.run(ctx, query{Text: create, Source: rw.Info.ID, Token: first.Token, Confirm: "wrong-name"}); err == nil || !strings.Contains(err.Error(), "确认信息") {
		t.Fatalf("wrong confirm accepted: %v", err)
	}
	// The token is single-use and was consumed by the failed confirmation.
	if _, err := rw.run(ctx, query{Text: create, Source: rw.Info.ID, Token: first.Token, Confirm: rw.Info.Name}); err == nil {
		t.Fatal("token reused after wrong confirm")
	}
	// Prime the writer's old metadata cache. Readback must still see the new topic.
	run(rw, "TOPICS")
	write(create)

	// Metadata visibility is asynchronous in Kafka; wait briefly.
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, err = rw.run(ctx, query{Text: "DESCRIBE " + topic, Source: rw.Info.ID})
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("describe after create: %v", err)
	}
	desc := run(rw, "DESCRIBE TOPIC "+topic)
	if len(desc.Rows) != 2 || findCol(desc, "Topic") != 0 {
		t.Fatalf("describe rows=%+v cols=%+v", desc.Rows, desc.Columns)
	}
	topics := run(rw, "TOPICS")
	tIdx, pIdx, iIdx := findCol(topics, "Topic"), findCol(topics, "Partitions"), findCol(topics, "Internal")
	found, foundInternal := false, false
	for i := range topics.Rows {
		if cell(topics, i, tIdx) == topic {
			found = true
			if cell(topics, i, pIdx) != "2" {
				t.Errorf("partitions=%s", cell(topics, i, pIdx))
			}
			if cell(topics, i, iIdx) != "否" {
				t.Errorf("user topic flagged internal")
			}
		}
		if cell(topics, i, iIdx) == "是" {
			foundInternal = true
		}
	}
	if !found {
		t.Fatalf("created topic missing from TOPICS: %+v", topics.Rows)
	}
	if len(topics.Rows) > 0 && !foundInternal {
		t.Logf("TOPICS returned no internal topics (fresh broker)")
	}
	cfgs := run(rw, "CONFIGS TOPIC "+topic)
	cKeys := map[string]string{}
	for i := range cfgs.Rows {
		cKeys[cell(cfgs, i, findCol(cfgs, "Key"))] = cell(cfgs, i, findCol(cfgs, "Value"))
	}
	if cKeys["cleanup.policy"] != "delete" || cKeys["retention.ms"] != "3600000" {
		t.Errorf("create configs=%v", cKeys)
	}
	// Configs are also readable on the read-only connection.
	if res := run(ro, "CONFIGS TOPIC "+topic); len(res.Rows) == 0 {
		t.Error("read-only CONFIGS returned nothing")
	}
	if res := run(ro, "CONFIGS BROKER 1"); len(res.Rows) == 0 {
		t.Error("broker configs returned nothing")
	}
	if _, err := rw.run(ctx, query{Text: "DESCRIBE no-such-topic-" + suffix, Source: rw.Info.ID}); err == nil || !strings.Contains(err.Error(), "主题不存在") {
		t.Errorf("missing topic error=%v", err)
	}

	// Schema listing exposes topics as read-only Explorer tables.
	tables, err := rw.schema(ctx)
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	sawTopic := false
	for _, tb := range tables {
		if tb.Name == topic {
			if tb.Engine != "topic" || tb.Namespace != "" || tb.View || len(tb.Fields) != 0 {
				t.Errorf("topic table=%+v", tb)
			}
			sawTopic = true
		}
	}
	if !sawTopic {
		t.Fatalf("schema missing %s (%d tables)", topic, len(tables))
	}

	// Produce records across both partitions with distinct timestamps.
	base := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
	var records []*kgo.Record
	for i := 0; i < 5; i++ {
		records = append(records, &kgo.Record{
			Topic: topic, Partition: 0, Key: []byte(fmt.Sprintf("k0-%d", i)),
			Value: []byte(fmt.Sprintf("p0-%d", i)), Timestamp: base.Add(time.Duration(i) * time.Second),
		})
	}
	for i := 0; i < 5; i++ {
		records = append(records, &kgo.Record{
			Topic: topic, Partition: 1, Key: []byte(fmt.Sprintf("k1-%d", i)),
			Value: []byte(fmt.Sprintf("p1-%d", i)), Timestamp: base.Add(time.Duration(i+5) * time.Second),
			Headers: []kgo.RecordHeader{{Key: "h1", Value: []byte("v1")}, {Key: "h2", Value: []byte("v2")}},
		})
	}
	if err := raw.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}

	// An isolated, explicitly seeded group has eight records left. The
	// monitoring client reads progress without joining or committing offsets.
	group := "dd-lag-" + suffix
	var offsets kadm.Offsets
	offsets.AddOffset(topic, 0, 1, -1)
	offsets.AddOffset(topic, 1, 1, -1)
	if err := adm.CommitAllOffsets(ctx, group, offsets); err != nil {
		t.Fatal("seed consumer offsets", err)
	}
	// Topic deletion can discard the group's last offset, which makes a
	// delayed cleanup race Kafka's own empty-group removal.
	cleanupGroup := sync.OnceFunc(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if resp, err := adm.DeleteGroup(cleanup, group); err != nil || resp.Err != nil {
			t.Error("could not clean up temporary group")
		}
	})
	t.Cleanup(cleanupGroup)
	scopes := []alertScope{{Group: group}, {Group: group, Topic: topic}}
	samples := kafkaScopeSamples(ctx, ro, scopes)
	for _, target := range scopes {
		if got := samples[target].Values["groupLag"]; got != 8 {
			t.Fatalf("group lag = %v, expected 8", got)
		}
	}
	cleanupGroup()
	// earliest returns the oldest records in chronological order across partitions.
	early := run(ro, fmt.Sprintf("MESSAGES %s FROM earliest LIMIT 3", topic))
	if len(early.Rows) != 3 {
		t.Fatalf("earliest rows=%d %+v", len(early.Rows), early.Rows)
	}
	parts, vals := []string{}, []string{}
	for i := range early.Rows {
		parts = append(parts, cell(early, i, 0))
		vals = append(vals, cell(early, i, 4))
	}
	if strings.Join(parts, ",") != "0,0,0" || strings.Join(vals, ",") != "p0-0,p0-1,p0-2" {
		t.Errorf("earliest parts=%v vals=%v", parts, vals)
	}
	if cell(early, 0, 1) != "0" || cell(early, 2, 1) != "2" || !strings.HasPrefix(cell(early, 0, 2), "20") {
		t.Errorf("earliest offsets/timestamp=%+v", early.Rows[0])
	}
	// latest returns the newest records, newest first, across partitions.
	late := run(ro, fmt.Sprintf("MESSAGES %s LIMIT 4", topic))
	if len(late.Rows) != 4 {
		t.Fatalf("latest rows=%d", len(late.Rows))
	}
	vals = vals[:0]
	for i := range late.Rows {
		vals = append(vals, cell(late, i, 4))
	}
	if strings.Join(vals, ",") != "p1-4,p1-3,p1-2,p1-1" {
		t.Errorf("latest vals=%v", vals)
	}
	// Restrict to partition 1 and verify key/headers rendering.
	one := run(ro, fmt.Sprintf("MESSAGES %s PARTITION 1 FROM earliest LIMIT 100", topic))
	if len(one.Rows) != 5 {
		t.Fatalf("partition rows=%d", len(one.Rows))
	}
	if cell(one, 0, 3) != "k1-0" || cell(one, 0, 4) != "p1-0" || cell(one, 0, 5) != "h1: v1\nh2: v2" {
		t.Errorf("partition1 row=%+v", one.Rows[0])
	}
	if _, err := ro.run(ctx, query{Text: fmt.Sprintf("MESSAGES %s PARTITION 7", topic), Source: ro.Info.ID}); err == nil || !strings.Contains(err.Error(), "不存在分区") {
		t.Errorf("missing partition error=%v", err)
	}
	if _, err := ro.run(ctx, query{Text: "MESSAGES no-such-topic-" + suffix, Source: ro.Info.ID}); err == nil || !strings.Contains(err.Error(), "主题不存在") {
		t.Errorf("missing topic messages error=%v", err)
	}

	// Binary keys/values are base64-encoded, large values truncated, headers included.
	write(fmt.Sprintf("CREATE TOPIC %s PARTITIONS 1", binTopic))
	big := strings.Repeat("扩", 30000) // 90000 bytes
	binRecords := []*kgo.Record{
		{Topic: binTopic, Partition: 0, Key: []byte{0xff}, Value: []byte("ok"), Timestamp: base},
		{Topic: binTopic, Partition: 0, Key: []byte("bin"), Value: []byte{0xff, 0xfe, 0x00, 0x41}, Headers: []kgo.RecordHeader{{Key: "raw", Value: []byte{0x00, 0xff}}}, Timestamp: base.Add(time.Second)},
		{Topic: binTopic, Partition: 0, Key: []byte("big"), Value: []byte(big), Timestamp: base.Add(2 * time.Second)},
	}
	if err := raw.ProduceSync(ctx, binRecords...).FirstErr(); err != nil {
		t.Fatalf("produce bin: %v", err)
	}
	binRes := run(ro, fmt.Sprintf("MESSAGES %s FROM earliest LIMIT 100", binTopic))
	if len(binRes.Rows) != 3 {
		t.Fatalf("bin rows=%d", len(binRes.Rows))
	}
	if cell(binRes, 0, 3) != "base64:/w==" || cell(binRes, 1, 4) != "base64://4AQQ==" || cell(binRes, 1, 5) != "raw: base64:AP8=" {
		t.Errorf("binary rendering row0=%q row1=%+v", cell(binRes, 0, 3), binRes.Rows[1])
	}
	bigVal := cell(binRes, 2, 4)
	if !strings.HasPrefix(bigVal, strings.Repeat("扩", 21845)) || !strings.HasSuffix(bigVal, "…（已截断，共 90000 字节）") {
		t.Errorf("large value len=%d suffix=%q", len(bigVal), bigVal[len(bigVal)-40:])
	}

	// A second operator changes the same topic between the two requests.
	preview := func(text string) query {
		t.Helper()
		res := run(rw, text)
		if res.Token == "" || res.KafkaTopic == nil || res.KafkaTopic.ID == (kadm.TopicID{}) {
			t.Fatal("missing Kafka identity")
		}
		return query{Text: text, Source: rw.Info.ID, Token: res.Token, Confirm: rw.Info.Name}
	}
	rejectStale := func(q query) {
		t.Helper()
		if _, err := rw.run(ctx, q); err == nil || !strings.Contains(err.Error(), "未执行变更") {
			t.Fatalf("stale Kafka mutation was not rejected before write: %v", err)
		}
		if _, err := rw.run(ctx, q); err == nil || !strings.Contains(err.Error(), "确认信息") {
			t.Fatal("stale ticket was reusable")
		}
	}

	// ALTER partitions / configs require confirmation too.
	run(rw, "DESCRIBE "+topic)
	staleExpand := preview("ALTER TOPIC " + topic + " PARTITIONS 5")
	write("ALTER TOPIC " + topic + " PARTITIONS 4")
	rejectStale(staleExpand)
	desc = run(rw, "DESCRIBE "+topic)
	if len(desc.Rows) != 4 {
		t.Errorf("after alter partitions rows=%d", len(desc.Rows))
	}
	staleConfig := preview("ALTER TOPIC " + topic + " CONFIG retention.ms=5400000")
	write("ALTER TOPIC " + topic + " CONFIG retention.ms=7200000")
	rejectStale(staleConfig)
	cfgs = run(rw, "CONFIGS TOPIC "+topic)
	foundRetention := false
	for i := range cfgs.Rows {
		if cell(cfgs, i, findCol(cfgs, "Key")) == "retention.ms" {
			foundRetention = true
			if cell(cfgs, i, findCol(cfgs, "Value")) != "7200000" {
				t.Errorf("retention.ms=%s", cell(cfgs, i, findCol(cfgs, "Value")))
			}
			if !strings.Contains(cell(cfgs, i, findCol(cfgs, "Source")), "DYNAMIC") {
				t.Errorf("retention source=%s", cell(cfgs, i, findCol(cfgs, "Source")))
			}
		}
	}
	if !foundRetention {
		t.Error("retention.ms missing after alter")
	}
	if _, err := rw.run(ctx, query{Text: "ALTER TOPIC " + topic + " CONFIG bad=thing", Source: rw.Info.ID, Token: "x", Confirm: rw.Info.Name}); err == nil {
		t.Error("alter with bogus token accepted")
	}
	// Already-existing topics and partition reductions are caught at preview.
	for _, text := range []string{create, "ALTER TOPIC " + topic + " PARTITIONS 3"} {
		if res, err := rw.run(ctx, query{Text: text}); err == nil || res.Token != "" {
			t.Fatal("invalid mutation received a preview ticket")
		}
	}
	{
		text := "ALTER TOPIC " + topic + " CONFIG retention.ms=bad-test-value"
		first := run(rw, text)
		if first.Token == "" {
			t.Fatal("mutation challenge missing")
		}
		if _, err := rw.run(ctx, query{Text: text, Source: rw.Info.ID, Token: first.Token, Confirm: rw.Info.Name}); err == nil || strings.Contains(err.Error(), "bad-test-value") || errors.Is(err, errKafkaUnconfirmed) {
			t.Error("an explicit rejection did not report a sanitized error")
		}
	}

	// Live snapshot, inspection and alert rule inputs.
	// The independent reader may cache metadata for up to five seconds.
	// Require the four expanded partitions and the binary topic to appear.
	snap := ro.collectLive(ctx, sampleInteractive)
	deadline = time.Now().Add(10 * time.Second)
	for snap.Values["partitions"] < 5 && time.Now().Before(deadline) && ctx.Err() == nil {
		time.Sleep(250 * time.Millisecond)
		snap = ro.collectLive(ctx, sampleInteractive)
	}
	if msg := snap.Issues["connection"]; msg != "" {
		t.Fatalf("live connection issue: %s", msg)
	}
	if snap.Values["brokers"] != 1 || snap.Values["topics"] < 2 || snap.Values["partitions"] < 5 || snap.Values["underReplicated"] != 0 || snap.Values["offlinePartitions"] != 0 {
		t.Errorf("live values=%v issues=%v", snap.Values, snap.Issues)
	}
	if snap.Counters["messages"] == 0 || snap.Epoch == "" || snap.Uptime != 0 {
		t.Errorf("live counters=%v epoch=%q uptime=%d", snap.Counters, snap.Epoch, snap.Uptime)
	}
	report := inspectSource(ctx, ro, "manual")
	items := map[string]inspectionItem{}
	for _, it := range report.Items {
		items[it.Name] = it
	}
	for _, name := range []string{"连接探测", "Broker 数量", "Controller", "主题数量", "分区数量", "副本不足分区", "离线分区", "消费组数量"} {
		if _, ok := items[name]; !ok {
			t.Errorf("inspection missing %s: %+v", name, report.Items)
		}
	}
	if items["Broker 数量"].Value != "1" || items["Controller"].Value != "1" || items["离线分区"].Status != "ok" || items["副本不足分区"].Status != "ok" {
		t.Errorf("inspection items=%+v", items)
	}
	if report.Kind != "kafka" {
		t.Errorf("report kind=%q", report.Kind)
	}

	// Team analyst grants may run read-only Kafka commands but never admin commands.
	ro.Info.ProfileID = "kafka-integration"
	analyst := teamUser{Name: "a", Role: "analyst", Grants: []string{grantKey(ro)}}
	if !analyst.canQuery(ro, query{Text: "TOPICS"}) || !analyst.canQuery(ro, query{Text: "MESSAGES " + topic + " LIMIT 1"}) || !analyst.canQuery(ro, query{Text: "LAG"}) {
		t.Error("analyst denied read-only Kafka command")
	}
	if analyst.canQuery(ro, query{Text: "CREATE TOPIC x"}) || analyst.canQuery(ro, query{Text: "DELETE TOPIC x"}) || analyst.canQuery(ro, query{Text: "MESSAGES x; DROP TABLE y"}) {
		t.Error("analyst allowed Kafka admin/invalid command")
	}

	// A same-name replacement with identical partition assignments must
	// survive confirmation of a delete prepared against the original.
	staleDelete := preview("DELETE TOPIC " + topic)
	run(rw, "DESCRIBE "+topic)
	write("DELETE TOPIC " + topic)
	deadline = time.Now().Add(10 * time.Second)
	for {
		_, err = rw.run(ctx, query{Text: "DESCRIBE " + topic, Source: rw.Info.ID})
		if err != nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err == nil {
		t.Fatal("topic still exists after delete")
	}
	write("CREATE TOPIC " + topic + " PARTITIONS 4")
	rejectStale(staleDelete)
	if len(run(rw, "DESCRIBE "+topic).Rows) != 4 {
		t.Fatal("replacement topic was modified")
	}
}
