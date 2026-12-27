package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The ticket and the UI share the identity and partition count. Only the
// ticket retains the digest of ordered replica assignments and affected config.
type kafkaTarget struct {
	ID         kadm.TopicID `json:"id,omitzero"`
	Partitions int          `json:"partitions"`
	digest     [32]byte
}

var (
	errKafkaMetadata = errors.New("无法确认 Kafka 主题身份或分区信息，未执行变更，请检查权限并重新预览")
	errKafkaConfig   = errors.New("无法完整核对 Kafka 配置，未执行变更，请检查配置名、敏感项和读取权限")
	errKafkaID       = errors.New("Kafka 未返回可用的 Topic ID，不能安全修改或删除，请检查集群版本和元数据支持")
)

func kafkaPreviewTopic(ctx context.Context, admin kafkaTopicReader, cmd kafkaCommand) (kafkaTarget, error) {
	var empty kafkaTarget
	if !cmd.write || kafkaInternalTopic(cmd.topic) || validKafkaTopic(cmd.topic) != nil {
		return empty, errKafkaMetadata
	}
	// Read only the affected configuration, then validate the topic and its
	// assignment as close to the mutation as the name-based ALTER APIs allow.
	hash := sha256.New()
	encode := json.NewEncoder(hash)
	if cmd.verb == "ALTER_CONFIG" {
		current, ok := kafkaTopicConfig(ctx, admin, cmd)
		if !ok || len(current) == 0 || encode.Encode(current) != nil {
			return empty, errKafkaConfig
		}
	}
	d, ok := kafkaReadTopic(ctx, admin, cmd.topic)
	if !ok || ctx.Err() != nil {
		return empty, errKafkaMetadata
	}
	if cmd.verb == "CREATE" {
		if d.Err == nil {
			return empty, kafkaWriteError(kerr.TopicAlreadyExists)
		}
		if !kafkaMissingTopic(d.Err) || len(d.Partitions) != 0 || d.ID != (kadm.TopicID{}) {
			return empty, errKafkaMetadata
		}
		return empty, nil
	}
	if d.Err != nil || len(d.Partitions) == 0 {
		return empty, errKafkaMetadata
	}
	if d.ID == (kadm.TopicID{}) {
		return empty, errKafkaID
	}
	if cmd.verb == "ALTER_PARTITIONS" && cmd.partitions <= len(d.Partitions) {
		return empty, errors.New("分区总数必须大于现有分区数，未执行变更")
	}
	for i := range len(d.Partitions) {
		p, ok := d.Partitions[int32(i)]
		if !ok || p.Err != nil || p.Topic != cmd.topic || p.Partition != int32(i) || p.Leader < 0 || !slices.Contains(p.Replicas, p.Leader) {
			return empty, errKafkaMetadata
		}
		// ISR and leader churn are runtime properties, not assignment changes.
		for j, broker := range p.Replicas {
			if broker < 0 || slices.Contains(p.Replicas[:j], broker) {
				return empty, errKafkaMetadata
			}
		}
		if encode.Encode(p.Replicas) != nil {
			return empty, errKafkaMetadata
		}
	}
	out := kafkaTarget{ID: d.ID, Partitions: len(d.Partitions)}
	hash.Sum(out.digest[:0])
	return out, nil
}

type kafkaConfigState struct {
	Source kmsg.ConfigSource
	Value  string
}

func kafkaTopicConfig(ctx context.Context, admin kafkaTopicReader, cmd kafkaCommand) (map[string]kafkaConfigState, bool) {
	resources, err := admin.DescribeTopicConfigs(ctx, cmd.topic)
	if err != nil || ctx.Err() != nil || len(resources) != 1 || resources[0].Name != cmd.topic || resources[0].Err != nil {
		return nil, false
	}
	found := make(map[string]kafkaConfigState, len(cmd.configs))
	for _, c := range resources[0].Configs {
		if _, ok := cmd.configs[c.Key]; !ok {
			continue
		}
		if _, dup := found[c.Key]; dup || c.Value == nil || kafkaSecretConfig(c) || c.Source <= 0 {
			return nil, false
		}
		found[c.Key] = kafkaConfigState{c.Source, *c.Value}
	}
	return found, len(found) == len(cmd.configs)
}

// kadm.DeleteTopic accepts only a name. Use DeleteTopics v6 with only the
// approved ID so that even a replacement after the final check survives.
type kafkaIDAdmin struct {
	*kadm.Client
	raw kmsg.Requestor
}

func (a kafkaIDAdmin) deleteTopicID(ctx context.Context, name string, id kadm.TopicID) error {
	if id == (kadm.TopicID{}) {
		return errKafkaID
	}
	req := kmsg.NewPtrDeleteTopicsRequest()
	req.Topics = []kmsg.DeleteTopicsRequestTopic{{TopicID: id}}
	resp, err := req.RequestWith(ctx, a.raw)
	if err != nil {
		return kafkaWriteError(err)
	}
	if resp == nil || resp.Version < 6 || len(resp.Topics) != 1 {
		return errKafkaUnconfirmed
	}
	t := resp.Topics[0]
	if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
		if kafkaMissingTopic(err) {
			return errors.New("原 Kafka Topic ID 已不存在，请重新预览")
		}
		return kafkaWriteError(err)
	}
	if t.TopicID != id || t.Topic != nil && *t.Topic != name {
		return errKafkaUnconfirmed
	}
	return nil
}
