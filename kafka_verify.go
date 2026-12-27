package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

type kafkaTopicReader interface {
	ListTopics(context.Context, ...string) (kadm.TopicDetails, error)
	DescribeTopicConfigs(context.Context, ...string) (kadm.ResourceConfigs, error)
}

type kafkaTopicAdmin interface {
	kafkaTopicReader
	CreateTopic(context.Context, int32, int16, map[string]*string, string) (kadm.CreateTopicResponse, error)
	deleteTopicID(context.Context, string, kadm.TopicID) error
	UpdatePartitions(context.Context, int, ...string) (kadm.CreatePartitionsResponses, error)
	AlterTopicConfigs(context.Context, []kadm.AlterConfig, ...string) (kadm.AlterConfigsResponses, error)
}

func (s *source) kafkaWrite(ctx context.Context, q query, cmd kafkaCommand) (result, error) {
	if err := s.checkCommandWrite(); err != nil {
		return result{}, err
	}
	if len(s.dial) == 0 || s.kafka == nil || !cmd.write {
		return result{}, errors.New("缺少 Kafka 可写连接")
	}
	if q.Token == "" {
		target, err := kafkaPreviewTopic(ctx, s.kafka, cmd)
		if err != nil {
			return result{}, err
		}
		token, err := s.issueChallenge(challenge{text: q.Text, kafka: target})
		if err != nil {
			return result{}, err
		}
		return result{Token: token, KafkaTopic: &target, Columns: []field{}, Rows: [][]any{}}, nil
	}
	ticket, err := s.consumeChallenge(q)
	if err != nil {
		return result{}, err
	}

	// One confirmation authorizes one mutation. The shared client's default
	// retries are useful for reads but can replay an ambiguous admin request.
	opts := append(slices.Clone(s.dial), kgo.ClientID("datadeck"), kgo.RequestRetries(0))
	if cmd.verb == "DELETE" {
		minimum := new(kversion.Versions)
		minimum.SetMaxKeyVersion(kmsg.NewPtrDeleteTopicsRequest().Key(), 6)
		opts = append(opts, kgo.MinVersions(minimum))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return result{}, errors.New("Kafka 连接参数有误，未执行变更")
	}
	defer cl.Close()
	msg, err := kafkaChangeTopic(ctx, kafkaIDAdmin{kadm.NewClient(cl), cl}, cmd, ticket)
	if err != nil {
		return result{}, err
	}
	return kafkaResult([]string{"结果"}, []string{"String"}, [][]any{{msg + "，回读已确认"}}), nil
}

// kadm normally caches metadata for five seconds. WithAuthorizedOps forces a
// direct, named metadata request with automatic topic creation disabled.
func kafkaReadTopic(ctx context.Context, admin kafkaTopicReader, name string) (kadm.TopicDetail, bool) {
	topics, err := admin.ListTopics(kadm.WithAuthorizedOps(ctx), name)
	d, ok := topics[name]
	return d, err == nil && len(topics) == 1 && ok && d.Topic == name && !d.IsInternal
}

var errKafkaUnconfirmed = errors.New("Kafka 变更结果未确认，请先核对主题、分区和配置，不要重复提交")

func kafkaChangeTopic(ctx context.Context, admin kafkaTopicAdmin, cmd kafkaCommand, ticket challenge) (string, error) {
	target, err := kafkaPreviewTopic(ctx, admin, cmd)
	if err != nil {
		return "", err
	}
	if target != ticket.kafka || !time.Now().Before(ticket.expires) {
		return "", errors.New("Kafka 主题身份、分区或配置已变更，或确认已过期。未执行变更，请重新预览")
	}
	id := target.ID
	if ctx.Err() != nil {
		return "", errors.New("请求已取消或超时，未执行变更")
	}
	var msg string
	switch cmd.verb {
	case "CREATE":
		r, e := admin.CreateTopic(ctx, int32(cmd.partitions), int16(cmd.replication), cmd.configs, cmd.topic)
		if e != nil || r.Err != nil {
			return "", kafkaWriteError(errors.Join(e, r.Err))
		}
		if r.Topic != cmd.topic {
			return "", errKafkaUnconfirmed
		}
		id = r.ID
		msg = fmt.Sprintf("已创建主题 %s（分区 %d，副本 %d）", cmd.topic, cmd.partitions, cmd.replication)
	case "DELETE":
		if err := admin.deleteTopicID(ctx, cmd.topic, id); err != nil {
			return "", err
		}
		msg = fmt.Sprintf("已删除主题 %s", cmd.topic)
	case "ALTER_PARTITIONS":
		resp, e := admin.UpdatePartitions(ctx, cmd.partitions, cmd.topic)
		if e != nil {
			return "", kafkaWriteError(e)
		}
		r, ok := resp[cmd.topic]
		if !ok || r.Topic != cmd.topic || len(resp) != 1 {
			return "", errKafkaUnconfirmed
		}
		err = r.Err
		msg = fmt.Sprintf("主题 %s 分区数已调整为 %d", cmd.topic, cmd.partitions)
	case "ALTER_CONFIG":
		changes := make([]kadm.AlterConfig, 0, len(cmd.configs))
		for _, k := range slices.Sorted(maps.Keys(cmd.configs)) {
			changes = append(changes, kadm.AlterConfig{Op: kadm.SetConfig, Name: k, Value: cmd.configs[k]})
		}
		resp, e := admin.AlterTopicConfigs(ctx, changes, cmd.topic)
		if e != nil {
			return "", kafkaWriteError(e)
		}
		if len(resp) != 1 || resp[0].Name != cmd.topic {
			return "", errKafkaUnconfirmed
		}
		err = resp[0].Err
		msg = fmt.Sprintf("已更新主题 %s 的 %d 项配置", cmd.topic, len(changes))
	default:
		return "", errors.New("不支持的 Kafka 变更")
	}
	if err != nil {
		return "", kafkaWriteError(err)
	}

	// Broker acknowledgements can precede metadata propagation. Only repeat
	// reads, and never turn a failed or missing acknowledgement into success.
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for check.Err() == nil {
		if kafkaTopicMatches(check, admin, cmd, id) && check.Err() == nil {
			return msg, nil
		}
		select {
		case <-check.Done():
			return "", errKafkaUnconfirmed
		case <-tick.C:
		}
	}
	return "", errKafkaUnconfirmed
}

func kafkaTopicMatches(ctx context.Context, admin kafkaTopicReader, cmd kafkaCommand, id kadm.TopicID) bool {
	d, ok := kafkaReadTopic(ctx, admin, cmd.topic)
	if !ok {
		return false
	}
	if cmd.verb == "DELETE" {
		// An empty result (or an authorization failure) is not evidence
		// that the named topic is absent.
		return kafkaMissingTopic(d.Err) && len(d.Partitions) == 0
	}
	if d.Err != nil || id != (kadm.TopicID{}) && d.ID != id || len(d.Partitions) == 0 {
		return false
	}
	if cmd.partitions != 0 {
		if len(d.Partitions) != cmd.partitions {
			return false
		}
		for i := range cmd.partitions {
			p, ok := d.Partitions[int32(i)]
			if !ok || p.Err != nil || p.Partition != int32(i) || p.Leader < 0 || !slices.Contains(p.Replicas, p.Leader) ||
				cmd.replication != 0 && len(p.Replicas) != cmd.replication {
				return false
			}
		}
	}
	if len(cmd.configs) == 0 {
		return true
	}
	current, ok := kafkaTopicConfig(ctx, admin, cmd)
	if !ok {
		return false
	}
	for k, want := range cmd.configs {
		if want == nil || current[k].Source != kmsg.ConfigSourceDynamicTopicConfig || current[k].Value != *want {
			return false
		}
	}
	return true
}

var kafkaConfigSeparators = strings.NewReplacer(".", "_", "-", "_")

func kafkaSecretConfig(c kadm.Config) bool {
	key := kafkaConfigSeparators.Replace(strings.ToLower(c.Key))
	return c.Sensitive || liveSensitive.MatchString(key) || strings.Contains(key, "jaas_config")
}

// Never expose a broker's free-form error or the rejected configuration value.
func kafkaWriteError(err error) error {
	switch {
	case errors.Is(err, kerr.TopicAlreadyExists):
		return errors.New("Kafka 拒绝创建，主题已存在")
	case errors.Is(err, kerr.InvalidPartitions), errors.Is(err, kerr.InvalidReplicationFactor):
		return errors.New("Kafka 拒绝变更，请检查分区数和副本数")
	case errors.Is(err, kerr.InvalidConfig), errors.Is(err, kerr.PolicyViolation), errors.Is(err, kerr.InvalidRequest):
		return errors.New("Kafka 拒绝变更，请检查参数和集群策略")
	case errors.Is(err, kerr.UnsupportedVersion):
		return errors.New("Kafka 服务端不支持本次请求的协议版本，未执行变更")
	case errors.Is(err, kerr.TopicDeletionDisabled):
		return errors.New("Kafka 未启用主题删除")
	case errors.Is(err, kerr.TopicAuthorizationFailed), errors.Is(err, kerr.ClusterAuthorizationFailed):
		return errors.New("Kafka 拒绝变更，请检查权限")
	default:
		return errKafkaUnconfirmed
	}
}
