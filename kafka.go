package main

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

func kafkaClientOpts(c config) ([]kgo.Opt, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(net.JoinHostPort(c.Host, strconv.Itoa(c.Port))),
		kgo.DialTimeout(6 * time.Second),
	}
	if c.TLS {
		// franz-go fills ServerName for each advertised broker, including
		// brokers whose certificates differ from the bootstrap endpoint.
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	switch c.SASL {
	case "", "none":
	case "plain":
		opts = append(opts, kgo.SASL(plain.Auth{User: c.User, Pass: c.Password}.AsMechanism()))
	case "scram-sha-256":
		opts = append(opts, kgo.SASL(scram.Auth{User: c.User, Pass: c.Password}.AsSha256Mechanism()))
	case "scram-sha-512":
		opts = append(opts, kgo.SASL(scram.Auth{User: c.User, Pass: c.Password}.AsSha512Mechanism()))
	default:
		return nil, errors.New("Kafka SASL 认证方式无效")
	}
	return opts, nil
}

// Kafka exposes a deliberately small admin/read command set rather than
// arbitrary protocol requests. Writes go through the same confirmation-token
// flow as Redis mutations.
var kafkaTopicName = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)
var kafkaConfigKey = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)

type kafkaCommand struct {
	verb        string
	write       bool
	topic       string
	group       string
	partitions  int
	replication int
	configs     map[string]*string
	limit       int
	partition   int
	hasPart     bool
	from        string
	broker      int32
}

func validKafkaTopic(name string) error {
	if name == "." || name == ".." || !kafkaTopicName.MatchString(name) {
		return errors.New("主题名只能包含字母、数字、点、下划线和连字符，长度 1–249，且不能是 . 或 ..")
	}
	return nil
}

func kafkaInternalTopic(name string) bool { return strings.HasPrefix(name, "__") }

func kafkaTokens(text string) ([]string, error) {
	if len(text) > 8192 {
		return nil, errors.New("Kafka 命令过长，请精简后重试")
	}
	if strings.ContainsRune(text, 0) {
		return nil, errors.New("命令包含无效字符")
	}
	var out []string
	var b strings.Builder
	inToken := false
	var quote rune
	escaped := false
	for _, r := range text {
		if escaped {
			switch r {
			case 'n':
				b.WriteRune('\n')
			case 't':
				b.WriteRune('\t')
			case 'r':
				b.WriteRune('\r')
			default:
				b.WriteRune(r)
			}
			escaped = false
			inToken = true
			continue
		}
		if r == '\\' && quote != 0 {
			escaped = true
			inToken = true
			continue
		}
		if quote != 0 {
			if r == quote {
				quote = 0
			} else {
				b.WriteRune(r)
			}
			inToken = true
			continue
		}
		if r == '\'' || r == '"' {
			quote = r
			inToken = true
			continue
		}
		if unicode.IsSpace(r) {
			if inToken {
				out = append(out, b.String())
				b.Reset()
				inToken = false
			}
			continue
		}
		b.WriteRune(r)
		inToken = true
	}
	if escaped {
		return nil, errors.New("命令转义符不完整")
	}
	if quote != 0 {
		return nil, errors.New("命令引号未闭合")
	}
	if inToken {
		out = append(out, b.String())
	}
	return out, nil
}

func kafkaInt(tok, label string, min, max int) (int, error) {
	n, err := strconv.Atoi(tok)
	if err != nil || n < min || n > max {
		return 0, fmt.Errorf("%s 需为 %d–%d 的整数", label, min, max)
	}
	return n, nil
}

func kafkaAssignment(s string) (string, string, error) {
	k, v, ok := strings.Cut(s, "=")
	k = strings.TrimSpace(k)
	if !ok || k == "" {
		return "", "", errors.New("配置项格式应为 key=value")
	}
	if !kafkaConfigKey.MatchString(k) {
		return "", "", fmt.Errorf("配置项名称无效：%s", k)
	}
	return k, v, nil
}

func parseKafka(text string) (kafkaCommand, error) {
	var cmd kafkaCommand
	tokens, err := kafkaTokens(text)
	if err != nil {
		return cmd, err
	}
	if len(tokens) == 0 {
		return cmd, errors.New("命令不能为空")
	}
	verb := strings.ToUpper(tokens[0])
	args := tokens[1:]
	cmd.verb = verb
	switch verb {
	case "HELP":
		if len(args) != 0 {
			return cmd, errors.New("HELP 不接受参数")
		}
	case "TOPICS":
		if len(args) != 0 {
			return cmd, errors.New("用法：TOPICS")
		}
	case "DESCRIBE":
		if len(args) == 2 && strings.EqualFold(args[0], "TOPIC") {
			args = args[1:]
		}
		if len(args) != 1 {
			return cmd, errors.New("用法：DESCRIBE TOPIC <topic>")
		}
		cmd.topic = args[0]
		if err = validKafkaTopic(cmd.topic); err != nil {
			return cmd, err
		}
	case "BROKERS", "CLUSTER":
		if len(args) != 0 {
			return cmd, errors.New("用法：BROKERS")
		}
		cmd.verb = "BROKERS"
	case "GROUPS":
		if len(args) != 0 {
			return cmd, errors.New("用法：GROUPS")
		}
	case "LAG":
		if len(args) > 1 {
			return cmd, errors.New("用法：LAG [group]")
		}
		if len(args) == 1 {
			if args[0] == "" || len(args[0]) > 249 || strings.ContainsAny(args[0], "\r\n") {
				return cmd, errors.New("消费组名称无效")
			}
			cmd.group = args[0]
		}
	case "CONFIGS":
		if len(args) != 2 {
			return cmd, errors.New("用法：CONFIGS TOPIC <topic> 或 CONFIGS BROKER <id>")
		}
		switch strings.ToUpper(args[0]) {
		case "TOPIC":
			cmd.verb = "CONFIGS_TOPIC"
			cmd.topic = args[1]
			if err = validKafkaTopic(cmd.topic); err != nil {
				return cmd, err
			}
		case "BROKER":
			cmd.verb = "CONFIGS_BROKER"
			n, err := kafkaInt(args[1], "Broker ID", 0, 1<<30)
			if err != nil {
				return cmd, err
			}
			cmd.broker = int32(n)
		default:
			return cmd, errors.New("用法：CONFIGS TOPIC <topic> 或 CONFIGS BROKER <id>")
		}
	case "MESSAGES":
		if len(args) < 1 {
			return cmd, errors.New("用法：MESSAGES <topic> [LIMIT n] [PARTITION p] [FROM earliest|latest]")
		}
		cmd.topic = args[0]
		if err = validKafkaTopic(cmd.topic); err != nil {
			return cmd, err
		}
		cmd.limit, cmd.from = 10, "latest"
		for i := 1; i < len(args); {
			switch strings.ToUpper(args[i]) {
			case "LIMIT":
				if i+1 >= len(args) {
					return cmd, errors.New("LIMIT 需指定 1–100 的整数")
				}
				n, err := kafkaInt(args[i+1], "LIMIT", 1, 100)
				if err != nil {
					return cmd, err
				}
				cmd.limit = n
				i += 2
			case "PARTITION":
				if i+1 >= len(args) {
					return cmd, errors.New("PARTITION 需指定分区编号")
				}
				n, err := kafkaInt(args[i+1], "PARTITION", 0, 1<<30)
				if err != nil {
					return cmd, err
				}
				cmd.partition, cmd.hasPart = n, true
				i += 2
			case "FROM":
				if i+1 >= len(args) {
					return cmd, errors.New("FROM 仅支持 earliest 或 latest")
				}
				v := strings.ToLower(args[i+1])
				if v != "earliest" && v != "latest" {
					return cmd, errors.New("FROM 仅支持 earliest 或 latest")
				}
				cmd.from = v
				i += 2
			default:
				return cmd, fmt.Errorf("MESSAGES 不支持的参数：%s", args[i])
			}
		}
	case "CREATE":
		if len(args) < 2 || !strings.EqualFold(args[0], "TOPIC") {
			return cmd, errors.New("用法：CREATE TOPIC <name> [PARTITIONS n] [REPLICATION n] [CONFIG k=v ...]")
		}
		cmd.topic = args[1]
		if err = validKafkaTopic(cmd.topic); err != nil {
			return cmd, err
		}
		if kafkaInternalTopic(cmd.topic) {
			return cmd, errors.New("主题名不能以 __ 开头（Kafka 保留前缀）")
		}
		cmd.verb, cmd.write = "CREATE", true
		cmd.partitions, cmd.replication = 1, 1
		cmd.configs = map[string]*string{}
		for i := 2; i < len(args); {
			switch strings.ToUpper(args[i]) {
			case "PARTITIONS":
				if i+1 >= len(args) {
					return cmd, errors.New("PARTITIONS 需指定 1–100000 的整数")
				}
				n, err := kafkaInt(args[i+1], "PARTITIONS", 1, 100000)
				if err != nil {
					return cmd, err
				}
				cmd.partitions = n
				i += 2
			case "REPLICATION":
				if i+1 >= len(args) {
					return cmd, errors.New("REPLICATION 需指定 1–32767 的整数")
				}
				n, err := kafkaInt(args[i+1], "REPLICATION", 1, 32767)
				if err != nil {
					return cmd, err
				}
				cmd.replication = n
				i += 2
			case "CONFIG":
				j := i + 1
				for ; j < len(args); j++ {
					up := strings.ToUpper(args[j])
					if up == "PARTITIONS" || up == "REPLICATION" || up == "CONFIG" {
						break
					}
					k, v, err := kafkaAssignment(args[j])
					if err != nil {
						return cmd, err
					}
					value := v
					cmd.configs[k] = &value
				}
				if j == i+1 {
					return cmd, errors.New("CONFIG 需指定 key=value")
				}
				i = j
			default:
				return cmd, fmt.Errorf("CREATE 不支持的参数：%s", args[i])
			}
		}
	case "DELETE":
		if len(args) != 2 || !strings.EqualFold(args[0], "TOPIC") {
			return cmd, errors.New("用法：DELETE TOPIC <name>")
		}
		cmd.verb, cmd.write = "DELETE", true
		cmd.topic = args[1]
		if err = validKafkaTopic(cmd.topic); err != nil {
			return cmd, err
		}
		if kafkaInternalTopic(cmd.topic) {
			return cmd, errors.New("不能删除 Kafka 内部主题（__ 前缀）")
		}
	case "ALTER":
		if len(args) < 4 || !strings.EqualFold(args[0], "TOPIC") {
			return cmd, errors.New("用法：ALTER TOPIC <name> PARTITIONS <n> 或 ALTER TOPIC <name> CONFIG <key>=<value> ...")
		}
		cmd.topic, cmd.write = args[1], true
		if err = validKafkaTopic(cmd.topic); err != nil {
			return cmd, err
		}
		if kafkaInternalTopic(cmd.topic) {
			return cmd, errors.New("不能修改 Kafka 内部主题（__ 前缀）")
		}
		switch strings.ToUpper(args[2]) {
		case "PARTITIONS":
			if len(args) != 4 {
				return cmd, errors.New("用法：ALTER TOPIC <name> PARTITIONS <n>")
			}
			n, err := kafkaInt(args[3], "PARTITIONS", 1, 100000)
			if err != nil {
				return cmd, err
			}
			cmd.verb, cmd.partitions = "ALTER_PARTITIONS", n
		case "CONFIG":
			cmd.verb = "ALTER_CONFIG"
			cmd.configs = map[string]*string{}
			for i := 3; i < len(args); i++ {
				k, v, err := kafkaAssignment(args[i])
				if err != nil {
					return cmd, err
				}
				value := v
				cmd.configs[k] = &value
			}
		default:
			return cmd, errors.New("ALTER 仅支持 PARTITIONS 或 CONFIG")
		}
	default:
		return cmd, errors.New("不支持的 Kafka 命令。输入 HELP 查看可用命令")
	}
	return cmd, nil
}

const kafkaCellLimit = 65536

// kafkaText renders record bytes safely: UTF-8 text stays readable, binary
// becomes base64, and oversized cells are cut to 64 KiB with a byte count.
func kafkaText(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	total := len(b)
	truncated := total > kafkaCellLimit
	raw := b
	if truncated {
		raw = b[:kafkaCellLimit]
	}
	valid := utf8.Valid(raw)
	if !valid && truncated {
		for i := 1; i <= 3 && len(raw)-i > 0; i++ {
			if utf8.Valid(raw[:len(raw)-i]) {
				raw = raw[:len(raw)-i]
				valid = true
				break
			}
		}
	}
	var out string
	if valid {
		out = string(raw)
	} else {
		out = "base64:" + base64.StdEncoding.EncodeToString(raw)
	}
	if truncated {
		out += fmt.Sprintf("…（已截断，共 %d 字节）", total)
	}
	return out
}

func kafkaResult(columns, types []string, rows [][]any) result {
	out := result{Columns: []field{}, Rows: [][]any{}}
	for i, name := range columns {
		typ := ""
		if i < len(types) {
			typ = types[i]
		}
		out.Columns = append(out.Columns, field{Name: name, Type: typ})
	}
	for _, row := range rows {
		for i, v := range row {
			switch val := v.(type) {
			case []byte:
				row[i] = kafkaText(val)
			case int32:
				row[i] = int64(val)
			case int:
				row[i] = int64(val)
			case bool:
				if val {
					row[i] = "是"
				} else {
					row[i] = "否"
				}
			}
		}
		out.Rows = append(out.Rows, row)
	}
	return out
}

func kafkaIDs(ids []int32) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatInt(int64(id), 10)
	}
	return strings.Join(parts, ",")
}

func kafkaWrap(prefix string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s：%v", prefix, err)
}

func kafkaDetail(err error, msg string) error {
	if err == nil {
		return nil
	}
	if strings.TrimSpace(msg) == "" {
		return err
	}
	return fmt.Errorf("%v（%s）", err, strings.TrimSpace(msg))
}

func kafkaMissingTopic(err error) bool {
	return errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.UnknownTopicID)
}

func (s *source) kafkaSchema(ctx context.Context) ([]table, error) {
	details, err := s.kafka.ListTopicsWithInternal(ctx)
	if err != nil {
		return nil, kafkaWrap("读取 Kafka 主题失败", err)
	}
	out := []table{}
	for _, d := range details.Sorted() {
		if d.Err != nil {
			return nil, kafkaWrap("读取 Kafka 主题失败", d.Err)
		}
		if len(out) >= 5000 {
			break
		}
		out = append(out, table{Name: d.Topic, Namespace: "", View: false, Fields: []field{}, Engine: "topic"})
	}
	return out, nil
}

func (s *source) kafkaExec(ctx context.Context, cmd kafkaCommand) (result, error) {
	out := result{Columns: []field{}, Rows: [][]any{}}
	var err error
	switch cmd.verb {
	case "HELP":
		rows := [][]any{}
		for _, row := range [][2]string{
			{"TOPICS", "列出主题（含内部主题）"},
			{"DESCRIBE TOPIC <topic>", "查看主题分区、水位与消息数"},
			{"BROKERS", "查看集群 Broker 与 Controller"},
			{"GROUPS", "列出消费组"},
			{"LAG [group]", "查看消费组积压"},
			{"CONFIGS TOPIC <topic>", "查看主题配置"},
			{"CONFIGS BROKER <id>", "查看 Broker 配置"},
			{"MESSAGES <topic> [LIMIT n] [PARTITION p] [FROM earliest|latest]", "抽样消息（默认最新 10 条，LIMIT 1–100）"},
			{"CREATE TOPIC <name> [PARTITIONS n] [REPLICATION n] [CONFIG k=v ...]", "创建主题（需关闭只读并确认）"},
			{"DELETE TOPIC <name>", "删除主题（需关闭只读并确认）"},
			{"ALTER TOPIC <name> PARTITIONS <n>", "调整分区总数（需关闭只读并确认）"},
			{"ALTER TOPIC <name> CONFIG <key>=<value> ...", "修改主题配置（需关闭只读并确认）"},
		} {
			rows = append(rows, []any{row[0], row[1]})
		}
		return kafkaResult([]string{"命令", "说明"}, []string{"String", "String"}, rows), nil
	case "TOPICS":
		details, err := s.kafka.ListTopicsWithInternal(ctx)
		if err != nil {
			return out, kafkaWrap("读取主题列表失败", err)
		}
		rows := [][]any{}
		for _, d := range details.Sorted() {
			if d.Err != nil {
				return out, kafkaWrap(fmt.Sprintf("读取主题 %s 失败", d.Topic), d.Err)
			}
			if len(rows) >= 5000 {
				break
			}
			rows = append(rows, []any{d.Topic, len(d.Partitions), d.Partitions.NumReplicas(), d.IsInternal})
		}
		return kafkaResult([]string{"Topic", "Partitions", "Replication", "Internal"}, []string{"String", "Int32", "Int32", "Bool"}, rows), nil
	case "DESCRIBE":
		details, err := s.kafka.ListTopics(ctx, cmd.topic)
		if err != nil {
			return out, kafkaWrap("读取主题失败", err)
		}
		d, ok := details[cmd.topic]
		if !ok {
			return out, fmt.Errorf("主题不存在：%s", cmd.topic)
		}
		if d.Err != nil {
			if kafkaMissingTopic(d.Err) {
				return out, fmt.Errorf("主题不存在：%s", cmd.topic)
			}
			return out, kafkaWrap(fmt.Sprintf("读取主题 %s 失败", cmd.topic), d.Err)
		}
		starts, err := s.kafka.ListStartOffsets(ctx, cmd.topic)
		if err != nil {
			return out, kafkaWrap("读取起始偏移失败", err)
		}
		ends, err := s.kafka.ListEndOffsets(ctx, cmd.topic)
		if err != nil {
			return out, kafkaWrap("读取末端偏移失败", err)
		}
		rows := [][]any{}
		for _, p := range d.Partitions.Sorted() {
			start, end := int64(-1), int64(-1)
			if lo, ok := starts.Lookup(cmd.topic, p.Partition); ok && lo.Err == nil {
				start = lo.Offset
			}
			if lo, ok := ends.Lookup(cmd.topic, p.Partition); ok && lo.Err == nil {
				end = lo.Offset
			}
			messages := int64(-1)
			if start >= 0 && end >= start {
				messages = end - start
			}
			rows = append(rows, []any{cmd.topic, p.Partition, p.Leader, kafkaIDs(p.Replicas), kafkaIDs(p.ISR), kafkaIDs(p.OfflineReplicas), start, end, messages})
		}
		return kafkaResult(
			[]string{"Topic", "Partition", "Leader", "Replicas", "ISR", "OfflineReplicas", "StartOffset", "EndOffset", "Messages"},
			[]string{"String", "Int32", "Int32", "String", "String", "String", "Int64", "Int64", "Int64"}, rows), nil
	case "BROKERS":
		meta, err := s.kafka.Metadata(ctx)
		if err != nil {
			return out, kafkaWrap("读取集群元数据失败", err)
		}
		brokers := slices.Clone(meta.Brokers)
		sort.Slice(brokers, func(i, j int) bool { return brokers[i].NodeID < brokers[j].NodeID })
		rows := [][]any{}
		for _, b := range brokers {
			rack := ""
			if b.Rack != nil {
				rack = *b.Rack
			}
			rows = append(rows, []any{b.NodeID, b.Host, b.Port, rack, b.NodeID == meta.Controller})
		}
		return kafkaResult([]string{"NodeID", "Host", "Port", "Rack", "Controller"}, []string{"Int32", "String", "Int32", "String", "Bool"}, rows), nil
	case "GROUPS":
		groups, err := s.kafka.ListGroups(ctx)
		if err != nil {
			return out, kafkaWrap("读取消费组失败", err)
		}
		rows := [][]any{}
		for _, g := range groups.Sorted() {
			rows = append(rows, []any{g.Group, g.State, g.ProtocolType, g.GroupType, g.Coordinator})
		}
		return kafkaResult([]string{"Group", "State", "ProtocolType", "GroupType", "Coordinator"}, []string{"String", "String", "String", "String", "Int32"}, rows), nil
	case "LAG":
		var groups []string
		if cmd.group != "" {
			groups = []string{cmd.group}
		}
		lags, err := s.kafka.Lag(ctx, groups...)
		if err != nil {
			return out, kafkaWrap("读取消费组积压失败", err)
		}
		rows := [][]any{}
		for _, g := range lags.Sorted() {
			if lerr := g.Error(); lerr != nil {
				if cmd.group != "" {
					return out, kafkaWrap(fmt.Sprintf("读取消费组 %s 失败", g.Group), lerr)
				}
				rows = append(rows, []any{g.Group, "", int32(-1), int64(-1), int64(-1), int64(-1), g.State, lerr.Error()})
				continue
			}
			members := g.Lag.Sorted()
			if len(members) == 0 {
				rows = append(rows, []any{g.Group, "", int32(-1), int64(-1), int64(-1), int64(0), g.State, ""})
				continue
			}
			for _, m := range members {
				errText := ""
				if m.Err != nil {
					errText = m.Err.Error()
				}
				rows = append(rows, []any{g.Group, m.Topic, m.Partition, m.Commit.At, m.End.Offset, m.Lag, g.State, errText})
			}
		}
		return kafkaResult([]string{"Group", "Topic", "Partition", "Committed", "End", "Lag", "State", "Error"},
			[]string{"String", "String", "Int32", "Int64", "Int64", "Int64", "String", "String"}, rows), nil
	case "CONFIGS_TOPIC", "CONFIGS_BROKER":
		var configs kadm.ResourceConfigs
		if cmd.verb == "CONFIGS_TOPIC" {
			configs, err = s.kafka.DescribeTopicConfigs(ctx, cmd.topic)
		} else {
			configs, err = s.kafka.DescribeBrokerConfigs(ctx, cmd.broker)
		}
		if err != nil {
			return out, kafkaWrap("读取配置失败", err)
		}
		rows := [][]any{}
		for _, res := range configs {
			if res.Err != nil {
				return out, kafkaWrap(fmt.Sprintf("读取配置 %s 失败", res.Name), kafkaDetail(res.Err, res.ErrMessage))
			}
			for _, c := range res.Configs {
				value := c.MaybeValue()
				if c.Sensitive {
					value = "******"
				}
				rows = append(rows, []any{res.Name, c.Key, value, c.Source.String()})
			}
		}
		return kafkaResult([]string{"Resource", "Key", "Value", "Source"}, []string{"String", "String", "String", "String"}, rows), nil
	case "MESSAGES":
		return s.kafkaMessages(ctx, cmd)
	case "CREATE":
		resp, err := s.kafka.CreateTopic(ctx, int32(cmd.partitions), int16(cmd.replication), cmd.configs, cmd.topic)
		if err != nil {
			return out, kafkaWrap("创建主题失败", err)
		}
		if resp.Err != nil {
			return out, kafkaWrap("创建主题失败", kafkaDetail(resp.Err, resp.ErrMessage))
		}
		msg := fmt.Sprintf("已创建主题 %s（分区 %d，副本 %d）", cmd.topic, cmd.partitions, cmd.replication)
		return kafkaResult([]string{"结果"}, []string{"String"}, [][]any{{msg}}), nil
	case "DELETE":
		resp, err := s.kafka.DeleteTopic(ctx, cmd.topic)
		if err != nil {
			return out, kafkaWrap("删除主题失败", err)
		}
		if resp.Err != nil {
			return out, kafkaWrap("删除主题失败", kafkaDetail(resp.Err, resp.ErrMessage))
		}
		return kafkaResult([]string{"结果"}, []string{"String"}, [][]any{{fmt.Sprintf("已删除主题 %s", cmd.topic)}}), nil
	case "ALTER_PARTITIONS":
		res, err := s.kafka.UpdatePartitions(ctx, cmd.partitions, cmd.topic)
		if err != nil {
			return out, kafkaWrap("调整分区失败", err)
		}
		if r, ok := res[cmd.topic]; ok && r.Err != nil {
			return out, kafkaWrap("调整分区失败", kafkaDetail(r.Err, r.ErrMessage))
		}
		if err := res.Error(); err != nil {
			return out, kafkaWrap("调整分区失败", err)
		}
		return kafkaResult([]string{"结果"}, []string{"String"}, [][]any{{fmt.Sprintf("主题 %s 分区数已调整为 %d", cmd.topic, cmd.partitions)}}), nil
	case "ALTER_CONFIG":
		keys := make([]string, 0, len(cmd.configs))
		for k := range cmd.configs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		changes := make([]kadm.AlterConfig, 0, len(keys))
		for _, k := range keys {
			changes = append(changes, kadm.AlterConfig{Op: kadm.SetConfig, Name: k, Value: cmd.configs[k]})
		}
		res, err := s.kafka.AlterTopicConfigs(ctx, changes, cmd.topic)
		if err != nil {
			return out, kafkaWrap("修改主题配置失败", err)
		}
		for _, r := range res {
			if r.Err != nil {
				return out, kafkaWrap("修改主题配置失败", kafkaDetail(r.Err, r.ErrMessage))
			}
		}
		return kafkaResult([]string{"结果"}, []string{"String"}, [][]any{{fmt.Sprintf("已更新主题 %s 的 %d 项配置", cmd.topic, len(keys))}}), nil
	}
	return out, errors.New("不支持的 Kafka 命令")
}

type kafkaCandidate struct {
	part      int32
	offset    int64
	timestamp int64
	ts        string
	key       string
	value     string
	headers   string
}

func kafkaHeaders(hs []kgo.RecordHeader) string {
	if len(hs) == 0 {
		return ""
	}
	parts := make([]string, 0, len(hs))
	for _, h := range hs {
		parts = append(parts, kafkaText([]byte(h.Key))+": "+kafkaText(h.Value))
	}
	return kafkaText([]byte(strings.Join(parts, "\n")))
}

func (s *source) kafkaMessages(ctx context.Context, cmd kafkaCommand) (result, error) {
	out := result{Columns: []field{}, Rows: [][]any{}}
	details, err := s.kafka.ListTopics(ctx, cmd.topic)
	if err != nil {
		return out, kafkaWrap("读取主题失败", err)
	}
	d, ok := details[cmd.topic]
	if !ok {
		return out, fmt.Errorf("主题不存在：%s", cmd.topic)
	}
	if d.Err != nil {
		if kafkaMissingTopic(d.Err) {
			return out, fmt.Errorf("主题不存在：%s", cmd.topic)
		}
		return out, kafkaWrap(fmt.Sprintf("读取主题 %s 失败", cmd.topic), d.Err)
	}
	if cmd.hasPart && !slices.Contains(d.Partitions.Numbers(), int32(cmd.partition)) {
		return out, fmt.Errorf("主题 %s 不存在分区 %d", cmd.topic, cmd.partition)
	}
	starts, err := s.kafka.ListStartOffsets(ctx, cmd.topic)
	if err != nil {
		return out, kafkaWrap("读取起始偏移失败", err)
	}
	ends, err := s.kafka.ListEndOffsets(ctx, cmd.topic)
	if err != nil {
		return out, kafkaWrap("读取末端偏移失败", err)
	}
	type span struct {
		start     int64
		targetEnd int64
	}
	spans := map[int32]span{}
	assignment := map[string]map[int32]kgo.Offset{cmd.topic: {}}
	for _, p := range d.Partitions.Sorted() {
		if cmd.hasPart && int(p.Partition) != cmd.partition {
			continue
		}
		so, okStart := starts.Lookup(cmd.topic, p.Partition)
		eo, okEnd := ends.Lookup(cmd.topic, p.Partition)
		if !okStart || so.Err != nil || !okEnd || eo.Err != nil {
			return out, fmt.Errorf("无法读取主题 %s 分区 %d 的偏移范围", cmd.topic, p.Partition)
		}
		if eo.Offset <= so.Offset {
			continue
		}
		start, target := so.Offset, eo.Offset
		if cmd.from == "latest" {
			if start < eo.Offset-int64(cmd.limit) {
				start = eo.Offset - int64(cmd.limit)
			}
		} else {
			if target > start+int64(cmd.limit) {
				target = start + int64(cmd.limit)
			}
		}
		if start >= target {
			continue
		}
		spans[p.Partition] = span{start: start, targetEnd: target}
		assignment[cmd.topic][p.Partition] = kgo.NewOffset().At(start)
	}
	cols := []string{"Partition", "Offset", "Timestamp", "Key", "Value", "Headers"}
	types := []string{"Int32", "Int64", "DateTime", "String", "String", "String"}
	if len(spans) == 0 {
		return kafkaResult(cols, types, nil), nil
	}
	opts := append(slices.Clone(s.dial),
		kgo.ClientID("datadeck-messages"),
		kgo.ConsumePartitions(assignment),
		kgo.FetchMaxWait(350*time.Millisecond),
	)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return out, errors.New("无法创建临时 Kafka 读取客户端")
	}
	defer cl.Close()

	// latest keeps the newest records by timestamp; earliest keeps the oldest.
	// Ties fall back to partition and offset so repeated runs are stable.
	less := func(a, b kafkaCandidate) bool {
		if a.timestamp != b.timestamp {
			if cmd.from == "latest" {
				return a.timestamp > b.timestamp
			}
			return a.timestamp < b.timestamp
		}
		if a.part != b.part {
			return a.part < b.part
		}
		if cmd.from == "latest" {
			return a.offset > b.offset
		}
		return a.offset < b.offset
	}
	seen := make(map[int32]int64, len(spans))
	for p, sp := range spans {
		seen[p] = sp.start - 1
	}
	done := func() bool {
		for p, sp := range spans {
			if seen[p] < sp.targetEnd-1 {
				return false
			}
		}
		return true
	}
	cands := make([]kafkaCandidate, 0, cmd.limit)
	idlePolls := 0
	for !done() {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			if len(cands) > 0 {
				break
			}
			return out, ctx.Err()
		}
		errs := fetches.Errors()
		fetches.EachRecord(func(r *kgo.Record) {
			sp, ok := spans[r.Partition]
			if !ok {
				return
			}
			if r.Offset > seen[r.Partition] {
				seen[r.Partition] = r.Offset
			}
			if r.Offset < sp.start || r.Offset >= sp.targetEnd {
				return
			}
			at := r.Timestamp.UnixMilli()
			if r.Timestamp.IsZero() {
				at = 0
			}
			c := kafkaCandidate{
				part:      r.Partition,
				offset:    r.Offset,
				timestamp: at,
				key:       kafkaText(r.Key),
				value:     kafkaText(r.Value),
				headers:   kafkaHeaders(r.Headers),
			}
			if at > 0 {
				c.ts = r.Timestamp.Format(time.RFC3339Nano)
			}
			cands = append(cands, c)
			sort.Slice(cands, func(i, j int) bool { return less(cands[i], cands[j]) })
			if len(cands) > cmd.limit {
				cands = cands[:cmd.limit]
			}
		})
		if fetches.NumRecords() == 0 {
			// Compaction and transaction markers leave offset gaps, so
			// reaching the end offset must not depend on seeing every offset.
			idlePolls++
			if idlePolls >= 2 {
				break
			}
		} else {
			idlePolls = 0
		}
		if len(errs) > 0 {
			return out, kafkaWrap("读取消息失败", errs[0].Err)
		}
	}
	rows := make([][]any, 0, len(cands))
	for _, c := range cands {
		rows = append(rows, []any{c.part, c.offset, c.ts, c.key, c.value, c.headers})
	}
	return kafkaResult(cols, types, rows), nil
}
