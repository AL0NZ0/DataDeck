package main

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"unicode"

	"github.com/redis/go-redis/v9"
)

func parseRedis(line string) ([]any, bool, error) {
	var args []any
	var word strings.Builder
	var quote rune
	var escaped, started bool
	flush := func() {
		if started {
			args = append(args, word.String())
			word.Reset()
			started = false
		}
	}
	for _, r := range strings.TrimSpace(line) {
		switch {
		case r == '\r' || r == '\n' || r == 0:
			return nil, false, errors.New("每次只支持一条 Redis 命令")
		case escaped:
			switch r {
			case 'n':
				word.WriteByte('\n')
			case 't':
				word.WriteByte('\t')
			case 'r':
				word.WriteByte('\r')
			default:
				word.WriteRune(r)
			}
			escaped = false
		case r == '\\':
			escaped = true
			started = true
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				word.WriteRune(r)
			}
		case r == '"' || r == '\'':
			quote = r
			started = true
		case unicode.IsSpace(r):
			flush()
		default:
			started = true
			word.WriteRune(r)
		}
	}
	if quote != 0 || escaped {
		return nil, false, errors.New("引号或转义符未闭合")
	}
	flush()
	if len(args) == 0 {
		return nil, false, errors.New("命令不能为空")
	}
	cmd := strings.ToUpper(args[0].(string))
	args[0] = cmd
	switch cmd {
	case "PING", "GET", "MGET", "GETRANGE", "STRLEN", "TTL", "PTTL", "TYPE", "EXISTS", "DBSIZE", "INFO", "TIME", "HGET", "HMGET", "HLEN", "HEXISTS", "LLEN", "LINDEX", "SCARD", "SISMEMBER", "ZCARD", "ZSCORE", "ZRANK", "XLEN":
	case "SCAN", "HSCAN", "SSCAN", "ZSCAN":
		for i := 1; i < len(args); i++ {
			if strings.EqualFold(args[i].(string), "count") && i+1 < len(args) {
				count, err := strconv.Atoi(args[i+1].(string))
				if err != nil || count > 1000 || count < 1 {
					return nil, false, errors.New("COUNT 需在 1 到 1000 之间")
				}
			}
		}
	case "LRANGE", "ZRANGE":
		if len(args) != 4 {
			return nil, false, errors.New("请输入 key、起始位置和结束位置")
		}
		a, err1 := strconv.Atoi(args[2].(string))
		b, err2 := strconv.Atoi(args[3].(string))
		if err1 != nil || err2 != nil || a < 0 || b < a || b-a >= 1000 {
			return nil, false, errors.New("仅支持非负下标，一次最多 1000 项")
		}
	case "SET", "MSET", "DEL", "UNLINK", "EXPIRE", "PERSIST", "INCR", "DECR", "HSET", "HDEL", "LPUSH", "RPUSH", "SADD", "SREM", "ZADD", "ZREM":
		return args, true, nil
	default:
		return nil, false, errors.New("未开放此 Redis 命令，遍历键请使用 SCAN")
	}
	return args, false, nil
}

func (s *source) redisQuery(ctx context.Context, args []any, limit int, out *result) error {
	v, err := s.cache.Do(ctx, args...).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	out.Columns = []field{{Name: "value", Type: "TEXT"}}
	list, ok := v.([]any)
	if !ok {
		list = []any{v}
	}
	if strings.HasSuffix(args[0].(string), "SCAN") && len(list) == 2 {
		if items, ok := list[1].([]any); ok {
			out.Columns = []field{{Name: "next_cursor", Type: "TEXT"}, {Name: "value", Type: "TEXT"}}
			if len(items) == 0 {
				items = []any{nil}
			}
			for _, item := range items {
				if !out.add([]any{list[0], item}, limit) {
					break
				}
			}
			return nil
		}
	}
	for _, item := range list {
		if _, ok := item.([]any); ok {
			data, _ := json.Marshal(item)
			item = string(data)
		}
		if !out.add([]any{item}, limit) {
			break
		}
	}
	if len(out.Rows) == 0 && out.Truncated {
		return errors.New("结果超过 8 MiB")
	}
	return nil
}
