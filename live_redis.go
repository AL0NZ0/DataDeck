package main

import (
	"cmp"
	"context"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// No SLOWLOG GET, MONITOR or key reads. Command statistics contain
// aggregate timings by command name, not arguments or client addresses.
func sampleRedis(ctx context.Context, src *source, r *liveSnapshot) {
	sections := []string{"server", "clients", "stats", "memory"}
	if r.mode == sampleInteractive || r.mode == sampleHistory {
		sections = append(sections, "commandstats")
	}
	raw, err := src.cache.Info(ctx, sections...).Result()
	if err == nil {
		redisLiveStats(raw, r)
	} else {
		r.Issues["metrics"] = "未能读取 INFO，请检查 Redis 版本、权限或超时"
		r.Issues["slow"] = "无法读取 INFO commandstats"
	}
	if n, err := src.cache.Do(ctx, "SLOWLOG", "LEN").Int64(); err == nil {
		r.Values["slowTotal"] = float64(n)
	} else {
		r.Issues["metrics"] += " 慢日志条数不可用，请检查 SLOWLOG LEN 权限"
	}
	if r.mode != sampleInteractive {
		return
	}
	n, ok := r.Values["connections"]
	if !ok || n > 1000 {
		r.Issues["sessions"] = "连接总数未知或超过 1000，已跳过 CLIENT LIST"
		return
	}
	// CLIENT LIST has no LIMIT. Avoid it for large instances, discard
	// addresses, names and user fields immediately and cap displayed rows.
	clients, err := src.cache.Do(ctx, "CLIENT", "LIST", "TYPE", "NORMAL").Text()
	if err != nil {
		r.Issues["sessions"] = "无法读取普通客户端列表，请检查 CLIENT LIST 权限"
		return
	}
	redisLiveSessions(clients, r)
}

func redisLiveStats(raw string, r *liveSnapshot) {
	fields := map[string]string{}
	for line := range strings.SplitSeq(raw, "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok {
			continue
		}
		if strings.HasPrefix(k, "cmdstat_") {
			cmd := redisCommandLabel(strings.TrimPrefix(k, "cmdstat_"))
			if cmd == "OTHER" || cmd == "CLIENT|LIST" || cmd == "INFO" || cmd == "PING" || cmd == "SLOWLOG|LEN" {
				continue
			}
			var calls, usec uint64
			var valid bool
			for part := range strings.SplitSeq(v, ",") {
				name, raw, _ := strings.Cut(part, "=")
				n, err := strconv.ParseUint(raw, 10, 64)
				if err != nil {
					continue
				}
				switch name {
				case "calls":
					calls = n
				case "usec":
					usec = n
					valid = true
				}
			}
			if calls > 0 && valid {
				ms := float64(usec) / 1000
				r.Slow = append(r.Slow, liveStatement{SQL: cmd, Calls: calls, AvgMs: ms / float64(calls), TotalMs: ms, MaxMs: -1})
			}
		} else {
			fields[k] = v
		}
	}
	sortLiveStatements(r)
	number := func(key string) (uint64, bool) {
		n, err := strconv.ParseUint(fields[key], 10, 64)
		return n, err == nil
	}
	if r.mode == sampleHistory {
		if n, ok := number("maxmemory"); ok {
			r.Values["capacityLimit"] = float64(n) // Zero explicitly means unlimited.
		}
	}
	for key, name := range map[string]string{"connected_clients": "connections", "maxclients": "maxConnections", "blocked_clients": "blocked", "used_memory": "memory"} {
		if n, ok := number(key); ok {
			r.Values[name] = float64(n)
		} else {
			r.Issues["metrics"] = "INFO 中部分指标缺失"
		}
	}
	if n, ok := number("total_commands_processed"); ok {
		r.Counters["qps"] = n
	}
	r.Uptime, _ = number("uptime_in_seconds")
	r.Epoch = fields["run_id"]
	hits, hasHits := number("keyspace_hits")
	misses, hasMisses := number("keyspace_misses")
	if hasHits && hasMisses && hits+misses > 0 {
		r.Values["cacheHit"] = 100 * float64(hits) / float64(hits+misses)
	}
}

var redisCommandName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_|.-]{0,63}$`)

func redisCommandLabel(cmd string) string {
	if !redisCommandName.MatchString(cmd) {
		return "OTHER"
	}
	return strings.ToUpper(cmd)
}
func redisLiveSessions(raw string, r *liveSnapshot) {
	for line := range strings.SplitSeq(raw, "\n") {
		row := liveSession{State: "普通", Seconds: -1}
		for pair := range strings.SplitSeq(strings.TrimSpace(line), " ") {
			k, v, _ := strings.Cut(pair, "=")
			switch k {
			case "id":
				if _, err := strconv.ParseUint(v, 10, 64); err == nil {
					row.ID = v
				}
			case "idle":
				if n, err := strconv.ParseUint(v, 10, 64); err == nil {
					row.Seconds = float64(n)
				}
			case "flags":
				if strings.Contains(v, "b") {
					row.State = "阻塞"
					row.Wait = "等待命令返回"
				}
			case "cmd":
				row.SQL = redisCommandLabel(v)
			}
		}
		if row.ID != "" && row.SQL != "CLIENT|LIST" {
			r.Sessions = append(r.Sessions, row)
		}
	}
	slices.SortStableFunc(r.Sessions, func(a, b liveSession) int {
		if a.Wait != b.Wait {
			return cmp.Compare(b.Wait, a.Wait)
		}
		return cmp.Compare(a.Seconds, b.Seconds)
	})
	if len(r.Sessions) > 100 {
		r.Sessions = r.Sessions[:100]
		r.Issues["sessions"] = "仅展示前 100 个客户端，阻塞优先"
	}
}
