package main

import (
	"context"
	"slices"
	"sync"
	"time"
)

// Multiple thresholds on the same (vhost, queue) share a single GET. Keep
// slow queues from consuming every slot for the whole alert sampling period.
func rabbitScopeSamples(ctx context.Context, src *source, scopes []alertScope) map[alertScope]scopeReading {
	if src == nil || src.rabbit == nil || ctx.Err() != nil {
		return nil
	}
	var targets []alertScope
	for _, a := range scopes {
		if !slices.Contains(targets, a) {
			if len(targets) == maxAlertTargets {
				return nil
			}
			targets = append(targets, a)
		}
	}
	out := make(map[alertScope]scopeReading, len(targets))
	var mu sync.Mutex
	var wg sync.WaitGroup
	slots := make(chan struct{}, 3)
	for _, a := range targets {
		wg.Go(func() {
			select {
			case <-ctx.Done():
				return
			case slots <- struct{}{}:
				defer func() { <-slots }()
			}
			reading := rabbitQueueReading(ctx, src.rabbit, a)
			mu.Lock()
			out[a] = reading
			mu.Unlock()
		})
	}
	wg.Wait()
	return out
}

func rabbitQueueReading(ctx context.Context, c *rabbitConn, a alertScope) scopeReading {
	path, err := rabbitQueuePath(a.VHost, a.Queue)
	if err != nil {
		return scopeReading{Issue: "请核对 RabbitMQ 的 vhost 与队列名称"}
	}
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	// Request counters and the exact identity only, never message bodies or
	// individual consumer details. A redirect or stale name must not silently
	// turn a different vhost's queue into this rule's measurement.
	var q rabbitQueue
	if err := c.get(ctx, path+"?columns=vhost,name,state,consumers,messages_ready,messages_unacknowledged", &q); err != nil {
		return scopeReading{Issue: rabbitExplainError(err, "RabbitMQ 队列不存在或不可见，请核对 vhost 和队列名称").Error()}
	}
	if q.VHost != a.VHost || q.Name != a.Queue {
		return scopeReading{Issue: "RabbitMQ 返回的 vhost 或队列名称与监控对象不符"}
	}
	switch q.State {
	case "down", "crashed", "stopped", "terminated":
		return scopeReading{Issue: "RabbitMQ 队列不可用，请检查所属节点和副本状态"}
	}
	r := scopeReading{Values: make(map[string]float64, 4)}
	for key, count := range map[string]rabbitCount{
		"queueReady":     q.MessagesReady,
		"queueUnacked":   q.MessagesUnacknowledged,
		"queueConsumers": q.Consumers,
		// A rule explicitly names the DLQ. Do not guess routes from names
		// or exchange configuration, or substitute a cluster-wide count.
		"queueDeadLetters": q.MessagesReady.plus(q.MessagesUnacknowledged),
	} {
		if count.valid {
			r.Values[key] = float64(count.n)
		} else {
			r.Issue = "RabbitMQ 队列统计不完整，请检查监控权限和统计配置"
		}
	}
	return r
}
