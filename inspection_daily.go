package main

import (
	"context"
	"fmt"
	"time"
)

type inspectionHealth struct {
	Score    int `json:"score"`
	Critical int `json:"critical"`
	Warning  int `json:"warning"`
	Missing  int `json:"missing"`
}

func scoreInspection(items []inspectionItem) inspectionHealth {
	h := inspectionHealth{Score: 100}
	for _, v := range items {
		switch v.Status {
		case "critical":
			h.Critical++
			h.Score -= 30
			if v.Name == "连接探测" {
				h.Score = 0
			}
		case "warning":
			h.Warning++
			h.Score -= 10
		case "unavailable":
			h.Missing++
			h.Score -= 5
		}
	}
	h.Score = max(0, h.Score)
	return h
}
func sharedBot(h *hub) *dingTalkNotifier {
	if h.jobs != nil {
		bot, _ := h.jobs.notifier.(*dingTalkNotifier)
		return bot
	}
	return nil
}

// Only server-generated identifiers, counters and fixed labels leave the host.
func (s *inspectionService) daily(ctx context.Context, src *source, r *inspectionReport) {
	key := inspectionKey(src)[:12]
	m := r.Health
	msg := fmt.Sprintf("DataDeck 巡检日报\n连接编号 %s · %s\n健康分 %d/100\n异常 %d · 关注 %d · 未采集 %d\n巡检时间 %s", key, src.Info.Kind, m.Score, m.Critical, m.Warning, m.Missing, r.Started.Format(time.RFC3339))
	if s.bot.send(ctx, msg) != nil {
		r.Delivery = "failed"
	} else {
		r.Delivery = "sent"
	}
}
