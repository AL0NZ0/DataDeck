package main

import (
	"context"
	"sync"
	"time"
)

// This path cannot create an order, extend approval or submit new SQL.
// A reservation conflict is terminal. Never retry a scheduled write.
func (s *changeService) dispatch(parent context.Context, now time.Time, wg *sync.WaitGroup) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.records {
		r := &s.records[i]
		if r.Status != "scheduled" || r.dispatching || r.RunAt == nil || now.Before(*r.RunAt) {
			continue
		}
		r.dispatching = true
		id := r.ID
		in := changeRequest{Source: r.Source, Action: "execute", Confirm: r.Name, Actor: r.Events[len(r.Events)-1].Actor, scheduled: true}
		when := *r.RunAt
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(parent, 60*time.Second)
			defer cancel()
			note := "错过预约时间，未执行"
			if time.Since(when) <= 30*time.Second && ctx.Err() == nil {
				if _, err := s.execute(ctx, id, in); err == nil {
					return
				}
				note = "连接或写入互斥不可用，预约未执行"
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			// Failed pre-claim, or cancelled by another request. Once claimed, the
			// ordinary execution path owns the final audit state, including unknown.
			for k, current := range s.records {
				if current.ID == id && current.Status == "scheduled" {
					current.mark("failed", "系统", note)
					if s.save(current) != nil {
						// Even with unavailable storage, this process must not retry.
						s.records[k] = current
					}
					return
				}
			}
		})
	}
}
