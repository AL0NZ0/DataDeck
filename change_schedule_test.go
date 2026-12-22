package main

import (
	"sync"
	"testing"
	"time"
)

func TestChangeSchedule(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	s := setupChanges(t, h)
	src := h.get("sync_demo")
	const stmt = "UPDATE products SET price=199 WHERE id=2"
	id := submitFixture(t, s, src, stmt)
	at := time.Now().Add(time.Minute)
	req := changeRequest{Source: src.Info.ID, Action: "schedule", Actor: "operator", Confirm: src.Info.Name, RunAt: &at}
	if _, err = s.review(id, req); err == nil {
		t.Fatal("scheduled without approval")
	}
	approveFixture(t, s, id)
	for _, bad := range []time.Time{time.Now().Add(-time.Minute), time.Now().Add(time.Hour)} {
		req.RunAt = &bad
		if _, err = s.review(id, req); err == nil {
			t.Fatal("invalid schedule")
		}
	}
	req.RunAt = &at
	req.Confirm = "wrong"
	if _, err = s.review(id, req); err == nil {
		t.Fatal("invalid confirmation")
	}
	req.Confirm = src.Info.Name
	if _, err = s.review(id, req); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	s.dispatch(t.Context(), time.Now(), &wg)
	wg.Wait()
	if s.records[0].Status != "scheduled" {
		t.Fatal("premature execution")
	}
	manual := req
	manual.Action = "execute"
	if _, err = s.execute(t.Context(), id, manual); err == nil {
		t.Fatal("manual execution stole schedule")
	}
	if _, err = s.review(id, changeRequest{Actor: "operator", Action: "cancel"}); err != nil {
		t.Fatal(err)
	}
	s.dispatch(t.Context(), at, &wg)
	wg.Wait()
	if s.records[0].Status != "cancelled" {
		t.Fatal("ran after cancel")
	}

	// Advance the reservation in the fixture, without relying on sleeps.
	for _, delay := range []time.Duration{-time.Minute, -time.Second} {
		id = submitFixture(t, s, src, stmt)
		approveFixture(t, s, id)
		if _, err = s.review(id, req); err != nil {
			t.Fatal(err)
		}
		due := time.Now().Add(delay)
		s.records[0].RunAt = &due
		s.dispatch(t.Context(), time.Now(), &wg)
		s.dispatch(t.Context(), time.Now(), &wg)
		wg.Wait()
		r := s.records[0]
		if delay == -time.Minute {
			if r.Status != "failed" || r.Backup != "" {
				t.Fatal("late execution")
			}
			continue
		}
		if r.Status != "success" || r.Affected != 1 || r.Backup == "" || r.statement != "" {
			t.Fatal("invalid result", r.Status)
		}
		claims := 0
		for _, e := range r.Events {
			if e.Status == "running" {
				claims++
			}
		}
		if claims != 1 {
			t.Fatal("expected one execution", claims)
		}
	}
	id = submitFixture(t, s, src, "DELETE FROM products WHERE id=2")
	approveFixture(t, s, id)
	if _, err = s.review(id, req); err != nil {
		t.Fatal(err)
	}
	loaded, err := newChanges(h, s.path)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := loaded.find(id); err != nil || r.Status != "expired" || r.statement != "" {
		t.Fatal("scheduled write survived restart")
	}
}
