package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"
)

// Only a confirmed breach survives a restart. Never restore sample values,
// rate baselines, pending thresholds, delivery jobs or session identifiers.
type alertCheckpoint struct {
	Definition string    `json:"definition"`
	Since      time.Time `json:"since"`
	Fired      time.Time `json:"fired"`
	LastNotice time.Time `json:"lastNotice,omitzero"`
	Delivered  bool      `json:"delivered,omitempty"`
}

func (r alertRule) definition() string {
	r.MutedUntil = nil // muting does not end an incident
	raw, err := json.Marshal(r)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("v1:%x", sha256.Sum256(raw))
}

func (c alertCheckpoint) matches(r alertRule, now time.Time) bool {
	return r.ResumeProfile != "" && c.Definition != "" && c.Definition == r.definition() &&
		!c.Since.IsZero() && !c.Fired.Before(c.Since.Add(time.Duration(r.ForSeconds)*time.Second)) &&
		!c.Fired.After(now) && (c.LastNotice.IsZero() && !c.Delivered || !c.LastNotice.Before(c.Fired) && !c.LastNotice.After(now))
}

// Call under s.mu. Keep snapshots for other profiles that have not yet
// reconnected. A replacement run is staged before it becomes visible in runs.
func (s *alertService) checkpoints(b alertBook, replaced string) map[string]alertCheckpoint {
	out := map[string]alertCheckpoint{}
	now := time.Now()
	for _, r := range b.Rules {
		if r.ResumeProfile == "" || r.ID == replaced {
			continue
		}
		run := s.runs[r.ID]
		if run == nil {
			if c, ok := b.Open[r.ID]; ok && c.matches(r, now) {
				out[r.ID] = c
			}
			continue
		}
		if run.Fired == nil || run.Since == nil {
			continue
		}
		out[r.ID] = alertCheckpoint{Definition: r.definition(), Since: *run.Since, Fired: *run.Fired, LastNotice: run.lastNotice, Delivered: run.delivered.Equal(*run.Since)}
	}
	return out
}

// Only restore after the saved profile has connected, with the same
// fingerprint, an explicit opt-in and a matching rule definition.
func (s *alertService) profileConnected(src *source, enabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if src.Info.ProfileID == "" || s.h.get(src.Info.ID) != src {
		return
	}
	key := inspectionKey(src)
	changed := false
	for _, r := range s.book.Rules {
		if r.ResumeProfile != src.Info.ProfileID || s.runs[r.ID] != nil {
			continue
		}
		c, ok := s.book.Open[r.ID]
		if !enabled || r.Identity != key {
			if ok {
				delete(s.book.Open, r.ID)
				changed = true
			}
			continue
		}
		if r.Notify && s.bot == nil {
			continue
		}
		run := &alertRuntime{Source: src.Info.ID}
		if ok && c.matches(r, time.Now()) {
			run.Since, run.Fired, run.lastNotice = &c.Since, &c.Fired, c.LastNotice
			if c.Delivered {
				run.delivered = c.Since
			}
		} else if ok {
			changed = true
		}
		s.runs[r.ID] = run
	}
	if changed {
		_ = s.save(s.book)
	}
}
