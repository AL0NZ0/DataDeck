package main

import "slices"

// Called while the backup service still owns its active reservation.
func (s *syncService) bindSafety(j *syncJob, id string) error {
	if id == "" {
		return nil // protection disabled
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := &j.Runs[0]
	old := r.Safety
	r.Safety = append(slices.Clone(old), syncSafety{Attempt: r.Attempts, ID: id})
	if s.save() != nil {
		r.Safety = old
		return errStore
	}
	return nil
}

// Publish immutable snapshots only after persistence. Deletion already holds
// backups.mu and cannot take jobs.mu without reversing the lock order.
func (s *syncService) refreshPins() {
	pins := make(map[string]bool)
	for _, j := range s.jobs {
		if len(j.Runs) == 0 {
			continue
		}
		r := j.Runs[0]
		if r.Status == "running" || r.needsReview() {
			for _, ref := range r.Safety {
				pins[ref.ID] = true
			}
		}
	}
	for _, r := range s.writes {
		if r.pending() && r.SafetyID != "" {
			pins[r.SafetyID] = true
		}
	}
	s.pins.Store(&pins)
}

func (s *syncService) safetyPinned(id string) bool {
	if s == nil {
		return false
	}
	pins := s.pins.Load()
	return pins != nil && (*pins)[id]
}
