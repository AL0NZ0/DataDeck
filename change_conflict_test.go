package main

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func rollbackPreviewFixture(t *testing.T) (*changeService, *source, changeOrder, changeRequest) {
	t.Helper()
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.close)
	c := setupChanges(t, h)
	dst := h.get("sync_demo")
	id := submitFixture(t, c, dst, "UPDATE products SET price=347 WHERE id=1")
	approveFixture(t, c, id)
	req := changeRequest{Source: dst.Info.ID, Confirm: dst.Info.Name, Actor: "operator", Action: "execute"}
	result, err := c.execute(t.Context(), id, req)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := c.prepareRollback(t.Context(), id, req)
	if err != nil {
		t.Fatal(err)
	}
	req.Token, req.Action = plan.(restorePreview).Token, "rollback"
	return c, dst, result.(changeOrder), req
}

func TestChangeConflictRevokesAuthorizations(t *testing.T) {
	c, dst, previous, rollback := rollbackPreviewFixture(t)
	s := c.h.jobs
	pending := submitFixture(t, c, dst, "UPDATE products SET price=351 WHERE id=2")
	approved := submitFixture(t, c, dst, "UPDATE products SET price=348 WHERE id=2")
	approveFixture(t, c, approved)
	scheduled := submitFixture(t, c, dst, "UPDATE products SET price=349 WHERE id=3")
	approveFixture(t, c, scheduled)
	at := time.Now().Add(time.Minute)
	req := changeRequest{Source: dst.Info.ID, Confirm: dst.Info.Name, Actor: "operator", Action: "schedule", RunAt: &at}
	if _, err := c.review(scheduled, req); err != nil {
		t.Fatal(err)
	}
	other := submitFixture(t, c, dst, "INSERT INTO customers (id, name) VALUES (42,'fixture')")
	approveFixture(t, c, other)

	// No data actually changed: the original digests still match. Only
	// authorization revocation can prevent replay once review clears the guard.
	tables := []selection{{Name: "products"}}
	if err := s.reserveWrite(dst, tables...); err != nil {
		t.Fatal(err)
	}
	_, err := s.trackedWrite(t.Context(), c.h.get("shop_demo"), dst, "data", tables, func() (int, error) { return 0, errWriteUnknown })
	s.releaseChange()
	if !errors.Is(err, errWriteUnknown) || !errors.Is(s.guardWrite(dst, tables), errPendingDirect) {
		t.Fatal("missing guard after uncertain repair")
	}
	for _, id := range []string{pending, approved, scheduled} {
		if r, err := c.find(id); err != nil || r.Status != "expired" || r.RunAt != nil || r.statement != "" {
			t.Error("conflicting authorization still active", r.Status, err)
		}
	}
	if _, err := c.prepareRollback(t.Context(), previous.ID, req); !errors.Is(err, errPendingDirect) {
		t.Fatalf("preview granted while blocked: %v", err)
	}
	b := c.h.backups
	b.mu.Lock()
	pinned := b.pinned(previous.Backup)
	b.mu.Unlock()
	if pinned {
		t.Error("revoked preview still protects the original archive")
	}
	if err = s.reviewConflicts(func() error {
		r := s.writes[0]
		next, err := reviewWrite(s.writes, r.ID, "admin", writeReviewInput{Version: r.Version, Confirm: r.TargetName, Outcome: "rolled_back", Note: "verified fixture"})
		if err != nil {
			return err
		}
		return s.saveWrites(next)
	}); err != nil {
		t.Fatal(err)
	}
	if err = s.guardWrite(dst, tables); err != nil {
		t.Fatal(err)
	}
	// Advance any surviving schedule without sleeping or touching the system clock.
	due := time.Now().Add(-time.Second)
	for i := range c.records {
		if r := &c.records[i]; r.ID == scheduled && r.RunAt != nil {
			r.RunAt = &due
		}
	}
	var wg sync.WaitGroup
	c.dispatch(t.Context(), time.Now(), &wg)
	wg.Wait()
	if r, err := c.find(scheduled); err != nil || r.Backup != "" {
		t.Fatal("old schedule attempted execution", err)
	}
	req.Action, req.RunAt = "execute", nil
	if _, err = c.execute(t.Context(), approved, req); err == nil {
		t.Fatal("review rearmed approval")
	}
	if _, err = c.execute(t.Context(), previous.ID, rollback); err == nil {
		t.Fatal("review rearmed stale rollback ticket")
	}
	if r, err := c.find(previous.ID); err != nil || r.Status != "success" {
		t.Fatal("revocation changed the original outcome", r.Status, err)
	}
	countRows(t, dst, "SELECT count(*) FROM products WHERE id=1 AND price=347", 1)
	if _, err = c.execute(t.Context(), other, req); err != nil {
		t.Fatal("unrelated approval revoked", err)
	}
	if _, err = c.prepareRollback(t.Context(), previous.ID, req); err != nil {
		t.Fatal("fresh preview after review", err)
	}
}

func TestChangeRollbackPreviewProtectsArchiveUntilExpiry(t *testing.T) {
	c, _, order, _ := rollbackPreviewFixture(t)
	b := c.h.backups
	if err := b.fileAction(order.Backup, "delete"); err == nil {
		t.Fatal("deleted the backup of a valid rollback preview")
	}
	c.records[0].rollback.expires = time.Now().Add(-time.Second)
	if err := b.fileAction(order.Backup, "delete"); err != nil {
		t.Fatal("expired preview still protects its backup", err)
	}
}

func TestChangePreviewReservation(t *testing.T) {
	c, dst, order, _ := rollbackPreviewFixture(t)
	r, _, err := c.beginPreview(order.ID, dst, "building")
	if err != nil || !r.rollback.expires.IsZero() || !c.changePinned(order.Backup) {
		t.Fatal("missing reservation during preview", err)
	}
	// A preview under construction must not permit an early claim.
	req := changeRequest{Action: "rollback", Source: dst.Info.ID, Confirm: order.Name, Token: "building"}
	if _, err := c.claim(order.ID, req, dst); !errors.Is(err, errChangeStatus) {
		t.Fatal("claimed preview before validation", err)
	}
	c.path = ""
	for i := 0; i < 500; i++ {
		if err := c.save(changeRecord{changeOrder: changeOrder{ID: fmt.Sprint(i), Status: "success"}}); err != nil {
			t.Fatal(err)
		}
	}
	if len(c.records) != 500 || !c.changePinned(order.Backup) {
		t.Fatal("preview evicted under history pressure")
	}
	if _, err := dst.writer.Exec("UPDATE products SET price=352 WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.prepareRollback(t.Context(), order.ID, req); err == nil || c.changePinned(order.Backup) {
		t.Fatal("failed preview did not release the pin")
	}
}
