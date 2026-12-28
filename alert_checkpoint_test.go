package main

import (
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func checkpointFixture(t *testing.T, delivered bool) (*alertService, *source, alertRule) {
	return checkpointFixtureWithRepeat(t, delivered, 0)
}

func checkpointFixtureWithRepeat(t *testing.T, delivered bool, repeat int) (*alertService, *source, alertRule) {
	t.Helper()
	h, _ := testSync(t, "")
	src := h.get("ops_demo")
	src.Info.ProfileID = rand.Text()
	r := testAlertRule()
	r.ID, r.ResumeProfile, r.Identity = rand.Text(), src.Info.ProfileID, inspectionKey(src)
	r.RepeatMinutes = repeat
	since := time.Now().UTC().Add(-2 * time.Minute)
	at := since.Add(20 * time.Second)
	old := &alertRuntime{Source: "old-session", Since: &since, Fired: &at, lastNotice: at}
	e := r.event(old, at, "firing")
	if delivered {
		old.delivered = since
		e.Delivery = "sent"
	}
	path := filepath.Join(t.TempDir(), "alerts")
	writer := &alertService{path: path, runs: map[string]*alertRuntime{r.ID: old}}
	if err := writer.save(alertBook{Rules: []alertRule{r}, Events: []alertEvent{*e}}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(raw), "old-session") {
		t.Fatal("bad checkpoint")
	}
	// A pre-checkpoint reader can still recover rules and events.
	var legacy struct {
		Rules  []alertRule
		Events []alertEvent
	}
	if json.Unmarshal(raw, &legacy) != nil || len(legacy.Rules) != 1 || len(legacy.Events) != 1 {
		t.Fatal("incompatible snapshot")
	}
	s, err := newAlertService(h, path)
	if err != nil {
		t.Fatal(err)
	}
	s.stop() // drive readings deterministically; no delivery worker
	s.bot = &dingTalkNotifier{}
	return s, src, r
}

func TestAlertCheckpointMutedReminder(t *testing.T) {
	s, src, r := checkpointFixtureWithRepeat(t, true, 1)
	s.profileConnected(src, true)
	run := s.runs[r.ID]
	if run == nil || run.Since == nil || !run.delivered.Equal(*run.Since) {
		t.Fatal("fixture did not restore the successful firing")
	}
	since := *run.Since
	sample := newLiveSnapshot()
	sample.Values["latency"] = 80
	e := r.evaluate(run, sample)
	if e == nil || e.Action != "reminder" || e.Delivery != "pending" {
		t.Fatal("expected a pending reminder")
	}
	e.owner = run
	e.recordDelivery(sample.At, &dingFailure{local: true, wait: time.Minute})
	s.book.add(*e)
	if _, err := s.update(r.ID, "mute", alertInput{}, 15); err != nil {
		t.Fatal(err)
	}
	if batch := s.nextDelivery(time.Now()); len(batch) != 0 || s.book.Events[0].Delivery != "muted" {
		t.Fatal("queued reminder was not cancelled")
	}
	c := s.book.Open[r.ID]
	if !c.matches(s.book.Rules[0], time.Now()) || !c.Delivered || run.lastNotice.IsZero() {
		t.Fatal("muting a reminder invalidated the acknowledged incident")
	}

	restarted, err := newAlertService(s.h, s.path)
	if err != nil {
		t.Fatal(err)
	}
	restarted.stop()
	restarted.bot = &dingTalkNotifier{}
	restarted.profileConnected(src, true)
	if _, err := restarted.update(r.ID, "unmute", alertInput{}, 0); err != nil {
		t.Fatal(err)
	}
	run = restarted.runs[r.ID]
	if run == nil || run.Fired == nil || !run.delivered.Equal(since) {
		t.Fatal("restart lost the original firing or receipt")
	}
	sample.At = sample.At.Add(alertPeriod)
	if r.evaluate(run, sample) != nil {
		t.Fatal("restart repeated the alert")
	}
	sample.At = sample.At.Add(alertPeriod)
	sample.Values["latency"] = 0
	e = r.evaluate(run, sample)
	if e == nil || e.Action != "recovered" || !e.Since.Equal(since) {
		t.Fatal("missing recovery for the original incident")
	}
	e.owner = run
	restarted.book.add(*e)
	batch := restarted.nextDelivery(sample.At)
	if len(batch) != 1 || batch[0].ID != e.ID {
		t.Fatal("recovery suppressed after muting a reminder")
	}
	restarted.completeDelivery(batch, sample.At, nil)
	sample.At = sample.At.Add(alertPeriod)
	if r.evaluate(run, sample) != nil || len(restarted.nextDelivery(sample.At)) != 0 ||
		restarted.book.Events[0].Delivery != "sent" || len(restarted.book.Open) != 0 {
		t.Fatal("recovery not delivered exactly once")
	}
}

func TestAlertCheckpointRecovery(t *testing.T) {
	for _, delivered := range []bool{false, true} {
		s, src, r := checkpointFixture(t, delivered)
		if _, err := s.update(r.ID, "mute", alertInput{}, 15); err != nil {
			t.Fatal(err)
		}
		if _, err := s.update(r.ID, "unmute", alertInput{}, 0); err != nil {
			t.Fatal(err)
		}
		s.profileConnected(src, true)
		run := s.runs[r.ID]
		if run == nil || run.Fired == nil || run.Last != nil || run.Value != nil || run.Source != src.Info.ID || !run.Since.Equal(s.book.Events[0].Since) {
			t.Fatal("lost incident or reused a stale sample")
		}
		if !delivered && s.book.Events[0].Delivery != "interrupted" {
			t.Fatal("replayed pending delivery")
		}
		sample := newLiveSnapshot()
		if r.evaluate(run, sample) != nil || run.Fired == nil {
			t.Fatal("missing sample closed alert")
		}
		sample.At = sample.At.Add(alertPeriod)
		sample.Values["latency"] = 100
		if r.evaluate(run, sample) != nil {
			t.Fatal("duplicate firing")
		}
		sample.At = sample.At.Add(alertPeriod)
		sample.Values["latency"] = 0
		e := r.evaluate(run, sample)
		if e == nil || e.Action != "recovered" {
			t.Fatal("missing recovery")
		}
		e.owner = run
		s.checkDelivery(e, sample.At)
		if (e.Delivery == "pending") != delivered {
			t.Fatal("unexpected recovery notification")
		}
		if err := s.save(s.book); err != nil || len(s.book.Open) != 0 {
			t.Fatal("kept a recovered incident")
		}
	}
}

func TestAlertCheckpointGuards(t *testing.T) {
	for _, mode := range []string{"opt-out", "identity", "profile", "rule", "version", "future", "bot", "legacy", "pause", "edit", "disconnect", "delete"} {
		t.Run(mode, func(t *testing.T) {
			s, src, r := checkpointFixture(t, true)
			c := s.book.Open[r.ID]
			switch mode {
			case "identity":
				s.book.Rules[0].Identity = "changed"
			case "profile":
				src.Info.ProfileID = rand.Text()
			case "rule":
				s.book.Rules[0].Threshold++
			case "version":
				c.Definition = "v0"
				s.book.Open[r.ID] = c
			case "future":
				c.Fired = time.Now().Add(time.Hour)
				s.book.Open[r.ID] = c
			case "bot":
				s.bot = nil
			case "legacy":
				s.book.Open = nil
			}
			s.profileConnected(src, mode != "opt-out")
			run := s.runs[r.ID]
			switch mode {
			case "opt-out", "identity", "profile", "bot":
				if run != nil {
					t.Fatal("resumed without identity, consent or notifier")
				}
			case "legacy", "rule", "version", "future":
				if run == nil || run.Fired != nil || run.Since != nil {
					t.Fatal("accepted stale checkpoint")
				}
			default:
				if run == nil || run.Fired == nil {
					t.Fatal("fixture did not resume")
				}
				if mode == "disconnect" {
					s.disconnect(src.Info.ID)
				} else {
					if _, err := s.update(r.ID, mode, alertInput{alertConfig: r.alertConfig, Source: src.Info.ID, Enabled: true}, 0); err != nil {
						t.Fatal(err)
					}
				}
				if len(s.book.Open) != 0 || s.book.Events[0].Action != "ended" {
					t.Fatal("old incident retained")
				}
			}
		})
	}
}
