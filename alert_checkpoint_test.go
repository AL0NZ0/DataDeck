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
	t.Helper()
	h, _ := testSync(t, "")
	src := h.get("ops_demo")
	src.Info.ProfileID = rand.Text()
	r := testAlertRule()
	r.ID, r.ResumeProfile, r.Identity = rand.Text(), src.Info.ProfileID, inspectionKey(src)
	r.RepeatMinutes = 0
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
