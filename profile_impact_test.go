package main

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestProfileImpactHTTP(t *testing.T) {
	h := &hub{}
	base := filepath.Join(t.TempDir(), "state")
	if err := startProfiles(h, base); err != nil {
		t.Fatal(err)
	}
	defer h.close()
	secret := rand.Text()
	var err error
	h.team, err = newTeam(base+".team.sqlite", secret, true)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	admin := teamSignIn(t, app, "admin", secret)
	another := teamSignIn(t, app, "admin", secret)
	p := sampleProfile()
	saved, err := h.profiles.edit("", profileEdit{profile: p})
	if err != nil || saved.Version == "" {
		t.Fatal("missing asset version")
	}
	key := bindingForProfile(saved.profile).grant
	observer := teamEdit{Name: "reader", Role: "observer", Password: rand.Text(), Grants: []string{key}}
	admin.request(t, app, "POST", "/api/team/users", observer, 200)
	reader := teamSignIn(t, app, observer.Name, observer.Password)
	path := "/api/profiles/" + saved.ID
	check := path + "/impact"
	edit := profileEdit{profile: saved.profile, Version: saved.Version}
	edit.Environment = "dev"
	type request struct {
		profileEdit
		Action string `json:"action"`
	}
	preview := func(in profileEdit, action string, items int) string {
		t.Helper()
		raw := admin.request(t, app, "POST", check, request{in, action}, 200)
		var impact profileImpact
		if raw.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(raw.Body.Bytes(), &impact) != nil || len(impact.Items) != items || impact.Token == "" || !impact.Expires.After(time.Now()) || time.Until(impact.Expires) > 5*time.Minute {
			t.Fatal("bad preview")
		}
		if items > 0 && (impact.Items[0].Kind != "成员授权" || impact.Items[0].Name != observer.Name) {
			t.Fatal("missing grant impact")
		}
		for _, s := range []string{key, p.Password, p.Host, p.Database, admin.id} {
			if strings.Contains(raw.Body.String(), s) {
				t.Fatal("sensitive preview")
			}
		}
		return impact.Token
	}
	testMember{}.request(t, app, "POST", check, request{edit, "edit"}, 401)
	reader.request(t, app, "POST", check, request{edit, "edit"}, 403)
	reader.request(t, app, "DELETE", path, nil, 403)
	admin.request(t, app, "POST", check, request{edit, "unknown"}, 400)
	admin.request(t, app, "PUT", path, edit, 409)
	admin.request(t, app, "DELETE", path, nil, 409)
	// Bind both sessions, the action and the full replacement including credentials.
	token := preview(edit, "edit", 1)
	in := edit
	in.Token = token
	another.request(t, app, "PUT", path, in, 409)
	admin.request(t, app, "PUT", path, in, 409)
	in.Token = preview(edit, "edit", 1)
	in.Password = rand.Text()
	admin.request(t, app, "PUT", path, in, 409)
	admin.request(t, app, "DELETE", path, map[string]string{"token": preview(edit, "edit", 1)}, 409)
	in = edit
	in.Token = preview(edit, "edit", 1)
	ticket := h.profiles.reviews[in.Token]
	ticket.expires = time.Now().Add(-time.Second)
	h.profiles.reviews[in.Token] = ticket
	admin.request(t, app, "PUT", path, in, 409)
	if current := h.profiles.list()[0]; current.Version != saved.Version || current.Environment != p.Environment {
		t.Fatal("preview or stale request mutated the record")
	}
	// A concurrent harmless metadata change invalidates both an old form and
	// a submitted ticket, even when the caller omits the optional version.
	in = edit
	in.Token = preview(edit, "edit", 1)
	in.Version = ""
	metadata := saved.profile
	metadata.Owner = "changed"
	admin.request(t, app, "PUT", path, metadata, 200)
	admin.request(t, app, "PUT", path, in, 409)
	admin.request(t, app, "POST", check, request{edit, "edit"}, 409)
	admin.request(t, app, "DELETE", path, map[string]string{"version": saved.Version}, 409)
	edit.Version = h.profiles.list()[0].Version
	edit.Token = preview(edit, "edit", 1)
	admin.request(t, app, "PUT", path, edit, 200)
	if h.profiles.list()[0].Environment != "dev" {
		t.Fatal("confirmed update was not applied")
	}
	edit.Version = ""
	admin.request(t, app, "PUT", path, edit, 409)
	// Restoring the old configuration reactivates a grant. Both directions
	// must be reviewed; the persisted grant must not be silently rewritten.
	revert := profileEdit{profile: saved.profile}
	admin.request(t, app, "PUT", path, revert, 409)
	revert.Token = preview(revert, "edit", 1)
	admin.request(t, app, "PUT", path, revert, 200)
	confirm := map[string]string{"token": preview(profileEdit{}, "delete", 1)}
	admin.request(t, app, "DELETE", path, confirm, 200)
	if len(h.profiles.list()) != 0 {
		t.Fatal("confirmed deletion failed")
	}
	audit := admin.request(t, app, "GET", "/api/team/audit", nil, 200).Body.String()
	if !strings.Contains(audit, "/impact") || !strings.Contains(audit, saved.ID) || strings.Contains(audit, p.Password) || strings.Contains(audit, key) || strings.Contains(audit, confirm["token"]) {
		t.Fatal("unexpected audit content")
	}
}

func TestProfileImpactChangedDependencies(t *testing.T) {
	h := &hub{alerts: &alertService{}}
	if err := startProfiles(h, ""); err != nil {
		t.Fatal(err)
	}
	r := h.profiles
	defer r.stop()
	saved, err := r.edit("", profileEdit{profile: sampleProfile()})
	if err != nil {
		t.Fatal(err)
	}
	view := func(count int) profileEdit {
		t.Helper()
		var result profileImpact
		if err := r.removeProfile(saved.ID, profileEdit{}, &result); err != nil || len(result.Items) != count {
			t.Fatal("preview failed")
		}
		return profileEdit{Token: result.Token}
	}
	reject := func(in profileEdit) {
		t.Helper()
		if err := r.removeProfile(saved.ID, in, nil); !errors.Is(err, errProfileReview) {
			t.Fatal("stale delete accepted")
		}
	}
	before := view(0)
	h.alerts.book.Rules = []alertRule{{alertConfig: alertConfig{Name: "availability"}, ID: "rule", Identity: bindingForProfile(saved.profile).inspection}}
	reject(before)
	reject(profileEdit{})
	before = view(1)
	h.alerts.book.Rules[0].Threshold++
	reject(before)
	before = view(1)
	h.alerts.book.Rules = nil
	reject(before)
	if err := r.remove(saved.ID); err != nil {
		t.Fatal("legacy request without dependencies was rejected")
	}
}

func TestProfileImpactIdentities(t *testing.T) {
	p := sampleProfile()
	p.ID = rand.Text()
	p.Environment = "dev"
	p.Writable = true
	p.RestoreAlerts = true
	b := bindingForProfile(p)
	h := &hub{
		alerts: &alertService{book: alertBook{Rules: []alertRule{{ID: "rule", ResumeProfile: p.ID, Identity: b.inspection}, {ID: "other", SourceName: p.Name, Identity: "wrong"}}}},
		jobs: &syncService{jobs: []*syncJob{
			{jobData: jobData{ID: "sync-a", SourceName: p.Name}, SourceIdentity: b.identity},
			{jobData: jobData{ID: "sync-b", TargetName: p.Name, Runs: []syncRecord{{Status: "interrupted"}}}, TargetIdentity: b.identity},
			{jobData: jobData{ID: "other", SourceName: p.Name}, SourceIdentity: "wrong"},
		}},
		backups:    &backupService{backupCatalog: backupCatalog{Plans: []backupPlan{{SourceName: p.Name, Identity: b.identity}, {SourceName: "other", Identity: b.identity}}}},
		automation: &automationService{jobs: []*storedAutomation{{SourceKey: b.history}, {TargetKey: b.history}, {TargetKey: "wrong"}}},
		changes: &changeService{records: []changeRecord{
			{Identity: b.history, changeOrder: changeOrder{Status: "scheduled"}},
			{Identity: b.history, changeOrder: changeOrder{Status: "success", Backup: "held"}},
			{Identity: b.history, changeOrder: changeOrder{Status: "unknown"}},
			{Identity: b.history, changeOrder: changeOrder{Status: "success"}},
			{Identity: "other", changeOrder: changeOrder{Status: "pending"}},
		}},
		performance: &performanceService{enabled: map[string]bool{b.history: true}},
		inspection:  &inspectionService{dir: t.TempDir(), states: map[string]*inspectionState{}},
	}
	if err := saveInspectionFile(h.inspection.file(b.inspection), inspectionHistory{At: "09:00", Reports: []inspectionReport{}}); err != nil {
		t.Fatal(err)
	}
	items, _ := h.profileDependencies(p, profile{})
	var kinds []string
	for _, item := range items {
		if item.ID == "other" || item.Effect == "" {
			t.Fatal("mismatched identity or missing effect")
		}
		kinds = append(kinds, item.Kind)
	}
	if !slices.Equal(kinds, []string{"告警规则", "同步源", "同步目标", "备份计划", "自动化源", "自动化目标", "变更工单", "变更工单", "变更工单", "性能采样", "巡检"}) || len(h.inspection.states) != 0 {
		t.Fatalf("unexpected dependencies: %v", kinds)
	}
	next := p
	next.RestoreAlerts = false
	items, _ = h.profileDependencies(p, next)
	if len(items) != 1 || items[0].Kind != "告警规则" {
		t.Fatal("alert opt-in affected unrelated tasks")
	}
	next = p
	next.Writable = false
	items, _ = h.profileDependencies(p, next)
	if !slices.ContainsFunc(items, func(v profileDependency) bool {
		return v.Kind == "同步目标" && strings.Contains(v.Effect, "只读") && strings.Contains(v.Effect, "待核实")
	}) {
		t.Fatal("target write or review requirement was missed")
	}
}

func TestProfileImpactDormantTeamGrants(t *testing.T) {
	h := &hub{}
	if err := startProfiles(h, ""); err != nil {
		t.Fatal(err)
	}
	defer h.profiles.stop()
	p := sampleProfile()
	saved, err := h.profiles.edit("", profileEdit{profile: p})
	if err != nil {
		t.Fatal(err)
	}
	key := bindingForProfile(saved.profile).grant
	edit := profileEdit{profile: saved.profile}
	edit.Environment = "dev"
	if _, err = h.profiles.edit(saved.ID, edit); err != nil {
		t.Fatal(err)
	}
	const user = "dormantmember"
	h.team = &teamService{personal: true, users: map[string]teamUser{user: {Name: user, Role: "observer", Grants: []string{key}}}}
	restore := profileEdit{profile: saved.profile}
	if _, err = h.profiles.edit(saved.ID, restore); !errors.Is(err, errProfileReview) {
		t.Fatal("dormant authorization silently reactivated")
	}
	var impact profileImpact
	if _, err = h.profiles.saveProfile(saved.ID, restore, &impact); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(impact)
	if strings.Contains(string(data), user) || strings.Contains(string(data), key) || len(impact.Items) != 1 || !strings.Contains(impact.Items[0].Effect, "匹配 1 项") {
		t.Fatal("dormant grant not summarized privately")
	}
	restore.Token = impact.Token
	h.team.users["another"] = teamUser{Name: "another", Role: "observer", Grants: []string{key}}
	delete(h.team.users, user)
	if _, err = h.profiles.edit(saved.ID, restore); !errors.Is(err, errProfileReview) {
		t.Fatal("same-count grant substitution accepted")
	}
}

func TestProfileImpactLateGrantValidation(t *testing.T) {
	h := &hub{}
	if err := startProfiles(h, ""); err != nil {
		t.Fatal(err)
	}
	defer h.close()
	var err error
	h.team, err = newTeam(filepath.Join(t.TempDir(), "team.sqlite"), rand.Text(), true)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := h.profiles.edit("", profileEdit{profile: sampleProfile()})
	if err != nil {
		t.Fatal(err)
	}
	in := teamEdit{Name: "reader", Role: "observer", Password: rand.Text(), Grants: []string{h.teamAssets()[0].Key}}
	// The form was valid before the profile was removed. Commit must consult
	// live records even if the original asset listing is still on screen.
	if err = h.profiles.remove(saved.ID); err != nil {
		t.Fatal(err)
	}
	if err = h.team.edit("admin", in, true, h); err == nil {
		t.Fatal("stale grant was written")
	}
	if _, exists := h.team.users[in.Name]; exists {
		t.Fatal("stale grant created account")
	}
}
