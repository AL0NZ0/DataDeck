//go:build integration

package main

import (
	"crypto/rand"
	"path/filepath"
	"testing"
	"time"
)

func TestTeamProfileScope(t *testing.T) {
	h, jobs := testSync(t, "")
	if err := startProfiles(h, ""); err != nil {
		t.Fatal(err)
	}
	pass := rand.Text()
	port := startContainer(t, "postgres:16-alpine", 5432, []string{"POSTGRES_PASSWORD=" + pass})
	p, err := h.profiles.edit("", profileEdit{profile: profile{config: config{Host: "127.0.0.1", Port: port, Name: "fixture", Kind: "postgres", User: "postgres", Database: "postgres", Password: pass}, Environment: "dev"}})
	if err != nil {
		t.Fatal(err)
	}
	var grant string
	for _, a := range h.teamAssets() {
		if a.Name == p.Name && !a.Online {
			grant = a.Key
		}
	}
	if grant == "" {
		t.Fatal("missing offline asset")
	}
	secret := rand.Text()
	h.team, err = newTeam(filepath.Join(t.TempDir(), "team.sqlite"), rand.Text(), true)
	if err != nil {
		t.Fatal(err)
	}
	if err = h.team.edit("admin", teamEdit{Name: "reader", Role: "analyst", Grants: []string{grant}, Password: secret}, true, h); err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	reader := teamSignIn(t, app, "reader", secret)
	connect := func() info {
		t.Helper()
		end := time.Now().Add(30 * time.Second)
		for time.Now().Before(end) {
			if src, err := h.profiles.run(t.Context(), p.ID, "", true); err == nil {
				return src
			}
			time.Sleep(500 * time.Millisecond)
		}
		t.Fatal("profile could not connect")
		return info{}
	}
	for i := 0; i < 2; i++ {
		src := connect()
		reader.request(t, app, "POST", "/api/query", query{Source: src.ID, Text: "SELECT 1"}, 200)
		reader.request(t, app, "GET", "/api/live/"+src.ID, nil, 200)
		reader.request(t, app, "POST", "/api/query", query{Source: src.ID, Text: "DELETE FROM fixture"}, 403)
		if err := jobs.disconnect(src.ID); err != nil {
			t.Fatal(err)
		}
	}
	p.Environment = "prod"
	in := profileEdit{profile: p.profile}
	if _, err = h.profiles.edit(p.ID, in); err != errProfileReview {
		t.Fatal("grant invalidation requires review")
	}
	var preview profileImpact
	if _, err = h.profiles.saveProfile(p.ID, in, &preview); err != nil || len(preview.Items) != 1 || preview.Items[0].Kind != "成员授权" {
		t.Fatal("missing impact on team member")
	}
	in.Token = preview.Token
	if _, err = h.profiles.edit(p.ID, in); err != nil {
		t.Fatal(err)
	}
	src := connect()
	reader.request(t, app, "POST", "/api/query", query{Source: src.ID, Text: "SELECT 1"}, 403)
}
