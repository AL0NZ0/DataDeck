//go:build linux || darwin

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"text/template"
)

type mockDocker struct {
	t                                       *testing.T
	id, extraService, extraUser             string
	labels, state, mount, container, volume map[string]any
	writes                                  []string
	onStop                                  func()
	failStop, failStart                     bool
}

func composeFixture(t *testing.T) (job, *mockDocker) {
	t.Helper()
	j, _ := fixture(t)
	d := &mockDocker{t: t, id: strings.Repeat("a", 64)}
	d.labels = map[string]any{
		"com.docker.compose.project": "datadeck",
		"com.docker.compose.service": "datadeck",
		"com.docker.compose.oneoff":  "False",
	}
	d.state = map[string]any{"Status": "running", "StartedAt": "initial", "Health": map[string]any{"Status": "healthy"}, "ExitCode": 0}
	d.mount = map[string]any{"Type": "volume", "Name": composeVolume, "Driver": "local", "Source": j.state, "Destination": "/data", "RW": true}
	d.container = map[string]any{
		"Id": d.id, "Path": "/usr/local/bin/datadeck",
		"Args":   []string{"-container-network", "-sync-state", "/data/sync.json", "-backup-dir", "/data/backups"},
		"Config": map[string]any{"Labels": d.labels, "User": "10001:10001", "Env": []string{"must-not-collect"}},
		"State":  d.state, "Mounts": []any{d.mount, map[string]any{"Type": "tmpfs", "Destination": "/tmp"}},
	}
	d.volume = map[string]any{
		"Name": composeVolume, "Driver": "local", "Scope": "local", "Mountpoint": j.state, "Options": nil,
		"Labels": map[string]any{"com.docker.compose.project": "datadeck", "com.docker.compose.volume": "state"},
	}
	j.control = nil
	j.docker = &dockerHost{command: d.command, uid: uint32(os.Geteuid()), gid: uint32(os.Getegid())}
	return j, d
}

// Render the actual projection templates against synthetic Docker metadata.
func (d *mockDocker) render(format string, item any) ([]byte, error) {
	tpl, err := template.New("inspect").Funcs(template.FuncMap{"json": func(v any) (string, error) {
		b, err := json.Marshal(v)
		return string(b), err
	}}).Option("missingkey=error").Parse(format)
	must(d.t, err)
	var buf bytes.Buffer
	must(d.t, tpl.Execute(&buf, item))
	if strings.Contains(buf.String(), "must-not-collect") {
		d.t.Fatal("collected container environment")
	}
	return buf.Bytes(), nil
}

func (d *mockDocker) command(args ...string) ([]byte, error) {
	switch {
	case slices.Equal(args, []string{"container", "ls", "--all", "--quiet", "--no-trunc", "--filter", "label=com.docker.compose.project=datadeck", "--filter", "label=com.docker.compose.service=datadeck"}):
		return []byte(d.id + "\n" + d.extraService), nil
	case slices.Equal(args, []string{"container", "ls", "--all", "--quiet", "--no-trunc", "--filter", "volume=datadeck_state"}):
		return []byte(d.id + "\n" + d.extraUser), nil
	case slices.Equal(args, []string{"container", "inspect", "--format", containerFormat, d.id}):
		return d.render(args[3], d.container)
	case slices.Equal(args, []string{"volume", "inspect", "--format", volumeFormat, "datadeck_state"}):
		return d.render(args[3], d.volume)
	case slices.Equal(args, []string{"container", "stop", "-t", "45", d.id}):
		d.writes = append(d.writes, "stop")
		d.state["Status"] = "exited"
		// Docker may omit State.Health entirely when the check is inactive.
		delete(d.state, "Health")
		if d.onStop != nil {
			d.onStop()
		}
		if d.failStop {
			return nil, errors.New("mock lost stop response")
		}
	case slices.Equal(args, []string{"container", "start", d.id}):
		d.writes = append(d.writes, "start")
		if d.failStart {
			return nil, errors.New("mock startup failed")
		}
		d.state["Status"] = "running"
		d.state["Health"] = map[string]any{"Status": "healthy"}
		d.state["StartedAt"] = "resumed"
	default:
		d.t.Fatal("unexpected Docker invocation")
	}
	return nil, nil
}

func TestComposeSnapshotRetentionAndDrill(t *testing.T) {
	j, d := composeFixture(t)
	for range 2 {
		must(t, j.run([]string{"backup", "1"}))
	}
	ids := snapshots(t, j)
	if len(ids) != 1 || !slices.Equal(d.writes, []string{"stop", "start", "stop", "start"}) {
		t.Fatal("incorrect retention or service sequence")
	}
	j.docker.command = func(...string) ([]byte, error) { t.Fatal("unexpected Docker access"); return nil, nil }
	must(t, j.run([]string{"recover"}))
	must(t, j.run([]string{"drill", ids[0]}))
}

func TestComposePreflight(t *testing.T) {
	for name, mutate := range map[string]func(*mockDocker){
		"wrong project":       func(d *mockDocker) { d.labels["com.docker.compose.project"] = "other" },
		"wrong service":       func(d *mockDocker) { d.labels["com.docker.compose.service"] = "other" },
		"oneoff":              func(d *mockDocker) { d.labels["com.docker.compose.oneoff"] = "True" },
		"wrong ID":            func(d *mockDocker) { d.container["Id"] = strings.Repeat("b", 64) },
		"truncated ID":        func(d *mockDocker) { d.id = d.id[:12] },
		"multiple":            func(d *mockDocker) { d.extraService = strings.Repeat("b", 64) },
		"shared volume":       func(d *mockDocker) { d.extraUser = strings.Repeat("b", 64) },
		"missing health":      func(d *mockDocker) { delete(d.state, "Health") },
		"unhealthy":           func(d *mockDocker) { d.state["Health"] = nil },
		"already stopped":     func(d *mockDocker) { d.state["Status"] = "exited" },
		"command":             func(d *mockDocker) { d.container["Args"] = []string{"other"} },
		"wrong volume source": func(d *mockDocker) { d.mount["Source"] = "other" },
		"wrong volume target": func(d *mockDocker) { d.mount["Destination"] = "/tmp" },
		"bind mount":          func(d *mockDocker) { d.mount["Type"] = "bind" },
		"nested mount": func(d *mockDocker) {
			d.container["Mounts"] = []any{d.mount, map[string]any{"Type": "tmpfs", "Destination": "/data/backups"}}
		},
		"driver options": func(d *mockDocker) { d.volume["Options"] = map[string]any{"type": "nfs"} },
		"other driver":   func(d *mockDocker) { d.volume["Driver"] = "remote" },
		"other path":     func(d *mockDocker) { d.volume["Mountpoint"] = "/tmp" },
		"missing labels": func(d *mockDocker) { d.volume["Labels"] = map[string]any{} },
	} {
		t.Run(name, func(t *testing.T) {
			j, d := composeFixture(t)
			mutate(d)
			if j.run([]string{"backup", "1"}) == nil || len(d.writes) != 0 || len(snapshots(t, j)) != 0 {
				t.Fatal("preflight did not stop the backup")
			}
			must(t, j.run([]string{"recover"}))
		})
	}
}

func TestComposeBackupFailure(t *testing.T) {
	for _, name := range []string{"copy error", "lost stop response", "killed process", "unexpected restart"} {
		t.Run(name, func(t *testing.T) {
			j, d := composeFixture(t)
			switch name {
			case "copy error":
				must(t, os.Symlink("sync.json", j.state+"/link"))
			case "lost stop response":
				d.failStop = true
			case "killed process":
				d.onStop = func() { d.state["ExitCode"] = 137 }
			case "unexpected restart":
				d.onStop = func() { d.state["StartedAt"] = "different" }
			}
			if j.run([]string{"backup", "1"}) == nil || len(snapshots(t, j)) != 0 || !slices.Equal(d.writes, []string{"stop", "start"}) {
				t.Fatal("failed backup published or recovery skipped")
			}
		})
	}
}

func TestComposeRecoveryPinned(t *testing.T) {
	j, d := composeFixture(t)
	d.failStart = true
	if !errors.Is(j.run([]string{"backup", "1"}), errComposeRestart) || len(snapshots(t, j)) != 0 {
		t.Fatal("restart failure not reported")
	}
	must(t, os.Rename(j.vault, j.vault+"-offline"))
	d.failStart = false
	original := d.id
	d.id = strings.Repeat("b", 64)
	d.container["Id"] = d.id
	if !errors.Is(j.run([]string{"recover"}), errComposeRestart) || len(d.writes) != 2 {
		t.Fatal("started a replacement container")
	}
	d.id = original
	d.container["Id"] = d.id
	must(t, os.Rename(j.state, j.state+"-old"))
	must(t, os.Mkdir(j.state, 0700))
	if !errors.Is(j.run([]string{"recover"}), errComposeRestart) || len(d.writes) != 2 {
		t.Fatal("accepted a different volume directory")
	}
	must(t, os.Remove(j.state))
	must(t, os.Rename(j.state+"-old", j.state))
	must(t, j.run([]string{"recover"}))
	if !slices.Equal(d.writes, []string{"stop", "start", "start"}) {
		t.Fatal("original container not restarted")
	}
	must(t, os.WriteFile(j.marker, []byte("{}"), 0600))
	if !errors.Is(j.run([]string{"recover"}), errMarker) || len(d.writes) != 3 {
		t.Fatal("accepted corrupt recovery marker")
	}
}

func TestComposeStaleRecovery(t *testing.T) {
	j, d := composeFixture(t)
	d.failStart = true
	verifyStaleRecovery(t, j, func() { d.failStart = false }, func() int { return len(d.writes) })
}

func TestComposeMissingMarkerAfterStop(t *testing.T) {
	j, d := composeFixture(t)
	d.onStop = func() { must(t, os.Remove(j.marker)) }
	if !errors.Is(j.run([]string{"backup", "1"}), errMarker) || len(snapshots(t, j)) != 0 {
		t.Fatal("published without confirming container recovery")
	}
	must(t, j.run([]string{"recover"}))
	if !slices.Equal(d.writes, []string{"stop"}) {
		t.Fatal("restarted without a marker")
	}
}
