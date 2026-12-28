//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"
)

const (
	composeVolume = "datadeck_state"

	// Project only fields used for verification. In particular never collect
	// Config.Env, healthcheck output or arbitrary labels in the worker.
	containerFormat = `{
	"ID":{{json .Id}}, "Project":{{json (index .Config.Labels "com.docker.compose.project")}},
	"Service":{{json (index .Config.Labels "com.docker.compose.service")}},
	"OneOff":{{json (index .Config.Labels "com.docker.compose.oneoff")}},
	"User":{{json .Config.User}}, "Path":{{json .Path}}, "Args":{{json .Args}},
	"Status":{{json .State.Status}}, "StartedAt":{{json .State.StartedAt}},
	"ExitCode":{{json .State.ExitCode}}, "Mounts":{{json .Mounts}},
	"Health":{{if .State.Health}}{{json .State.Health.Status}}{{else}}""{{end}}
}`
	volumeFormat = `{
	"Name":{{json .Name}}, "Driver":{{json .Driver}}, "Scope":{{json .Scope}},
	"Mountpoint":{{json .Mountpoint}}, "HasOptions":{{if .Options}}true{{else}}false{{end}},
	"Project":{{json (index .Labels "com.docker.compose.project")}},
	"Volume":{{json (index .Labels "com.docker.compose.volume")}}
}`
)

var (
	fullID             = regexp.MustCompile(`^[a-f0-9]{64}$`)
	errComposeIdentity = errors.New("无法核实唯一 Compose 实例和本地状态卷，请核对 Docker、容器、挂载和权限")
	errComposeRestart  = errors.New("未能确认原 Compose 容器恢复健康，已保留恢复标记，请立即核对容器和卷")
)

type dockerHost struct {
	command  func(...string) ([]byte, error)
	uid, gid uint32
}

func composeJob() job {
	return job{
		state:  "/var/lib/docker/volumes/" + composeVolume + "/_data",
		vault:  "/var/backups/datadeck-compose",
		marker: "/run/datadeck-compose-backup/restart",
		docker: &dockerHost{command: dockerCLI, uid: 10001, gid: 10001},
	}
}

func dockerCLI(args ...string) ([]byte, error) {
	limit := 10 * time.Second
	if args[1] == "stop" || args[1] == "start" {
		limit = 75 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/usr/bin/docker", append([]string{"--host", "unix:///var/run/docker.sock"}, args...)...)
	cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=/run/datadeck-compose-backup"}
	return cmd.Output()
}

type containerInfo struct {
	ID, Project, Service, OneOff, User, Path string
	Args                                     []string
	Status, StartedAt, Health                string
	ExitCode                                 int
	Mounts                                   []struct {
		Type, Name, Driver, Source, Destination string
		RW                                      bool
	}
}

func (c containerInfo) matches(id, src string) bool {
	if c.ID != id || c.Project != "datadeck" || c.Service != "datadeck" || !strings.EqualFold(c.OneOff, "false") ||
		c.User != "10001:10001" || c.Path != "/usr/local/bin/datadeck" || c.StartedAt == "" ||
		!slices.Equal(c.Args, []string{"-container-network", "-sync-state", "/data/sync.json", "-backup-dir", "/data/backups"}) {
		return false
	}
	found := false
	for _, m := range c.Mounts {
		if m.Type == "tmpfs" && m.Destination == "/tmp" {
			continue
		}
		if found || m.Type != "volume" || m.Name != composeVolume || m.Driver != "local" ||
			m.Source != src || m.Destination != "/data" || !m.RW {
			return false
		}
		found = true
	}
	return found
}

type volumeInfo struct {
	Name, Driver, Scope, Mountpoint, Project, Volume string
	HasOptions                                       bool
}

// A container name can be reused by compose up. Bind recovery to the full
// immutable ID and the actual volume directory, including across ExecStopPost.
type composeIdentity struct {
	ID            string
	Device, Inode uint64
}

func (j job) inspectCompose() (composeIdentity, containerInfo, error) {
	var c containerInfo
	var v volumeInfo
	var identity composeIdentity
	run := j.docker.command
	out, err := run("container", "ls", "--all", "--quiet", "--no-trunc",
		"--filter", "label=com.docker.compose.project=datadeck", "--filter", "label=com.docker.compose.service=datadeck")
	id := strings.TrimSpace(string(out))
	if err != nil || !fullID.MatchString(id) {
		return identity, c, errComposeIdentity
	}
	out, err = run("container", "inspect", "--format", containerFormat, id)
	if err != nil || json.Unmarshal(out, &c) != nil || !c.matches(id, j.state) {
		return identity, c, errComposeIdentity
	}
	// Also refuse unrelated containers using this named volume. Depending
	// on the daemon the volume filter may omit an already stopped container.
	out, err = run("container", "ls", "--all", "--quiet", "--no-trunc", "--filter", "volume="+composeVolume)
	users := strings.TrimSpace(string(out))
	if err != nil || (users != id && !(users == "" && c.Status == "exited")) {
		return identity, c, errComposeIdentity
	}
	out, err = run("volume", "inspect", "--format", volumeFormat, composeVolume)
	if err != nil || json.Unmarshal(out, &v) != nil || v.Name != composeVolume || v.Driver != "local" ||
		v.Scope != "local" || v.Mountpoint != j.state || v.HasOptions || v.Project != "datadeck" || v.Volume != "state" {
		return identity, c, errComposeIdentity
	}
	src, err := filepath.EvalSymlinks(j.state)
	if err != nil || src != j.state {
		return identity, c, errComposeIdentity
	}
	info, err := os.Lstat(src)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return identity, c, errComposeIdentity
	}
	st := info.Sys().(*syscall.Stat_t)
	if st.Uid != j.docker.uid || st.Gid != j.docker.gid {
		return identity, c, errComposeIdentity
	}
	return composeIdentity{id, uint64(st.Dev), uint64(st.Ino)}, c, nil
}

func (j job) offlineCompose(dest string) (files manifest, err error) {
	id, initial, err := j.inspectCompose()
	if err != nil {
		return nil, err
	}
	if initial.Status != "running" || initial.Health != "healthy" {
		return nil, errors.New("原 Compose 容器未运行或不健康，已取消备份")
	}
	f, err := os.OpenFile(j.marker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, errors.New("不能记录容器身份，请检查是否仍需恢复容器")
	}
	if err := errors.Join(json.NewEncoder(f).Encode(id), f.Sync(), f.Close()); err != nil {
		os.Remove(j.marker)
		return nil, errors.New("无法写入容器恢复标记")
	}
	defer func() {
		if restartErr := j.resume(); restartErr != nil {
			err = restartErr
		}
	}()
	stopped := func() bool {
		actual, c, err := j.inspectCompose()
		return err == nil && actual == id && c.Status == "exited" && c.ExitCode == 0 && c.StartedAt == initial.StartedAt
	}
	if _, err := j.docker.command("container", "stop", "-t", "45", id.ID); err != nil || !stopped() {
		return nil, errors.New("未能确认原 Compose 容器正常停止，备份已取消")
	}
	files, err = copyTree(j.state, dest)
	if err != nil || !stopped() {
		return nil, errors.New("离线复制失败，请检查状态卷、私有文件、磁盘空间及容器状态")
	}
	return files, nil
}

func (j job) resumeCompose(info os.FileInfo) error {
	if info.Size() > 512 {
		return errComposeRestart
	}
	data, err := os.ReadFile(j.marker)
	var expected composeIdentity
	if err != nil || json.Unmarshal(data, &expected) != nil || !fullID.MatchString(expected.ID) {
		return errComposeRestart
	}
	canonical, _ := json.Marshal(expected)
	if !bytes.Equal(data, append(canonical, '\n')) {
		return errComposeRestart
	}
	deadline := time.Now().Add(90 * time.Second)
	started := false
	for {
		id, c, err := j.inspectCompose()
		if err != nil || id != expected {
			return errComposeRestart
		}
		switch {
		case c.Status == "exited" && !started:
			if _, err := j.docker.command("container", "start", expected.ID); err != nil {
				return errComposeRestart
			}
			started = true
		case !started && c.Status == "running" && time.Since(info.ModTime()) < 50*time.Second && time.Now().Before(deadline):
			// ExecStopPost may have followed an interrupted Docker CLI while
			// the daemon was still within its 45-second stop grace period.
			time.Sleep(2 * time.Second)
		case c.Status == "running" && c.Health == "healthy":
			if os.Remove(j.marker) != nil {
				return errComposeRestart
			}
			return nil
		case c.Status == "running" && c.Health == "starting" && time.Now().Before(deadline):
			time.Sleep(2 * time.Second)
		default:
			return errComposeRestart
		}
	}
}
