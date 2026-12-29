//go:build linux || darwin

// Command statebackup is an opt-in, offline backup for Linux systemd
// and Compose deployments. It has no dependency on the server or its startup hooks.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	stateDir      = "/var/lib/datadeck"
	vaultDir      = "/var/backups/datadeck"
	restartMarker = "/run/datadeck-state-backup/restart"
)

type job struct {
	state, vault, marker string
	invocation           string
	control              func(string) (string, error)
	docker               *dockerHost
}

var (
	invocationPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
	errMarker         = errors.New("恢复标记缺失、无效或不属于本次备份，请立即核对原服务")
	idPattern         = regexp.MustCompile(`^datadeck-[0-9]{8}T[0-9]{6}\.[0-9]{9}Z-[a-f0-9]{64}$`)
	errRestart        = errors.New("原服务恢复失败，请立即核对 datadeck.service")
	errUsage          = errors.New("用法：datadeck-state-backup [compose] backup <保留份数 1–365> | drill <快照名> | recover")
)

func main() {
	syscall.Umask(0077)
	if runtime.GOOS != "linux" || os.Geteuid() != 0 {
		fmt.Fprintln(os.Stderr, "仅允许在 Linux 主机上由 root 执行")
		os.Exit(1)
	}
	args := os.Args[1:]
	j := job{state: stateDir, vault: vaultDir, marker: restartMarker, control: systemctl}
	if len(args) > 0 && args[0] == "compose" {
		j = composeJob()
		args = args[1:]
	}
	j.invocation = os.Getenv("INVOCATION_ID")
	if err := j.run(args); err != nil {
		// Only run's fixed diagnostics are safe for the journal.
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func systemctl(action string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	args := []string{action}
	if action == "show" {
		args = append(args, "--property=ActiveState", "--value")
	}
	cmd := exec.CommandContext(ctx, "/usr/bin/systemctl", append(args, "datadeck.service")...)
	cmd.Env = []string{"PATH=/usr/bin:/bin"}
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

func privateDir(path string) bool {
	p, err := filepath.EvalSymlinks(path)
	if err != nil || p != path {
		return false
	}
	info, err := os.Stat(p)
	return err == nil && info.IsDir() && info.Mode().Perm() == 0700 && info.Sys().(*syscall.Stat_t).Uid == uint32(os.Geteuid())
}

func (j job) run(args []string) error {
	// ExecStopPost also runs after systemd kills a timed-out worker. Never
	// make the restart depend on continued access to a failed backup disk.
	recovering := len(args) == 1 && args[0] == "recover"
	if !recovering && len(args) != 2 {
		return errUsage
	}
	if recovering || args[0] == "backup" {
		if !invocationPattern.MatchString(j.invocation) {
			return errors.New("缺少有效的 systemd INVOCATION_ID，请通过备份单元执行")
		}
		dir := filepath.Dir(j.marker)
		if !privateDir(dir) {
			return errors.New("请使用备份单元提供的私有运行目录")
		}
		guard, err := os.Open(dir)
		if err != nil {
			return errors.New("无法访问备份运行目录")
		}
		defer guard.Close()
		if syscall.Flock(int(guard.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
			return errors.New("备份互斥锁不可用，禁止并发操作原服务")
		}
		if recovering {
			return j.resume(false)
		}
		// A previous invocation may have failed its final recovery attempt.
		// Never let a later ExecStopPost take over that maintenance decision.
		if _, err := os.Lstat(j.marker); !os.IsNotExist(err) {
			return errMarker
		}
	}
	if !privateDir(j.vault) {
		return errors.New("备份根目录须为独立的 root 私有目录，权限 0700")
	}
	lock, err := os.Open(j.vault)
	if err != nil {
		return errors.New("无法访问备份目录")
	}
	defer lock.Close()
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return errors.New("备份或演练正在运行，或文件系统不支持互斥锁")
	}
	switch args[0] {
	case "drill":
		if !idPattern.MatchString(args[1]) {
			return errUsage
		}
		if err := j.drill(filepath.Join(j.vault, args[1]), args[1]); err != nil {
			return err
		}
		fmt.Println("隔离演练通过", args[1])
		return nil
	case "backup":
		keep, err := strconv.Atoi(args[1])
		if err != nil || keep < 1 || keep > 365 {
			return errUsage
		}
		return j.backup(keep)
	default:
		return errUsage
	}
}

func (j job) active(want string) bool {
	got, err := j.control("show")
	return err == nil && got == want
}

type restartRequest struct {
	Invocation string
	Container  *composeIdentity `json:",omitempty"`
}

func (j job) recordRestart(container *composeIdentity) error {
	f, err := os.OpenFile(j.marker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return errors.New("无法创建恢复标记，请核对原服务和运行目录")
	}
	request := restartRequest{Invocation: j.invocation, Container: container}
	if err := errors.Join(json.NewEncoder(f).Encode(request), f.Sync(), f.Close()); err != nil {
		os.Remove(j.marker)
		return errors.New("无法写入恢复标记")
	}
	return nil
}

// A worker which recorded a stop must prove recovery before publishing.
// ExecStopPost also runs after successful backups and preflight failures,
// so only that hook can safely treat an absent marker as a no-op.
func (j job) resume(required bool) error {
	info, err := os.Lstat(j.marker)
	if !required && os.IsNotExist(err) {
		return nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() > 512 || !privateDir(filepath.Dir(j.marker)) ||
		info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) || info.Sys().(*syscall.Stat_t).Nlink != 1 {
		return errMarker
	}
	data, err := os.ReadFile(j.marker)
	var request restartRequest
	if err != nil || json.Unmarshal(data, &request) != nil || request.Invocation != j.invocation || (request.Container == nil) != (j.docker == nil) {
		return errMarker
	}
	canonical, _ := json.Marshal(request)
	if !bytes.Equal(data, append(canonical, '\n')) {
		return errMarker
	}
	if j.docker != nil {
		return j.resumeCompose(info, *request.Container)
	}
	if _, err := j.control("start"); err != nil || !j.active("active") || os.Remove(j.marker) != nil {
		return errRestart
	}
	return nil
}

func (j job) offline(dest string) (files manifest, err error) {
	// DynamicUser may expose StateDirectory via a systemd-managed symlink.
	src, err := filepath.EvalSymlinks(j.state)
	if err != nil || (src != j.state && !(j.state == stateDir && src == "/var/lib/private/datadeck")) ||
		src == j.vault || strings.HasPrefix(j.vault, src+"/") || strings.HasPrefix(src, j.vault+"/") {
		return nil, errors.New("状态目录无效或与备份目录重叠")
	}
	for _, name := range []string{teamDB, performanceDB} {
		if info, err := os.Lstat(filepath.Join(src, name)); err != nil || !info.Mode().IsRegular() {
			return nil, errors.New("状态目录缺少必需的 SQLite 文件")
		}
	}
	if j.docker != nil {
		return j.offlineCompose(dest)
	}
	if !j.active("active") {
		return nil, errors.New("原服务未在运行，已取消备份")
	}
	if err := j.recordRestart(nil); err != nil {
		return nil, err
	}
	defer func() {
		if restartErr := j.resume(true); restartErr != nil {
			err = restartErr
		}
	}()
	if _, err = j.control("stop"); err != nil || !j.active("inactive") {
		return nil, errors.New("未能确认原服务停止，备份已取消")
	}
	files, err = copyTree(src, dest)
	if err != nil || !j.active("inactive") {
		return nil, errors.New("离线复制失败，请检查私有文件权限、链接、磁盘空间及服务状态")
	}
	return files, nil
}

func (j job) backup(keep int) error {
	stage, err := os.MkdirTemp(j.vault, ".partial-")
	if err != nil {
		return errors.New("无法建立备份暂存目录")
	}
	defer os.RemoveAll(stage)
	files, err := j.offline(filepath.Join(stage, "state"))
	if err != nil {
		return err
	}
	// All expensive checks, including SQLite recovery on scratch files,
	// happen after the original service has been started again.
	id := time.Now().UTC().Format("datadeck-20060102T150405.000000000Z-") + files.digest()
	if !files.write(stage) {
		return errors.New("清单写入失败")
	}
	if err := j.drill(stage, id); err != nil {
		return err
	}
	dst := filepath.Join(j.vault, id)
	if _, err := os.Lstat(dst); !os.IsNotExist(err) || os.Rename(stage, dst) != nil || syncDir(j.vault) != nil {
		return errors.New("快照发布失败，未清理历史快照")
	}
	fmt.Println("已发布并通过隔离演练", id)
	if err := j.retain(id, keep); err != nil {
		return errors.New("新快照已保留，旧快照清理未完成，请核对清单和剩余空间")
	}
	return nil
}

func (j job) retain(current string, keep int) error {
	dirs, err := os.ReadDir(j.vault)
	if err != nil {
		return err
	}
	var older []string
	for _, d := range dirs {
		name := d.Name()
		if !d.IsDir() || !idPattern.MatchString(name) || name == current {
			continue
		}
		// Never count an unrelated or unreadable snapshot toward retention.
		path := filepath.Join(j.vault, name)
		if !validManifest(path, name) {
			return errors.New("旧快照清单无效")
		}
		older = append(older, name)
	}
	slices.Reverse(older) // ReadDir sorts by the UTC timestamp in each name.
	for _, name := range older[min(keep-1, len(older)):] {
		if err := os.RemoveAll(filepath.Join(j.vault, name)); err != nil {
			return err
		}
	}
	return syncDir(j.vault)
}
