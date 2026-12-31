package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/AL0NZ0/DataDeck/internal/statecheck"
)

type backupRequest struct {
	Source string      `json:"source"`
	Scope  string      `json:"scope"`
	Tables []selection `json:"tables"`
	Remote bool        `json:"remote"`
}
type backupSchedule struct {
	backupRequest
	At   string `json:"at"`
	Keep int    `json:"keep"`
}
type backupPlan struct {
	backupSchedule
	ID         string     `json:"id"`
	SourceName string     `json:"sourceName"`
	Identity   string     `json:"identity,omitempty"`
	Last       *time.Time `json:"last,omitempty"`
	Error      string     `json:"error,omitempty"`
	Enabled    bool       `json:"enabled"`
	Connected  bool       `json:"connected"`
	Next       *time.Time `json:"next,omitempty"`
}
type backupOperation struct {
	Kind       string `json:"kind"`
	SourceName string `json:"sourceName"`
	Table      string `json:"table,omitempty"`
	Rows       int64  `json:"rows"`
	sourceID   string
	planID     string
}
type backupOutcome struct {
	Kind    string    `json:"kind"`
	At      time.Time `json:"at"`
	Message string    `json:"message,omitempty"`
	Error   string    `json:"error,omitempty"`
}
type backupCatalog struct {
	Backups       []backupEntry  `json:"backups"`
	Plans         []backupPlan   `json:"plans"`
	ProtectWrites bool           `json:"protectWrites"`
	Last          *backupOutcome `json:"last,omitempty"`
}
type backupService struct {
	mu         sync.Mutex
	h          *hub
	dir        string
	store      backupStore
	storeIssue string
	backupCatalog
	restores        []writeRecord
	checkIndex      int
	checkSaveFailed bool
	active          *backupOperation
	tickets         map[string]restoreTicket
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
}

var errBackupBusy = errors.New("备份或恢复正在执行，请稍后重试")
var errBackupState = errors.New("备份清单未能落盘，请检查存储目录")
var errBackupLocation = errors.New("对象存储位置已变化，请恢复原端点、存储桶和前缀")
var errBackupUpload = errors.New("本地备份缺失或远端尚未确认缺失，禁止重复上传")

func newBackupService(h *hub, dir string) (*backupService, error) {
	b := &backupService{h: h, dir: dir, tickets: make(map[string]restoreTicket)}
	b.store, b.storeIssue = newBackupStore()
	b.Backups = []backupEntry{}
	b.Plans = []backupPlan{}
	raw, err := os.ReadFile(filepath.Join(dir, "catalog.json"))
	if err == nil {
		if json.Unmarshal(raw, &b.backupCatalog) != nil {
			return nil, errors.New("备份清单损坏，未覆盖原文件")
		}
		for i, e := range b.Backups {
			if !statecheck.ValidArchive(e.ID, e.Bytes, e.SHA256) {
				return nil, errors.New("备份清单含无效文件记录")
			}
			if e.Local {
				b.Backups[i].LocalCheck = pendingBackup(e.LocalCheck)
			}
			// Older failed uploads had no remote check, only an error.
			if e.tracksRemote() || e.RemoteError != "" {
				b.Backups[i].RemoteCheck = pendingBackup(e.RemoteCheck)
			}
		}
		for i := range b.Plans {
			p := &b.Plans[i]
			if !statecheck.ValidPlan(p.ID, p.At, p.Keep) {
				return nil, errors.New("备份计划或保留策略损坏，未覆盖原文件")
			}
			p.Enabled = false
			p.Next = nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, errBackupState
	}
	if err := b.loadRestores(); err != nil {
		return nil, err
	}
	b.ctx, b.cancel = context.WithCancel(context.Background())
	h.backups = b
	b.wg.Add(2)
	go b.checkLoop()
	go func() {
		defer b.wg.Done()
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-b.ctx.Done():
				return
			case now := <-t.C:
				b.tick(now)
			}
		}
	}()
	return b, nil
}
func (b *backupService) stop() {
	b.mu.Lock()
	b.cancel()
	b.mu.Unlock()
	b.wg.Wait()
}
func (b *backupService) save() error {
	if savePrivateJSON(filepath.Join(b.dir, "catalog.json"), b.backupCatalog) != nil {
		return errBackupState
	}
	return nil
}
func (b *backupService) progress(table string, n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.active != nil {
		b.active.Table = table
		b.active.Rows = n
	}
}
func (b *backupService) entry(id string) (int, backupEntry) {
	for i, e := range b.Backups {
		if e.ID == id {
			return i, e
		}
	}
	return -1, backupEntry{}
}
func (b *backupService) sourceFor(plan backupPlan) *source {
	for _, v := range b.h.list() {
		if v.Name != plan.SourceName {
			continue
		}
		if s := b.h.get(v.ID); s.supportsDB("backup") && s.identity == plan.Identity {
			return s
		}
	}
	return nil
}

// Keep the disconnect and schedule pause atomic with respect to tick and
// beginBackup. A new connection, even to the same database, needs opt-in.
func (b *backupService) disconnect(id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.active != nil && b.active.sourceID == id {
		return errBackupBusy
	}
	if err := b.h.remove(id); err != nil {
		return err
	}
	for i := range b.Plans {
		p := &b.Plans[i]
		if p.Source == id && p.Enabled {
			p.Enabled = false
			p.Next = nil
			p.Error = "连接已断开，需重新启用计划"
		}
	}
	// Every plan starts paused on process restart.
	return nil
}
func (b *backupService) snapshot() any {
	b.mu.Lock()
	catalog := b.backupCatalog
	catalog.Backups = slices.Clone(b.Backups)
	catalog.Plans = slices.Clone(b.Plans)
	for i, p := range b.Plans {
		catalog.Plans[i].Identity = ""
		if s := b.sourceFor(p); s != nil {
			catalog.Plans[i].Source = s.Info.ID
			catalog.Plans[i].Connected = true
		}
	}
	var active *backupOperation
	if b.active != nil {
		a := *b.active
		active = &a
	}
	restores := b.restoreViews()
	var pinned []string
	for _, e := range catalog.Backups {
		if b.pinned(e.ID) {
			pinned = append(pinned, e.ID)
		}
	}
	store, issue, failed := b.store, b.storeIssue, b.checkSaveFailed
	b.mu.Unlock()
	now := time.Now()
	for i, e := range catalog.Backups {
		if e.Local {
			catalog.Backups[i].LocalCheck = b.localCheck(e, now)
		}
		catalog.Backups[i].RemoteRef = ""
		if e.tracksRemote() {
			catalog.Backups[i].RemoteCheck = e.RemoteCheck.current(now)
			if store == nil || !e.matchesStore(store) {
				catalog.Backups[i].RemoteCheck = checkedBackup(e.RemoteCheck, checkUnknown, nil)
				if store != nil {
					catalog.Backups[i].RemoteError = errBackupLocation.Error()
				}
			}
		}
	}
	return struct {
		backupCatalog
		Pinned          []string         `json:"pinned,omitempty"`
		Restores        []writeView      `json:"restores"`
		CheckSaveFailed bool             `json:"checkSaveFailed,omitempty"`
		Active          *backupOperation `json:"active,omitempty"`
		Store           map[string]any   `json:"store"`
		ServerTime      time.Time        `json:"serverTime"`
	}{catalog, pinned, restores, failed, active, map[string]any{"configured": store != nil, "error": issue}, now}
}

func (b *backupService) reserve(op backupOperation) error {
	if b.active != nil || b.ctx.Err() != nil {
		return errBackupBusy
	}
	b.active = &op
	b.wg.Add(1)
	return nil
}

func (b *backupService) finish(msg string, err error) {
	defer b.wg.Done()
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	last := &backupOutcome{Kind: b.active.Kind, At: now, Message: msg}
	if err != nil {
		last.Error = err.Error()
	}
	for i := range b.Plans {
		p := &b.Plans[i]
		if p.ID != b.active.planID {
			continue
		}
		p.Last = &now
		p.Error = last.Error
		if p.Enabled {
			next, _ := (schedule{Type: "daily", At: p.At}).next(now)
			p.Next = &next
		}
	}
	b.Last = last
	b.active = nil
	if b.save() != nil {
		last.Error = errBackupState.Error()
	}
}

func (b *backupService) launchLocked(op backupOperation, fn func(context.Context) (string, error)) error {
	if err := b.reserve(op); err != nil {
		return err
	}
	go func() {
		ctx, cancel := context.WithTimeout(b.ctx, 2*time.Hour)
		defer cancel()
		msg, err := fn(ctx)
		b.finish(msg, err)
	}()
	return nil
}

func (b *backupService) capture(ctx context.Context, src *source, req backupRequest, trigger, planID string) (backupEntry, error) {
	entry, err := b.archive(ctx, src, req, trigger, planID)
	if err != nil {
		return backupEntry{}, err
	}
	b.mu.Lock()
	b.Backups = append([]backupEntry{entry}, b.Backups...)
	err = b.save()
	if err != nil {
		b.Backups = b.Backups[1:]
	}
	b.mu.Unlock()
	if err != nil {
		_ = os.Remove(b.path(entry.ID))
		return backupEntry{}, err
	}
	if req.Remote {
		if err = b.transfer(ctx, entry, "upload"); err != nil {
			return entry, err
		}
	}
	return entry, nil
}

func (b *backupService) runBackup(ctx context.Context, src *source, req backupRequest, planID string, keep int) (string, error) {
	trigger := "manual"
	if planID != "" {
		if keep < 1 || keep > 100 {
			return "", errors.New("保留份数需为 1 至 100")
		}
		trigger = "scheduled"
	}
	entry, err := b.capture(ctx, src, req, trigger, planID)
	if err != nil {
		return "", err
	}
	if planID != "" {
		b.mu.Lock()
		var prune []string
		for _, e := range b.Backups {
			if e.PlanID == planID && e.Local {
				if keep > 0 {
					keep--
				} else if !b.pinned(e.ID) && !e.needsReconciliation() {
					prune = append(prune, e.ID)
				}
			}
		}
		for _, id := range prune {
			if err = b.eraseLocal(id); err != nil {
				break
			}
		}
		b.mu.Unlock()
	}
	return fmt.Sprintf("备份完成，共 %d 张表、%d 行", len(entry.Tables), entry.Rows), err
}

// Caller holds b.mu. The jobs snapshot never takes jobs.mu here.
func (b *backupService) pinned(id string) bool {
	return b.h.jobs.safetyPinned(id) || b.restorePinned(id) || b.h.changes.changePinned(id)
}

// The catalog change is durable before removing a local file. Remote objects
// are never removed by retention or the local delete action.
func (b *backupService) eraseLocal(id string) error {
	if b.pinned(id) {
		return errors.New("归档关联回滚预览、进行中或待核实的写入，暂不能清理")
	}
	i, e := b.entry(id)
	if i < 0 || !e.Local {
		return errors.New("未找到本地备份")
	}
	old := slices.Clone(b.Backups)
	if e.Remote {
		b.Backups[i].Local = false
		b.Backups[i].LocalCheck = nil
	} else {
		b.Backups = slices.Delete(b.Backups, i, i+1)
	}
	if err := b.save(); err != nil {
		b.Backups = old
		return err
	}
	if err := os.Remove(b.path(id)); err != nil && !errors.Is(err, os.ErrNotExist) {
		b.Backups = old
		_ = b.save()
		return errors.New("本地文件清理失败，请检查权限")
	}
	return nil
}

// A recorded check without an acknowledged upload remains eligible for HEAD
// reconciliation and verified manual retrieval, never for a blind second PUT.
func (e backupEntry) tracksRemote() bool {
	return e.Remote || e.RemoteCheck != nil || e.RemoteRef != ""
}

// Do not automatically discard an unresolved upload or the only known
// surviving copy of a damaged or missing object. Explicit deletion is separate.
func (e backupEntry) needsReconciliation() bool {
	if !e.tracksRemote() {
		return false
	}
	// Restart invalidates all cached checks. Do not drop local files before
	// the first new HEAD, especially if an earlier check reported damage.
	c := e.RemoteCheck
	return !e.Remote || c == nil || c.CheckedAt.IsZero() || c.Status == checkMissing || c.Status == checkCorrupt || c.Status == checkUnknown
}

func (e backupEntry) canUpload() bool {
	return e.Local && (!e.tracksRemote() || e.RemoteCheck != nil && e.RemoteCheck.Status == checkMissing)
}

// Record intent before the first network byte. A crash after S3 accepts the
// object must leave enough information to reconcile without replaying the PUT.
func (b *backupService) stageUpload(id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	i, old := b.entry(id)
	if i < 0 || !old.canUpload() || !old.matchesStore(b.store) {
		return errBackupUpload
	}
	e := &b.Backups[i]
	e.Remote = false
	e.RemoteError = ""
	e.RemoteRef = remoteObjectRef(b.store, id)
	e.RemoteCheck = pendingBackup(old.RemoteCheck)
	if err := b.save(); err != nil {
		b.Backups[i] = old
		return err
	}
	return nil
}

func (b *backupService) transfer(ctx context.Context, e backupEntry, kind string) error {
	if b.store == nil {
		return errors.New("对象存储未配置")
	}
	if !e.matchesStore(b.store) {
		return errBackupLocation
	}
	var err error
	var local, remote *backupCheck
	if kind == "upload" {
		f, check := verifyBackup(ctx, b.path(e.ID), e)
		if check != nil {
			return check
		}
		if err := b.stageUpload(e.ID); err != nil {
			f.Close()
			return err
		}
		// Send the same descriptor whose bytes passed the catalog check.
		putErr := b.store.Put(ctx, e, f)
		f.Close()
		remote = pendingBackup(e.RemoteCheck)
		if putErr != nil {
			err = fmt.Errorf("%w，已保留本地备份，等待远端核验", putErr)
		}
	} else {
		temp, er := os.CreateTemp(b.dir, ".fetch-*")
		if er != nil {
			return errBackupDisk
		}
		temp.Close()
		defer os.Remove(temp.Name())
		if getErr := b.store.Get(ctx, e.ID, temp.Name()); getErr != nil {
			err = getErr
			remote = checkedBackup(e.RemoteCheck, checkUnknown, nil)
		} else {
			var f *os.File
			f, remote, err = inspectBackup(ctx, temp.Name(), e, e.RemoteCheck)
			if err == nil {
				f.Close()
				// The missing file may have been restored externally during
				// the download. Publish without replacing an existing path.
				if os.Chmod(temp.Name(), 0600) != nil || os.Link(temp.Name(), b.path(e.ID)) != nil {
					err = errBackupDisk
				} else {
					local = remote
				}
			}
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	i, _ := b.entry(e.ID)
	if i < 0 {
		return errArchive
	}
	if err != nil {
		b.Backups[i].RemoteError = err.Error()
	} else {
		b.Backups[i].Local = true
		b.Backups[i].Remote = true
		b.Backups[i].RemoteRef = remoteObjectRef(b.store, e.ID)
		b.Backups[i].RemoteError = ""
		if local != nil {
			b.Backups[i].LocalCheck = local
		}
	}
	b.Backups[i].RemoteCheck = remote
	if b.save() != nil {
		return errBackupState
	}
	return err
}

func (b *backupService) tick(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.active != nil || b.ctx.Err() != nil {
		return
	}
	for i := range b.Plans {
		p := &b.Plans[i]
		if !p.Enabled || p.Next == nil || p.Next.After(now) {
			continue
		}
		src := b.sourceFor(*p)
		if src == nil || src.Info.ID != p.Source || p.Remote && b.store == nil {
			p.Enabled = false
			p.Next = nil
			p.Error = "连接或对象存储不可用，计划已暂停"
			_ = b.save()
			continue
		}
		plan := *p
		_ = b.launchLocked(backupOperation{Kind: "backup", SourceName: p.SourceName, sourceID: src.Info.ID, planID: p.ID}, func(ctx context.Context) (string, error) {
			return b.runBackup(ctx, src, plan.backupRequest, plan.ID, plan.Keep)
		})
		return
	}
}

func (b *backupService) addPlan(ctx context.Context, req backupSchedule) error {
	src := b.h.get(req.Source)
	if req.Remote && b.store == nil {
		return errors.New("对象存储未配置")
	}
	if req.Keep < 1 || req.Keep > 100 {
		return errors.New("保留份数需为 1 至 100")
	}
	next, err := (schedule{Type: "daily", At: req.At}).next(time.Now())
	if err != nil {
		return err
	}
	if _, err = chooseTables(ctx, src, req.Scope, req.Tables); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.h.get(req.Source) != src {
		return errors.New("源连接已变化")
	}
	p := backupPlan{backupSchedule: req, ID: rand.Text(), SourceName: src.Info.Name, Identity: src.identity, Enabled: true, Next: &next}
	b.Plans = append(b.Plans, p)
	if err = b.save(); err != nil {
		b.Plans = b.Plans[:len(b.Plans)-1]
	}
	return err
}
func (b *backupService) planAction(id, action string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	old := slices.Clone(b.Plans)
	i := slices.IndexFunc(b.Plans, func(p backupPlan) bool { return p.ID == id })
	if i < 0 {
		return errors.New("计划不存在")
	}
	p := &b.Plans[i]
	switch action {
	case "delete":
		if b.active != nil && b.active.planID == id {
			return errBackupBusy
		}
		b.Plans = slices.Delete(b.Plans, i, i+1)
	case "enable":
		src := b.sourceFor(*p)
		if src == nil || p.Remote && b.store == nil {
			return errors.New("请恢复连接和对象存储配置")
		}
		next, err := (schedule{Type: "daily", At: p.At}).next(time.Now())
		if err != nil {
			return err
		}
		p.Source, p.Enabled, p.Next, p.Error = src.Info.ID, true, &next, ""
	case "pause":
		p.Enabled = false
		p.Next = nil
	default:
		return errors.New("无效操作")
	}
	if err := b.save(); err != nil {
		b.Plans = old
		return err
	}
	return nil
}
