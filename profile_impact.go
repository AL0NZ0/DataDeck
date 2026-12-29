package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"time"
)

var (
	errProfileReview  = errors.New("请重新预览并确认资产影响，原预览可能已过期或依赖已变化")
	errProfileVersion = errors.New("资产已变化，请刷新列表后重新操作")
)

type profileDependency struct {
	Kind   string `json:"kind"`
	ID     string `json:"id,omitempty"`
	Name   string `json:"name"`
	Effect string `json:"effect"`
}

type profileImpact struct {
	Items   []profileDependency `json:"items"`
	Token   string              `json:"token"`
	Expires time.Time           `json:"expires"`
}

type profileReview struct {
	digest  [32]byte
	expires time.Time
}

// The lock order follows disconnect (sync -> backup -> automation/alerts)
// and order expiration (changes -> team). Keep the dependency snapshot
// stable until the local registry replacement completes. No remote I/O.
func (h *hub) lockProfileDependencies() func() {
	var locks []*sync.Mutex
	if h.jobs != nil {
		locks = append(locks, &h.jobs.mu)
	}
	if h.backups != nil {
		locks = append(locks, &h.backups.mu)
	}
	if h.automation != nil {
		locks = append(locks, &h.automation.mu)
	}
	if h.alerts != nil {
		locks = append(locks, &h.alerts.mu)
	}
	if h.inspection != nil {
		locks = append(locks, &h.inspection.mu)
	}
	if h.performance != nil {
		locks = append(locks, &h.performance.mu)
	}
	if h.changes != nil {
		locks = append(locks, &h.changes.mu)
	}
	if h.team != nil {
		locks = append(locks, &h.team.mu)
	}
	for _, mu := range locks {
		mu.Lock()
	}
	return func() {
		for _, mu := range slices.Backward(locks) {
			mu.Unlock()
		}
	}
}

// Caller holds r.mu. A zero replacement means deletion. Existing callers
// can still apply an unrelated edit without a ticket. A supplied ticket
// always needs to match, even if the last dependency has disappeared.
func (r *profileRegistry) reviewAndCommit(old, replacement profile, records []profile, in profileEdit, preview *profileImpact) error {
	if old.ID == "" {
		if preview != nil || in.Token != "" {
			return errProfileReview
		}
		return r.commit(records)
	}
	version := r.versions[old.ID]
	if in.Version != "" && in.Version != version {
		return errProfileVersion
	}
	items := []profileDependency{}
	var definitions []any
	if old.config != replacement.config || old.Environment != replacement.Environment || old.Startup != replacement.Startup || old.RestoreAlerts != replacement.RestoreAlerts {
		defer r.h.lockProfileDependencies()()
		items, definitions = r.h.profileDependencies(old, replacement)
	}
	if preview == nil && in.Token == "" {
		if len(items) != 0 {
			return errProfileReview
		}
		return r.commit(records)
	}
	// Bind credentials and full definitions without returning their hashes,
	// connection parameters, SQL, or grant keys to the browser.
	raw, err := json.Marshal([]any{in.session, version, old, replacement, items, definitions})
	if err != nil {
		return errors.New("无法核对资产依赖")
	}
	digest := sha256.Sum256(raw)
	now := time.Now()
	if preview != nil {
		// Keep only a bounded set of single-use, process-local tickets.
		var oldest string
		for token, ticket := range r.reviews {
			if !ticket.expires.After(now) {
				delete(r.reviews, token)
			} else if oldest == "" || ticket.expires.Before(r.reviews[oldest].expires) {
				oldest = token
			}
		}
		if len(r.reviews) >= 256 {
			delete(r.reviews, oldest)
		}
		*preview = profileImpact{Items: items, Token: rand.Text(), Expires: now.Add(5 * time.Minute)}
		r.reviews[preview.Token] = profileReview{digest, preview.Expires}
		return nil
	}
	ticket, ok := r.reviews[in.Token]
	delete(r.reviews, in.Token)
	if !ok || !now.Before(ticket.expires) || digest != ticket.digest {
		return errProfileReview
	}
	return r.commit(records)
}

// Use the same identities as each consumer. Name alone does not prove a
// match. A rename can also reactivate an older, currently detached binding.
type profileBinding struct {
	name, identity, inspection, history, grant string
}

func bindingForProfile(p profile) profileBinding {
	if p.ID == "" {
		return profileBinding{}
	}
	src := &source{Info: info{ProfileID: p.ID, Name: p.Name, Kind: p.Kind, Environment: p.Environment}, identity: connectionIdentity(p.config)}
	b := profileBinding{name: p.Name, identity: src.identity, inspection: inspectionKey(src), history: historyKey(src)}
	if !p.Writable {
		b.grant = grantKey(src)
	}
	return b
}

func (b profileBinding) matches(name, identity string) bool {
	return b.identity != "" && b.name == name && b.identity == identity
}

func (h *hub) profileDependencies(old, next profile) ([]profileDependency, []any) {
	from, to := bindingForProfile(old), bindingForProfile(next)
	items := []profileDependency{}
	var definitions []any
	add := func(kind, id, name, effect string, definition ...any) {
		items = append(items, profileDependency{kind, id, name, effect})
		definitions = append(definitions, definition)
	}
	// A metadata-only update bypasses this function. Updating just alert
	// opt-in does not require reviewing unrelated tasks.
	connection := old.config != next.config || old.Environment != next.Environment || old.Startup != next.Startup
	effect := func(before, after bool) string {
		switch {
		case before && !after:
			return "保留原配置，变更后无法匹配此资产"
		case !before && after:
			return "变更后可匹配已有配置，请核对用途"
		case before && after && connection:
			return "仍匹配此资产，请复核重连设置与权限"
		default:
			return ""
		}
	}
	if s := h.alerts; s != nil {
		for _, r := range s.book.Rules {
			before, after := r.Identity == from.inspection, r.Identity != "" && r.Identity == to.inspection
			message := effect(before, after)
			if after && before && r.ResumeProfile == old.ID && old.RestoreAlerts != next.RestoreAlerts {
				message = "下次连接将尝试恢复该规则"
				if !next.RestoreAlerts {
					message = "下次连接不再自动恢复该规则"
				}
			}
			if message != "" {
				add("告警规则", r.ID, r.Name, message, r, s.runs[r.ID] != nil)
			}
		}
	}
	if !connection {
		return items, definitions
	}
	if s := h.jobs; s != nil {
		for _, j := range s.jobs {
			for _, side := range []struct{ role, name, identity string }{{"同步源", j.SourceName, j.SourceIdentity}, {"同步目标", j.TargetName, j.TargetIdentity}} {
				message := effect(from.matches(side.name, side.identity), to.matches(side.name, side.identity))
				if message == "" {
					continue
				}
				if side.role == "同步目标" && to.matches(side.name, side.identity) && (!next.Writable || next.Environment == "prod") {
					message += "。目标将只读，无法执行同步"
				}
				if j.needsReview() {
					message += "。上次写入仍待核实"
				}
				add(side.role, j.ID, j.Name, message, j.syncSpec, j.Signature, j.SourceName, j.SourceIdentity, j.TargetName, j.TargetIdentity, j.running != nil, !j.next.IsZero())
			}
		}
	}
	if b := h.backups; b != nil {
		for _, p := range b.Plans {
			if message := effect(from.matches(p.SourceName, p.Identity), to.matches(p.SourceName, p.Identity)); message != "" {
				add("备份计划", p.ID, "每天 "+p.At, message, p.backupSchedule, p.Enabled)
			}
		}
	}
	historyEffect := func(key string) string { return effect(key == from.history, key != "" && key == to.history) }
	if s := h.automation; s != nil {
		for _, j := range s.jobs {
			for _, side := range []struct{ role, key string }{{"自动化源", j.SourceKey}, {"自动化目标", j.TargetKey}} {
				if message := historyEffect(side.key); message != "" {
					add(side.role, j.ID, j.Name, message, j.automationSpec, j.SourceKey, j.TargetKey, j.enabled, j.cancel != nil)
				}
			}
		}
	}
	if s := h.changes; s != nil {
		for _, c := range s.records {
			message := historyEffect(c.Identity)
			if message == "" {
				continue
			}
			switch c.Status {
			case "pending", "approved", "scheduled", "running", "restoring":
				add("变更工单", c.ID, "活动工单", message+"。原审批不会转移至新连接", c.Status, c.RunAt, c.Expires)
			case "unknown":
				add("变更工单", c.ID, "待核实工单", message+"。上次写入结果未知，请核实目标数据", c.Status)
			case "success":
				if c.Backup != "" {
					add("变更工单", c.ID, "回滚依赖", message+"。回滚还需原写权限与保护备份", c.Status, c.Backup)
				}
			}
		}
	}
	keys := []profileBinding{from}
	if to.history != "" && from.history != to.history {
		keys = append(keys, to)
	}
	for _, b := range keys {
		if s := h.performance; s != nil && s.enabled[b.history] {
			add("性能采样", "", b.name, historyEffect(b.history))
		}
		if s := h.inspection; s != nil {
			// Inspection history is loaded lazily on first connection. Do not
			// call state() on a made-up source: it would pause a live plan.
			v := s.states[b.inspection]
			message := historyEffect(b.history) + "。巡检历史按名称和连接指纹保留"
			if v != nil && (v.Enabled || v.Running || v.readError || len(v.Reports) > 0) {
				add("巡检", "", b.name, message, v.At, v.Enabled, v.Notify, v.Running)
			} else if s.dir != "" {
				if _, err := os.Lstat(s.file(b.inspection)); !os.IsNotExist(err) {
					add("巡检", "", b.name, message)
				}
			}
		}
	}
	if s := h.team; s != nil && from.grant != to.grant {
		var retained []any
		var lose, gain int
		for _, name := range slices.Sorted(maps.Keys(s.users)) {
			u := s.users[name]
			if u.Role == "admin" {
				continue
			}
			match := func(key string) bool { return key != "" && slices.Contains(u.Grants, key) }
			before, after := match(from.grant), match(to.grant)
			if !before && !after {
				continue
			}
			if s.personal {
				// Do not disclose dormant usernames in single-user mode.
				// Bind their actual identities to the confirmation privately.
				retained = append(retained, []any{name, u.Role, u.Disabled, before, after})
				if before {
					lose++
				}
				if after {
					gain++
				}
				continue
			}
			message := "原只读授权将失效"
			if after {
				message = "将匹配该成员已保存的只读授权"
			}
			if u.Disabled {
				message += "（账号已停用）"
			}
			add("成员授权", "", name, message, u.Role, u.Disabled, before, after)
		}
		if len(retained) > 0 {
			add("成员授权", "", "保留的团队授权", fmt.Sprintf("切回团队模式后，原授权将有 %d 项不再匹配，修改后的资产将匹配 %d 项授权（含已停用账号）", lose, gain), retained)
		}
	}
	return items, definitions
}
