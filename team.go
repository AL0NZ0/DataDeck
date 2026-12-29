package main

import (
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

type teamUser struct {
	Name     string   `json:"name"`
	Role     string   `json:"role"`
	Disabled bool     `json:"disabled"`
	Grants   []string `json:"grants"`
	Salt     string   `json:"-"`
	Hash     []byte   `json:"-"`
}
type teamSession struct {
	Name   string
	Secret [32]byte
	Until  time.Time
}
type loginFailures struct {
	Count int
	Until time.Time
}
type teamService struct {
	personal    bool
	db          *sql.DB
	mu          sync.Mutex
	users       map[string]teamUser
	sessions    map[string]teamSession
	failures    map[string]loginFailures
	invalidated map[string]time.Time
	// Bound the work of password verification independently of session reads.
	credentials sync.Mutex
}
type teamAsset struct {
	Key         string `json:"key"`
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	Environment string `json:"environment"`
	Online      bool   `json:"online"`
}

var teamName = regexp.MustCompile(`^[a-z][a-z0-9_.-]{2,31}$`)
var teamStorageError = errors.New("团队账户或审计库不可用，请检查私有状态文件和备份")
var teamDenied = errors.New("当前账号无此权限")
var teamLoginError = errors.New("账号或密码错误，或账号已停用")

func validTeamRole(role string) bool {
	return role == "admin" || role == "analyst" || role == "observer"
}
func validPassword(p string) bool {
	return utf8.RuneCountInString(strings.TrimSpace(p)) >= 12 && len(p) <= 256
}
func teamDigest(password, salt string) []byte {
	hash, err := pbkdf2.Key(sha256.New, password, []byte(salt), 600000, 32)
	if err != nil {
		panic("invalid PBKDF2 parameters")
	}
	return hash
}
func (u *teamUser) setPassword(p string) {
	u.Salt = rand.Text()
	u.Hash = teamDigest(p, u.Salt)
}

// Both modes require login. A missing database cannot start without a bootstrap password.
func newTeam(path, bootstrap string, teamMode bool) (*teamService, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, teamStorageError
	}
	st, err := os.Lstat(abs)
	fresh := os.IsNotExist(err)
	if fresh {
		if !validPassword(bootstrap) {
			return nil, errors.New("首次启动请设置 DATADECK_ADMIN_PASSWORD，至少 12 个字符，最多 256 字节")
		}
		if os.MkdirAll(filepath.Dir(abs), 0700) != nil {
			return nil, teamStorageError
		}
		f, err := os.OpenFile(abs, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil || f.Close() != nil {
			return nil, teamStorageError
		}
	} else if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() == 0 {
		return nil, teamStorageError
	}
	dsn := (&url.URL{Scheme: "file", Path: abs, RawQuery: "mode=rw&_busy_timeout=3000"}).String()
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, teamStorageError
	}
	db.SetMaxOpenConns(1)
	s := &teamService{personal: !teamMode, db: db, users: map[string]teamUser{}, sessions: map[string]teamSession{}, failures: map[string]loginFailures{}, invalidated: map[string]time.Time{}}
	if s.load(fresh, bootstrap) != nil {
		db.Close()
		return nil, teamStorageError
	}
	if u := s.users["admin"]; s.personal && (u.Disabled || u.Role != "admin") {
		db.Close()
		return nil, errors.New("个人模式要求原 admin 账号仍有管理员权限且未停用，请先在团队模式恢复账号")
	}
	return s, nil
}
func (s *teamService) load(fresh bool, bootstrap string) error {
	if fresh {
		tx, err := s.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		_, err = tx.Exec(`CREATE TABLE members(name TEXT PRIMARY KEY, role TEXT NOT NULL, disabled INTEGER NOT NULL, grants TEXT NOT NULL, salt TEXT NOT NULL, digest BLOB NOT NULL);
 CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, actor TEXT NOT NULL, route TEXT NOT NULL, target TEXT NOT NULL, status INTEGER NOT NULL);
 CREATE TRIGGER trim_events AFTER INSERT ON events BEGIN DELETE FROM events WHERE id<=NEW.id-5000; END;`)
		if err != nil {
			return err
		}
		u := teamUser{Name: "admin", Role: "admin"}
		u.setPassword(bootstrap)
		if _, err = tx.Exec("INSERT INTO members VALUES('admin','admin',0,'[]',?,?)", u.Salt, u.Hash); err != nil {
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
	}
	if _, err := s.db.Exec("SELECT id,at,actor,route,target,status FROM events LIMIT 0"); err != nil {
		return err
	}
	rows, err := s.db.Query("SELECT name,role,disabled,grants,salt,digest FROM members")
	if err != nil {
		return err
	}
	defer rows.Close()
	admins := 0
	for rows.Next() {
		var u teamUser
		var grants string
		if rows.Scan(&u.Name, &u.Role, &u.Disabled, &grants, &u.Salt, &u.Hash) != nil || json.Unmarshal([]byte(grants), &u.Grants) != nil || !teamName.MatchString(u.Name) || !validTeamRole(u.Role) || len(u.Hash) != 32 || len(u.Salt) < 16 {
			return teamStorageError
		}
		if u.Role == "admin" && !u.Disabled {
			admins++
		}
		s.users[u.Name] = u
	}
	if admins == 0 {
		return teamStorageError
	}
	return rows.Err()
}

func (s *teamService) login(name, password string) (string, string, teamUser, time.Time, error) {
	s.credentials.Lock()
	defer s.credentials.Unlock()
	u, err := s.verify(name, password)
	if err != nil {
		return "", "", teamUser{}, time.Time{}, err
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	var oldest string
	for k, v := range s.sessions {
		if !now.Before(v.Until) {
			delete(s.sessions, k)
			continue
		}
		if v.Name == name {
			count++
			if oldest == "" || v.Until.Before(s.sessions[oldest].Until) {
				oldest = k
			}
		}
	}
	if count >= 8 {
		delete(s.sessions, oldest)
	}
	id, secret := rand.Text(), rand.Text()
	until := now.Add(8 * time.Hour)
	s.sessions[id] = teamSession{name, sha256.Sum256([]byte(secret)), until}
	return id, secret, u, until, nil
}

// Caller holds credentials. Reauthentication shares login throttling without creating a session.
func (s *teamService) verify(name, password string) (teamUser, error) {
	now := time.Now()
	s.mu.Lock()
	u, ok := s.users[name]
	bucket := name
	if !ok || (s.personal && name != "admin") {
		ok = false
		bucket = ""
		u = s.users["admin"]
	}
	f := s.failures[bucket]
	s.mu.Unlock()
	if !now.Before(f.Until) {
		f = loginFailures{Until: now.Add(5 * time.Minute)}
	}
	if f.Count >= 5 {
		return teamUser{}, errLoginLimited
	}
	matched := subtle.ConstantTimeCompare(teamDigest(password, u.Salt), u.Hash) == 1
	s.mu.Lock()
	defer s.mu.Unlock()
	if !ok || u.Disabled || !matched {
		f.Count++
		s.failures[bucket] = f
		return teamUser{}, teamLoginError
	}
	delete(s.failures, bucket)
	return u, nil
}
func (s *teamService) recheck(password string) error {
	s.credentials.Lock()
	defer s.credentials.Unlock()
	_, err := s.verify("admin", password)
	return err
}

var errLoginLimited = errors.New("尝试次数过多，请稍后再试")

func (s *teamService) revoke(name string) {
	for k, v := range s.sessions {
		if v.Name == name {
			delete(s.sessions, k)
		}
	}
	delete(s.failures, name)
}
func (s *teamService) save(u teamUser) error {
	data, _ := json.Marshal(u.Grants)
	_, err := s.db.Exec(`INSERT INTO members VALUES(?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET role=excluded.role,disabled=excluded.disabled,grants=excluded.grants,salt=excluded.salt,digest=excluded.digest`, u.Name, u.Role, u.Disabled, string(data), u.Salt, u.Hash)
	if err != nil {
		return teamStorageError
	}
	s.users[u.Name] = u
	if u.Disabled || u.Role != "admin" {
		s.invalidated[u.Name] = time.Now()
	}
	s.revoke(u.Name)
	return nil
}

type teamEdit struct {
	Name     string   `json:"name"`
	Role     string   `json:"role"`
	Disabled bool     `json:"disabled"`
	Grants   []string `json:"grants"`
	Password string   `json:"password"`
}

func (s *teamService) edit(actor string, in teamEdit, create bool, h *hub) error {
	if s.personal {
		return teamDenied
	}
	if !teamName.MatchString(in.Name) || !validTeamRole(in.Role) {
		return errors.New("账号以小写字母开头，限 3 至 32 位小写字母、数字、点、下划线和短横线，请选择有效角色")
	}
	if actor == in.Name {
		return errors.New("不能修改自己的角色和状态，请使用个人改密")
	}
	if (create || in.Password != "") && !validPassword(in.Password) {
		return errors.New("密码至少 12 个字符，最多 256 字节")
	}
	if in.Role == "admin" {
		in.Grants = []string{}
	}
	s.credentials.Lock()
	defer s.credentials.Unlock()
	s.mu.Lock()
	old, exists := s.users[in.Name]
	full := len(s.users) >= 100
	s.mu.Unlock()
	if exists == create || create && full {
		return errors.New("账号已存在、不存在或达到 100 人上限")
	}
	u := teamUser{Name: in.Name, Role: in.Role, Disabled: in.Disabled, Grants: in.Grants, Salt: old.Salt, Hash: old.Hash}
	if in.Password != "" {
		u.setPassword(in.Password)
	}
	// Password hashing can outlive the asset shown by the form. Validate
	// grants at commit time under the same profiles -> team lock order as
	// impact review. Keep the profile registry stable through s.save.
	if len(in.Grants) > 0 {
		if h == nil {
			return teamDenied
		}
		if h.profiles != nil {
			h.profiles.mu.Lock()
			defer h.profiles.mu.Unlock()
		}
		assets := h.teamAssetsLocked()
		seen := map[string]bool{}
		for _, g := range in.Grants {
			if seen[g] || !slices.ContainsFunc(assets, func(a teamAsset) bool { return a.Key == g }) {
				return errors.New("授权资产已变化或重复，请刷新")
			}
			seen[g] = true
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Two administrators may try to disable each other concurrently.
	if admin := s.users[actor]; admin.Disabled || admin.Role != "admin" {
		return teamDenied
	}
	return s.save(u)
}

// Pending orders never survive restart. Revocations within this process
// must also invalidate them, even if the account is later promoted again.
func (s *teamService) validSigners(events []changeEvent) bool {
	if s == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range events {
		u := s.users[e.Actor]
		if u.Disabled || u.Role != "admin" || !e.At.After(s.invalidated[e.Actor]) {
			return false
		}
	}
	return true
}

func (s *teamService) changePassword(name, old, next string) error {
	if !validPassword(next) || old == next {
		return errors.New("新密码须不同于原密码，至少 12 个字符，最多 256 字节")
	}
	s.credentials.Lock()
	defer s.credentials.Unlock()
	s.mu.Lock()
	u := s.users[name]
	s.mu.Unlock()
	if u.Disabled || subtle.ConstantTimeCompare(teamDigest(old, u.Salt), u.Hash) != 1 {
		return teamLoginError
	}
	u.setPassword(next)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.save(u)
}

// Authorizations include the asset ID, endpoint, database user, TLS,
// environment and display name. Never grant a temporary or writable session.
func grantKey(src *source) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(historyKey(src)+"\x00"+src.Info.Environment)))
}
func (h *hub) teamAssets() []teamAsset {
	if h.profiles != nil {
		h.profiles.mu.Lock()
		defer h.profiles.mu.Unlock()
	}
	return h.teamAssetsLocked()
}

// Caller holds profiles.mu when the registry is configured.
func (h *hub) teamAssetsLocked() []teamAsset {
	out := []teamAsset{}
	online := map[string]bool{}
	for _, i := range h.list() {
		src := h.get(i.ID)
		if src == nil || i.Writable || i.SyncOnly {
			continue
		}
		key := grantKey(src)
		online[key] = true
		if i.Demo {
			out = append(out, teamAsset{key, i.Name, i.Kind, "demo", true})
		}
	}
	if h.profiles != nil {
		for _, p := range h.profiles.records {
			if p.Writable {
				continue
			}
			key := bindingForProfile(p).grant
			out = append(out, teamAsset{key, p.Name, p.Kind, p.Environment, online[key]})
		}
	}
	return out
}
func (u teamUser) allows(src *source) bool {
	return src != nil && !src.Info.Writable && !src.Info.SyncOnly && (src.Info.Demo || src.Info.ProfileID != "") && slices.Contains(u.Grants, grantKey(src))
}
