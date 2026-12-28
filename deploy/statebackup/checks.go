//go:build linux || darwin

package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	_ "github.com/mattn/go-sqlite3"
)

const (
	teamDB        = "sync.json.team.sqlite"
	performanceDB = "sync.json.performance.sqlite"
	catalog       = "backups/catalog.json"
)

func checkDB(path string) bool {
	// This is a disposable copy with its own journal and WAL, never the
	// live database or the backup. Do not use immutable=1 (it ignores WAL).
	dsn := (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=rw&_query_only=1"}).String()
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return false
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	var result string
	if _, err = db.Exec("PRAGMA trusted_schema=OFF"); err != nil ||
		db.QueryRow("PRAGMA integrity_check").Scan(&result) != nil || result != "ok" {
		return false
	}
	var ok int
	switch filepath.Base(path) {
	case teamDB:
		err = db.QueryRow(`SELECT EXISTS(SELECT 1 FROM members WHERE role='admin' AND disabled=0)
			AND EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='events')`).Scan(&ok)
	case performanceDB:
		err = db.QueryRow(`SELECT count(*)=2 FROM sqlite_schema WHERE type='table' AND name IN ('samples','recording')`).Scan(&ok)
	default:
		return true
	}
	return err == nil && ok == 1
}

func paired(dir, prefix, domain string) bool {
	key, err := os.ReadFile(filepath.Join(dir, prefix+".key"))
	if err != nil || len(key) != 32 {
		return false
	}
	defer clear(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return false
	}
	box, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return false
	}
	var envelope struct {
		Version int
		Data    []byte
	}
	raw, err := os.ReadFile(filepath.Join(dir, prefix+".json"))
	if err != nil || json.Unmarshal(raw, &envelope) != nil || envelope.Version != 1 {
		return false
	}
	plain, err := box.Open(nil, nil, envelope.Data, []byte(domain))
	if err != nil {
		return false
	}
	defer clear(plain)
	return len(plain) > 0 && plain[0] == '[' && json.Valid(plain)
}

var archivePattern = regexp.MustCompile(`^[A-Z2-7]{26,64}$`)

func archives(raw []byte, files manifest) bool {
	var c struct {
		Backups []struct {
			ID, SHA256    string
			Bytes         int64
			Local, Remote bool
		}
	}
	if json.Unmarshal(raw, &c) != nil || c.Backups == nil {
		return false
	}
	for _, a := range c.Backups {
		if !archivePattern.MatchString(a.ID) || a.Bytes < 1 || len(a.SHA256) != 64 {
			return false
		}
		f, ok := files["backups/"+a.ID+".ddbak"]
		if !ok && a.Remote && !a.Local {
			continue
		}
		if !ok || f.Bytes != a.Bytes || f.Sum != a.SHA256 {
			return false
		}
	}
	return true
}

func validate(dir string, files manifest) error {
	if files[teamDB].Bytes == 0 || files[performanceDB].Bytes == 0 {
		return errors.New("缺少账号或性能历史库")
	}
	for _, kind := range []string{"profiles", "automation"} {
		prefix := "sync.json." + kind
		_, key := files[prefix+".key"]
		_, payload := files[prefix+".json"]
		if (key || payload) && (!key || !payload || !paired(dir, prefix, "DataDeck "+kind+" v1")) {
			return errors.New("资产或自动化任务密钥缺失，或加密数据校验失败")
		}
	}
	for name, f := range files {
		if f.Sum == "" {
			continue
		}
		path := filepath.Join(dir, name)
		switch {
		case strings.HasSuffix(name, ".sqlite"):
			if f.Bytes == 0 || !checkDB(path) {
				return errors.New("SQLite 完整性、关键表或可用管理员检查失败")
			}
		case strings.HasSuffix(name, ".json"):
			raw, err := os.ReadFile(path)
			if err != nil || !json.Valid(raw) || (name == catalog && !archives(raw, files)) {
				return errors.New("状态 JSON 或本地归档清单校验失败")
			}
		case strings.HasPrefix(name, "sync.json.https-") && strings.HasSuffix(name, ".pem"):
			if _, err := tls.LoadX509KeyPair(path, path); err != nil {
				return errors.New("自动 TLS 证书和私钥不匹配")
			}
		}
	}
	return nil
}
