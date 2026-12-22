package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// Seal the entire directory of connections, including host names and owners.
// Keep each state prefix independent, even when several services share a parent.
type profileDisk struct {
	path      string
	keyPath   string
	box       cipher.AEAD
	keyDigest [sha256.Size]byte
}

type sealedProfiles struct {
	Version int    `json:"version"`
	Data    []byte `json:"data"`
}

var errProfileKey = errors.New("资产密钥缺失、权限不安全或格式错误，请检查密钥文件和备份")
var errProfileRead = errors.New("资产文件无法读取或密钥不匹配，已停止加载，请检查备份")
var errProfileWrite = errors.New("无法保存资产，请核对状态目录权限和磁盘空间")

func (d *profileDisk) unlock(create bool) error {
	// Never recreate a key in a running process that already loaded one.
	st, err := os.Lstat(d.keyPath)
	if os.IsNotExist(err) && create && d.box == nil {
		if err = os.MkdirAll(filepath.Dir(d.keyPath), 0700); err != nil {
			return errProfileWrite
		}
		key := make([]byte, 32)
		if _, err = rand.Read(key); err != nil {
			return errProfileKey
		}
		file, err := os.OpenFile(d.keyPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return errProfileKey
		}
		if _, err = file.Write(key); err == nil {
			err = file.Sync()
		}
		if closeErr := file.Close(); err != nil || closeErr != nil {
			return errProfileKey
		}
		st, err = os.Lstat(d.keyPath)
	}
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() != 32 {
		return errProfileKey
	}
	key, err := os.ReadFile(d.keyPath)
	if err != nil || len(key) != 32 {
		return errProfileKey
	}
	digest := sha256.Sum256(key)
	if d.box != nil {
		if d.keyDigest != digest {
			return errProfileKey
		}
		return nil
	}
	d.keyDigest = digest
	block, err := aes.NewCipher(key)
	if err != nil {
		return errProfileKey
	}
	d.box, err = cipher.NewGCMWithRandomNonce(block)
	return err
}

func (d *profileDisk) load() ([]profile, error) {
	if d.path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(d.path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	var envelope sealedProfiles
	if err != nil || json.Unmarshal(raw, &envelope) != nil || envelope.Version != 1 {
		return nil, errProfileRead
	}
	if err = d.unlock(false); err != nil {
		return nil, err
	}
	plain, err := d.box.Open(nil, nil, envelope.Data, []byte("DataDeck profiles v1"))
	if err != nil {
		return nil, errProfileRead
	}
	var records []profile
	if json.Unmarshal(plain, &records) != nil || records == nil || len(records) > profileLimit {
		return nil, errProfileRead
	}
	seen := map[string]bool{}
	for i := range records {
		p := &records[i]
		if p.ID == "" || seen[p.ID] || p.validate() != nil || duplicateProfile(records[:i], p.Name, "") {
			return nil, errProfileRead
		}
		seen[p.ID] = true
	}
	return records, nil
}

func (d *profileDisk) write(records []profile) error {
	if d.path == "" {
		return nil
	}
	if err := d.unlock(true); err != nil {
		return err
	}
	if records == nil {
		records = []profile{}
	}
	plain, err := json.Marshal(records)
	if err != nil {
		return errProfileWrite
	}
	payload := sealedProfiles{Version: 1, Data: d.box.Seal(nil, nil, plain, []byte("DataDeck profiles v1"))}
	if savePrivateJSON(d.path, payload) != nil {
		return errProfileWrite
	}
	return nil
}
