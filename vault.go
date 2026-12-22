package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// The key lives beside the state file, both at 0600. It protects renders of the
// credential store, not the host itself: anyone who can read the data directory
// can decrypt. Use full-disk encryption for at-rest protection against disk theft.
const (
	vaultKeyFile = "secret.key"
	vaultAD      = "datadeck-vault-v1"
)

// The key is created on first use. A deployment that never stores a password
// leaves no key material behind, and the state directory stays empty.
type vault struct {
	dir string
	key []byte
}

func newVault(dir string) (*vault, error) {
	v := &vault{dir: dir}
	if dir == "" {
		key := make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, errors.New("无法生成加密密钥")
		}
		v.key = key
		return v, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, vaultKeyFile))
	switch {
	case err == nil:
		key, decodeErr := hex.DecodeString(strings.TrimSpace(string(raw)))
		if decodeErr != nil || len(key) != 32 {
			return nil, errors.New("加密密钥文件已损坏，无法读取已保存的连接凭据")
		}
		v.key = key
	case !os.IsNotExist(err):
		return nil, errors.New("无法读取加密密钥文件，请检查权限")
	}
	return v, nil
}

// materialize writes the key file if it does not exist yet. Callers hold the
// asset service lock, so two saves cannot race to create different keys.
func (v *vault) materialize() error {
	if len(v.key) > 0 {
		return nil
	}
	if v.dir == "" {
		return nil
	}
	if err := os.MkdirAll(v.dir, 0700); err != nil {
		return errors.New("无法创建状态目录，请检查权限")
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return errors.New("无法生成加密密钥")
	}
	path := filepath.Join(v.dir, vaultKeyFile)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		// Another writer won the race; adopt the file it produced.
		if raw, readErr := os.ReadFile(path); readErr == nil {
			if existing, decErr := hex.DecodeString(strings.TrimSpace(string(raw))); decErr == nil && len(existing) == 32 {
				v.key = existing
				return nil
			}
		}
		return errors.New("无法创建加密密钥文件，请检查目录权限")
	}
	if _, err = f.WriteString(hex.EncodeToString(key) + "\n"); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(path)
		return errors.New("无法写入加密密钥文件")
	}
	v.key = key
	return nil
}

// Keys are derived per record so one leaked key does not expose a second field.
func (v *vault) subkey(purpose string) []byte {
	sum := sha256.Sum256(append(append([]byte{}, v.key...), purpose...))
	return sum[:]
}

func (v *vault) seal(purpose, plain string) (string, error) {
	if err := v.materialize(); err != nil {
		return "", err
	}
	block, err := aes.NewCipher(v.subkey(purpose))
	if err != nil {
		return "", errors.New("加密失败")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", errors.New("加密失败")
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err = rand.Read(nonce); err != nil {
		return "", errors.New("加密失败")
	}
	sealed := gcm.Seal(nonce, nonce, []byte(plain), []byte(vaultAD))
	return base64.StdEncoding.EncodeToString(sealed), nil
}

func (v *vault) open(purpose, encoded string) (string, error) {
	if len(v.key) == 0 {
		// A stored secret without a key means the key file was lost or replaced.
		return "", errors.New("密钥文件缺失，无法解密已保存的密码")
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", errors.New("密文格式无效")
	}
	block, err := aes.NewCipher(v.subkey(purpose))
	if err != nil {
		return "", errors.New("解密失败")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil || len(raw) < gcm.NonceSize() {
		return "", errors.New("解密失败")
	}
	plain, err := gcm.Open(nil, raw[:gcm.NonceSize()], raw[gcm.NonceSize():], []byte(vaultAD))
	if err != nil {
		return "", errors.New("解密失败，密钥可能已被替换")
	}
	return string(plain), nil
}

// fingerprint lets the UI show that a stored secret exists without revealing it.
func fingerprint(secret string) string {
	sum := sha256.Sum256([]byte(vaultAD + "\x00" + secret))
	return hex.EncodeToString(sum[:6])
}
