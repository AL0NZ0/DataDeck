//go:build linux || darwin

package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf8"
)

type entry struct {
	Bytes int64  `json:"bytes"`
	Sum   string `json:"sha256"` // Empty only for directories.
}

type manifest map[string]entry

func (m manifest) encode() []byte {
	raw, _ := json.Marshal(m) // map keys sorted by encoding/json
	return raw
}

func (m manifest) digest() string { return fmt.Sprintf("%x", sha256.Sum256(m.encode())) }

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (m manifest) write(path string) bool {
	f, err := os.OpenFile(filepath.Join(path, "manifest.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return false
	}
	_, err = f.Write(m.encode())
	return errors.Join(err, f.Sync(), f.Close(), syncDir(path)) == nil
}

func validManifest(path, id string) bool {
	name := filepath.Join(path, "manifest.json")
	st, err := os.Lstat(name)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm() != 0600 || !privateDir(path) {
		return false
	}
	raw, err := os.ReadFile(name)
	return err == nil && strings.HasSuffix(id, fmt.Sprintf("-%x", sha256.Sum256(raw)))
}

func copyFile(root *os.Root, name, dest string, expected fs.FileInfo) (entry, error) {
	src, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return entry{}, err
	}
	defer src.Close()
	info, err := src.Stat()
	if err != nil || !os.SameFile(info, expected) {
		return entry{}, errors.New("source changed")
	}
	f, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return entry{}, err
	}
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, hash), src)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil || n != info.Size() {
		return entry{}, errors.New("incomplete copy")
	}
	return entry{n, fmt.Sprintf("%x", hash.Sum(nil))}, nil
}

// Walk only the actual tree. No path in a manifest is ever extracted or used
// to address a file. The destination must not exist, including for drills.
func copyTree(src, dest string) (manifest, error) {
	info, err := os.Lstat(src)
	if err != nil || !info.IsDir() {
		return nil, errors.New("source directory missing")
	}
	stage, err := os.Stat(filepath.Dir(dest))
	if err != nil {
		return nil, err
	}
	dev := info.Sys().(*syscall.Stat_t).Dev
	root, err := os.OpenRoot(src)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	files := manifest{}
	var dirs []string
	err = fs.WalkDir(root.FS(), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		st, err := d.Info()
		if err != nil || !utf8.ValidString(name) || st.Mode().Perm()&0077 != 0 || st.Sys().(*syscall.Stat_t).Dev != dev || os.SameFile(stage, st) {
			return errors.New("unsafe path, mode or mount")
		}
		target := filepath.Join(dest, name)
		switch {
		case st.IsDir():
			files[name] = entry{}
			dirs = append(dirs, target)
			return os.Mkdir(target, 0700)
		case st.Mode().IsRegular() && st.Sys().(*syscall.Stat_t).Nlink == 1:
			files[name], err = copyFile(root, name, target, st)
			return err
		default:
			return errors.New("links and special files are not supported")
		}
	})
	if err != nil {
		return nil, err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := syncDir(dirs[i]); err != nil {
			return nil, err
		}
	}
	return files, nil
}

func (j job) drill(path, id string) (err error) {
	if !validManifest(path, id) {
		return errors.New("快照清单摘要或权限异常")
	}
	tmp, err := os.MkdirTemp(j.vault, ".drill-")
	if err != nil {
		return errors.New("无法创建隔离演练目录")
	}
	defer func() {
		if os.RemoveAll(tmp) != nil {
			err = errors.New("隔离演练目录清理失败")
		}
	}()
	dest := filepath.Join(tmp, "state")
	files, err := copyTree(filepath.Join(path, "state"), dest)
	if err != nil || !strings.HasSuffix(id, "-"+files.digest()) {
		return errors.New("隔离副本与快照清单不符，或文件权限、磁盘空间异常")
	}
	return validate(dest, files)
}
