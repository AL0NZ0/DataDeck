package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const (
	checkVerified = "verified"
	checkMissing  = "missing"
	checkCorrupt  = "corrupt"
	checkUnknown  = "unknown"
	checkPending  = "unchecked"

	backupCheckPeriod = 6 * time.Hour
	backupCheckMaxAge = 24 * time.Hour
)

// Published checks are immutable. Keep the last success even if a later
// observation fails. File identity is process-local, never trusted on restart.
type backupCheck struct {
	Status     string    `json:"status"`
	CheckedAt  time.Time `json:"checkedAt,omitzero"`
	VerifiedAt time.Time `json:"verifiedAt,omitzero"`
	info       os.FileInfo
}

func checkedBackup(previous *backupCheck, status string, info os.FileInfo) *backupCheck {
	c := &backupCheck{Status: status, CheckedAt: time.Now(), info: info}
	if status == checkVerified {
		c.VerifiedAt = c.CheckedAt
	} else if previous != nil {
		c.VerifiedAt = previous.VerifiedAt
	}
	return c
}

func pendingBackup(previous *backupCheck) *backupCheck {
	c := &backupCheck{Status: checkPending}
	if previous != nil {
		c.VerifiedAt = previous.VerifiedAt
	}
	return c
}

func (c *backupCheck) due(now time.Time) bool {
	return c == nil || c.CheckedAt.After(now) || now.Sub(c.CheckedAt) >= backupCheckPeriod
}

func (c *backupCheck) current(now time.Time) *backupCheck {
	if c == nil || c.Status == checkVerified && (c.VerifiedAt.After(now) || now.Sub(c.VerifiedAt) > backupCheckMaxAge) {
		return pendingBackup(c)
	}
	return c
}

func archiveMetadata(path string, size int64) (os.FileInfo, string) {
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil, checkMissing
	case err != nil || !info.Mode().IsRegular():
		return nil, checkUnknown
	case info.Size() != size:
		return info, checkCorrupt
	}
	return info, ""
}

func sameArchiveFile(a, b os.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

// Cheap metadata checks immediately invalidate a cached success if a local
// file disappears or is replaced. Never hash archives or contact S3 on GET.
func (b *backupService) localCheck(e backupEntry, now time.Time) *backupCheck {
	c := e.LocalCheck.current(now)
	info, status := archiveMetadata(b.path(e.ID), e.Bytes)
	if status != "" {
		return checkedBackup(c, status, info)
	}
	if !sameArchiveFile(c.info, info) {
		return pendingBackup(c)
	}
	return c
}

func (b *backupService) checkLocal(ctx context.Context, e backupEntry, now time.Time) *backupCheck {
	if !e.LocalCheck.due(now) && b.localCheck(e, now).Status == e.LocalCheck.Status {
		return nil
	}
	f, check, err := inspectBackup(ctx, b.path(e.ID), e, e.LocalCheck)
	if err == nil {
		f.Close()
	}
	return check
}

// Never download an object in the background. A content length or ETag
// alone cannot establish that a remote copy matches the catalog.
func (s *s3BackupStore) check(ctx context.Context, e backupEntry) string {
	key, err := s.key(e.ID)
	if err != nil {
		return checkUnknown
	}
	obj, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: &s.bucket, Key: key, ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		var response interface{ HTTPStatusCode() int }
		if errors.As(err, &response) && response.HTTPStatusCode() == http.StatusNotFound {
			return checkMissing
		}
		return checkUnknown
	}
	if obj.ContentLength == nil {
		return checkUnknown
	}
	if *obj.ContentLength != e.Bytes {
		return checkCorrupt
	}
	if obj.ChecksumSHA256 == nil || obj.ChecksumType != "" && obj.ChecksumType != types.ChecksumTypeFullObject {
		return checkPending
	}
	sum, err := base64.StdEncoding.DecodeString(*obj.ChecksumSHA256)
	if err != nil || len(sum) != 32 {
		return checkUnknown
	}
	if hex.EncodeToString(sum) != e.SHA256 {
		return checkCorrupt
	}
	return checkVerified
}

// One worker checks one catalog entry at a time. It does not reserve the
// backup slot or delay scheduled backups, restores or safety copies.
func (b *backupService) checkLoop() {
	defer b.wg.Done()
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case now := <-ticker.C:
			b.checkNext(now)
		}
	}
}

func (b *backupService) checkNext(now time.Time) {
	b.mu.Lock()
	if b.active != nil || len(b.Backups) == 0 || b.ctx.Err() != nil {
		b.mu.Unlock()
		return
	}
	// Count from the tail so new backups prepended during a round cannot
	// starve older entries.
	b.checkIndex %= len(b.Backups)
	e := b.Backups[len(b.Backups)-1-b.checkIndex]
	b.checkIndex++
	store := b.store
	b.mu.Unlock()

	var local, remote *backupCheck
	if e.Local {
		ctx, cancel := context.WithTimeout(b.ctx, 5*time.Minute)
		local = b.checkLocal(ctx, e, now)
		cancel()
	} else if e.Remote {
		// A fetch can stop after publishing its file but before saving the
		// catalog. Never accept an orphan by filename or size alone.
		if _, status := archiveMetadata(b.path(e.ID), e.Bytes); status == "" {
			ctx, cancel := context.WithTimeout(b.ctx, 5*time.Minute)
			f, check, err := inspectBackup(ctx, b.path(e.ID), e, nil)
			cancel()
			if err == nil {
				f.Close()
				local = check
			}
		}
	}
	if e.tracksRemote() && store != nil && e.matchesStore(store) && e.RemoteCheck.due(now) && b.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(b.ctx, 15*time.Second)
		status := checkUnknown
		if checker, ok := store.(interface {
			check(context.Context, backupEntry) string
		}); ok {
			status = checker.check(ctx, e)
		}
		cancel()
		remote = checkedBackup(e.RemoteCheck, status, nil)
	}
	if local == nil && remote == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	i, current := b.entry(e.ID)
	if i < 0 || b.ctx.Err() != nil || current.LocalCheck != e.LocalCheck || current.RemoteCheck != e.RemoteCheck {
		return
	}
	if local != nil && !e.Local && !current.Local && current.Remote && b.active == nil {
		if info, status := archiveMetadata(b.path(e.ID), e.Bytes); status == "" && sameArchiveFile(local.info, info) {
			b.Backups[i].Local = true
			b.Backups[i].LocalCheck = local
		}
	} else if local != nil && current.Local {
		b.Backups[i].LocalCheck = local
	}
	if remote != nil {
		next := &b.Backups[i]
		next.RemoteCheck = remote
		if remote.Status == checkVerified {
			if !current.Remote {
				next.RemoteError = ""
			}
			next.Remote = true
			next.RemoteRef = remoteObjectRef(store, e.ID)
		}
	}
	b.checkSaveFailed = b.save() != nil
}
