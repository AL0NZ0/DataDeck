package statecheck

import (
	"encoding/hex"
	"regexp"
	"time"
)

var archiveID = regexp.MustCompile(`^[A-Z2-7]{26,64}$`)

func ValidArchive(id string, size int64, checksum string) bool {
	if !archiveID.MatchString(id) || size < 1 || len(checksum) != 64 {
		return false
	}
	_, err := hex.DecodeString(checksum)
	return err == nil
}

func ValidPlan(id, at string, keep int) bool {
	t, err := time.Parse("15:04", at)
	return err == nil && t.Format("15:04") == at && archiveID.MatchString(id) && keep >= 1 && keep <= 100
}
