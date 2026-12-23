package runner

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const restockUIDLeaseStaleAfter = 900 * time.Millisecond

var dedeUserIDPattern = regexp.MustCompile(`(?:^|[;\s,"'])DedeUserID["']?\s*[:=]\s*["']?(\d+)`)

// extractDedeUserID extracts Bilibili's numeric UID from raw cookie header or JSON cookie payloads.
func extractDedeUserID(cookie string) string {
	match := dedeUserIDPattern.FindStringSubmatch(cookie)
	if len(match) < 2 {
		return ""
	}
	return strings.TrimSpace(match[1])
}

// acquireRestockUIDLease coordinates multiple local Biligo processes sharing the
// exact same Bilibili UID during restock order submission so they relay cleanly
// instead of colliding on createV2 and triggering account-level 429 / 900001.
// Different UIDs never block each other, and cookies without DedeUserID bypass locking.
func acquireRestockUIDLease(cookie string) (bool, func()) {
	uid := extractDedeUserID(cookie)
	if uid == "" {
		return true, func() {}
	}
	lockPath := filepath.Join(os.TempDir(), "biligo-restock-uid-"+uid+".lease")
	for attempt := 0; attempt < 2; attempt++ {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_ = f.Close()
			return true, func() {
				_ = os.Remove(lockPath)
			}
		}
		if !os.IsExist(err) {
			return true, func() {}
		}
		info, statErr := os.Stat(lockPath)
		if statErr != nil {
			continue
		}
		if time.Since(info.ModTime()) >= restockUIDLeaseStaleAfter {
			_ = os.Remove(lockPath)
			continue
		}
		return false, func() {}
	}
	return false, func() {}
}
