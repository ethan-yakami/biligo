package runner

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	uidOrderLeaseStaleAfter  = 2500 * time.Millisecond
	restockUIDLeaseStaleAfter = 900 * time.Millisecond
	uidOrderPollStep         = 25 * time.Millisecond
	uidDefaultMinSpacing     = 160 * time.Millisecond
)

var dedeUserIDPattern = regexp.MustCompile(`(?:^|[;\s,"'])DedeUserID["']?\s*[:=]\s*["']?(\d+)`)

type uidLockEntry struct {
	mu       sync.Mutex
	lastDone time.Time
}

var (
	uidLocksMu sync.Mutex
	uidLocks   = make(map[string]*uidLockEntry)
)

func uidLockFor(uid string) *uidLockEntry {
	uidLocksMu.Lock()
	defer uidLocksMu.Unlock()
	entry, ok := uidLocks[uid]
	if !ok {
		entry = &uidLockEntry{}
		uidLocks[uid] = entry
	}
	return entry
}

// extractDedeUserID extracts Bilibili's numeric UID from raw cookie header or JSON cookie payloads.
func extractDedeUserID(cookie string) string {
	match := dedeUserIDPattern.FindStringSubmatch(cookie)
	if len(match) < 2 {
		return ""
	}
	return strings.TrimSpace(match[1])
}

// acquireUIDOrderTurn enforces strict serial execution per Bilibili UID across
// both goroutines in the same process (sync.Mutex) and sibling local Biligo
// processes (cross-process lease file). It also enforces at least minSpacing
// between consecutive turns for the same UID so two tasks sharing one account
// never collide on prepare/createV2 and trigger self-inflicted 900001 blocks.
// Different UIDs never block each other.
func acquireUIDOrderTurn(ctx context.Context, cookie string, minSpacing time.Duration) (func(), bool) {
	uid := extractDedeUserID(cookie)
	if uid == "" {
		return func() {}, true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	entry := uidLockFor(uid)

	// Acquire in-process lock with context cancellation support.
	lockedCh := make(chan struct{})
	go func() {
		entry.mu.Lock()
		close(lockedCh)
	}()
	select {
	case <-lockedCh:
	case <-ctx.Done():
		go func() {
			<-lockedCh
			entry.mu.Unlock()
		}()
		return func() {}, false
	}

	// Enforce minimum spacing since the previous turn for this UID finished.
	if minSpacing > 0 && !entry.lastDone.IsZero() {
		if wait := minSpacing - time.Since(entry.lastDone); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				entry.mu.Unlock()
				return func() {}, false
			}
		}
	}

	// Cross-process file lease outside unit tests so multiple local ports
	// sharing one UID strictly serialize Prepare -> Create.
	leasePath := ""
	if !testing.Testing() {
		leasePath = filepath.Join(os.TempDir(), "biligo-uid-"+uid+".lease")
		for {
			f, err := os.OpenFile(leasePath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if err == nil {
				_ = f.Close()
				break
			}
			if !os.IsExist(err) {
				leasePath = ""
				break
			}
			if info, statErr := os.Stat(leasePath); statErr == nil && time.Since(info.ModTime()) >= uidOrderLeaseStaleAfter {
				_ = os.Remove(leasePath)
				continue
			}
			timer := time.NewTimer(uidOrderPollStep)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				entry.mu.Unlock()
				return func() {}, false
			}
		}
	}

	var once sync.Once
	release := func() {
		once.Do(func() {
			if leasePath != "" {
				_ = os.Remove(leasePath)
			}
			entry.lastDone = time.Now()
			entry.mu.Unlock()
		})
	}
	return release, true
}

// acquireRestockUIDLease is a non-blocking cross-process lease helper retained
// for restock compatibility tests.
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
