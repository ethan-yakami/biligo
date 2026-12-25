package runner

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	directOpeningSlotStep    = 75 * time.Millisecond
	directOpeningSlotWindow  = 2 * time.Second
	directOpeningSlotMaxWait = 1200 * time.Millisecond
	directEgressLockStale    = 2 * time.Second
)

type direct412State struct {
	Streak     int   `json:"streak"`
	UntilUnix  int64 `json:"until_unix_ms"`
	UpdatedAt  int64 `json:"updated_at_ms"`
}

func withFileLock(lockPath string, fn func()) {
	for attempt := 0; attempt < 20; attempt++ {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_ = f.Close()
			defer func() { _ = os.Remove(lockPath) }()
			fn()
			return
		}
		if !os.IsExist(err) {
			fn()
			return
		}
		if info, statErr := os.Stat(lockPath); statErr == nil && time.Since(info.ModTime()) >= directEgressLockStale {
			_ = os.Remove(lockPath)
			continue
		}
		time.Sleep(5 * time.Millisecond)
	}
	fn()
}

func reserveDirectOpeningSlotInDir(dir string, now time.Time) time.Duration {
	if dir == "" {
		return 0
	}
	slotPath := filepath.Join(dir, "biligo-direct-launch.slot")
	lockPath := slotPath + ".lock"
	var wait time.Duration
	withFileLock(lockPath, func() {
		nowMs := now.UnixMilli()
		var nextMs int64
		if raw, err := os.ReadFile(slotPath); err == nil {
			if parsed, pErr := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64); pErr == nil {
				nextMs = parsed
			}
		}
		stepMs := directOpeningSlotStep.Milliseconds()
		windowMs := directOpeningSlotWindow.Milliseconds()
		if nextMs == 0 || nowMs-nextMs > windowMs || nextMs < nowMs {
			// First launcher in this sale window fires immediately at T+0 (no added delay).
			nextMs = nowMs + stepMs
			wait = 0
		} else {
			assigned := nextMs
			nextMs = assigned + stepMs
			wait = time.Duration(assigned-nowMs) * time.Millisecond
			if wait > directOpeningSlotMaxWait {
				wait = directOpeningSlotMaxWait
			}
		}
		_ = os.WriteFile(slotPath, []byte(strconv.FormatInt(nextMs, 10)), 0o600)
	})
	return wait
}

// reserveDirectOpeningSlot assigns a staggered launch slot across all local
// direct-IP Biligo processes firing at the same sale start (75ms apart).
// Disabled during unit tests unless called via reserveDirectOpeningSlotInDir.
func reserveDirectOpeningSlot() time.Duration {
	if testing.Testing() {
		return 0
	}
	return reserveDirectOpeningSlotInDir(os.TempDir(), time.Now())
}

func direct412CooldownForStreak(streak int) time.Duration {
	switch {
	case streak <= 1:
		return 15 * time.Second
	case streak == 2:
		return 30 * time.Second
	default:
		return 60 * time.Second
	}
}

func recordDirectEgress412InDir(dir string, now time.Time) time.Duration {
	if dir == "" {
		return 15 * time.Second
	}
	statePath := filepath.Join(dir, "biligo-direct-412.json")
	lockPath := statePath + ".lock"
	cooldown := 15 * time.Second
	withFileLock(lockPath, func() {
		var st direct412State
		if raw, err := os.ReadFile(statePath); err == nil {
			_ = json.Unmarshal(raw, &st)
		}
		nowMs := now.UnixMilli()
		// If we are still within an active cooldown window, keep the existing timer
		// rather than letting sibling in-flight 412s double-escalate the streak.
		if st.UntilUnix > nowMs {
			cooldown = time.Duration(st.UntilUnix-nowMs) * time.Millisecond
			return
		}
		// Reset streak if the previous block cleared more than 2 minutes ago.
		if st.UpdatedAt > 0 && nowMs-st.UpdatedAt > int64(2*time.Minute/time.Millisecond) {
			st.Streak = 0
		}
		st.Streak++
		cooldown = direct412CooldownForStreak(st.Streak)
		st.UntilUnix = nowMs + cooldown.Milliseconds()
		st.UpdatedAt = nowMs
		if encoded, err := json.Marshal(st); err == nil {
			_ = os.WriteFile(statePath, encoded, 0o600)
		}
	})
	return cooldown
}

func clearDirectEgress412InDir(dir string) {
	if dir == "" {
		return
	}
	statePath := filepath.Join(dir, "biligo-direct-412.json")
	if _, err := os.Stat(statePath); os.IsNotExist(err) {
		return
	}
	lockPath := statePath + ".lock"
	withFileLock(lockPath, func() {
		_ = os.Remove(statePath)
	})
}

func directEgress412RemainingInDir(dir string, now time.Time) time.Duration {
	if dir == "" {
		return 0
	}
	statePath := filepath.Join(dir, "biligo-direct-412.json")
	raw, err := os.ReadFile(statePath)
	if err != nil {
		return 0
	}
	var st direct412State
	if err := json.Unmarshal(raw, &st); err != nil {
		return 0
	}
	remMs := st.UntilUnix - now.UnixMilli()
	if remMs <= 0 {
		return 0
	}
	return time.Duration(remMs) * time.Millisecond
}

func recordDirectEgress412() time.Duration {
	if testing.Testing() {
		return 0
	}
	return recordDirectEgress412InDir(os.TempDir(), time.Now())
}

func clearDirectEgress412() {
	if testing.Testing() {
		return
	}
	clearDirectEgress412InDir(os.TempDir())
}

func directEgress412Remaining() time.Duration {
	if testing.Testing() {
		return 0
	}
	return directEgress412RemainingInDir(os.TempDir(), time.Now())
}
