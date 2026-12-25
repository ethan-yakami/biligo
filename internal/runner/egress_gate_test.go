package runner

import (
	"testing"
	"time"
)

func TestReserveDirectOpeningSlotStaggersSimultaneousLaunches(t *testing.T) {
	dir := t.TempDir()
	base := time.Now()

	w1 := reserveDirectOpeningSlotInDir(dir, base)
	w2 := reserveDirectOpeningSlotInDir(dir, base)
	w3 := reserveDirectOpeningSlotInDir(dir, base)
	if w1 != 0 {
		t.Fatalf("slot 1 = %v, want 0", w1)
	}
	if w2 != 75*time.Millisecond {
		t.Fatalf("slot 2 = %v, want 75ms", w2)
	}
	if w3 != 150*time.Millisecond {
		t.Fatalf("slot 3 = %v, want 150ms", w3)
	}

	// After the 2s window passes, the next launch resets to immediate (0ms).
	wReset := reserveDirectOpeningSlotInDir(dir, base.Add(3*time.Second))
	if wReset != 0 {
		t.Fatalf("slot after window reset = %v, want 0", wReset)
	}
}

func TestDirectEgress412CooldownEscalatesAndClears(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()

	if rem := directEgress412RemainingInDir(dir, now); rem != 0 {
		t.Fatalf("initial remaining = %v, want 0", rem)
	}
	cd1 := recordDirectEgress412InDir(dir, now)
	if cd1 != 15*time.Second {
		t.Fatalf("streak 1 cooldown = %v, want 15s", cd1)
	}
	// Duplicate 412 during active window must NOT double-escalate.
	cdDup := recordDirectEgress412InDir(dir, now.Add(time.Second))
	if cdDup < 13*time.Second || cdDup > 15*time.Second {
		t.Fatalf("duplicate 412 cooldown = %v, want ~14s remaining", cdDup)
	}
	if rem := directEgress412RemainingInDir(dir, now.Add(5*time.Second)); rem != 10*time.Second {
		t.Fatalf("remaining at +5s = %v, want 10s", rem)
	}
	// Next 412 after cooldown expires escalates to 30s.
	t2 := now.Add(16 * time.Second)
	cd2 := recordDirectEgress412InDir(dir, t2)
	if cd2 != 30*time.Second {
		t.Fatalf("streak 2 cooldown = %v, want 30s", cd2)
	}
	// Next 412 after 30s expires escalates to 60s.
	t3 := t2.Add(31 * time.Second)
	cd3 := recordDirectEgress412InDir(dir, t3)
	if cd3 != 60*time.Second {
		t.Fatalf("streak 3 cooldown = %v, want 60s", cd3)
	}
	// Clean 200 clears cooldown immediately.
	clearDirectEgress412InDir(dir)
	if rem := directEgress412RemainingInDir(dir, t3.Add(time.Second)); rem != 0 {
		t.Fatalf("remaining after clear = %v, want 0", rem)
	}
}
