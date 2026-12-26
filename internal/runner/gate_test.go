package runner

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestUIDGateSerializesSameUIDAndEnforcesSpacing(t *testing.T) {
	gate := NewUIDGate()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstEnd, secondStart time.Time

	wg.Add(2)
	go func() {
		defer wg.Done()
		rel, ok := gate.Acquire(context.Background(), "12345", 80*time.Millisecond)
		if !ok {
			t.Error("first acquire failed")
			return
		}
		time.Sleep(40 * time.Millisecond)
		mu.Lock()
		firstEnd = time.Now()
		mu.Unlock()
		rel()
	}()
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		rel, ok := gate.Acquire(context.Background(), "12345", 80*time.Millisecond)
		if !ok {
			t.Error("second acquire failed")
			return
		}
		mu.Lock()
		secondStart = time.Now()
		mu.Unlock()
		rel()
	}()
	wg.Wait()

	if gap := secondStart.Sub(firstEnd); gap < 65*time.Millisecond {
		t.Fatalf("same-UID turn gap = %v, want >= 65ms", gap)
	}
}

func TestUIDGateAllowsDifferentUIDsConcurrently(t *testing.T) {
	gate := NewUIDGate()
	rel1, ok1 := gate.Acquire(context.Background(), "111", 500*time.Millisecond)
	if !ok1 {
		t.Fatal("uid 111 acquire failed")
	}
	defer rel1()

	start := time.Now()
	rel2, ok2 := gate.Acquire(context.Background(), "222", 500*time.Millisecond)
	if !ok2 {
		t.Fatal("uid 222 acquire failed")
	}
	rel2()
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("different UIDs must not block each other, elapsed = %v", elapsed)
	}
}

func TestEgressGateStaggersSharedIPOnlyAndIsolates412(t *testing.T) {
	gate := NewEgressGate()
	now := time.Unix(1700000000, 0)
	gate.nowFn = func() time.Time { return now }

	if w := gate.ReserveOpeningSlot("direct"); w != 0 {
		t.Fatalf("first direct slot = %v, want 0", w)
	}
	if w := gate.ReserveOpeningSlot("direct"); w != 75*time.Millisecond {
		t.Fatalf("second direct slot = %v, want 75ms", w)
	}
	if w := gate.ReserveOpeningSlot("1.2.3.4:8080"); w != 0 {
		t.Fatalf("distinct proxy first slot = %v, want 0", w)
	}

	// 412 cooldown applies only to that egress IP and does not double-escalate inside active window.
	if d := gate.Record412("1.2.3.4:8080"); d != 15*time.Second {
		t.Fatalf("first 412 cooldown = %v, want 15s", d)
	}
	if rem := gate.CooldownRemaining("direct"); rem != 0 {
		t.Fatalf("unrelated egress direct cooldown = %v, want 0", rem)
	}
	if d := gate.Record412("1.2.3.4:8080"); d != 15*time.Second {
		t.Fatalf("duplicate 412 inside window escalated to %v", d)
	}

	// After window expires, next 412 escalates to 30s, then 60s.
	now = now.Add(16 * time.Second)
	if d := gate.Record412("1.2.3.4:8080"); d != 30*time.Second {
		t.Fatalf("second 412 cooldown = %v, want 30s", d)
	}
	now = now.Add(31 * time.Second)
	if d := gate.Record412("1.2.3.4:8080"); d != 60*time.Second {
		t.Fatalf("third 412 cooldown = %v, want 60s", d)
	}
	gate.Clear412("1.2.3.4:8080")
	if rem := gate.CooldownRemaining("1.2.3.4:8080"); rem != 0 {
		t.Fatalf("cooldown after clear = %v, want 0", rem)
	}
}
