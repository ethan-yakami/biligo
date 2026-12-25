package runner

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestExtractDedeUserID(t *testing.T) {
	if got := extractDedeUserID("SESSDATA=abc; DedeUserID=523875852; bili_jct=xyz"); got != "523875852" {
		t.Fatalf("got %q, want 523875852", got)
	}
	if got := extractDedeUserID(`{"DedeUserID":"12345"}`); got != "12345" {
		t.Fatalf("got %q, want 12345", got)
	}
	if got := extractDedeUserID("SESSDATA=abc"); got != "" {
		t.Fatalf("got %q, want empty", got)
	}
}

func TestAcquireRestockUIDLease(t *testing.T) {
	cookieA := "SESSDATA=a; DedeUserID=999000111"
	cookieB := "SESSDATA=b; DedeUserID=999000222"

	ok1, rel1 := acquireRestockUIDLease(cookieA)
	if !ok1 {
		t.Fatal("first acquire for UID A should succeed")
	}
	defer rel1()

	ok2, rel2 := acquireRestockUIDLease(cookieA)
	if ok2 {
		rel2()
		t.Fatal("second concurrent acquire for same UID A should be rejected")
	}

	okB, relB := acquireRestockUIDLease(cookieB)
	if !okB {
		t.Fatal("different UID B should acquire concurrently without blocking")
	}
	relB()

	rel1()
	ok3, rel3 := acquireRestockUIDLease(cookieA)
	if !ok3 {
		t.Fatal("acquire after release should succeed")
	}
	rel3()
}

func TestAcquireUIDOrderTurnSerializesSameUIDAndEnforcesSpacing(t *testing.T) {
	cookie := "SESSDATA=s; DedeUserID=888777666"
	var mu sync.Mutex
	var events []time.Time
	var wg sync.WaitGroup
	var active int
	var maxActive int

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, ok := acquireUIDOrderTurn(context.Background(), cookie, 80*time.Millisecond)
			if !ok {
				t.Errorf("acquireUIDOrderTurn returned false")
				return
			}
			mu.Lock()
			active++
			if active > maxActive {
				maxActive = active
			}
			events = append(events, time.Now())
			mu.Unlock()
			time.Sleep(25 * time.Millisecond)
			mu.Lock()
			active--
			mu.Unlock()
			release()
		}()
	}
	wg.Wait()
	if maxActive != 1 {
		t.Fatalf("max concurrent active for same UID = %d, want 1", maxActive)
	}
	if len(events) != 2 {
		t.Fatalf("events len = %d, want 2", len(events))
	}
	if gap := events[1].Sub(events[0]); gap < 90*time.Millisecond {
		t.Fatalf("gap between same-UID turns = %v, want >= 90ms (25ms hold + 80ms spacing)", gap)
	}
}
