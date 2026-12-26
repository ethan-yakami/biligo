package runner

import (
	"context"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	uidMinSpacing         = 160 * time.Millisecond
	egressSlotStep        = 75 * time.Millisecond
	egressSlotWindow      = 2 * time.Second
	egressSlotMaxWait     = 1200 * time.Millisecond
	egressStreakResetTime = 2 * time.Minute
)

var dedeUserIDRe = regexp.MustCompile(`(?:^|[;\s,"'])DedeUserID["']?\s*[:=]\s*["']?(\d+)`)

func ExtractUID(cookie string) string {
	m := dedeUserIDRe.FindStringSubmatch(cookie)
	if len(m) < 2 {
		return ""
	}
	return strings.TrimSpace(m[1])
}

// UIDGate enforces strict in-memory serial execution per Bilibili DedeUserID
// with at least minSpacing between consecutive Prepare->CreateV2 turns.
// Different UIDs never block each other.
type UIDGate struct {
	mu      sync.Mutex
	entries map[string]*uidEntry
}

type uidEntry struct {
	mu       sync.Mutex
	lastDone time.Time
}

func NewUIDGate() *UIDGate {
	return &UIDGate{entries: map[string]*uidEntry{}}
}

func (g *UIDGate) entry(uid string) *uidEntry {
	g.mu.Lock()
	defer g.mu.Unlock()
	e, ok := g.entries[uid]
	if !ok {
		e = &uidEntry{}
		g.entries[uid] = e
	}
	return e
}

func (g *UIDGate) Acquire(ctx context.Context, uid string, minSpacing time.Duration) (func(), bool) {
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return func() {}, true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e := g.entry(uid)
	locked := make(chan struct{})
	go func() {
		e.mu.Lock()
		close(locked)
	}()
	select {
	case <-locked:
	case <-ctx.Done():
		go func() {
			<-locked
			e.mu.Unlock()
		}()
		return func() {}, false
	}

	if minSpacing > 0 && !e.lastDone.IsZero() {
		if wait := minSpacing - time.Since(e.lastDone); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				e.mu.Unlock()
				return func() {}, false
			}
		}
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			e.lastDone = time.Now()
			e.mu.Unlock()
		})
	}, true
}

// EgressGate coordinates tasks sharing the same egress IP ("direct" or "host:port")
// purely in memory. Distinct egress IPs never stagger or cool down each other.
type EgressGate struct {
	mu        sync.Mutex
	nextSlot  map[string]time.Time
	cooldowns map[string]*egressCooldown
	nowFn     func() time.Time
}

type egressCooldown struct {
	streak    int
	until     time.Time
	updatedAt time.Time
}

func NewEgressGate() *EgressGate {
	return &EgressGate{
		nextSlot:  map[string]time.Time{},
		cooldowns: map[string]*egressCooldown{},
		nowFn:     time.Now,
	}
}

func (g *EgressGate) now() time.Time {
	if g.nowFn != nil {
		return g.nowFn()
	}
	return time.Now()
}

func normalizeEgressKey(key string) string {
	key = strings.ToLower(strings.TrimSpace(key))
	if key == "" {
		return "direct"
	}
	return key
}

// ReserveOpeningSlot assigns a 75ms staggered opening slot among tasks sharing
// the same egress key inside a 2s window. First task in the window fires at 0ms.
func (g *EgressGate) ReserveOpeningSlot(egressKey string) time.Duration {
	key := normalizeEgressKey(egressKey)
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	next, ok := g.nextSlot[key]
	if !ok || now.Sub(next) > egressSlotWindow || next.Before(now) {
		g.nextSlot[key] = now.Add(egressSlotStep)
		return 0
	}
	wait := next.Sub(now)
	if wait > egressSlotMaxWait {
		wait = egressSlotMaxWait
	}
	g.nextSlot[key] = next.Add(egressSlotStep)
	return wait
}

func cooldownForStreak(streak int) time.Duration {
	switch {
	case streak <= 1:
		return 15 * time.Second
	case streak == 2:
		return 30 * time.Second
	default:
		return 60 * time.Second
	}
}

// Record412 activates or keeps the silent cooldown for a single egress IP.
// Duplicate 412s received while already cooling down do not double-escalate.
func (g *EgressGate) Record412(egressKey string) time.Duration {
	key := normalizeEgressKey(egressKey)
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	st, ok := g.cooldowns[key]
	if !ok {
		st = &egressCooldown{}
		g.cooldowns[key] = st
	}
	if st.until.After(now) {
		return st.until.Sub(now)
	}
	if !st.updatedAt.IsZero() && now.Sub(st.updatedAt) > egressStreakResetTime {
		st.streak = 0
	}
	st.streak++
	dur := cooldownForStreak(st.streak)
	st.until = now.Add(dur)
	st.updatedAt = now
	return dur
}

func (g *EgressGate) Clear412(egressKey string) {
	key := normalizeEgressKey(egressKey)
	g.mu.Lock()
	delete(g.cooldowns, key)
	g.mu.Unlock()
}

func (g *EgressGate) CooldownRemaining(egressKey string) time.Duration {
	key := normalizeEgressKey(egressKey)
	g.mu.Lock()
	defer g.mu.Unlock()
	st, ok := g.cooldowns[key]
	if !ok {
		return 0
	}
	rem := st.until.Sub(g.now())
	if rem <= 0 {
		return 0
	}
	return rem
}
