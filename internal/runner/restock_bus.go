package runner

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fdcs99/biligo/internal/model"
)

const restockBusCacheTTL = 450 * time.Millisecond

type restockBusEntry struct {
	available    []model.TicketOption
	checkedCount int
	fetchedAt    time.Time
}

type restockBusCall struct {
	done         chan struct{}
	available    []model.TicketOption
	checkedCount int
	err          error
}

// restockPollBus deduplicates concurrent restock status checks for identical
// (project_id, selected_tickets) across multiple accounts in the same process.
// Strictly isolated to runRestock — NEVER touched by opening rush (runRush).
// Errors are never cached so any task immediately falls back to independent checks.
type restockPollBus struct {
	mu       sync.Mutex
	inFlight map[string]*restockBusCall
	cache    map[string]restockBusEntry
}

func newRestockPollBus() *restockPollBus {
	return &restockPollBus{
		inFlight: make(map[string]*restockBusCall),
		cache:    make(map[string]restockBusEntry),
	}
}

func restockBusKey(task model.Task) string {
	if task.ProjectID <= 0 || len(task.SelectedTickets) == 0 {
		return ""
	}
	keys := make([]string, 0, len(task.SelectedTickets))
	for _, t := range task.SelectedTickets {
		keys = append(keys, fmt.Sprintf("%d:%d:%d", t.ScreenID, t.SKUID, t.LinkID))
	}
	sort.Strings(keys)
	return fmt.Sprintf("%d|%s", task.ProjectID, strings.Join(keys, ","))
}

func (b *restockPollBus) Invalidate(task model.Task) {
	if b == nil {
		return
	}
	key := restockBusKey(task)
	if key == "" {
		return
	}
	b.mu.Lock()
	delete(b.cache, key)
	b.mu.Unlock()
}

func (b *restockPollBus) Check(ctx context.Context, task model.Task, fetch func(context.Context) ([]model.TicketOption, int, error)) ([]model.TicketOption, int, error) {
	if b == nil {
		return fetch(ctx)
	}
	key := restockBusKey(task)
	if key == "" {
		return fetch(ctx)
	}

	now := time.Now()
	b.mu.Lock()
	if entry, ok := b.cache[key]; ok && now.Sub(entry.fetchedAt) <= restockBusCacheTTL {
		b.mu.Unlock()
		return append([]model.TicketOption(nil), entry.available...), entry.checkedCount, nil
	}
	if call, ok := b.inFlight[key]; ok {
		b.mu.Unlock()
		select {
		case <-call.done:
			if call.err != nil {
				// Never share transient errors; let this task run an independent fallback check.
				return fetch(ctx)
			}
			return append([]model.TicketOption(nil), call.available...), call.checkedCount, nil
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	call := &restockBusCall{done: make(chan struct{})}
	b.inFlight[key] = call
	b.mu.Unlock()

	avail, count, err := fetch(ctx)

	b.mu.Lock()
	call.available = avail
	call.checkedCount = count
	call.err = err
	if err == nil {
		b.cache[key] = restockBusEntry{
			available:    append([]model.TicketOption(nil), avail...),
			checkedCount: count,
			fetchedAt:    time.Now(),
		}
	}
	delete(b.inFlight, key)
	close(call.done)
	b.mu.Unlock()

	return avail, count, err
}

// applyRestockPollJitter adds ±15% random jitter strictly to restock polling
// intervals so fixed-period polling spectra are avoided.
func applyRestockPollJitter(interval time.Duration) time.Duration {
	if interval < 200*time.Millisecond {
		return interval
	}
	// Uniform factor in [0.85, 1.15]
	factor := 0.85 + rand.Float64()*0.30
	jittered := time.Duration(float64(interval) * factor)
	if jittered < 150*time.Millisecond {
		return 150 * time.Millisecond
	}
	return jittered
}
