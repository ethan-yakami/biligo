package runner

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fdcs99/biligo/internal/model"
)

const (
	crossPortRestockSignalMaxAge   = 1500 * time.Millisecond
	crossPortRestockSignalPollStep = 20 * time.Millisecond
)

func restockSignalFilePath(option model.TicketOption) string {
	if option.ProjectID <= 0 || option.SKUID <= 0 {
		return ""
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("biligo-restock-sig-%d-%d-%d.ts", option.ProjectID, option.ScreenID, option.SKUID))
}

// publishCrossPortRestockSignal notifies all other local Biligo processes watching
// the same (projectID, screenID, skuID) within milliseconds so they don't wait on
// stale CDN edge caches when one port sees a restock drop.
func publishCrossPortRestockSignal(option model.TicketOption) int64 {
	if testing.Testing() {
		return 0
	}
	path := restockSignalFilePath(option)
	if path == "" {
		return 0
	}
	nowMs := time.Now().UnixMilli()
	_ = os.WriteFile(path, []byte(strconv.FormatInt(nowMs, 10)), 0o600)
	return nowMs
}

// peekCrossPortRestockSignal checks if an unseen fresh signal exists without advancing lastSeenMs.
func peekCrossPortRestockSignal(selected []model.TicketOption, lastSeenMs map[string]int64) (model.TicketOption, bool) {
	if testing.Testing() || len(selected) == 0 {
		return model.TicketOption{}, false
	}
	nowMs := time.Now().UnixMilli()
	maxAgeMs := crossPortRestockSignalMaxAge.Milliseconds()
	for _, opt := range selected {
		path := restockSignalFilePath(opt)
		if path == "" {
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		tsMs, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
		if err != nil || tsMs <= 0 || nowMs-tsMs > maxAgeMs {
			continue
		}
		key := restockTicketKey(opt)
		if lastSeenMs[key] >= tsMs {
			continue
		}
		return opt, true
	}
	return model.TicketOption{}, false
}

// pollCrossPortRestockSignal checks whether any sibling local process just spotted
// available stock for one of this task's selected tickets.
func pollCrossPortRestockSignal(selected []model.TicketOption, lastSeenMs map[string]int64) (model.TicketOption, bool) {
	if testing.Testing() || len(selected) == 0 {
		return model.TicketOption{}, false
	}
	nowMs := time.Now().UnixMilli()
	maxAgeMs := crossPortRestockSignalMaxAge.Milliseconds()
	for _, opt := range selected {
		path := restockSignalFilePath(opt)
		if path == "" {
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		tsMs, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
		if err != nil || tsMs <= 0 {
			continue
		}
		if nowMs-tsMs > maxAgeMs {
			continue
		}
		key := restockTicketKey(opt)
		if lastSeenMs[key] >= tsMs {
			continue
		}
		lastSeenMs[key] = tsMs
		return opt, true
	}
	return model.TicketOption{}, false
}
