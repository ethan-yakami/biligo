//go:build !linux

package store

import (
	"context"
	"database/sql"
	"time"

	"github.com/fdcs99/biligo/internal/model"
)

type queuedLogItem struct {
	taskID    int64
	level     string
	message   string
	createdAt string
	onSaved   func(model.TaskLog)
}

type platformLogBatcher struct{}

func newPlatformLogBatcher(_ *sql.DB) *platformLogBatcher {
	return nil
}

func (b *platformLogBatcher) enqueue(_ queuedLogItem) bool {
	return false
}

func (b *platformLogBatcher) close() {}

func applyPlatformSQLitePragmas(_ context.Context, _ *sql.DB) {}

func nowLogText() string {
	return time.Now().Format(time.RFC3339)
}
