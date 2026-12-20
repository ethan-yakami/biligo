//go:build linux

package store

import (
	"context"
	"database/sql"
	"sync"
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

type platformLogBatcher struct {
	db      *sql.DB
	ch      chan queuedLogItem
	done    chan struct{}
	closeMu sync.Once
}

func newPlatformLogBatcher(db *sql.DB) *platformLogBatcher {
	b := &platformLogBatcher{
		db:   db,
		ch:   make(chan queuedLogItem, 2048),
		done: make(chan struct{}),
	}
	go b.loop()
	return b
}

func (b *platformLogBatcher) enqueue(item queuedLogItem) bool {
	if b == nil {
		return false
	}
	select {
	case b.ch <- item:
		return true
	default:
		return false
	}
}

func (b *platformLogBatcher) close() {
	if b == nil {
		return
	}
	b.closeMu.Do(func() {
		close(b.ch)
		<-b.done
	})
}

func (b *platformLogBatcher) loop() {
	defer close(b.done)
	ticker := time.NewTicker(80 * time.Millisecond)
	defer ticker.Stop()

	batch := make([]queuedLogItem, 0, 64)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		b.flushBatch(batch)
		batch = batch[:0]
	}

	for {
		select {
		case item, ok := <-b.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, item)
			if len(batch) >= 64 {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (b *platformLogBatcher) flushBatch(batch []queuedLogItem) {
	tx, err := b.db.Begin()
	if err != nil {
		return
	}
	stmt, err := tx.Prepare(`INSERT INTO task_logs (task_id, level, message, created_at) VALUES (?, ?, ?, ?)`)
	if err != nil {
		_ = tx.Rollback()
		return
	}
	saved := make([]model.TaskLog, 0, len(batch))
	callbacks := make([]func(model.TaskLog), 0, len(batch))
	for _, item := range batch {
		res, execErr := stmt.Exec(item.taskID, item.level, item.message, item.createdAt)
		if execErr != nil {
			continue
		}
		id, _ := res.LastInsertId()
		saved = append(saved, model.TaskLog{
			ID:        id,
			TaskID:    item.taskID,
			Level:     item.level,
			Message:   item.message,
			CreatedAt: item.createdAt,
		})
		callbacks = append(callbacks, item.onSaved)
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		return
	}
	for i, cb := range callbacks {
		if cb != nil {
			cb(saved[i])
		}
	}
}

func applyPlatformSQLitePragmas(ctx context.Context, db *sql.DB) {
	pragmas := []string{
		`PRAGMA synchronous = NORMAL;`,
		`PRAGMA busy_timeout = 5000;`,
		`PRAGMA temp_store = MEMORY;`,
		`PRAGMA cache_size = -16000;`,
	}
	for _, p := range pragmas {
		_, _ = db.ExecContext(ctx, p)
	}
}

// nowLogText preserves millisecond precision on Linux for accurate post-mortem
// analysis of burst order timing and gateway rate-limit windows.
func nowLogText() string {
	return time.Now().Format("2006-01-02T15:04:05.000Z07:00")
}
