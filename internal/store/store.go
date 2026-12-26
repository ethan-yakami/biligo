package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fdcs99/biligo-lite/internal/model"
	_ "modernc.org/sqlite"
)

type Store struct {
	db     *sql.DB
	writeM sync.Mutex
}

func Open(path string) (*Store, error) {
	if path != ":memory:" && !strings.HasPrefix(path, "file:") {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, err
		}
	}
	dsn := path
	if path != ":memory:" && !strings.Contains(path, "?") {
		dsn = path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)"
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	s := &Store{db: db}
	if err := s.migrate(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) migrate(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS accounts (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			cookie TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'active',
			note TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS notifications (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			provider TEXT NOT NULL DEFAULT 'pushplus',
			config_json TEXT NOT NULL DEFAULT '{}',
			enabled INTEGER NOT NULL DEFAULT 1,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS proxy_groups (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			type TEXT NOT NULL DEFAULT 'static',
			api_provider TEXT NOT NULL DEFAULT 'qingguo',
			api_config_json TEXT NOT NULL DEFAULT '{}',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS proxy_nodes (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			group_id INTEGER NOT NULL,
			name TEXT NOT NULL DEFAULT '',
			protocol TEXT NOT NULL DEFAULT 'http',
			host TEXT NOT NULL,
			port INTEGER NOT NULL,
			username TEXT NOT NULL DEFAULT '',
			password TEXT NOT NULL DEFAULT '',
			enabled INTEGER NOT NULL DEFAULT 1,
			last_test_status TEXT NOT NULL DEFAULT '',
			last_latency_ms INTEGER NOT NULL DEFAULT 0,
			last_ip_location TEXT NOT NULL DEFAULT '',
			last_test_message TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			FOREIGN KEY(group_id) REFERENCES proxy_groups(id) ON DELETE CASCADE
		)`,
		`CREATE TABLE IF NOT EXISTS tasks (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			account_id INTEGER NOT NULL,
			task_mode TEXT NOT NULL DEFAULT 'rush',
			duration_mode TEXT NOT NULL DEFAULT 'unlimited',
			time_sync_strategy TEXT NOT NULL DEFAULT 'bilibili',
			project_id INTEGER NOT NULL,
			project_name TEXT NOT NULL DEFAULT '',
			project_type INTEGER NOT NULL DEFAULT 1,
			is_hot_project INTEGER NOT NULL DEFAULT 0,
			screen_id INTEGER NOT NULL DEFAULT 0,
			sku_id INTEGER NOT NULL DEFAULT 0,
			session_name TEXT NOT NULL DEFAULT '',
			ticket_level TEXT NOT NULL DEFAULT '',
			ticket_display TEXT NOT NULL DEFAULT '',
			ticket_price INTEGER NOT NULL DEFAULT 0,
			sale_start TEXT NOT NULL DEFAULT '',
			sale_status TEXT NOT NULL DEFAULT '',
			link_id INTEGER NOT NULL DEFAULT 0,
			selected_tickets_json TEXT NOT NULL DEFAULT '[]',
			quantity INTEGER NOT NULL DEFAULT 1,
			order_type INTEGER NOT NULL DEFAULT 1,
			pay_money INTEGER NOT NULL DEFAULT 0,
			buyer_info_json TEXT NOT NULL DEFAULT '[]',
			buyer TEXT NOT NULL DEFAULT '',
			tel TEXT NOT NULL DEFAULT '',
			phone TEXT NOT NULL DEFAULT '',
			deliver_info_json TEXT NOT NULL DEFAULT 'null',
			poll_interval_ms INTEGER NOT NULL DEFAULT 500,
			switch_to_restock_sec INTEGER NOT NULL DEFAULT 30,
			end_at TEXT NOT NULL DEFAULT '',
			proxy_group_id INTEGER NOT NULL DEFAULT 0,
			stop_siblings_on_success INTEGER NOT NULL DEFAULT 0,
			status TEXT NOT NULL DEFAULT 'draft',
			last_message TEXT NOT NULL DEFAULT '',
			order_id TEXT NOT NULL DEFAULT '',
			payment_url TEXT NOT NULL DEFAULT '',
			payment_qr_data_url TEXT NOT NULL DEFAULT '',
			last_checked_at TEXT NOT NULL DEFAULT '',
			time_offset_ms INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS task_logs (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			task_id INTEGER NOT NULL,
			level TEXT NOT NULL DEFAULT 'info',
			message TEXT NOT NULL,
			created_at TEXT NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_task_logs_task_id ON task_logs(task_id, id DESC)`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("migrate failed: %w", err)
		}
	}
	return nil
}

func nowText() string {
	return time.Now().Format(time.RFC3339)
}

func cookiePreview(cookie string) string {
	c := strings.TrimSpace(cookie)
	if len(c) <= 24 {
		return c
	}
	return c[:12] + "..." + c[len(c)-8:]
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// ===== Accounts =====

func (s *Store) ListAccounts(ctx context.Context) ([]model.Account, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, name, cookie, status, note, created_at, updated_at FROM accounts ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Account, 0)
	for rows.Next() {
		var a model.Account
		var cookie string
		if err := rows.Scan(&a.ID, &a.Name, &cookie, &a.Status, &a.Note, &a.CreatedAt, &a.UpdatedAt); err != nil {
			return nil, err
		}
		a.HasCookie = strings.TrimSpace(cookie) != ""
		a.CookiePreview = cookiePreview(cookie)
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) GetAccountCookie(ctx context.Context, id int64) (model.Account, string, error) {
	var a model.Account
	var cookie string
	err := s.db.QueryRowContext(ctx, `SELECT id, name, cookie, status, note, created_at, updated_at FROM accounts WHERE id = ?`, id).
		Scan(&a.ID, &a.Name, &cookie, &a.Status, &a.Note, &a.CreatedAt, &a.UpdatedAt)
	if err != nil {
		return model.Account{}, "", err
	}
	a.HasCookie = strings.TrimSpace(cookie) != ""
	a.CookiePreview = cookiePreview(cookie)
	return a, cookie, nil
}

func (s *Store) CreateAccount(ctx context.Context, in model.AccountInput) (model.Account, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return model.Account{}, errors.New("账号名称不能为空")
	}
	now := nowText()
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO accounts (name, cookie, status, note, created_at, updated_at) VALUES (?, ?, 'active', ?, ?, ?)`,
		name, strings.TrimSpace(in.Cookie), strings.TrimSpace(in.Note), now, now)
	if err != nil {
		return model.Account{}, err
	}
	id, _ := res.LastInsertId()
	return model.Account{
		ID:            id,
		Name:          name,
		CookiePreview: cookiePreview(in.Cookie),
		HasCookie:     strings.TrimSpace(in.Cookie) != "",
		Status:        "active",
		Note:          strings.TrimSpace(in.Note),
		CreatedAt:     now,
		UpdatedAt:     now,
	}, nil
}

func (s *Store) UpdateAccount(ctx context.Context, id int64, in model.AccountInput) (model.Account, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, existingCookie, err := s.GetAccountCookie(ctx, id)
	if err != nil {
		return model.Account{}, err
	}
	cookie := existingCookie
	if strings.TrimSpace(in.Cookie) != "" {
		cookie = strings.TrimSpace(in.Cookie)
	}
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return model.Account{}, errors.New("账号名称不能为空")
	}
	now := nowText()
	if _, err := s.db.ExecContext(ctx,
		`UPDATE accounts SET name=?, cookie=?, note=?, updated_at=? WHERE id=?`,
		name, cookie, strings.TrimSpace(in.Note), now, id); err != nil {
		return model.Account{}, err
	}
	acc, _, err := s.GetAccountCookie(ctx, id)
	return acc, err
}

func (s *Store) UpdateAccountCookieValue(ctx context.Context, id int64, cookie string) error {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE accounts SET cookie=?, updated_at=? WHERE id=?`, strings.TrimSpace(cookie), nowText(), id)
	return err
}

func (s *Store) UpdateAccountStatus(ctx context.Context, id int64, status string) error {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE accounts SET status=?, updated_at=? WHERE id=?`, strings.TrimSpace(status), nowText(), id)
	return err
}

func (s *Store) DeleteAccount(ctx context.Context, id int64) error {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM accounts WHERE id=?`, id)
	return err
}

// ===== Notifications =====

func (s *Store) ListNotifications(ctx context.Context) ([]model.Notification, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, name, provider, config_json, enabled, created_at, updated_at FROM notifications ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Notification, 0)
	for rows.Next() {
		var n model.Notification
		var cfgJSON string
		var enabled int
		if err := rows.Scan(&n.ID, &n.Name, &n.Provider, &cfgJSON, &enabled, &n.CreatedAt, &n.UpdatedAt); err != nil {
			return nil, err
		}
		n.Config = map[string]string{}
		_ = json.Unmarshal([]byte(cfgJSON), &n.Config)
		n.Enabled = enabled != 0
		out = append(out, n)
	}
	return out, rows.Err()
}

func (s *Store) ListEnabledNotifications(ctx context.Context) ([]model.Notification, error) {
	all, err := s.ListNotifications(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]model.Notification, 0, len(all))
	for _, n := range all {
		if n.Enabled {
			out = append(out, n)
		}
	}
	return out, nil
}

func (s *Store) GetNotification(ctx context.Context, id int64) (model.Notification, error) {
	var n model.Notification
	var cfgJSON string
	var enabled int
	err := s.db.QueryRowContext(ctx, `SELECT id, name, provider, config_json, enabled, created_at, updated_at FROM notifications WHERE id=?`, id).
		Scan(&n.ID, &n.Name, &n.Provider, &cfgJSON, &enabled, &n.CreatedAt, &n.UpdatedAt)
	if err != nil {
		return model.Notification{}, err
	}
	n.Config = map[string]string{}
	_ = json.Unmarshal([]byte(cfgJSON), &n.Config)
	n.Enabled = enabled != 0
	return n, nil
}

func (s *Store) CreateNotification(ctx context.Context, in model.NotificationInput) (model.Notification, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return model.Notification{}, errors.New("通知名称不能为空")
	}
	provider := model.NormalizeNotificationProvider(in.Provider)
	cfg := in.Config
	if cfg == nil {
		cfg = map[string]string{}
	}
	now := nowText()
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO notifications (name, provider, config_json, enabled, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)`,
		name, provider, mustJSON(cfg), boolToInt(in.Enabled), now, now)
	if err != nil {
		return model.Notification{}, err
	}
	id, _ := res.LastInsertId()
	return model.Notification{ID: id, Name: name, Provider: provider, Config: cfg, Enabled: in.Enabled, CreatedAt: now, UpdatedAt: now}, nil
}

func (s *Store) UpdateNotification(ctx context.Context, id int64, in model.NotificationInput) (model.Notification, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return model.Notification{}, errors.New("通知名称不能为空")
	}
	provider := model.NormalizeNotificationProvider(in.Provider)
	cfg := in.Config
	if cfg == nil {
		cfg = map[string]string{}
	}
	now := nowText()
	if _, err := s.db.ExecContext(ctx,
		`UPDATE notifications SET name=?, provider=?, config_json=?, enabled=?, updated_at=? WHERE id=?`,
		name, provider, mustJSON(cfg), boolToInt(in.Enabled), now, id); err != nil {
		return model.Notification{}, err
	}
	return s.GetNotification(ctx, id)
}

func (s *Store) SetNotificationEnabled(ctx context.Context, id int64, enabled bool) (model.Notification, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	if _, err := s.db.ExecContext(ctx, `UPDATE notifications SET enabled=?, updated_at=? WHERE id=?`, boolToInt(enabled), nowText(), id); err != nil {
		return model.Notification{}, err
	}
	return s.GetNotification(ctx, id)
}

func (s *Store) DeleteNotification(ctx context.Context, id int64) error {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM notifications WHERE id=?`, id)
	return err
}

// ===== Proxy Groups & Nodes =====

func (s *Store) ListProxyGroups(ctx context.Context) ([]model.ProxyGroup, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT g.id, g.name, g.type, g.api_provider, g.api_config_json,
		       (SELECT COUNT(*) FROM proxy_nodes n WHERE n.group_id = g.id),
		       g.created_at, g.updated_at
		FROM proxy_groups g ORDER BY g.id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.ProxyGroup, 0)
	for rows.Next() {
		var g model.ProxyGroup
		var cfgJSON string
		if err := rows.Scan(&g.ID, &g.Name, &g.Type, &g.APIProvider, &cfgJSON, &g.NodeCount, &g.CreatedAt, &g.UpdatedAt); err != nil {
			return nil, err
		}
		g.APIConfig = map[string]string{}
		_ = json.Unmarshal([]byte(cfgJSON), &g.APIConfig)
		out = append(out, g)
	}
	return out, rows.Err()
}

func (s *Store) GetProxyGroup(ctx context.Context, id int64) (model.ProxyGroup, error) {
	var g model.ProxyGroup
	var cfgJSON string
	err := s.db.QueryRowContext(ctx, `
		SELECT g.id, g.name, g.type, g.api_provider, g.api_config_json,
		       (SELECT COUNT(*) FROM proxy_nodes n WHERE n.group_id = g.id),
		       g.created_at, g.updated_at
		FROM proxy_groups g WHERE g.id=?`, id).
		Scan(&g.ID, &g.Name, &g.Type, &g.APIProvider, &cfgJSON, &g.NodeCount, &g.CreatedAt, &g.UpdatedAt)
	if err != nil {
		return model.ProxyGroup{}, err
	}
	g.APIConfig = map[string]string{}
	_ = json.Unmarshal([]byte(cfgJSON), &g.APIConfig)
	return g, nil
}

func (s *Store) CreateProxyGroup(ctx context.Context, in model.ProxyGroupInput) (model.ProxyGroup, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return model.ProxyGroup{}, errors.New("代理组名称不能为空")
	}
	gType := model.ProxyGroupTypeStatic
	if strings.ToLower(strings.TrimSpace(in.Type)) == model.ProxyGroupTypeAPI {
		gType = model.ProxyGroupTypeAPI
	}
	cfg := in.APIConfig
	if cfg == nil {
		cfg = map[string]string{}
	}
	now := nowText()
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO proxy_groups (name, type, api_provider, api_config_json, created_at, updated_at) VALUES (?, ?, 'qingguo', ?, ?, ?)`,
		name, gType, mustJSON(cfg), now, now)
	if err != nil {
		return model.ProxyGroup{}, err
	}
	id, _ := res.LastInsertId()
	return s.GetProxyGroup(ctx, id)
}

func (s *Store) UpdateProxyGroup(ctx context.Context, id int64, in model.ProxyGroupInput) (model.ProxyGroup, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return model.ProxyGroup{}, errors.New("代理组名称不能为空")
	}
	gType := model.ProxyGroupTypeStatic
	if strings.ToLower(strings.TrimSpace(in.Type)) == model.ProxyGroupTypeAPI {
		gType = model.ProxyGroupTypeAPI
	}
	cfg := in.APIConfig
	if cfg == nil {
		cfg = map[string]string{}
	}
	if _, err := s.db.ExecContext(ctx,
		`UPDATE proxy_groups SET name=?, type=?, api_provider='qingguo', api_config_json=?, updated_at=? WHERE id=?`,
		name, gType, mustJSON(cfg), nowText(), id); err != nil {
		return model.ProxyGroup{}, err
	}
	return s.GetProxyGroup(ctx, id)
}

func (s *Store) DeleteProxyGroup(ctx context.Context, id int64) error {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM proxy_groups WHERE id=?`, id)
	return err
}

func (s *Store) ListProxyNodes(ctx context.Context, groupID int64) ([]model.ProxyNode, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, group_id, name, protocol, host, port, username, password, enabled,
		       last_test_status, last_latency_ms, last_ip_location, last_test_message, created_at, updated_at
		FROM proxy_nodes WHERE group_id=? ORDER BY id ASC`, groupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.ProxyNode, 0)
	for rows.Next() {
		var n model.ProxyNode
		var enabled int
		if err := rows.Scan(&n.ID, &n.GroupID, &n.Name, &n.Protocol, &n.Host, &n.Port, &n.Username, &n.Password, &enabled,
			&n.LastTestStatus, &n.LastLatencyMs, &n.LastIPLocation, &n.LastTestMessage, &n.CreatedAt, &n.UpdatedAt); err != nil {
			return nil, err
		}
		n.Enabled = enabled != 0
		out = append(out, n)
	}
	return out, rows.Err()
}

func (s *Store) CreateProxyNode(ctx context.Context, groupID int64, in model.ProxyNodeInput) (model.ProxyNode, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	host := strings.TrimSpace(in.Host)
	if host == "" || in.Port <= 0 {
		return model.ProxyNode{}, errors.New("代理主机与端口不能为空")
	}
	proto := model.NormalizeProxyProtocol(in.Protocol)
	name := strings.TrimSpace(in.Name)
	if name == "" {
		name = fmt.Sprintf("%s:%d", host, in.Port)
	}
	now := nowText()
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO proxy_nodes (group_id, name, protocol, host, port, username, password, enabled, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		groupID, name, proto, host, in.Port, strings.TrimSpace(in.Username), in.Password, boolToInt(in.Enabled), now, now)
	if err != nil {
		return model.ProxyNode{}, err
	}
	id, _ := res.LastInsertId()
	return model.ProxyNode{
		ID: id, GroupID: groupID, Name: name, Protocol: proto, Host: host, Port: in.Port,
		Username: strings.TrimSpace(in.Username), Password: in.Password, Enabled: in.Enabled,
		CreatedAt: now, UpdatedAt: now,
	}, nil
}

func (s *Store) ReplaceProxyNodes(ctx context.Context, groupID int64, nodes []model.ProxyNodeInput) ([]model.ProxyNode, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `DELETE FROM proxy_nodes WHERE group_id=?`, groupID); err != nil {
		return nil, err
	}
	now := nowText()
	out := make([]model.ProxyNode, 0, len(nodes))
	for _, in := range nodes {
		host := strings.TrimSpace(in.Host)
		if host == "" || in.Port <= 0 {
			continue
		}
		proto := model.NormalizeProxyProtocol(in.Protocol)
		name := strings.TrimSpace(in.Name)
		if name == "" {
			name = fmt.Sprintf("%s:%d", host, in.Port)
		}
		res, err := tx.ExecContext(ctx,
			`INSERT INTO proxy_nodes (group_id, name, protocol, host, port, username, password, enabled, created_at, updated_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			groupID, name, proto, host, in.Port, strings.TrimSpace(in.Username), in.Password, boolToInt(true), now, now)
		if err != nil {
			return nil, err
		}
		id, _ := res.LastInsertId()
		out = append(out, model.ProxyNode{
			ID: id, GroupID: groupID, Name: name, Protocol: proto, Host: host, Port: in.Port,
			Username: strings.TrimSpace(in.Username), Password: in.Password, Enabled: true,
			CreatedAt: now, UpdatedAt: now,
		})
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) UpdateProxyNodeTest(ctx context.Context, id int64, status string, latencyMs int64, ipLoc string, msg string) error {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, err := s.db.ExecContext(ctx,
		`UPDATE proxy_nodes SET last_test_status=?, last_latency_ms=?, last_ip_location=?, last_test_message=?, updated_at=? WHERE id=?`,
		status, latencyMs, ipLoc, msg, nowText(), id)
	return err
}

func (s *Store) DeleteProxyNode(ctx context.Context, id int64) error {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM proxy_nodes WHERE id=?`, id)
	return err
}

// ===== Tasks & Milestone Logs =====

const taskSelectCols = `
	t.id, t.name, t.account_id, COALESCE(a.name, ''),
	t.task_mode, t.duration_mode, t.time_sync_strategy,
	t.project_id, t.project_name, t.project_type, t.is_hot_project,
	t.screen_id, t.sku_id, t.session_name, t.ticket_level, t.ticket_display, t.ticket_price,
	t.sale_start, t.sale_status, t.link_id, t.selected_tickets_json,
	t.quantity, t.order_type, t.pay_money, t.buyer_info_json, t.buyer, t.tel, t.phone, t.deliver_info_json,
	t.poll_interval_ms, t.switch_to_restock_sec, t.end_at, t.proxy_group_id, t.stop_siblings_on_success,
	t.status, t.last_message, t.order_id, t.payment_url, t.payment_qr_data_url, t.last_checked_at,
	t.time_offset_ms, t.created_at, t.updated_at`

func scanTask(scanner interface{ Scan(...any) error }) (model.Task, error) {
	var t model.Task
	var isHot, stopSiblings int
	var selectedJSON, buyerJSON, deliverJSON string
	err := scanner.Scan(
		&t.ID, &t.Name, &t.AccountID, &t.AccountName,
		&t.TaskMode, &t.DurationMode, &t.TimeSyncStrategy,
		&t.ProjectID, &t.ProjectName, &t.ProjectType, &isHot,
		&t.ScreenID, &t.SKUID, &t.SessionName, &t.TicketLevel, &t.TicketDisplay, &t.TicketPrice,
		&t.SaleStart, &t.SaleStatus, &t.LinkID, &selectedJSON,
		&t.Quantity, &t.OrderType, &t.PayMoney, &buyerJSON, &t.Buyer, &t.Tel, &t.Phone, &deliverJSON,
		&t.PollIntervalMillis, &t.SwitchToRestockSec, &t.EndAt, &t.ProxyGroupID, &stopSiblings,
		&t.Status, &t.LastMessage, &t.OrderID, &t.PaymentURL, &t.PaymentQRImageDataURL, &t.LastCheckedAt,
		&t.TimeOffsetMillis, &t.CreatedAt, &t.UpdatedAt,
	)
	if err != nil {
		return model.Task{}, err
	}
	t.IsHotProject = isHot != 0
	t.StopSiblingsOnSuccess = stopSiblings != 0
	t.SelectedTickets = []model.TicketOption{}
	_ = json.Unmarshal([]byte(selectedJSON), &t.SelectedTickets)
	t.BuyerInfo = []model.TicketBuyer{}
	_ = json.Unmarshal([]byte(buyerJSON), &t.BuyerInfo)
	if strings.TrimSpace(deliverJSON) != "" && strings.TrimSpace(deliverJSON) != "null" {
		var addr model.TicketAddress
		if json.Unmarshal([]byte(deliverJSON), &addr) == nil {
			t.DeliverInfo = &addr
		}
	}
	return t, nil
}

func (s *Store) ListTasks(ctx context.Context) ([]model.Task, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskSelectCols+` FROM tasks t LEFT JOIN accounts a ON a.id = t.account_id ORDER BY t.id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Task, 0)
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Store) GetTask(ctx context.Context, id int64) (model.Task, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+taskSelectCols+` FROM tasks t LEFT JOIN accounts a ON a.id = t.account_id WHERE t.id=?`, id)
	return scanTask(row)
}

func normalizeTaskInput(in model.TaskInput) model.TaskInput {
	in.TaskMode = model.NormalizeTaskMode(in.TaskMode)
	in.DurationMode = model.NormalizeDurationMode(in.DurationMode)
	in.TimeSyncStrategy = model.NormalizeTimeSyncStrategy(in.TimeSyncStrategy)
	if in.Quantity <= 0 {
		in.Quantity = 1
	}
	if in.OrderType <= 0 {
		in.OrderType = 1
	}
	if in.PollIntervalMillis < 200 {
		in.PollIntervalMillis = 500
	}
	if in.SwitchToRestockSec <= 0 {
		in.SwitchToRestockSec = 30
	}
	if in.ProjectType <= 0 {
		in.ProjectType = 1
	}
	if in.SelectedTickets == nil {
		in.SelectedTickets = []model.TicketOption{}
	}
	if in.BuyerInfo == nil {
		in.BuyerInfo = []model.TicketBuyer{}
	}
	if in.PayMoney <= 0 && in.TicketPrice > 0 {
		in.PayMoney = in.TicketPrice * int64(in.Quantity)
	}
	return in
}

func (s *Store) CreateTask(ctx context.Context, in model.TaskInput) (model.Task, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	in = normalizeTaskInput(in)
	name := strings.TrimSpace(in.Name)
	if name == "" {
		name = fmt.Sprintf("任务-%d", in.ProjectID)
	}
	now := nowText()
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO tasks (
			name, account_id, task_mode, duration_mode, time_sync_strategy,
			project_id, project_name, project_type, is_hot_project,
			screen_id, sku_id, session_name, ticket_level, ticket_display, ticket_price,
			sale_start, sale_status, link_id, selected_tickets_json,
			quantity, order_type, pay_money, buyer_info_json, buyer, tel, phone, deliver_info_json,
			poll_interval_ms, switch_to_restock_sec, end_at, proxy_group_id, stop_siblings_on_success,
			status, last_message, created_at, updated_at
		) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'draft','待下发',?,?)`,
		name, in.AccountID, in.TaskMode, in.DurationMode, in.TimeSyncStrategy,
		in.ProjectID, strings.TrimSpace(in.ProjectName), in.ProjectType, boolToInt(in.IsHotProject),
		in.ScreenID, in.SKUID, in.SessionName, in.TicketLevel, in.TicketDisplay, in.TicketPrice,
		in.SaleStart, in.SaleStatus, in.LinkID, mustJSON(in.SelectedTickets),
		in.Quantity, in.OrderType, in.PayMoney, mustJSON(in.BuyerInfo), in.Buyer, in.Tel, in.Phone, mustJSON(in.DeliverInfo),
		in.PollIntervalMillis, in.SwitchToRestockSec, in.EndAt, in.ProxyGroupID, boolToInt(in.StopSiblingsOnSuccess),
		now, now)
	if err != nil {
		return model.Task{}, err
	}
	id, _ := res.LastInsertId()
	return s.GetTask(ctx, id)
}

func (s *Store) UpdateTask(ctx context.Context, id int64, in model.TaskInput) (model.Task, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	in = normalizeTaskInput(in)
	name := strings.TrimSpace(in.Name)
	if name == "" {
		name = fmt.Sprintf("任务-%d", in.ProjectID)
	}
	if _, err := s.db.ExecContext(ctx, `
		UPDATE tasks SET
			name=?, account_id=?, task_mode=?, duration_mode=?, time_sync_strategy=?,
			project_id=?, project_name=?, project_type=?, is_hot_project=?,
			screen_id=?, sku_id=?, session_name=?, ticket_level=?, ticket_display=?, ticket_price=?,
			sale_start=?, sale_status=?, link_id=?, selected_tickets_json=?,
			quantity=?, order_type=?, pay_money=?, buyer_info_json=?, buyer=?, tel=?, phone=?, deliver_info_json=?,
			poll_interval_ms=?, switch_to_restock_sec=?, end_at=?, proxy_group_id=?, stop_siblings_on_success=?,
			updated_at=?
		WHERE id=?`,
		name, in.AccountID, in.TaskMode, in.DurationMode, in.TimeSyncStrategy,
		in.ProjectID, strings.TrimSpace(in.ProjectName), in.ProjectType, boolToInt(in.IsHotProject),
		in.ScreenID, in.SKUID, in.SessionName, in.TicketLevel, in.TicketDisplay, in.TicketPrice,
		in.SaleStart, in.SaleStatus, in.LinkID, mustJSON(in.SelectedTickets),
		in.Quantity, in.OrderType, in.PayMoney, mustJSON(in.BuyerInfo), in.Buyer, in.Tel, in.Phone, mustJSON(in.DeliverInfo),
		in.PollIntervalMillis, in.SwitchToRestockSec, in.EndAt, in.ProxyGroupID, boolToInt(in.StopSiblingsOnSuccess),
		nowText(), id); err != nil {
		return model.Task{}, err
	}
	return s.GetTask(ctx, id)
}

func (s *Store) DeleteTask(ctx context.Context, id int64) error {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, _ = s.db.ExecContext(ctx, `DELETE FROM task_logs WHERE task_id=?`, id)
	_, err := s.db.ExecContext(ctx, `DELETE FROM tasks WHERE id=?`, id)
	return err
}

func (s *Store) SetTaskPayMoney(ctx context.Context, id int64, payMoney int64) error {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE tasks SET pay_money=?, updated_at=? WHERE id=?`, payMoney, nowText(), id)
	return err
}

func (s *Store) SetTaskHotProject(ctx context.Context, id int64, isHot bool) error {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE tasks SET is_hot_project=?, updated_at=? WHERE id=?`, boolToInt(isHot), nowText(), id)
	return err
}

func (s *Store) SetTaskRuntime(ctx context.Context, id int64, upd model.TaskRuntimeUpdate, logLevel string) (model.Task, model.TaskLog, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	now := nowText()
	sets := []string{"updated_at=?"}
	args := []any{now}
	if upd.Status != "" {
		sets = append(sets, "status=?")
		args = append(args, upd.Status)
	}
	if upd.LastMessage != "" {
		sets = append(sets, "last_message=?")
		args = append(args, upd.LastMessage)
	}
	if upd.OrderID != "" {
		sets = append(sets, "order_id=?")
		args = append(args, upd.OrderID)
	}
	if upd.PaymentURL != "" {
		sets = append(sets, "payment_url=?")
		args = append(args, upd.PaymentURL)
	}
	if upd.PaymentQRImageDataURL != "" {
		sets = append(sets, "payment_qr_data_url=?")
		args = append(args, upd.PaymentQRImageDataURL)
	}
	if upd.LastCheckedAt != "" {
		sets = append(sets, "last_checked_at=?")
		args = append(args, upd.LastCheckedAt)
	}
	if upd.TimeOffsetMillis != nil {
		sets = append(sets, "time_offset_ms=?")
		args = append(args, *upd.TimeOffsetMillis)
	}
	args = append(args, id)
	if _, err := s.db.ExecContext(ctx, `UPDATE tasks SET `+strings.Join(sets, ", ")+` WHERE id=?`, args...); err != nil {
		return model.Task{}, model.TaskLog{}, err
	}
	task, err := s.GetTask(ctx, id)
	if err != nil {
		return model.Task{}, model.TaskLog{}, err
	}
	var entry model.TaskLog
	if strings.TrimSpace(upd.LastMessage) != "" && strings.TrimSpace(logLevel) != "" {
		res, err := s.db.ExecContext(ctx, `INSERT INTO task_logs (task_id, level, message, created_at) VALUES (?, ?, ?, ?)`, id, logLevel, upd.LastMessage, now)
		if err == nil {
			lid, _ := res.LastInsertId()
			entry = model.TaskLog{ID: lid, TaskID: id, Level: logLevel, Message: upd.LastMessage, CreatedAt: now}
		}
	}
	return task, entry, nil
}

func (s *Store) AddTaskLog(ctx context.Context, taskID int64, level string, message string) (model.TaskLog, error) {
	s.writeM.Lock()
	defer s.writeM.Unlock()
	now := nowText()
	res, err := s.db.ExecContext(ctx, `INSERT INTO task_logs (task_id, level, message, created_at) VALUES (?, ?, ?, ?)`, taskID, level, message, now)
	if err != nil {
		return model.TaskLog{}, err
	}
	id, _ := res.LastInsertId()
	return model.TaskLog{ID: id, TaskID: taskID, Level: level, Message: message, CreatedAt: now}, nil
}

func (s *Store) ListTaskLogs(ctx context.Context, taskID int64, limit int) ([]model.TaskLog, error) {
	if limit <= 0 {
		limit = 200
	}
	var (
		rows *sql.Rows
		err  error
	)
	if taskID > 0 {
		rows, err = s.db.QueryContext(ctx, `SELECT id, task_id, level, message, created_at FROM task_logs WHERE task_id=? ORDER BY id DESC LIMIT ?`, taskID, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `SELECT id, task_id, level, message, created_at FROM task_logs ORDER BY id DESC LIMIT ?`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.TaskLog, 0)
	for rows.Next() {
		var l model.TaskLog
		if err := rows.Scan(&l.ID, &l.TaskID, &l.Level, &l.Message, &l.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}
