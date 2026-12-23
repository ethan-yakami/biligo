package main

import (
	"bufio"
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

//go:embed web/index.html
var webFS embed.FS

// NodeConfig represents one monitored Biligo endpoint (local or remote).
type NodeConfig struct {
	ID    string `json:"id"`
	URL   string `json:"url"`
	Label string `json:"label"`
	Auto  bool   `json:"auto,omitempty"`
}

type PersistedConfig struct {
	ScanEnabled bool         `json:"scanEnabled"`
	Nodes       []NodeConfig `json:"nodes"`
}

type BiligoAccount struct {
	ID       int64  `json:"id"`
	Name     string `json:"name"`
	Username string `json:"username"`
	Status   string `json:"status"`
}

type BiligoBuyer struct {
	Name string `json:"name"`
}

type BiligoTask struct {
	ID            int64         `json:"id"`
	Name          string        `json:"name"`
	AccountID     int64         `json:"accountId"`
	ProjectName   string        `json:"projectName"`
	SessionName   string        `json:"sessionName"`
	TicketLevel   string        `json:"ticketLevel"`
	TicketDisplay string        `json:"ticketDisplay"`
	SaleStart     string        `json:"saleStart"`
	TaskMode      string        `json:"taskMode"`
	Buyer         string        `json:"buyer"`
	BuyerInfo     []BiligoBuyer `json:"buyerInfo"`
	Quantity      int           `json:"quantity"`
	Status        string        `json:"status"`
	LastMessage   string        `json:"lastMessage"`
	OrderID       string        `json:"orderId"`
	PaymentURL    string        `json:"paymentUrl"`
	PayURL        string        `json:"payUrl"`
	UpdatedAt     string        `json:"updatedAt"`
}

type BiligoTaskLog struct {
	TaskID    int64  `json:"taskId"`
	Level     string `json:"level"`
	Message   string `json:"message"`
	CreatedAt string `json:"createdAt"`
}

type TaskSnapshot struct {
	TaskID        int64  `json:"taskId"`
	TaskName      string `json:"taskName"`
	AccountName   string `json:"accountName"`
	BuyerNames    string `json:"buyerNames"`
	ProjectName   string `json:"projectName"`
	TicketDisplay string `json:"ticketDisplay"`
	SaleStart     string `json:"saleStart"`
	TaskMode      string `json:"taskMode"`
	Status        string `json:"status"`
	Won           bool   `json:"won"`
	WonAtUnixMs   int64  `json:"wonAtUnixMs,omitempty"`
	OrderID       string `json:"orderId"`
	PayURL        string `json:"payUrl"`
	LastMessage   string `json:"lastMessage"`
	LastLogLevel  string `json:"lastLogLevel"`
	UpdatedAt     string `json:"updatedAt"`
}

type NodeSnapshot struct {
	ID            string         `json:"id"`
	URL           string         `json:"url"`
	Label         string         `json:"label"`
	Auto          bool           `json:"auto"`
	Online        bool           `json:"online"`
	SSEConnected  bool           `json:"sseConnected"`
	InRushSilence bool           `json:"inRushSilence"`
	Error         string         `json:"error,omitempty"`
	LastSeenAt    string         `json:"lastSeenAt,omitempty"`
	Tasks         []TaskSnapshot `json:"tasks"`
}

type HubState struct {
	GeneratedAt string         `json:"generatedAt"`
	ScanEnabled bool           `json:"scanEnabled"`
	Nodes       []NodeSnapshot `json:"nodes"`
}

type nodeEntry struct {
	cfg      NodeConfig
	cancel   context.CancelFunc
	mu       sync.RWMutex
	online   bool
	sseConn  bool
	silence  bool
	errMsg   string
	lastSeen time.Time
	accounts map[int64]BiligoAccount
	tasks    map[int64]BiligoTask
	logLevel map[int64]string
	wonAt    map[int64]int64
}

func (e *nodeEntry) snapshot() NodeSnapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()

	snap := NodeSnapshot{
		ID:            e.cfg.ID,
		URL:           e.cfg.URL,
		Label:         e.cfg.Label,
		Auto:          e.cfg.Auto,
		Online:        e.online,
		SSEConnected:  e.sseConn,
		InRushSilence: e.silence,
		Error:         e.errMsg,
		Tasks:         make([]TaskSnapshot, 0, len(e.tasks)),
	}
	if !e.lastSeen.IsZero() {
		snap.LastSeenAt = e.lastSeen.Format("15:04:05")
	}

	taskList := make([]BiligoTask, 0, len(e.tasks))
	for _, t := range e.tasks {
		taskList = append(taskList, t)
	}
	sort.Slice(taskList, func(i, j int) bool { return taskList[i].ID < taskList[j].ID })

	for _, t := range taskList {
		accName := ""
		if acc, ok := e.accounts[t.AccountID]; ok {
			accName = firstNonEmpty(acc.Name, acc.Username)
		}
		buyers := extractBuyerNames(t)
		ticket := firstNonEmpty(t.TicketDisplay, strings.TrimSpace(t.SessionName+" "+t.TicketLevel))
		won := isWonStatus(t.Status) || strings.TrimSpace(t.OrderID) != ""
		wonAtMs := e.wonAt[t.ID]
		if won && wonAtMs == 0 {
			wonAtMs = parseTaskTimeUnixMs(t.UpdatedAt)
		}
		snap.Tasks = append(snap.Tasks, TaskSnapshot{
			TaskID:        t.ID,
			TaskName:      t.Name,
			AccountName:   accName,
			BuyerNames:    buyers,
			ProjectName:   t.ProjectName,
			TicketDisplay: ticket,
			SaleStart:     t.SaleStart,
			TaskMode:      t.TaskMode,
			Status:        t.Status,
			Won:           won,
			WonAtUnixMs:   wonAtMs,
			OrderID:       t.OrderID,
			PayURL:        firstNonEmpty(t.PaymentURL, t.PayURL),
			LastMessage:   t.LastMessage,
			LastLogLevel:  e.logLevel[t.ID],
			UpdatedAt:     t.UpdatedAt,
		})
	}
	return snap
}

func (e *nodeEntry) isInRushWindow(now time.Time) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	for _, t := range e.tasks {
		if t.Status == "waiting_payment" || t.Status == "paid" || t.Status == "succeeded" || t.Status == "paused" || t.Status == "idle" {
			continue
		}
		if isTimeWithinRushSilence(t.SaleStart, now) {
			return true
		}
	}
	return false
}

func isTimeWithinRushSilence(saleStart string, now time.Time) bool {
	saleStart = strings.TrimSpace(saleStart)
	if saleStart == "" {
		return false
	}
	layouts := []string{
		"2006-01-02 15:04:05",
		time.RFC3339,
		"2006-01-02T15:04:05",
	}
	var parsed time.Time
	var err error
	for _, layout := range layouts {
		parsed, err = time.ParseInLocation(layout, saleStart, time.Local)
		if err == nil {
			break
		}
	}
	if err != nil {
		return false
	}
	diff := now.Sub(parsed)
	return diff >= -15*time.Second && diff <= 45*time.Second
}

func isWonStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "waiting_payment", "paid", "succeeded", "success", "completed":
		return true
	default:
		return false
	}
}

func parseTaskTimeUnixMs(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05"} {
		if parsed, err := time.ParseInLocation(layout, raw, time.Local); err == nil {
			return parsed.UnixMilli()
		}
	}
	return 0
}

func extractBuyerNames(t BiligoTask) string {
	names := make([]string, 0, len(t.BuyerInfo)+1)
	seen := map[string]struct{}{}
	for _, b := range t.BuyerInfo {
		n := strings.TrimSpace(b.Name)
		if n != "" {
			if _, ok := seen[n]; !ok {
				seen[n] = struct{}{}
				names = append(names, n)
			}
		}
	}
	if len(names) == 0 && strings.TrimSpace(t.Buyer) != "" {
		names = append(names, strings.TrimSpace(t.Buyer))
	}
	return strings.Join(names, "、")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// Hub manages all monitored Biligo nodes and broadcasts live updates to browser clients.
type Hub struct {
	mu          sync.RWMutex
	configPath  string
	configMtime time.Time
	scanEnabled bool
	selfPort    int
	entries     map[string]*nodeEntry // keyed by normalized URL

	subMu       sync.Mutex
	nextSubID   int
	subscribers map[int]chan []byte
	notifyCh    chan struct{}

	apiClient *http.Client
	sseClient *http.Client
}

func NewHub(configPath string, scanEnabled bool, selfPort int) *Hub {
	directTransport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 1500 * time.Millisecond, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   4,
		IdleConnTimeout:       60 * time.Second,
		ResponseHeaderTimeout: 2500 * time.Millisecond,
	}
	sseTransport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   2,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
	}
	h := &Hub{
		configPath:  configPath,
		scanEnabled: scanEnabled,
		selfPort:    selfPort,
		entries:     make(map[string]*nodeEntry),
		subscribers: make(map[int]chan []byte),
		notifyCh:    make(chan struct{}, 1),
		apiClient:   &http.Client{Transport: directTransport, Timeout: 3 * time.Second},
		sseClient:   &http.Client{Transport: sseTransport},
	}
	h.loadConfigFile()
	go h.broadcastLoop()
	return h
}

func (h *Hub) triggerBroadcast() {
	select {
	case h.notifyCh <- struct{}{}:
	default:
	}
}

func (h *Hub) broadcastLoop() {
	ticker := time.NewTicker(120 * time.Millisecond)
	defer ticker.Stop()
	dirty := false
	for {
		select {
		case <-h.notifyCh:
			dirty = true
		case <-ticker.C:
			if !dirty {
				continue
			}
			dirty = false
			payload, err := json.Marshal(h.Snapshot())
			if err != nil {
				continue
			}
			h.subMu.Lock()
			for _, ch := range h.subscribers {
				select {
				case ch <- payload:
				default:
				}
			}
			h.subMu.Unlock()
		}
	}
}

func (h *Hub) Subscribe() (int, <-chan []byte) {
	h.subMu.Lock()
	defer h.subMu.Unlock()
	h.nextSubID++
	id := h.nextSubID
	ch := make(chan []byte, 8)
	h.subscribers[id] = ch
	return id, ch
}

func (h *Hub) Unsubscribe(id int) {
	h.subMu.Lock()
	if ch, ok := h.subscribers[id]; ok {
		delete(h.subscribers, id)
		close(ch)
	}
	h.subMu.Unlock()
}

func (h *Hub) Snapshot() HubState {
	h.mu.RLock()
	defer h.mu.RUnlock()
	nodes := make([]NodeSnapshot, 0, len(h.entries))
	for _, entry := range h.entries {
		nodes = append(nodes, entry.snapshot())
	}
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].URL != nodes[j].URL {
			return nodes[i].URL < nodes[j].URL
		}
		return nodes[i].Label < nodes[j].Label
	})
	return HubState{
		GeneratedAt: time.Now().Format("15:04:05"),
		ScanEnabled: h.scanEnabled,
		Nodes:       nodes,
	}
}

func normalizeNodeURL(raw string) (string, string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", fmt.Errorf("empty url")
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return "", "", fmt.Errorf("invalid url: %s", raw)
	}
	parsed.Path = ""
	parsed.RawQuery = ""
	parsed.Fragment = ""
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		scheme = "http"
	}
	norm := scheme + "://" + strings.ToLower(parsed.Host)
	defaultLabel := parsed.Host
	if host, port, err := net.SplitHostPort(parsed.Host); err == nil && (host == "127.0.0.1" || host == "localhost") {
		defaultLabel = ":" + port
	}
	return norm, defaultLabel, nil
}

// ParseBatchNodes parses lines like:
//   127.0.0.1:9000 | 本地1号
//   http://192.168.1.20:8080
func ParseBatchNodes(raw string) []NodeConfig {
	lines := strings.Split(raw, "\n")
	out := make([]NodeConfig, 0, len(lines))
	seen := map[string]struct{}{}
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "//") {
			continue
		}
		parts := strings.Split(line, "|")
		urlPart := strings.TrimSpace(parts[0])
		normURL, defLabel, err := normalizeNodeURL(urlPart)
		if err != nil {
			continue
		}
		if _, ok := seen[normURL]; ok {
			continue
		}
		seen[normURL] = struct{}{}
		label := defLabel
		if len(parts) >= 2 && strings.TrimSpace(parts[1]) != "" {
			label = strings.TrimSpace(parts[1])
		}
		out = append(out, NodeConfig{
			ID:    normURL,
			URL:   normURL,
			Label: label,
			Auto:  false,
		})
	}
	return out
}

func (h *Hub) UpsertNode(cfg NodeConfig, persist bool) bool {
	normURL, defLabel, err := normalizeNodeURL(cfg.URL)
	if err != nil {
		return false
	}
	cfg.ID = normURL
	cfg.URL = normURL
	if strings.TrimSpace(cfg.Label) == "" {
		cfg.Label = defLabel
	}

	h.mu.Lock()
	if existing, ok := h.entries[normURL]; ok {
		changed := false
		if !cfg.Auto && existing.cfg.Auto {
			existing.cfg.Auto = false
			changed = true
		}
		if cfg.Label != "" && cfg.Label != existing.cfg.Label && !cfg.Auto {
			existing.cfg.Label = cfg.Label
			changed = true
		}
		h.mu.Unlock()
		if changed {
			if persist {
				h.saveConfigFile()
			}
			h.triggerBroadcast()
		}
		return changed
	}

	ctx, cancel := context.WithCancel(context.Background())
	entry := &nodeEntry{
		cfg:      cfg,
		cancel:   cancel,
		accounts: make(map[int64]BiligoAccount),
		tasks:    make(map[int64]BiligoTask),
		logLevel: make(map[int64]string),
		wonAt:    make(map[int64]int64),
	}
	h.entries[normURL] = entry
	h.mu.Unlock()

	go h.watchNode(ctx, entry)
	if persist && !cfg.Auto {
		h.saveConfigFile()
	}
	h.triggerBroadcast()
	return true
}

func (h *Hub) RemoveNode(id string, persist bool) bool {
	h.mu.Lock()
	entry, ok := h.entries[id]
	if !ok {
		h.mu.Unlock()
		return false
	}
	delete(h.entries, id)
	h.mu.Unlock()
	entry.cancel()
	if persist {
		h.saveConfigFile()
	}
	h.triggerBroadcast()
	return true
}

func (h *Hub) SetScanEnabled(enabled bool) {
	h.mu.Lock()
	h.scanEnabled = enabled
	h.mu.Unlock()
	h.saveConfigFile()
	h.triggerBroadcast()
}

func (h *Hub) loadConfigFile() {
	if h.configPath == "" {
		return
	}
	info, err := os.Stat(h.configPath)
	if err != nil {
		return
	}
	raw, err := os.ReadFile(h.configPath)
	if err != nil {
		return
	}
	var persisted PersistedConfig
	if err := json.Unmarshal(raw, &persisted); err != nil {
		return
	}
	h.mu.Lock()
	h.configMtime = info.ModTime()
	h.scanEnabled = persisted.ScanEnabled
	h.mu.Unlock()
	for _, n := range persisted.Nodes {
		n.Auto = false
		h.UpsertNode(n, false)
	}
}

func (h *Hub) saveConfigFile() {
	if h.configPath == "" {
		return
	}
	h.mu.RLock()
	persisted := PersistedConfig{
		ScanEnabled: h.scanEnabled,
		Nodes:       make([]NodeConfig, 0),
	}
	for _, entry := range h.entries {
		if !entry.cfg.Auto {
			persisted.Nodes = append(persisted.Nodes, entry.cfg)
		}
	}
	h.mu.RUnlock()
	sort.Slice(persisted.Nodes, func(i, j int) bool { return persisted.Nodes[i].URL < persisted.Nodes[j].URL })
	data, err := json.MarshalIndent(persisted, "", "  ")
	if err != nil {
		return
	}
	_ = os.MkdirAll(filepath.Dir(h.configPath), 0o755)
	if err := os.WriteFile(h.configPath, data, 0o600); err == nil {
		if info, err := os.Stat(h.configPath); err == nil {
			h.mu.Lock()
			h.configMtime = info.ModTime()
			h.mu.Unlock()
		}
	}
}

// StartDynamicWatcher periodically scans local ports and hot-reloads nodes.json if edited externally.
func (h *Hub) StartDynamicWatcher(ctx context.Context, interval time.Duration) {
	if interval < 2*time.Second {
		interval = 5 * time.Second
	}
	go func() {
		h.ScanLocalPorts(ctx)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				h.checkConfigFileHotReload()
				h.mu.RLock()
				enabled := h.scanEnabled
				h.mu.RUnlock()
				if enabled {
					h.ScanLocalPorts(ctx)
				}
			}
		}
	}()
}

func (h *Hub) checkConfigFileHotReload() {
	if h.configPath == "" {
		return
	}
	info, err := os.Stat(h.configPath)
	if err != nil {
		return
	}
	h.mu.RLock()
	prev := h.configMtime
	h.mu.RUnlock()
	if !info.ModTime().After(prev) {
		return
	}
	h.loadConfigFile()
}

// ScanLocalPorts discovers every open TCP LISTEN port (1~65535) via the OS
// kernel listening table and checks /api/health only on newly discovered ports.
func (h *Hub) ScanLocalPorts(ctx context.Context) int {
	h.mu.RLock()
	selfPort := h.selfPort
	existing := make(map[string]bool, len(h.entries))
	for urlStr := range h.entries {
		existing[urlStr] = true
	}
	h.mu.RUnlock()

	ports := discoverLocalListeningPorts(ctx, selfPort)
	if len(ports) == 0 {
		return 0
	}

	var wg sync.WaitGroup
	sem := make(chan struct{}, 24)
	var addedMu sync.Mutex
	added := 0

	for _, port := range ports {
		urlStr := fmt.Sprintf("http://127.0.0.1:%d", port)
		if existing[urlStr] {
			continue
		}
		wg.Add(1)
		go func(p int, u string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			if !h.isBiligoHealth(ctx, u) {
				return
			}
			if h.UpsertNode(NodeConfig{
				URL:   u,
				Label: fmt.Sprintf(":%d", p),
				Auto:  true,
			}, false) {
				addedMu.Lock()
				added++
				addedMu.Unlock()
			}
		}(port, urlStr)
	}
	wg.Wait()

	// Clean up auto-discovered nodes that have been offline for > 30s
	h.mu.RLock()
	staleIDs := make([]string, 0)
	now := time.Now()
	for id, entry := range h.entries {
		if !entry.cfg.Auto {
			continue
		}
		entry.mu.RLock()
		offlineTooLong := !entry.online && !entry.lastSeen.IsZero() && now.Sub(entry.lastSeen) > 30*time.Second
		entry.mu.RUnlock()
		if offlineTooLong {
			staleIDs = append(staleIDs, id)
		}
	}
	h.mu.RUnlock()
	for _, id := range staleIDs {
		h.RemoveNode(id, false)
	}
	return added
}

func (h *Hub) isBiligoHealth(ctx context.Context, baseURL string) bool {
	reqCtx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, baseURL+"/api/health", nil)
	if err != nil {
		return false
	}
	resp, err := h.apiClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return bytes.Contains(body, []byte(`"database"`))
}

func (h *Hub) watchNode(ctx context.Context, entry *nodeEntry) {
	// Goroutine 1: Passive SSE listener (primary real-time source, 0 SQLite load)
	go h.runSSELoop(ctx, entry)

	// Goroutine 2: Initial sync + gentle 8s heartbeat (paused during [T-15s, T+45s] rush silence!)
	backoff := 3 * time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		inSilence := entry.isInRushWindow(time.Now())
		entry.mu.Lock()
		prevSilence := entry.silence
		entry.silence = inSilence
		entry.mu.Unlock()
		if prevSilence != inSilence {
			h.triggerBroadcast()
		}

		if !inSilence {
			if err := h.syncNodeOnce(ctx, entry); err != nil {
				entry.mu.Lock()
				entry.online = false
				entry.errMsg = err.Error()
				entry.mu.Unlock()
				h.triggerBroadcast()
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				if backoff < 30*time.Second {
					backoff *= 2
					if backoff > 30*time.Second {
						backoff = 30 * time.Second
					}
				}
				continue
			}
			backoff = 3 * time.Second
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(8 * time.Second):
		}
	}
}

func (h *Hub) doReadJSON(ctx context.Context, entry *nodeEntry, path string, dest any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, entry.cfg.URL+path, nil)
	if err != nil {
		return 0, err
	}
	resp, err := h.apiClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return resp.StatusCode, fmt.Errorf("HTTP 403（跨机请用 SSH 端口转发）")
	}
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(dest); err != nil {
		return resp.StatusCode, err
	}
	return resp.StatusCode, nil
}

func (h *Hub) syncNodeOnce(ctx context.Context, entry *nodeEntry) error {
	var accounts []BiligoAccount
	if _, err := h.doReadJSON(ctx, entry, "/api/accounts", &accounts); err != nil {
		return err
	}
	var tasks []BiligoTask
	if _, err := h.doReadJSON(ctx, entry, "/api/tasks", &tasks); err != nil {
		return err
	}

	entry.mu.Lock()
	entry.online = true
	entry.errMsg = ""
	entry.lastSeen = time.Now()
	accMap := make(map[int64]BiligoAccount, len(accounts))
	for _, a := range accounts {
		accMap[a.ID] = a
	}
	entry.accounts = accMap

	taskMap := make(map[int64]BiligoTask, len(tasks))
	nowMs := time.Now().UnixMilli()
	for _, t := range tasks {
		taskMap[t.ID] = t
		if isWonStatus(t.Status) || strings.TrimSpace(t.OrderID) != "" {
			if entry.wonAt[t.ID] == 0 {
				if parsed := parseTaskTimeUnixMs(t.UpdatedAt); parsed > 0 {
					entry.wonAt[t.ID] = parsed
				} else {
					entry.wonAt[t.ID] = nowMs
				}
			}
		} else {
			delete(entry.wonAt, t.ID)
		}
	}
	entry.tasks = taskMap
	entry.mu.Unlock()
	h.triggerBroadcast()
	return nil
}

func (h *Hub) runSSELoop(ctx context.Context, entry *nodeEntry) {
	backoff := 2 * time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		err := h.streamNodeSSE(ctx, entry)
		entry.mu.Lock()
		entry.sseConn = false
		entry.mu.Unlock()
		if err != nil {
			h.triggerBroadcast()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 15*time.Second {
			backoff *= 2
			if backoff > 15*time.Second {
				backoff = 15 * time.Second
			}
		}
	}
}

func (h *Hub) streamNodeSSE(ctx context.Context, entry *nodeEntry) error {
	sseURL := entry.cfg.URL + "/api/events"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, sseURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := h.sseClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("SSE HTTP %d", resp.StatusCode)
	}

	entry.mu.Lock()
	entry.online = true
	entry.sseConn = true
	entry.errMsg = ""
	entry.lastSeen = time.Now()
	entry.mu.Unlock()
	h.triggerBroadcast()

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	eventName := ""
	var dataBuf bytes.Buffer

	dispatchEvent := func() {
		if eventName == "" || dataBuf.Len() == 0 {
			eventName = ""
			dataBuf.Reset()
			return
		}
		payload := bytes.TrimSpace(dataBuf.Bytes())
		h.applySSEEvent(entry, eventName, payload)
		eventName = ""
		dataBuf.Reset()
	}

	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			dispatchEvent()
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "event:") {
			eventName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		} else if strings.HasPrefix(line, "data:") {
			if dataBuf.Len() > 0 {
				dataBuf.WriteByte('\n')
			}
			dataBuf.WriteString(strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}
	return scanner.Err()
}

func (h *Hub) applySSEEvent(entry *nodeEntry, eventName string, payload []byte) {
	switch eventName {
	case "task.updated":
		var task BiligoTask
		if err := json.Unmarshal(payload, &task); err != nil || task.ID <= 0 {
			return
		}
		entry.mu.Lock()
		entry.online = true
		entry.lastSeen = time.Now()
		entry.tasks[task.ID] = task
		if isWonStatus(task.Status) || strings.TrimSpace(task.OrderID) != "" {
			if entry.wonAt[task.ID] == 0 {
				entry.wonAt[task.ID] = time.Now().UnixMilli()
			}
		} else {
			delete(entry.wonAt, task.ID)
		}
		entry.mu.Unlock()
		h.triggerBroadcast()
	case "log.created":
		var logItem BiligoTaskLog
		if err := json.Unmarshal(payload, &logItem); err != nil || logItem.TaskID <= 0 {
			return
		}
		entry.mu.Lock()
		entry.online = true
		entry.lastSeen = time.Now()
		if task, ok := entry.tasks[logItem.TaskID]; ok {
			task.LastMessage = logItem.Message
			if logItem.CreatedAt != "" {
				task.UpdatedAt = logItem.CreatedAt
			}
			entry.tasks[logItem.TaskID] = task
		}
		entry.logLevel[logItem.TaskID] = logItem.Level
		entry.mu.Unlock()
		h.triggerBroadcast()
	}
}

func (h *Hub) HTTPHandler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		data, err := webFS.ReadFile("web/index.html")
		if err != nil {
			http.Error(w, "missing ui", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(data)
	})

	mux.HandleFunc("/api/state", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(h.Snapshot())
	})

	mux.HandleFunc("/api/stream", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		id, ch := h.Subscribe()
		defer h.Unsubscribe(id)

		// Send immediate initial snapshot
		if initial, err := json.Marshal(h.Snapshot()); err == nil {
			_, _ = fmt.Fprintf(w, "event: state\ndata: %s\n\n", initial)
			flusher.Flush()
		}

		keepalive := time.NewTicker(15 * time.Second)
		defer keepalive.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case payload, open := <-ch:
				if !open {
					return
				}
				_, _ = fmt.Fprintf(w, "event: state\ndata: %s\n\n", payload)
				flusher.Flush()
			case <-keepalive.C:
				_, _ = fmt.Fprint(w, ": ping\n\n")
				flusher.Flush()
			}
		}
	})

	mux.HandleFunc("/api/nodes/import", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Text  string       `json:"text"`
			Nodes []NodeConfig `json:"nodes"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		items := make([]NodeConfig, 0)
		if strings.TrimSpace(req.Text) != "" {
			items = append(items, ParseBatchNodes(req.Text)...)
		}
		items = append(items, req.Nodes...)
		added := 0
		for _, item := range items {
			item.Auto = false
			if h.UpsertNode(item, true) {
				added++
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"added": added, "state": h.Snapshot()})
	})

	mux.HandleFunc("/api/nodes/remove", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ID string `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID == "" {
			http.Error(w, "invalid id", http.StatusBadRequest)
			return
		}
		removed := h.RemoveNode(req.ID, true)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"removed": removed})
	})

	mux.HandleFunc("/api/nodes/export", func(w http.ResponseWriter, r *http.Request) {
		h.mu.RLock()
		out := PersistedConfig{
			ScanEnabled: h.scanEnabled,
			Nodes:       make([]NodeConfig, 0),
		}
		for _, e := range h.entries {
			out.Nodes = append(out.Nodes, e.cfg)
		}
		h.mu.RUnlock()
		sort.Slice(out.Nodes, func(i, j int) bool { return out.Nodes[i].URL < out.Nodes[j].URL })
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="nodes.json"`)
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(out)
	})

	mux.HandleFunc("/api/scan", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Enabled *bool `json:"enabled"`
			Now     bool  `json:"now"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		h.mu.RLock()
		en := h.scanEnabled
		h.mu.RUnlock()
		if req.Enabled != nil {
			en = *req.Enabled
		}
		h.SetScanEnabled(en)
		found := 0
		if req.Now || en {
			found = h.ScanLocalPorts(r.Context())
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"found": found, "scanEnabled": en})
	})

	return mux
}

func openBrowser(u string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", u)
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", u)
	default:
		cmd = exec.Command("xdg-open", u)
	}
	_ = cmd.Start()
}

func main() {
	addr := flag.String("addr", "127.0.0.1:19000", "HUD listen address")
	nodesFile := flag.String("nodes", "nodes.json", "Path to persistent nodes.json (hot-reloaded)")
	autoScan := flag.Bool("scan", true, "Auto-discover all local listening Biligo ports (1-65535)")
	scanInterval := flag.Duration("scan-interval", 3*time.Second, "Dynamic port discovery interval")
	autoOpen := flag.Bool("open", false, "Open browser automatically on start")
	flag.Parse()

	hub := NewHub(*nodesFile, *autoScan, listenAddrPort(*addr))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub.StartDynamicWatcher(ctx, *scanInterval)

	server := &http.Server{
		Addr:    *addr,
		Handler: hub.HTTPHandler(),
	}
	urlStr := "http://" + *addr
	log.Printf("Biligo 总控台已启动：%s（本机 1~65535 全端口自动发现：%v）", urlStr, *autoScan)
	if *autoOpen {
		go func() {
			time.Sleep(300 * time.Millisecond)
			openBrowser(urlStr)
		}()
	}
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("listen failed: %v", err)
	}
}
