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
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed web/index.html
var webFS embed.FS

// NodeConfig represents one monitored Biligo endpoint (local or remote).
type NodeConfig struct {
	ID       string `json:"id"`
	URL      string `json:"url"`
	Label    string `json:"label"`
	Password string `json:"password,omitempty"`
	Auto     bool   `json:"auto,omitempty"`
}

type PersistedConfig struct {
	ScanEnabled bool         `json:"scanEnabled"`
	ScanRange   string       `json:"scanRange"`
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
	AuthRequired  bool           `json:"authRequired"`
	SSEConnected  bool           `json:"sseConnected"`
	InRushSilence bool           `json:"inRushSilence"`
	Error         string         `json:"error,omitempty"`
	LastSeenAt    string         `json:"lastSeenAt,omitempty"`
	Tasks         []TaskSnapshot `json:"tasks"`
}

type HubState struct {
	GeneratedAt string         `json:"generatedAt"`
	ScanEnabled bool           `json:"scanEnabled"`
	ScanRange   string         `json:"scanRange"`
	Nodes       []NodeSnapshot `json:"nodes"`
}

type nodeEntry struct {
	cfg      NodeConfig
	cancel   context.CancelFunc
	mu       sync.RWMutex
	online   bool
	authReq  bool
	sseConn  bool
	silence  bool
	errMsg   string
	lastSeen time.Time
	accounts map[int64]BiligoAccount
	tasks    map[int64]BiligoTask
	logLevel map[int64]string
	token    string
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
		AuthRequired:  e.authReq,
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
			OrderID:       t.OrderID,
			PayURL:        t.PayURL,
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
	scanRange   string
	entries     map[string]*nodeEntry // keyed by normalized URL

	subMu       sync.Mutex
	nextSubID   int
	subscribers map[int]chan []byte
	notifyCh    chan struct{}

	apiClient *http.Client
	sseClient *http.Client
}

func NewHub(configPath string, scanEnabled bool, scanRange string) *Hub {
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
		scanRange:   scanRange,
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
		ScanRange:   h.scanRange,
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
//   127.0.0.1:18084 | 本地1号 | mypass
//   http://139.224.174.25:18080 | 阿里云上海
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
		pwd := ""
		if len(parts) >= 3 {
			pwd = strings.TrimSpace(parts[2])
		}
		out = append(out, NodeConfig{
			ID:       normURL,
			URL:      normURL,
			Label:    label,
			Password: pwd,
			Auto:     false,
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
		// Upgrade auto node to manual if manually added, or update label/password
		changed := false
		if !cfg.Auto && existing.cfg.Auto {
			existing.cfg.Auto = false
			changed = true
		}
		if cfg.Label != "" && cfg.Label != existing.cfg.Label && !cfg.Auto {
			existing.cfg.Label = cfg.Label
			changed = true
		}
		if cfg.Password != "" && cfg.Password != existing.cfg.Password {
			existing.cfg.Password = cfg.Password
			existing.mu.Lock()
			existing.token = ""
			existing.mu.Unlock()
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

func (h *Hub) SetScanConfig(enabled bool, scanRange string) {
	h.mu.Lock()
	h.scanEnabled = enabled
	if strings.TrimSpace(scanRange) != "" {
		h.scanRange = strings.TrimSpace(scanRange)
	}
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
	if persisted.ScanRange != "" {
		h.scanRange = persisted.ScanRange
	}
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
		ScanRange:   h.scanRange,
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

func parsePortRange(spec string) []int {
	ports := make([]int, 0, 64)
	seen := map[int]struct{}{}
	addPort := func(p int) {
		if p < 1 || p > 65535 {
			return
		}
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			ports = append(ports, p)
		}
	}
	for _, token := range strings.Split(spec, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			continue
		}
		if strings.Contains(token, "-") {
			parts := strings.SplitN(token, "-", 2)
			start, err1 := strconv.Atoi(strings.TrimSpace(parts[0]))
			end, err2 := strconv.Atoi(strings.TrimSpace(parts[1]))
			if err1 == nil && err2 == nil && end >= start {
				if end-start > 200 {
					end = start + 200
				}
				for p := start; p <= end; p++ {
					addPort(p)
				}
			}
		} else if p, err := strconv.Atoi(token); err == nil {
			addPort(p)
		}
	}
	return ports
}

// ScanLocalPorts performs ultra-lightweight TCP probes on localhost and only sends 1 /api/health
// check on newly discovered open ports to verify it is a Biligo instance.
func (h *Hub) ScanLocalPorts(ctx context.Context) int {
	h.mu.RLock()
	rangeSpec := h.scanRange
	existing := make(map[string]bool, len(h.entries))
	for urlStr := range h.entries {
		existing[urlStr] = true
	}
	h.mu.RUnlock()

	ports := parsePortRange(rangeSpec)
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
			conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", p), 50*time.Millisecond)
			if err != nil {
				return
			}
			_ = conn.Close()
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

func (h *Hub) ensureLoginToken(ctx context.Context, entry *nodeEntry) (string, error) {
	entry.mu.RLock()
	tok := entry.token
	pwd := entry.cfg.Password
	baseURL := entry.cfg.URL
	entry.mu.RUnlock()
	if tok != "" || pwd == "" {
		return tok, nil
	}
	payload, _ := json.Marshal(map[string]string{"password": pwd})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/panel-auth/login", bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.apiClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("面板登录失败(HTTP %d)", resp.StatusCode)
	}
	var out struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	entry.mu.Lock()
	entry.token = out.Token
	entry.authReq = false
	entry.mu.Unlock()
	return out.Token, nil
}

func (h *Hub) doReadJSON(ctx context.Context, entry *nodeEntry, path string, dest any) (int, error) {
	tok, err := h.ensureLoginToken(ctx, entry)
	if err != nil {
		return 401, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, entry.cfg.URL+path, nil)
	if err != nil {
		return 0, err
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := h.apiClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		entry.mu.Lock()
		entry.token = ""
		entry.authReq = true
		entry.mu.Unlock()
		return resp.StatusCode, fmt.Errorf("需要面板密码")
	}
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
	entry.authReq = false
	entry.errMsg = ""
	entry.lastSeen = time.Now()
	accMap := make(map[int64]BiligoAccount, len(accounts))
	for _, a := range accounts {
		accMap[a.ID] = a
	}
	entry.accounts = accMap

	taskMap := make(map[int64]BiligoTask, len(tasks))
	for _, t := range tasks {
		taskMap[t.ID] = t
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
	tok, err := h.ensureLoginToken(ctx, entry)
	if err != nil {
		return err
	}
	sseURL := entry.cfg.URL + "/api/events"
	if tok != "" {
		sseURL += "?token=" + url.QueryEscape(tok)
	}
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
			ScanRange:   h.scanRange,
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
			Enabled *bool  `json:"enabled"`
			Range   string `json:"range"`
			Now     bool   `json:"now"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		h.mu.RLock()
		en := h.scanEnabled
		rg := h.scanRange
		h.mu.RUnlock()
		if req.Enabled != nil {
			en = *req.Enabled
		}
		if strings.TrimSpace(req.Range) != "" {
			rg = strings.TrimSpace(req.Range)
		}
		h.SetScanConfig(en, rg)
		found := 0
		if req.Now || en {
			found = h.ScanLocalPorts(r.Context())
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"found": found, "scanEnabled": en, "scanRange": rg})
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
	scanRange := flag.String("scan", "18080-18120,8080", "Localhost port range for dynamic auto-discovery (empty to disable)")
	scanInterval := flag.Duration("scan-interval", 5*time.Second, "Dynamic port discovery interval")
	autoOpen := flag.Bool("open", false, "Open browser automatically on start")
	flag.Parse()

	scanEnabled := strings.TrimSpace(*scanRange) != ""
	hub := NewHub(*nodesFile, scanEnabled, *scanRange)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub.StartDynamicWatcher(ctx, *scanInterval)

	server := &http.Server{
		Addr:    *addr,
		Handler: hub.HTTPHandler(),
	}
	urlStr := "http://" + *addr
	log.Printf("Biligo HUD 实时横条总控台已启动：%s（自动发现：%v %s，只读零侵入模式）", urlStr, scanEnabled, *scanRange)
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
