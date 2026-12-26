package runner

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fdcs99/biligo-lite/internal/biliticket"
	"github.com/fdcs99/biligo-lite/internal/events"
	"github.com/fdcs99/biligo-lite/internal/model"
	"github.com/fdcs99/biligo-lite/internal/notify"
	proxynet "github.com/fdcs99/biligo-lite/internal/proxy"
	"github.com/fdcs99/biligo-lite/internal/store"
	"github.com/fdcs99/biligo-lite/internal/tickettime"
	"github.com/fdcs99/biligo-lite/internal/timesync"
)

type TimeSynchronizer interface {
	Sync(ctx context.Context) (timesync.Result, error)
}

type PreciseTimeSynchronizer interface {
	SyncPrecise(ctx context.Context) (timesync.Result, error)
}

const (
	clockReuseMaxAge         = 8 * time.Second
	saleStartWarmupBefore    = 30 * time.Second
	saleStartResyncBefore    = 15 * time.Second
	saleStartKeepAliveBefore = 5 * time.Second
	safetyBufferMin          = 15 * time.Millisecond
	safetyBufferMax          = 35 * time.Millisecond
	openingBurstWindow       = 25 * time.Second
	restockKeepAliveInterval = 45 * time.Second
	restockCheckTimeout      = 2 * time.Second
	prepareTimeoutOpening    = 1200 * time.Millisecond
	prepareTimeoutRestock    = 1800 * time.Millisecond
	createTimeout            = 2000 * time.Millisecond
	maxCreatePerPrepare      = 16
	restockMaxShotsPerHit    = 6
	maxMemLogs               = 300
)

type activeTask struct {
	accountID int64
	egressKey string
	cancel    context.CancelFunc
}

type Manager struct {
	store      *store.Store
	baseTicket *biliticket.Client
	timeSync   TimeSynchronizer
	hub        *events.Hub
	notifier   *notify.Service

	uidGate    *UIDGate
	egressGate *EgressGate

	clockMu sync.Mutex
	clock   timesync.Result

	mu      sync.Mutex
	running map[int64]*activeTask
	wg      sync.WaitGroup

	logSeq atomic.Int64
	logMu  sync.Mutex
	memLog []model.TaskLog
}

func NewManager(st *store.Store, ticket *biliticket.Client, hub *events.Hub) *Manager {
	return NewManagerWithTimeSync(st, ticket, hub, timesync.NewClient(nil))
}

func NewManagerWithTimeSync(st *store.Store, ticket *biliticket.Client, hub *events.Hub, ts TimeSynchronizer) *Manager {
	if ticket == nil {
		ticket = biliticket.NewClient(nil)
	}
	if ts == nil {
		ts = timesync.NewClient(nil)
	}
	if hub == nil {
		hub = events.NewHub()
	}
	return &Manager{
		store:      st,
		baseTicket: ticket,
		timeSync:   ts,
		hub:        hub,
		notifier:   notify.NewService(st, nil, hub),
		uidGate:    NewUIDGate(),
		egressGate: NewEgressGate(),
		running:    map[int64]*activeTask{},
		memLog:     make([]model.TaskLog, 0, maxMemLogs),
	}
}

func (m *Manager) SetNotifier(n *notify.Service) { m.notifier = n }
func (m *Manager) EgressGate() *EgressGate         { return m.egressGate }
func (m *Manager) UIDGate() *UIDGate               { return m.uidGate }

// ===== Shared Global Bilibili-Native Clock =====

func clockStatusFromResult(r timesync.Result) model.PortTimeSyncStatus {
	if r.SyncedAt.IsZero() {
		return model.PortTimeSyncStatus{}
	}
	src := strings.TrimSpace(r.Source)
	if src == "" {
		src = "bilibili"
	}
	return model.PortTimeSyncStatus{
		Synced:              true,
		Source:              src,
		OffsetMillis:        r.OffsetMillis,
		MinRTTMillis:        r.MinRTTMillis,
		AverageRTTMillis:    r.AverageRTTMillis,
		AveragedSampleCount: r.AveragedSampleCount,
		TotalSampleCount:    r.TotalSampleCount,
		SyncedAt:            r.SyncedAt.Format(time.RFC3339),
	}
}

func (m *Manager) ClockStatus() model.PortTimeSyncStatus {
	m.clockMu.Lock()
	defer m.clockMu.Unlock()
	return clockStatusFromResult(m.clock)
}

func (m *Manager) SyncClock(ctx context.Context) (model.PortTimeSyncStatus, error) {
	var (
		res timesync.Result
		err error
	)
	if p, ok := m.timeSync.(PreciseTimeSynchronizer); ok {
		res, err = p.SyncPrecise(ctx)
	} else {
		res, err = m.timeSync.Sync(ctx)
	}
	if err != nil {
		return model.PortTimeSyncStatus{}, err
	}
	if res.SyncedAt.IsZero() {
		res.SyncedAt = time.Now()
	}
	m.clockMu.Lock()
	m.clock = res
	m.clockMu.Unlock()
	st := clockStatusFromResult(res)
	m.hub.Publish("time.synced", st)
	return st, nil
}

func (m *Manager) resolveOffset(ctx context.Context, strategy string) (time.Duration, error) {
	if model.NormalizeTimeSyncStrategy(strategy) == model.TimeSyncStrategyLocal {
		return 0, nil
	}
	m.clockMu.Lock()
	cached := m.clock
	m.clockMu.Unlock()
	if !cached.SyncedAt.IsZero() && time.Since(cached.SyncedAt) <= clockReuseMaxAge {
		return time.Duration(cached.OffsetMillis) * time.Millisecond, nil
	}
	syncCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	st, err := m.SyncClock(syncCtx)
	if err != nil {
		return 0, err
	}
	return time.Duration(st.OffsetMillis) * time.Millisecond, nil
}

// ===== In-Memory Ring Buffer Logs (Zero SQLite writes on hot path) =====

func (m *Manager) RecentLogs(taskID int64, limit int) []model.TaskLog {
	if limit <= 0 {
		limit = 200
	}
	m.logMu.Lock()
	defer m.logMu.Unlock()
	out := make([]model.TaskLog, 0, min(limit, len(m.memLog)))
	for i := len(m.memLog) - 1; i >= 0 && len(out) < limit; i-- {
		if taskID == 0 || m.memLog[i].TaskID == taskID {
			out = append(out, m.memLog[i])
		}
	}
	return out
}

func (m *Manager) emitFastLog(taskID int64, level, msg string) {
	entry := model.TaskLog{
		ID:        -m.logSeq.Add(1),
		TaskID:    taskID,
		Level:     level,
		Message:   msg,
		CreatedAt: time.Now().Format(time.RFC3339),
	}
	m.logMu.Lock()
	if len(m.memLog) >= maxMemLogs {
		copy(m.memLog, m.memLog[1:])
		m.memLog[len(m.memLog)-1] = entry
	} else {
		m.memLog = append(m.memLog, entry)
	}
	m.logMu.Unlock()
	m.hub.Publish("log.created", entry)
}

func (m *Manager) recordMilestone(taskID int64, status, msg, level string) {
	upd := model.TaskRuntimeUpdate{
		Status:        status,
		LastMessage:   msg,
		LastCheckedAt: time.Now().Format(time.RFC3339),
	}
	task, logEntry, err := m.store.SetTaskRuntime(context.Background(), taskID, upd, level)
	if err == nil {
		m.enrichTaskRuntimeView(&task)
		m.hub.Publish("task.updated", task)
		if logEntry.ID > 0 {
			m.hub.Publish("log.created", logEntry)
		}
	}
}

func (m *Manager) enrichTaskRuntimeView(task *model.Task) {
	if task == nil {
		return
	}
	m.mu.Lock()
	at, ok := m.running[task.ID]
	m.mu.Unlock()
	if ok && at != nil {
		task.EgressLabel = at.egressKey
		if rem := m.egressGate.CooldownRemaining(at.egressKey); rem > 0 {
			task.CooldownRemainingSec = int((rem + time.Second - 1) / time.Second)
		}
	}
}

func (m *Manager) EnrichTasks(tasks []model.Task) []model.Task {
	for i := range tasks {
		m.enrichTaskRuntimeView(&tasks[i])
	}
	return tasks
}

// ===== Task Lifecycle Controls =====

func validateTask(task model.Task) error {
	if task.AccountID <= 0 {
		return errors.New("请先选择账号")
	}
	if task.ProjectID <= 0 {
		return errors.New("请先获取项目信息并选择票档")
	}
	mode := model.NormalizeTaskMode(task.TaskMode)
	if (mode == model.TaskModeRush || mode == model.TaskModeHybrid) && strings.TrimSpace(task.SaleStart) == "" {
		return errors.New("抢票模式需要设置起售时间")
	}
	if mode == model.TaskModeRestock && len(task.SelectedTickets) == 0 && (task.ScreenID <= 0 || task.SKUID <= 0) {
		return errors.New("回流模式请至少选择一个目标票档")
	}
	if model.NormalizeDurationMode(task.DurationMode) == model.DurationModeLimited && strings.TrimSpace(task.EndAt) == "" {
		return errors.New("有限时长模式需要设置截止时间")
	}
	return nil
}

func (m *Manager) Dispatch(ctx context.Context, taskID int64) (model.Task, error) {
	task, err := m.store.GetTask(ctx, taskID)
	if err != nil {
		return model.Task{}, err
	}
	if err := validateTask(task); err != nil {
		m.recordMilestone(taskID, "failed", err.Error(), "error")
		return model.Task{}, err
	}
	_, cookie, err := m.store.GetAccountCookie(ctx, task.AccountID)
	if err != nil {
		return model.Task{}, err
	}
	if strings.TrimSpace(cookie) == "" {
		return model.Task{}, errors.New("账号未保存 Cookie")
	}

	m.mu.Lock()
	if _, already := m.running[taskID]; already {
		m.mu.Unlock()
		m.enrichTaskRuntimeView(&task)
		return task, nil
	}
	runCtx, cancel := context.WithCancel(context.Background())
	m.running[taskID] = &activeTask{accountID: task.AccountID, egressKey: "direct", cancel: cancel}
	m.mu.Unlock()

	mode := model.NormalizeTaskMode(task.TaskMode)
	initStatus := "waiting_start"
	initMsg := "任务已下发，等待起售时间。"
	if mode == model.TaskModeRestock {
		initStatus = "running"
		initMsg = "回流捡漏任务已下发，开始监测余票。"
	}
	updated, logEntry, err := m.store.SetTaskRuntime(ctx, taskID, model.TaskRuntimeUpdate{
		Status:        initStatus,
		LastMessage:   initMsg,
		LastCheckedAt: time.Now().Format(time.RFC3339),
	}, "info")
	if err != nil {
		m.remove(taskID)
		cancel()
		return model.Task{}, err
	}
	m.hub.Publish("task.updated", updated)
	if logEntry.ID > 0 {
		m.hub.Publish("log.created", logEntry)
	}

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		defer m.remove(taskID)
		m.runTask(runCtx, updated, cookie)
	}()
	return updated, nil
}

func (m *Manager) Pause(ctx context.Context, taskID int64) (model.Task, error) {
	m.mu.Lock()
	at, ok := m.running[taskID]
	if ok && at != nil {
		at.cancel()
		delete(m.running, taskID)
	}
	m.mu.Unlock()
	task, logEntry, err := m.store.SetTaskRuntime(ctx, taskID, model.TaskRuntimeUpdate{
		Status:        "paused",
		LastMessage:   "任务已暂停。",
		LastCheckedAt: time.Now().Format(time.RFC3339),
	}, "info")
	if err != nil {
		return model.Task{}, err
	}
	m.hub.Publish("task.updated", task)
	if logEntry.ID > 0 {
		m.hub.Publish("log.created", logEntry)
	}
	return task, nil
}

func (m *Manager) DispatchAll(ctx context.Context) (int, []string) {
	tasks, err := m.store.ListTasks(ctx)
	if err != nil {
		return 0, []string{err.Error()}
	}
	started := 0
	var errs []string
	for _, t := range tasks {
		if t.Status == "waiting_payment" || t.Status == "waiting_start" || t.Status == "running" {
			continue
		}
		if _, err := m.Dispatch(ctx, t.ID); err != nil {
			errs = append(errs, fmt.Sprintf("任务#%d(%s): %s", t.ID, t.Name, err.Error()))
		} else {
			started++
		}
	}
	return started, errs
}

func (m *Manager) PauseAll(ctx context.Context) int {
	m.mu.Lock()
	ids := make([]int64, 0, len(m.running))
	for id, at := range m.running {
		at.cancel()
		ids = append(ids, id)
	}
	m.running = map[int64]*activeTask{}
	m.mu.Unlock()
	for _, id := range ids {
		m.recordMilestone(id, "paused", "已全部暂停。", "info")
	}
	return len(ids)
}

func (m *Manager) Shutdown() {
	m.mu.Lock()
	for _, at := range m.running {
		at.cancel()
	}
	m.mu.Unlock()
	m.wg.Wait()
}

func (m *Manager) remove(taskID int64) {
	m.mu.Lock()
	delete(m.running, taskID)
	m.mu.Unlock()
}

func (m *Manager) pauseSiblingTasks(accountID, winnerTaskID int64) {
	type victim struct {
		id     int64
		cancel context.CancelFunc
	}
	m.mu.Lock()
	var victims []victim
	for id, at := range m.running {
		if id != winnerTaskID && at.accountID == accountID {
			victims = append(victims, victim{id: id, cancel: at.cancel})
			delete(m.running, id)
		}
	}
	m.mu.Unlock()
	for _, v := range victims {
		v.cancel()
		m.recordMilestone(v.id, "paused", fmt.Sprintf("同账号任务 #%d 已锁单成功，已自动暂停本任务。", winnerTaskID), "info")
	}
}

// ===== Per-Task Isolated Client & Proxy State =====

type taskTransport struct {
	manager   *Manager
	taskID    int64
	nodes     []model.ProxyNode
	nodeIdx   int
	egressKey string
	client    *biliticket.Client
}

func (m *Manager) initTaskTransport(ctx context.Context, task model.Task) *taskTransport {
	tt := &taskTransport{
		manager:   m,
		taskID:    task.ID,
		egressKey: "direct",
		client:    m.baseTicket.WithHTTPClient(biliticket.NewDefaultHTTPClient()),
	}
	if task.ProxyGroupID <= 0 {
		m.updateTaskEgress(task.ID, "direct")
		return tt
	}
	group, err := m.store.GetProxyGroup(ctx, task.ProxyGroupID)
	if err != nil {
		m.emitFastLog(task.ID, "warn", "读取代理组失败，改用本机直连："+err.Error())
		return tt
	}
	nodes, _ := m.store.ListProxyNodes(ctx, group.ID)
	enabled := make([]model.ProxyNode, 0, len(nodes))
	for _, n := range nodes {
		if n.Enabled && strings.TrimSpace(n.Host) != "" && n.Port > 0 {
			enabled = append(enabled, n)
		}
	}
	if len(enabled) == 0 && group.Type == model.ProxyGroupTypeAPI {
		pullCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		pulled, pullErr := proxynet.PullQingguo(pullCtx, group)
		cancel()
		if pullErr == nil && len(pulled) > 0 {
			saved, saveErr := m.store.ReplaceProxyNodes(ctx, group.ID, pulled)
			if saveErr == nil {
				enabled = saved
			}
		} else if pullErr != nil {
			m.emitFastLog(task.ID, "warn", "青果代理提取失败，改用本机直连："+pullErr.Error())
		}
	}
	if len(enabled) == 0 {
		m.emitFastLog(task.ID, "warn", "代理组无可用节点，改用本机直连。")
		return tt
	}
	tt.nodes = enabled
	tt.nodeIdx = 0
	if !tt.activateNode(0) {
		tt.egressKey = "direct"
		tt.client = m.baseTicket.WithHTTPClient(biliticket.NewDefaultHTTPClient())
	}
	m.updateTaskEgress(task.ID, tt.egressKey)
	return tt
}

func (tt *taskTransport) activateNode(idx int) bool {
	if idx < 0 || idx >= len(tt.nodes) {
		return false
	}
	node := tt.nodes[idx]
	hc, err := proxynet.NewHTTPClient(node)
	if err != nil {
		return false
	}
	tt.nodeIdx = idx
	tt.egressKey = fmt.Sprintf("%s:%d", strings.ToLower(strings.TrimSpace(node.Host)), node.Port)
	tt.client = tt.manager.baseTicket.WithHTTPClient(hc)
	tt.manager.updateTaskEgress(tt.taskID, tt.egressKey)
	return true
}

func (tt *taskTransport) switchNextNode() bool {
	if len(tt.nodes) <= 1 {
		return false
	}
	for step := 1; step < len(tt.nodes); step++ {
		cand := (tt.nodeIdx + step) % len(tt.nodes)
		n := tt.nodes[cand]
		key := fmt.Sprintf("%s:%d", strings.ToLower(strings.TrimSpace(n.Host)), n.Port)
		if tt.manager.egressGate.CooldownRemaining(key) > 0 {
			continue
		}
		if tt.activateNode(cand) {
			return true
		}
	}
	return false
}

func (m *Manager) updateTaskEgress(taskID int64, egressKey string) {
	m.mu.Lock()
	if at, ok := m.running[taskID]; ok && at != nil {
		at.egressKey = egressKey
	}
	m.mu.Unlock()
}

// ===== Unified Execution Flow (Rush / Restock / Hybrid) =====

func (m *Manager) runTask(ctx context.Context, task model.Task, cookie string) {
	tt := m.initTaskTransport(ctx, task)
	uid := ExtractUID(cookie)
	mode := model.NormalizeTaskMode(task.TaskMode)

	offset, err := m.resolveOffset(ctx, task.TimeSyncStrategy)
	if err != nil {
		m.emitFastLog(task.ID, "warn", "校时失败，暂沿用 offset=0ms："+err.Error())
		offset = 0
	} else {
		offMs := offset.Milliseconds()
		_, _, _ = m.store.SetTaskRuntime(ctx, task.ID, model.TaskRuntimeUpdate{TimeOffsetMillis: &offMs}, "")
	}

	var endAt time.Time
	if model.NormalizeDurationMode(task.DurationMode) == model.DurationModeLimited {
		if parsed, pErr := tickettime.Parse(task.EndAt); pErr == nil {
			endAt = parsed
		}
	}
	deadlineExceeded := func() bool {
		return !endAt.IsZero() && time.Now().After(endAt)
	}

	if mode == model.TaskModeRush || mode == model.TaskModeHybrid {
		saleStart, parseErr := tickettime.Parse(task.SaleStart)
		if parseErr != nil {
			m.recordMilestone(task.ID, "failed", "起售时间格式无效："+parseErr.Error(), "error")
			return
		}
		// Add small randomized launch safety buffer (+15..35ms) when using calibrated Bilibili time.
		launchTarget := saleStart
		if model.NormalizeTimeSyncStrategy(task.TimeSyncStrategy) != model.TimeSyncStrategyLocal && saleStart.After(time.Now().Add(offset)) {
			buf := safetyBufferMin + time.Duration(rand.Int63n(int64(safetyBufferMax-safetyBufferMin+1)))
			launchTarget = saleStart.Add(buf)
		}
		offset, ok := m.waitUntilStart(ctx, task, cookie, tt, launchTarget, offset)
		if !ok {
			return
		}
		// Stagger only tasks sharing the exact same egress IP. Distinct proxy IPs launch at 0ms.
		if slotWait := m.egressGate.ReserveOpeningSlot(tt.egressKey); slotWait > 0 {
			m.emitFastLog(task.ID, "info", fmt.Sprintf("出口[%s]错峰发射：延后 %dms 起跳。", tt.egressKey, slotWait.Milliseconds()))
			if !waitCtx(ctx, slotWait) {
				return
			}
		}

		rushDeadline := deadlineExceeded
		if mode == model.TaskModeHybrid {
			switchAt := time.Now().Add(time.Duration(max(task.SwitchToRestockSec, 5)) * time.Second)
			rushDeadline = func() bool {
				return deadlineExceeded() || time.Now().After(switchAt)
			}
		}
		m.recordMilestone(task.ID, "running", fmt.Sprintf("开售起跳（出口=%s，offset=%+dms）。", tt.egressKey, offset.Milliseconds()), "info")
		rushStreak := 0
		orderDone, fatal := m.runUnifiedOrderLoop(ctx, &task, cookie, uid, tt, offset, saleStart, true, rushDeadline, 0, &rushStreak)
		if orderDone || fatal || ctx.Err() != nil {
			return
		}
		if mode == model.TaskModeRush {
			m.recordMilestone(task.ID, "failed", "超过任务结束时间，已停止抢票。", "warn")
			return
		}
		m.recordMilestone(task.ID, "running", "抢票阶段结束，自动转入回流捡漏监测。", "info")
	}

	m.runRestockLoop(ctx, &task, cookie, uid, tt, offset, deadlineExceeded)
}

func (m *Manager) waitUntilStart(ctx context.Context, task model.Task, cookie string, tt *taskTransport, target time.Time, offset time.Duration) (time.Duration, bool) {
	warmed := false
	resynced := false
	keptAlive := false
	var monoTarget time.Time
	useBiliTime := model.NormalizeTimeSyncStrategy(task.TimeSyncStrategy) != model.TimeSyncStrategyLocal

	for {
		if ctx.Err() != nil {
			return offset, false
		}
		var rem time.Duration
		if !monoTarget.IsZero() {
			rem = time.Until(monoTarget)
		} else {
			rem = target.Sub(time.Now().Add(offset))
			if rem > 0 && rem <= saleStartResyncBefore && (!useBiliTime || resynced) {
				monoTarget = time.Now().Add(rem)
			}
		}
		if rem <= 0 {
			return offset, true
		}
		if !warmed && rem <= saleStartWarmupBefore {
			warmed = true
			wCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = tt.client.WarmupShow(wCtx, 2)
			if task.IsHotProject {
				tt.client.WarmupOrderCookies(wCtx, task, cookie)
			}
			cancel()
			m.emitFastLog(task.ID, "info", fmt.Sprintf("T-%ds 主域名预热完成（2 HEAD，出口=%s）。", int(rem.Seconds()), tt.egressKey))
			continue
		}
		if useBiliTime && !resynced && rem <= saleStartResyncBefore && rem > 3*time.Second {
			resynced = true
			if newOff, err := m.resolveOffset(ctx, task.TimeSyncStrategy); err == nil {
				offset = newOff
				if fr := target.Sub(time.Now().Add(offset)); fr > 0 {
					monoTarget = time.Now().Add(fr)
				}
				m.emitFastLog(task.ID, "info", fmt.Sprintf("开售前精准复校完成：offset=%+dms。", offset.Milliseconds()))
			}
			continue
		}
		if warmed && !keptAlive && rem <= saleStartKeepAliveBefore && rem > 1200*time.Millisecond {
			keptAlive = true
			kCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			_ = tt.client.WarmupShow(kCtx, 1)
			cancel()
			continue
		}
		step := rem
		if rem > 250*time.Millisecond && step > 50*time.Millisecond {
			step = 50 * time.Millisecond
		}
		if !waitCtx(ctx, step) {
			return offset, false
		}
	}
}

func (m *Manager) runRestockLoop(ctx context.Context, task *model.Task, cookie, uid string, tt *taskTransport, offset time.Duration, deadlineExceeded func() bool) {
	interval := time.Duration(max(task.PollIntervalMillis, 200)) * time.Millisecond
	softBlockStreak := 0
	lastKeepAlive := time.Now()

	for {
		if ctx.Err() != nil {
			return
		}
		if deadlineExceeded != nil && deadlineExceeded() {
			m.recordMilestone(task.ID, "failed", "已超过任务结束时间，停止回流监测。", "warn")
			return
		}
		if cd := m.egressGate.CooldownRemaining(tt.egressKey); cd > 0 {
			m.emitFastLog(task.ID, "warn", fmt.Sprintf("出口[%s]处于 412 静默熔断中，剩余 %ds。", tt.egressKey, int((cd+time.Second-1)/time.Second)))
			if !waitCtx(ctx, min(cd, 5*time.Second)) {
				return
			}
			continue
		}
		if time.Since(lastKeepAlive) >= restockKeepAliveInterval {
			kCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_ = tt.client.WarmupShow(kCtx, 1)
			cancel()
			lastKeepAlive = time.Now()
		}

		cCtx, cancel := context.WithTimeout(ctx, restockCheckTimeout)
		available, checked, err := tt.client.CheckSelectedTickets(cCtx, *task, cookie)
		cancel()
		if err != nil {
			status := biliticket.HTTPStatusCode(err)
			if status == http.StatusPreconditionFailed {
				if tt.switchNextNode() {
					m.emitFastLog(task.ID, "warn", fmt.Sprintf("查票触发 412，切换代理节点：%s。", tt.egressKey))
					continue
				}
				cd := m.egressGate.Record412(tt.egressKey)
				m.emitFastLog(task.ID, "warn", fmt.Sprintf("查票触发 HTTP 412，出口[%s]静默熔断 %ds。", tt.egressKey, int(cd.Seconds())))
				if !waitCtx(ctx, cd) {
					return
				}
				continue
			}
			if status == http.StatusTooManyRequests {
				// 查票 getV2 偶发 429 属瞬时限流，保持正常轮询节拍不额外退避。
				if !waitCtx(ctx, jitterDuration(interval, 200*time.Millisecond)) {
					return
				}
				continue
			}
			m.emitFastLog(task.ID, "warn", "余票检测异常："+err.Error())
			if !waitCtx(ctx, jitterDuration(interval, 200*time.Millisecond)) {
				return
			}
			continue
		}
		m.egressGate.Clear412(tt.egressKey)

		if len(available) == 0 {
			m.emitFastLog(task.ID, "info", fmt.Sprintf("已检测 %d 个目标票种，暂无余票。", checked))
			if !waitCtx(ctx, jitterDuration(interval, 200*time.Millisecond)) {
				return
			}
			continue
		}

		opt := available[0]
		task.ScreenID = opt.ScreenID
		task.SKUID = opt.SKUID
		task.SessionName = opt.ScreenName
		task.TicketLevel = opt.TicketLevel
		task.TicketDisplay = opt.Display
		task.TicketPrice = opt.Price
		task.LinkID = opt.LinkID
		task.IsHotProject = opt.IsHotProject
		task.PayMoney = opt.Price * int64(max(task.Quantity, 1))
		m.emitFastLog(task.ID, "info", fmt.Sprintf("检测到回流票：%s，立即下单！", opt.Display))

		orderDone, fatal := m.runUnifiedOrderLoop(ctx, task, cookie, uid, tt, offset, time.Time{}, false, deadlineExceeded, restockMaxShotsPerHit, &softBlockStreak)
		if orderDone || fatal {
			return
		}
		if !waitCtx(ctx, jitterDuration(interval, 200*time.Millisecond)) {
			return
		}
	}
}

// runUnifiedOrderLoop is the SINGLE strict single-flight (maxInFlight=1)
// Prepare -> CreateV2 state machine shared by rush, restock, and hybrid modes.
func (m *Manager) runUnifiedOrderLoop(
	ctx context.Context,
	task *model.Task,
	cookie, uid string,
	tt *taskTransport,
	offset time.Duration,
	saleStart time.Time,
	isOpening bool,
	deadlineExceeded func() bool,
	maxShots int,
	softStreakPtr *int,
) (orderDone bool, fatal bool) {
	flowStart := time.Now()
	totalShots := 0
	var localStreak int
	if softStreakPtr == nil {
		softStreakPtr = &localStreak
	}
	stockMisses := 0
	round := 0

	for {
		if ctx.Err() != nil {
			return false, true
		}
		if deadlineExceeded != nil && deadlineExceeded() {
			return false, false
		}
		if maxShots > 0 && totalShots >= maxShots {
			return false, false
		}
		if cd := m.egressGate.CooldownRemaining(tt.egressKey); cd > 0 {
			m.emitFastLog(task.ID, "warn", fmt.Sprintf("出口[%s]处于 412 熔断中，剩余 %ds。", tt.egressKey, int((cd+time.Second-1)/time.Second)))
			if !waitCtx(ctx, min(cd, 5*time.Second)) {
				return false, true
			}
			continue
		}

		// Acquire per-UID serial mutex for Prepare -> CreateV2 (released before any wait/sleep).
		releaseUID, ok := m.uidGate.Acquire(ctx, uid, uidMinSpacing)
		if !ok {
			return false, true
		}
		client := tt.client.WithTimeOffset(offset)
		inBurst := isOpening && time.Since(flowStart) < openingBurstWindow
		round++

		prepStart := time.Now()
		triggerMs := int64(0)
		if !saleStart.IsZero() {
			triggerMs = time.Now().Add(offset).Sub(saleStart).Milliseconds()
		}
		pTimeout := prepareTimeoutRestock
		if inBurst {
			pTimeout = prepareTimeoutOpening
		}
		pCtx, pCancel := context.WithTimeout(ctx, pTimeout)
		prepared, err := client.PrepareOrder(pCtx, *task, cookie)
		pCancel()
		prepDur := time.Since(prepStart)

		if err != nil {
			releaseUID()
			if biliticket.HTTPStatusCode(err) == http.StatusPreconditionFailed {
				if tt.switchNextNode() {
					m.emitFastLog(task.ID, "warn", fmt.Sprintf("Prepare 触发 412，切换代理节点：%s。", tt.egressKey))
					continue
				}
				cd := m.egressGate.Record412(tt.egressKey)
				m.emitFastLog(task.ID, "warn", fmt.Sprintf("Prepare 触发 HTTP 412，出口[%s]静默熔断 %ds。", tt.egressKey, int(cd.Seconds())))
				if !waitCtx(ctx, cd) {
					return false, true
				}
				if !isOpening {
					return false, false
				}
				continue
			}
			if isPrepareNotOpen(err) {
				m.emitFastLog(task.ID, "info", fmt.Sprintf("Prepare 提示未开售（50ms 后补枪）：%s", err.Error()))
				if !waitCtx(ctx, notOpenRetryWait) {
					return false, true
				}
				continue
			}
			m.emitFastLog(task.ID, "warn", fmt.Sprintf("Prepare 失败：%s", err.Error()))
			if !isOpening {
				return false, false
			}
			if !waitCtx(ctx, jitterDuration(80*time.Millisecond, 50*time.Millisecond)) {
				return false, true
			}
			continue
		}
		m.egressGate.Clear412(tt.egressKey)

		// Strict single-flight CreateV2 loop per prepared token.
		var nextWait time.Duration
		shouldStopRound := false
		for attempt := 1; attempt <= maxCreatePerPrepare; attempt++ {
			if ctx.Err() != nil {
				releaseUID()
				return false, true
			}
			if deadlineExceeded != nil && deadlineExceeded() {
				releaseUID()
				return false, false
			}
			if maxShots > 0 && totalShots >= maxShots {
				releaseUID()
				return false, false
			}

			cStart := time.Now()
			cCtx, cCancel := context.WithTimeout(ctx, createTimeout)
			var (
				res  biliticket.OrderCreateResult
				cErr error
			)
			if attempt == 1 {
				res, cErr = client.CreateOrder(cCtx, *task, cookie, prepared)
			} else {
				res, cErr = client.CreateOrderFresh(cCtx, *task, cookie, prepared)
			}
			cCancel()
			cDur := time.Since(cStart)
			totalShots++

			if cErr == nil && res.Code != 100079 && res.OrderID != "" {
				releaseUID()
				m.egressGate.Clear412(tt.egressKey)
				msg := fmt.Sprintf("锁单成功（订单号 %s | 轮次=%d 累计=%d枪 | 起售触发 %+dms | prepare %dms | createV2 %dms），正在拉取支付参数。",
					res.OrderID, round, totalShots, triggerMs, prepDur.Milliseconds(), cDur.Milliseconds())
				upd := model.TaskRuntimeUpdate{
					Status:        "running",
					LastMessage:   msg,
					OrderID:       res.OrderID,
					LastCheckedAt: time.Now().Format(time.RFC3339),
				}
				if updated, logEntry, sErr := m.store.SetTaskRuntime(context.Background(), task.ID, upd, "info"); sErr == nil {
					m.enrichTaskRuntimeView(&updated)
					m.hub.Publish("task.updated", updated)
					if logEntry.ID > 0 {
						m.hub.Publish("log.created", logEntry)
					}
				}
				if task.StopSiblingsOnSuccess {
					m.pauseSiblingTasks(task.AccountID, task.ID)
				}
				payParam, ok := m.waitForPayParam(ctx, task.ID, res.OrderID, cookie, time.Duration(max(task.PollIntervalMillis, 200))*time.Millisecond, deadlineExceeded, tt)
				if !ok {
					return false, true
				}
				m.completeOrderSuccess(task.ID, res.OrderID, payParam, time.Now().Format(time.RFC3339))
				return true, false
			}

			dec := classifyOrderError(res, cErr, inBurst, *softStreakPtr+1)
			if dec.reachedHTTP200 && dec.action != actionSoftBlock {
				*softStreakPtr = 0
				m.egressGate.Clear412(tt.egressKey)
			}

			switch dec.action {
			case actionDuplicateStop:
				releaseUID()
				m.recordMilestone(task.ID, "duplicate_order", fmt.Sprintf("%s（%d），已停止，请立即到 B 站会员购【待付款】或订单中心核对。", dec.reason, res.Code), "warn")
				if task.StopSiblingsOnSuccess {
					m.pauseSiblingTasks(task.AccountID, task.ID)
				}
				return false, true

			case actionTicketUnavailable:
				releaseUID()
				if isOpening {
					m.recordMilestone(task.ID, "failed", fmt.Sprintf("目标票种不可售/已下架（%d），已停止。", res.Code), "warn")
					return false, true
				}
				m.emitFastLog(task.ID, "warn", fmt.Sprintf("回流命中票种不可售/已下架（%d），跳过并继续检测。", res.Code))
				return false, false

			case actionUpdatePayMoney:
				task.PayMoney = dec.updateMoney
				_ = m.store.SetTaskPayMoney(context.Background(), task.ID, dec.updateMoney)
				m.emitFastLog(task.ID, "info", fmt.Sprintf("createV2 金额已更新为 %d 分，立即重试。", dec.updateMoney))
				shouldStopRound = true

			case actionHardStop:
				releaseUID()
				m.recordMilestone(task.ID, "failed", dec.reason+"："+cErr.Error(), "error")
				return false, true

			case actionRisk412:
				releaseUID()
				if tt.switchNextNode() {
					m.emitFastLog(task.ID, "warn", fmt.Sprintf("createV2 触发 412，切换代理节点：%s。", tt.egressKey))
					shouldStopRound = true
					break
				}
				cd := m.egressGate.Record412(tt.egressKey)
				m.emitFastLog(task.ID, "warn", fmt.Sprintf("createV2 触发 412，出口[%s]静默熔断 %ds。", tt.egressKey, int(cd.Seconds())))
				if !waitCtx(ctx, cd) {
					return false, true
				}
				if !isOpening {
					return false, false
				}
				shouldStopRound = true

			case actionSoftBlock:
				*softStreakPtr++
				if *softStreakPtr%3 == 0 {
					client.ResetCTokenSession(task.AccountID, task.ProjectID)
				}
				m.emitFastLog(task.ID, "warn", fmt.Sprintf("createV2 软风控/拥堵（%d，第 %d 次），%dms 后重试。", res.Code, *softStreakPtr, dec.wait.Milliseconds()))
				nextWait = dec.wait
				shouldStopRound = true

			case actionNotOpenFastRetry:
				m.emitFastLog(task.ID, "info", fmt.Sprintf("开售边界未开放（%d），50ms 极速补枪。", res.Code))
				if attempt < maxCreatePerPrepare && !waitCtx(ctx, dec.wait) {
					releaseUID()
					return false, true
				}

			case actionStockMiss:
				stockMisses++
				m.emitFastLog(task.ID, "info", fmt.Sprintf("库存不足（%d，第 %d 次）。", res.Code, stockMisses))
				if !isOpening {
					releaseUID()
					return false, false
				}
				nextWait = dec.wait
				shouldStopRound = true

			case actionRateLimit:
				m.emitFastLog(task.ID, "warn", fmt.Sprintf("createV2 限流 429，等待 %dms。", dec.wait.Milliseconds()))
				nextWait = dec.wait
				shouldStopRound = true

			case actionRePrepare:
				m.emitFastLog(task.ID, "warn", fmt.Sprintf("createV2 需要重新准备：%s", errMsg(cErr)))
				nextWait = dec.wait
				shouldStopRound = true

			default:
				m.emitFastLog(task.ID, "warn", fmt.Sprintf("createV2 重试：%s", errMsg(cErr)))
				if attempt < maxCreatePerPrepare && !waitCtx(ctx, dec.wait) {
					releaseUID()
					return false, true
				}
			}

			if shouldStopRound {
				break
			}
		}

		releaseUID()
		if nextWait > 0 && !waitCtx(ctx, nextWait) {
			return false, true
		}
	}
}

// waitForPayParam and completeOrderSuccess preserve biligo's exact GetPayParam /
// 0-yuan [100040] / payment completion behavior without altering its logic.
func (m *Manager) waitForPayParam(ctx context.Context, taskID int64, orderID string, cookie string, interval time.Duration, deadlineExceeded func() bool, tt *taskTransport) (biliticket.PayParamResult, bool) {
	for {
		if ctx.Err() != nil {
			return biliticket.PayParamResult{}, false
		}
		if deadlineExceeded != nil && deadlineExceeded() {
			m.recordMilestone(taskID, "failed", "已超过任务结束时间，停止获取支付参数。", "warn")
			return biliticket.PayParamResult{}, false
		}
		payParam, err := tt.client.GetPayParam(ctx, orderID, cookie)
		if err == nil {
			return payParam, true
		}
		if proxynet.IsRequestError(err) && tt.switchNextNode() {
			continue
		}
		m.emitFastLog(taskID, "warn", "订单创建成功，但获取支付二维码失败："+err.Error()+"，继续重试。")
		if !waitCtx(ctx, max(interval, 500*time.Millisecond)) {
			return biliticket.PayParamResult{}, false
		}
	}
}

func (m *Manager) completeOrderSuccess(taskID int64, orderID string, payParam biliticket.PayParamResult, checkedAt string) (model.Task, bool) {
	task, logEntry, err := m.store.SetTaskRuntime(context.Background(), taskID, model.TaskRuntimeUpdate{
		Status:                "waiting_payment",
		LastMessage:           "订单创建成功，请尽快完成支付。",
		OrderID:               orderID,
		PaymentURL:            payParam.CodeURL,
		PaymentQRImageDataURL: payParam.QRImageDataURL,
		LastCheckedAt:         checkedAt,
	}, "info")
	if err != nil {
		return model.Task{}, false
	}
	m.enrichTaskRuntimeView(&task)
	m.hub.Publish("task.updated", task)
	if logEntry.ID > 0 {
		m.hub.Publish("log.created", logEntry)
	}
	if m.notifier != nil {
		go m.notifier.SendTaskSuccess(context.Background(), task)
	}
	return task, true
}

func waitCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func errMsg(err error) string {
	if err == nil {
		return "未知错误"
	}
	return err.Error()
}
