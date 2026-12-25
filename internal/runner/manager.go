package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fdcs99/biligo/internal/biliauth"
	"github.com/fdcs99/biligo/internal/biliticket"
	"github.com/fdcs99/biligo/internal/events"
	"github.com/fdcs99/biligo/internal/model"
	"github.com/fdcs99/biligo/internal/notify"
	proxynet "github.com/fdcs99/biligo/internal/proxy"
	"github.com/fdcs99/biligo/internal/store"
	"github.com/fdcs99/biligo/internal/tickettime"
	"github.com/fdcs99/biligo/internal/timesync"
)

type TimeSynchronizer interface {
	Sync(ctx context.Context) (timesync.Result, error)
}

type PreciseTimeSynchronizer interface {
	SyncPrecise(ctx context.Context) (timesync.Result, error)
}

type Manager struct {
	store      *store.Store
	ticket     *biliticket.Client
	timeSync   TimeSynchronizer
	hub        *events.Hub
	notifier   *notify.Service
	restockBus *restockPollBus

	portClockMu sync.Mutex
	portClock   timesync.Result

	mu      sync.Mutex
	running map[int64]context.CancelFunc
	wg      sync.WaitGroup
}

type PortTimeSyncStatus struct {
	Synced              bool   `json:"synced"`
	Source              string `json:"source"`
	OffsetMillis        int64  `json:"offsetMillis"`
	MinRTTMillis        int64  `json:"minRttMillis"`
	AverageRTTMillis    int64  `json:"averageRttMillis"`
	AveragedSampleCount int    `json:"averagedSampleCount"`
	TotalSampleCount    int    `json:"totalSampleCount"`
	SyncedAt            string `json:"syncedAt"`
}

const (
	saleStartWaitTick                   = time.Millisecond * 50   // 远期等待轮询步长
	saleStartPreciseWaitThreshold       = 250 * time.Millisecond  // 最后 250ms 切换单次精准定时器
	saleStartQuietLogThreshold          = 1500 * time.Millisecond // 最后 1.5s 停止写倒计时日志，避免 SQLite 抢占
	saleStartSafetyBufferMin            = 15 * time.Millisecond   // 校准时钟开售放闸随机安全垫下限（防抢跑 + 多端错峰）
	saleStartSafetyBufferMax            = 35 * time.Millisecond   // 校准时钟开售放闸随机安全垫上限
	openingNotOpenRetryWait             = 50 * time.Millisecond   // 开售时刻边界未放闸（100041/80110765）极速补枪间隔
	orderPacingJitterFloor              = 50 * time.Millisecond   // 下单排枪/重试随机抖动硬下限（防抖动跌破 50ms）
	openingRetryAfterMaxWait            = 5 * time.Second         // 首发窗口遵循服务端 Retry-After 的安全封顶
	restockRetryAfterMaxWait            = 10 * time.Second        // 回流/常规阶段遵循服务端 Retry-After 的安全封顶
	saleStartWaitReportInterval         = time.Second
	hotProjectCheckBefore               = 5 * time.Minute
	hotProjectCheckAttempts             = 10
	hotProjectCheckRetryInterval        = 100 * time.Millisecond
	saleStartWarmupBefore               = 30 * time.Second
	saleStartWarmupRequestCount         = 2
	saleStartResyncBefore               = 15 * time.Second // 开售前 15 秒二次精准校时
	saleStartResyncMinAge               = 10 * time.Second // 距上次校时超过 10 秒才复校
	portClockReuseMaxAge                = 8 * time.Second  // 同端口多任务 8 秒内共享一次精准校时结果
	saleStartKeepAliveBefore            = 5 * time.Second  // 开售前 5 秒发 1 次轻量保活 HEAD
	saleStartKeepAliveMinWarmupGap      = 10 * time.Second // 距预热超过 10 秒才补发保活
	defaultProxyAPIPullBefore           = 5 * time.Minute
	proxyAPIPullMaxAttempts             = 3
	createOrderAttemptsPerPrepare       = 4
	restockCheckTimeout                 = 1600 * time.Millisecond
	restockKeepAliveInterval            = 45 * time.Second
	restockKeepAliveTimeout             = 2 * time.Second
	restockTimeSyncInterval             = 30 * time.Minute
	restockHeartbeatLogInterval         = time.Minute
	restockCreatePacing                 = 180 * time.Millisecond  // 回流克制点射节拍，避免瞬时触发 429
	restockCreateMaxInFlight            = 1                       // 回流单枪有序提交，防止多路并发打爆限流
	restockPrepareTimeout               = 1500 * time.Millisecond // 回流 prepare 独立超时（兼容代理与拥堵，避免400ms误杀）
	restock429SwitchWait                = 150 * time.Millisecond  // 回流切域名后的短换气，避免1秒内连撞十几次429
	restock429CooldownWait              = 350 * time.Millisecond  // 回流全域名触发 429 时的退避恢复等待
	restockSoftBlockRetryWait           = 600 * time.Millisecond  // 回流触发 900001 后的首档换气退避
	restock412BackoffWait               = 15 * time.Second        // 回流单IP 412 时的保护性退避
	restockInventoryMissLimit           = 2
	restockHotWaveDuration              = 30 * time.Second
	restockHotWaveMinInterval           = 65 * time.Millisecond
	restockBlockedTicketMaxCooldown     = 150 * time.Millisecond
	openingHighDensityWindow            = 25 * time.Second        // 开售前 25 秒持续高密度压制窗口
	openingPhaseADuration               = 8 * time.Second         // 0~8 秒核心破冰期（最高有效密度）
	openingPhaseAPrepareTimeout         = 1200 * time.Millisecond // 前 8 秒 prepare 超时熔断（放宽至 1.2s 防止首秒抖动误杀）
	openingPhaseACreateTimeout          = 1800 * time.Millisecond // 前 8 秒 createV2 单枪超时，兼顾建单事务耗时与防卡死
	preparedTokenMaxReuseAge            = 2500 * time.Millisecond // 同一域名遇 429 复用 prepare token 的最大存活时间
	preparedTokenMaxReuseBatches        = 1                       // 同一 prepare token 最多打 1 轮，避免拿着脏 ptoken 跨轮连撞
	superModeRateLimitSwitchThreshold   = 1                       // SuperMode 开启时遇 429 切换已预热域名
	superMode412CooldownDuration        = 90 * time.Second        // 单域名触发 412 后的冷却隔离时间
	allDomains429CooldownWait           = 320 * time.Millisecond  // 全域名均触发 429 时的换气退避，防止累计 429 撞破 412 红线
	openingSoftBlockRetryWait           = 240 * time.Millisecond  // 开售前 25s 遇 900001 快速抖动重试（150~350ms 区间，不拉爆退避）
	openingSoftBlockRetryFloor          = 150 * time.Millisecond  // 开售期 900001 重试下限
	softBlockRetryWaitStep1             = 600 * time.Millisecond  // 回流/常规 900001/900002/221 软风控第 1 档退避
	softBlockRetryWaitStep2             = 1200 * time.Millisecond // 连续第 2 次软风控退避
	softBlockRetryWaitStep3             = 2000 * time.Millisecond // 连续 3 次及以上软风控退避封顶
	softBlockCTokenResetStride          = 3                       // 连续 3 次软风控才重置 cToken，避免高频伪造刷新指纹
	hybridSoldOutEarlyExitMinElapsed    = 12 * time.Second        // 混合模式开售满 12 秒后才允许售罄早退
	hybridSoldOutEarlyExitStreak        = 3                       // 连续确认 3 次库存不足即提前转入回流
	hybridNoProxy412EarlyExitStreak     = 2                       // 无代理且无可切健康域名时连续 412 提前熔断保护 IP
	burstGCGuardMaxDuration             = 28 * time.Second        // 冲刺期禁 GC 兜底恢复时间
	burstGCMemoryLimitBytes             = 512 << 20               // 禁 GC 期间 512MB 内存硬上限兜底
	openingBurstCreateAttempts          = 4                       // 第 1 轮首发波：4 枪单飞响应驱动排枪
	openingRound1Pacing                 = 120 * time.Millisecond  // 第 1 轮排枪节拍
	openingRound1MaxInFlight            = 1                       // 第 1 轮严格单飞（防同 token 并发自撞 900001）
	openingPhaseAPacing                 = 140 * time.Millisecond  // 0~8s 破冰期排枪节拍
	openingPhaseAMaxInFlight            = 1                       // 0~8s 严格单飞
	openingPhaseARoundWait              = 120 * time.Millisecond  // 0~8s 跨轮 re-prepare 间隔
	openingPhaseBPacing                 = 180 * time.Millisecond  // 8~25s 持续高压期排枪节拍
	openingPhaseBMaxInFlight            = 1                       // 8~25s 严格单飞
	openingPhaseBRoundWait              = 180 * time.Millisecond  // 8~25s 跨轮 re-prepare 间隔
	openingBurstPrepareRetryWait        = 60 * time.Millisecond   // 前 10 秒 prepare 瞬时拥堵极短重试间隔
	openingBurstCreateRetryWait         = 50 * time.Millisecond   // 常规非 429 瞬时失败的微间隔
	openingBurstCreate429RetryWait      = 90 * time.Millisecond   // 10s 后遇 429 的单线程短退避
	openingBurstRoundRetryWait          = 80 * time.Millisecond   // 首发窗口跨轮 re-prepare 的极短间隔
	concurrentDuplicateGracePeriod      = 350 * time.Millisecond  // 并发代理遇 100079 等待已成功兄弟节点的宽限期
	restockCreateAttemptsAfterDetection = 6
)

var pullKuaidailiDPS = proxynet.PullKuaidailiDPS
var pullQingguo = proxynet.PullQingguo
var noProxyCreate412RetryWait = 3 * time.Second
var superModeBaseURLs = []string{
	"https://show.bilibili.com",
	"https://www.bilibili.cn",
}
var superModeBaseKeys = []string{
	model.SuperModeBaseShow,
	model.SuperModeBaseBilibiliCN,
	model.SuperModeBaseBiligo,
}

func NewManager(store *store.Store, ticket *biliticket.Client, hub *events.Hub) *Manager {
	return NewManagerWithTimeSync(store, ticket, hub, timesync.NewClient(nil))
}

func NewManagerWithTimeSync(store *store.Store, ticket *biliticket.Client, hub *events.Hub, timeSync TimeSynchronizer) *Manager {
	if timeSync == nil {
		timeSync = timesync.NewClient(nil)
	}
	return &Manager{
		store:      store,
		ticket:     ticket,
		timeSync:   timeSync,
		hub:        hub,
		notifier:   notify.NewService(store, nil, hub),
		restockBus: newRestockPollBus(),
		running:    map[int64]context.CancelFunc{},
	}
}

func (m *Manager) SetNotifier(notifier *notify.Service) {
	m.notifier = notifier
}

func (m *Manager) Dispatch(ctx context.Context, taskID int64) (model.Task, error) {
	task, err := m.store.GetTask(ctx, taskID)
	if err != nil {
		return model.Task{}, err
	}
	if err := validateTask(task); err != nil {
		task, log, setErr := m.store.SetTaskRuntime(ctx, taskID, model.TaskRuntimeUpdate{
			Status:      "failed",
			LastMessage: err.Error(),
		}, "error")
		if setErr == nil {
			m.publishTaskAndLog(task, log)
		}
		return model.Task{}, err
	}
	_, cookie, err := m.store.GetAccountCookie(ctx, task.AccountID)
	if err != nil {
		return model.Task{}, err
	}
	if strings.TrimSpace(cookie) == "" {
		return model.Task{}, errors.New("账号未保存 Cookie")
	}

	taskMode := model.NormalizeTaskMode(task.TaskMode)
	if taskMode == model.TaskModeRush || taskMode == model.TaskModeHybrid {
		task, err = m.syncTaskTime(ctx, task)
		if err != nil {
			return model.Task{}, err
		}
	}

	m.mu.Lock()
	if _, ok := m.running[taskID]; ok {
		m.mu.Unlock()
		return task, nil
	}
	runCtx, cancel := context.WithCancel(context.Background())
	m.running[taskID] = cancel
	m.mu.Unlock()

	status := "waiting_start"
	message := "任务已下发，等待票档起售时间。"
	if taskMode == model.TaskModeRestock {
		status = "running"
		message = "回流捡漏任务已下发，开始检测票档状态。"
	} else if taskMode == model.TaskModeHybrid {
		message = "抢票+回流捡漏任务已下发，等待票档起售时间。"
	}
	task, log, err := m.store.SetTaskRuntime(ctx, taskID, model.TaskRuntimeUpdate{
		Status:      status,
		LastMessage: message,
	}, "info")
	if err != nil {
		m.remove(taskID)
		cancel()
		return model.Task{}, err
	}
	m.publishTaskAndLog(task, log)

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.run(runCtx, taskID, cookie)
	}()
	return task, nil
}

func (m *Manager) Pause(ctx context.Context, taskID int64) (model.Task, error) {
	m.mu.Lock()
	cancel := m.running[taskID]
	if cancel != nil {
		cancel()
		delete(m.running, taskID)
	}
	m.mu.Unlock()

	task, log, err := m.store.SetTaskRuntime(ctx, taskID, model.TaskRuntimeUpdate{
		Status:      "paused",
		LastMessage: "任务已停止。",
	}, "warn")
	if err != nil {
		return model.Task{}, err
	}
	m.publishTaskAndLog(task, log)
	return task, nil
}

func (m *Manager) Cancel(taskID int64) {
	m.mu.Lock()
	cancel := m.running[taskID]
	if cancel != nil {
		cancel()
		delete(m.running, taskID)
	}
	m.mu.Unlock()
}

func (m *Manager) StopAll(ctx context.Context) error {
	m.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(m.running))
	for taskID, cancel := range m.running {
		if cancel != nil {
			cancels = append(cancels, cancel)
		}
		delete(m.running, taskID)
	}
	m.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}

	tasks, logs, err := m.store.PauseActiveTasks(ctx, "服务停止，任务已自动停止。")
	if err != nil {
		return err
	}
	for index := range tasks {
		m.publishTask(tasks[index])
		if index < len(logs) {
			m.publishLog(logs[index])
		}
	}

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) run(ctx context.Context, taskID int64, cookie string) {
	defer m.remove(taskID)

	task, err := m.store.GetTask(context.Background(), taskID)
	if err != nil {
		return
	}
	switch model.NormalizeTaskMode(task.TaskMode) {
	case model.TaskModeRestock:
		m.runRestock(ctx, taskID, cookie, task)
		return
	case model.TaskModeHybrid:
		m.runHybrid(ctx, taskID, cookie, task)
		return
	}
	m.runRush(ctx, taskID, cookie, task)
}

func (m *Manager) runRush(ctx context.Context, taskID int64, cookie string, task model.Task) {
	saleStart, err := parseTaskTime(task.SaleStart)
	if err != nil {
		m.setRuntime(taskID, "failed", "无法解析票档起售时间："+err.Error(), "error")
		return
	}
	proxyRuntime, err := m.newTaskProxyRuntime(ctx, taskID, task)
	if err != nil {
		m.setRuntime(taskID, "failed", "代理组初始化失败："+err.Error(), "error")
		return
	}
	superRuntime := newSuperModeRuntime(task)
	timeOffset := time.Duration(task.TimeOffsetMillis) * time.Millisecond
	endAt := saleStart.Add(10 * time.Minute)
	if defaultEndAt := nowWithOffset(timeOffset).Add(10 * time.Minute); defaultEndAt.After(endAt) {
		endAt = defaultEndAt
	}
	if parsedEnd, err := parseTaskTime(task.EndAt); err == nil && !parsedEnd.IsZero() {
		endAt = parsedEnd
	}

	launchAt := saleStartLaunchTarget(task, saleStart, timeOffset)
	var ok bool
	timeOffset, task, cookie, ok = m.waitUntilSaleStartPrepared(ctx, taskID, task, cookie, launchAt, timeOffset, proxyRuntime, superRuntime, func(checkCtx context.Context, current model.Task) (model.Task, bool) {
		return m.refreshHotProjectBeforeSaleStart(checkCtx, taskID, current, cookie)
	}, !isConcurrentProxyTask(task))
	if !ok {
		return
	}
	if proxyRuntime != nil {
		if err := proxyRuntime.ensureReady(ctx); err != nil {
			m.setRuntime(taskID, "failed", "代理组无可用节点："+err.Error(), "error")
			return
		}
	}

	m.appendTaskLogAsync(taskID, "info", "已到起售时间，开始准备订单。")
	interval := taskPollInterval(task.PollIntervalMillis)

	deadlineExceeded := func() bool {
		return nowWithOffset(timeOffset).After(endAt)
	}
	flowCfg := rushFlowConfig{
		saleStart:           saleStart,
		timeOffset:          timeOffset,
		initialTask:         task,
		openingBurstEnabled: true,
	}
	if isConcurrentProxyTask(task) {
		m.runConcurrentOrderFlow(ctx, taskID, cookie, interval, deadlineExceeded, nil, "failed", "已超过任务结束时间，停止检测。", "warn", "已超过任务结束时间，停止获取支付参数。", proxyRuntime, superRuntime, flowCfg)
		return
	}
	m.runOrderFlow(ctx, taskID, cookie, interval, deadlineExceeded, proxyRuntime, superRuntime, flowCfg)
}

func (m *Manager) runHybrid(ctx context.Context, taskID int64, cookie string, task model.Task) {
	saleStart, err := parseTaskTime(task.SaleStart)
	if err != nil {
		m.setRuntime(taskID, "failed", "无法解析票档起售时间："+err.Error(), "error")
		return
	}
	proxyRuntime, err := m.newTaskProxyRuntime(ctx, taskID, task)
	if err != nil {
		m.setRuntime(taskID, "failed", "代理组初始化失败："+err.Error(), "error")
		return
	}
	superRuntime := newSuperModeRuntime(task)
	rushDuration := time.Duration(task.RushDurationSeconds) * time.Second
	if rushDuration <= 0 {
		rushDuration = time.Duration(model.DefaultRushDurationSeconds) * time.Second
	}
	timeOffset := time.Duration(task.TimeOffsetMillis) * time.Millisecond

	// If dispatched after the initial rush window has already elapsed, skip
	// blind rushing and go straight into lightweight restock monitoring.
	if nowWithOffset(timeOffset).After(saleStart.Add(rushDuration)) {
		m.appendTaskLogAsync(taskID, "info", "当前已超过首发盲冲窗口，跳过盲冲直接进入回流捡漏。")
		m.runRestock(ctx, taskID, cookie, task)
		return
	}

	launchAt := saleStartLaunchTarget(task, saleStart, timeOffset)
	var ok bool
	timeOffset, task, cookie, ok = m.waitUntilSaleStartPrepared(ctx, taskID, task, cookie, launchAt, timeOffset, proxyRuntime, superRuntime, func(checkCtx context.Context, current model.Task) (model.Task, bool) {
		return m.refreshHotProjectBeforeSaleStart(checkCtx, taskID, current, cookie)
	}, !isConcurrentProxyTask(task))
	if !ok {
		return
	}
	if proxyRuntime != nil {
		if err := proxyRuntime.ensureReady(ctx); err != nil {
			m.setRuntime(taskID, "failed", "代理组无可用节点："+err.Error(), "error")
			return
		}
	}

	m.appendTaskLogAsync(taskID, "info", fmt.Sprintf("已到起售时间，开始抢票；%d 秒后切换回流捡漏。", int(rushDuration.Seconds())))
	interval := taskPollInterval(task.RushPollIntervalMillis)

	switchMessage := "抢票窗口结束，切换回流捡漏。"
	var rushStartedAt time.Time
	var rushStartOnce sync.Once
	markRushStarted := func() {
		rushStartOnce.Do(func() {
			rushStartedAt = nowWithOffset(timeOffset)
		})
	}
	deadlineExceeded := func() bool {
		if rushStartedAt.IsZero() {
			return false
		}
		return !nowWithOffset(timeOffset).Before(rushStartedAt.Add(rushDuration))
	}
	flowCfg := rushFlowConfig{
		saleStart:               saleStart,
		timeOffset:              timeOffset,
		initialTask:             task,
		openingBurstEnabled:     true,
		allowEarlyExitToRestock: true,
	}
	var finished bool
	if isConcurrentProxyTask(task) {
		finished = m.runConcurrentOrderFlow(ctx, taskID, cookie, interval, deadlineExceeded, markRushStarted, "running", switchMessage, "info", switchMessage, proxyRuntime, superRuntime, flowCfg)
	} else {
		finished = m.runOrderFlowWithDeadline(ctx, taskID, cookie, interval, deadlineExceeded, markRushStarted, "running", switchMessage, "info", switchMessage, proxyRuntime, superRuntime, flowCfg)
	}
	if finished {
		return
	}
	if ctx.Err() != nil {
		return
	}
	latestTask, err := m.store.GetTask(context.Background(), taskID)
	if err != nil {
		return
	}
	if latestTask.Status == "running" && latestTask.LastMessage == switchMessage {
		m.runRestock(ctx, taskID, cookie, latestTask)
	}
}

func (m *Manager) runRestock(ctx context.Context, taskID int64, cookie string, task model.Task) {
	interval := restockPollInterval(task)
	superRuntime := newSuperModeRuntime(task)
	timeOffset := time.Duration(task.TimeOffsetMillis) * time.Millisecond
	lastTimeSync := time.Now()
	recentlySynced := false
	if task.TimeSyncedAt != "" {
		if syncedAt, parseErr := time.Parse(time.RFC3339, task.TimeSyncedAt); parseErr == nil && time.Since(syncedAt) < 5*time.Minute {
			lastTimeSync = syncedAt
			recentlySynced = true
		}
	}
	if model.NormalizeTimeSyncStrategy(task.TimeSyncStrategy) != model.TimeSyncStrategyLocal && !recentlySynced {
		syncCtx, cancelSync := context.WithTimeout(ctx, 5*time.Second)
		if result, syncErr := m.performTimeSync(syncCtx); syncErr == nil {
			timeOffset = time.Duration(result.OffsetMillis) * time.Millisecond
			lastTimeSync = time.Now()
			message := fmt.Sprintf("回流启动校时完成：哔哩哔哩时间 offset=%+dms，最低RTT=%dms，最低%d次平均RTT=%dms。", result.OffsetMillis, result.MinRTTMillis, result.AveragedSampleCount, result.AverageRTTMillis)
			if updated, log, saveErr := m.store.SetTaskTimeSync(context.Background(), task.ID, model.NormalizeTimeSyncStrategy(task.TimeSyncStrategy), result.OffsetMillis, result.SyncedAt.Format(time.RFC3339), message); saveErr == nil {
				task = updated
				m.publishTaskAndLog(updated, log)
			}
		} else {
			m.appendTaskLogAsync(taskID, "warn", "回流启动校时失败，将沿用已有时间偏移："+syncErr.Error())
		}
		cancelSync()
	}
	proxyRuntime, proxyErr := m.newTaskProxyRuntime(ctx, taskID, task)
	if proxyErr != nil {
		m.appendTaskLogAsync(taskID, "warn", "回流下单代理初始化失败，将使用直连："+proxyErr.Error())
		proxyRuntime = nil
	} else if proxyRuntime != nil {
		proxyCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		if err := proxyRuntime.ensureReady(proxyCtx); err != nil {
			m.appendTaskLogAsync(taskID, "warn", "回流下单代理预热失败，将使用直连："+err.Error())
			proxyRuntime = nil
		}
		cancel()
	}

	if m.shouldEnrichTaskCookie(cookie) {
		enrichCtx, cancelEnrich := context.WithTimeout(ctx, 2500*time.Millisecond)
		cookie = m.maybeEnrichTaskCookie(enrichCtx, taskID, task.AccountID, cookie, proxyRuntime)
		cancelEnrich()
	}

	saleStartTime, _ := parseTaskTime(task.SaleStart)
	keepAliveCtx, stopKeepAlive := context.WithCancel(ctx)
	defer stopKeepAlive()
	go m.runRestockKeepAlive(keepAliveCtx, taskID, proxyRuntime, superRuntime, saleStartTime, timeOffset)

	lastHeartbeatLog := time.Time{}
	lastHeartbeatMessage := ""
	blockedRestockUntil := make(map[string]time.Time)
	hotWaveUntil := time.Time{}
	restockSoftBlockStreak := 0
	cachedTask := task
	cachedVersion := m.store.TaskConfigVersion()

	var deadlineExceeded func() bool
	if model.NormalizeDurationMode(task.DurationMode) == model.DurationModeLimited {
		endAt, err := parseTaskTime(task.EndAt)
		if err != nil {
			m.setRuntime(taskID, "failed", "回流捡漏有限模式需要设置合法截止时间："+err.Error(), "error")
			return
		}
		deadlineExceeded = func() bool {
			return time.Now().After(endAt)
		}
	}

	for {
		if ctx.Err() != nil {
			return
		}
		if deadlineExceeded != nil && deadlineExceeded() {
			m.setRuntime(taskID, "failed", "已超过任务结束时间，停止检测。", "warn")
			return
		}

		latestTask := cachedTask
		if currentVersion := m.store.TaskConfigVersion(); currentVersion != cachedVersion || latestTask.ID == 0 {
			var err error
			latestTask, err = m.store.GetTask(context.Background(), taskID)
			if err != nil {
				return
			}
			cachedTask = latestTask
			cachedVersion = currentVersion
			interval = restockPollInterval(latestTask)
			saleStartTime, _ = parseTaskTime(latestTask.SaleStart)
		}
		if model.NormalizeTimeSyncStrategy(latestTask.TimeSyncStrategy) != model.TimeSyncStrategyLocal && time.Since(lastTimeSync) >= restockTimeSyncInterval {
			syncCtx, cancelSync := context.WithTimeout(ctx, 5*time.Second)
			result, syncErr := m.performTimeSync(syncCtx)
			cancelSync()
			if syncErr == nil {
				timeOffset = time.Duration(result.OffsetMillis) * time.Millisecond
				message := fmt.Sprintf("回流周期校时完成：哔哩哔哩时间 offset=%+dms，最低RTT=%dms，最低%d次平均RTT=%dms。", result.OffsetMillis, result.MinRTTMillis, result.AveragedSampleCount, result.AverageRTTMillis)
				if updated, log, saveErr := m.store.SetTaskTimeSync(context.Background(), taskID, model.NormalizeTimeSyncStrategy(latestTask.TimeSyncStrategy), result.OffsetMillis, result.SyncedAt.Format(time.RFC3339), message); saveErr == nil {
					latestTask = updated
					cachedTask = updated
					cachedVersion = m.store.TaskConfigVersion()
					m.publishTaskAndLog(updated, log)
				}
			} else {
				m.appendTaskLogAsync(taskID, "warn", "回流周期校时失败，将沿用上次时间偏移："+syncErr.Error())
			}
			lastTimeSync = time.Now()
		}
		checkedAt := checkedAtText()
		if proxyRuntime == nil {
			if cooldown := directEgress412Remaining(); cooldown > 0 {
				message := fmt.Sprintf("检测到本机直连 IP 处于全局 412 静默熔断中，剩余 %ds，暂停查票保护 IP。", int((cooldown+time.Second-1)/time.Second))
				m.setRuntimeWithCheckedAt(taskID, "running", message, "warn", checkedAt)
				if !m.wait(ctx, cooldown) {
					return
				}
				continue
			}
		}
		checkStartedAt := time.Now()
		effectiveInterval := applyRestockPollJitter(restockEffectivePollInterval(interval, hotWaveUntil, saleStartTime, nowWithOffset(timeOffset)))

		checkCtx, cancelCheck := context.WithTimeout(ctx, restockCheckTimeout)
		availableOptions, checkedCount, err := m.restockBus.Check(checkCtx, latestTask, func(c context.Context) ([]model.TicketOption, int, error) {
			return m.ticketClient(proxyRuntime).CheckSelectedTicketsStatusFastAll(c, latestTask, cookie)
		})
		cancelCheck()
		if err != nil {
			if proxyRuntime == nil && biliticket.HTTPStatusCode(err) == http.StatusPreconditionFailed {
				if cooldown := recordDirectEgress412(); cooldown > 0 {
					message := fmt.Sprintf("查票触发 HTTP 412，已开启本机直连跨端口静默熔断 %ds（停止所有查票/下单保护 IP）。", int(cooldown.Seconds()))
					m.setRuntimeWithCheckedAt(taskID, "running", message, "warn", checkedAt)
					if !m.wait(ctx, cooldown) {
						return
					}
					continue
				}
			}
			message := formatRetryMessage("票种状态检测失败：" + err.Error())
			m.setRuntimeWithCheckedAt(taskID, "running", message, "warn", checkedAt)
			if !m.wait(ctx, remainingPollDelay(effectiveInterval, checkStartedAt)) {
				return
			}
			continue
		}
		if proxyRuntime == nil {
			clearDirectEgress412()
		}

		if len(availableOptions) > 0 {
			now := time.Now()
			hotWaveUntil = now.Add(restockHotWaveDuration)
			effectiveInterval = restockEffectivePollInterval(interval, hotWaveUntil, saleStartTime, nowWithOffset(timeOffset))
			attemptedAny := false
			for _, option := range availableOptions {
				key := restockTicketKey(option)
				if key != "" {
					if until, blocked := blockedRestockUntil[key]; blocked && time.Now().Before(until) {
						continue
					}
				}
				attemptedAny = true
				matchedTask := taskWithMatchedTicket(latestTask, option)
				m.publishTask(matchedTask)
				detectLogMsg := "检测到票档可购买，开始准备订单。"
				go func(ticket model.TicketOption, quantity int, checkedAt string, logMsg string) {
					if err := m.store.UpdateTaskMatchedTicketFast(context.Background(), taskID, ticket, quantity, checkedAt); err != nil {
						m.appendTaskLogAsync(taskID, "warn", "异步保存命中票档失败："+err.Error())
						return
					}
					log, err := m.store.AddTaskLog(context.Background(), taskID, "info", logMsg)
					if err == nil {
						m.publishLog(log)
					}
				}(option, latestTask.Quantity, checkedAt, detectLogMsg)
				attemptResult := m.runRestockOrderAttemptWithStreak(ctx, taskID, cookie, deadlineExceeded, proxyRuntime, superRuntime, matchedTask, timeOffset, &restockSoftBlockStreak)
				if attemptResult == orderAttemptRetryDetection {
					m.restockBus.Invalidate(latestTask)
					if key != "" {
						blockedRestockUntil[key] = time.Now().Add(minDuration(effectiveInterval, restockBlockedTicketMaxCooldown))
					}
				}
				switch attemptResult {
				case orderAttemptFinished, orderAttemptStopped:
					return
				}
				if ctx.Err() != nil || (deadlineExceeded != nil && deadlineExceeded()) {
					return
				}
			}
			if !attemptedAny && m.store != nil {
				_ = m.store.TouchTaskCheckedAt(context.Background(), taskID, checkedAt)
			}
			if !m.wait(ctx, remainingPollDelay(effectiveInterval, checkStartedAt)) {
				return
			}
			continue
		}
		heartbeatMessage := fmt.Sprintf("已检测 %d 个已选票种，暂不可购买，继续检测。", checkedCount)
		if m.store != nil {
			clear(blockedRestockUntil)
			if lastHeartbeatLog.IsZero() || time.Since(lastHeartbeatLog) >= restockHeartbeatLogInterval || heartbeatMessage != lastHeartbeatMessage {
				if updated, heartbeatErr := m.store.SetTaskHeartbeat(context.Background(), taskID, heartbeatMessage, checkedAt); heartbeatErr == nil {
					m.publishTask(updated)
				}
			} else {
				_ = m.store.TouchTaskCheckedAt(context.Background(), taskID, checkedAt)
			}
		}
		if lastHeartbeatLog.IsZero() || time.Since(lastHeartbeatLog) >= restockHeartbeatLogInterval || heartbeatMessage != lastHeartbeatMessage {
			m.appendTaskLogAsync(taskID, "info", heartbeatMessage)
			lastHeartbeatLog = time.Now()
			lastHeartbeatMessage = heartbeatMessage
		}
		if !m.wait(ctx, remainingPollDelay(effectiveInterval, checkStartedAt)) {
			return
		}
	}
}

func taskWithMatchedTicket(task model.Task, option model.TicketOption) model.Task {
	task.ProjectID = option.ProjectID
	task.ScreenID = option.ScreenID
	task.SKUID = option.SKUID
	task.SessionName = option.ScreenName
	task.TicketLevel = option.TicketLevel
	task.TicketDisplay = option.Display
	task.TicketPrice = option.Price
	task.SaleStart = option.SaleStart
	task.SaleStatus = option.SaleStatus
	task.LinkID = option.LinkID
	task.IsHotProject = option.IsHotProject
	task.PayMoney = option.Price * int64(maxInt(task.Quantity, 1))
	task.LastCheckedAt = checkedAtText()
	task.LastMessage = "检测到票档可购买，开始准备订单。"
	return task
}

func remainingPollDelay(interval time.Duration, startedAt time.Time) time.Duration {
	remaining := interval - time.Since(startedAt)
	if remaining <= 0 {
		return 0
	}
	return remaining
}

func restockEffectivePollInterval(baseInterval time.Duration, hotWaveUntil time.Time, saleStart time.Time, now time.Time) time.Duration {
	if baseInterval <= restockHotWaveMinInterval {
		return baseInterval
	}
	inHotWave := (!hotWaveUntil.IsZero() && time.Now().Before(hotWaveUntil)) || isRestockRefundWaveWindow(saleStart, now)
	if !inHotWave {
		return baseInterval
	}
	accelerated := baseInterval / 2
	if accelerated < restockHotWaveMinInterval {
		return restockHotWaveMinInterval
	}
	return accelerated
}

func isRestockRefundWaveWindow(saleStart time.Time, now time.Time) bool {
	if saleStart.IsZero() {
		return false
	}
	elapsed := now.Sub(saleStart)
	for _, waveMinutes := range []time.Duration{5 * time.Minute, 10 * time.Minute, 15 * time.Minute} {
		if elapsed >= waveMinutes-10*time.Second && elapsed <= waveMinutes+45*time.Second {
			return true
		}
	}
	return false
}

var (
	burstGCGuardMu     sync.Mutex
	burstGCGuardCount  int
	burstGCPrevPercent int
	burstGCPrevLimit   int64
)

func enterBurstGCGuard() func() {
	burstGCGuardMu.Lock()
	if burstGCGuardCount == 0 {
		runtime.GC()
		burstGCPrevLimit = debug.SetMemoryLimit(-1)
		if burstGCPrevLimit <= 0 || burstGCPrevLimit > burstGCMemoryLimitBytes {
			debug.SetMemoryLimit(burstGCMemoryLimitBytes)
		}
		burstGCPrevPercent = debug.SetGCPercent(-1)
	}
	burstGCGuardCount++
	burstGCGuardMu.Unlock()

	var once sync.Once
	release := func() {
		once.Do(func() {
			burstGCGuardMu.Lock()
			if burstGCGuardCount > 0 {
				burstGCGuardCount--
				if burstGCGuardCount == 0 {
					debug.SetGCPercent(burstGCPrevPercent)
					debug.SetMemoryLimit(burstGCPrevLimit)
				}
			}
			burstGCGuardMu.Unlock()
		})
	}
	timer := time.AfterFunc(burstGCGuardMaxDuration, release)
	return func() {
		timer.Stop()
		release()
	}
}

func restockTicketKey(option model.TicketOption) string {
	if option.ProjectID <= 0 || option.ScreenID <= 0 || option.SKUID <= 0 {
		return ""
	}
	return fmt.Sprintf("%d:%d:%d:%d", option.ProjectID, option.ScreenID, option.SKUID, option.LinkID)
}

func maxInt(value int, fallback int) int {
	if value > 0 {
		return value
	}
	return fallback
}

func (m *Manager) runRestockKeepAlive(ctx context.Context, _ int64, proxyRuntime *taskProxyRuntime, _ *superModeRuntime, saleStart time.Time, timeOffset time.Duration) {
	if m.ticket == nil {
		return
	}
	ticker := time.NewTicker(4 * time.Second)
	defer ticker.Stop()
	lastKeepAlive := time.Now()
	prewarmedWave := make(map[time.Duration]bool)
	doWarmup := func() {
		client := m.ticketClient(proxyRuntime)
		if client == nil {
			return
		}
		keepCtx, cancel := context.WithTimeout(ctx, restockKeepAliveTimeout)
		_ = client.WarmupShow(keepCtx, 1)
		cancel()
		lastKeepAlive = time.Now()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Zero-risk pre-warm 10s before T+5m / T+10m / T+15m unpaid order release waves
			waveTriggered := false
			if !saleStart.IsZero() {
				elapsed := nowWithOffset(timeOffset).Sub(saleStart)
				for _, wave := range []time.Duration{5 * time.Minute, 10 * time.Minute, 15 * time.Minute} {
					if !prewarmedWave[wave] && elapsed >= wave-15*time.Second && elapsed <= wave-2*time.Second {
						prewarmedWave[wave] = true
						waveTriggered = true
						break
					}
				}
			}
			if waveTriggered || time.Since(lastKeepAlive) >= restockKeepAliveInterval {
				doWarmup()
			}
		}
	}
}

type rushFlowConfig struct {
	saleStart               time.Time
	timeOffset              time.Duration
	initialTask             model.Task
	openingBurstEnabled     bool
	allowEarlyExitToRestock bool
}

func (m *Manager) runOrderFlow(ctx context.Context, taskID int64, cookie string, interval time.Duration, deadlineExceeded func() bool, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, cfg rushFlowConfig) bool {
	return m.runOrderFlowWithDeadline(ctx, taskID, cookie, interval, deadlineExceeded, nil, "failed", "已超过任务结束时间，停止检测。", "warn", "已超过任务结束时间，停止获取支付参数。", proxyRuntime, superRuntime, cfg)
}

type openingWindowPlan struct {
	active      bool
	maxAttempts int
	pacing      time.Duration
	maxInFlight int
	roundWait   time.Duration
}

func computeOpeningWindowPlan(enabled bool, halted bool, roundNumber int, elapsed time.Duration, fallbackInterval time.Duration) openingWindowPlan {
	if !enabled || halted || elapsed >= openingHighDensityWindow {
		return openingWindowPlan{
			active:      false,
			maxAttempts: createOrderAttemptsPerPrepare,
			maxInFlight: 1,
			roundWait:   fallbackInterval,
		}
	}
	if roundNumber == 1 {
		return openingWindowPlan{
			active:      true,
			maxAttempts: openingBurstCreateAttempts,
			pacing:      minDuration(fallbackInterval, openingRound1Pacing),
			maxInFlight: openingRound1MaxInFlight,
			roundWait:   minDuration(fallbackInterval, openingBurstRoundRetryWait),
		}
	}
	if elapsed < openingPhaseADuration {
		return openingWindowPlan{
			active:      true,
			maxAttempts: createOrderAttemptsPerPrepare,
			pacing:      minDuration(fallbackInterval, openingPhaseAPacing),
			maxInFlight: openingPhaseAMaxInFlight,
			roundWait:   minDuration(fallbackInterval, openingPhaseARoundWait),
		}
	}
	return openingWindowPlan{
		active:      true,
		maxAttempts: createOrderAttemptsPerPrepare,
		pacing:      minDuration(fallbackInterval, openingPhaseBPacing),
		maxInFlight: openingPhaseBMaxInFlight,
		roundWait:   minDuration(fallbackInterval, openingPhaseBRoundWait),
	}
}

type staggeredCreateOutcome struct {
	orderID            string
	orderAttempt       int
	orderElapsed       time.Duration
	duplicateOrder     bool
	payMoney           int64
	riskResult         biliticket.OrderCreateResult
	riskErr            error
	softBlocked        bool
	softBlockResult    biliticket.OrderCreateResult
	softBlockErr       error
	notOpenYet         bool
	retryAfter         time.Duration
	hardRiskOrAuth     bool
	tokenInvalidated   bool
	deadlineHit        bool
	lastResult         biliticket.OrderCreateResult
	lastErr            error
	lastFailedMessage  string
	attemptsDispatched int
	rateLimitedCount   int
	inventoryMisses    int
	reachedHTTP200     bool
}

type staggeredCreateOptions struct {
	reusePrepared          bool
	stopOnInventoryMiss    bool
	attemptTimeout         time.Duration
	rateLimitStopThreshold int
}

func (m *Manager) runStaggeredCreateBatch(ctx context.Context, client *biliticket.Client, task model.Task, cookie string, prepared biliticket.OrderPrepareResult, maxAttempts int, pacing time.Duration, maxInFlight int, deadlineExceeded func() bool) staggeredCreateOutcome {
	return m.runStaggeredCreateBatchWithOptions(ctx, client, task, cookie, prepared, maxAttempts, pacing, maxInFlight, deadlineExceeded, staggeredCreateOptions{})
}

func (m *Manager) runStaggeredCreateBatchWithOptions(ctx context.Context, client *biliticket.Client, task model.Task, cookie string, prepared biliticket.OrderPrepareResult, maxAttempts int, pacing time.Duration, maxInFlight int, deadlineExceeded func() bool, opts staggeredCreateOptions) staggeredCreateOutcome {
	if maxAttempts <= 0 {
		maxAttempts = createOrderAttemptsPerPrepare
	}
	if maxInFlight <= 0 {
		maxInFlight = 1
	}

	batchCtx, batchCancel := context.WithCancel(ctx)
	defer batchCancel()

	stopLaunchCh := make(chan struct{})
	var stopLaunchOnce sync.Once
	stopLaunching := func() {
		stopLaunchOnce.Do(func() {
			close(stopLaunchCh)
		})
	}

	sem := make(chan struct{}, maxInFlight)
	var mu sync.Mutex
	var outcome staggeredCreateOutcome
	var wg sync.WaitGroup

launchLoop:
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctx.Err() != nil || batchCtx.Err() != nil {
			break
		}
		select {
		case <-stopLaunchCh:
			break launchLoop
		default:
		}
		if deadlineExceeded != nil && deadlineExceeded() {
			mu.Lock()
			if outcome.orderID == "" {
				outcome.deadlineHit = true
			}
			mu.Unlock()
			stopLaunching()
			break
		}

		select {
		case sem <- struct{}{}:
		case <-stopLaunchCh:
			break launchLoop
		case <-batchCtx.Done():
			break launchLoop
		}

		attemptIdx := attempt
		mu.Lock()
		outcome.attemptsDispatched++
		mu.Unlock()

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			createStart := time.Now()
			attemptCtx := batchCtx
			var attemptCancel context.CancelFunc
			if opts.attemptTimeout > 0 {
				attemptCtx, attemptCancel = context.WithTimeout(batchCtx, opts.attemptTimeout)
			}
			var result biliticket.OrderCreateResult
			var createErr error
			if attemptIdx == 1 && !opts.reusePrepared {
				result, createErr = client.CreateOrder(attemptCtx, task, cookie, prepared)
			} else {
				result, createErr = client.CreateOrderFresh(attemptCtx, task, cookie, prepared)
			}
			if attemptCancel != nil {
				attemptCancel()
			}
			createElapsed := time.Since(createStart)

			mu.Lock()
			defer mu.Unlock()
			if outcome.orderID != "" {
				return
			}
			if createErr == nil && result.Code != 100079 && result.OrderID != "" {
				outcome.orderID = result.OrderID
				outcome.orderAttempt = attemptIdx
				outcome.orderElapsed = createElapsed
				stopLaunching()
				batchCancel()
				return
			}
			if result.Code == 100079 {
				// Stop launching new attempts, but let already in-flight siblings complete
				// so a winning order in the same batch is never canceled.
				outcome.duplicateOrder = true
				stopLaunching()
				return
			}
			if createErr != nil {
				if result.Code == 100009 || result.Code == 219 {
					outcome.inventoryMisses++
					if opts.stopOnInventoryMiss && outcome.inventoryMisses >= restockInventoryMissLimit {
						stopLaunching()
					}
				}
				// Ignore context cancellation caused by another sibling winning/aborting.
				if errors.Is(createErr, context.Canceled) && batchCtx.Err() != nil && ctx.Err() == nil {
					return
				}
				if result.Code == 100034 && result.PayMoney > 0 {
					outcome.payMoney = result.PayMoney
					stopLaunching()
					batchCancel()
					return
				}
				if shouldSwitchProxyForCreateError(result, createErr) {
					if outcome.riskErr == nil {
						outcome.riskResult = result
						outcome.riskErr = createErr
					}
					stopLaunching()
					batchCancel()
					return
				}
				if isCreateHardRiskOrAuth(result) {
					outcome.hardRiskOrAuth = true
					outcome.lastResult = result
					outcome.lastErr = createErr
					outcome.lastFailedMessage = "创建订单失败：" + createErr.Error()
					stopLaunching()
					batchCancel()
					return
				}
				if isCreateNotOpenYet(result) {
					outcome.reachedHTTP200 = true
					outcome.notOpenYet = true
					outcome.lastResult = result
					outcome.lastErr = createErr
					outcome.lastFailedMessage = "创建订单失败：" + createErr.Error()
					return
				}
				if isCreateSoftBlocked(result) {
					outcome.reachedHTTP200 = true
					outcome.softBlocked = true
					if outcome.softBlockErr == nil {
						outcome.softBlockResult = result
						outcome.softBlockErr = createErr
					}
					outcome.lastResult = result
					outcome.lastErr = createErr
					outcome.lastFailedMessage = "创建订单失败：" + createErr.Error()
					stopLaunching()
					return
				}
				if result.Code == 100051 {
					outcome.reachedHTTP200 = true
					outcome.tokenInvalidated = true
					outcome.lastResult = result
					outcome.lastErr = createErr
					outcome.lastFailedMessage = "创建订单失败：" + createErr.Error()
					stopLaunching()
					batchCancel()
					return
				}
				outcome.lastResult = result
				outcome.lastErr = createErr
				outcome.lastFailedMessage = "创建订单失败：" + createErr.Error()
				if isCreateRateLimited(result, createErr) {
					outcome.rateLimitedCount++
					stopThreshold := opts.rateLimitStopThreshold
					if stopThreshold <= 0 {
						stopThreshold = 2
					}
					if ra := biliticket.HTTPRetryAfter(createErr); ra > outcome.retryAfter {
						outcome.retryAfter = ra
					}
					if outcome.retryAfter > 0 || outcome.rateLimitedCount >= stopThreshold {
						stopLaunching()
					}
				} else if biliticket.HTTPStatusCode(createErr) == 0 {
					outcome.reachedHTTP200 = true
				}
				return
			}
			if result.OrderID == "" {
				outcome.lastFailedMessage = "订单接口返回成功，但未返回订单 ID"
			}
		}()

		if attempt < maxAttempts && pacing > 0 {
			timer := time.NewTimer(applyOrderPacingJitter(pacing, orderPacingJitterFloor))
			select {
			case <-timer.C:
			case <-stopLaunchCh:
				timer.Stop()
				break launchLoop
			case <-batchCtx.Done():
				timer.Stop()
				break launchLoop
			}
		}
	}

	wg.Wait()
	return outcome
}

func (m *Manager) runOrderFlowWithDeadline(ctx context.Context, taskID int64, cookie string, interval time.Duration, deadlineExceeded func() bool, beforeAttempt func(), deadlineStatus string, deadlineMessage string, deadlineLevel string, payParamDeadlineMessage string, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, cfg rushFlowConfig) bool {
	cachedTask := cfg.initialTask
	if proxyRuntime == nil && cfg.openingBurstEnabled {
		if slotWait := reserveDirectOpeningSlot(); slotWait > 0 {
			m.appendTaskLogAsync(taskID, "info", fmt.Sprintf("本机直连多端口错峰发射闸门：延后 %dms 起跳，避免同 IP 齐射撞墙。", slotWait.Milliseconds()))
			if !m.wait(ctx, slotWait) {
				return false
			}
		}
	}
	flowStartedAt := time.Now()
	openingRoundCount := 0
	totalCreateCount := 0
	burstHalted := false
	rateLimitedDomains := make(map[string]struct{})
	consecutiveSoldOut := 0
	consecutiveNoProxy412 := 0
	consecutiveSoftBlocks := 0
	var releaseGCGuard func()
	if cfg.openingBurstEnabled {
		releaseGCGuard = enterBurstGCGuard()
		defer releaseGCGuard()
	}
	var (
		activePrepared        biliticket.OrderPrepareResult
		activePreparedAt      time.Time
		activePreparedBaseURL string
		activePreparedBatches int
		activePrepareElapsed  time.Duration
		activeTriggerDelayMs  int64
	)
	clearActivePrepared := func() {
		activePrepared = biliticket.OrderPrepareResult{}
		activePreparedAt = time.Time{}
		activePreparedBaseURL = ""
		activePreparedBatches = 0
	}

	orderLoop:
	for {
		if ctx.Err() != nil {
			return false
		}
		if deadlineExceeded != nil && deadlineExceeded() {
			m.setRuntime(taskID, deadlineStatus, deadlineMessage, deadlineLevel)
			return false
		}
		if releaseGCGuard != nil && time.Since(flowStartedAt) >= openingHighDensityWindow {
			releaseGCGuard()
			releaseGCGuard = nil
		}

		latestTask := cachedTask
		if latestTask.ID == 0 {
			var err error
			latestTask, err = m.store.GetTask(context.Background(), taskID)
			if err != nil {
				return false
			}
			cachedTask = latestTask
		}
		checkedAt := checkedAtText()

		if proxyRuntime == nil {
			if cooldown := directEgress412Remaining(); cooldown > 0 {
				m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("本机直连 IP 处于全局 412 静默熔断中，剩余 %ds，暂停下单保护 IP。", int((cooldown+time.Second-1)/time.Second)))
				if !m.wait(ctx, cooldown) {
					return false
				}
				continue
			}
		}

		if beforeAttempt != nil {
			beforeAttempt()
		}
		releaseUIDTurn, gotUIDTurn := acquireUIDOrderTurn(ctx, cookie, uidDefaultMinSpacing)
		if !gotUIDTurn {
			return false
		}
		turnReleased := false
		releaseTurn := func() {
			if !turnReleased {
				turnReleased = true
				releaseUIDTurn()
			}
		}
		client := m.orderTicketClientWithOffset(proxyRuntime, superRuntime, cfg.timeOffset)
		currentBaseURL := ""
		if superRuntime != nil {
			currentBaseURL = superRuntime.currentBaseURL()
		}
		elapsedFlow := time.Since(flowStartedAt)
		inHighDensity := !burstHalted && cfg.openingBurstEnabled && elapsedFlow < openingHighDensityWindow
		inPhaseA := !burstHalted && cfg.openingBurstEnabled && elapsedFlow < openingPhaseADuration

		reusingPrepared := inHighDensity &&
			activePrepared.Token != "" &&
			activePreparedBaseURL == currentBaseURL &&
			time.Since(activePreparedAt) < preparedTokenMaxReuseAge &&
			activePreparedBatches < preparedTokenMaxReuseBatches

		var prepared biliticket.OrderPrepareResult
		var prepareElapsed time.Duration
		var prepareTriggerDelayMs int64
		if reusingPrepared {
			prepared = activePrepared
			prepareElapsed = activePrepareElapsed
			prepareTriggerDelayMs = activeTriggerDelayMs
		} else {
			roundStart := time.Now()
			if !cfg.saleStart.IsZero() {
				prepareTriggerDelayMs = nowWithOffset(cfg.timeOffset).Sub(cfg.saleStart).Milliseconds()
			}
			prepareCtx := ctx
			var cancelPrepare context.CancelFunc
			if inPhaseA {
				prepareCtx, cancelPrepare = context.WithTimeout(ctx, openingPhaseAPrepareTimeout)
			}
			var err error
			prepared, err = client.PrepareOrder(prepareCtx, latestTask, cookie)
			if cancelPrepare != nil {
				cancelPrepare()
			}
			prepareElapsed = time.Since(roundStart)
			if err != nil {
				releaseTurn()
				clearActivePrepared()
				if m.switchProxyOnRequestError(ctx, taskID, proxyRuntime, err) {
					continue
				}
				if biliticket.HTTPStatusCode(err) == http.StatusPreconditionFailed {
					if proxyRuntime == nil {
						cooldown := recordDirectEgress412()
						if cooldown <= 0 {
							cooldown = noProxyCreate412RetryWait
						}
						consecutiveNoProxy412++
						if cfg.allowEarlyExitToRestock && consecutiveNoProxy412 >= hybridNoProxy412EarlyExitStreak {
							m.appendTaskLogAsync(taskID, "warn", "首发阶段直连 IP 触发 412 风控熔断，提前结束盲冲转入静默回流检测保护 IP。")
							m.setRuntime(taskID, deadlineStatus, deadlineMessage, "warn")
							return false
						}
						m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("准备订单触发 HTTP 412（直连 IP 不切域名，静默冷却 %dms 后重试）。", cooldown.Milliseconds()))
						if !m.wait(ctx, cooldown) {
							return false
						}
						continue
					}
					if superRuntime != nil {
						superRuntime.mark412Cooldown(superMode412CooldownDuration)
						if switched, from, to := superRuntime.switchNextHTTPS(); switched {
							m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("准备订单触发 HTTP 412，隔离原域名并切换备用域名：%s -> %s。", from, to))
							continue
						}
					}
				}
				if isPrepareNotOpenYet(err) {
					notOpenWait := minDuration(interval, openingNotOpenRetryWait)
					m.appendTaskLogAsync(taskID, "info", fmt.Sprintf("准备订单提示未开售，%dms 后极速补枪：%s", notOpenWait.Milliseconds(), err.Error()))
					if !m.wait(ctx, notOpenWait) {
						return false
					}
					continue
				}
				if inHighDensity && !isCreateRisk(biliticket.OrderCreateResult{}, err) {
					// SuperMode V2: only switch away from show.bilibili.com on genuine edge/transport failures
					// (429 / 1.2s timeout / network reset), NEVER on business errors like "未开售".
					if inPhaseA && superRuntime != nil && isPrepareDomainFailoverErrorForMode(err, proxyRuntime != nil) {
						if switched, from, to := superRuntime.switchNextHTTPS(); switched {
							m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("准备订单遇边缘故障（%s），切换已预热备用域名：%s -> %s。", err.Error(), from, to))
							continue
						}
					}
					prepareRetryWait := minDuration(interval, openingBurstPrepareRetryWait)
					m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("高密度窗口准备订单失败（%dms 后重试）：%s", prepareRetryWait.Milliseconds(), err.Error()))
					if !m.wait(ctx, prepareRetryWait) {
						return false
					}
					continue
				}
				if !m.retryRunError(ctx, taskID, "订单准备失败："+err.Error(), checkedAt, interval) {
					return false
				}
				continue
			}
			if proxyRuntime == nil {
				clearDirectEgress412()
			}
			activePrepared = prepared
			activePreparedAt = time.Now()
			activePreparedBaseURL = currentBaseURL
			activePreparedBatches = 0
			activePrepareElapsed = prepareElapsed
			activeTriggerDelayMs = prepareTriggerDelayMs
		}

		openingRoundCount++
		plan := computeOpeningWindowPlan(cfg.openingBurstEnabled, burstHalted, openingRoundCount, time.Since(flowStartedAt), interval)

		var result biliticket.OrderCreateResult
		var createErr error
		createFailedMessage := ""
		createRetryInterval := interval

		if plan.active && plan.maxInFlight > 1 {
			activePreparedBatches++
			rlThreshold := 2
			if superRuntime != nil {
				rlThreshold = superModeRateLimitSwitchThreshold
			}
			batchOpts := staggeredCreateOptions{
				reusePrepared:          reusingPrepared,
				stopOnInventoryMiss:    false,
				rateLimitStopThreshold: rlThreshold,
			}
			if time.Since(flowStartedAt) < openingPhaseADuration {
				batchOpts.attemptTimeout = openingPhaseACreateTimeout
			}
			outcome := m.runStaggeredCreateBatchWithOptions(ctx, client, latestTask, cookie, prepared, plan.maxAttempts, plan.pacing, plan.maxInFlight, deadlineExceeded, batchOpts)
			releaseTurn()
			totalCreateCount += outcome.attemptsDispatched
			if outcome.orderID != "" {
				hitShot := totalCreateCount - outcome.attemptsDispatched + outcome.orderAttempt
				orderMsg := fmt.Sprintf("订单创建成功（订单号 %s，第 %d 轮第 %d 枪命中，累计 %d 枪，起售触发 %+dms，prepare %dms，createV2 %dms），正在获取支付二维码。", outcome.orderID, openingRoundCount, outcome.orderAttempt, hitShot, prepareTriggerDelayMs, prepareElapsed.Milliseconds(), outcome.orderElapsed.Milliseconds())
				m.recordOrderCreated(taskID, outcome.orderID, orderMsg, checkedAtText())
				result.OrderID = outcome.orderID
			} else if outcome.duplicateOrder {
				dupMsg := "存在重复订单，已停止。"
				if totalCreateCount > 0 {
					dupMsg = "检测到重复订单（100079，疑似上一枪已在服务端锁单成功），已停止，请立即打开 B 站会员购【待付款】列表确认支付。"
				}
				m.setRuntime(taskID, "duplicate_order", dupMsg, "warn")
				return false
			} else if outcome.deadlineHit {
				m.setRuntime(taskID, deadlineStatus, deadlineMessage, deadlineLevel)
				return false
			} else if outcome.payMoney > 0 {
				clearActivePrepared()
				m.applyPayMoneyUpdate(taskID, latestTask.PayMoney, outcome.payMoney)
				cachedTask.PayMoney = outcome.payMoney
				continue orderLoop
			} else if outcome.riskErr != nil {
				clearActivePrepared()
				if isHTTP412Error(outcome.riskResult, outcome.riskErr) {
					if proxyRuntime == nil {
						cooldown := recordDirectEgress412()
						if cooldown <= 0 {
							cooldown = noProxyCreate412RetryWait
						}
						consecutiveNoProxy412++
						if cfg.allowEarlyExitToRestock && consecutiveNoProxy412 >= hybridNoProxy412EarlyExitStreak {
							m.appendTaskLogAsync(taskID, "warn", "首发阶段直连 IP 触发 412 风控熔断，提前结束盲冲转入静默回流检测保护 IP。")
							m.setRuntime(taskID, deadlineStatus, deadlineMessage, "warn")
							return false
						}
						createErr = outcome.riskErr
						createFailedMessage = fmt.Sprintf("创建订单失败：%s（直连 IP 不切域名，静默冷却 %dms）", outcome.riskErr.Error(), cooldown.Milliseconds())
						createRetryInterval = cooldown
						burstHalted = true
					} else {
						if superRuntime != nil {
							superRuntime.mark412Cooldown(superMode412CooldownDuration)
						}
						if switched, reason, from, to := switchSuperModeRuntimeForMode(superRuntime, outcome.riskResult, outcome.riskErr, true); switched {
							consecutiveNoProxy412 = 0
							m.setRuntime(taskID, "running", superModeSwitchMessage(reason, from, to), "warn")
							continue orderLoop
						}
						if shouldSwitchProxyForCreateError(outcome.riskResult, outcome.riskErr) {
							if m.switchProxy(ctx, taskID, proxyRuntime, "创建订单触发代理切换："+outcome.riskErr.Error()) {
								consecutiveNoProxy412 = 0
								continue orderLoop
							}
						}
						burstHalted = true
						createErr = outcome.riskErr
						createFailedMessage = "创建订单失败：" + outcome.riskErr.Error()
						createRetryInterval = createErrorRetryInterval(outcome.riskResult, outcome.riskErr, proxyRuntime, interval)
					}
				} else {
					if switched, reason, from, to := switchSuperModeRuntimeForMode(superRuntime, outcome.riskResult, outcome.riskErr, proxyRuntime != nil); switched {
						consecutiveNoProxy412 = 0
						m.setRuntime(taskID, "running", superModeSwitchMessage(reason, from, to), "warn")
						continue orderLoop
					}
					if shouldSwitchProxyForCreateError(outcome.riskResult, outcome.riskErr) {
						if m.switchProxy(ctx, taskID, proxyRuntime, "创建订单触发代理切换："+outcome.riskErr.Error()) {
							consecutiveNoProxy412 = 0
							continue orderLoop
						}
					}
					burstHalted = true
					createErr = outcome.riskErr
					createFailedMessage = "创建订单失败：" + outcome.riskErr.Error()
					createRetryInterval = createErrorRetryInterval(outcome.riskResult, outcome.riskErr, proxyRuntime, interval)
				}
			} else if outcome.notOpenYet && outcome.rateLimitedCount == 0 {
				consecutiveSoftBlocks = 0
				notOpenWait := minDuration(interval, openingNotOpenRetryWait)
				m.appendTaskLogAsync(taskID, "info", fmt.Sprintf("开售边界暂未放闸（%d），%dms 后极速补枪。", outcome.lastResult.Code, notOpenWait.Milliseconds()))
				if !m.wait(ctx, notOpenWait) {
					return false
				}
				continue orderLoop
			} else if outcome.softBlocked {
				clearActivePrepared()
				consecutiveSoftBlocks++
				if consecutiveSoftBlocks%softBlockCTokenResetStride == 0 {
					client.ResetCTokenSession(latestTask.AccountID, latestTask.ProjectID)
				}
				var waitDur time.Duration
				if inHighDensity {
					waitDur = applyOrderPacingJitter(openingSoftBlockRetryWait, openingSoftBlockRetryFloor)
					m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("开售窗口检测到软风控（%d，连续第 %d 次），保持当前域名与高频模式抖动 %dms 后重试。", outcome.softBlockResult.Code, consecutiveSoftBlocks, waitDur.Milliseconds()))
				} else {
					burstHalted = true
					waitDur = softBlockBackoffWait(consecutiveSoftBlocks, interval)
					m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("检测到软风控阻塞（%d，连续第 %d 次），保持当前域名退避 %dms 后重试。", outcome.softBlockResult.Code, consecutiveSoftBlocks, waitDur.Milliseconds()))
				}
				if !m.wait(ctx, waitDur) {
					return false
				}
				continue orderLoop
			} else if outcome.hardRiskOrAuth {
				clearActivePrepared()
				burstHalted = true
				createErr = outcome.lastErr
				createFailedMessage = outcome.lastFailedMessage
			} else {
				createErr = outcome.lastErr
				createFailedMessage = outcome.lastFailedMessage
				if createFailedMessage == "" {
					createFailedMessage = "创建订单失败：未知错误"
				}
				if outcome.inventoryMisses > 0 || outcome.lastResult.Code == 100009 || outcome.lastResult.Code == 219 {
					consecutiveSoftBlocks = 0
					consecutiveSoldOut++
					if cfg.allowEarlyExitToRestock && time.Since(flowStartedAt) >= hybridSoldOutEarlyExitMinElapsed && consecutiveSoldOut >= hybridSoldOutEarlyExitStreak {
						m.appendTaskLogAsync(taskID, "info", "首发池连续确认库存不足，提前结束盲冲转入回流捡漏。")
						m.setRuntime(taskID, deadlineStatus, deadlineMessage, "info")
						return false
					}
				} else if outcome.reachedHTTP200 {
					consecutiveSoftBlocks = 0
					consecutiveSoldOut = 0
					clear(rateLimitedDomains)
				}
				if outcome.tokenInvalidated || outcome.rateLimitedCount >= rlThreshold {
					clearActivePrepared()
				}
				// Tier B / Tier C adaptive 429 handling: zero-wait pivot to a clean
				// pre-warmed HTTPS domain; only breathe briefly when all domains are throttled.
				domainSwitchedClean := false
				allDomainsThrottled := false
				if outcome.rateLimitedCount >= rlThreshold {
					if superRuntime != nil {
						rateLimitedDomains[currentBaseURL] = struct{}{}
						if switched, from, to := superRuntime.switchNextHTTPS(); switched {
							clearActivePrepared()
							m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("高密度窗口第 %d 轮触发 %d 次 429，零等待切换到已预热 HTTPS 域名：%s -> %s。", openingRoundCount, outcome.rateLimitedCount, from, to))
							if _, alreadyHit := rateLimitedDomains[superRuntime.currentBaseURL()]; !alreadyHit {
								domainSwitchedClean = true
							} else {
								allDomainsThrottled = true
								clear(rateLimitedDomains)
							}
						} else {
							allDomainsThrottled = true
							clear(rateLimitedDomains)
						}
					} else if outcome.attemptsDispatched > 0 && outcome.rateLimitedCount >= outcome.attemptsDispatched {
						allDomainsThrottled = true
					}
				}
				if !burstHalted && time.Since(flowStartedAt) < openingHighDensityWindow {
					if outcome.notOpenYet && outcome.rateLimitedCount == 0 {
						notOpenWait := minDuration(interval, openingNotOpenRetryWait)
						m.appendTaskLogAsync(taskID, "info", fmt.Sprintf("开售边界暂未放闸（%d），%dms 后极速补枪。", outcome.lastResult.Code, notOpenWait.Milliseconds()))
						if !m.wait(ctx, notOpenWait) {
							return false
						}
						continue orderLoop
					}
					if domainSwitchedClean && outcome.retryAfter <= 0 {
						continue orderLoop
					}
					roundWait := applyOrderPacingJitter(plan.roundWait, orderPacingJitterFloor)
					if allDomainsThrottled {
						roundWait = minDuration(interval, allDomains429CooldownWait)
					}
					if outcome.retryAfter > 0 {
						honored := minDuration(outcome.retryAfter, openingRetryAfterMaxWait)
						if honored > roundWait {
							roundWait = honored
						}
					}
					m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("高密度窗口第 %d 轮（%d 枪，429=%d）：%s，%dms 后继续。", openingRoundCount, outcome.attemptsDispatched, outcome.rateLimitedCount, createFailedMessage, roundWait.Milliseconds()))
					if !m.wait(ctx, roundWait) {
						return false
					}
					continue orderLoop
				}
			}
		} else {
			clearActivePrepared()
			for createAttempt := 1; createAttempt <= plan.maxAttempts; createAttempt++ {
				if ctx.Err() != nil {
					releaseTurn()
					return false
				}
				if deadlineExceeded != nil && deadlineExceeded() {
					releaseTurn()
					m.setRuntime(taskID, deadlineStatus, deadlineMessage, deadlineLevel)
					return false
				}

				createStart := time.Now()
				if createAttempt == 1 {
					result, createErr = client.CreateOrder(ctx, latestTask, cookie, prepared)
				} else {
					result, createErr = client.CreateOrderFresh(ctx, latestTask, cookie, prepared)
				}
				createElapsed := time.Since(createStart)
				totalCreateCount++
				if createErr != nil {
					if result.Code == 100079 {
						releaseTurn()
						m.setRuntime(taskID, "duplicate_order", "存在重复订单，已停止。", "warn")
						return false
					}
					if result.Code == 100034 && result.PayMoney > 0 {
						releaseTurn()
						m.applyPayMoneyUpdate(taskID, latestTask.PayMoney, result.PayMoney)
						cachedTask.PayMoney = result.PayMoney
						continue orderLoop
					}
					if isHTTP412Error(result, createErr) {
						if proxyRuntime == nil {
							releaseTurn()
							cooldown := recordDirectEgress412()
							if cooldown <= 0 {
								cooldown = noProxyCreate412RetryWait
							}
							consecutiveNoProxy412++
							if cfg.allowEarlyExitToRestock && consecutiveNoProxy412 >= hybridNoProxy412EarlyExitStreak {
								m.appendTaskLogAsync(taskID, "warn", "首发阶段直连 IP 触发 412 风控熔断，提前结束盲冲转入静默回流检测保护 IP。")
								m.setRuntime(taskID, deadlineStatus, deadlineMessage, "warn")
								return false
							}
							burstHalted = true
							createFailedMessage = fmt.Sprintf("创建订单失败：%s（直连 IP 不切域名，静默冷却 %dms）", createErr.Error(), cooldown.Milliseconds())
							createRetryInterval = cooldown
							break
						}
						if superRuntime != nil {
							superRuntime.mark412Cooldown(superMode412CooldownDuration)
						}
					}
					if switched, reason, from, to := switchSuperModeRuntimeForMode(superRuntime, result, createErr, proxyRuntime != nil); switched {
						releaseTurn()
						consecutiveNoProxy412 = 0
						m.setRuntime(taskID, "running", superModeSwitchMessage(reason, from, to), "warn")
						continue orderLoop
					}
					if shouldSwitchProxyForCreateError(result, createErr) {
						releaseTurn()
						if m.switchProxy(ctx, taskID, proxyRuntime, "创建订单触发代理切换："+createErr.Error()) {
							consecutiveNoProxy412 = 0
							continue orderLoop
						}
						burstHalted = true
						createFailedMessage = "创建订单失败：" + createErr.Error()
						createRetryInterval = createErrorRetryInterval(result, createErr, proxyRuntime, interval)
						break
					}
					if isCreateNotOpenYet(result) {
						consecutiveSoftBlocks = 0
						createFailedMessage = "创建订单失败：" + createErr.Error()
						if createAttempt < plan.maxAttempts {
							if !m.wait(ctx, minDuration(interval, openingNotOpenRetryWait)) {
								releaseTurn()
								return false
							}
						}
						continue
					}
					if isCreateSoftBlocked(result) {
						releaseTurn()
						consecutiveSoftBlocks++
						if consecutiveSoftBlocks%softBlockCTokenResetStride == 0 {
							client.ResetCTokenSession(latestTask.AccountID, latestTask.ProjectID)
						}
						var waitDur time.Duration
						if cfg.openingBurstEnabled && time.Since(flowStartedAt) < openingHighDensityWindow {
							waitDur = applyOrderPacingJitter(openingSoftBlockRetryWait, openingSoftBlockRetryFloor)
							createFailedMessage = fmt.Sprintf("创建订单失败：%s（开售期第 %d 次软风控，保持当前域名抖动 %dms 后继续）", createErr.Error(), consecutiveSoftBlocks, waitDur.Milliseconds())
						} else {
							burstHalted = true
							waitDur = softBlockBackoffWait(consecutiveSoftBlocks, interval)
							createFailedMessage = fmt.Sprintf("创建订单失败：%s（连续第 %d 次软风控，保持当前域名退避 %dms）", createErr.Error(), consecutiveSoftBlocks, waitDur.Milliseconds())
						}
						createRetryInterval = waitDur
						break
					}
					if biliticket.HTTPStatusCode(createErr) == 0 {
						consecutiveSoftBlocks = 0
						if proxyRuntime == nil {
							clearDirectEgress412()
						}
					}
					if result.Code == 100009 || result.Code == 219 {
						consecutiveSoldOut++
						if cfg.allowEarlyExitToRestock && time.Since(flowStartedAt) >= hybridSoldOutEarlyExitMinElapsed && consecutiveSoldOut >= hybridSoldOutEarlyExitStreak {
							releaseTurn()
							m.appendTaskLogAsync(taskID, "info", "首发池连续确认库存不足，提前结束盲冲转入回流捡漏。")
							m.setRuntime(taskID, deadlineStatus, deadlineMessage, "info")
							return false
						}
					}
					if isCreateHardRiskOrAuth(result) {
						burstHalted = true
						createFailedMessage = "创建订单失败：" + createErr.Error()
						break
					}
					if result.Code == 100051 {
						createFailedMessage = "创建订单失败：" + createErr.Error()
						break
					}
					createFailedMessage = "创建订单失败：" + createErr.Error()
					if createAttempt < plan.maxAttempts {
						retryGap := createAttemptRetryWait(result, createErr, interval, false)
						if ra := biliticket.HTTPRetryAfter(createErr); ra > 0 {
							honored := minDuration(ra, restockRetryAfterMaxWait)
							if honored > retryGap {
								retryGap = honored
							}
						}
						if retryGap > 0 && !m.wait(ctx, retryGap) {
							releaseTurn()
							return false
						}
					}
					continue
				}
				if proxyRuntime == nil {
					clearDirectEgress412()
				}
				if result.Code == 100079 {
					releaseTurn()
					m.setRuntime(taskID, "duplicate_order", "存在重复订单，已停止。", "warn")
					return false
				}
				if result.OrderID == "" {
					createFailedMessage = "订单接口返回成功，但未返回订单 ID"
					continue
				}

				releaseTurn()
				orderMsg := fmt.Sprintf("订单创建成功（订单号 %s，第 %d 次请求命中，起售触发 %+dms，prepare %dms，createV2 %dms），正在获取支付二维码。", result.OrderID, totalCreateCount, prepareTriggerDelayMs, prepareElapsed.Milliseconds(), createElapsed.Milliseconds())
				m.recordOrderCreated(taskID, result.OrderID, orderMsg, checkedAtText())
				break
			}
			releaseTurn()
		}

		if result.OrderID == "" {
			if createFailedMessage == "" {
				createFailedMessage = "创建订单失败：未知错误"
			}
			if !m.retryRunError(ctx, taskID, createFailedMessage, checkedAt, createRetryInterval) {
				return false
			}
			continue
		}

		payParam, ok := m.waitForPayParam(ctx, taskID, result.OrderID, cookie, interval, deadlineExceeded, deadlineStatus, payParamDeadlineMessage, deadlineLevel, proxyRuntime, superRuntime)
		if !ok {
			return false
		}
		m.completeOrderSuccess(taskID, result.OrderID, payParam, checkedAtText())
		return true
	}
}

func (m *Manager) recordOrderCreated(taskID int64, orderID string, message string, checkedAt string) {
	if m.store == nil || taskID <= 0 || strings.TrimSpace(orderID) == "" {
		return
	}
	task, log, err := m.store.SetTaskRuntime(context.Background(), taskID, model.TaskRuntimeUpdate{
		Status:        "running",
		LastMessage:   message,
		OrderID:       orderID,
		LastCheckedAt: checkedAt,
	}, "info")
	if err == nil {
		m.publishTaskAndLog(task, log)
	}
}

func (m *Manager) completeOrderSuccess(taskID int64, orderID string, payParam biliticket.PayParamResult, checkedAt string) (model.Task, bool) {
	task, log, err := m.store.SetTaskRuntime(context.Background(), taskID, model.TaskRuntimeUpdate{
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
	m.publishTaskAndLog(task, log)
	m.notifyTaskSuccess(task)
	return task, true
}

func (m *Manager) runConcurrentOrderFlow(ctx context.Context, taskID int64, cookie string, interval time.Duration, deadlineExceeded func() bool, beforeAttempt func(), deadlineStatus string, deadlineMessage string, deadlineLevel string, payParamDeadlineMessage string, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, cfg rushFlowConfig) bool {
	if proxyRuntime == nil {
		return m.runOrderFlowWithDeadline(ctx, taskID, cookie, interval, deadlineExceeded, beforeAttempt, deadlineStatus, deadlineMessage, deadlineLevel, payParamDeadlineMessage, nil, superRuntime, cfg)
	}
	if err := proxyRuntime.ensureReady(ctx); err != nil {
		m.setRuntime(taskID, "failed", "代理组无可用节点："+err.Error(), "error")
		return false
	}
	nodes := append([]model.ProxyNode(nil), proxyRuntime.nodes...)
	if len(nodes) == 0 {
		m.setRuntime(taskID, "failed", "代理组无可用节点：代理组没有节点", "error")
		return false
	}

	m.setRuntime(taskID, "running", fmt.Sprintf("并发代理已启动 %d 个抢票线程。", len(nodes)), "info")
	if cfg.openingBurstEnabled {
		releaseGCGuard := enterBurstGCGuard()
		defer releaseGCGuard()
	}
	orderCtx, cancelOrderWorkers := context.WithCancel(ctx)
	defer cancelOrderWorkers()

	var wg sync.WaitGroup
	var finishOnce sync.Once
	var claimOnce sync.Once
	var stateMu sync.Mutex
	var terminal atomic.Bool
	var orderClaimed atomic.Bool
	var finished bool
	var success bool

	finishTerminal := func(status string, message string, level string) {
		if orderClaimed.Load() {
			return
		}
		finishOnce.Do(func() {
			stateMu.Lock()
			defer stateMu.Unlock()
			if orderClaimed.Load() {
				return
			}
			terminal.Store(true)
			finished = true
			m.setRuntime(taskID, status, message, level)
			cancelOrderWorkers()
		})
	}
	claimOrder := func(orderID string, message string, checkedAt string) bool {
		claimed := false
		claimOnce.Do(func() {
			stateMu.Lock()
			defer stateMu.Unlock()
			if terminal.Load() {
				return
			}
			orderClaimed.Store(true)
			claimed = true
			m.recordOrderCreated(taskID, orderID, message, checkedAt)
			cancelOrderWorkers()
		})
		return claimed
	}
	finishSuccess := func(orderID string, payParam biliticket.PayParamResult, checkedAt string) {
		finishOnce.Do(func() {
			stateMu.Lock()
			defer stateMu.Unlock()
			terminal.Store(true)
			if _, ok := m.completeOrderSuccess(taskID, orderID, payParam, checkedAt); ok {
				success = true
			}
			finished = true
			cancelOrderWorkers()
		})
	}
	setWorkerRuntime := func(message string, level string, checkedAt string) bool {
		stateMu.Lock()
		defer stateMu.Unlock()
		if terminal.Load() || orderClaimed.Load() {
			return false
		}
		m.setRuntimeWithCheckedAt(taskID, "running", message, level, checkedAt)
		return true
	}

	workerCount := 0
	for _, node := range nodes {
		node := node
		runtime, err := m.fixedProxyRuntimeForNode(taskID, proxyRuntime.group, node)
		if err != nil {
			m.setRuntime(taskID, "running", fmt.Sprintf("代理节点 %s 初始化失败：%s", proxyNodeLabel(node), err.Error()), "warn")
			continue
		}
		workerCount++
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.runConcurrentProxyWorker(ctx, orderCtx, taskID, cookie, interval, deadlineExceeded, beforeAttempt, deadlineStatus, deadlineMessage, deadlineLevel, payParamDeadlineMessage, runtime, superRuntime.clone(), cfg, terminal.Load, orderClaimed.Load, claimOrder, setWorkerRuntime, finishTerminal, finishSuccess)
		}()
	}

	if workerCount == 0 {
		m.setRuntime(taskID, "failed", "代理组无可用节点：代理节点初始化失败", "error")
		return false
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		cancelOrderWorkers()
		<-done
	}
	if finished {
		return success
	}
	return false
}

func (m *Manager) fixedProxyRuntimeForNode(taskID int64, group model.ProxyGroup, node model.ProxyNode) (*taskProxyRuntime, error) {
	client, err := proxynet.NewHTTPClient(node)
	if err != nil {
		return nil, err
	}
	return &taskProxyRuntime{
		manager: m,
		taskID:  taskID,
		group:   group,
		nodes:   []model.ProxyNode{node},
		index:   0,
		client:  m.ticket.WithHTTPClient(client),
		fixed:   true,
	}, nil
}

func (m *Manager) runConcurrentProxyWorker(parentCtx context.Context, orderCtx context.Context, taskID int64, cookie string, interval time.Duration, deadlineExceeded func() bool, beforeAttempt func(), deadlineStatus string, deadlineMessage string, deadlineLevel string, payParamDeadlineMessage string, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, cfg rushFlowConfig, terminalReached func() bool, orderAlreadyClaimed func() bool, claimOrder func(string, string, string) bool, setWorkerRuntime func(string, string, string) bool, finishTerminal func(string, string, string), finishSuccess func(string, biliticket.PayParamResult, string)) {
	node := proxyRuntime.currentNode()
	prefix := "代理节点 " + proxyNodeLabel(node) + "："
	cachedTask := cfg.initialTask
	flowStartedAt := time.Now()
	roundCount := 0
	burstHalted := false
	consecutiveSoftBlocks := 0
	var (
		activePrepared        biliticket.OrderPrepareResult
		activePreparedAt      time.Time
		activePreparedBaseURL string
		activePreparedBatches int
	)
	clearActivePrepared := func() {
		activePrepared = biliticket.OrderPrepareResult{}
		activePreparedAt = time.Time{}
		activePreparedBaseURL = ""
		activePreparedBatches = 0
	}

	handleDuplicate := func() {
		if orderAlreadyClaimed() || terminalReached() {
			return
		}
		// Give sibling workers a short grace window to finish returning an OrderID
		// if one of them just created the order milliseconds earlier.
		timer := time.NewTimer(concurrentDuplicateGracePeriod)
		defer timer.Stop()
		select {
		case <-parentCtx.Done():
			return
		case <-orderCtx.Done():
			return
		case <-timer.C:
		}
		if orderAlreadyClaimed() || terminalReached() {
			return
		}
		finishTerminal("duplicate_order", prefix+"存在重复订单，已停止。", "warn")
	}

prepareLoop:
	for {
		if orderCtx.Err() != nil || terminalReached() || orderAlreadyClaimed() {
			return
		}
		if deadlineExceeded != nil && deadlineExceeded() {
			finishTerminal(deadlineStatus, deadlineMessage, deadlineLevel)
			return
		}

		latestTask := cachedTask
		if latestTask.ID == 0 {
			var err error
			latestTask, err = m.store.GetTask(context.Background(), taskID)
			if err != nil {
				return
			}
			cachedTask = latestTask
		}
		checkedAt := checkedAtText()

		if beforeAttempt != nil {
			beforeAttempt()
		}
		client := m.orderTicketClientWithOffset(proxyRuntime, superRuntime, cfg.timeOffset)
		currentBaseURL := ""
		if superRuntime != nil {
			currentBaseURL = superRuntime.currentBaseURL()
		}
		elapsedFlow := time.Since(flowStartedAt)
		inHighDensity := !burstHalted && cfg.openingBurstEnabled && elapsedFlow < openingHighDensityWindow
		inPhaseA := !burstHalted && cfg.openingBurstEnabled && elapsedFlow < openingPhaseADuration
		reusingPrepared := inHighDensity &&
			activePrepared.Token != "" &&
			activePreparedBaseURL == currentBaseURL &&
			time.Since(activePreparedAt) < preparedTokenMaxReuseAge &&
			activePreparedBatches < preparedTokenMaxReuseBatches

		var prepared biliticket.OrderPrepareResult
		if reusingPrepared {
			prepared = activePrepared
		} else {
			prepareCtx := orderCtx
			var cancelPrepare context.CancelFunc
			if inPhaseA {
				prepareCtx, cancelPrepare = context.WithTimeout(orderCtx, openingPhaseAPrepareTimeout)
			}
			var err error
			prepared, err = client.PrepareOrder(prepareCtx, latestTask, cookie)
			if cancelPrepare != nil {
				cancelPrepare()
			}
			if err != nil {
				clearActivePrepared()
				if orderCtx.Err() != nil || orderAlreadyClaimed() {
					return
				}
				if biliticket.HTTPStatusCode(err) == 412 && superRuntime != nil {
					superRuntime.mark412Cooldown(superMode412CooldownDuration)
					_, _, _ = superRuntime.switchNextHTTPS()
				} else if inPhaseA && superRuntime != nil && isPrepareDomainFailoverError(err) {
					_, _, _ = superRuntime.switchNextHTTPS()
				}
				retryWait := interval
				if inHighDensity {
					retryWait = minDuration(interval, openingBurstPrepareRetryWait)
				}
				if !m.retryConcurrentRunError(orderCtx, formatRetryMessage(prefix+"订单准备失败："+err.Error()), checkedAt, retryWait, terminalReached, setWorkerRuntime) {
					return
				}
				continue
			}
			activePrepared = prepared
			activePreparedAt = time.Now()
			activePreparedBaseURL = currentBaseURL
			activePreparedBatches = 0
		}

		roundCount++
		plan := computeOpeningWindowPlan(cfg.openingBurstEnabled, burstHalted, roundCount, time.Since(flowStartedAt), interval)

		var result biliticket.OrderCreateResult
		var createErr error
		createFailedMessage := ""
		retryAfterWait := time.Duration(0)
		notOpenFastRetry := false

		if plan.active && plan.maxInFlight > 1 {
			activePreparedBatches++
			rlThreshold := 2
			if superRuntime != nil {
				rlThreshold = superModeRateLimitSwitchThreshold
			}
			batchOpts := staggeredCreateOptions{
				reusePrepared:          reusingPrepared,
				stopOnInventoryMiss:    false,
				rateLimitStopThreshold: rlThreshold,
			}
			if time.Since(flowStartedAt) < openingPhaseADuration {
				batchOpts.attemptTimeout = openingPhaseACreateTimeout
			}
			outcome := m.runStaggeredCreateBatchWithOptions(orderCtx, client, latestTask, cookie, prepared, plan.maxAttempts, plan.pacing, plan.maxInFlight, deadlineExceeded, batchOpts)
			if outcome.orderID != "" {
				result.OrderID = outcome.orderID
			} else if outcome.duplicateOrder {
				handleDuplicate()
				return
			} else if outcome.deadlineHit {
				finishTerminal(deadlineStatus, deadlineMessage, deadlineLevel)
				return
			} else if outcome.payMoney > 0 {
				clearActivePrepared()
				m.applyPayMoneyUpdate(taskID, latestTask.PayMoney, outcome.payMoney)
				cachedTask.PayMoney = outcome.payMoney
				continue prepareLoop
			} else if outcome.riskErr != nil {
				clearActivePrepared()
				if switched, reason, from, to := switchSuperModeRuntime(superRuntime, outcome.riskResult, outcome.riskErr); switched {
					if !setWorkerRuntime(prefix+superModeSwitchMessage(reason, from, to), "warn", checkedAt) {
						return
					}
					continue prepareLoop
				}
				burstHalted = true
				createErr = outcome.riskErr
				createFailedMessage = prefix + "创建订单失败：" + outcome.riskErr.Error()
			} else if outcome.notOpenYet && outcome.rateLimitedCount == 0 {
				consecutiveSoftBlocks = 0
				notOpenFastRetry = true
				createErr = outcome.lastErr
				createFailedMessage = prefix + outcome.lastFailedMessage
			} else if outcome.softBlocked {
				clearActivePrepared()
				consecutiveSoftBlocks++
				burstHalted = true
				if consecutiveSoftBlocks%softBlockCTokenResetStride == 0 {
					client.ResetCTokenSession(latestTask.AccountID, latestTask.ProjectID)
				}
				waitDur := softBlockBackoffWait(consecutiveSoftBlocks, interval)
				if !m.retryConcurrentRunError(orderCtx, formatRetryMessage(fmt.Sprintf("%s检测到软风控阻塞（%d，连续第 %d 次，退避 %dms）", prefix, outcome.softBlockResult.Code, consecutiveSoftBlocks, waitDur.Milliseconds())), checkedAt, waitDur, terminalReached, setWorkerRuntime) {
					return
				}
				continue prepareLoop
			} else if outcome.hardRiskOrAuth {
				clearActivePrepared()
				burstHalted = true
				createErr = outcome.lastErr
				createFailedMessage = prefix + outcome.lastFailedMessage
			} else {
				if outcome.reachedHTTP200 {
					consecutiveSoftBlocks = 0
				}
				if outcome.retryAfter > 0 {
					retryAfterWait = minDuration(outcome.retryAfter, openingRetryAfterMaxWait)
				}
				createErr = outcome.lastErr
				if outcome.lastFailedMessage != "" {
					createFailedMessage = prefix + outcome.lastFailedMessage
				}
				if outcome.tokenInvalidated {
					clearActivePrepared()
				}
				if superRuntime != nil && outcome.rateLimitedCount >= superModeRateLimitSwitchThreshold {
					if switched, _, _ := superRuntime.switchNextHTTPS(); switched {
						clearActivePrepared()
					}
				}
			}
		} else {
			clearActivePrepared()
			for createAttempt := 1; createAttempt <= plan.maxAttempts; createAttempt++ {
				if orderCtx.Err() != nil || terminalReached() || orderAlreadyClaimed() {
					return
				}
				if deadlineExceeded != nil && deadlineExceeded() {
					finishTerminal(deadlineStatus, deadlineMessage, deadlineLevel)
					return
				}

				if createAttempt == 1 {
					result, createErr = client.CreateOrder(orderCtx, latestTask, cookie, prepared)
				} else {
					result, createErr = client.CreateOrderFresh(orderCtx, latestTask, cookie, prepared)
				}
				if createErr != nil {
					if orderCtx.Err() != nil || orderAlreadyClaimed() {
						return
					}
					if result.Code == 100079 {
						handleDuplicate()
						return
					}
					if result.Code == 100034 && result.PayMoney > 0 {
						m.applyPayMoneyUpdate(taskID, latestTask.PayMoney, result.PayMoney)
						cachedTask.PayMoney = result.PayMoney
						continue prepareLoop
					}
					if switched, reason, from, to := switchSuperModeRuntime(superRuntime, result, createErr); switched {
						if !setWorkerRuntime(prefix+superModeSwitchMessage(reason, from, to), "warn", checkedAt) {
							return
						}
						continue prepareLoop
					}
					if isCreateNotOpenYet(result) {
						consecutiveSoftBlocks = 0
						createFailedMessage = prefix + "创建订单失败：" + createErr.Error()
						if createAttempt < plan.maxAttempts {
							if !m.wait(orderCtx, minDuration(interval, openingNotOpenRetryWait)) {
								return
							}
						}
						continue
					}
					if isCreateSoftBlocked(result) {
						consecutiveSoftBlocks++
						burstHalted = true
						if consecutiveSoftBlocks%softBlockCTokenResetStride == 0 {
							client.ResetCTokenSession(latestTask.AccountID, latestTask.ProjectID)
						}
						waitDur := softBlockBackoffWait(consecutiveSoftBlocks, interval)
						if !m.retryConcurrentRunError(orderCtx, formatRetryMessage(fmt.Sprintf("%s创建订单失败：%s（连续第 %d 次软风控，退避 %dms）", prefix, createErr.Error(), consecutiveSoftBlocks, waitDur.Milliseconds())), checkedAt, waitDur, terminalReached, setWorkerRuntime) {
							return
						}
						continue prepareLoop
					}
					if biliticket.HTTPStatusCode(createErr) == 0 {
						consecutiveSoftBlocks = 0
					}
					if ra := biliticket.HTTPRetryAfter(createErr); ra > 0 {
						honored := minDuration(ra, openingRetryAfterMaxWait)
						if honored > retryAfterWait {
							retryAfterWait = honored
						}
					}
					createFailedMessage = prefix + "创建订单失败：" + createErr.Error()
					continue
				}
				if result.Code == 100079 {
					handleDuplicate()
					return
				}
				if result.OrderID == "" {
					createFailedMessage = prefix + "订单接口返回成功，但未返回订单 ID"
					continue
				}
				break
			}
		}

		if result.OrderID == "" {
			if orderCtx.Err() != nil || orderAlreadyClaimed() {
				return
			}
			if createFailedMessage == "" {
				createFailedMessage = prefix + "创建订单失败：未知错误"
			}
			retryWait := interval
			if notOpenFastRetry {
				retryWait = minDuration(interval, openingNotOpenRetryWait)
			} else if !burstHalted && cfg.openingBurstEnabled && time.Since(flowStartedAt) < openingHighDensityWindow {
				retryWait = applyOrderPacingJitter(plan.roundWait, orderPacingJitterFloor)
			}
			if retryAfterWait > retryWait {
				retryWait = retryAfterWait
			}
			if !m.retryConcurrentRunError(orderCtx, formatRetryMessage(createFailedMessage), checkedAt, retryWait, terminalReached, setWorkerRuntime) {
				return
			}
			continue
		}

		orderMsg := fmt.Sprintf("%s订单创建成功（订单号 %s），正在获取支付二维码。", prefix, result.OrderID)
		if !claimOrder(result.OrderID, orderMsg, checkedAtText()) {
			return
		}
		// Use parentCtx (NOT orderCtx, which was canceled to stop sibling workers) to fetch pay params.
		payParam, ok := m.waitForConcurrentPayParam(parentCtx, result.OrderID, cookie, interval, deadlineExceeded, deadlineStatus, payParamDeadlineMessage, deadlineLevel, proxyRuntime, superRuntime, prefix, terminalReached, setWorkerRuntime, finishTerminal)
		if !ok {
			return
		}
		finishSuccess(result.OrderID, payParam, checkedAtText())
		return
	}
}

func (m *Manager) retryConcurrentRunError(ctx context.Context, message string, checkedAt string, interval time.Duration, terminalReached func() bool, setWorkerRuntime func(string, string, string) bool) bool {
	if ctx.Err() != nil || terminalReached() {
		return false
	}
	if !setWorkerRuntime(message, "warn", checkedAt) {
		return false
	}
	return m.wait(ctx, interval)
}

func (m *Manager) waitForConcurrentPayParam(ctx context.Context, orderID string, cookie string, interval time.Duration, deadlineExceeded func() bool, deadlineStatus string, deadlineMessage string, deadlineLevel string, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, prefix string, terminalReached func() bool, setWorkerRuntime func(string, string, string) bool, finishTerminal func(string, string, string)) (biliticket.PayParamResult, bool) {
	for {
		if ctx.Err() != nil || terminalReached() {
			return biliticket.PayParamResult{}, false
		}
		if deadlineExceeded != nil && deadlineExceeded() {
			finishTerminal(deadlineStatus, deadlineMessage, deadlineLevel)
			return biliticket.PayParamResult{}, false
		}
		payParam, err := m.orderTicketClient(proxyRuntime, superRuntime).GetPayParam(ctx, orderID, cookie)
		if err == nil {
			return payParam, true
		}
		if !m.retryConcurrentRunError(ctx, formatRetryMessage(prefix+"订单创建成功，但获取支付二维码失败："+err.Error()), checkedAtText(), interval, terminalReached, setWorkerRuntime) {
			return biliticket.PayParamResult{}, false
		}
	}
}

type orderAttemptResult int

const (
	orderAttemptRetryDetection orderAttemptResult = iota
	orderAttemptFinished
	orderAttemptStopped
)

func (m *Manager) runRestockOrderAttempt(ctx context.Context, taskID int64, cookie string, deadlineExceeded func() bool, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, initialTask model.Task, timeOffset time.Duration) orderAttemptResult {
	var streak int
	return m.runRestockOrderAttemptWithStreak(ctx, taskID, cookie, deadlineExceeded, proxyRuntime, superRuntime, initialTask, timeOffset, &streak)
}

func (m *Manager) runRestockOrderAttemptWithStreak(ctx context.Context, taskID int64, cookie string, deadlineExceeded func() bool, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, initialTask model.Task, timeOffset time.Duration, softBlockStreak *int) orderAttemptResult {
	release, ok := acquireUIDOrderTurn(ctx, cookie, uidDefaultMinSpacing)
	if !ok {
		return orderAttemptStopped
	}
	defer release()
	return m.runOrderAttemptWithStreak(ctx, taskID, cookie, deadlineExceeded, proxyRuntime, superRuntime, restockCreateAttemptsAfterDetection, initialTask, timeOffset, softBlockStreak)
}

func (m *Manager) runOrderAttempt(ctx context.Context, taskID int64, cookie string, deadlineExceeded func() bool, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, maxCreateAttempts int, initialTask model.Task, timeOffset time.Duration) orderAttemptResult {
	var streak int
	return m.runOrderAttemptWithStreak(ctx, taskID, cookie, deadlineExceeded, proxyRuntime, superRuntime, maxCreateAttempts, initialTask, timeOffset, &streak)
}

func (m *Manager) runOrderAttemptWithStreak(ctx context.Context, taskID int64, cookie string, deadlineExceeded func() bool, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, maxCreateAttempts int, initialTask model.Task, timeOffset time.Duration, softBlockStreak *int) orderAttemptResult {
	if maxCreateAttempts <= 0 {
		maxCreateAttempts = createOrderAttemptsPerPrepare
	}
	if softBlockStreak == nil {
		var local int
		softBlockStreak = &local
	}
	totalCreateAttempts := 0
	cachedTask := initialTask
	restockRateLimitedDomains := make(map[string]struct{})
	var (
		activePrepared        biliticket.OrderPrepareResult
		activePreparedAt      time.Time
		activePreparedBaseURL string
		activePreparedBatches int
	)
	clearActivePrepared := func() {
		activePrepared = biliticket.OrderPrepareResult{}
		activePreparedAt = time.Time{}
		activePreparedBaseURL = ""
		activePreparedBatches = 0
	}

prepareLoop:
	for {
		if ctx.Err() != nil {
			return orderAttemptStopped
		}
		if totalCreateAttempts >= maxCreateAttempts {
			m.setRuntimeWithCheckedAt(taskID, "running", formatReturnToDetectMessage(fmt.Sprintf("已连续尝试 %d 次下单仍未成功", maxCreateAttempts)), "warn", checkedAtText())
			return orderAttemptRetryDetection
		}
		if deadlineExceeded != nil && deadlineExceeded() {
			m.setRuntime(taskID, "failed", "已超过任务结束时间，停止检测。", "warn")
			return orderAttemptStopped
		}

		latestTask := cachedTask
		if latestTask.ID == 0 {
			var err error
			latestTask, err = m.store.GetTask(context.Background(), taskID)
			if err != nil {
				return orderAttemptStopped
			}
			cachedTask = latestTask
		}
		checkedAt := checkedAtText()

		client := m.orderTicketClientWithOffset(proxyRuntime, superRuntime, timeOffset)
		currentBaseURL := ""
		if superRuntime != nil {
			currentBaseURL = superRuntime.currentBaseURL()
		}
		reusingPrepared := activePrepared.Token != "" &&
			activePreparedBaseURL == currentBaseURL &&
			time.Since(activePreparedAt) < preparedTokenMaxReuseAge &&
			activePreparedBatches < preparedTokenMaxReuseBatches

		var prepared biliticket.OrderPrepareResult
		if reusingPrepared {
			prepared = activePrepared
		} else {
			prepareCtx, cancelPrepare := context.WithTimeout(ctx, restockPrepareTimeout)
			var err error
			prepared, err = client.PrepareOrder(prepareCtx, latestTask, cookie)
			cancelPrepare()
			if err != nil {
				clearActivePrepared()
				if biliticket.HTTPStatusCode(err) == http.StatusPreconditionFailed {
					if proxyRuntime == nil {
						cooldown := recordDirectEgress412()
						if cooldown <= 0 {
							cooldown = restock412BackoffWait
						}
						m.setRuntimeWithCheckedAt(taskID, "running", fmt.Sprintf("订单准备失败：HTTP 412（直连 IP 不切域名，跨端口静默退避 %ds 后返回检测）。", int((cooldown+time.Second-1)/time.Second)), "warn", checkedAt)
						if !m.wait(ctx, cooldown) {
							return orderAttemptStopped
						}
						return orderAttemptRetryDetection
					}
					if superRuntime != nil {
						superRuntime.mark412Cooldown(superMode412CooldownDuration)
						if switched, reason, from, to := switchSuperModeRuntimeForMode(superRuntime, biliticket.OrderCreateResult{}, err, true); switched {
							m.setRuntimeWithCheckedAt(taskID, "running", superModeSwitchMessage(reason, from, to), "warn", checkedAt)
							continue prepareLoop
						}
					}
					if proxyRuntime != nil && len(proxyRuntime.nodes) > 1 {
						if switchErr := proxyRuntime.switchNext(ctx, "prepare HTTP 412"); switchErr == nil {
							m.setRuntimeWithCheckedAt(taskID, "running", "订单准备触发 412，已切换下一个代理节点重试。", "warn", checkedAt)
							continue prepareLoop
						}
					}
					m.setRuntimeWithCheckedAt(taskID, "running", fmt.Sprintf("订单准备失败：HTTP 412（当前IP/全域名均受限，保护性退避 %ds 后返回检测）。", int(restock412BackoffWait.Seconds())), "warn", checkedAt)
					if !m.wait(ctx, restock412BackoffWait) {
						return orderAttemptStopped
					}
					return orderAttemptRetryDetection
				}
				if isPrepareNotOpenYet(err) {
					notOpenWait := openingNotOpenRetryWait
					m.appendTaskLogAsync(taskID, "info", fmt.Sprintf("回流准备订单提示未开售，%dms 后快速重试：%s", notOpenWait.Milliseconds(), err.Error()))
					if !m.wait(ctx, notOpenWait) {
						return orderAttemptStopped
					}
					continue prepareLoop
				}
				if errors.Is(err, context.DeadlineExceeded) && superRuntime != nil {
					from := superRuntime.currentLabel()
					if superRuntime.switchNext() {
						m.setRuntimeWithCheckedAt(taskID, "running", fmt.Sprintf("回流准备订单超时，已切换备用域名：%s -> %s，重试。", from, superRuntime.currentLabel()), "warn", checkedAt)
						continue prepareLoop
					}
				}
				m.setRuntimeWithCheckedAt(taskID, "running", formatReturnToDetectMessage("订单准备失败："+err.Error()), "warn", checkedAt)
				return orderAttemptRetryDetection
			}
			if proxyRuntime == nil {
				clearDirectEgress412()
			}
			activePrepared = prepared
			activePreparedAt = time.Now()
			activePreparedBaseURL = currentBaseURL
			activePreparedBatches = 0
		}

		remainingAttempts := maxCreateAttempts - totalCreateAttempts
		if remainingAttempts > createOrderAttemptsPerPrepare {
			remainingAttempts = createOrderAttemptsPerPrepare
		}
		activePreparedBatches++
		rateLimitStop := 0
		if superRuntime != nil {
			rateLimitStop = superModeRateLimitSwitchThreshold
		}
		outcome := m.runStaggeredCreateBatchWithOptions(ctx, client, latestTask, cookie, prepared, remainingAttempts, restockCreatePacing, restockCreateMaxInFlight, deadlineExceeded, staggeredCreateOptions{
			reusePrepared:          reusingPrepared,
			stopOnInventoryMiss:    true,
			attemptTimeout:         openingPhaseACreateTimeout,
			rateLimitStopThreshold: rateLimitStop,
		})
		totalCreateAttempts += outcome.attemptsDispatched
		if outcome.orderID != "" {
			m.recordOrderCreated(taskID, outcome.orderID, fmt.Sprintf("回流订单创建成功，订单号 %s，正在获取支付二维码。", outcome.orderID), checkedAtText())
			interval := restockPollInterval(latestTask)
			payParam, ok := m.waitForPayParam(ctx, taskID, outcome.orderID, cookie, interval, deadlineExceeded, "failed", "已超过任务结束时间，停止获取支付参数。", "warn", proxyRuntime, superRuntime)
			if !ok {
				return orderAttemptStopped
			}
			m.completeOrderSuccess(taskID, outcome.orderID, payParam, checkedAtText())
			return orderAttemptFinished
		}
		if outcome.duplicateOrder {
			dupMsg := "存在重复订单，已停止。"
			if totalCreateAttempts > 0 {
				dupMsg = "检测到重复订单（100079，疑似上一枪已在服务端锁单成功），已停止，请立即打开 B 站会员购【待付款】列表确认支付。"
			}
			m.setRuntime(taskID, "duplicate_order", dupMsg, "warn")
			return orderAttemptStopped
		}
		if outcome.payMoney > 0 {
			clearActivePrepared()
			m.applyPayMoneyUpdate(taskID, latestTask.PayMoney, outcome.payMoney)
			cachedTask.PayMoney = outcome.payMoney
			continue prepareLoop
		}
		if outcome.riskErr != nil {
			clearActivePrepared()
			if isHTTP412Error(outcome.riskResult, outcome.riskErr) {
				if proxyRuntime == nil {
					cooldown := recordDirectEgress412()
					if cooldown <= 0 {
						cooldown = restock412BackoffWait
					}
					m.setRuntimeWithCheckedAt(taskID, "running", fmt.Sprintf("回流下单触发 HTTP 412（直连 IP 不切域名，跨端口静默冷却 %ds 后返回检测）。", int((cooldown+time.Second-1)/time.Second)), "warn", checkedAt)
					if !m.wait(ctx, cooldown) {
						return orderAttemptStopped
					}
					return orderAttemptRetryDetection
				}
				if superRuntime != nil {
					superRuntime.mark412Cooldown(superMode412CooldownDuration)
				}
			}
			if switched, reason, from, to := switchSuperModeRuntimeForMode(superRuntime, outcome.riskResult, outcome.riskErr, proxyRuntime != nil); switched {
				m.setRuntime(taskID, "running", superModeSwitchMessage(reason, from, to), "warn")
				continue prepareLoop
			}
			if m.switchProxyOnRequestError(ctx, taskID, proxyRuntime, outcome.riskErr) {
				continue prepareLoop
			}
			m.setRuntimeWithCheckedAt(taskID, "running", formatRetryMessage(outcome.lastFailedMessage), "warn", checkedAt)
			return orderAttemptRetryDetection
		}
		if outcome.softBlocked {
			clearActivePrepared()
			*softBlockStreak++
			if *softBlockStreak%softBlockCTokenResetStride == 0 {
				client.ResetCTokenSession(latestTask.AccountID, latestTask.ProjectID)
			}
			waitDur := softBlockBackoffWait(*softBlockStreak, restockSoftBlockRetryWait)
			m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("回流下单触发软风控阻塞（%d，连续第 %d 次），保持当前域名退避 %dms。", outcome.softBlockResult.Code, *softBlockStreak, waitDur.Milliseconds()))
			if totalCreateAttempts >= maxCreateAttempts {
				m.setRuntimeWithCheckedAt(taskID, "running", formatReturnToDetectMessage(fmt.Sprintf("已连续尝试 %d 次下单仍未成功", maxCreateAttempts)), "warn", checkedAt)
				return orderAttemptRetryDetection
			}
			if !m.wait(ctx, waitDur) {
				return orderAttemptStopped
			}
			continue prepareLoop
		}
		if outcome.reachedHTTP200 {
			*softBlockStreak = 0
			if proxyRuntime == nil {
				clearDirectEgress412()
			}
		}
		if outcome.inventoryMisses >= restockInventoryMissLimit || outcome.lastResult.Code == 100009 || outcome.lastResult.Code == 219 {
			clearActivePrepared()
			m.setRuntimeWithCheckedAt(taskID, "running", formatReturnToDetectMessage("回流下单时库存已被占用"), "info", checkedAt)
			return orderAttemptRetryDetection
		}
		if outcome.tokenInvalidated || outcome.rateLimitedCount >= superModeRateLimitSwitchThreshold {
			clearActivePrepared()
		}
		if outcome.reachedHTTP200 {
			clear(restockRateLimitedDomains)
		}
		restockCooldownDuration := time.Duration(0)
		if outcome.rateLimitedCount > 0 {
			if superRuntime != nil {
				restockRateLimitedDomains[currentBaseURL] = struct{}{}
				if switched, from, to := superRuntime.switchNextHTTPS(); switched {
					clearActivePrepared()
					m.appendTaskLogAsync(taskID, "warn", fmt.Sprintf("回流下单触发 %d 次 429，切换备用域名：%s -> %s。", outcome.rateLimitedCount, from, to))
					if _, alreadyHit := restockRateLimitedDomains[superRuntime.currentBaseURL()]; alreadyHit {
						restockCooldownDuration = restock429CooldownWait
						clear(restockRateLimitedDomains)
					} else {
						restockCooldownDuration = restock429SwitchWait
					}
				} else {
					restockCooldownDuration = restock429CooldownWait
					clear(restockRateLimitedDomains)
				}
			} else {
				restockCooldownDuration = restock429CooldownWait
			}
		}
		if outcome.retryAfter > 0 {
			honored := minDuration(outcome.retryAfter, restockRetryAfterMaxWait)
			if honored > restockCooldownDuration {
				restockCooldownDuration = honored
			}
		}
		if totalCreateAttempts >= maxCreateAttempts {
			m.setRuntimeWithCheckedAt(taskID, "running", formatReturnToDetectMessage(fmt.Sprintf("已连续尝试 %d 次下单仍未成功", maxCreateAttempts)), "warn", checkedAt)
			return orderAttemptRetryDetection
		}
		m.setRuntimeWithCheckedAt(taskID, "running", formatRetryMessage(outcome.lastFailedMessage), "warn", checkedAt)
		if restockCooldownDuration > 0 {
			if !m.wait(ctx, restockCooldownDuration) {
				return orderAttemptStopped
			}
		}
	}
}

func (m *Manager) applyPayMoneyUpdate(taskID int64, oldPayMoney int64, newPayMoney int64) {
	if newPayMoney <= 0 || newPayMoney == oldPayMoney {
		return
	}
	message := fmt.Sprintf("createV2 返回订单金额更新，已将任务金额从 %d 分更新为 %d 分。", oldPayMoney, newPayMoney)
	task, log, err := m.store.SetTaskPayMoney(context.Background(), taskID, newPayMoney, message)
	if err == nil {
		m.publishTaskAndLog(task, log)
	}
}

type taskProxyRuntime struct {
	manager *Manager
	taskID  int64
	group   model.ProxyGroup
	nodes   []model.ProxyNode
	index   int
	client  *biliticket.Client
	pulled  bool
	triedAt time.Time
	fixed   bool
}

type superModeRuntime struct {
	baseURLs      []string
	index         int
	cooldowns     map[string]time.Time
	autoPreferred bool
}

func isConcurrentProxyTask(task model.Task) bool {
	taskMode := model.NormalizeTaskMode(task.TaskMode)
	return task.ProxyGroupID > 0 &&
		model.NormalizeProxyMode(task.ProxyMode) == model.ProxyModeConcurrent &&
		(taskMode == model.TaskModeRush || taskMode == model.TaskModeHybrid)
}

func newSuperModeRuntime(task model.Task) *superModeRuntime {
	if !task.SuperMode {
		return nil
	}
	taskMode := model.NormalizeTaskMode(task.TaskMode)
	if taskMode != model.TaskModeRush && taskMode != model.TaskModeRestock && taskMode != model.TaskModeHybrid {
		return nil
	}
	baseURLs := make([]string, 0, len(superModeBaseURLs))
	for _, baseURL := range superModeBaseURLs {
		baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
		if baseURL != "" {
			baseURLs = append(baseURLs, baseURL)
		}
	}
	if len(baseURLs) < 2 {
		return nil
	}
	autoPreferred := strings.TrimSpace(task.SuperModeBase) == "" || model.NormalizeSuperModeBase(task.SuperModeBase) == model.SuperModeBaseShow
	return &superModeRuntime{
		baseURLs:      baseURLs,
		index:         superModeInitialIndex(task.SuperModeBase, len(baseURLs)),
		cooldowns:     make(map[string]time.Time),
		autoPreferred: autoPreferred,
	}
}

func superModeInitialIndex(base string, baseURLCount int) int {
	base = model.NormalizeSuperModeBase(base)
	if base == "" {
		return 0
	}
	for index, key := range superModeBaseKeys {
		if key == base && index < baseURLCount {
			return index
		}
	}
	return 0
}

func (r *superModeRuntime) clone() *superModeRuntime {
	if r == nil {
		return nil
	}
	baseURLs := append([]string(nil), r.baseURLs...)
	cooldowns := make(map[string]time.Time, len(r.cooldowns))
	for k, v := range r.cooldowns {
		cooldowns[k] = v
	}
	return &superModeRuntime{baseURLs: baseURLs, index: r.index, cooldowns: cooldowns, autoPreferred: r.autoPreferred}
}

func (r *superModeRuntime) currentBaseURL() string {
	if r == nil || len(r.baseURLs) == 0 {
		return ""
	}
	if r.index < 0 || r.index >= len(r.baseURLs) {
		r.index = 0
	}
	return r.baseURLs[r.index]
}

func (r *superModeRuntime) currentLabel() string {
	return superModeBaseLabel(r.currentBaseURL())
}

func (r *superModeRuntime) mark412Cooldown(duration time.Duration) {
	if r == nil || duration <= 0 {
		return
	}
	current := r.currentBaseURL()
	if current == "" {
		return
	}
	if r.cooldowns == nil {
		r.cooldowns = make(map[string]time.Time)
	}
	r.cooldowns[strings.ToLower(current)] = time.Now().Add(duration)
}

func (r *superModeRuntime) isInCooldown(baseURL string, now time.Time) bool {
	if r == nil || len(r.cooldowns) == 0 {
		return false
	}
	until, ok := r.cooldowns[strings.ToLower(strings.TrimSpace(baseURL))]
	return ok && now.Before(until)
}

func (r *superModeRuntime) allHTTPSInCooldown() bool {
	if r == nil || len(r.baseURLs) == 0 {
		return false
	}
	now := time.Now()
	hasHTTPS := false
	for _, baseURL := range r.baseURLs {
		if !strings.HasPrefix(strings.ToLower(baseURL), "https://") {
			continue
		}
		hasHTTPS = true
		if !r.isInCooldown(baseURL, now) {
			return false
		}
	}
	return hasHTTPS
}

func isSlowSuperModeFallback(baseURL string) bool {
	return strings.EqualFold(superModeBaseLabel(baseURL), "www.biligo.com")
}

// reorderByRTT keeps official show.bilibili.com pinned as the primary opening domain
// when the task uses the default SuperMode preference, avoiding pre-sale demotion
// to cross-site alternate domains (www.bilibili.cn / www.biligo.com).
func (r *superModeRuntime) reorderByRTT(summaries []biliticket.EdgeRouteSummary) (bool, string, int64) {
	if r == nil || !r.autoPreferred || len(r.baseURLs) < 2 || len(summaries) == 0 {
		return false, "", 0
	}
	return false, "", 0
}

func (r *superModeRuntime) switchNext() bool {
	if r == nil || len(r.baseURLs) < 2 {
		return false
	}
	now := time.Now()
	total := len(r.baseURLs)
	// Pass 1: prefer fast primary domains (show.bilibili.com <-> www.bilibili.cn).
	for step := 1; step < total; step++ {
		candidate := (r.index + step) % total
		if !isSlowSuperModeFallback(r.baseURLs[candidate]) && !r.isInCooldown(r.baseURLs[candidate], now) {
			r.index = candidate
			return true
		}
	}
	// Pass 2: emergency fallback to slow domains only if all fast domains are unavailable/cooled.
	for step := 1; step < total; step++ {
		candidate := (r.index + step) % total
		if !r.isInCooldown(r.baseURLs[candidate], now) {
			r.index = candidate
			return true
		}
	}
	return false
}

// switchNextHTTPS rotates only across healthy HTTPS endpoints so cookies are
// never sent to a plaintext endpoint or bounced back to a 412-cooled domain.
// Prefers fast primary domains (show.bilibili.com <-> www.bilibili.cn) and keeps
// www.biligo.com strictly as a last-resort fallback.
func (r *superModeRuntime) switchNextHTTPS() (bool, string, string) {
	if r == nil || len(r.baseURLs) < 2 {
		return false, "", ""
	}
	now := time.Now()
	from := r.currentLabel()
	total := len(r.baseURLs)
	// Pass 1: fast primary HTTPS domains only.
	for step := 1; step < total; step++ {
		candidate := (r.index + step) % total
		if strings.HasPrefix(strings.ToLower(r.baseURLs[candidate]), "https://") &&
			!isSlowSuperModeFallback(r.baseURLs[candidate]) &&
			!r.isInCooldown(r.baseURLs[candidate], now) {
			r.index = candidate
			return true, from, r.currentLabel()
		}
	}
	// Pass 2: emergency fallback when all fast HTTPS domains are in cooldown.
	for step := 1; step < total; step++ {
		candidate := (r.index + step) % total
		if strings.HasPrefix(strings.ToLower(r.baseURLs[candidate]), "https://") && !r.isInCooldown(r.baseURLs[candidate], now) {
			r.index = candidate
			return true, from, r.currentLabel()
		}
	}
	return false, "", ""
}

func (m *Manager) newTaskProxyRuntime(ctx context.Context, taskID int64, task model.Task) (*taskProxyRuntime, error) {
	if task.ProxyGroupID <= 0 {
		return nil, nil
	}
	group, err := m.store.GetProxyGroup(ctx, task.ProxyGroupID)
	if err != nil {
		return nil, err
	}
	runtime := &taskProxyRuntime{
		manager: m,
		taskID:  taskID,
		group:   group,
		index:   -1,
	}
	if group.Type == model.ProxyGroupTypeAPI {
		return runtime, nil
	}
	if err := runtime.reloadNodes(ctx); err != nil {
		return nil, err
	}
	if err := runtime.activateIndex(0); err != nil {
		return nil, err
	}
	m.setRuntime(taskID, "waiting_start", "已启用代理组："+group.Name+"。", "info")
	return runtime, nil
}

func (p *taskProxyRuntime) shouldPull(remaining time.Duration) bool {
	if p == nil || p.group.Type != model.ProxyGroupTypeAPI || p.pulled || remaining > p.pullBefore() {
		return false
	}
	return p.triedAt.IsZero() || time.Since(p.triedAt) >= 10*time.Second
}

func (p *taskProxyRuntime) pullBefore() time.Duration {
	if p == nil || p.group.APIConfig == nil {
		return defaultProxyAPIPullBefore
	}
	raw := strings.TrimSpace(p.group.APIConfig["pullBeforeMinutes"])
	if raw == "" {
		return defaultProxyAPIPullBefore
	}
	minutes, err := strconv.Atoi(raw)
	if err != nil || minutes <= 0 {
		return defaultProxyAPIPullBefore
	}
	return time.Duration(minutes) * time.Minute
}

func (p *taskProxyRuntime) pullTimes() int {
	if p == nil || p.group.APIConfig == nil {
		return model.DefaultProxyAPIPullTimes
	}
	return model.NormalizeProxyAPIPullTimes(p.group.APIConfig["pullTimes"])
}

func (p *taskProxyRuntime) pullAndActivate(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if p.group.Type != model.ProxyGroupTypeAPI {
		return p.ensureReady(ctx)
	}
	if !model.IsSupportedProxyAPIProvider(p.group.APIProvider) {
		return errors.New("API 代理组仅支持快代理私密代理或青果网络")
	}
	p.triedAt = time.Now()
	nodes, err := p.pullAPIProxyNodes(ctx)
	if err != nil {
		_, _ = p.manager.store.SetProxyGroupPullResult(context.Background(), p.group.ID, "error", err.Error())
		return err
	}
	if _, err := p.manager.store.ReplaceAPIProxyNodes(context.Background(), p.group.ID, nodes); err != nil {
		return err
	}
	message := fmt.Sprintf("已拉取 %d 个代理节点。", len(nodes))
	if pullTimes := p.pullTimes(); pullTimes > 1 {
		message = fmt.Sprintf("已完成 %d 次提取，合并 %d 个代理节点。", pullTimes, len(nodes))
	}
	group, err := p.manager.store.SetProxyGroupPullResult(context.Background(), p.group.ID, "success", message)
	if err == nil {
		p.group = group
	}
	p.pulled = true
	if err := p.reloadNodes(ctx); err != nil {
		return err
	}
	return p.activateIndex(0)
}

func (p *taskProxyRuntime) pullAPIProxyNodes(ctx context.Context) ([]model.ProxyNodeInput, error) {
	pullTimes := p.pullTimes()
	nodes := make([]model.ProxyNodeInput, 0)
	seen := make(map[string]struct{})
	var lastErr error

	for success := 1; success <= pullTimes; success++ {
		pulled := false
		for attempt := 1; attempt <= proxyAPIPullMaxAttempts; attempt++ {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			pullTimeout := 15 * time.Second
			if p.group.APIProvider == model.ProxyProviderQingguo {
				pullTimeout = 25 * time.Second
			}
			pullCtx, cancel := context.WithTimeout(ctx, pullTimeout)
			var pulledNodes []model.ProxyNodeInput
			var err error
			if p.group.APIProvider == model.ProxyProviderQingguo {
				pulledNodes, err = pullQingguo(pullCtx, p.group)
			} else {
				pulledNodes, err = pullKuaidailiDPS(pullCtx, p.group)
			}
			cancel()
			if err != nil {
				lastErr = err
				p.manager.setRuntime(p.taskID, "waiting_start", fmt.Sprintf("代理 API 第 %d/%d 次提取失败（尝试 %d/%d）：%s", success, pullTimes, attempt, proxyAPIPullMaxAttempts, err.Error()), "warn")
				continue
			}
			before := len(nodes)
			for _, node := range pulledNodes {
				key := proxyNodeInputDedupKey(node)
				if _, ok := seen[key]; ok {
					continue
				}
				seen[key] = struct{}{}
				nodes = append(nodes, node)
			}
			if pullTimes > 1 {
				p.manager.setRuntime(p.taskID, "waiting_start", fmt.Sprintf("代理 API 第 %d/%d 次提取成功，新增 %d 个代理节点。", success, pullTimes, len(nodes)-before), "info")
			}
			pulled = true
			break
		}
		if !pulled {
			if lastErr != nil {
				return nil, fmt.Errorf("代理 API 第 %d/%d 次提取失败，已尝试 %d 次：%w", success, pullTimes, proxyAPIPullMaxAttempts, lastErr)
			}
			return nil, fmt.Errorf("代理 API 第 %d/%d 次提取失败，已尝试 %d 次", success, pullTimes, proxyAPIPullMaxAttempts)
		}
	}
	if len(nodes) == 0 {
		return nil, errors.New("代理 API 提取成功但未返回代理节点")
	}
	return nodes, nil
}

func proxyNodeInputDedupKey(node model.ProxyNodeInput) string {
	return strings.Join([]string{
		model.NormalizeProxyProtocol(node.Protocol),
		strings.ToLower(strings.TrimSpace(node.Host)),
		strconv.Itoa(node.Port),
		strings.TrimSpace(node.Username),
		strings.TrimSpace(node.Password),
	}, "\x00")
}

func (p *taskProxyRuntime) ensureReady(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if p.client != nil {
		return nil
	}
	if p.group.Type == model.ProxyGroupTypeAPI && !p.pulled {
		if err := p.pullAndActivate(ctx); err != nil {
			return err
		}
		p.manager.setRuntime(p.taskID, "waiting_start", proxyAPIReadyMessage(p.nodes), "info")
		return nil
	}
	if err := p.reloadNodes(ctx); err != nil {
		return err
	}
	return p.activateIndex(0)
}

func (p *taskProxyRuntime) reloadNodes(ctx context.Context) error {
	nodes, err := p.manager.store.ListProxyNodes(ctx, p.group.ID)
	if err != nil {
		return err
	}
	available := make([]model.ProxyNode, 0, len(nodes))
	for _, node := range nodes {
		if node.LastTestStatus == "error" {
			continue
		}
		available = append(available, node)
	}
	if len(available) == 0 {
		available = nodes
	}
	if len(available) == 0 {
		return errors.New("代理组没有节点")
	}
	p.nodes = available
	return nil
}

func (p *taskProxyRuntime) activateIndex(index int) error {
	if p == nil {
		return nil
	}
	if len(p.nodes) == 0 {
		return errors.New("代理组没有节点")
	}
	if index < 0 {
		index = 0
	}
	index = index % len(p.nodes)
	client, err := proxynet.NewHTTPClient(p.nodes[index])
	if err != nil {
		return err
	}
	p.index = index
	p.client = p.manager.ticket.WithHTTPClient(client)
	return nil
}

func (p *taskProxyRuntime) currentNode() model.ProxyNode {
	if p == nil || p.index < 0 || p.index >= len(p.nodes) {
		return model.ProxyNode{}
	}
	return p.nodes[p.index]
}

func (p *taskProxyRuntime) switchNext(ctx context.Context, reason string) error {
	if p == nil {
		return errors.New("任务未启用代理组")
	}
	if p.fixed {
		return errors.New("并发代理线程固定使用当前节点")
	}
	if len(p.nodes) < 2 {
		return errors.New("代理组没有可切换的下一个节点")
	}
	current := p.currentNode()
	if current.ID > 0 && strings.TrimSpace(reason) != "" {
		_, _ = p.manager.store.SetProxyNodeTestResult(context.Background(), current.ID, "error", reason, 0, "")
	}
	next := p.index + 1
	if next >= len(p.nodes) {
		next = 0
	}
	if err := p.activateIndex(next); err != nil {
		if err := p.reloadNodes(ctx); err != nil {
			return err
		}
		return p.activateIndex(0)
	}
	return nil
}

func (m *Manager) ticketClient(proxyRuntime *taskProxyRuntime) *biliticket.Client {
	if proxyRuntime != nil && proxyRuntime.client != nil {
		return proxyRuntime.client
	}
	return m.ticket
}

func (m *Manager) orderTicketClient(proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime) *biliticket.Client {
	return m.orderTicketClientWithOffset(proxyRuntime, superRuntime, 0)
}

func (m *Manager) orderTicketClientWithOffset(proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, timeOffset time.Duration) *biliticket.Client {
	client := m.ticketClient(proxyRuntime)
	if superRuntime != nil {
		client = client.WithShowBaseURL(superRuntime.currentBaseURL())
	}
	if timeOffset != 0 {
		client = client.WithTimeOffset(timeOffset)
	}
	return client
}

func switchSuperModeRuntime(superRuntime *superModeRuntime, result biliticket.OrderCreateResult, err error) (bool, string, string, string) {
	return switchSuperModeRuntimeForMode(superRuntime, result, err, true)
}

func switchSuperModeRuntimeForMode(superRuntime *superModeRuntime, result biliticket.OrderCreateResult, err error, allow412Switch bool) (bool, string, string, string) {
	if superRuntime == nil {
		return false, "", "", ""
	}
	if !allow412Switch && isHTTP412Error(result, err) {
		return false, "", "", ""
	}
	reason := createRiskReason(result, err)
	if reason == "" {
		return false, "", "", ""
	}
	from := superRuntime.currentLabel()
	if !superRuntime.switchNext() {
		return false, "", "", ""
	}
	return true, reason, from, superRuntime.currentLabel()
}

func superModeSwitchMessage(reason string, from string, to string) string {
	if strings.TrimSpace(from) == "" {
		from = "当前域名"
	}
	if strings.TrimSpace(to) == "" {
		to = "下一个域名"
	}
	return fmt.Sprintf("SuperMode 检测到 createV2 返回 %s，已将订单域名从 %s 切换到 %s，重新准备订单。", reason, from, to)
}

func superModeBaseLabel(baseURL string) string {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return ""
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Host == "" {
		return strings.TrimPrefix(strings.TrimPrefix(baseURL, "https://"), "http://")
	}
	return parsed.Host
}

func shouldSwitchProxyForCreateError(result biliticket.OrderCreateResult, err error) bool {
	if isCreateRisk(result, err) {
		return true
	}
	return proxynet.IsRequestError(err)
}

func shouldWaitForNoProxyCreate412(result biliticket.OrderCreateResult, err error, proxyRuntime *taskProxyRuntime) bool {
	return proxyRuntime == nil && (result.Code == 412 || biliticket.HTTPStatusCode(err) == 412)
}

func createErrorRetryInterval(result biliticket.OrderCreateResult, err error, proxyRuntime *taskProxyRuntime, fallback time.Duration) time.Duration {
	if shouldWaitForNoProxyCreate412(result, err, proxyRuntime) {
		return noProxyCreate412RetryWait
	}
	return fallback
}

func isCreateRisk(result biliticket.OrderCreateResult, err error) bool {
	return createRiskReason(result, err) != ""
}

func isCreateRateLimited(result biliticket.OrderCreateResult, err error) bool {
	return result.Code == http.StatusTooManyRequests || biliticket.HTTPStatusCode(err) == http.StatusTooManyRequests
}

func isCreateHardRiskOrAuth(result biliticket.OrderCreateResult) bool {
	return result.Code == 100044 || result.Code == -401
}

func isCreateSoftBlocked(result biliticket.OrderCreateResult) bool {
	switch result.Code {
	case 900001, 900002, 221:
		return true
	default:
		return false
	}
}

func isCreateNotOpenYet(result biliticket.OrderCreateResult) bool {
	switch result.Code {
	case 100041, 80110765:
		return true
	default:
		return false
	}
}

// applyOrderPacingJitter adds ±20% uniform jitter to normal order pacing/retry
// intervals while enforcing a hard minimum floor (e.g. 50ms) so fixed-period
// request spectra are avoided without ever violating safety bounds.
func applyOrderPacingJitter(d time.Duration, floor time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	if floor > 0 && d <= floor {
		return floor
	}
	// Uniform factor in [0.80, 1.20]
	factor := 0.80 + rand.Float64()*0.40
	jittered := time.Duration(float64(d) * factor)
	if floor > 0 && jittered < floor {
		return floor
	}
	return jittered
}

func softBlockBackoffWait(streak int, floor time.Duration) time.Duration {
	var wait time.Duration
	switch {
	case streak <= 1:
		wait = softBlockRetryWaitStep1
	case streak == 2:
		wait = softBlockRetryWaitStep2
	default:
		wait = softBlockRetryWaitStep3
	}
	if floor > wait {
		return floor
	}
	return wait
}

func isPrepareNotOpenYet(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "[100041]") || strings.Contains(msg, "[80110765]")
}

func isPrepareDomainFailoverError(err error) bool {
	return isPrepareDomainFailoverErrorForMode(err, true)
}

func isPrepareDomainFailoverErrorForMode(err error, allow412Switch bool) bool {
	if err == nil {
		return false
	}
	status := biliticket.HTTPStatusCode(err)
	if status == http.StatusPreconditionFailed {
		return allow412Switch
	}
	if status == http.StatusTooManyRequests || status >= 500 {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

func saleStartLaunchTarget(task model.Task, saleStart time.Time, timeOffset time.Duration) time.Time {
	if saleStart.IsZero() {
		return saleStart
	}
	if model.NormalizeTimeSyncStrategy(task.TimeSyncStrategy) == model.TimeSyncStrategyLocal {
		return saleStart
	}
	if saleStart.After(nowWithOffset(timeOffset)) {
		span := saleStartSafetyBufferMax - saleStartSafetyBufferMin
		jitter := time.Duration(0)
		if span > 0 {
			jitter = time.Duration(rand.Int63n(int64(span) + 1))
		}
		return saleStart.Add(saleStartSafetyBufferMin + jitter)
	}
	return saleStart
}

func isHTTP412Error(result biliticket.OrderCreateResult, err error) bool {
	return result.Code == 412 || biliticket.HTTPStatusCode(err) == 412
}

func createAttemptRetryWait(result biliticket.OrderCreateResult, err error, fallback time.Duration, inOpeningBurst bool) time.Duration {
	if isCreateRateLimited(result, err) {
		return minDuration(fallback, openingBurstCreate429RetryWait)
	}
	if inOpeningBurst {
		return minDuration(fallback, openingBurstCreateRetryWait)
	}
	return 0
}

func minDuration(a time.Duration, b time.Duration) time.Duration {
	if a <= 0 {
		return b
	}
	if b <= 0 {
		return a
	}
	if a < b {
		return a
	}
	return b
}

func createRiskReason(result biliticket.OrderCreateResult, err error) string {
	if result.Code == 412 || result.Code == 3 {
		return strconv.FormatInt(result.Code, 10)
	}
	if biliticket.HTTPStatusCode(err) == 412 {
		return "HTTP 412"
	}
	return ""
}

func taskPollInterval(milliseconds int) time.Duration {
	if milliseconds <= 0 {
		return time.Second
	}
	return time.Duration(milliseconds) * time.Millisecond
}

func restockPollInterval(task model.Task) time.Duration {
	if model.NormalizeTaskMode(task.TaskMode) == model.TaskModeHybrid {
		return taskPollInterval(task.RestockPollIntervalMillis)
	}
	return taskPollInterval(task.PollIntervalMillis)
}

func (m *Manager) switchProxyOnRequestError(ctx context.Context, taskID int64, proxyRuntime *taskProxyRuntime, err error) bool {
	if !proxynet.IsRequestError(err) {
		return false
	}
	return m.switchProxy(ctx, taskID, proxyRuntime, "代理请求失败："+err.Error())
}

func (m *Manager) switchProxy(ctx context.Context, taskID int64, proxyRuntime *taskProxyRuntime, reason string) bool {
	if proxyRuntime == nil {
		return false
	}
	if proxyRuntime.fixed {
		return false
	}
	if err := proxyRuntime.switchNext(ctx, reason); err != nil {
		m.setRuntime(taskID, "running", "代理切换失败："+err.Error()+"，继续使用当前节点重试。", "warn")
		return false
	}
	node := proxyRuntime.currentNode()
	m.setRuntime(taskID, "running", fmt.Sprintf("%s，已切换到代理节点 %s。", strings.TrimRight(reason, "。"), proxyNodeLabel(node)), "warn")
	return true
}

func proxyNodeLabel(node model.ProxyNode) string {
	name := strings.TrimSpace(node.Name)
	if name != "" {
		return name
	}
	if node.Host != "" && node.Port > 0 {
		return proxyNodeAddress(node)
	}
	return "未知节点"
}

func proxyNodeAddress(node model.ProxyNode) string {
	if node.Host != "" && node.Port > 0 {
		return fmt.Sprintf("%s:%d", node.Host, node.Port)
	}
	return "未知地址"
}

func proxyAPIReadyMessage(nodes []model.ProxyNode) string {
	if len(nodes) == 0 {
		return "代理 API 拉取完成，但未准备代理节点。"
	}
	labels := make([]string, 0, len(nodes))
	for _, node := range nodes {
		labels = append(labels, proxyNodeAddress(node))
	}
	return fmt.Sprintf("代理 API 拉取完成，已准备 %d 个代理节点：%s。", len(nodes), strings.Join(labels, "、"))
}

func (m *Manager) retryRunError(ctx context.Context, taskID int64, message string, checkedAt string, interval time.Duration) bool {
	m.setRuntimeWithCheckedAt(taskID, "running", formatRetryMessage(message), "warn", checkedAt)
	return m.wait(ctx, interval)
}

func (m *Manager) waitForPayParam(ctx context.Context, taskID int64, orderID string, cookie string, interval time.Duration, deadlineExceeded func() bool, deadlineStatus string, deadlineMessage string, deadlineLevel string, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime) (biliticket.PayParamResult, bool) {
	for {
		if ctx.Err() != nil {
			return biliticket.PayParamResult{}, false
		}
		if deadlineExceeded != nil && deadlineExceeded() {
			m.setRuntime(taskID, deadlineStatus, deadlineMessage, deadlineLevel)
			return biliticket.PayParamResult{}, false
		}
		payParam, err := m.orderTicketClient(proxyRuntime, superRuntime).GetPayParam(ctx, orderID, cookie)
		if err == nil {
			return payParam, true
		}
		if m.switchProxyOnRequestError(ctx, taskID, proxyRuntime, err) {
			continue
		}
		if !m.retryRunError(ctx, taskID, "订单创建成功，但获取支付二维码失败："+err.Error(), checkedAtText(), interval) {
			return biliticket.PayParamResult{}, false
		}
	}
}

func checkedAtText() string {
	return time.Now().Format(time.RFC3339Nano)
}

func formatRetryMessage(message string) string {
	message = strings.TrimRight(strings.TrimSpace(message), "。")
	if message == "" {
		message = "运行异常"
	}
	return message + "，继续重试。"
}

func formatReturnToDetectMessage(message string) string {
	message = strings.TrimRight(strings.TrimSpace(message), "。")
	if message == "" {
		message = "运行异常"
	}
	return message + "，返回票种检测。"
}

func (m *Manager) setRuntime(taskID int64, status string, message string, level string) {
	m.setRuntimeWithCheckedAt(taskID, status, message, level, "")
}

func (m *Manager) setRuntimeWithCheckedAt(taskID int64, status string, message string, level string, checkedAt string) {
	task, log, err := m.store.SetTaskRuntime(context.Background(), taskID, model.TaskRuntimeUpdate{
		Status:        status,
		LastMessage:   message,
		LastCheckedAt: checkedAt,
	}, level)
	if err == nil {
		m.publishTaskAndLog(task, log)
	}
}

func (m *Manager) publishTaskAndLog(task model.Task, log model.TaskLog) {
	if m.hub == nil {
		return
	}
	m.publishTask(task)
	m.publishLog(log)
}

func (m *Manager) publishTask(task model.Task) {
	if m.hub != nil {
		m.hub.Publish("task.updated", task)
	}
}

func (m *Manager) publishLog(log model.TaskLog) {
	if m.hub != nil && log.ID > 0 {
		m.hub.Publish("log.created", log)
	}
}

func (m *Manager) notifyTaskSuccess(task model.Task) {
	if m.notifier != nil {
		m.notifier.SendTaskSuccess(context.Background(), task)
	}
}

func (m *Manager) appendTaskLogAsync(taskID int64, level string, message string) {
	if m.store == nil || taskID <= 0 || strings.TrimSpace(message) == "" {
		return
	}
	m.store.AddTaskLogQueued(taskID, level, message, func(log model.TaskLog) {
		m.publishLog(log)
	})
}

func (m *Manager) wait(ctx context.Context, duration time.Duration) bool {
	if duration <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (m *Manager) waitUntilSaleStart(ctx context.Context, taskID int64, saleStart time.Time, timeOffset time.Duration, proxyRuntime *taskProxyRuntime, hotProjectCheck func() bool, warmupEnabled bool) bool {
	_, _, _, ok := m.waitUntilSaleStartPrepared(ctx, taskID, model.Task{TimeSyncStrategy: model.TimeSyncStrategyLocal}, "", saleStart, timeOffset, proxyRuntime, nil, func(_ context.Context, current model.Task) (model.Task, bool) {
		if hotProjectCheck == nil {
			return current, true
		}
		return current, hotProjectCheck()
	}, warmupEnabled)
	return ok
}

func (m *Manager) waitUntilSaleStartPrepared(ctx context.Context, taskID int64, task model.Task, cookie string, saleStart time.Time, timeOffset time.Duration, proxyRuntime *taskProxyRuntime, superRuntime *superModeRuntime, hotProjectCheck func(context.Context, model.Task) (model.Task, bool), warmupEnabled bool) (time.Duration, model.Task, string, bool) {
	nextReportAt := time.Now().Add(saleStartWaitReportInterval)
	hotProjectChecked := false
	cookieEnriched := false
	warmedUp := false
	warmedUpAt := time.Time{}
	resynced := false
	keepAliveSent := false
	syncedAt, _ := time.Parse(time.RFC3339, strings.TrimSpace(task.TimeSyncedAt))
	useBilibiliTime := model.NormalizeTimeSyncStrategy(task.TimeSyncStrategy) != model.TimeSyncStrategyLocal
	var monotonicTarget time.Time

	for {
		var remaining time.Duration
		if !monotonicTarget.IsZero() {
			remaining = time.Until(monotonicTarget)
		} else {
			remaining = saleStart.Sub(nowWithOffset(timeOffset))
			if remaining > 0 && remaining <= saleStartResyncBefore && (!useBilibiliTime || resynced || (!syncedAt.IsZero() && time.Since(syncedAt) < saleStartResyncMinAge)) {
				// Anchor final countdown to Go's monotonic clock so macOS NTP wall-clock jumps cannot shift launch.
				monotonicTarget = time.Now().Add(remaining)
			}
		}
		if remaining <= 0 {
			if !cookieEnriched && m.shouldEnrichTaskCookie(cookie) {
				bgCookie := cookie
				accountID := task.AccountID
				go func() {
					enrichCtx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
					defer cancel()
					_ = m.maybeEnrichTaskCookie(enrichCtx, taskID, accountID, bgCookie, proxyRuntime)
				}()
			}
			return timeOffset, task, cookie, true
		}
		if ctx.Err() != nil {
			return timeOffset, task, cookie, false
		}
		if !hotProjectChecked && remaining <= hotProjectCheckBefore {
			hotProjectChecked = true
			if hotProjectCheck != nil {
				checkTimeout := preSaleStepTimeout(remaining, 10*time.Second, 200*time.Millisecond, 15*time.Second)
				checkCtx, cancel := context.WithTimeout(ctx, checkTimeout)
				updatedTask, ok := hotProjectCheck(checkCtx, task)
				cancel()
				task = updatedTask
				if !ok && ctx.Err() != nil {
					return timeOffset, task, cookie, false
				}
			}
			continue
		}
		if proxyRuntime != nil && proxyRuntime.shouldPull(remaining) {
			pullTimeout := preSaleStepTimeout(remaining, 10*time.Second, 500*time.Millisecond, 20*time.Second)
			pullCtx, cancel := context.WithTimeout(ctx, pullTimeout)
			err := proxyRuntime.pullAndActivate(pullCtx)
			cancel()
			if ctx.Err() != nil {
				return timeOffset, task, cookie, false
			}
			if err != nil {
				m.setRuntime(taskID, "waiting_start", "代理 API 拉取失败："+err.Error(), "warn")
			} else {
				m.setRuntime(taskID, "waiting_start", proxyAPIReadyMessage(proxyRuntime.nodes), "info")
			}
			continue
		}
		if !cookieEnriched && remaining <= saleStartWarmupBefore && remaining > 5*time.Second {
			cookieEnriched = true
			if m.shouldEnrichTaskCookie(cookie) {
				if proxyRuntime != nil && !isConcurrentProxyTask(task) {
					_ = proxyRuntime.ensureReady(ctx)
				}
				enrichTimeout := preSaleStepTimeout(remaining, 5*time.Second, 400*time.Millisecond, 2500*time.Millisecond)
				enrichCtx, cancel := context.WithTimeout(ctx, enrichTimeout)
				cookie = m.maybeEnrichTaskCookie(enrichCtx, taskID, task.AccountID, cookie, proxyRuntime)
				cancel()
				if ctx.Err() != nil {
					return timeOffset, task, cookie, false
				}
			}
		}
		if warmupEnabled && !warmedUp && remaining <= saleStartWarmupBefore {
			warmedUp = true
			if proxyRuntime != nil {
				if err := proxyRuntime.ensureReady(ctx); err != nil {
					m.setRuntime(taskID, "failed", "预热前准备代理失败："+err.Error(), "error")
					return timeOffset, task, cookie, false
				}
			}
			warmupTimeout := preSaleStepTimeout(remaining, 10*time.Second, 300*time.Millisecond, 12*time.Second)
			warmupCtx, cancel := context.WithTimeout(ctx, warmupTimeout)
			m.warmupShowBeforeSaleStart(warmupCtx, taskID, task, cookie, proxyRuntime, superRuntime)
			cancel()
			if ctx.Err() != nil {
				return timeOffset, task, cookie, false
			}
			warmedUpAt = time.Now()
			continue
		}
		if useBilibiliTime && !resynced && remaining <= saleStartResyncBefore && remaining > 3*time.Second {
			resynced = true
			if syncedAt.IsZero() || time.Since(syncedAt) >= saleStartResyncMinAge {
				resyncTimeout := preSaleStepTimeout(remaining, 3*time.Second, time.Second, 5*time.Second)
				resyncCtx, cancel := context.WithTimeout(ctx, resyncTimeout)
				updatedTask, newOffset, ok := m.resyncTaskTimeBeforeSaleStart(resyncCtx, task, timeOffset)
				cancel()
				if ctx.Err() != nil {
					return timeOffset, task, cookie, false
				}
				if ok {
					task = updatedTask
					timeOffset = newOffset
					syncedAt = time.Now()
					if freshRemaining := saleStart.Sub(nowWithOffset(timeOffset)); freshRemaining > 0 {
						monotonicTarget = time.Now().Add(freshRemaining)
					} else {
						monotonicTarget = time.Now()
					}
				}
				continue
			}
		}
		if warmupEnabled && warmedUp && !keepAliveSent && remaining <= saleStartKeepAliveBefore && remaining > 1500*time.Millisecond {
			keepAliveSent = true
			if !warmedUpAt.IsZero() && time.Since(warmedUpAt) >= saleStartKeepAliveMinWarmupGap {
				keepAliveTimeout := preSaleStepTimeout(remaining, time.Second, 500*time.Millisecond, 2*time.Second)
				keepAliveCtx, cancel := context.WithTimeout(ctx, keepAliveTimeout)
				m.keepAliveShowBeforeSaleStart(keepAliveCtx, proxyRuntime, superRuntime)
				cancel()
				if ctx.Err() != nil {
					return timeOffset, task, cookie, false
				}
				continue
			}
		}
		if remaining > saleStartQuietLogThreshold {
			now := time.Now()
			if !now.Before(nextReportAt) {
				m.setRuntime(taskID, "waiting_start", "等待起售中，距离起售还有 "+formatRemaining(remaining)+"。", "info")
				nextReportAt = now.Add(saleStartWaitReportInterval)
			}
		}
		waitFor := remaining
		if remaining > saleStartPreciseWaitThreshold && waitFor > saleStartWaitTick {
			waitFor = saleStartWaitTick
		}
		if !m.wait(ctx, waitFor) {
			return timeOffset, task, cookie, false
		}
	}
}

func (m *Manager) shouldEnrichTaskCookie(cookie string) bool {
	if m == nil || m.ticket == nil || !m.ticket.SupportsNativeHTTPS() || strings.TrimSpace(cookie) == "" {
		return false
	}
	needBuvid, needTicket := biliauth.NeedsBrowserCookieEnrichment(cookie, time.Now())
	return needBuvid || needTicket
}

func (m *Manager) maybeEnrichTaskCookie(ctx context.Context, taskID int64, accountID int64, cookie string, proxyRuntime *taskProxyRuntime) string {
	if !m.shouldEnrichTaskCookie(cookie) {
		return cookie
	}
	var transportClient *http.Client
	if proxyRuntime != nil && proxyRuntime.client != nil {
		transportClient = proxyRuntime.client.HTTPClient()
	} else if m.ticket != nil {
		transportClient = m.ticket.HTTPClient()
	}
	enriched, changed := biliauth.EnrichBrowserCookieWithHTTPClient(ctx, transportClient, cookie)
	if !changed || strings.TrimSpace(enriched) == "" {
		return cookie
	}
	if accountID > 0 && m.store != nil {
		_ = m.store.UpdateAccountCookieValue(context.Background(), accountID, enriched)
	}
	if taskID > 0 {
		m.appendTaskLogAsync(taskID, "info", "会话信誉预检完成：已按官方浏览器流程补齐缺失的安全票据（bili_ticket / buvid3-4）。")
	}
	return enriched
}

func preSaleStepTimeout(remaining time.Duration, reserve time.Duration, minBudget time.Duration, maxBudget time.Duration) time.Duration {
	budget := remaining - reserve
	if budget < minBudget {
		budget = remaining - 100*time.Millisecond
	}
	if budget < minBudget {
		budget = minBudget
	}
	if maxBudget > 0 && budget > maxBudget {
		budget = maxBudget
	}
	return budget
}

func (m *Manager) refreshHotProjectBeforeSaleStart(ctx context.Context, taskID int64, task model.Task, cookie string) (model.Task, bool) {
	if m.ticket == nil {
		return task, true
	}

	m.setRuntime(taskID, "waiting_start", fmt.Sprintf("开票前 5 分钟开始校验 hot_project 状态，当前本地状态为 %t。", task.IsHotProject), "info")
	var lastErr error
	for attempt := 1; attempt <= hotProjectCheckAttempts; attempt++ {
		if ctx.Err() != nil {
			lastErr = ctx.Err()
			break
		}
		isHotProject, err := m.ticket.FetchProjectHotProject(ctx, task.ProjectID, cookie)
		if err == nil {
			if isHotProject == task.IsHotProject {
				m.setRuntime(taskID, "waiting_start", fmt.Sprintf("开票前 hot_project 状态校验完成，远端状态与本地一致：%t。", isHotProject), "info")
				return task, true
			}
			message := fmt.Sprintf("开票前检测到 hot_project 状态从 %t 变为 %t，已更新任务并重新下发。", task.IsHotProject, isHotProject)
			updated, log, err := m.store.SetTaskHotProject(context.Background(), taskID, isHotProject, message)
			if err != nil {
				m.setRuntime(taskID, "waiting_start", "更新 hot_project 状态失败："+err.Error()+"，继续使用本地状态。", "warn")
				return task, true
			}
			m.publishTaskAndLog(updated, log)
			return updated, true
		}
		lastErr = err
		if attempt < hotProjectCheckAttempts && !m.wait(ctx, hotProjectCheckRetryInterval) {
			break
		}
	}

	message := fmt.Sprintf("开票前 hot_project 状态校验连续失败 %d 次，继续使用本地状态。", hotProjectCheckAttempts)
	if lastErr != nil {
		message += "最后错误：" + lastErr.Error()
	}
	m.setRuntime(taskID, "waiting_start", message, "warn")
	return task, true
}

// 预热主域名连接与 Cookie（避免开售瞬间在 PrepareOrder 热路径阻塞，同时杜绝多节点探测风暴）
func (m *Manager) warmupShowBeforeSaleStart(ctx context.Context, taskID int64, task model.Task, cookie string, proxyRuntime *taskProxyRuntime, _ *superModeRuntime) {
	if m.ticket == nil {
		return
	}
	client := m.ticketClient(proxyRuntime)
	message := fmt.Sprintf("距离起售不足 %d 秒，开始预热主域名抢票连接。", int(saleStartWarmupBefore.Seconds()))
	m.setRuntime(taskID, "waiting_start", message, "info")
	if err := client.WarmupShow(ctx, saleStartWarmupRequestCount); err != nil {
		m.setRuntime(taskID, "waiting_start", "预热抢票连接失败："+err.Error(), "warn")
	} else {
		m.setRuntime(taskID, "waiting_start", fmt.Sprintf("预热完成，已发送 %d 个主域名 HEAD 请求。", saleStartWarmupRequestCount), "info")
	}
	if ctx.Err() == nil && task.IsHotProject && strings.TrimSpace(cookie) != "" {
		client.WarmupOrderCookies(ctx, task, cookie)
	}
}

func (m *Manager) keepAliveShowBeforeSaleStart(ctx context.Context, proxyRuntime *taskProxyRuntime, _ *superModeRuntime) {
	if m.ticket == nil || ctx.Err() != nil {
		return
	}
	client := m.ticketClient(proxyRuntime)
	_ = client.WarmupShow(ctx, 1)
}

func portTimeSyncStatusFromResult(result timesync.Result) PortTimeSyncStatus {
	if result.SyncedAt.IsZero() {
		return PortTimeSyncStatus{}
	}
	source := strings.TrimSpace(result.Source)
	if source == "" {
		source = "bilibili"
	}
	return PortTimeSyncStatus{
		Synced:              true,
		Source:              source,
		OffsetMillis:        result.OffsetMillis,
		MinRTTMillis:        result.MinRTTMillis,
		AverageRTTMillis:    result.AverageRTTMillis,
		AveragedSampleCount: result.AveragedSampleCount,
		TotalSampleCount:    result.TotalSampleCount,
		SyncedAt:            result.SyncedAt.Format(time.RFC3339),
	}
}

func (m *Manager) cachedPortClock(maxAge time.Duration) (timesync.Result, bool) {
	m.portClockMu.Lock()
	defer m.portClockMu.Unlock()
	if m.portClock.SyncedAt.IsZero() || maxAge <= 0 || time.Since(m.portClock.SyncedAt) > maxAge {
		return timesync.Result{}, false
	}
	return m.portClock, true
}

func (m *Manager) storePortClock(result timesync.Result) {
	if result.SyncedAt.IsZero() {
		result.SyncedAt = time.Now()
	}
	m.portClockMu.Lock()
	m.portClock = result
	m.portClockMu.Unlock()
}

func (m *Manager) PortTimeSyncStatus() PortTimeSyncStatus {
	m.portClockMu.Lock()
	defer m.portClockMu.Unlock()
	return portTimeSyncStatusFromResult(m.portClock)
}

func (m *Manager) SyncPortTime(ctx context.Context) (PortTimeSyncStatus, error) {
	if m.timeSync == nil {
		return PortTimeSyncStatus{}, errors.New("时间同步器未初始化")
	}
	result, err := m.performTimeSync(ctx)
	if err != nil {
		return PortTimeSyncStatus{}, err
	}
	m.storePortClock(result)
	return portTimeSyncStatusFromResult(result), nil
}

func (m *Manager) performTimeSync(ctx context.Context) (timesync.Result, error) {
	if precise, ok := m.timeSync.(PreciseTimeSynchronizer); ok {
		return precise.SyncPrecise(ctx)
	}
	return m.timeSync.Sync(ctx)
}

func (m *Manager) resyncTaskTimeBeforeSaleStart(ctx context.Context, task model.Task, previousOffset time.Duration) (model.Task, time.Duration, bool) {
	if m.timeSync == nil {
		return task, previousOffset, false
	}
	result, reused := m.cachedPortClock(portClockReuseMaxAge)
	if !reused {
		var err error
		result, err = m.performTimeSync(ctx)
		if err != nil {
			if m.store != nil && task.ID > 0 {
				m.setRuntime(task.ID, "waiting_start", "开售前二次校时失败，继续沿用上次偏移："+err.Error(), "warn")
			}
			return task, previousOffset, false
		}
		m.storePortClock(result)
	}
	newOffset := time.Duration(result.OffsetMillis) * time.Millisecond
	driftMillis := result.OffsetMillis - previousOffset.Milliseconds()
	sourceLabel := "哔哩哔哩时间"
	if strings.EqualFold(result.Source, "ntp") {
		sourceLabel = "NTP 兜底时间"
	}
	reuseNote := ""
	if reused {
		reuseNote = "（复用本端口最新校时）"
	}
	message := fmt.Sprintf(
		"开售前二次精准校时完成%s：%s offset=%+dms（较上次修正 %+dms），最低RTT=%dms，最低%d次平均RTT=%dms。",
		reuseNote,
		sourceLabel,
		result.OffsetMillis,
		driftMillis,
		result.MinRTTMillis,
		result.AveragedSampleCount,
		result.AverageRTTMillis,
	)
	if m.store != nil && task.ID > 0 {
		strategy := model.NormalizeTimeSyncStrategy(task.TimeSyncStrategy)
		updated, log, saveErr := m.store.SetTaskTimeSync(context.Background(), task.ID, strategy, result.OffsetMillis, result.SyncedAt.Format(time.RFC3339), message)
		if saveErr == nil {
			m.publishTaskAndLog(updated, log)
			return updated, newOffset, true
		}
	}
	task.TimeOffsetMillis = result.OffsetMillis
	task.TimeSyncedAt = result.SyncedAt.Format(time.RFC3339)
	return task, newOffset, true
}

func (m *Manager) syncTaskTime(ctx context.Context, task model.Task) (model.Task, error) {
	strategy := model.NormalizeTimeSyncStrategy(task.TimeSyncStrategy)
	if strategy == model.TimeSyncStrategyLocal {
		message := "时间同步策略：本地时间，offset=+0ms。"
		updated, log, err := m.store.SetTaskTimeSync(ctx, task.ID, strategy, 0, time.Now().Format(time.RFC3339), message)
		if err == nil {
			m.publishTaskAndLog(updated, log)
		}
		return updated, err
	}

	result, reused := m.cachedPortClock(portClockReuseMaxAge)
	if !reused {
		var err error
		result, err = m.performTimeSync(ctx)
		if err != nil {
			updated, log, setErr := m.store.SetTaskRuntime(ctx, task.ID, model.TaskRuntimeUpdate{
				Status:      "failed",
				LastMessage: "时间同步失败：" + err.Error(),
			}, "error")
			if setErr == nil {
				m.publishTaskAndLog(updated, log)
			}
			return model.Task{}, err
		}
		m.storePortClock(result)
	}

	sourceLabel := "哔哩哔哩时间"
	if strings.EqualFold(result.Source, "ntp") {
		sourceLabel = "NTP 兜底时间"
	}
	reuseNote := ""
	if reused {
		reuseNote = "（复用本端口最新校时）"
	}
	message := fmt.Sprintf(
		"时间同步完成%s：%s offset=%+dms，最低%d次平均RTT=%dms（共采样%d次）。",
		reuseNote,
		sourceLabel,
		result.OffsetMillis,
		result.AveragedSampleCount,
		result.AverageRTTMillis,
		result.TotalSampleCount,
	)
	updated, log, err := m.store.SetTaskTimeSync(ctx, task.ID, strategy, result.OffsetMillis, result.SyncedAt.Format(time.RFC3339), message)
	if err == nil {
		m.publishTaskAndLog(updated, log)
	}
	return updated, err
}

func nowWithOffset(offset time.Duration) time.Time {
	return time.Now().Add(offset)
}

func (m *Manager) remove(taskID int64) {
	m.mu.Lock()
	delete(m.running, taskID)
	m.mu.Unlock()
}

func formatRemaining(duration time.Duration) string {
	if duration < 0 {
		duration = 0
	}
	totalSeconds := int(duration.Round(time.Second).Seconds())
	hours := totalSeconds / 3600
	minutes := (totalSeconds % 3600) / 60
	seconds := totalSeconds % 60
	if hours > 0 {
		return fmt.Sprintf("%d小时%d分%d秒", hours, minutes, seconds)
	}
	if minutes > 0 {
		return fmt.Sprintf("%d分%d秒", minutes, seconds)
	}
	return fmt.Sprintf("%d秒", seconds)
}

func validateTask(task model.Task) error {
	if task.AccountID <= 0 {
		return errors.New("请先选择账号")
	}
	if task.ProjectID <= 0 {
		return errors.New("请先获取票务信息并选择票信息")
	}
	taskMode := model.NormalizeTaskMode(task.TaskMode)
	durationMode := model.NormalizeDurationMode(task.DurationMode)
	hasRushStage := taskMode == model.TaskModeRush || taskMode == model.TaskModeHybrid
	hasRestockStage := taskMode == model.TaskModeRestock || taskMode == model.TaskModeHybrid
	if hasRushStage && model.NormalizeProxyMode(task.ProxyMode) == model.ProxyModeConcurrent && task.ProxyGroupID <= 0 {
		return errors.New("并发代理需要选择代理组")
	}
	if hasRestockStage && len(task.SelectedTickets) == 0 {
		return errors.New("回流蹲票模式请至少选择一个票种")
	}
	if hasRushStage && (task.ScreenID <= 0 || task.SKUID <= 0) {
		return errors.New("请先获取票务信息并选择票信息")
	}
	if hasRushStage && strings.TrimSpace(task.SaleStart) == "" {
		return errors.New("票档缺少起售时间")
	}
	var saleStart time.Time
	if hasRushStage {
		var err error
		saleStart, err = parseTaskTime(task.SaleStart)
		if err != nil {
			return errors.New("抢票模式需要设置合法起售时间")
		}
	}
	if taskMode == model.TaskModeRush && strings.TrimSpace(task.EndAt) != "" {
		endAt, err := parseTaskTime(task.EndAt)
		if err != nil {
			return errors.New("抢票模式需要设置合法结束时间")
		}
		if !endAt.After(time.Now()) {
			return errors.New("任务结束时间已过期，请设置未来时间；已开售票档请按当前时间重新设置结束时间")
		}
		if !endAt.After(saleStart) {
			return errors.New("抢票结束时间必须晚于起售时间")
		}
	}
	if taskMode == model.TaskModeHybrid && task.RushDurationSeconds <= 0 {
		return errors.New("抢票+回流捡漏模式需要设置大于 0 的抢票持续秒数")
	}
	if taskMode == model.TaskModeHybrid && task.RushPollIntervalMillis <= 0 {
		return errors.New("抢票+回流捡漏模式需要设置大于 0 的抢票阶段重试间隔")
	}
	if taskMode == model.TaskModeHybrid && task.RestockPollIntervalMillis <= 0 {
		return errors.New("抢票+回流捡漏模式需要设置大于 0 的回流阶段重试间隔")
	}
	if hasRestockStage && durationMode == model.DurationModeLimited {
		endAt, err := parseTaskTime(task.EndAt)
		if err != nil {
			return errors.New("回流捡漏有限模式需要设置合法截止时间")
		}
		if !endAt.After(time.Now()) {
			return errors.New("回流捡漏截止时间已过期，请设置未来时间")
		}
		if hasRushStage && !endAt.After(saleStart) {
			return errors.New("回流捡漏截止时间必须晚于起售时间")
		}
	}
	if len(task.BuyerInfo) == 0 {
		return errors.New("请至少选择一位实名购票人")
	}
	if task.DeliverInfo == nil || task.DeliverInfo.ID <= 0 {
		return errors.New("请先选择收货地址")
	}
	if strings.TrimSpace(task.Buyer) == "" {
		return errors.New("请填写联系人姓名")
	}
	if strings.TrimSpace(task.Tel) == "" {
		return errors.New("请填写联系人电话")
	}
	return nil
}

func parseTaskTime(value string) (time.Time, error) {
	return tickettime.Parse(value)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
