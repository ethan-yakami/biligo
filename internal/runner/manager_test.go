package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fdcs99/biligo/internal/biliticket"
	"github.com/fdcs99/biligo/internal/events"
	"github.com/fdcs99/biligo/internal/model"
	"github.com/fdcs99/biligo/internal/notify"
	"github.com/fdcs99/biligo/internal/store"
	"github.com/fdcs99/biligo/internal/tickettime"
	"github.com/fdcs99/biligo/internal/timesync"
)

type fakeTimeSync struct {
	result timesync.Result
	err    error
}

func (f fakeTimeSync) Sync(context.Context) (timesync.Result, error) {
	if f.err != nil {
		return timesync.Result{}, f.err
	}
	if f.result.SyncedAt.IsZero() {
		f.result.SyncedAt = time.Now()
	}
	if f.result.TotalSampleCount == 0 {
		f.result.TotalSampleCount = 5
	}
	if f.result.AveragedSampleCount == 0 {
		f.result.AveragedSampleCount = 3
	}
	return f.result, nil
}

func TestValidateTaskRequiresPurchaseConfig(t *testing.T) {
	task := model.Task{
		AccountID:   1,
		ProjectID:   1001701,
		ScreenID:    2001,
		SKUID:       3001,
		SaleStart:   "2026-06-13 20:00:00",
		BuyerInfo:   []model.TicketBuyer{{Name: "张三", PersonalID: "110101199001010000"}},
		Buyer:       "张三",
		Tel:         "13800000000",
		DeliverInfo: &model.TicketAddress{ID: 9, Name: "张三", Phone: "13800000000"},
	}
	if err := validateTask(task); err != nil {
		t.Fatalf("validateTask returned error: %v", err)
	}

	task.BuyerInfo = nil
	if err := validateTask(task); err == nil {
		t.Fatal("validateTask returned nil for missing buyer info")
	}
}

func TestValidateTaskRequiresValidSaleStart(t *testing.T) {
	task := model.Task{
		AccountID:   1,
		ProjectID:   1001701,
		ScreenID:    2001,
		SKUID:       3001,
		SaleStart:   "not-a-time",
		BuyerInfo:   []model.TicketBuyer{{Name: "张三", PersonalID: "110101199001010000"}},
		Buyer:       "张三",
		Tel:         "13800000000",
		DeliverInfo: &model.TicketAddress{ID: 9, Name: "张三", Phone: "13800000000"},
	}
	if err := validateTask(task); err == nil {
		t.Fatal("validateTask returned nil for invalid sale start")
	}
	task.SaleStart = "2026-06-13T20:00"
	if err := validateTask(task); err != nil {
		t.Fatalf("validateTask returned error for editable sale start format: %v", err)
	}
}

func TestValidateTaskEndAt(t *testing.T) {
	now := time.Now()
	baseTask := model.Task{
		AccountID:   1,
		ProjectID:   1001701,
		ScreenID:    2001,
		SKUID:       3001,
		BuyerInfo:   []model.TicketBuyer{{Name: "张三", PersonalID: "110101199001010000"}},
		Buyer:       "张三",
		Tel:         "13800000000",
		DeliverInfo: &model.TicketAddress{ID: 9, Name: "张三", Phone: "13800000000"},
	}
	past := now.Add(-time.Hour).Format(time.RFC3339)
	future := now.Add(time.Hour).Format(time.RFC3339)
	later := now.Add(2 * time.Hour).Format(time.RFC3339)
	for _, tc := range []struct {
		name, mode, durationMode, saleStart, endAt, wantError string
	}{
		{"rush expired", model.TaskModeRush, "", past, past, "结束时间已过期"},
		{"rush invalid", model.TaskModeRush, "", past, "invalid", "合法结束时间"},
		{"rush empty", model.TaskModeRush, "", past, "", ""},
		{"rush whitespace", model.TaskModeRush, "", past, "  ", ""},
		{"rush future", model.TaskModeRush, "", past, future, ""},
		{"rush before sale", model.TaskModeRush, "", later, future, "结束时间必须晚于起售时间"},
		{"rush at sale", model.TaskModeRush, "", future, future, "结束时间必须晚于起售时间"},
		{"rush after sale", model.TaskModeRush, "", future, later, ""},
		{"restock expired", model.TaskModeRestock, model.DurationModeLimited, "", past, "截止时间已过期"},
		{"restock empty", model.TaskModeRestock, model.DurationModeLimited, "", "", "合法截止时间"},
		{"restock future", model.TaskModeRestock, model.DurationModeLimited, "", future, ""},
		{"hybrid expired", model.TaskModeHybrid, model.DurationModeLimited, past, past, "截止时间已过期"},
		{"hybrid invalid", model.TaskModeHybrid, model.DurationModeLimited, past, "invalid", "合法截止时间"},
		{"hybrid before sale", model.TaskModeHybrid, model.DurationModeLimited, later, future, "截止时间必须晚于起售时间"},
		{"hybrid future", model.TaskModeHybrid, model.DurationModeLimited, future, later, ""},
		{"hybrid unlimited stale", model.TaskModeHybrid, model.DurationModeUnlimited, past, past, ""},
		{"hybrid unlimited invalid", model.TaskModeHybrid, model.DurationModeUnlimited, past, "invalid", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := baseTask
			task.TaskMode, task.DurationMode = tc.mode, tc.durationMode
			task.SaleStart, task.EndAt = tc.saleStart, tc.endAt
			task.SelectedTickets = []model.TicketOption{{ProjectID: task.ProjectID, ScreenID: task.ScreenID, SKUID: task.SKUID}}
			task.RushDurationSeconds, task.RushPollIntervalMillis, task.RestockPollIntervalMillis = 600, 100, 200
			err := validateTask(task)
			if tc.wantError == "" {
				if err != nil {
					t.Fatalf("validateTask: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("validateTask error = %v, want %q", err, tc.wantError)
			}
		})
	}
}

func TestValidateConcurrentProxyRequiresProxyGroup(t *testing.T) {
	task := model.Task{
		AccountID:   1,
		ProjectID:   1001701,
		ScreenID:    2001,
		SKUID:       3001,
		SaleStart:   "2026-06-13 20:00:00",
		ProxyMode:   model.ProxyModeConcurrent,
		BuyerInfo:   []model.TicketBuyer{{Name: "张三", PersonalID: "110101199001010000"}},
		Buyer:       "张三",
		Tel:         "13800000000",
		DeliverInfo: &model.TicketAddress{ID: 9, Name: "张三", Phone: "13800000000"},
	}
	if err := validateTask(task); err == nil {
		t.Fatal("validateTask returned nil for concurrent proxy without proxy group")
	}
	task.ProxyGroupID = 10
	if err := validateTask(task); err != nil {
		t.Fatalf("validateTask returned error: %v", err)
	}
}

func TestValidateRestockTaskRequiresSelectedTickets(t *testing.T) {
	task := model.Task{
		AccountID:       1,
		ProjectID:       1001701,
		TaskMode:        model.TaskModeRestock,
		DurationMode:    model.DurationModeUnlimited,
		BuyerInfo:       []model.TicketBuyer{{Name: "张三", PersonalID: "110101199001010000"}},
		Buyer:           "张三",
		Tel:             "13800000000",
		DeliverInfo:     &model.TicketAddress{ID: 9, Name: "张三", Phone: "13800000000"},
		SelectedTickets: nil,
	}
	if err := validateTask(task); err == nil {
		t.Fatal("validateTask returned nil for missing selected tickets")
	}
	task.SelectedTickets = []model.TicketOption{{ProjectID: 1001701, ScreenID: 2001, SKUID: 3001}}
	if err := validateTask(task); err != nil {
		t.Fatalf("validateTask returned error: %v", err)
	}
}

func TestValidateHybridTaskRequirements(t *testing.T) {
	task := model.Task{
		AccountID:                 1,
		ProjectID:                 1001701,
		ScreenID:                  2001,
		SKUID:                     3001,
		SaleStart:                 "2026-06-13 20:00:00",
		TaskMode:                  model.TaskModeHybrid,
		DurationMode:              model.DurationModeUnlimited,
		SelectedTickets:           []model.TicketOption{{ProjectID: 1001701, ScreenID: 2001, SKUID: 3001}},
		RushDurationSeconds:       600,
		RushPollIntervalMillis:    100,
		RestockPollIntervalMillis: 200,
		BuyerInfo:                 []model.TicketBuyer{{Name: "张三", PersonalID: "110101199001010000"}},
		Buyer:                     "张三",
		Tel:                       "13800000000",
		DeliverInfo:               &model.TicketAddress{ID: 9, Name: "张三", Phone: "13800000000"},
	}
	if err := validateTask(task); err != nil {
		t.Fatalf("validateTask returned error: %v", err)
	}

	task.SelectedTickets = nil
	if err := validateTask(task); err == nil {
		t.Fatal("validateTask returned nil for hybrid task without restock tickets")
	}
	task.SelectedTickets = []model.TicketOption{{ProjectID: 1001701, ScreenID: 2001, SKUID: 3001}}
	task.RushDurationSeconds = 0
	if err := validateTask(task); err == nil {
		t.Fatal("validateTask returned nil for hybrid task without rush duration")
	}
	task.RushDurationSeconds = 600
	task.RushPollIntervalMillis = 0
	if err := validateTask(task); err == nil {
		t.Fatal("validateTask returned nil for hybrid task without rush poll interval")
	}
	task.RushPollIntervalMillis = 100
	task.RestockPollIntervalMillis = 0
	if err := validateTask(task); err == nil {
		t.Fatal("validateTask returned nil for hybrid task without restock poll interval")
	}
	task.RestockPollIntervalMillis = 200
	task.DurationMode = model.DurationModeLimited
	task.EndAt = ""
	if err := validateTask(task); err == nil {
		t.Fatal("validateTask returned nil for hybrid limited task without end time")
	}
}

func TestParseTaskTimeTreatsPlainTimesAsChinaTime(t *testing.T) {
	originalLocal := time.Local
	time.Local = time.UTC
	t.Cleanup(func() {
		time.Local = originalLocal
	})

	parsed, err := parseTaskTime("2026-06-13 20:00:00")
	if err != nil {
		t.Fatalf("parseTaskTime: %v", err)
	}
	want, err := time.Parse(time.RFC3339, "2026-06-13T20:00:00+08:00")
	if err != nil {
		t.Fatalf("parse wanted time: %v", err)
	}
	if !parsed.Equal(want) {
		t.Fatalf("parseTaskTime = %v, want %v", parsed, want)
	}

	parsedMinute, err := parseTaskTime("2026-06-13T20:00")
	if err != nil {
		t.Fatalf("parseTaskTime minute format: %v", err)
	}
	if !parsedMinute.Equal(want) {
		t.Fatalf("parseTaskTime minute format = %v, want %v", parsedMinute, want)
	}
}

func TestParseTaskTimeHonorsRFC3339Zone(t *testing.T) {
	originalLocal := time.Local
	time.Local = time.UTC
	t.Cleanup(func() {
		time.Local = originalLocal
	})

	parsed, err := parseTaskTime("2026-06-13T20:00:00Z")
	if err != nil {
		t.Fatalf("parseTaskTime: %v", err)
	}
	want, err := time.Parse(time.RFC3339, "2026-06-13T20:00:00Z")
	if err != nil {
		t.Fatalf("parse wanted time: %v", err)
	}
	if !parsed.Equal(want) {
		t.Fatalf("parseTaskTime = %v, want %v", parsed, want)
	}
}

func TestWaitUntilSaleStartCanBeCanceled(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if manager.waitUntilSaleStart(ctx, 0, time.Now().Add(time.Hour), 0, nil, nil, true) {
		t.Fatal("waitUntilSaleStart returned true after cancellation")
	}
}

func TestPauseTaskUsesStopMessage(t *testing.T) {
	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, nil, events.NewHub(), fakeTimeSync{})
	updated, err := manager.Pause(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if updated.Status != "paused" {
		t.Fatalf("Status = %q, want paused", updated.Status)
	}
	if updated.LastMessage != "任务已停止。" {
		t.Fatalf("LastMessage = %q, want 任务已停止。", updated.LastMessage)
	}
}

func TestFormatRemaining(t *testing.T) {
	if got := formatRemaining(3661 * time.Second); got != "1小时1分1秒" {
		t.Fatalf("formatRemaining = %q, want 1小时1分1秒", got)
	}
	if got := formatRemaining(61 * time.Second); got != "1分1秒" {
		t.Fatalf("formatRemaining = %q, want 1分1秒", got)
	}
	if got := formatRemaining(time.Second); got != "1秒" {
		t.Fatalf("formatRemaining = %q, want 1秒", got)
	}
}

func TestProxyRuntimePullBeforeUsesAPIConfig(t *testing.T) {
	runtime := &taskProxyRuntime{
		group: model.ProxyGroup{
			Type: model.ProxyGroupTypeAPI,
			APIConfig: map[string]string{
				"pullBeforeMinutes": "2",
			},
		},
	}
	if !runtime.shouldPull(90 * time.Second) {
		t.Fatal("shouldPull = false, want true inside configured window")
	}
	if runtime.shouldPull(3 * time.Minute) {
		t.Fatal("shouldPull = true, want false outside configured window")
	}

	runtime.group.APIConfig["pullBeforeMinutes"] = "bad"
	if runtime.pullBefore() != defaultProxyAPIPullBefore {
		t.Fatalf("pullBefore = %v, want default %v", runtime.pullBefore(), defaultProxyAPIPullBefore)
	}
	if runtime.pullTimes() != model.DefaultProxyAPIPullTimes {
		t.Fatalf("pullTimes = %d, want default %d", runtime.pullTimes(), model.DefaultProxyAPIPullTimes)
	}
	runtime.group.APIConfig["pullTimes"] = "3"
	if runtime.pullTimes() != 3 {
		t.Fatalf("pullTimes = %d, want 3", runtime.pullTimes())
	}
}

func TestRunnerStartsOrderFlowWithoutTicketStatusCheck(t *testing.T) {
	var statusCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			statusCalls.Add(1)
			writeRunnerJSON(t, w, ticketDetailPayload(false))
		case "/api/ticket/linkgoods/list":
			statusCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-1", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{
		result: timesync.Result{OffsetMillis: 123, AverageRTTMillis: 8},
	})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-1" {
		t.Fatalf("OrderID = %q, want ORDER-1", updated.OrderID)
	}
	if updated.PaymentURL != "https://pay.example.test/order/ORDER-1" {
		t.Fatalf("PaymentURL = %q", updated.PaymentURL)
	}
	if updated.PaymentQRImageDataURL == "" {
		t.Fatal("PaymentQRImageDataURL is empty")
	}
	if updated.TimeSyncStrategy != model.TimeSyncStrategyBilibili {
		t.Fatalf("TimeSyncStrategy = %q, want %q", updated.TimeSyncStrategy, model.TimeSyncStrategyBilibili)
	}
	if updated.TimeOffsetMillis != 123 {
		t.Fatalf("TimeOffsetMillis = %d, want 123", updated.TimeOffsetMillis)
	}
	if updated.TimeSyncedAt == "" {
		t.Fatal("TimeSyncedAt is empty")
	}
	if statusCalls.Load() != 0 {
		t.Fatalf("ticket status calls = %d, want 0", statusCalls.Load())
	}
}

func TestRunnerPastSaleStartWithEmptyEndAtStartsOrderFlow(t *testing.T) {
	for _, endAt := range []string{"", "  ", time.Now().Add(time.Hour).Format(time.RFC3339)} {
		t.Run(fmt.Sprintf("endAt=%q", endAt), func(t *testing.T) {
			var prepareCalls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/ticket/order/prepare":
					prepareCalls.Add(1)
					writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
				case "/api/ticket/order/createV2":
					writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-PAST-SALE", "pay_money": 68000}})
				case "/api/ticket/order/getPayParam":
					writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-PAST-SALE"}})
				default:
					t.Errorf("unexpected request path: %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			taskStore, task := createRunnableTaskAtWithEndAt(t, time.Now().Add(-24*time.Hour), 50, endAt)
			defer taskStore.Close()
			manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{
				result: timesync.Result{OffsetMillis: 123},
			})
			if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
				t.Fatalf("Dispatch: %v", err)
			}
			defer manager.StopAll(context.Background())
			updated := waitForTaskCondition(t, taskStore, task.ID, func(task model.Task) bool {
				return task.Status == "waiting_payment" || task.Status == "failed"
			})
			if updated.Status != "waiting_payment" || updated.OrderID != "ORDER-PAST-SALE" || prepareCalls.Load() != 1 {
				t.Fatalf("status=%s, message=%s, order=%q, prepare calls=%d", updated.Status, updated.LastMessage, updated.OrderID, prepareCalls.Load())
			}
		})
	}
}

func TestRunnerWarmupsShowHomeBeforeSaleStart(t *testing.T) {
	var headCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			if r.Method != http.MethodHead {
				t.Fatalf("warmup method = %s, want HEAD", r.Method)
			}
			headCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(false))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-1", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTaskAt(t, time.Now().Add(2*time.Second))
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-1" {
		t.Fatalf("OrderID = %q, want ORDER-1", updated.OrderID)
	}
	if headCalls.Load() != saleStartWarmupRequestCount {
		t.Fatalf("HEAD calls = %d, want %d", headCalls.Load(), saleStartWarmupRequestCount)
	}
}

func TestRunnerConcurrentProxySkipsWarmupBeforeSaleStart(t *testing.T) {
	var headCalls atomic.Int32
	var firstCreateCalls atomic.Int32
	var secondCreateCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayloadWithHotProject(false, false))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		default:
			t.Fatalf("unexpected base server path: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	firstProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			if r.Method == http.MethodHead {
				headCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			t.Fatalf("unexpected first proxy root method: %s", r.Method)
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			firstCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 412, "message": "risk"})
		default:
			t.Fatalf("unexpected first proxy path: %s", r.URL.Path)
		}
	}))
	defer firstProxy.Close()
	secondProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			if r.Method == http.MethodHead {
				headCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			t.Fatalf("unexpected second proxy root method: %s", r.Method)
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			secondCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-CONCURRENT", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-CONCURRENT"}})
		default:
			t.Fatalf("unexpected second proxy path: %s", r.URL.Path)
		}
	}))
	defer secondProxy.Close()

	taskStore, task := createRunnableTaskAt(t, time.Now().Add(2*time.Second))
	defer taskStore.Close()
	groupID := createProxyGroupForRunner(t, taskStore, firstProxy.URL, secondProxy.URL)
	task = updateTaskProxyGroupWithMode(t, taskStore, task, groupID, model.ProxyModeConcurrent)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-CONCURRENT" {
		t.Fatalf("OrderID = %q, want ORDER-CONCURRENT", updated.OrderID)
	}
	if headCalls.Load() != 0 {
		t.Fatalf("HEAD calls = %d, want 0 for concurrent proxy warmup", headCalls.Load())
	}
	if firstCreateCalls.Load() == 0 || secondCreateCalls.Load() == 0 {
		t.Fatalf("create calls = %d/%d, want both concurrent workers active", firstCreateCalls.Load(), secondCreateCalls.Load())
	}
}

func TestRunnerRefreshesHotProjectBeforeSaleStart(t *testing.T) {
	var infoCalls atomic.Int32
	var prepareToken atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			w.WriteHeader(http.StatusNoContent)
		case "/mall-search-items/items_detail/info":
			infoCalls.Add(1)
			http.SetCookie(w, &http.Cookie{Name: "kfcTime", Value: "warm", Path: "/"})
			writeRunnerJSON(t, w, ticketDetailPayloadWithHotProject(true, true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			payload := decodeRunnerJSONBody(t, r)
			prepareToken.Store(stringValueFromBody(payload["token"]))
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token", "ptoken": "hot-ptoken"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-HOT", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-HOT"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTaskAt(t, time.Now().Add(2*time.Second))
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if !updated.IsHotProject {
		t.Fatal("IsHotProject = false, want true after pre-sale refresh")
	}
	if infoCalls.Load() != 1 {
		t.Fatalf("project info calls = %d, want 1", infoCalls.Load())
	}
	if token, _ := prepareToken.Load().(string); token == "" {
		t.Fatal("prepare token is empty, want hot project ctoken")
	}
}

func TestRunnerLogsHotProjectPreSaleCheckWhenStateUnchanged(t *testing.T) {
	var infoCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			w.WriteHeader(http.StatusNoContent)
		case "/mall-search-items/items_detail/info":
			infoCalls.Add(1)
			writeRunnerJSON(t, w, ticketDetailPayloadWithHotProject(true, false))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-HOT-UNCHANGED", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-HOT-UNCHANGED"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTaskAt(t, time.Now().Add(2*time.Second))
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.IsHotProject {
		t.Fatal("IsHotProject = true, want false after unchanged refresh")
	}
	if infoCalls.Load() != 1 {
		t.Fatalf("project info calls = %d, want 1", infoCalls.Load())
	}
	logs, err := taskStore.ListTaskLogs(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("ListTaskLogs: %v", err)
	}
	foundStartLog := false
	foundUnchangedLog := false
	for _, log := range logs {
		if strings.Contains(log.Message, "开票前 5 分钟开始校验 hot_project 状态") {
			foundStartLog = true
		}
		if strings.Contains(log.Message, "开票前 hot_project 状态校验完成，远端状态与本地一致：false") {
			foundUnchangedLog = true
		}
	}
	if !foundStartLog || !foundUnchangedLog {
		t.Fatalf("hot project check logs missing start=%v unchanged=%v logs=%#v", foundStartLog, foundUnchangedLog, logs)
	}
}

func TestRunnerKeepsLocalHotProjectAfterPreSaleRefreshFailures(t *testing.T) {
	var infoCalls atomic.Int32
	var prepareToken atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			w.WriteHeader(http.StatusNoContent)
		case "/mall-search-items/items_detail/info":
			infoCalls.Add(1)
			http.Error(w, "temporary failure", http.StatusBadGateway)
		case "/api/ticket/order/prepare":
			payload := decodeRunnerJSONBody(t, r)
			prepareToken.Store(stringValueFromBody(payload["token"]))
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-LOCAL", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-LOCAL"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTaskAt(t, time.Now().Add(2*time.Second))
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.IsHotProject {
		t.Fatal("IsHotProject = true, want false after refresh failures")
	}
	if infoCalls.Load() != hotProjectCheckAttempts {
		t.Fatalf("project info calls = %d, want %d", infoCalls.Load(), hotProjectCheckAttempts)
	}
	if token, _ := prepareToken.Load().(string); token != "" {
		t.Fatalf("prepare token = %q, want empty local non-hot state", token)
	}
}

func TestRunnerPullsAPIProxyBeforeOrderWhenSaleAlreadyStarted(t *testing.T) {
	var pullCalls atomic.Int32
	var prepareCalls atomic.Int32
	proxyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if pullCalls.Load() == 0 {
			t.Fatalf("order request %s arrived before API proxy pull", r.URL.Path)
		}
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-API-PROXY", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-API-PROXY"}})
		default:
			t.Fatalf("unexpected proxy path: %s", r.URL.Path)
		}
	}))
	defer proxyServer.Close()

	parsedProxyURL, err := url.Parse(proxyServer.URL)
	if err != nil {
		t.Fatalf("parse proxy URL: %v", err)
	}
	proxyPort, err := strconv.Atoi(parsedProxyURL.Port())
	if err != nil {
		t.Fatalf("parse proxy port: %v", err)
	}
	originalPull := pullKuaidailiDPS
	pullKuaidailiDPS = func(context.Context, model.ProxyGroup) ([]model.ProxyNodeInput, error) {
		pullCalls.Add(1)
		return []model.ProxyNodeInput{{
			Name:     "API 拉取节点",
			Protocol: model.ProxyProtocolHTTP,
			Host:     parsedProxyURL.Hostname(),
			Port:     proxyPort,
		}, {
			Name:     "API 备用节点",
			Protocol: model.ProxyProtocolHTTP,
			Host:     "198.51.100.9",
			Port:     18888,
		}}, nil
	}
	t.Cleanup(func() {
		pullKuaidailiDPS = originalPull
	})

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	group, err := taskStore.CreateProxyGroup(context.Background(), model.ProxyGroupInput{
		Name:        "API 代理组",
		Type:        model.ProxyGroupTypeAPI,
		APIProvider: model.ProxyProviderKuaidailiDPS,
		APIConfig: map[string]string{
			"secretId":          "sid",
			"secretKey":         "skey",
			"pullBeforeMinutes": "5",
			"proxyProtocol":     "http",
		},
	})
	if err != nil {
		t.Fatalf("CreateProxyGroup: %v", err)
	}
	task = updateTaskProxyGroup(t, taskStore, task, group.ID)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(nil, "http://show.bilibili.test"), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-API-PROXY" {
		t.Fatalf("OrderID = %q, want ORDER-API-PROXY", updated.OrderID)
	}
	if pullCalls.Load() != 1 {
		t.Fatalf("pull calls = %d, want 1", pullCalls.Load())
	}
	if prepareCalls.Load() == 0 {
		t.Fatal("order flow did not use pulled proxy node")
	}
	logs, err := taskStore.ListTaskLogs(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("ListTaskLogs: %v", err)
	}
	foundPullLog := false
	for _, log := range logs {
		if strings.Contains(log.Message, "代理 API 拉取完成，已准备 2 个代理节点") &&
			strings.Contains(log.Message, fmt.Sprintf("%s:%d", parsedProxyURL.Hostname(), proxyPort)) &&
			strings.Contains(log.Message, "198.51.100.9:18888") {
			foundPullLog = true
			break
		}
	}
	if !foundPullLog {
		t.Fatalf("api pull success log missing: %#v", logs)
	}
}

func TestRunnerPullsAPIProxyMultipleTimesBeforeOrder(t *testing.T) {
	var pullCalls atomic.Int32
	var prepareCalls atomic.Int32
	proxyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if pullCalls.Load() < 3 {
			t.Fatalf("order request %s arrived before configured API proxy pulls", r.URL.Path)
		}
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-API-PROXY-MULTI", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-API-PROXY-MULTI"}})
		default:
			t.Fatalf("unexpected proxy path: %s", r.URL.Path)
		}
	}))
	defer proxyServer.Close()

	parsedProxyURL, err := url.Parse(proxyServer.URL)
	if err != nil {
		t.Fatalf("parse proxy URL: %v", err)
	}
	proxyPort, err := strconv.Atoi(parsedProxyURL.Port())
	if err != nil {
		t.Fatalf("parse proxy port: %v", err)
	}
	originalPull := pullKuaidailiDPS
	pullKuaidailiDPS = func(context.Context, model.ProxyGroup) ([]model.ProxyNodeInput, error) {
		call := pullCalls.Add(1)
		if call == 3 {
			return []model.ProxyNodeInput{{
				Name:     "API 备用节点",
				Protocol: model.ProxyProtocolHTTP,
				Host:     "198.51.100.9",
				Port:     18888,
			}}, nil
		}
		return []model.ProxyNodeInput{{
			Name:     "API 拉取节点",
			Protocol: model.ProxyProtocolHTTP,
			Host:     parsedProxyURL.Hostname(),
			Port:     proxyPort,
		}}, nil
	}
	t.Cleanup(func() {
		pullKuaidailiDPS = originalPull
	})

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	group, err := taskStore.CreateProxyGroup(context.Background(), model.ProxyGroupInput{
		Name:        "API 代理组",
		Type:        model.ProxyGroupTypeAPI,
		APIProvider: model.ProxyProviderKuaidailiDPS,
		APIConfig: map[string]string{
			"secretId":          "sid",
			"secretKey":         "skey",
			"pullTimes":         "3",
			"pullBeforeMinutes": "5",
			"proxyProtocol":     "http",
		},
	})
	if err != nil {
		t.Fatalf("CreateProxyGroup: %v", err)
	}
	task = updateTaskProxyGroup(t, taskStore, task, group.ID)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(nil, "http://show.bilibili.test"), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-API-PROXY-MULTI" {
		t.Fatalf("OrderID = %q, want ORDER-API-PROXY-MULTI", updated.OrderID)
	}
	if pullCalls.Load() != 3 {
		t.Fatalf("pull calls = %d, want 3", pullCalls.Load())
	}
	if prepareCalls.Load() == 0 {
		t.Fatal("order flow did not use pulled proxy node")
	}
	nodes, err := taskStore.ListProxyNodes(context.Background(), group.ID)
	if err != nil {
		t.Fatalf("ListProxyNodes: %v", err)
	}
	if len(nodes) != 2 {
		t.Fatalf("proxy nodes = %#v, want 2 deduplicated nodes", nodes)
	}
}

func TestProxyRuntimePullTimesRetriesFailures(t *testing.T) {
	var pullCalls atomic.Int32
	originalPull := pullKuaidailiDPS
	pullKuaidailiDPS = func(context.Context, model.ProxyGroup) ([]model.ProxyNodeInput, error) {
		call := pullCalls.Add(1)
		if call <= 2 {
			return nil, errors.New("temporary proxy api failure")
		}
		return []model.ProxyNodeInput{{
			Name:     fmt.Sprintf("API 节点 %d", call),
			Protocol: model.ProxyProtocolHTTP,
			Host:     fmt.Sprintf("127.0.0.%d", call),
			Port:     18080 + int(call),
		}}, nil
	}
	t.Cleanup(func() {
		pullKuaidailiDPS = originalPull
	})

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	group, err := taskStore.CreateProxyGroup(context.Background(), model.ProxyGroupInput{
		Name:        "API 代理组",
		Type:        model.ProxyGroupTypeAPI,
		APIProvider: model.ProxyProviderKuaidailiDPS,
		APIConfig: map[string]string{
			"secretId":  "sid",
			"secretKey": "skey",
			"pullTimes": "2",
		},
	})
	if err != nil {
		t.Fatalf("CreateProxyGroup: %v", err)
	}
	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(nil, "http://show.bilibili.test"), events.NewHub(), fakeTimeSync{})
	runtime := &taskProxyRuntime{manager: manager, taskID: task.ID, group: group, index: -1}
	if err := runtime.pullAndActivate(context.Background()); err != nil {
		t.Fatalf("pullAndActivate: %v", err)
	}
	if pullCalls.Load() != 4 {
		t.Fatalf("pull calls = %d, want 4", pullCalls.Load())
	}
	if len(runtime.nodes) != 2 {
		t.Fatalf("runtime nodes = %#v, want 2", runtime.nodes)
	}
	logs, err := taskStore.ListTaskLogs(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("ListTaskLogs: %v", err)
	}
	foundFailureLog := false
	for _, log := range logs {
		if strings.Contains(log.Message, "第 1/2 次提取失败") {
			foundFailureLog = true
			break
		}
	}
	if !foundFailureLog {
		t.Fatalf("pull failure log missing: %#v", logs)
	}
}

func TestProxyRuntimePullTimesFailsAfterThreeAttemptsPerTarget(t *testing.T) {
	var pullCalls atomic.Int32
	originalPull := pullKuaidailiDPS
	pullKuaidailiDPS = func(context.Context, model.ProxyGroup) ([]model.ProxyNodeInput, error) {
		pullCalls.Add(1)
		return nil, errors.New("proxy api unavailable")
	}
	t.Cleanup(func() {
		pullKuaidailiDPS = originalPull
	})

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	group, err := taskStore.CreateProxyGroup(context.Background(), model.ProxyGroupInput{
		Name:        "API 代理组",
		Type:        model.ProxyGroupTypeAPI,
		APIProvider: model.ProxyProviderKuaidailiDPS,
		APIConfig: map[string]string{
			"secretId":  "sid",
			"secretKey": "skey",
			"pullTimes": "2",
		},
	})
	if err != nil {
		t.Fatalf("CreateProxyGroup: %v", err)
	}
	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(nil, "http://show.bilibili.test"), events.NewHub(), fakeTimeSync{})
	runtime := &taskProxyRuntime{manager: manager, taskID: task.ID, group: group, index: -1}
	err = runtime.pullAndActivate(context.Background())
	if err == nil {
		t.Fatal("pullAndActivate returned nil, want error")
	}
	if pullCalls.Load() != proxyAPIPullMaxAttempts {
		t.Fatalf("pull calls = %d, want %d", pullCalls.Load(), proxyAPIPullMaxAttempts)
	}
}

func TestRunnerSendsNotificationOnWaitingPayment(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-1", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	if _, err := taskStore.CreateNotification(context.Background(), model.NotificationInput{
		Name:     "PushPlus",
		Provider: model.NotificationProviderPushPlus,
		Config:   map[string]string{"token": "push-token"},
	}); err != nil {
		t.Fatalf("CreateNotification: %v", err)
	}
	if _, err := taskStore.SetNotificationEnabled(context.Background(), 1, true); err != nil {
		t.Fatalf("SetNotificationEnabled: %v", err)
	}

	sender := &fakeRunnerNotificationSender{}
	hub := events.NewHub()
	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), hub, fakeTimeSync{})
	manager.SetNotifier(notify.NewService(taskStore, sender, hub))
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-1" {
		t.Fatalf("OrderID = %q, want ORDER-1", updated.OrderID)
	}
	waitForNotificationCalls(t, sender, 1)
	logs, err := taskStore.ListTaskLogs(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("ListTaskLogs: %v", err)
	}
	found := false
	for _, log := range logs {
		if log.Message == "通知推送成功：PushPlus。" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("notification success log missing: %#v", logs)
	}
}

func TestRunnerRetriesPrepareOrderErrors(t *testing.T) {
	var prepareCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			if prepareCalls.Add(1) == 1 {
				writeRunnerJSON(t, w, map[string]any{"code": -101, "msg": "请先登录"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-1", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-1" {
		t.Fatalf("OrderID = %q, want ORDER-1", updated.OrderID)
	}
	if prepareCalls.Load() < 2 {
		t.Fatalf("prepare calls = %d, want at least 2", prepareCalls.Load())
	}
}

func TestRunnerRetriesDefaultBBRWarning(t *testing.T) {
	var prepareCalls atomic.Int32
	var createCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			if createCalls.Add(1) < createOrderAttemptsPerPrepare {
				writeRunnerJSON(t, w, map[string]any{"code": 0, "message": "defaultBBR"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-1", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-1" {
		t.Fatalf("OrderID = %q, want ORDER-1", updated.OrderID)
	}
	if prepareCalls.Load() != 1 {
		t.Fatalf("prepare calls = %d, want 1", prepareCalls.Load())
	}
	if createCalls.Load() != createOrderAttemptsPerPrepare {
		t.Fatalf("create calls = %d, want %d", createCalls.Load(), createOrderAttemptsPerPrepare)
	}
}

func TestRunnerWaitsBeforeRetryingCreate412WithoutProxy(t *testing.T) {
	originalWait := noProxyCreate412RetryWait
	noProxyCreate412RetryWait = 80 * time.Millisecond
	t.Cleanup(func() {
		noProxyCreate412RetryWait = originalWait
	})

	var mu sync.Mutex
	createAttempts := make([]time.Time, 0, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			mu.Lock()
			createAttempts = append(createAttempts, time.Now())
			attempt := len(createAttempts)
			mu.Unlock()
			if attempt == 1 {
				writeRunnerJSON(t, w, map[string]any{"code": 412, "message": "risk"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-412", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-412"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTaskWithPollInterval(t, 1)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-412" {
		t.Fatalf("OrderID = %q, want ORDER-412", updated.OrderID)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(createAttempts) < 2 {
		t.Fatalf("create attempts = %d, want at least 2", len(createAttempts))
	}
	if elapsed := createAttempts[1].Sub(createAttempts[0]); elapsed < 60*time.Millisecond {
		t.Fatalf("create retry elapsed = %v, want no-proxy 412 wait", elapsed)
	}
}

func TestRunnerSuperModeSwitchesBaseURLOnCreateRiskCode(t *testing.T) {
	var firstPrepareCalls atomic.Int32
	var firstCreateCalls atomic.Int32
	var secondPrepareCalls atomic.Int32
	var secondCreateCalls atomic.Int32
	firstServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			firstPrepareCalls.Add(1)
			http.SetCookie(w, &http.Cookie{Name: "riskSeed", Value: "first", Path: "/"})
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-first"}})
		case "/api/ticket/order/createV2":
			firstCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 412, "message": "risk"})
		default:
			t.Fatalf("unexpected first supermode path: %s", r.URL.Path)
		}
	}))
	defer firstServer.Close()
	secondServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			secondPrepareCalls.Add(1)
			cookie, err := r.Cookie("riskSeed")
			if err != nil || cookie.Value != "first" {
				t.Fatalf("second prepare riskSeed cookie = %#v, err=%v", cookie, err)
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-second"}})
		case "/api/ticket/order/createV2":
			secondCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-SUPER", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-SUPER"}})
		default:
			t.Fatalf("unexpected second supermode path: %s", r.URL.Path)
		}
	}))
	defer secondServer.Close()
	thirdServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("third supermode server should not be used: %s", r.URL.Path)
	}))
	defer thirdServer.Close()

	originalBaseURLs := superModeBaseURLs
	superModeBaseURLs = []string{firstServer.URL, secondServer.URL, thirdServer.URL}
	t.Cleanup(func() {
		superModeBaseURLs = originalBaseURLs
	})

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	task = updateTaskSuperMode(t, taskStore, task, true)
	proxyServer := newPassThroughProxyServer(t)
	groupID := createProxyGroupForRunner(t, taskStore, proxyServer.URL)
	task = updateTaskProxyGroupWithMode(t, taskStore, task, groupID, model.ProxyModeRoundRobin)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(firstServer.Client(), firstServer.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-SUPER" {
		t.Fatalf("OrderID = %q, want ORDER-SUPER", updated.OrderID)
	}
	if firstPrepareCalls.Load() != 1 || firstCreateCalls.Load() != 1 {
		t.Fatalf("first server calls prepare/create = %d/%d, want 1/1", firstPrepareCalls.Load(), firstCreateCalls.Load())
	}
	if secondPrepareCalls.Load() != 1 || secondCreateCalls.Load() != 1 {
		t.Fatalf("second server calls prepare/create = %d/%d, want 1/1", secondPrepareCalls.Load(), secondCreateCalls.Load())
	}
	logs, err := taskStore.ListTaskLogs(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("ListTaskLogs: %v", err)
	}
	foundSwitchLog := false
	for _, log := range logs {
		if strings.Contains(log.Message, "SuperMode 检测到 createV2 返回 412") &&
			strings.Contains(log.Message, "已将订单域名从") &&
			strings.Contains(log.Message, "重新准备订单") {
			foundSwitchLog = true
			break
		}
	}
	if !foundSwitchLog {
		t.Fatalf("supermode switch log not found: %#v", logs)
	}
}

func TestRunnerSuperModeStartsWithPreferredBaseURLAndSwitchesNext(t *testing.T) {
	firstServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("first supermode server should not be used when preferred base is selected: %s", r.URL.Path)
	}))
	defer firstServer.Close()
	secondServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("second supermode server should not be used when preferred base is selected: %s", r.URL.Path)
	}))
	defer secondServer.Close()
	var thirdPrepareCalls atomic.Int32
	var thirdCreateCalls atomic.Int32
	thirdServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			thirdPrepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-third"}})
		case "/api/ticket/order/createV2":
			thirdCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 412, "message": "risk"})
		default:
			t.Fatalf("unexpected preferred supermode path: %s", r.URL.Path)
		}
	}))
	defer thirdServer.Close()
	var fourthPrepareCalls atomic.Int32
	var fourthCreateCalls atomic.Int32
	var fourthPayParamCalls atomic.Int32
	fourthServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			fourthPrepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-fourth"}})
		case "/api/ticket/order/createV2":
			fourthCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-PREFERRED-SUPER", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			fourthPayParamCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-PREFERRED-SUPER"}})
		default:
			t.Fatalf("unexpected switched preferred supermode path: %s", r.URL.Path)
		}
	}))
	defer fourthServer.Close()

	originalBaseURLs := superModeBaseURLs
	superModeBaseURLs = []string{firstServer.URL, secondServer.URL, thirdServer.URL, fourthServer.URL}
	t.Cleanup(func() {
		superModeBaseURLs = originalBaseURLs
	})

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	task = updateTaskSuperModeBase(t, taskStore, task, true, model.SuperModeBaseBiligo)
	proxyServer := newPassThroughProxyServer(t)
	groupID := createProxyGroupForRunner(t, taskStore, proxyServer.URL)
	task = updateTaskProxyGroupWithMode(t, taskStore, task, groupID, model.ProxyModeRoundRobin)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(firstServer.Client(), firstServer.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-PREFERRED-SUPER" {
		t.Fatalf("OrderID = %q, want ORDER-PREFERRED-SUPER", updated.OrderID)
	}
	if thirdPrepareCalls.Load() != 1 || thirdCreateCalls.Load() != 1 {
		t.Fatalf("third server calls prepare/create = %d/%d, want 1/1", thirdPrepareCalls.Load(), thirdCreateCalls.Load())
	}
	if fourthPrepareCalls.Load() != 1 || fourthCreateCalls.Load() != 1 || fourthPayParamCalls.Load() != 1 {
		t.Fatalf("fourth server calls prepare/create/payParam = %d/%d/%d, want 1/1/1", fourthPrepareCalls.Load(), fourthCreateCalls.Load(), fourthPayParamCalls.Load())
	}
}

func TestRunnerSuperModeSwitchesBaseURLOnCreateHTTP412(t *testing.T) {
	var firstPrepareCalls atomic.Int32
	var firstCreateCalls atomic.Int32
	var secondPrepareCalls atomic.Int32
	var secondCreateCalls atomic.Int32
	firstServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			firstPrepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-first"}})
		case "/api/ticket/order/createV2":
			firstCreateCalls.Add(1)
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte(`{"code":412,"message":"risk"}`))
		default:
			t.Fatalf("unexpected first supermode path: %s", r.URL.Path)
		}
	}))
	defer firstServer.Close()
	secondServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			secondPrepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-second"}})
		case "/api/ticket/order/createV2":
			secondCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-HTTP-412", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-HTTP-412"}})
		default:
			t.Fatalf("unexpected second supermode path: %s", r.URL.Path)
		}
	}))
	defer secondServer.Close()
	thirdServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("third supermode server should not be used: %s", r.URL.Path)
	}))
	defer thirdServer.Close()

	originalBaseURLs := superModeBaseURLs
	superModeBaseURLs = []string{firstServer.URL, secondServer.URL, thirdServer.URL}
	t.Cleanup(func() {
		superModeBaseURLs = originalBaseURLs
	})

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	task = updateTaskSuperMode(t, taskStore, task, true)
	proxyServer := newPassThroughProxyServer(t)
	groupID := createProxyGroupForRunner(t, taskStore, proxyServer.URL)
	task = updateTaskProxyGroupWithMode(t, taskStore, task, groupID, model.ProxyModeRoundRobin)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(firstServer.Client(), firstServer.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-HTTP-412" {
		t.Fatalf("OrderID = %q, want ORDER-HTTP-412", updated.OrderID)
	}
	if firstPrepareCalls.Load() != 1 || firstCreateCalls.Load() != 1 {
		t.Fatalf("first server calls prepare/create = %d/%d, want 1/1", firstPrepareCalls.Load(), firstCreateCalls.Load())
	}
	if secondPrepareCalls.Load() != 1 || secondCreateCalls.Load() != 1 {
		t.Fatalf("second server calls prepare/create = %d/%d, want 1/1", secondPrepareCalls.Load(), secondCreateCalls.Load())
	}
	logs, err := taskStore.ListTaskLogs(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("ListTaskLogs: %v", err)
	}
	foundSwitchLog := false
	for _, log := range logs {
		if strings.Contains(log.Message, "SuperMode 检测到 createV2 返回 HTTP 412") &&
			strings.Contains(log.Message, "已将订单域名从") &&
			strings.Contains(log.Message, "重新准备订单") {
			foundSwitchLog = true
			break
		}
	}
	if !foundSwitchLog {
		t.Fatalf("supermode HTTP 412 switch log not found: %#v", logs)
	}
}

func TestRunnerSuperModeSwitchesBaseURLOnCreateBodyRiskCode(t *testing.T) {
	var firstPrepareCalls atomic.Int32
	var firstCreateCalls atomic.Int32
	var secondPrepareCalls atomic.Int32
	var secondCreateCalls atomic.Int32
	firstServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			firstPrepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-first"}})
		case "/api/ticket/order/createV2":
			firstCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{
				"code": 0,
				"data": map[string]any{
					"code":    412,
					"message": "risk",
				},
			})
		default:
			t.Fatalf("unexpected first supermode path: %s", r.URL.Path)
		}
	}))
	defer firstServer.Close()
	secondServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			secondPrepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-second"}})
		case "/api/ticket/order/createV2":
			secondCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-BODY-412", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-BODY-412"}})
		default:
			t.Fatalf("unexpected second supermode path: %s", r.URL.Path)
		}
	}))
	defer secondServer.Close()
	thirdServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("third supermode server should not be used: %s", r.URL.Path)
	}))
	defer thirdServer.Close()

	originalBaseURLs := superModeBaseURLs
	superModeBaseURLs = []string{firstServer.URL, secondServer.URL, thirdServer.URL}
	t.Cleanup(func() {
		superModeBaseURLs = originalBaseURLs
	})

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	task = updateTaskSuperMode(t, taskStore, task, true)
	proxyServer := newPassThroughProxyServer(t)
	groupID := createProxyGroupForRunner(t, taskStore, proxyServer.URL)
	task = updateTaskProxyGroupWithMode(t, taskStore, task, groupID, model.ProxyModeRoundRobin)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(firstServer.Client(), firstServer.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-BODY-412" {
		t.Fatalf("OrderID = %q, want ORDER-BODY-412", updated.OrderID)
	}
	if firstPrepareCalls.Load() != 1 || firstCreateCalls.Load() != 1 {
		t.Fatalf("first server calls prepare/create = %d/%d, want 1/1", firstPrepareCalls.Load(), firstCreateCalls.Load())
	}
	if secondPrepareCalls.Load() != 1 || secondCreateCalls.Load() != 1 {
		t.Fatalf("second server calls prepare/create = %d/%d, want 1/1", secondPrepareCalls.Load(), secondCreateCalls.Load())
	}
	logs, err := taskStore.ListTaskLogs(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("ListTaskLogs: %v", err)
	}
	foundSwitchLog := false
	for _, log := range logs {
		if strings.Contains(log.Message, "SuperMode 检测到 createV2 返回 412") &&
			strings.Contains(log.Message, "已将订单域名从") &&
			strings.Contains(log.Message, "重新准备订单") {
			foundSwitchLog = true
			break
		}
	}
	if !foundSwitchLog {
		t.Fatalf("supermode body 412 switch log not found: %#v", logs)
	}
}

func TestRestockModeSuperModeSwitchesBaseURLOnCreateRiskCode(t *testing.T) {
	var firstPrepareCalls atomic.Int32
	var firstCreateCalls atomic.Int32
	var secondPrepareCalls atomic.Int32
	var secondCreateCalls atomic.Int32
	firstServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			firstPrepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-first"}})
		case "/api/ticket/order/createV2":
			firstCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 412, "message": "risk"})
		default:
			t.Fatalf("unexpected first restock supermode path: %s", r.URL.Path)
		}
	}))
	defer firstServer.Close()
	secondServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			secondPrepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-second"}})
		case "/api/ticket/order/createV2":
			secondCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-RESTOCK-SUPER", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-RESTOCK-SUPER"}})
		default:
			t.Fatalf("unexpected second restock supermode path: %s", r.URL.Path)
		}
	}))
	defer secondServer.Close()
	thirdServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("third restock supermode server should not be used: %s", r.URL.Path)
	}))
	defer thirdServer.Close()

	originalBaseURLs := superModeBaseURLs
	superModeBaseURLs = []string{firstServer.URL, secondServer.URL, thirdServer.URL}
	t.Cleanup(func() {
		superModeBaseURLs = originalBaseURLs
	})

	taskStore, task := createRestockTask(t, model.DurationModeUnlimited, "")
	defer taskStore.Close()
	task = updateTaskSuperMode(t, taskStore, task, true)
	proxyServer := newPassThroughProxyServer(t)
	groupID := createProxyGroupForRunner(t, taskStore, proxyServer.URL)
	task = updateTaskProxyGroupWithMode(t, taskStore, task, groupID, model.ProxyModeRoundRobin)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(firstServer.Client(), firstServer.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-RESTOCK-SUPER" {
		t.Fatalf("OrderID = %q, want ORDER-RESTOCK-SUPER", updated.OrderID)
	}
	if firstPrepareCalls.Load() != 1 || firstCreateCalls.Load() != 1 {
		t.Fatalf("first server calls prepare/create = %d/%d, want 1/1", firstPrepareCalls.Load(), firstCreateCalls.Load())
	}
	if secondPrepareCalls.Load() != 1 || secondCreateCalls.Load() != 1 {
		t.Fatalf("second server calls prepare/create = %d/%d, want 1/1", secondPrepareCalls.Load(), secondCreateCalls.Load())
	}
	logs, err := taskStore.ListTaskLogs(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("ListTaskLogs: %v", err)
	}
	foundSwitchLog := false
	for _, log := range logs {
		if strings.Contains(log.Message, "SuperMode 检测到 createV2 返回 412") &&
			strings.Contains(log.Message, "已将订单域名从") &&
			strings.Contains(log.Message, "重新准备订单") {
			foundSwitchLog = true
			break
		}
	}
	if !foundSwitchLog {
		t.Fatalf("restock supermode switch log not found: %#v", logs)
	}
}

func TestRunnerSwitchesProxyOnCreateV2RiskCodes(t *testing.T) {
	tests := []struct {
		name       string
		code       int
		httpStatus int
	}{
		{name: "code 412", code: 412},
		{name: "code 3", code: 3},
		{name: "http status 412", httpStatus: http.StatusPreconditionFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var firstCreateCalls atomic.Int32
			var secondCreateCalls atomic.Int32
			firstProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/ticket/order/prepare":
					writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
				case "/api/ticket/order/createV2":
					firstCreateCalls.Add(1)
					if tt.httpStatus != 0 {
						w.WriteHeader(tt.httpStatus)
						_, _ = w.Write([]byte(`{"code":412,"message":"risk"}`))
						return
					}
					writeRunnerJSON(t, w, map[string]any{"code": tt.code, "message": "risk"})
				default:
					t.Fatalf("unexpected first proxy path: %s", r.URL.Path)
				}
			}))
			defer firstProxy.Close()
			secondProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/ticket/order/prepare":
					writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
				case "/api/ticket/order/createV2":
					secondCreateCalls.Add(1)
					writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-1", "pay_money": 68000}})
				case "/api/ticket/order/getPayParam":
					writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-1"}})
				default:
					t.Fatalf("unexpected second proxy path: %s", r.URL.Path)
				}
			}))
			defer secondProxy.Close()

			taskStore, task := createRunnableTask(t)
			defer taskStore.Close()
			groupID := createProxyGroupForRunner(t, taskStore, firstProxy.URL, secondProxy.URL)
			task = updateTaskProxyGroup(t, taskStore, task, groupID)

			manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(nil, "http://show.bilibili.test"), events.NewHub(), fakeTimeSync{})
			if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
				t.Fatalf("Dispatch: %v", err)
			}

			updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
			if updated.OrderID != "ORDER-1" {
				t.Fatalf("OrderID = %q, want ORDER-1", updated.OrderID)
			}
			if firstCreateCalls.Load() != 1 {
				t.Fatalf("first proxy create calls = %d, want 1", firstCreateCalls.Load())
			}
			if secondCreateCalls.Load() == 0 {
				t.Fatal("second proxy was not used after risk code")
			}
		})
	}
}

func TestRunnerConcurrentProxyStopsAfterFirstSuccess(t *testing.T) {
	var firstCreateCalls atomic.Int32
	var secondCreateCalls atomic.Int32
	firstProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			firstCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 412, "message": "risk"})
		default:
			t.Fatalf("unexpected first proxy path: %s", r.URL.Path)
		}
	}))
	defer firstProxy.Close()
	secondProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			secondCreateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-CONCURRENT", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-CONCURRENT"}})
		default:
			t.Fatalf("unexpected second proxy path: %s", r.URL.Path)
		}
	}))
	defer secondProxy.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	groupID := createProxyGroupForRunner(t, taskStore, firstProxy.URL, secondProxy.URL)
	task = updateTaskProxyGroupWithMode(t, taskStore, task, groupID, model.ProxyModeConcurrent)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(nil, "http://show.bilibili.test"), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-CONCURRENT" {
		t.Fatalf("OrderID = %q, want ORDER-CONCURRENT", updated.OrderID)
	}
	if firstCreateCalls.Load() == 0 {
		t.Fatal("first proxy worker did not start")
	}
	if secondCreateCalls.Load() == 0 {
		t.Fatal("second proxy worker did not create order")
	}
}

func TestRunnerConcurrentProxyDuplicateOrderCancelsWorkers(t *testing.T) {
	var duplicateCalls atomic.Int32
	firstProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			duplicateCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 100079, "message": "duplicate"})
		default:
			t.Fatalf("unexpected first proxy path: %s", r.URL.Path)
		}
	}))
	defer firstProxy.Close()
	secondProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 412, "message": "risk"})
		default:
			t.Fatalf("unexpected second proxy path: %s", r.URL.Path)
		}
	}))
	defer secondProxy.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	groupID := createProxyGroupForRunner(t, taskStore, firstProxy.URL, secondProxy.URL)
	task = updateTaskProxyGroupWithMode(t, taskStore, task, groupID, model.ProxyModeConcurrent)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(nil, "http://show.bilibili.test"), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "duplicate_order")
	if !strings.Contains(updated.LastMessage, "重复订单") {
		t.Fatalf("LastMessage = %q, want duplicate order message", updated.LastMessage)
	}
	if duplicateCalls.Load() == 0 {
		t.Fatal("duplicate proxy worker did not create order")
	}
}

func TestRunnerUpdatesPayMoneyForCreateV2PriceChange(t *testing.T) {
	var prepareCalls atomic.Int32
	var createCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			if createCalls.Add(1) == 1 {
				writeRunnerJSON(t, w, map[string]any{
					"code": 100034,
					"data": map[string]any{"pay_money": 69000},
				})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-1", "pay_money": 69000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-1" {
		t.Fatalf("OrderID = %q, want ORDER-1", updated.OrderID)
	}
	if updated.PayMoney != 69000 {
		t.Fatalf("PayMoney = %d, want 69000", updated.PayMoney)
	}
	if prepareCalls.Load() != 2 {
		t.Fatalf("prepare calls = %d, want 2", prepareCalls.Load())
	}
	if createCalls.Load() != 2 {
		t.Fatalf("create calls = %d, want 2", createCalls.Load())
	}
}

func TestRunnerRetriesPayParamErrorsWithoutRecreatingOrder(t *testing.T) {
	var createCalls atomic.Int32
	var payCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			createCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-1", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			if payCalls.Add(1) == 1 {
				writeRunnerJSON(t, w, map[string]any{"code": 503, "message": "service unavailable"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.PaymentURL != "https://pay.example.test/order/ORDER-1" {
		t.Fatalf("PaymentURL = %q", updated.PaymentURL)
	}
	if createCalls.Load() != 1 {
		t.Fatalf("create calls = %d, want 1", createCalls.Load())
	}
	if payCalls.Load() < 2 {
		t.Fatalf("pay calls = %d, want at least 2", payCalls.Load())
	}
}

func TestRestockModeChecksTicketStatusBeforeOrderFlow(t *testing.T) {
	var infoCalls atomic.Int32
	var prepareCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			infoCalls.Add(1)
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-1", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRestockTask(t, model.DurationModeUnlimited, "")
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{
		err: errors.New("restock mode should not sync time"),
	})
	dispatched, err := manager.Dispatch(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if dispatched.Status != "running" {
		t.Fatalf("dispatched status = %q, want running", dispatched.Status)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-1" {
		t.Fatalf("OrderID = %q, want ORDER-1", updated.OrderID)
	}
	if infoCalls.Load() == 0 {
		t.Fatal("ticket status was not checked")
	}
	if prepareCalls.Load() == 0 {
		t.Fatal("order flow was not started")
	}
	if updated.TimeSyncedAt != "" || updated.TimeOffsetMillis != 0 {
		t.Fatalf("restock mode should not sync time: %#v", updated)
	}
}

func TestRestockModeUsesFirstClickableSelectedTicketFromLatestProjectOrder(t *testing.T) {
	var preparedSKU atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, multiTicketDetailPayload(false, true, true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			payload := decodeRunnerJSONBody(t, r)
			preparedSKU.Store(int64FromBody(payload["sku_id"]))
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-1", "pay_money": 176000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRestockTaskWithTickets(t, model.DurationModeUnlimited, "", []model.TicketOption{
		{Value: "1001701:2001:3003:0", Display: "晚场 - SVIP", ProjectID: 1001701, ScreenID: 2001, SKUID: 3003, ScreenName: "晚场", TicketLevel: "SVIP", Price: 128000},
		{Value: "1001701:2001:3002:0", Display: "晚场 - VIP", ProjectID: 1001701, ScreenID: 2001, SKUID: 3002, ScreenName: "晚场", TicketLevel: "VIP", Price: 88000},
	})
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if preparedSKU.Load() != 3002 {
		t.Fatalf("prepared sku = %d, want 3002", preparedSKU.Load())
	}
	if updated.SKUID != 3002 || updated.TicketPrice != 88000 || updated.PayMoney != 88000 {
		t.Fatalf("matched ticket not persisted: %#v", updated)
	}
}

func TestRestockModeReturnsToTicketDetectionAfterOrderCreateFailure(t *testing.T) {
	var infoCalls atomic.Int32
	var prepareCalls atomic.Int32
	var createCalls atomic.Int32
	var mu sync.Mutex
	createSKUs := make([]int64, 0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			call := infoCalls.Add(1)
			if call == 1 {
				writeRunnerJSON(t, w, multiTicketDetailPayload(false, true, false))
				return
			}
			writeRunnerJSON(t, w, multiTicketDetailPayload(false, false, true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			payload := decodeRunnerJSONBody(t, r)
			mu.Lock()
			createSKUs = append(createSKUs, int64FromBody(payload["sku_id"]))
			mu.Unlock()
			if createCalls.Add(1) <= 2 {
				writeRunnerJSON(t, w, map[string]any{"code": 100009, "message": "stock not enough"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-2", "pay_money": 256000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-2"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRestockTaskWithTickets(t, model.DurationModeUnlimited, "", []model.TicketOption{
		{Value: "1001701:2001:3002:0", Display: "晚场 - VIP", ProjectID: 1001701, ScreenID: 2001, SKUID: 3002, ScreenName: "晚场", TicketLevel: "VIP", Price: 88000},
		{Value: "1001701:2001:3003:0", Display: "晚场 - SVIP", ProjectID: 1001701, ScreenID: 2001, SKUID: 3003, ScreenName: "晚场", TicketLevel: "SVIP", Price: 128000},
	})
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-2" {
		t.Fatalf("OrderID = %q, want ORDER-2", updated.OrderID)
	}
	wantPrepareCalls := 2
	if prepareCalls.Load() != int32(wantPrepareCalls) {
		t.Fatalf("prepare calls = %d, want %d", prepareCalls.Load(), wantPrepareCalls)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(createSKUs) < 3 {
		t.Fatalf("create skus = %#v, want at least 3 calls", createSKUs)
	}
	for index := 0; index < 2; index++ {
		if createSKUs[index] != 3002 {
			t.Fatalf("create skus = %#v, want first 2 calls use 3002", createSKUs)
		}
	}
	if createSKUs[2] != 3003 {
		t.Fatalf("create skus = %#v, want call 3 use 3003", createSKUs)
	}
}

func TestRestockModeRepreparesAfterCreateV2PriceChange(t *testing.T) {
	var infoCalls atomic.Int32
	var prepareCalls atomic.Int32
	var createCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			infoCalls.Add(1)
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			if createCalls.Add(1) == 1 {
				writeRunnerJSON(t, w, map[string]any{
					"code": 100034,
					"data": map[string]any{"pay_money": 69000},
				})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-RESTOCK-1", "pay_money": 69000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-RESTOCK-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRestockTask(t, model.DurationModeUnlimited, "")
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-RESTOCK-1" {
		t.Fatalf("OrderID = %q, want ORDER-RESTOCK-1", updated.OrderID)
	}
	if updated.PayMoney != 69000 {
		t.Fatalf("PayMoney = %d, want 69000", updated.PayMoney)
	}
	if infoCalls.Load() != 1 {
		t.Fatalf("project info calls = %d, want 1", infoCalls.Load())
	}
	if prepareCalls.Load() != 2 {
		t.Fatalf("prepare calls = %d, want 2", prepareCalls.Load())
	}
	if createCalls.Load() != 2 {
		t.Fatalf("create calls = %d, want 2", createCalls.Load())
	}
}

func TestRestockModeDoesNotCreateOrderWhenTicketUnavailable(t *testing.T) {
	var infoCalls atomic.Int32
	var prepareCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			infoCalls.Add(1)
			writeRunnerJSON(t, w, ticketDetailPayload(false))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRestockTask(t, model.DurationModeUnlimited, "")
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	updated := waitForTaskCondition(t, taskStore, task.ID, func(task model.Task) bool {
		return infoCalls.Load() >= 2 && task.Status == "running" && task.LastCheckedAt != ""
	})
	if updated.Status != "running" {
		t.Fatalf("Status = %q, want running", updated.Status)
	}
	if prepareCalls.Load() != 0 {
		t.Fatalf("prepare calls = %d, want 0", prepareCalls.Load())
	}
	manager.Cancel(task.ID)
}

func TestRestockModeLogsRepeatedStatusChecks(t *testing.T) {
	var infoCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			infoCalls.Add(1)
			writeRunnerJSON(t, w, ticketDetailPayload(false))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRestockTask(t, model.DurationModeUnlimited, "")
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	defer manager.Cancel(task.ID)

	expectedMessage := "已检测 1 个已选票种，暂不可购买，继续检测。"
	first := waitForTaskCondition(t, taskStore, task.ID, func(task model.Task) bool {
		return task.LastMessage == expectedMessage && task.LastCheckedAt != ""
	})
	firstCheckedAt := first.LastCheckedAt

	updated := waitForTaskCondition(t, taskStore, task.ID, func(task model.Task) bool {
		return infoCalls.Load() >= 3 &&
			task.LastMessage == expectedMessage &&
			task.LastCheckedAt != "" &&
			task.LastCheckedAt != firstCheckedAt
	})
	if updated.LastMessage != expectedMessage {
		t.Fatalf("LastMessage = %q, want %q", updated.LastMessage, expectedMessage)
	}

	logs, err := taskStore.ListTaskLogs(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("ListTaskLogs: %v", err)
	}
	statusLogCount := 0
	for _, log := range logs {
		if log.Message == expectedMessage {
			statusLogCount++
		}
	}
	if statusLogCount != 1 {
		t.Fatalf("status log count = %d, want 1 throttled heartbeat log", statusLogCount)
	}
}

func TestRestockLimitedModeStopsAtEndTime(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(false))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRestockTask(t, model.DurationModeLimited, time.Now().Add(2*time.Second).Format(time.RFC3339))
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	updated := waitForTaskStatus(t, taskStore, task.ID, "failed")
	if updated.LastMessage != "已超过任务结束时间，停止检测。" {
		t.Fatalf("LastMessage = %q", updated.LastMessage)
	}
}

func TestRestockUnlimitedModeAllowsEmptyEndTime(t *testing.T) {
	taskStore, task := createRestockTask(t, model.DurationModeUnlimited, "")
	defer taskStore.Close()

	if err := validateTask(task); err != nil {
		t.Fatalf("validateTask returned error: %v", err)
	}
}

func TestHybridModeRushSuccessDoesNotEnterRestock(t *testing.T) {
	var infoCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			infoCalls.Add(1)
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-HYBRID-RUSH", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-HYBRID-RUSH"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createHybridTask(t, 600, model.DurationModeUnlimited, "")
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-HYBRID-RUSH" {
		t.Fatalf("OrderID = %q, want ORDER-HYBRID-RUSH", updated.OrderID)
	}
	if infoCalls.Load() != 0 {
		t.Fatalf("restock ticket info calls = %d, want 0", infoCalls.Load())
	}
}

func TestHybridModeSwitchesToRestockAfterRushWindow(t *testing.T) {
	var infoCalls atomic.Int32
	var prepareCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			infoCalls.Add(1)
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			if infoCalls.Load() == 0 {
				writeRunnerJSON(t, w, map[string]any{"code": 100009, "message": "stock not enough"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-HYBRID-RESTOCK", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-HYBRID-RESTOCK"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createHybridTaskAt(t, time.Now(), 2, model.DurationModeUnlimited, "")
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-HYBRID-RESTOCK" {
		t.Fatalf("OrderID = %q, want ORDER-HYBRID-RESTOCK", updated.OrderID)
	}
	if prepareCalls.Load() < 2 {
		t.Fatalf("prepare calls = %d, want rush and restock attempts", prepareCalls.Load())
	}
	if infoCalls.Load() == 0 {
		t.Fatal("restock ticket status was not checked after rush window")
	}
}

func createRunnableTask(t *testing.T) (*store.Store, model.Task) {
	t.Helper()
	return createRunnableTaskAt(t, time.Now().Add(-time.Second))
}

func createRunnableTaskWithPollInterval(t *testing.T, pollIntervalMillis int) (*store.Store, model.Task) {
	t.Helper()
	return createRunnableTaskAtWithPollInterval(t, time.Now().Add(-time.Second), pollIntervalMillis)
}

func createRunnableTaskAt(t *testing.T, saleStart time.Time) (*store.Store, model.Task) {
	t.Helper()
	return createRunnableTaskAtWithPollInterval(t, saleStart, 50)
}

func createRunnableTaskAtWithPollInterval(t *testing.T, saleStart time.Time, pollIntervalMillis int) (*store.Store, model.Task) {
	t.Helper()
	return createRunnableTaskAtWithEndAt(t, saleStart, pollIntervalMillis, saleStart.Add(10*time.Second).Format(time.RFC3339))
}

func createRunnableTaskAtWithEndAt(t *testing.T, saleStart time.Time, pollIntervalMillis int, endAt string) (*store.Store, model.Task) {
	t.Helper()

	taskStore, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	account, err := taskStore.CreateAccountWithStatus(context.Background(), model.AccountInput{
		Name:   "测试账号",
		Cookie: "SESSDATA=test",
	}, "logged_in")
	if err != nil {
		taskStore.Close()
		t.Fatalf("CreateAccountWithStatus: %v", err)
	}
	task, err := taskStore.CreateTask(context.Background(), model.TaskInput{
		Name:               "测试任务",
		AccountID:          account.ID,
		ProjectID:          1001701,
		ProjectName:        "测试项目",
		ScreenID:           2001,
		SKUID:              3001,
		SessionName:        "晚场",
		TicketLevel:        "VIP",
		TicketDisplay:      "晚场 - VIP",
		TicketPrice:        68000,
		SaleStart:          formatBusinessTaskTime(saleStart),
		SaleStatus:         "未开始",
		OrderType:          1,
		BuyerInfo:          []model.TicketBuyer{{ID: 7, Name: "张三", PersonalID: "110101199001010000", Tel: "13800000000"}},
		Buyer:              "张三",
		Tel:                "13800000000",
		DeliverInfo:        &model.TicketAddress{ID: 9, Name: "张三", Phone: "13800000000", FullAddress: "上海市测试路 1 号"},
		EndAt:              endAt,
		PollIntervalMillis: pollIntervalMillis,
	})
	if err != nil {
		taskStore.Close()
		t.Fatalf("CreateTask: %v", err)
	}
	return taskStore, task
}

func createProxyGroupForRunner(t *testing.T, taskStore *store.Store, proxyURLs ...string) int64 {
	t.Helper()
	group, err := taskStore.CreateProxyGroup(context.Background(), model.ProxyGroupInput{
		Name: "代理组",
		Type: model.ProxyGroupTypeStatic,
	})
	if err != nil {
		t.Fatalf("CreateProxyGroup: %v", err)
	}
	for index, rawURL := range proxyURLs {
		parsed, err := url.Parse(rawURL)
		if err != nil {
			t.Fatalf("parse proxy URL: %v", err)
		}
		host := parsed.Hostname()
		port, err := strconv.Atoi(parsed.Port())
		if err != nil {
			t.Fatalf("parse proxy port: %v", err)
		}
		if _, err := taskStore.CreateProxyNode(context.Background(), group.ID, model.ProxyNodeInput{
			Name:     fmt.Sprintf("代理-%d", index+1),
			Protocol: model.ProxyProtocolHTTP,
			Host:     host,
			Port:     port,
		}); err != nil {
			t.Fatalf("CreateProxyNode: %v", err)
		}
	}
	return group.ID
}

func updateTaskProxyGroup(t *testing.T, taskStore *store.Store, task model.Task, proxyGroupID int64) model.Task {
	t.Helper()
	return updateTaskProxyGroupWithMode(t, taskStore, task, proxyGroupID, model.ProxyModeRoundRobin)
}

func updateTaskSuperMode(t *testing.T, taskStore *store.Store, task model.Task, superMode bool) model.Task {
	t.Helper()
	return updateTaskSuperModeBase(t, taskStore, task, superMode, task.SuperModeBase)
}

func updateTaskSuperModeBase(t *testing.T, taskStore *store.Store, task model.Task, superMode bool, superModeBase string) model.Task {
	t.Helper()
	updated, err := taskStore.UpdateTask(context.Background(), task.ID, model.TaskInput{
		Name:                      task.Name,
		AccountID:                 task.AccountID,
		ProxyGroupID:              task.ProxyGroupID,
		ProxyMode:                 task.ProxyMode,
		SuperMode:                 superMode,
		SuperModeBase:             superModeBase,
		ProjectID:                 task.ProjectID,
		ProjectName:               task.ProjectName,
		ScreenID:                  task.ScreenID,
		SKUID:                     task.SKUID,
		SessionName:               task.SessionName,
		TicketLevel:               task.TicketLevel,
		TicketDisplay:             task.TicketDisplay,
		TicketPrice:               task.TicketPrice,
		SaleStart:                 task.SaleStart,
		SaleStatus:                task.SaleStatus,
		LinkID:                    task.LinkID,
		IsHotProject:              task.IsHotProject,
		TaskMode:                  task.TaskMode,
		DurationMode:              task.DurationMode,
		SelectedTickets:           task.SelectedTickets,
		OrderType:                 task.OrderType,
		PayMoney:                  task.PayMoney,
		BuyerInfo:                 task.BuyerInfo,
		Buyer:                     task.Buyer,
		Tel:                       task.Tel,
		DeliverInfo:               task.DeliverInfo,
		Phone:                     task.Phone,
		TimeSyncStrategy:          task.TimeSyncStrategy,
		Quantity:                  task.Quantity,
		StartAt:                   task.StartAt,
		EndAt:                     task.EndAt,
		PollIntervalMillis:        task.PollIntervalMillis,
		RushPollIntervalMillis:    task.RushPollIntervalMillis,
		RestockPollIntervalMillis: task.RestockPollIntervalMillis,
	})
	if err != nil {
		t.Fatalf("UpdateTask super mode: %v", err)
	}
	return updated
}

func updateTaskProxyGroupWithMode(t *testing.T, taskStore *store.Store, task model.Task, proxyGroupID int64, proxyMode string) model.Task {
	t.Helper()
	updated, err := taskStore.UpdateTask(context.Background(), task.ID, model.TaskInput{
		Name:                      task.Name,
		AccountID:                 task.AccountID,
		ProxyGroupID:              proxyGroupID,
		ProxyMode:                 proxyMode,
		SuperMode:                 task.SuperMode,
		SuperModeBase:             task.SuperModeBase,
		ProjectID:                 task.ProjectID,
		ProjectName:               task.ProjectName,
		ScreenID:                  task.ScreenID,
		SKUID:                     task.SKUID,
		SessionName:               task.SessionName,
		TicketLevel:               task.TicketLevel,
		TicketDisplay:             task.TicketDisplay,
		TicketPrice:               task.TicketPrice,
		SaleStart:                 task.SaleStart,
		SaleStatus:                task.SaleStatus,
		LinkID:                    task.LinkID,
		IsHotProject:              task.IsHotProject,
		TaskMode:                  task.TaskMode,
		DurationMode:              task.DurationMode,
		SelectedTickets:           task.SelectedTickets,
		OrderType:                 task.OrderType,
		PayMoney:                  task.PayMoney,
		BuyerInfo:                 task.BuyerInfo,
		Buyer:                     task.Buyer,
		Tel:                       task.Tel,
		DeliverInfo:               task.DeliverInfo,
		Phone:                     task.Phone,
		TimeSyncStrategy:          task.TimeSyncStrategy,
		Quantity:                  task.Quantity,
		StartAt:                   task.StartAt,
		EndAt:                     task.EndAt,
		PollIntervalMillis:        task.PollIntervalMillis,
		RushPollIntervalMillis:    task.RushPollIntervalMillis,
		RestockPollIntervalMillis: task.RestockPollIntervalMillis,
	})
	if err != nil {
		t.Fatalf("UpdateTask proxy group: %v", err)
	}
	return updated
}

func createRestockTask(t *testing.T, durationMode string, endAt string) (*store.Store, model.Task) {
	t.Helper()
	return createRestockTaskWithTickets(t, durationMode, endAt, []model.TicketOption{
		{Value: "1001701:2001:3001:0", Display: "晚场 - VIP", ProjectID: 1001701, ScreenID: 2001, SKUID: 3001, ScreenName: "晚场", TicketLevel: "VIP", Price: 68000},
	})
}

func createRestockTaskWithTickets(t *testing.T, durationMode string, endAt string, selectedTickets []model.TicketOption) (*store.Store, model.Task) {
	t.Helper()

	taskStore, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	account, err := taskStore.CreateAccountWithStatus(context.Background(), model.AccountInput{
		Name:   "测试账号",
		Cookie: "SESSDATA=test",
	}, "logged_in")
	if err != nil {
		taskStore.Close()
		t.Fatalf("CreateAccountWithStatus: %v", err)
	}
	task, err := taskStore.CreateTask(context.Background(), model.TaskInput{
		Name:               "回流捡漏任务",
		AccountID:          account.ID,
		ProjectID:          1001701,
		ProjectName:        "测试项目",
		ScreenID:           2001,
		SKUID:              3001,
		SessionName:        "晚场",
		TicketLevel:        "VIP",
		TicketDisplay:      "晚场 - VIP",
		TicketPrice:        68000,
		SaleStatus:         "暂时售罄",
		TaskMode:           model.TaskModeRestock,
		DurationMode:       durationMode,
		SelectedTickets:    selectedTickets,
		OrderType:          1,
		BuyerInfo:          []model.TicketBuyer{{ID: 7, Name: "张三", PersonalID: "110101199001010000", Tel: "13800000000"}},
		Buyer:              "张三",
		Tel:                "13800000000",
		DeliverInfo:        &model.TicketAddress{ID: 9, Name: "张三", Phone: "13800000000", FullAddress: "上海市测试路 1 号"},
		EndAt:              endAt,
		PollIntervalMillis: 30,
	})
	if err != nil {
		taskStore.Close()
		t.Fatalf("CreateTask: %v", err)
	}
	return taskStore, task
}

func createHybridTask(t *testing.T, rushDurationSeconds int, durationMode string, endAt string) (*store.Store, model.Task) {
	t.Helper()
	return createHybridTaskAt(t, time.Now().Add(-time.Second), rushDurationSeconds, durationMode, endAt)
}

func createHybridTaskAt(t *testing.T, saleStart time.Time, rushDurationSeconds int, durationMode string, endAt string) (*store.Store, model.Task) {
	t.Helper()

	taskStore, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	account, err := taskStore.CreateAccountWithStatus(context.Background(), model.AccountInput{
		Name:   "测试账号",
		Cookie: "SESSDATA=test",
	}, "logged_in")
	if err != nil {
		taskStore.Close()
		t.Fatalf("CreateAccountWithStatus: %v", err)
	}
	task, err := taskStore.CreateTask(context.Background(), model.TaskInput{
		Name:                      "组合任务",
		AccountID:                 account.ID,
		ProjectID:                 1001701,
		ProjectName:               "测试项目",
		ScreenID:                  2001,
		SKUID:                     3001,
		SessionName:               "晚场",
		TicketLevel:               "VIP",
		TicketDisplay:             "晚场 - VIP",
		TicketPrice:               68000,
		SaleStart:                 formatBusinessTaskTime(saleStart),
		SaleStatus:                "未开始",
		TaskMode:                  model.TaskModeHybrid,
		DurationMode:              durationMode,
		SelectedTickets:           []model.TicketOption{{Value: "1001701:2001:3001:0", Display: "晚场 - VIP", ProjectID: 1001701, ScreenID: 2001, SKUID: 3001, ScreenName: "晚场", TicketLevel: "VIP", Price: 68000}},
		RushDurationSeconds:       rushDurationSeconds,
		OrderType:                 1,
		BuyerInfo:                 []model.TicketBuyer{{ID: 7, Name: "张三", PersonalID: "110101199001010000", Tel: "13800000000"}},
		Buyer:                     "张三",
		Tel:                       "13800000000",
		DeliverInfo:               &model.TicketAddress{ID: 9, Name: "张三", Phone: "13800000000", FullAddress: "上海市测试路 1 号"},
		EndAt:                     endAt,
		PollIntervalMillis:        50,
		RushPollIntervalMillis:    30,
		RestockPollIntervalMillis: 80,
	})
	if err != nil {
		taskStore.Close()
		t.Fatalf("CreateTask: %v", err)
	}
	return taskStore, task
}

func waitForTaskStatus(t *testing.T, taskStore *store.Store, taskID int64, status string) model.Task {
	t.Helper()

	return waitForTaskCondition(t, taskStore, taskID, func(task model.Task) bool {
		return task.Status == status
	})
}

func waitForTaskCondition(t *testing.T, taskStore *store.Store, taskID int64, condition func(model.Task) bool) model.Task {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		task, err := taskStore.GetTask(context.Background(), taskID)
		if err != nil {
			t.Fatalf("GetTask: %v", err)
		}
		if condition(task) {
			return task
		}
		time.Sleep(50 * time.Millisecond)
	}
	task, _ := taskStore.GetTask(context.Background(), taskID)
	t.Fatalf("task condition not met; status=%q message=%q", task.Status, task.LastMessage)
	return model.Task{}
}

type fakeRunnerNotificationSender struct {
	calls atomic.Int32
}

func (f *fakeRunnerNotificationSender) Send(ctx context.Context, notification model.Notification, title string, content string) error {
	f.calls.Add(1)
	return nil
}

func waitForNotificationCalls(t *testing.T, sender *fakeRunnerNotificationSender, want int32) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sender.calls.Load() >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("notification calls = %d, want %d", sender.calls.Load(), want)
}

func formatBusinessTaskTime(value time.Time) string {
	return value.In(tickettime.Location()).Format("2006-01-02 15:04:05")
}

func ticketDetailPayload(available bool) map[string]any {
	return ticketDetailPayloadWithHotProject(available, false)
}

func ticketDetailPayloadWithHotProject(available bool, hotProject bool) map[string]any {
	return map[string]any{
		"code":    0,
		"success": true,
		"data": map[string]any{
			"projectId":   1001701,
			"projectName": "测试项目",
			"hotProject":  hotProject,
			"screenList": []map[string]any{
				{
					"id":          2001,
					"name":        "晚场",
					"start_time":  time.Now().Add(-time.Hour).Unix(),
					"express_fee": 0,
					"ticket_list": []map[string]any{
						{
							"id":         3001,
							"desc":       "VIP",
							"price":      68000,
							"sale_start": formatBusinessTaskTime(time.Now().Add(-time.Second)),
							"clickable":  available,
						},
					},
				},
			},
			"skuVenueInfo": map[string]any{
				"name":           "测试场馆",
				"address_detail": "测试地址",
			},
		},
	}
}

func multiTicketDetailPayload(standardAvailable bool, vipAvailable bool, svipAvailable bool) map[string]any {
	return map[string]any{
		"code":    0,
		"success": true,
		"data": map[string]any{
			"projectId":   1001701,
			"projectName": "测试项目",
			"hotProject":  false,
			"screenList": []map[string]any{
				{
					"id":          2001,
					"name":        "晚场",
					"start_time":  time.Now().Add(-time.Hour).Unix(),
					"express_fee": 0,
					"ticket_list": []map[string]any{
						{
							"id":         3001,
							"desc":       "普通",
							"price":      68000,
							"sale_start": formatBusinessTaskTime(time.Now().Add(-time.Second)),
							"clickable":  standardAvailable,
						},
						{
							"id":         3002,
							"desc":       "VIP",
							"price":      88000,
							"sale_start": formatBusinessTaskTime(time.Now().Add(-time.Second)),
							"clickable":  vipAvailable,
						},
						{
							"id":         3003,
							"desc":       "SVIP",
							"price":      128000,
							"sale_start": formatBusinessTaskTime(time.Now().Add(-time.Second)),
							"clickable":  svipAvailable,
						},
					},
				},
			},
			"skuVenueInfo": map[string]any{
				"name":           "测试场馆",
				"address_detail": "测试地址",
			},
		},
	}
}

func decodeRunnerJSONBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		t.Fatalf("Decode request body: %v", err)
	}
	return payload
}

func int64FromBody(value any) int64 {
	switch typed := value.(type) {
	case float64:
		return int64(typed)
	case int64:
		return typed
	case int:
		return int64(typed)
	default:
		return 0
	}
}

func stringValueFromBody(value any) string {
	if typed, ok := value.(string); ok {
		return typed
	}
	return ""
}

func writeRunnerJSON(t *testing.T, w http.ResponseWriter, payload any) {
	t.Helper()
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		t.Fatalf("Encode: %v", err)
	}
}

func TestRunnerOpeningBurstFiveHighDensityRequestsOn429(t *testing.T) {
	var prepareCalls atomic.Int32
	var createCalls atomic.Int32
	var mu sync.Mutex
	var timestamps []int64
	var requestTimes []time.Time

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayloadWithHotProject(true, true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token", "ptoken": "pt-1"}})
		case "/api/ticket/order/createV2":
			payload := decodeRunnerJSONBody(t, r)
			mu.Lock()
			timestamps = append(timestamps, int64FromBody(payload["timestamp"]))
			requestTimes = append(requestTimes, time.Now())
			mu.Unlock()
			if createCalls.Add(1) < openingBurstCreateAttempts {
				w.WriteHeader(http.StatusTooManyRequests)
				writeRunnerJSON(t, w, map[string]any{"code": 429, "message": "too many requests"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-BURST-5", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-BURST-5"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	// Configure slow 1000ms poll interval to verify opening burst ignores the 1s sleep for the first 5 attempts.
	if _, err := taskStore.UpdateTask(context.Background(), task.ID, model.TaskInput{
		Name:                      task.Name,
		AccountID:                 task.AccountID,
		ProxyGroupID:              task.ProxyGroupID,
		ProxyMode:                 task.ProxyMode,
		SuperMode:                 task.SuperMode,
		SuperModeBase:             task.SuperModeBase,
		ProjectID:                 task.ProjectID,
		ProjectName:               task.ProjectName,
		ScreenID:                  task.ScreenID,
		SKUID:                     task.SKUID,
		SessionName:               task.SessionName,
		TicketLevel:               task.TicketLevel,
		TicketDisplay:             task.TicketDisplay,
		TicketPrice:               task.TicketPrice,
		SaleStart:                 task.SaleStart,
		SaleStatus:                task.SaleStatus,
		LinkID:                    task.LinkID,
		IsHotProject:              true,
		TaskMode:                  task.TaskMode,
		DurationMode:              task.DurationMode,
		SelectedTickets:           task.SelectedTickets,
		OrderType:                 task.OrderType,
		PayMoney:                  task.PayMoney,
		BuyerInfo:                 task.BuyerInfo,
		Buyer:                     task.Buyer,
		Tel:                       task.Tel,
		DeliverInfo:               task.DeliverInfo,
		Phone:                     task.Phone,
		TimeSyncStrategy:          task.TimeSyncStrategy,
		Quantity:                  task.Quantity,
		StartAt:                   task.StartAt,
		EndAt:                     task.EndAt,
		PollIntervalMillis:        1000,
		RushPollIntervalMillis:    1000,
		RestockPollIntervalMillis: task.RestockPollIntervalMillis,
	}); err != nil {
		t.Fatalf("UpdateTask: %v", err)
	}

	offsetMs := int64(2500)
	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{
		result: timesync.Result{OffsetMillis: offsetMs, AverageRTTMillis: 20},
	})
	startedAt := time.Now()
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	totalElapsed := time.Since(startedAt)
	if updated.OrderID != "ORDER-BURST-5" {
		t.Fatalf("OrderID = %q, want ORDER-BURST-5", updated.OrderID)
	}
	if prepareCalls.Load() < 1 || prepareCalls.Load() > 3 {
		t.Fatalf("prepare calls = %d, want 1..3 with 429 early-abort + fresh ptoken", prepareCalls.Load())
	}
	if createCalls.Load() != openingBurstCreateAttempts {
		t.Fatalf("create calls = %d, want %d", createCalls.Load(), openingBurstCreateAttempts)
	}
	if totalElapsed >= 900*time.Millisecond {
		t.Fatalf("5 opening requests took %v, want < 900ms (must not sleep full 1000ms interval)", totalElapsed)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(timestamps) != openingBurstCreateAttempts {
		t.Fatalf("captured timestamps = %d, want %d", len(timestamps), openingBurstCreateAttempts)
	}
	if timestamps[len(timestamps)-1] <= timestamps[0] {
		t.Fatalf("expected refreshed timestamps across retries, got %v", timestamps)
	}
	minExpectedCalibrated := startedAt.Add(time.Duration(offsetMs)*time.Millisecond).UnixMilli() - 200
	if timestamps[0] < minExpectedCalibrated {
		t.Fatalf("first createV2 timestamp = %d, want calibrated >= %d", timestamps[0], minExpectedCalibrated)
	}
}

func TestRunnerSavesOrderIDImmediatelyBeforePayParamSucceeds(t *testing.T) {
	payGate := make(chan struct{})
	var payAttempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-EARLY-SAVE", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			if payAttempts.Add(1) == 1 {
				<-payGate
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-EARLY-SAVE"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	// Verify OrderID is persisted in DB BEFORE getPayParam returns.
	deadline := time.Now().Add(3 * time.Second)
	savedEarly := false
	for time.Now().Before(deadline) {
		current, err := taskStore.GetTask(context.Background(), task.ID)
		if err == nil && current.OrderID == "ORDER-EARLY-SAVE" && current.Status == "running" {
			savedEarly = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	close(payGate)
	if !savedEarly {
		t.Fatal("OrderID was not saved immediately before getPayParam completed")
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-EARLY-SAVE" || updated.PaymentURL == "" {
		t.Fatalf("unexpected final task: orderID=%q paymentURL=%q", updated.OrderID, updated.PaymentURL)
	}
}

func TestRunnerFirstRequestNeverFiresBeforeSaleStart(t *testing.T) {
	var firstPrepareAt atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			w.WriteHeader(http.StatusNoContent)
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(false))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			firstPrepareAt.CompareAndSwap(0, time.Now().UnixNano())
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-SAFE-1", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-SAFE-1"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	saleStart := time.Now().Add(600 * time.Millisecond).Truncate(time.Millisecond)
	// Use RFC3339Nano via plain Wait test: createRunnableTaskAt uses second precision, so pick next whole second >= 500ms away.
	saleStart = time.Now().Add(1200 * time.Millisecond).Truncate(time.Second)
	taskStore, task := createRunnableTaskAt(t, saleStart)
	defer taskStore.Close()

	offset := 150 * time.Millisecond
	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{
		result: timesync.Result{OffsetMillis: offset.Milliseconds(), AverageRTTMillis: 25},
	})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-SAFE-1" {
		t.Fatalf("OrderID = %q, want ORDER-SAFE-1", updated.OrderID)
	}
	prepareTime := time.Unix(0, firstPrepareAt.Load()).Add(offset)
	delta := prepareTime.Sub(saleStart)
	if delta < 0 {
		t.Fatalf("first prepare fired EARLY by %v (must never fire before saleStart)", -delta)
	}
	if delta > 120*time.Millisecond {
		t.Fatalf("first prepare fired late by %v, want <= 120ms", delta)
	}
}

func TestRunnerStaggeredPipeliningDoesNotWaitForSlowFirst429(t *testing.T) {
	var createCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			callNum := createCalls.Add(1)
			if callNum == 1 {
				// Simulate Shot #1 stalling in a congested gateway for 350ms before returning 429.
				time.Sleep(350 * time.Millisecond)
				w.WriteHeader(http.StatusTooManyRequests)
				writeRunnerJSON(t, w, map[string]any{"code": 429, "message": "too many requests"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-STAGGERED-2", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-STAGGERED-2"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	startedAt := time.Now()
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	elapsed := time.Since(startedAt)
	if updated.OrderID != "ORDER-STAGGERED-2" {
		t.Fatalf("OrderID = %q, want ORDER-STAGGERED-2", updated.OrderID)
	}
	if elapsed < 350*time.Millisecond {
		t.Fatalf("opening round 1 must be strict single-flight (wait for slow Shot #1 before Shot #2), got elapsed = %v", elapsed)
	}
}

func TestRunnerSustained10sHighDensityAcrossMultipleRounds(t *testing.T) {
	var prepareCalls atomic.Int32
	var createCalls atomic.Int32
	var shot1Timestamp atomic.Int64
	var shot6Timestamp atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			ts := int64(0)
			if v, ok := body["timestamp"].(float64); ok {
				ts = int64(v)
			}
			shot := createCalls.Add(1)
			if shot == 1 {
				shot1Timestamp.Store(ts)
			}
			// All 5 shots in Round 1 fail with 429; Shot #1 of Round 2 (6th total shot) succeeds.
			if shot <= openingBurstCreateAttempts {
				w.WriteHeader(http.StatusTooManyRequests)
				writeRunnerJSON(t, w, map[string]any{"code": 429, "message": "too many requests"})
				return
			}
			shot6Timestamp.Store(ts)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-ROUND-2", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-ROUND-2"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	startedAt := time.Now()
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	elapsed := time.Since(startedAt)
	if updated.OrderID != "ORDER-ROUND-2" {
		t.Fatalf("OrderID = %q, want ORDER-ROUND-2", updated.OrderID)
	}
	if prepareCalls.Load() < 1 || prepareCalls.Load() > 3 {
		t.Fatalf("prepare calls = %d, want 1..3 with 429 early-abort + fresh ptoken", prepareCalls.Load())
	}
	if shot6Timestamp.Load() <= shot1Timestamp.Load() {
		t.Fatalf("Round 2 Shot #1 must rebuild fresh timestamp: shot1=%d shot6=%d", shot1Timestamp.Load(), shot6Timestamp.Load())
	}
	if elapsed >= 900*time.Millisecond {
		t.Fatalf("Round 1 (5 shots) + Round 2 took %v, want < 900ms", elapsed)
	}
}

func TestRunnerRushDoesNotAbortOnOpeningInventoryMiss(t *testing.T) {
	var createCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			shot := createCalls.Add(1)
			if shot <= 2 {
				writeRunnerJSON(t, w, map[string]any{"code": 100009, "msg": "库存不足"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-RUSH-SHOT-3", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-RUSH-SHOT-3"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-RUSH-SHOT-3" {
		t.Fatalf("OrderID = %q, want ORDER-RUSH-SHOT-3", updated.OrderID)
	}
	if createCalls.Load() < 3 {
		t.Fatalf("create calls = %d, want >= 3 (must not abort Rush batch after 2 inventory misses)", createCalls.Load())
	}
}

func TestRunnerRestockPivotsImmediatelyToSecondAvailableTicket(t *testing.T) {
	var detailCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			detailCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{
				"code": 0,
				"data": map[string]any{
					"projectId":  1001701,
					"name":       "测试双档回流",
					"hotProject": false,
					"screenList": []map[string]any{
						{
							"id":   3001,
							"name": "Day 1",
							"ticket_list": []map[string]any{
								{"id": 4001, "desc": "VIP", "price": 68000, "clickable": true, "sale_flag_number": 2},
								{"id": 4002, "desc": "普通票", "price": 38000, "clickable": true, "sale_flag_number": 2},
							},
						},
					},
				},
			})
		case "/api/ticket/order/prepare":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			skuID := int64(body["sku_id"].(float64))
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": fmt.Sprintf("tok-%d", skuID)}})
		case "/api/ticket/order/createV2":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			skuID := int64(body["sku_id"].(float64))
			if skuID == 4001 {
				writeRunnerJSON(t, w, map[string]any{"code": 100009, "msg": "库存不足"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-SECOND-TIER", "pay_money": 38000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-SECOND-TIER"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	task, err := taskStore.UpdateTask(context.Background(), task.ID, model.TaskInput{
		Name:                      task.Name,
		AccountID:                 task.AccountID,
		ProjectID:                 1001701,
		ProjectName:               "测试双档回流",
		ScreenID:                  3001,
		SKUID:                     4001,
		TaskMode:                  model.TaskModeRestock,
		DurationMode:              model.DurationModeUnlimited,
		SelectedTickets:           []model.TicketOption{{ProjectID: 1001701, ScreenID: 3001, SKUID: 4001, ScreenName: "Day 1", TicketLevel: "VIP", Price: 68000}, {ProjectID: 1001701, ScreenID: 3001, SKUID: 4002, ScreenName: "Day 1", TicketLevel: "普通票", Price: 38000}},
		Quantity:                  1,
		PayMoney:                  68000,
		Buyer:                     task.Buyer,
		Tel:                       task.Tel,
		BuyerInfo:                 task.BuyerInfo,
		DeliverInfo:               task.DeliverInfo,
		TimeSyncStrategy:          model.TimeSyncStrategyLocal,
		PollIntervalMillis:        1000,
		RestockPollIntervalMillis: 1000,
	})
	if err != nil {
		t.Fatalf("UpdateTask: %v", err)
	}

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-SECOND-TIER" {
		t.Fatalf("OrderID = %q, want ORDER-SECOND-TIER", updated.OrderID)
	}
	if detailCalls.Load() != 1 {
		t.Fatalf("detail calls = %d, want 1 (must pivot to 2nd tier immediately without re-polling)", detailCalls.Load())
	}
}

func TestRestockHotWaveAdaptiveInterval(t *testing.T) {
	saleStart := time.Date(2026, 12, 1, 18, 0, 0, 0, time.Local)
	if got := restockEffectivePollInterval(time.Second, time.Time{}, saleStart, saleStart.Add(2*time.Minute)); got != time.Second {
		t.Fatalf("cold interval = %v, want 1s", got)
	}
	if got := restockEffectivePollInterval(time.Second, time.Time{}, saleStart, saleStart.Add(10*time.Minute+5*time.Second)); got != 500*time.Millisecond {
		t.Fatalf("refund wave interval = %v, want 500ms", got)
	}
	if got := restockEffectivePollInterval(200*time.Millisecond, time.Now().Add(10*time.Second), saleStart, saleStart.Add(2*time.Minute)); got != 100*time.Millisecond {
		t.Fatalf("fast user interval = %v, want 100ms", got)
	}
	if got := restockEffectivePollInterval(65*time.Millisecond, time.Now().Add(10*time.Second), saleStart, saleStart.Add(2*time.Minute)); got != 65*time.Millisecond {
		t.Fatalf("65ms user interval = %v, want 65ms", got)
	}
}

func TestRunnerConcurrentProxyDuplicateOrderDoesNotKillWinningWorker(t *testing.T) {
	firstProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-1"}})
		case "/api/ticket/order/createV2":
			// Worker 1 returns 100079 immediately at T+10ms because Worker 2 already locked the order on the server.
			time.Sleep(10 * time.Millisecond)
			writeRunnerJSON(t, w, map[string]any{"code": 100079, "message": "duplicate"})
		default:
			t.Fatalf("unexpected first proxy path: %s", r.URL.Path)
		}
	}))
	defer firstProxy.Close()

	secondProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-2"}})
		case "/api/ticket/order/createV2":
			// Worker 2's winning response arrives 80ms later.
			time.Sleep(80 * time.Millisecond)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-SAVED-FROM-100079", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			time.Sleep(50 * time.Millisecond)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-SAVED-FROM-100079"}})
		default:
			t.Fatalf("unexpected second proxy path: %s", r.URL.Path)
		}
	}))
	defer secondProxy.Close()

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	groupID := createProxyGroupForRunner(t, taskStore, firstProxy.URL, secondProxy.URL)
	task = updateTaskProxyGroupWithMode(t, taskStore, task, groupID, model.ProxyModeConcurrent)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(nil, "http://show.bilibili.test"), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-SAVED-FROM-100079" {
		t.Fatalf("OrderID = %q, want ORDER-SAVED-FROM-100079", updated.OrderID)
	}
}

func TestHybridModeSkipsBlindRushWhenDispatchedLate(t *testing.T) {
	var infoCalls atomic.Int32
	var prepareCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mall-search-items/items_detail/info":
			infoCalls.Add(1)
			writeRunnerJSON(t, w, ticketDetailPayload(true))
		case "/api/ticket/linkgoods/list":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"list": []any{}}})
		case "/api/ticket/order/prepare":
			prepareCalls.Add(1)
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token"}})
		case "/api/ticket/order/createV2":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-LATE-RESTOCK", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-LATE-RESTOCK"}})
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createHybridTaskAt(t, time.Now().Add(-10*time.Second), 1, model.DurationModeUnlimited, "")
	defer taskStore.Close()

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-LATE-RESTOCK" {
		t.Fatalf("OrderID = %q, want ORDER-LATE-RESTOCK", updated.OrderID)
	}
	if infoCalls.Load() == 0 {
		t.Fatal("expected late-dispatched hybrid task to enter restock directly")
	}
	if prepareCalls.Load() != 1 {
		t.Fatalf("prepare calls = %d, want 1 (blind rush skipped)", prepareCalls.Load())
	}
}

func TestSuperModeRuntimeReorderByRTTAnd412Cooldown(t *testing.T) {
	rt := newSuperModeRuntime(model.Task{SuperMode: true})
	if rt == nil {
		t.Fatal("expected non-nil superModeRuntime")
	}
	if len(rt.baseURLs) != 2 || rt.baseURLs[0] != "https://show.bilibili.com" || rt.baseURLs[1] != "https://www.bilibili.cn" {
		t.Fatalf("unexpected superModeBaseURLs = %#v, want [show.bilibili.com, www.bilibili.cn]", rt.baseURLs)
	}
	// SuperMode V2: reorderByRTT must NEVER demote official show.bilibili.com to a cross-site alternate host.
	reordered, _, _ := rt.reorderByRTT([]biliticket.EdgeRouteSummary{
		{Host: "show.bilibili.com", SelectedIP: "1.1.1.1", SelectedRTTMs: 18},
		{Host: "www.bilibili.cn", SelectedIP: "3.3.3.3", SelectedRTTMs: 9},
	})
	if reordered {
		t.Fatal("reorderByRTT should keep show.bilibili.com pinned as primary")
	}
	if got := rt.currentBaseURL(); got != "https://show.bilibili.com" {
		t.Fatalf("currentBaseURL after RTT reorder = %q, want https://show.bilibili.com", got)
	}

	rt.mark412Cooldown(time.Minute)
	if rt.allHTTPSInCooldown() {
		t.Fatal("allHTTPSInCooldown = true after only 1 domain marked")
	}
	switched, _, nextLabel := rt.switchNextHTTPS()
	if !switched || nextLabel != "www.bilibili.cn" {
		t.Fatalf("switchNextHTTPS = (%v, %q), want www.bilibili.cn", switched, nextLabel)
	}

	rt.mark412Cooldown(time.Minute)
	if switched2, _, fallbackLabel := rt.switchNextHTTPS(); switched2 {
		t.Fatalf("expected no healthy domain left after both cooled, got (%v, %q)", switched2, fallbackLabel)
	}
	if !rt.allHTTPSInCooldown() {
		t.Fatal("allHTTPSInCooldown = false after both HTTPS domains marked")
	}
}

func TestIsCreateSoftBlockedCodes(t *testing.T) {
	for _, code := range []int64{900001, 900002, 221} {
		if !isCreateSoftBlocked(biliticket.OrderCreateResult{Code: code}) {
			t.Fatalf("expected code %d to be recognized as soft-blocked", code)
		}
	}
	if isCreateSoftBlocked(biliticket.OrderCreateResult{Code: 80110765}) {
		t.Fatal("code 80110765 (not-open boundary) must not be classified as soft-blocked")
	}
	if isCreateSoftBlocked(biliticket.OrderCreateResult{Code: 100009}) {
		t.Fatal("code 100009 (sold out) must not be classified as soft-blocked")
	}
	for _, code := range []int64{100041, 80110765} {
		if !isCreateNotOpenYet(biliticket.OrderCreateResult{Code: code}) {
			t.Fatalf("expected code %d to be recognized as not-open boundary", code)
		}
	}
	if isCreateNotOpenYet(biliticket.OrderCreateResult{Code: 900001}) {
		t.Fatal("code 900001 must not be classified as not-open boundary")
	}
	if got := softBlockBackoffWait(1, 50*time.Millisecond); got != softBlockRetryWaitStep1 {
		t.Fatalf("streak 1 backoff = %v, want %v", got, softBlockRetryWaitStep1)
	}
	if got := softBlockBackoffWait(2, 50*time.Millisecond); got != softBlockRetryWaitStep2 {
		t.Fatalf("streak 2 backoff = %v, want %v", got, softBlockRetryWaitStep2)
	}
	if got := softBlockBackoffWait(3, 50*time.Millisecond); got != softBlockRetryWaitStep3 {
		t.Fatalf("streak 3 backoff = %v, want %v", got, softBlockRetryWaitStep3)
	}
	if got := softBlockBackoffWait(1, time.Second); got != time.Second {
		t.Fatalf("streak 1 with 1s floor = %v, want 1s", got)
	}
	for i := 0; i < 100; i++ {
		j := applyOrderPacingJitter(100*time.Millisecond, 50*time.Millisecond)
		if j < 80*time.Millisecond || j > 120*time.Millisecond {
			t.Fatalf("jittered 100ms = %v, want in [80ms, 120ms]", j)
		}
		jFloor := applyOrderPacingJitter(55*time.Millisecond, 50*time.Millisecond)
		if jFloor < 50*time.Millisecond || jFloor > 66*time.Millisecond {
			t.Fatalf("jittered 55ms with 50ms floor = %v, want in [50ms, 66ms]", jFloor)
		}
		if got := applyOrderPacingJitter(40*time.Millisecond, 50*time.Millisecond); got != 50*time.Millisecond {
			t.Fatalf("jittered 40ms with 50ms floor = %v, want 50ms", got)
		}
	}
}

func TestRunnerSuperModeDoesNotSwitchOnPrepareBusinessErrorOr900001(t *testing.T) {
	var primaryPrepareCalls atomic.Int32
	var primaryCreateCalls atomic.Int32
	var fallbackCalls atomic.Int32
	var mu sync.Mutex
	var createTimes []time.Time

	primaryServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			if primaryPrepareCalls.Add(1) == 1 {
				// Simulate firing slightly before sale gate opens (business error, NOT edge failure).
				writeRunnerJSON(t, w, map[string]any{"code": 100009, "msg": "票档未开售"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-token-primary"}})
		case "/api/ticket/order/createV2":
			mu.Lock()
			createTimes = append(createTimes, time.Now())
			mu.Unlock()
			if primaryCreateCalls.Add(1) == 1 {
				writeRunnerJSON(t, w, map[string]any{"code": 900001, "msg": "请求被阻塞，可稍后重试"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-PRIMARY-900001", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-PRIMARY-900001"}})
		default:
			t.Fatalf("unexpected primary path: %s", r.URL.Path)
		}
	}))
	defer primaryServer.Close()

	fallbackServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackCalls.Add(1)
		t.Errorf("fallback server must NOT be used for prepare business error or 900001: %s", r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer fallbackServer.Close()

	originalBaseURLs := superModeBaseURLs
	superModeBaseURLs = []string{primaryServer.URL, fallbackServer.URL}
	t.Cleanup(func() {
		superModeBaseURLs = originalBaseURLs
	})

	taskStore, task := createRunnableTaskWithPollInterval(t, 50)
	defer taskStore.Close()
	task = updateTaskSuperMode(t, taskStore, task, true)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(primaryServer.Client(), primaryServer.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-PRIMARY-900001" {
		t.Fatalf("OrderID = %q, want ORDER-PRIMARY-900001", updated.OrderID)
	}
	if fallbackCalls.Load() != 0 {
		t.Fatalf("fallback calls = %d, want 0", fallbackCalls.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(createTimes) < 2 {
		t.Fatalf("create calls = %d, want >= 2", len(createTimes))
	}
	if gap := createTimes[1].Sub(createTimes[0]); gap < 140*time.Millisecond || gap > 450*time.Millisecond {
		t.Fatalf("opening 900001 fast retry gap = %v, want jittered range [140ms, 450ms] (no burstHalted freeze)", gap)
	}
}

func newPassThroughProxyServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outReq := r.Clone(r.Context())
		outReq.RequestURI = ""
		resp, err := http.DefaultTransport.RoundTrip(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vv := range resp.Header {
			for _, v := range vv {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestRunnerDirectIP412DoesNotSwitchDomain(t *testing.T) {
	originalWait := noProxyCreate412RetryWait
	noProxyCreate412RetryWait = 60 * time.Millisecond
	t.Cleanup(func() { noProxyCreate412RetryWait = originalWait })

	var firstCreateCalls atomic.Int32
	var fallbackCalls atomic.Int32
	firstServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "tok-direct-412"}})
		case "/api/ticket/order/createV2":
			if firstCreateCalls.Add(1) == 1 {
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`{"code":412,"message":"risk"}`))
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-DIRECT-412", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-DIRECT-412"}})
		default:
			t.Fatalf("unexpected primary path: %s", r.URL.Path)
		}
	}))
	defer firstServer.Close()
	fallbackServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackCalls.Add(1)
		t.Errorf("direct-IP HTTP 412 must NOT switch to fallback domain: %s", r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer fallbackServer.Close()

	originalBaseURLs := superModeBaseURLs
	superModeBaseURLs = []string{firstServer.URL, fallbackServer.URL}
	t.Cleanup(func() { superModeBaseURLs = originalBaseURLs })

	taskStore, task := createRunnableTask(t)
	defer taskStore.Close()
	task = updateTaskSuperMode(t, taskStore, task, true)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(firstServer.Client(), firstServer.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-DIRECT-412" {
		t.Fatalf("OrderID = %q, want ORDER-DIRECT-412", updated.OrderID)
	}
	if fallbackCalls.Load() != 0 {
		t.Fatalf("fallbackCalls = %d, want 0", fallbackCalls.Load())
	}
}

func TestRunnerNotOpenBoundary80110765FastRetriesWithoutBackoffOrDomainSwitch(t *testing.T) {
	var createCalls atomic.Int32
	var fallbackCalls atomic.Int32
	var mu sync.Mutex
	var createTimes []time.Time

	primaryServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-boundary"}})
		case "/api/ticket/order/createV2":
			mu.Lock()
			createTimes = append(createTimes, time.Now())
			mu.Unlock()
			if createCalls.Add(1) == 1 {
				writeRunnerJSON(t, w, map[string]any{"code": 80110765, "msg": "暂未开放购买"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-80110765-OK", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-80110765-OK"}})
		default:
			t.Fatalf("unexpected primary path: %s", r.URL.Path)
		}
	}))
	defer primaryServer.Close()

	fallbackServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackCalls.Add(1)
		t.Errorf("fallback server must NOT be used for 80110765 not-open boundary: %s", r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer fallbackServer.Close()

	originalBaseURLs := superModeBaseURLs
	superModeBaseURLs = []string{primaryServer.URL, fallbackServer.URL}
	t.Cleanup(func() {
		superModeBaseURLs = originalBaseURLs
	})

	taskStore, task := createRunnableTaskWithPollInterval(t, 500)
	defer taskStore.Close()
	task = updateTaskSuperMode(t, taskStore, task, true)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(primaryServer.Client(), primaryServer.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-80110765-OK" {
		t.Fatalf("OrderID = %q, want ORDER-80110765-OK", updated.OrderID)
	}
	if fallbackCalls.Load() != 0 {
		t.Fatalf("fallback calls = %d, want 0", fallbackCalls.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(createTimes) < 2 {
		t.Fatalf("create calls = %d, want >= 2", len(createTimes))
	}
	if gap := createTimes[1].Sub(createTimes[0]); gap >= 300*time.Millisecond {
		t.Fatalf("80110765 retry gap = %v, want fast retry < 300ms (no soft-block backoff)", gap)
	}
}

func TestRunnerHonorsRetryAfterHeaderOn429(t *testing.T) {
	var createCalls atomic.Int32
	var mu sync.Mutex
	var createTimes []time.Time

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"token": "prepared-ra"}})
		case "/api/ticket/order/createV2":
			mu.Lock()
			createTimes = append(createTimes, time.Now())
			mu.Unlock()
			if createCalls.Add(1) == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				writeRunnerJSON(t, w, map[string]any{"code": 429, "message": "too many requests"})
				return
			}
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"orderId": "ORDER-RETRY-AFTER", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			writeRunnerJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/order/ORDER-RETRY-AFTER"}})
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	taskStore, task := createRunnableTaskWithPollInterval(t, 50)
	defer taskStore.Close()
	task = updateTaskSuperMode(t, taskStore, task, false)

	manager := NewManagerWithTimeSync(taskStore, biliticket.NewClientWithBaseURL(server.Client(), server.URL), events.NewHub(), fakeTimeSync{})
	if _, err := manager.Dispatch(context.Background(), task.ID); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	updated := waitForTaskStatus(t, taskStore, task.ID, "waiting_payment")
	if updated.OrderID != "ORDER-RETRY-AFTER" {
		t.Fatalf("OrderID = %q, want ORDER-RETRY-AFTER", updated.OrderID)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(createTimes) < 2 {
		t.Fatalf("create calls = %d, want >= 2", len(createTimes))
	}
	if gap := createTimes[1].Sub(createTimes[0]); gap < 850*time.Millisecond {
		t.Fatalf("Retry-After 429 gap = %v, want >= 850ms", gap)
	}
}
