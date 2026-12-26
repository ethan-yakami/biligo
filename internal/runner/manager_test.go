package runner

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fdcs99/biligo-lite/internal/biliticket"
	"github.com/fdcs99/biligo-lite/internal/events"
	"github.com/fdcs99/biligo-lite/internal/model"
	"github.com/fdcs99/biligo-lite/internal/store"
	"github.com/fdcs99/biligo-lite/internal/timesync"
)

type fakeClock struct{}

func (fakeClock) Sync(context.Context) (timesync.Result, error) {
	return timesync.Result{Source: "bilibili", OffsetMillis: 0, SyncedAt: time.Now()}, nil
}

func waitTaskStatus(t *testing.T, st *store.Store, taskID int64, want string) model.Task {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		tk, err := st.GetTask(context.Background(), taskID)
		if err == nil && tk.Status == want {
			return tk
		}
		time.Sleep(25 * time.Millisecond)
	}
	tk, _ := st.GetTask(context.Background(), taskID)
	t.Fatalf("task %d status = %q (msg=%q), want %q", taskID, tk.Status, tk.LastMessage, want)
	return tk
}

func TestManagerUnifiedRushSingleFlightAndGetPayParam(t *testing.T) {
	var createCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"token": "tok-lite"}})
		case "/api/ticket/order/createV2":
			n := createCalls.Add(1)
			if n == 1 {
				time.Sleep(180 * time.Millisecond)
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 80110765, "msg": "未开售"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"orderId": "LITE-ORDER-1", "pay_money": 68000}})
		case "/api/ticket/order/getPayParam":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/LITE-ORDER-1"}})
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	acc, _ := st.CreateAccount(context.Background(), model.AccountInput{Name: "A1", Cookie: "SESSDATA=x; DedeUserID=999"})
	tk, err := st.CreateTask(context.Background(), model.TaskInput{
		Name: "T1", AccountID: acc.ID, TaskMode: model.TaskModeRush,
		ProjectID: 1001, ScreenID: 1, SKUID: 2, Quantity: 1,
		SaleStart: time.Now().Add(-time.Second).Format("2006-01-02 15:04:05"),
		TimeSyncStrategy: model.TimeSyncStrategyLocal,
	})
	if err != nil {
		t.Fatal(err)
	}

	mgr := NewManagerWithTimeSync(st, biliticket.NewClientWithBaseURL(srv.Client(), srv.URL), events.NewHub(), fakeClock{})
	if _, err := mgr.Dispatch(context.Background(), tk.ID); err != nil {
		t.Fatal(err)
	}
	done := waitTaskStatus(t, st, tk.ID, "waiting_payment")
	if done.OrderID != "LITE-ORDER-1" || done.PaymentQRImageDataURL == "" {
		t.Fatalf("unexpected finished task: %+v", done)
	}
	if createCalls.Load() != 2 {
		t.Fatalf("createCalls = %d, want 2", createCalls.Load())
	}
}

func TestManagerStopSiblingsOnSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/ticket/order/prepare":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"token": "tok-sib"}})
		case "/api/ticket/order/createV2":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"orderId": "SIB-WIN", "pay_money": 100}})
		case "/api/ticket/order/getPayParam":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"code_url": "https://pay.example.test/SIB-WIN"}})
		}
	}))
	defer srv.Close()

	st, _ := store.Open(":memory:")
	defer st.Close()
	acc, _ := st.CreateAccount(context.Background(), model.AccountInput{Name: "A1", Cookie: "SESSDATA=x; DedeUserID=777"})
	t1, _ := st.CreateTask(context.Background(), model.TaskInput{
		Name: "Winner", AccountID: acc.ID, TaskMode: model.TaskModeRush,
		ProjectID: 1001, ScreenID: 1, SKUID: 2, Quantity: 1,
		SaleStart: time.Now().Add(-time.Second).Format("2006-01-02 15:04:05"),
		TimeSyncStrategy: model.TimeSyncStrategyLocal, StopSiblingsOnSuccess: true,
	})
	t2, _ := st.CreateTask(context.Background(), model.TaskInput{
		Name: "Sibling", AccountID: acc.ID, TaskMode: model.TaskModeRush,
		ProjectID: 1001, ScreenID: 1, SKUID: 3, Quantity: 1,
		SaleStart: time.Now().Add(10 * time.Minute).Format("2006-01-02 15:04:05"),
		TimeSyncStrategy: model.TimeSyncStrategyLocal, StopSiblingsOnSuccess: true,
	})

	mgr := NewManagerWithTimeSync(st, biliticket.NewClientWithBaseURL(srv.Client(), srv.URL), events.NewHub(), fakeClock{})
	_, _ = mgr.Dispatch(context.Background(), t2.ID)
	_, _ = mgr.Dispatch(context.Background(), t1.ID)

	waitTaskStatus(t, st, t1.ID, "waiting_payment")
	sib := waitTaskStatus(t, st, t2.ID, "paused")
	if sib.Status != "paused" {
		t.Fatalf("sibling status = %q, want paused", sib.Status)
	}
}
