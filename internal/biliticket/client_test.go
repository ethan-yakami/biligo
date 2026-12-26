package biliticket

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/fdcs99/biligo-lite/internal/model"
)

func TestCheckSelectedTicketsShortCircuitsOn412(t *testing.T) {
	var getV2Calls, infoByDateCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/ticket/project/getV2":
			getV2Calls.Add(1)
			w.WriteHeader(http.StatusPreconditionFailed)
		case "/api/ticket/project/infoByDate":
			infoByDateCalls.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	c := NewClientWithBaseURL(srv.Client(), srv.URL)
	task := model.Task{
		ProjectID:   1001,
		ProjectType: 2,
		SelectedTickets: []model.TicketOption{
			{ProjectID: 1001, ScreenID: 10, SKUID: 20, ScreenName: "2026-01-01", Display: "【起售时间：2026-12-25】"},
		},
	}
	_, _, err := c.CheckSelectedTickets(context.Background(), task, "SESSDATA=abc")
	if HTTPStatusCode(err) != http.StatusPreconditionFailed {
		t.Fatalf("HTTPStatusCode = %d, want 412", HTTPStatusCode(err))
	}
	if getV2Calls.Load() != 1 || infoByDateCalls.Load() != 0 {
		t.Fatalf("calls getV2=%d infoByDate=%d, want 1/0", getV2Calls.Load(), infoByDateCalls.Load())
	}
}

func TestCheckSelectedTicketsSkipsInfoByDateForType1(t *testing.T) {
	var infoByDateCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/ticket/project/getV2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{"project_type": 1, "screen_list": []any{}},
			})
		case "/api/ticket/project/infoByDate":
			infoByDateCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{}})
		}
	}))
	defer srv.Close()

	c := NewClientWithBaseURL(srv.Client(), srv.URL)
	task := model.Task{
		ProjectID:   1001,
		ProjectType: 1,
		SelectedTickets: []model.TicketOption{
			{ProjectID: 1001, ScreenID: 10, SKUID: 20, ScreenName: "2026-01-01"},
		},
	}
	_, _, err := c.CheckSelectedTickets(context.Background(), task, "SESSDATA=abc")
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if infoByDateCalls.Load() != 0 {
		t.Fatalf("project_type=1 must never call infoByDate, got %d", infoByDateCalls.Load())
	}
}
