package runner

import (
	"testing"
	"time"

	"github.com/fdcs99/biligo-lite/internal/biliticket"
)

func TestClassifyOrderErrorCovers2026Q4Codes(t *testing.T) {
	tests := []struct {
		name     string
		res      biliticket.OrderCreateResult
		err      error
		opening  bool
		streak   int
		wantAct  orderAction
		minWait  time.Duration
		maxWait  time.Duration
	}{
		{name: "duplicate 100079", res: biliticket.OrderCreateResult{Code: 100079}, wantAct: actionDuplicateStop},
		{name: "limit reached 100048", res: biliticket.OrderCreateResult{Code: 100048}, wantAct: actionDuplicateStop},
		{name: "limit reached 80110758", res: biliticket.OrderCreateResult{Code: 80110758}, wantAct: actionDuplicateStop},
		{name: "ticket unavailable 80110655", res: biliticket.OrderCreateResult{Code: 80110655}, wantAct: actionTicketUnavailable},
		{name: "ticket unavailable 100017", res: biliticket.OrderCreateResult{Code: 100017}, wantAct: actionTicketUnavailable},
		{name: "5s shield code 3", res: biliticket.OrderCreateResult{Code: 3}, wantAct: actionRePrepare, minWait: 4800 * time.Millisecond, maxWait: 4800 * time.Millisecond},
		{name: "soft block 100001", res: biliticket.OrderCreateResult{Code: 100001}, opening: false, streak: 1, wantAct: actionSoftBlock, minWait: 600 * time.Millisecond, maxWait: 600 * time.Millisecond},
		{name: "pay money 100034", res: biliticket.OrderCreateResult{Code: 100034, PayMoney: 8800}, wantAct: actionUpdatePayMoney},
		{name: "token expired 100051", res: biliticket.OrderCreateResult{Code: 100051}, wantAct: actionRePrepare},
		{name: "not open 80110765", res: biliticket.OrderCreateResult{Code: 80110765}, opening: true, wantAct: actionNotOpenFastRetry, minWait: 50 * time.Millisecond, maxWait: 50 * time.Millisecond},
		{name: "stock miss 80110430", res: biliticket.OrderCreateResult{Code: 80110430}, wantAct: actionStockMiss},
		{name: "opening 900001 fast jitter", res: biliticket.OrderCreateResult{Code: 900001}, opening: true, streak: 1, wantAct: actionSoftBlock, minWait: 150 * time.Millisecond, maxWait: 350 * time.Millisecond},
		{name: "restock 900001 step 1", res: biliticket.OrderCreateResult{Code: 900001}, opening: false, streak: 1, wantAct: actionSoftBlock, minWait: 600 * time.Millisecond, maxWait: 600 * time.Millisecond},
		{name: "restock 80110343 step 2", res: biliticket.OrderCreateResult{Code: 80110343}, opening: false, streak: 2, wantAct: actionSoftBlock, minWait: 1200 * time.Millisecond, maxWait: 1200 * time.Millisecond},
		{name: "restock 900001 step 3", res: biliticket.OrderCreateResult{Code: 900001}, opening: false, streak: 3, wantAct: actionSoftBlock, minWait: 2000 * time.Millisecond, maxWait: 2000 * time.Millisecond},
		{name: "http 412", err: biliticket.HTTPStatusError{StatusCode: 412}, wantAct: actionRisk412},
		{name: "http 429 honors Retry-After", err: biliticket.HTTPStatusError{StatusCode: 429, RetryAfter: 2 * time.Second}, opening: true, wantAct: actionRateLimit, minWait: 2 * time.Second, maxWait: 2 * time.Second},
		{name: "http 429 caps opening Retry-After", err: biliticket.HTTPStatusError{StatusCode: 429, RetryAfter: 30 * time.Second}, opening: true, wantAct: actionRateLimit, minWait: 5 * time.Second, maxWait: 5 * time.Second},
		{name: "hard risk 100044", res: biliticket.OrderCreateResult{Code: 100044}, wantAct: actionHardStop},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := classifyOrderError(tt.res, tt.err, tt.opening, tt.streak)
			if d.action != tt.wantAct {
				t.Fatalf("action = %v, want %v", d.action, tt.wantAct)
			}
			if tt.minWait > 0 && d.wait < tt.minWait {
				t.Fatalf("wait = %v, want >= %v", d.wait, tt.minWait)
			}
			if tt.maxWait > 0 && d.wait > tt.maxWait {
				t.Fatalf("wait = %v, want <= %v", d.wait, tt.maxWait)
			}
		})
	}
}
