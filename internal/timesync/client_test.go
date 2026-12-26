package timesync

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAggregateDropsMinAndMaxOffset(t *testing.T) {
	result, err := Aggregate([]Sample{
		{OffsetMillis: 100, RTTMillis: 10},
		{OffsetMillis: 2, RTTMillis: 20},
		{OffsetMillis: 4, RTTMillis: 30},
		{OffsetMillis: 1, RTTMillis: 40},
		{OffsetMillis: 3, RTTMillis: 50},
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	if result.OffsetMillis != 3 {
		t.Fatalf("OffsetMillis = %d, want 3", result.OffsetMillis)
	}
	if result.AverageRTTMillis != 33 {
		t.Fatalf("AverageRTTMillis = %d, want 33", result.AverageRTTMillis)
	}
	if result.MinRTTMillis != 10 {
		t.Fatalf("MinRTTMillis = %d, want 10", result.MinRTTMillis)
	}
	if result.AveragedSampleCount != 3 || result.TotalSampleCount != 5 {
		t.Fatalf("sample counts = %d/%d, want 3/5", result.AveragedSampleCount, result.TotalSampleCount)
	}
}

func TestClientSyncRequestsFiveSamples(t *testing.T) {
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code":    0,
			"message": "0",
			"ttl":     1,
			"data": map[string]any{
				"timestamp": time.Now().Unix(),
				"microtime": time.Now().UnixMilli(),
			},
		})
	}))
	defer server.Close()

	client := NewClientWithEndpoint(server.Client(), server.URL)
	result, err := client.Sync(context.Background())
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if calls != 5 {
		t.Fatalf("calls = %d, want 5", calls)
	}
	if result.AveragedSampleCount != 3 {
		t.Fatalf("AveragedSampleCount = %d, want 3", result.AveragedSampleCount)
	}
}

func TestAggregateLowRTTPrefersLowestLatencySamples(t *testing.T) {
	result, err := AggregateLowRTT([]Sample{
		{OffsetMillis: 90, RTTMillis: 240},
		{OffsetMillis: 12, RTTMillis: 25},
		{OffsetMillis: 14, RTTMillis: 30},
		{OffsetMillis: 70, RTTMillis: 180},
		{OffsetMillis: 10, RTTMillis: 20},
	})
	if err != nil {
		t.Fatalf("AggregateLowRTT: %v", err)
	}
	if result.OffsetMillis != 12 {
		t.Fatalf("OffsetMillis = %d, want 12", result.OffsetMillis)
	}
	if result.AverageRTTMillis != 25 {
		t.Fatalf("AverageRTTMillis = %d, want 25", result.AverageRTTMillis)
	}
	if result.MinRTTMillis != 20 {
		t.Fatalf("MinRTTMillis = %d, want 20", result.MinRTTMillis)
	}
	if result.AveragedSampleCount != 3 || result.TotalSampleCount != 5 {
		t.Fatalf("sample counts = %d/%d, want 3/5", result.AveragedSampleCount, result.TotalSampleCount)
	}
}

func TestClientSyncPreciseWarmsConnectionBeforeSampling(t *testing.T) {
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("User-Agent") == "" {
			t.Fatal("expected User-Agent header on time sync request")
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code":    0,
			"message": "0",
			"ttl":     1,
			"data": map[string]any{
				"timestamp": time.Now().Unix(),
				"microtime": time.Now().UnixMilli(),
			},
		})
	}))
	defer server.Close()

	client := NewClientWithEndpoint(server.Client(), server.URL)
	result, err := client.SyncPrecise(context.Background())
	if err != nil {
		t.Fatalf("SyncPrecise: %v", err)
	}
	if calls != 8 {
		t.Fatalf("calls = %d, want 8 (1 warmup + 7 samples)", calls)
	}
	if result.Source != "bilibili" {
		t.Fatalf("Source = %q, want bilibili", result.Source)
	}
	if result.AveragedSampleCount != 3 {
		t.Fatalf("AveragedSampleCount = %d, want 3", result.AveragedSampleCount)
	}
}
