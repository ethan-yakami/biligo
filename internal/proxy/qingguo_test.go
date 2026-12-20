package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/fdcs99/biligo/internal/model"
)

func TestPullQingguoParsesAndFallsBackWhenRegionExhausted(t *testing.T) {
	var regionalCalls atomic.Int32
	var nationwideCalls atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("key") != "TESTKEY1" {
			t.Fatalf("unexpected key: %s", r.URL.Query().Get("key"))
		}
		if r.URL.Query().Get("area") != "" {
			if regionalCalls.Add(1) == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": "SUCCESS",
					"data": []map[string]any{
						{"proxy_ip": "61.170.225.224", "server": "60.188.69.234:10230", "area": "上海市上海市", "isp": "电信"},
						{"proxy_ip": "223.167.21.27", "server": "222.139.246.38:10160", "area": "上海市上海市", "isp": "联通"},
					},
				})
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code":    "NO_RESOURCE_FOUND",
				"message": "资源不足",
			})
			return
		}
		nationwideCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": "SUCCESS",
			"data": []map[string]any{
				{"proxy_ip": "61.132.52.226", "server": "223.111.120.62:10142", "area": "江苏省南京市", "isp": "电信"},
			},
		})
	}))
	defer server.Close()

	group := model.ProxyGroup{
		Name:        "青果测试",
		Type:        model.ProxyGroupTypeAPI,
		APIProvider: model.ProxyProviderQingguo,
		APIConfig: map[string]string{
			"authKey":       "TESTKEY1",
			"authPwd":       "TESTPWD1",
			"num":           "3",
			"area":          "310000,320100",
			"isp":           "电信",
			"proxyProtocol": "http",
			"fastFilter":    "false",
			"endpoint":      server.URL,
		},
	}

	nodes, err := PullQingguo(context.Background(), group)
	if err != nil {
		t.Fatalf("PullQingguo: %v", err)
	}
	if len(nodes) != 3 {
		t.Fatalf("nodes len = %d, want 3", len(nodes))
	}
	// ISP filter ("电信") should prioritize the 2 telecom nodes ahead of the unicom node.
	if nodes[0].Host != "60.188.69.234" || nodes[0].Port != 10230 || nodes[0].Username != "TESTKEY1" || nodes[0].Password != "TESTPWD1" {
		t.Fatalf("unexpected first node: %#v", nodes[0])
	}
	if nodes[1].Host != "223.111.120.62" || nodes[1].Port != 10142 {
		t.Fatalf("expected second node to be Nanjing telecom prioritized ahead of unicom, got: %#v", nodes[1])
	}
	if nationwideCalls.Load() == 0 {
		t.Fatal("expected nationwide fallback call when regional pool returned fewer than requested")
	}
}
