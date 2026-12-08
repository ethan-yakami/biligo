package biliticket

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEdgeRouteSelectorPinsFastestOfficialIPAndFailsOverOnTimeout(t *testing.T) {
	var fastStalled atomic.Bool
	var mu sync.Mutex
	dialedAddrs := make([]string, 0)

	baseDialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
		mu.Lock()
		dialedAddrs = append(dialedAddrs, addr)
		mu.Unlock()

		switch addr {
		case "61.170.80.64:443":
			if fastStalled.Load() {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			c1, c2 := net.Pipe()
			_ = c2.Close()
			return c1, nil
		case "61.170.80.67:443":
			c1, c2 := net.Pipe()
			_ = c2.Close()
			return c1, nil
		default:
			return nil, errors.New("unexpected dial target: " + addr)
		}
	}

	selector := newEdgeRouteSelector(baseDialer)
	selector.failoverWindow = 60 * time.Millisecond // keep unit test fast while exercising exact timeout failover
	selector.resolveIPs = func(ctx context.Context, host string) []string {
		return []string{"61.170.80.67", "61.170.80.64"}
	}
	selector.probeIP = func(ctx context.Context, host, ip string) (edgeCandidate, error) {
		if ip == "61.170.80.67" {
			return edgeCandidate{ip: ip, warmRTT: 342 * time.Millisecond, handshakeMs: 360}, nil
		}
		return edgeCandidate{ip: ip, warmRTT: 38 * time.Millisecond, handshakeMs: 55}, nil
	}

	summaries := selector.OptimizeHosts(context.Background(), []string{"https://www.bilibili.cn"})
	if len(summaries) != 1 {
		t.Fatalf("summaries len = %d, want 1", len(summaries))
	}
	if summaries[0].SelectedIP != "61.170.80.64" || summaries[0].SelectedRTTMs != 38 || summaries[0].SlowestRTTMs != 342 {
		t.Fatalf("unexpected summary: %+v", summaries[0])
	}

	// 1. Healthy state: must dial fastest official IP 61.170.80.64:443 directly.
	conn, err := selector.DialContext(context.Background(), "tcp", "www.bilibili.cn:443")
	if err != nil {
		t.Fatalf("DialContext healthy: %v", err)
	}
	_ = conn.Close()
	if len(dialedAddrs) != 1 || dialedAddrs[0] != "61.170.80.64:443" {
		t.Fatalf("dialedAddrs = %v, want [61.170.80.64:443]", dialedAddrs)
	}

	// 2. Primary IP stalls: must auto-failover within failoverWindow to 61.170.80.67:443 and penalize .64.
	fastStalled.Store(true)
	started := time.Now()
	conn2, err := selector.DialContext(context.Background(), "tcp", "www.bilibili.cn:443")
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("DialContext failover: %v", err)
	}
	_ = conn2.Close()
	if elapsed > 250*time.Millisecond {
		t.Fatalf("failover took %v, expected fast failover near 60ms", elapsed)
	}
	if len(dialedAddrs) != 3 || dialedAddrs[1] != "61.170.80.64:443" || dialedAddrs[2] != "61.170.80.67:443" {
		t.Fatalf("unexpected failover dial sequence: %v", dialedAddrs)
	}

	// 3. Subsequent dial during penalty window must skip stalled .64 immediately (0ms wait).
	started = time.Now()
	conn3, err := selector.DialContext(context.Background(), "tcp", "www.bilibili.cn:443")
	elapsed = time.Since(started)
	if err != nil {
		t.Fatalf("DialContext after penalty: %v", err)
	}
	_ = conn3.Close()
	if elapsed > 30*time.Millisecond {
		t.Fatalf("penalized IP was not skipped immediately, took %v", elapsed)
	}
	if dialedAddrs[len(dialedAddrs)-1] != "61.170.80.67:443" {
		t.Fatalf("last dial = %q, want 61.170.80.67:443", dialedAddrs[len(dialedAddrs)-1])
	}
}

func TestEdgeRouteSelectorFallsBackToSystemDefaultDNSWhenAllCandidatesFail(t *testing.T) {
	var defaultDNSReached atomic.Bool
	baseDialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == "show.bilibili.com:443" {
			defaultDNSReached.Store(true)
			c1, c2 := net.Pipe()
			_ = c2.Close()
			return c1, nil
		}
		return nil, errors.New("connection refused")
	}

	selector := newEdgeRouteSelector(baseDialer)
	selector.failoverWindow = 50 * time.Millisecond
	selector.resolveIPs = func(ctx context.Context, host string) []string {
		return []string{"183.131.147.30", "183.131.147.28"}
	}
	selector.probeIP = func(ctx context.Context, host, ip string) (edgeCandidate, error) {
		return edgeCandidate{ip: ip, warmRTT: 35 * time.Millisecond}, nil
	}
	_ = selector.OptimizeHosts(context.Background(), []string{"https://show.bilibili.com"})

	conn, err := selector.DialContext(context.Background(), "tcp", "show.bilibili.com:443")
	if err != nil {
		t.Fatalf("DialContext default DNS fallback failed: %v", err)
	}
	_ = conn.Close()
	if !defaultDNSReached.Load() {
		t.Fatal("expected fallback to default hostname dial show.bilibili.com:443")
	}
}

func TestIsUsablePublicEdgeIPFiltersFakeIPAndPrivateRanges(t *testing.T) {
	blocked := []string{
		"127.0.0.1",
		"0.0.0.0",
		"10.0.0.1",
		"192.168.1.1",
		"172.16.5.4",
		"198.18.0.206", // Clash / Surge TUN Fake-IP
		"198.19.255.1", // Clash / Surge TUN Fake-IP upper half
		"100.64.10.2",  // CGNAT
		"::1",
	}
	for _, raw := range blocked {
		if isUsablePublicEdgeIP(net.ParseIP(raw)) {
			t.Fatalf("expected %s to be filtered out", raw)
		}
	}

	allowed := []string{
		"183.131.147.30",
		"61.170.80.64",
		"198.20.1.1",
	}
	for _, raw := range allowed {
		if !isUsablePublicEdgeIP(net.ParseIP(raw)) {
			t.Fatalf("expected public edge IP %s to be allowed", raw)
		}
	}
}
