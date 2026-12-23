package biliticket

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	edgeFailoverDialTimeout = 400 * time.Millisecond
	edgeDNSResolveTimeout   = 1200 * time.Millisecond
	edgeProbeIPTimeout      = 2200 * time.Millisecond
	edgeProbeDialTimeout    = 1000 * time.Millisecond
	edgeCacheFreshTTL       = 10 * time.Minute
	edgePenaltyCooldown     = 60 * time.Second
	edgeMaxCandidatesPerHost = 10
	edgeProbeConcurrency    = 6
)

var defaultPublicDNSServers = []string{
	"223.5.5.5:53",
	"119.29.29.29:53",
	"114.114.114.114:53",
	"180.76.76.76:53",
}

var trackedOfficialHosts = map[string]bool{
	"show.bilibili.com": true,
	"www.bilibili.cn":   true,
	"www.biligo.com":    true,
	"mall.bilibili.com": true,
	"api.bilibili.com":  true,
}

// EdgeRouteSummary describes the probe outcome for one official domain.
type EdgeRouteSummary struct {
	Host            string
	SelectedIP      string
	SelectedRTTMs   int64
	SlowestRTTMs    int64
	TestedCount     int
	ValidCount      int
	PrimarySwitched bool
}

func (s EdgeRouteSummary) FormatLogSegment() string {
	if s.SelectedIP == "" {
		return ""
	}
	if s.ValidCount >= 2 && s.SlowestRTTMs > s.SelectedRTTMs {
		return fmt.Sprintf("%s -> %s (%dms, 最慢候选%dms/%d个)", s.Host, s.SelectedIP, s.SelectedRTTMs, s.SlowestRTTMs, s.ValidCount)
	}
	return fmt.Sprintf("%s -> %s (%dms)", s.Host, s.SelectedIP, s.SelectedRTTMs)
}

type edgeCandidate struct {
	ip          string
	warmRTT     time.Duration
	handshakeMs int64
}

type hostEdgeEntry struct {
	candidates []edgeCandidate
	probedAt   time.Time
	probing    bool
}

type dialContextFunc func(ctx context.Context, network, address string) (net.Conn, error)
type resolveHostIPsFunc func(ctx context.Context, host string) []string
type probeHostIPFunc func(ctx context.Context, host, ip string) (edgeCandidate, error)

type edgeRouteSelector struct {
	baseDialer     dialContextFunc
	failoverWindow time.Duration
	resolveIPs     resolveHostIPsFunc
	probeIP        probeHostIPFunc
	trackedHosts   map[string]bool

	mu             sync.RWMutex
	entries        map[string]*hostEdgeEntry
	penalizedUntil map[string]time.Time
}

func newEdgeRouteSelector(baseDialer dialContextFunc) *edgeRouteSelector {
	if baseDialer == nil {
		baseDialer = (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext
	}
	copiedHosts := make(map[string]bool, len(trackedOfficialHosts))
	for host, ok := range trackedOfficialHosts {
		copiedHosts[host] = ok
	}
	s := &edgeRouteSelector{
		baseDialer:     baseDialer,
		failoverWindow: edgeFailoverDialTimeout,
		trackedHosts:   copiedHosts,
		entries:        make(map[string]*hostEdgeEntry),
		penalizedUntil: make(map[string]time.Time),
	}
	s.resolveIPs = defaultResolveOfficialHostIPs
	s.probeIP = defaultProbeOfficialHostIP
	return s
}

func (s *edgeRouteSelector) isTracked(host string) bool {
	if s == nil {
		return false
	}
	return s.trackedHosts[strings.ToLower(strings.TrimSpace(host))]
}

// DialContext dials the fastest healthy official IP with a 400ms fast-failover
// window, falling back to the runner-up IP and finally system default DNS.
func (s *edgeRouteSelector) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if s == nil {
		return (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext(ctx, network, addr)
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || port != "443" || !s.isTracked(host) {
		return s.baseDialer(ctx, network, addr)
	}
	host = strings.ToLower(host)

	candidates, staleOrMissing := s.activeCandidates(host)
	if staleOrMissing {
		s.triggerProbeAsync(host)
	}
	if len(candidates) == 0 {
		return s.baseDialer(ctx, network, addr)
	}

	limit := 2
	if len(candidates) < limit {
		limit = len(candidates)
	}
	failoverTimeout := s.failoverWindow
	if failoverTimeout <= 0 {
		failoverTimeout = edgeFailoverDialTimeout
	}

	for i := 0; i < limit; i++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		cand := candidates[i]
		tryCtx, cancel := context.WithTimeout(ctx, failoverTimeout)
		conn, dialErr := s.baseDialer(tryCtx, network, net.JoinHostPort(cand.ip, port))
		cancel()
		if dialErr == nil {
			return conn, nil
		}
		// Do not penalize candidate IP if the caller's own context was canceled.
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		s.penalizeIP(host, cand.ip, edgePenaltyCooldown)
	}

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return s.baseDialer(ctx, network, addr)
}

func (s *edgeRouteSelector) activeCandidates(host string) ([]edgeCandidate, bool) {
	now := time.Now()
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, exists := s.entries[host]
	if !exists || len(entry.candidates) == 0 {
		return nil, true
	}
	stale := now.Sub(entry.probedAt) >= edgeCacheFreshTTL
	out := make([]edgeCandidate, 0, len(entry.candidates))
	for _, cand := range entry.candidates {
		if until, blocked := s.penalizedUntil[penaltyKey(host, cand.ip)]; blocked && now.Before(until) {
			continue
		}
		out = append(out, cand)
	}
	return out, stale
}

func (s *edgeRouteSelector) penalizeIP(host, ip string, duration time.Duration) {
	if s == nil || host == "" || ip == "" {
		return
	}
	host = strings.ToLower(host)
	s.mu.Lock()
	s.penalizedUntil[penaltyKey(host, ip)] = time.Now().Add(duration)
	s.mu.Unlock()
}

func (s *edgeRouteSelector) PenalizePrimary(host string) {
	if s == nil {
		return
	}
	host = strings.ToLower(strings.TrimSpace(host))
	if !s.isTracked(host) {
		return
	}
	cands, _ := s.activeCandidates(host)
	if len(cands) > 0 {
		s.penalizeIP(host, cands[0].ip, edgePenaltyCooldown)
	}
}

func (s *edgeRouteSelector) triggerProbeAsync(host string) {
	if s == nil || !s.isTracked(host) {
		return
	}
	host = strings.ToLower(host)
	s.mu.Lock()
	entry := s.entries[host]
	if entry == nil {
		entry = &hostEdgeEntry{}
		s.entries[host] = entry
	}
	if entry.probing {
		s.mu.Unlock()
		return
	}
	entry.probing = true
	s.mu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3500*time.Millisecond)
		defer cancel()
		_, _ = s.probeAndStoreHost(ctx, host)
		s.mu.Lock()
		if cur := s.entries[host]; cur != nil {
			cur.probing = false
		}
		s.mu.Unlock()
	}()
}

func (s *edgeRouteSelector) OptimizeHosts(ctx context.Context, hosts []string) []EdgeRouteSummary {
	if s == nil || len(hosts) == 0 {
		return nil
	}
	unique := make([]string, 0, len(hosts))
	seen := make(map[string]struct{}, len(hosts))
	for _, raw := range hosts {
		host := extractTrackedHostname(raw)
		if host == "" || !s.isTracked(host) {
			continue
		}
		if _, dup := seen[host]; dup {
			continue
		}
		seen[host] = struct{}{}
		unique = append(unique, host)
	}
	if len(unique) == 0 {
		return nil
	}

	results := make([]EdgeRouteSummary, len(unique))
	var wg sync.WaitGroup
	for i, host := range unique {
		idx := i
		targetHost := host
		wg.Add(1)
		go func() {
			defer wg.Done()
			summary, ok := s.probeAndStoreHost(ctx, targetHost)
			if ok {
				results[idx] = summary
			}
		}()
	}
	wg.Wait()

	filtered := make([]EdgeRouteSummary, 0, len(results))
	for _, item := range results {
		if item.SelectedIP != "" {
			filtered = append(filtered, item)
		}
	}
	return filtered
}

func (s *edgeRouteSelector) probeAndStoreHost(ctx context.Context, host string) (EdgeRouteSummary, bool) {
	host = strings.ToLower(strings.TrimSpace(host))
	if !s.isTracked(host) || ctx.Err() != nil {
		return EdgeRouteSummary{}, false
	}

	dnsCtx, cancelDNS := context.WithTimeout(ctx, edgeDNSResolveTimeout)
	ips := s.resolveIPs(dnsCtx, host)
	cancelDNS()
	if len(ips) == 0 || ctx.Err() != nil {
		return EdgeRouteSummary{}, false
	}
	if len(ips) > edgeMaxCandidatesPerHost {
		ips = ips[:edgeMaxCandidatesPerHost]
	}

	var mu sync.Mutex
	valid := make([]edgeCandidate, 0, len(ips))
	sem := make(chan struct{}, edgeProbeConcurrency)
	var wg sync.WaitGroup

	for _, candidateIP := range ips {
		if ctx.Err() != nil {
			break
		}
		ip := candidateIP
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			probeCtx, cancelProbe := context.WithTimeout(ctx, edgeProbeIPTimeout)
			cand, err := s.probeIP(probeCtx, host, ip)
			cancelProbe()
			if err != nil || cand.ip == "" {
				return
			}
			mu.Lock()
			valid = append(valid, cand)
			mu.Unlock()
		}()
	}
	wg.Wait()

	if len(valid) == 0 {
		return EdgeRouteSummary{}, false
	}

	sort.SliceStable(valid, func(i, j int) bool {
		if valid[i].warmRTT != valid[j].warmRTT {
			return valid[i].warmRTT < valid[j].warmRTT
		}
		return valid[i].handshakeMs < valid[j].handshakeMs
	})

	prevPrimary := ""
	s.mu.Lock()
	if existing := s.entries[host]; existing != nil && len(existing.candidates) > 0 {
		prevPrimary = existing.candidates[0].ip
	}
	entry := s.entries[host]
	if entry == nil {
		entry = &hostEdgeEntry{}
		s.entries[host] = entry
	}
	entry.candidates = valid
	entry.probedAt = time.Now()
	// Clear any expired/old penalty on freshly verified top IP.
	delete(s.penalizedUntil, penaltyKey(host, valid[0].ip))
	s.mu.Unlock()

	slowestMs := valid[len(valid)-1].warmRTT.Milliseconds()
	selectedMs := valid[0].warmRTT.Milliseconds()
	if selectedMs <= 0 && valid[0].warmRTT > 0 {
		selectedMs = 1
	}
	return EdgeRouteSummary{
		Host:            host,
		SelectedIP:      valid[0].ip,
		SelectedRTTMs:   selectedMs,
		SlowestRTTMs:    slowestMs,
		TestedCount:     len(ips),
		ValidCount:      len(valid),
		PrimarySwitched: prevPrimary != "" && prevPrimary != valid[0].ip,
	}, true
}

func extractTrackedHostname(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.Contains(raw, "://") {
		parsed, err := url.Parse(raw)
		if err != nil {
			return ""
		}
		return strings.ToLower(parsed.Hostname())
	}
	if host, _, err := net.SplitHostPort(raw); err == nil {
		return strings.ToLower(host)
	}
	return strings.ToLower(raw)
}

func penaltyKey(host, ip string) string {
	return host + "|" + ip
}

func isUsablePublicEdgeIP(ip net.IP) bool {
	if len(ip) == 0 || ip.IsLoopback() || ip.IsUnspecified() || ip.IsMulticast() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsPrivate() {
		return false
	}
	if ip4 := ip.To4(); ip4 != nil {
		// Filter RFC 2544 benchmark / Clash & Mihomo TUN Fake-IP block 198.18.0.0/15
		if ip4[0] == 198 && (ip4[1]&0xfe) == 18 {
			return false
		}
		// Filter carrier-grade NAT 100.64.0.0/10
		if ip4[0] == 100 && (ip4[1]&0xc0) == 64 {
			return false
		}
		return true
	}
	// Filter RFC 5180 IPv6 benchmark / Mihomo TUN Fake-IP block 2001:2::/48
	if len(ip) == net.IPv6len && ip[0] == 0x20 && ip[1] == 0x01 && ip[2] == 0x00 && ip[3] == 0x02 && ip[4] == 0x00 && ip[5] == 0x00 {
		return false
	}
	return true
}

func defaultResolveOfficialHostIPs(ctx context.Context, host string) []string {
	var mu sync.Mutex
	seen := make(map[string]struct{})
	out := make([]string, 0, 8)
	addIP := func(ip net.IP) {
		if !isUsablePublicEdgeIP(ip) {
			return
		}
		// Prefer IPv4 first when available on domestic CDN nodes for predictable routing.
		text := ip.String()
		mu.Lock()
		if _, exists := seen[text]; !exists {
			seen[text] = struct{}{}
			out = append(out, text)
		}
		mu.Unlock()
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return
		}
		for _, item := range addrs {
			addIP(item.IP)
		}
	}()

	for _, dnsAddr := range defaultPublicDNSServers {
		server := dnsAddr
		wg.Add(1)
		go func() {
			defer wg.Done()
			resolver := &net.Resolver{
				PreferGo: true,
				Dial: func(dialCtx context.Context, network, _ string) (net.Conn, error) {
					d := net.Dialer{Timeout: 800 * time.Millisecond}
					return d.DialContext(dialCtx, "udp", server)
				},
			}
			addrs, err := resolver.LookupIPAddr(ctx, host)
			if err != nil {
				return
			}
			for _, item := range addrs {
				addIP(item.IP)
			}
		}()
	}

	// Query AliDNS DoH over HTTPS so Clash/Mihomo TUN UDP-53 Fake-IP hijacking
	// cannot pollute the edge IP pool; returns real domestic CDN IPv4s whether TUN is ON or OFF.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, ip := range resolveAliDNSDoH(ctx, host) {
			addIP(ip)
		}
	}()

	wg.Wait()

	sort.Strings(out)
	return out
}

func resolveAliDNSDoH(ctx context.Context, host string) []net.IP {
	dohCtx, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
	defer cancel()
	endpoint := "https://223.5.5.5/resolve?name=" + url.QueryEscape(host) + "&type=A"
	req, err := http.NewRequestWithContext(dohCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil
	}
	client := &http.Client{
		Transport: &http.Transport{
			Proxy:               nil,
			DialContext:         (&net.Dialer{Timeout: 600 * time.Millisecond}).DialContext,
			TLSHandshakeTimeout: 600 * time.Millisecond,
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if err != nil {
		return nil
	}
	var payload struct {
		Answer []struct {
			Type int    `json:"type"`
			Data string `json:"data"`
		} `json:"Answer"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil
	}
	ips := make([]net.IP, 0, len(payload.Answer))
	for _, ans := range payload.Answer {
		if ans.Type != 1 {
			continue
		}
		if ip := net.ParseIP(strings.TrimSpace(ans.Data)); ip != nil {
			ips = append(ips, ip)
		}
	}
	return ips
}

func defaultProbeOfficialHostIP(ctx context.Context, host, ip string) (edgeCandidate, error) {
	dialer := &net.Dialer{
		Timeout:   edgeProbeDialTimeout,
		KeepAlive: 15 * time.Second,
	}
	tr := &http.Transport{
		DialContext: func(dialCtx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(dialCtx, network, net.JoinHostPort(ip, "443"))
		},
		TLSHandshakeTimeout:   edgeProbeDialTimeout,
		ResponseHeaderTimeout: edgeProbeDialTimeout,
		ForceAttemptHTTP2:     true,
		DisableKeepAlives:     false,
		MaxIdleConns:          2,
		MaxIdleConnsPerHost:   2,
		IdleConnTimeout:       10 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: host,
		},
	}
	defer tr.CloseIdleConnections()

	probeClient := &http.Client{Transport: tr}
	targetURL := "https://" + host + "/"

	doProbeHead := func() (time.Duration, int, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, targetURL, nil)
		if err != nil {
			return 0, 0, err
		}
		req.Header.Set("User-Agent", ticketUserAgent)
		req.Header.Set("Accept", "*/*")
		started := time.Now()
		resp, err := probeClient.Do(req)
		elapsed := time.Since(started)
		if err != nil {
			return 0, 0, err
		}
		drainAndClose(resp.Body)
		if resp.StatusCode < 200 || resp.StatusCode >= 500 {
			return 0, resp.StatusCode, fmt.Errorf("status %d", resp.StatusCode)
		}
		return elapsed, resp.StatusCode, nil
	}

	// Request 1: Verify full official TLS certificate & warm TCP/TLS/H2 connection.
	handshakeElapsed, _, err := doProbeHead()
	if err != nil {
		return edgeCandidate{}, err
	}

	// Request 2 & 3: Measure warm RTT on the established connection (take minimum of 2 warm samples if time permits).
	warm1, _, err := doProbeHead()
	if err != nil {
		return edgeCandidate{}, err
	}
	bestWarm := warm1
	if ctx.Err() == nil && warm1 < 250*time.Millisecond {
		if warm2, _, err2 := doProbeHead(); err2 == nil && warm2 < bestWarm {
			bestWarm = warm2
		}
	}

	return edgeCandidate{
		ip:          ip,
		warmRTT:     bestWarm,
		handshakeMs: handshakeElapsed.Milliseconds(),
	}, nil
}
