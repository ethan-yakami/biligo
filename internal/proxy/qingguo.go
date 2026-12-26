package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fdcs99/biligo-lite/internal/model"
)

const (
	qingguoDefaultEndpoint       = "https://share.proxy.qg.net/get"
	qingguoDefaultPullQuantity   = 5
	qingguoMaxBatchSize          = 50
	qingguoMaxTotalPullQuantity  = 200
	qingguoDefaultMaxRTTMillis   = 220
	qingguoBenchWarmupURL        = "https://show.bilibili.com/api/ticket/linkgoods/list?project_id=1008877&page_type=0"
	qingguoBenchConcurrency      = 32
	qingguoBenchRequestTimeout   = 3500 * time.Millisecond
)

type qingguoRawNode struct {
	ProxyIP  string `json:"proxy_ip"`
	Server   string `json:"server"`
	AreaCode int    `json:"area_code"`
	Area     string `json:"area"`
	ISP      string `json:"isp"`
	Deadline string `json:"deadline"`
}

type qingguoAPIResponse struct {
	Code      string            `json:"code"`
	Message   string            `json:"message"`
	Data      []qingguoRawNode  `json:"data"`
	RequestID string            `json:"request_id"`
}

func newDirectQingguoHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:          16,
			IdleConnTimeout:       30 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: 8 * time.Second,
		},
	}
}

func PullQingguo(ctx context.Context, group model.ProxyGroup) ([]model.ProxyNodeInput, error) {
	config := group.APIConfig
	authKey := strings.TrimSpace(firstNonEmpty(config["authKey"], config["key"]))
	if authKey == "" {
		return nil, errors.New("青果网络 AuthKey 不能为空")
	}
	authPwd := strings.TrimSpace(firstNonEmpty(config["authPwd"], config["password"]))

	num := qingguoDefaultPullQuantity
	if parsed, err := strconv.Atoi(strings.TrimSpace(config["num"])); err == nil && parsed > 0 {
		num = parsed
	}
	if num > qingguoMaxTotalPullQuantity {
		num = qingguoMaxTotalPullQuantity
	}

	protocol := model.NormalizeProxyProtocol(firstNonEmpty(config["proxyProtocol"], config["protocol"]))
	area := strings.TrimSpace(config["area"])
	ispFilter := parseQingguoISPFilter(config["isp"])
	endpointBase := strings.TrimSpace(firstNonEmpty(config["endpoint"], qingguoDefaultEndpoint))
	fastFilter := parseQingguoBoolDefault(config["fastFilter"], true)
	maxRTTMs := qingguoDefaultMaxRTTMillis
	if parsed, err := strconv.Atoi(strings.TrimSpace(config["maxRttMs"])); err == nil && parsed > 0 {
		maxRTTMs = parsed
	}

	// When fastFilter or ISP filter is active on a small/medium batch, over-pull slightly (up to 1.6x, capped)
	// so we can drop slow/412/unmatched-ISP nodes while still delivering the requested count.
	targetPull := num
	if fastFilter && num >= 2 && num <= 50 {
		over := int(float64(num) * 1.6)
		if over <= num {
			over = num + 2
		}
		if over > qingguoMaxTotalPullQuantity {
			over = qingguoMaxTotalPullQuantity
		}
		targetPull = over
	}

	client := newDirectQingguoHTTPClient()
	rawNodes, err := fetchQingguoRawNodes(ctx, client, endpointBase, authKey, area, targetPull)
	if err != nil {
		return nil, err
	}
	if len(rawNodes) == 0 {
		return nil, errors.New("青果网络未返回可用代理节点")
	}

	// Prefer nodes matching ISP filter when enough exist; otherwise keep non-matching as fallback.
	if len(ispFilter) > 0 {
		matched := make([]qingguoRawNode, 0, len(rawNodes))
		others := make([]qingguoRawNode, 0, len(rawNodes))
		for _, item := range rawNodes {
			if matchesQingguoISP(item.ISP, ispFilter) {
				matched = append(matched, item)
			} else {
				others = append(others, item)
			}
		}
		if len(matched) >= num {
			rawNodes = matched
		} else {
			rawNodes = append(matched, others...)
		}
	}

	if fastFilter && len(rawNodes) > 1 {
		scored := benchmarkQingguoNodes(ctx, rawNodes, authKey, authPwd, protocol, maxRTTMs, num)
		if len(scored) > 0 {
			return scored, nil
		}
	}

	nodes := make([]model.ProxyNodeInput, 0, minIntProxy(num, len(rawNodes)))
	for _, raw := range rawNodes {
		node, convErr := qingguoRawToNodeInput(raw, authKey, authPwd, protocol, 0)
		if convErr != nil {
			continue
		}
		nodes = append(nodes, node)
		if len(nodes) >= num {
			break
		}
	}
	if len(nodes) == 0 {
		return nil, errors.New("青果网络返回节点格式无法解析")
	}
	return nodes, nil
}

func fetchQingguoRawNodes(ctx context.Context, client *http.Client, endpointBase string, authKey string, area string, target int) ([]qingguoRawNode, error) {
	seen := make(map[string]struct{}, target)
	collected := make([]qingguoRawNode, 0, target)
	var lastErr error

	pullPhase := func(areaParam string) {
		for len(collected) < target {
			if ctx.Err() != nil {
				lastErr = ctx.Err()
				return
			}
			batchSize := target - len(collected)
			if batchSize > qingguoMaxBatchSize {
				batchSize = qingguoMaxBatchSize
			}
			batch, code, err := fetchQingguoBatch(ctx, client, endpointBase, authKey, areaParam, batchSize)
			if err != nil {
				lastErr = err
				// Stop regional phase when region pool is exhausted so caller can fall back nationwide.
				if code == "NO_RESOURCE_FOUND" {
					return
				}
				return
			}
			added := 0
			for _, item := range batch {
				key := strings.TrimSpace(item.Server)
				if key == "" {
					continue
				}
				if _, ok := seen[key]; ok {
					continue
				}
				seen[key] = struct{}{}
				collected = append(collected, item)
				added++
			}
			if added == 0 || len(batch) < batchSize {
				return
			}
		}
	}

	if area != "" {
		pullPhase(area)
	}
	// Fallback to nationwide if regional pool ran short
	if len(collected) < target {
		pullPhase("")
	}
	if len(collected) == 0 && lastErr != nil {
		return nil, lastErr
	}
	return collected, nil
}

func fetchQingguoBatch(ctx context.Context, client *http.Client, endpointBase string, authKey string, area string, num int) ([]qingguoRawNode, string, error) {
	parsed, err := url.Parse(endpointBase)
	if err != nil {
		return nil, "", fmt.Errorf("青果提取地址无效：%w", err)
	}
	query := parsed.Query()
	query.Set("key", authKey)
	query.Set("num", strconv.Itoa(num))
	query.Set("distinct", "true")
	if area != "" {
		query.Set("area", area)
	} else {
		query.Del("area")
	}
	parsed.RawQuery = query.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, "", fmt.Errorf("请求青果接口失败：%w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}

	var payload qingguoAPIResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, "", fmt.Errorf("青果接口返回状态码 %d", resp.StatusCode)
		}
		return nil, "", fmt.Errorf("解析青果接口响应失败：%w", err)
	}
	if payload.Code != "SUCCESS" {
		msg := strings.TrimSpace(payload.Message)
		if msg == "" {
			msg = payload.Code
		}
		return nil, payload.Code, fmt.Errorf("青果接口返回错误(%s)：%s", payload.Code, msg)
	}
	return payload.Data, payload.Code, nil
}

type scoredQingguoNode struct {
	node      model.ProxyNodeInput
	warmRTTMs int64
	ok        bool
}

func benchmarkQingguoNodes(ctx context.Context, rawNodes []qingguoRawNode, authKey string, authPwd string, protocol string, maxRTTMs int, limit int) []model.ProxyNodeInput {
	benchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	concurrency := qingguoBenchConcurrency
	if len(rawNodes) < concurrency {
		concurrency = len(rawNodes)
	}
	sem := make(chan struct{}, concurrency)
	results := make([]scoredQingguoNode, len(rawNodes))
	var wg sync.WaitGroup

	for i, raw := range rawNodes {
		wg.Add(1)
		go func(idx int, item qingguoRawNode) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-benchCtx.Done():
				return
			}
			baseNode, err := qingguoRawToNodeInput(item, authKey, authPwd, protocol, 0)
			if err != nil {
				return
			}
			warmMs, ok := measureQingguoKeepAliveRTT(benchCtx, baseNode)
			if !ok {
				return
			}
			namedNode, err := qingguoRawToNodeInput(item, authKey, authPwd, protocol, warmMs)
			if err != nil {
				return
			}
			results[idx] = scoredQingguoNode{
				node:      namedNode,
				warmRTTMs: warmMs,
				ok:        true,
			}
		}(i, raw)
	}
	wg.Wait()

	healthy := make([]scoredQingguoNode, 0, len(rawNodes))
	for _, r := range results {
		if r.ok {
			healthy = append(healthy, r)
		}
	}
	if len(healthy) == 0 {
		return nil
	}
	sort.Slice(healthy, func(i, j int) bool {
		return healthy[i].warmRTTMs < healthy[j].warmRTTMs
	})

	fast := make([]model.ProxyNodeInput, 0, limit)
	for _, r := range healthy {
		if maxRTTMs > 0 && int(r.warmRTTMs) > maxRTTMs && len(fast) > 0 {
			break
		}
		fast = append(fast, r.node)
		if len(fast) >= limit {
			break
		}
	}
	// If strict maxRTTMs yielded fewer than limit, top up with remaining healthy nodes in RTT order.
	if len(fast) < limit {
		for _, r := range healthy[len(fast):] {
			fast = append(fast, r.node)
			if len(fast) >= limit {
				break
			}
		}
	}
	return fast
}

func measureQingguoKeepAliveRTT(ctx context.Context, nodeInput model.ProxyNodeInput) (int64, bool) {
	proxyNode := model.ProxyNode{
		Protocol: nodeInput.Protocol,
		Host:     nodeInput.Host,
		Port:     nodeInput.Port,
		Username: nodeInput.Username,
		Password: nodeInput.Password,
	}
	client, err := NewHTTPClient(proxyNode)
	if err != nil {
		return 0, false
	}
	client.Timeout = qingguoBenchRequestTimeout
	if transport, ok := client.Transport.(*http.Transport); ok {
		defer transport.CloseIdleConnections()
	}

	// Shot 1: Warm up TCP + CONNECT + TLS and verify no 412/429
	req1, err := http.NewRequestWithContext(ctx, http.MethodGet, qingguoBenchWarmupURL, nil)
	if err != nil {
		return 0, false
	}
	req1.Header.Set("User-Agent", "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15")
	resp1, err := client.Do(req1)
	if err != nil {
		return 0, false
	}
	_, _ = io.Copy(io.Discard, resp1.Body)
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		return 0, false
	}

	// Shot 2: Measure Keep-Alive warm RTT on the reused TLS socket
	req2, err := http.NewRequestWithContext(ctx, http.MethodGet, qingguoBenchWarmupURL, nil)
	if err != nil {
		return 0, false
	}
	req2.Header.Set("User-Agent", "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15")
	started := time.Now()
	resp2, err := client.Do(req2)
	if err != nil {
		return 0, false
	}
	_, _ = io.Copy(io.Discard, resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		return 0, false
	}
	elapsedMs := time.Since(started).Milliseconds()
	if elapsedMs <= 0 {
		elapsedMs = 1
	}
	return elapsedMs, true
}

func qingguoRawToNodeInput(raw qingguoRawNode, authKey string, authPwd string, protocol string, warmRTTMs int64) (model.ProxyNodeInput, error) {
	server := strings.TrimSpace(raw.Server)
	host, portStr, err := net.SplitHostPort(server)
	if err != nil {
		return model.ProxyNodeInput{}, fmt.Errorf("无法解析青果代理地址：%s", server)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return model.ProxyNodeInput{}, fmt.Errorf("无效的青果代理端口：%s", server)
	}
	label := formatQingguoNodeLabel(raw.Area, raw.ISP, server, warmRTTMs)
	return model.ProxyNodeInput{
		Name:     label,
		Protocol: protocol,
		Host:     host,
		Port:     port,
		Username: authKey,
		Password: authPwd,
	}, nil
}

func formatQingguoNodeLabel(area string, isp string, server string, warmRTTMs int64) string {
	area = strings.TrimSpace(area)
	area = strings.ReplaceAll(area, "省", "")
	area = strings.ReplaceAll(area, "市", "")
	isp = strings.TrimSpace(isp)
	base := strings.TrimSpace(area + isp)
	if base == "" {
		base = server
	}
	if warmRTTMs > 0 {
		return fmt.Sprintf("%s-%dms", base, warmRTTMs)
	}
	return fmt.Sprintf("%s-%s", base, server)
}

func parseQingguoISPFilter(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == '，' || r == ';' || r == ' '
	})
	return compactStrings(parts)
}

func matchesQingguoISP(isp string, filters []string) bool {
	if len(filters) == 0 {
		return true
	}
	isp = strings.TrimSpace(isp)
	for _, f := range filters {
		if strings.Contains(isp, f) {
			return true
		}
	}
	return false
}

func parseQingguoBoolDefault(raw string, fallback bool) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true", "1", "yes", "on":
		return true
	case "false", "0", "no", "off":
		return false
	default:
		return fallback
	}
}

func minIntProxy(a int, b int) int {
	if a < b {
		return a
	}
	return b
}

func compactStrings(values []string) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			result = append(result, value)
		}
	}
	return result
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}
