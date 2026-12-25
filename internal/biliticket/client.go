package biliticket

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fdcs99/biligo/internal/biliauth"
	"github.com/fdcs99/biligo/internal/model"
	"github.com/fdcs99/biligo/internal/tickettime"
	"github.com/skip2/go-qrcode"
	"golang.org/x/net/http2"
	"golang.org/x/net/publicsuffix"
)

const (
	defaultShowBaseURL = "https://show.bilibili.com"
	defaultMallBaseURL = "https://mall.bilibili.com"
	defaultAPIBaseURL  = "https://api.bilibili.com"
	showReferer        = "https://show.bilibili.com/"
	ticketUserAgent    = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
	ticketSecChUA      = `"Not/A)Brand";v="8", "Chromium";v="126", "Google Chrome";v="126"`
)

var projectIDPattern = regexp.MustCompile(`^\d+$`)

var saleFlagNumberMap = map[int64]string{
	1:   "不可售",
	2:   "预售",
	3:   "停售",
	4:   "售罄",
	5:   "不可用",
	6:   "库存紧张",
	8:   "暂时售罄",
	9:   "不在白名单",
	101: "未开始",
	102: "已结束",
	103: "未完成",
	105: "下架",
	106: "已取消",
}

type cookieWarmState struct {
	mu     sync.Mutex
	warmed map[int64]bool
	seeded map[string]string
}

type screenListMemory struct {
	mu            sync.RWMutex
	degradedUntil map[int64]time.Time
}

func (m *screenListMemory) isDegraded(projectID int64) bool {
	if m == nil || projectID <= 0 {
		return false
	}
	m.mu.RLock()
	until, ok := m.degradedUntil[projectID]
	m.mu.RUnlock()
	return ok && time.Now().Before(until)
}

func (m *screenListMemory) markDegraded(projectID int64, d time.Duration) {
	if m == nil || projectID <= 0 || d <= 0 {
		return
	}
	m.mu.Lock()
	if m.degradedUntil == nil {
		m.degradedUntil = make(map[int64]time.Time)
	}
	m.degradedUntil[projectID] = time.Now().Add(d)
	m.mu.Unlock()
}

type Client struct {
	httpClient    *http.Client
	showBaseURL   string
	mallBaseURL   string
	apiBaseURL    string
	createTimeMs  int64
	cTokenWindow  cTokenBrowserWindowState
	cTokenStore   *cTokenSessionStore
	timeOffset    time.Duration
	cookieWarm    *cookieWarmState
	edgeSelector  *edgeRouteSelector
	screenListMem *screenListMemory
}

type OrderPrepareResult struct {
	Token          string
	PToken         string
	Raw            map[string]any
	cTokenSession  cTokenSession
	createPayload  map[string]any
	createEndpoint string
}

type OrderCreateResult struct {
	Code     int64
	Message  string
	OrderID  string
	PayMoney int64
	Raw      map[string]any
}

type HTTPStatusError struct {
	StatusCode  int
	RetryAfter  time.Duration
	GaiaVoucher string
}

func (e HTTPStatusError) Error() string {
	base := fmt.Sprintf("Bilibili 接口返回状态码 %d", e.StatusCode)
	details := make([]string, 0, 2)
	if strings.TrimSpace(e.GaiaVoucher) != "" {
		details = append(details, "触发 Gaia 人机验证凭据")
	}
	if e.RetryAfter > 0 {
		details = append(details, fmt.Sprintf("服务端 Retry-After=%s", e.RetryAfter.Round(100*time.Millisecond)))
	}
	if len(details) == 0 {
		return base
	}
	return base + "（" + strings.Join(details, "，") + "）"
}

func HTTPStatusCode(err error) int {
	var statusErr HTTPStatusError
	if errors.As(err, &statusErr) {
		return statusErr.StatusCode
	}
	return 0
}

func HTTPRetryAfter(err error) time.Duration {
	var statusErr HTTPStatusError
	if errors.As(err, &statusErr) {
		return statusErr.RetryAfter
	}
	return 0
}

func HTTPGaiaVoucher(err error) string {
	var statusErr HTTPStatusError
	if errors.As(err, &statusErr) {
		return statusErr.GaiaVoucher
	}
	return ""
}

func parseRetryAfterHeader(raw string, now time.Time) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	const maxRetryAfter = 30 * time.Second
	if secs, err := strconv.Atoi(raw); err == nil {
		if secs <= 0 {
			return 0
		}
		d := time.Duration(secs) * time.Second
		if d > maxRetryAfter {
			return maxRetryAfter
		}
		return d
	}
	if ts, err := http.ParseTime(raw); err == nil {
		d := ts.Sub(now)
		if d <= 0 {
			return 0
		}
		if d > maxRetryAfter {
			return maxRetryAfter
		}
		return d
	}
	return 0
}

type PayParamResult struct {
	CodeURL        string
	QRImageDataURL string
	Raw            map[string]any
}

type projectPayload struct {
	ID         int64
	Name       string
	HotProject bool
	HasETicket bool
	ScreenList []map[string]any
	SalesDates []string
	VenueName  string
	VenueAddr  string
	StartTime  int64
	EndTime    int64
}

func NewClient(httpClient *http.Client) *Client {
	var selector *edgeRouteSelector
	if httpClient == nil {
		httpClient, selector = newKeepAliveHTTPClientWithSelector()
	} else {
		httpClient = withCookieJar(httpClient)
	}
	return &Client{
		httpClient:   httpClient,
		showBaseURL:  defaultShowBaseURL,
		mallBaseURL:  defaultMallBaseURL,
		apiBaseURL:   defaultAPIBaseURL,
		createTimeMs: time.Now().UnixMilli(),
		cTokenWindow:  generateCTokenBrowserWindowState(),
		cTokenStore:   newCTokenSessionStore(),
		cookieWarm:    &cookieWarmState{warmed: make(map[int64]bool)},
		edgeSelector:  selector,
		screenListMem: &screenListMemory{degradedUntil: make(map[int64]time.Time)},
	}
}

func newKeepAliveHTTPClient() *http.Client {
	client, _ := newKeepAliveHTTPClientWithSelector()
	return client
}

func newKeepAliveHTTPClientWithSelector() (*http.Client, *edgeRouteSelector) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	baseDialer := (&net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext
	selector := newEdgeRouteSelector(baseDialer)
	transport.DialContext = selector.DialContext
	transport.TLSHandshakeTimeout = 4 * time.Second
	transport.ResponseHeaderTimeout = 6 * time.Second
	transport.ExpectContinueTimeout = time.Second
	transport.ForceAttemptHTTP2 = true
	transport.TLSClientConfig = &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ClientSessionCache: tls.NewLRUClientSessionCache(256),
	}
	transport.DisableKeepAlives = false
	transport.MaxIdleConns = 100
	transport.MaxIdleConnsPerHost = 20
	transport.IdleConnTimeout = 90 * time.Second
	if h2Transport, err := http2.ConfigureTransports(transport); err == nil {
		h2Transport.ReadIdleTimeout = 12 * time.Second
		h2Transport.PingTimeout = 2 * time.Second
	}
	jar, _ := cookiejar.New(nil)
	return &http.Client{
		Timeout:   15 * time.Second,
		Transport: transport,
		Jar:       jar,
	}, selector
}

func withCookieJar(httpClient *http.Client) *http.Client {
	if httpClient == nil {
		return newKeepAliveHTTPClient()
	}
	if httpClient.Jar != nil {
		return httpClient
	}
	clone := *httpClient
	jar, _ := cookiejar.New(nil)
	clone.Jar = jar
	return &clone
}

func NewClientWithBaseURL(httpClient *http.Client, baseURL string) *Client {
	client := NewClient(httpClient)
	if strings.TrimSpace(baseURL) != "" {
		baseURL = strings.TrimRight(baseURL, "/")
		client.showBaseURL = baseURL
		client.mallBaseURL = baseURL
		client.apiBaseURL = baseURL
	}
	return client
}

func (c *Client) WithHTTPClient(httpClient *http.Client) *Client {
	var selector *edgeRouteSelector
	if httpClient == nil {
		httpClient, selector = newKeepAliveHTTPClientWithSelector()
	} else {
		httpClient = withCookieJar(httpClient)
	}
	if c == nil {
		return NewClient(httpClient)
	}
	return &Client{
		httpClient:   httpClient,
		showBaseURL:  c.showBaseURL,
		mallBaseURL:  c.mallBaseURL,
		apiBaseURL:   c.apiBaseURL,
		createTimeMs: c.createTimeMs,
		cTokenWindow: c.cTokenWindow,
		cTokenStore:  c.cTokenStore,
		timeOffset:    c.timeOffset,
		cookieWarm:    &cookieWarmState{warmed: make(map[int64]bool)},
		edgeSelector:  selector,
		screenListMem: c.screenListMem,
	}
}

func (c *Client) WithShowBaseURL(baseURL string) *Client {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return c
	}
	if c == nil {
		client := NewClient(nil)
		client.showBaseURL = baseURL
		return client
	}
	next := &Client{
		httpClient:   c.httpClient,
		showBaseURL:  baseURL,
		mallBaseURL:  c.mallBaseURL,
		apiBaseURL:   c.apiBaseURL,
		createTimeMs: c.createTimeMs,
		cTokenWindow: c.cTokenWindow,
		cTokenStore:  c.cTokenStore,
		timeOffset:   c.timeOffset,
		cookieWarm:    c.cookieWarm,
		edgeSelector:  c.edgeSelector,
		screenListMem: c.screenListMem,
	}
	next.mirrorCookiesToBase(baseURL, c.cookieMirrorSourceBaseURLs(c.showBaseURL)...)
	return next
}

func (c *Client) WithTimeOffset(offset time.Duration) *Client {
	if c == nil {
		client := NewClient(nil)
		client.timeOffset = offset
		return client
	}
	if c.timeOffset == offset {
		return c
	}
	return &Client{
		httpClient:   c.httpClient,
		showBaseURL:  c.showBaseURL,
		mallBaseURL:  c.mallBaseURL,
		apiBaseURL:   c.apiBaseURL,
		createTimeMs: c.createTimeMs,
		cTokenWindow: c.cTokenWindow,
		cTokenStore:  c.cTokenStore,
		timeOffset:    offset,
		cookieWarm:    c.cookieWarm,
		edgeSelector:  c.edgeSelector,
		screenListMem: c.screenListMem,
	}
}

// OptimizeEdgeNodes concurrently resolves and probes official edge IPs for the
// active ticket domains, pinning the lowest-RTT IP with 400ms auto-failover.
func (c *Client) OptimizeEdgeNodes(ctx context.Context, forceResetIdle bool, extraBaseURLs ...string) []EdgeRouteSummary {
	if c == nil || c.edgeSelector == nil || !strings.HasPrefix(strings.ToLower(c.showBaseURL), "https://") {
		return nil
	}
	targets := make([]string, 0, 2+len(extraBaseURLs))
	targets = append(targets, c.showBaseURL)
	if strings.HasPrefix(strings.ToLower(c.mallBaseURL), "https://") {
		targets = append(targets, c.mallBaseURL)
	}
	for _, raw := range extraBaseURLs {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(raw)), "https://") {
			targets = append(targets, raw)
		}
	}
	summaries := c.edgeSelector.OptimizeHosts(ctx, targets)
	if len(summaries) == 0 || c.httpClient == nil {
		return summaries
	}
	shouldReset := forceResetIdle
	if !shouldReset {
		for _, item := range summaries {
			if item.PrimarySwitched {
				shouldReset = true
				break
			}
		}
	}
	if shouldReset {
		c.httpClient.CloseIdleConnections()
	}
	return summaries
}

func (c *Client) penalizeActiveEdge(endpoint *url.URL) {
	if c == nil || c.edgeSelector == nil || endpoint == nil {
		return
	}
	c.edgeSelector.PenalizePrimary(endpoint.Hostname())
}

func (c *Client) penalizeEndpointURL(rawURL string) {
	if c == nil || c.edgeSelector == nil {
		return
	}
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsed.Hostname() == "" {
		return
	}
	c.edgeSelector.PenalizePrimary(parsed.Hostname())
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
}

// ResetCTokenSession clears the cached page dwell session for (accountID, projectID)
// so the next PrepareOrder generates a fresh realistic session.
func (c *Client) ResetCTokenSession(accountID int64, projectID int64) {
	if c == nil || c.cTokenStore == nil {
		return
	}
	c.cTokenStore.resetSession(accountID, projectID)
}

func (c *Client) nowMillis() int64 {
	now := time.Now()
	if c != nil && c.timeOffset != 0 {
		now = now.Add(c.timeOffset)
	}
	return now.UnixMilli()
}

func ExtractProjectID(projectInput string) (int64, error) {
	text := cleanProjectIDToken(projectInput)
	if text == "" {
		return 0, errors.New("项目 ID 不能为空")
	}
	if projectIDPattern.MatchString(text) {
		return strconv.ParseInt(text, 10, 64)
	}

	parsed, err := url.Parse(text)
	if err != nil {
		return 0, errors.New("无法解析项目链接")
	}
	values := parsed.Query()
	if raw := cleanProjectIDToken(values.Get("id")); projectIDPattern.MatchString(raw) {
		return strconv.ParseInt(raw, 10, 64)
	}
	return 0, errors.New("请输入纯数字项目 ID，或包含 id 参数的会员购详情页链接")
}

func cleanProjectIDToken(value string) string {
	return strings.Trim(strings.TrimSpace(value), "+")
}

func (c *Client) FetchProject(ctx context.Context, projectInput string, cookie string) (model.TicketProject, error) {
	projectID, err := ExtractProjectID(projectInput)
	if err != nil {
		return model.TicketProject{}, err
	}
	cookie = biliauth.NormalizeCookieHeader(cookie)

	payload, err := c.fetchProjectPayload(ctx, projectID, cookie)
	if err != nil {
		return model.TicketProject{}, err
	}

	screens := copyScreens(payload.ScreenList)
	for _, date := range payload.SalesDates {
		dateScreens, err := c.fetchScreensByDate(ctx, payload.ID, date, cookie)
		if err != nil {
			continue
		}
		for _, screen := range dateScreens {
			if int64Value(screen["project_id"]) == 0 {
				screen["project_id"] = payload.ID
			}
		}
		screens = mergeScreensByID(screens, dateScreens)
	}

	screens = append(screens, c.fetchLinkGoods(ctx, payload.ID, cookie)...)
	options := buildTicketOptions(payload, screens)

	return model.TicketProject{
		ProjectID:     payload.ID,
		ProjectName:   payload.Name,
		ProjectURL:    fmt.Sprintf("https://show.bilibili.com/platform/detail.html?id=%d", payload.ID),
		VenueName:     payload.VenueName,
		VenueAddress:  payload.VenueAddr,
		StartAt:       formatUnix(payload.StartTime),
		EndAt:         formatUnix(payload.EndTime),
		IsHotProject:  payload.HotProject,
		HasETicket:    payload.HasETicket,
		SalesDates:    payload.SalesDates,
		TicketOptions: options,
		Buyers:        []model.TicketBuyer{},
		Addresses:     []model.TicketAddress{},
	}, nil
}

func (c *Client) FetchPurchaseContext(ctx context.Context, projectInput string, cookie string) (model.TicketProject, error) {
	project, err := c.FetchProject(ctx, projectInput, cookie)
	if err != nil {
		return model.TicketProject{}, err
	}
	if strings.TrimSpace(cookie) == "" {
		return project, nil
	}

	project.Username = c.fetchUsername(ctx, cookie)
	buyers, err := c.fetchBuyers(ctx, project.ProjectID, cookie)
	if err != nil {
		return model.TicketProject{}, err
	}
	addresses, err := c.fetchAddresses(ctx, cookie)
	if err != nil {
		return model.TicketProject{}, err
	}
	project.Buyers = buyers
	project.Addresses = addresses
	return project, nil
}

func (c *Client) FetchAccountContext(ctx context.Context, projectID int64, cookie string) (model.TicketAccountContext, error) {
	if projectID <= 0 {
		return model.TicketAccountContext{}, errors.New("项目 ID 不能为空")
	}
	cookie = biliauth.NormalizeCookieHeader(cookie)
	if strings.TrimSpace(cookie) == "" {
		return model.TicketAccountContext{}, errors.New("账号 Cookie 不能为空")
	}

	buyers, err := c.fetchBuyers(ctx, projectID, cookie)
	if err != nil {
		return model.TicketAccountContext{}, err
	}
	addresses, err := c.fetchAddresses(ctx, cookie)
	if err != nil {
		return model.TicketAccountContext{}, err
	}
	return model.TicketAccountContext{
		ProjectID: projectID,
		Username:  c.fetchUsername(ctx, cookie),
		Buyers:    buyers,
		Addresses: addresses,
	}, nil
}

func (c *Client) FetchProjectHotProject(ctx context.Context, projectID int64, cookie string) (bool, error) {
	if projectID <= 0 {
		return false, errors.New("项目 ID 不能为空")
	}
	project, err := c.FetchProject(ctx, strconv.FormatInt(projectID, 10), cookie)
	if err != nil {
		return false, err
	}
	return project.IsHotProject, nil
}

func (c *Client) CheckTicketStatus(ctx context.Context, task model.Task, cookie string) (model.TicketOption, bool, error) {
	project, err := c.FetchProject(ctx, strconv.FormatInt(task.ProjectID, 10), cookie)
	if err != nil {
		return model.TicketOption{}, false, err
	}
	for _, option := range project.TicketOptions {
		if !ticketOptionMatchesTask(option, task) {
			continue
		}
		return option, isTicketOptionAvailable(option), nil
	}
	return model.TicketOption{}, false, errors.New("未在最新票务信息中找到任务票档")
}

func (c *Client) CheckSelectedTicketsStatus(ctx context.Context, task model.Task, cookie string) (model.TicketOption, int, bool, error) {
	project, err := c.FetchProject(ctx, strconv.FormatInt(task.ProjectID, 10), cookie)
	if err != nil {
		return model.TicketOption{}, 0, false, err
	}
	selected := selectedTicketSet(task.SelectedTickets)
	if len(selected) == 0 {
		return model.TicketOption{}, 0, false, errors.New("回流蹲票模式未选择票种")
	}
	checkedCount := 0
	for _, option := range project.TicketOptions {
		if _, ok := selected[ticketOptionKey(option)]; !ok {
			continue
		}
		checkedCount++
		if isTicketOptionAvailable(option) {
			return option, checkedCount, true, nil
		}
	}
	if checkedCount == 0 {
		return model.TicketOption{}, 0, false, errors.New("未在最新票务信息中找到已选票种")
	}
	return model.TicketOption{}, checkedCount, false, nil
}

// CheckSelectedTicketsStatusFast checks the current project payload first and
// only fetches date-specific screens or linked goods when the selected ticket
// is missing from that payload. This keeps long-running restock tasks from
// repeating the full project fan-out on every poll.
func (c *Client) CheckSelectedTicketsStatusFast(ctx context.Context, task model.Task, cookie string) (model.TicketOption, int, bool, error) {
	available, checkedCount, err := c.CheckSelectedTicketsStatusFastAll(ctx, task, cookie)
	if err != nil || len(available) == 0 {
		return model.TicketOption{}, checkedCount, false, err
	}
	return available[0], checkedCount, true, nil
}

// CheckSelectedTicketsStatusFastAll returns all currently purchasable selected
// ticket options in the user's configured priority order, allowing callers to
// pivot immediately to the next available tier on 100009 without re-polling.
func (c *Client) CheckSelectedTicketsStatusFastAll(ctx context.Context, task model.Task, cookie string) ([]model.TicketOption, int, error) {
	selected := selectedTicketSet(task.SelectedTickets)
	if len(selected) == 0 {
		return nil, 0, errors.New("回流蹲票模式未选择票种")
	}

	var payload projectPayload
	var err error
	usedDateFallback := false
	// Strictly restock-only fast-path: if primary project endpoints recently dropped
	// screenList for this project, go straight to infoByDate for 60s instead of
	// wasting repeated failed requests per poll. Never affects opening rush (Prepare/Create).
	if c.screenListMem.isDegraded(task.ProjectID) {
		if datePayload, ok := c.fetchProjectPayloadBySelectedDates(ctx, task, cookie); ok {
			payload, err = datePayload, nil
			usedDateFallback = true
		}
	}
	if payload.ID == 0 {
		if c.supportsTicketNativeProjectEndpoint() {
			payload, err = c.fetchProjectPayloadV2(ctx, task.ProjectID, cookie)
			if err != nil {
				// Short-circuit immediately on HTTP 412 / 429 so a single rate-limit/WAF
				// response never fans out into a 4x request amplification storm.
				if status := HTTPStatusCode(err); status == http.StatusPreconditionFailed || status == http.StatusTooManyRequests {
					return nil, 0, err
				}
				// Keep the existing mall endpoint as a final compatibility path.
				payload, err = c.fetchProjectPayloadNew(ctx, task.ProjectID, cookie)
				if err != nil {
					if status := HTTPStatusCode(err); status == http.StatusPreconditionFailed || status == http.StatusTooManyRequests {
						return nil, 0, err
					}
				}
			}
		} else {
			payload, err = c.fetchProjectPayloadNew(ctx, task.ProjectID, cookie)
			if err != nil {
				if status := HTTPStatusCode(err); status == http.StatusPreconditionFailed || status == http.StatusTooManyRequests {
					return nil, 0, err
				}
			}
		}
		if err != nil {
			// Final fallback: probe /api/ticket/project/infoByDate directly using
			// event dates extracted strictly from ScreenName when project summary
			// endpoints return 200 OK without screenList.
			if datePayload, ok := c.fetchProjectPayloadBySelectedDates(ctx, task, cookie); ok {
				payload, err = datePayload, nil
				usedDateFallback = true
			}
		}
	}
	if err != nil {
		return nil, 0, err
	}

	checkedCount := 0
	checkedKeys := make(map[string]struct{})
	available := make([]model.TicketOption, 0)
	selectedScreenIDs := make(map[int64]struct{})
	for _, ticket := range task.SelectedTickets {
		if ticket.ScreenID > 0 {
			selectedScreenIDs[ticket.ScreenID] = struct{}{}
		}
	}
	selectedScreenPresent := false
	collectOptions := func(options []model.TicketOption) {
		for _, option := range options {
			key := ticketOptionKey(option)
			if _, alreadyChecked := checkedKeys[key]; alreadyChecked {
				continue
			}
			if _, wanted := selected[key]; !wanted {
				continue
			}
			checkedKeys[key] = struct{}{}
			checkedCount++
			if isTicketOptionAvailable(option) {
				available = append(available, option)
			}
		}
	}

	collectOptions(buildTicketOptions(payload, payload.ScreenList))

	for _, screen := range payload.ScreenList {
		if _, ok := selectedScreenIDs[int64Value(screen["id"])]; ok {
			selectedScreenPresent = true
			break
		}
	}
	if !selectedScreenPresent && len(available) == 0 {
		for _, date := range payload.SalesDates {
			dateScreens, fetchErr := c.fetchScreensByDate(ctx, payload.ID, date, cookie)
			if fetchErr != nil {
				continue
			}
			for _, screen := range dateScreens {
				if int64Value(screen["project_id"]) == 0 {
					screen["project_id"] = payload.ID
				}
			}
			collectOptions(buildTicketOptions(payload, dateScreens))
			if len(available) > 0 {
				break
			}
		}
	}

	needsLinkedGoods := false
	for _, ticket := range task.SelectedTickets {
		if ticket.LinkID > 0 {
			needsLinkedGoods = true
			break
		}
	}
	if needsLinkedGoods && len(available) < len(selected) {
		collectOptions(buildTicketOptions(payload, c.fetchLinkGoods(ctx, payload.ID, cookie)))
	}

	if checkedCount == 0 {
		return nil, 0, errors.New("未在最新票务信息中找到已选票种")
	}
	if usedDateFallback {
		c.screenListMem.markDegraded(task.ProjectID, 60*time.Second)
	}
	if len(available) == 0 {
		return nil, checkedCount, nil
	}
	return available, checkedCount, nil
}

func (c *Client) supportsTicketNativeProjectEndpoint() bool {
	if c == nil {
		return false
	}
	parsed, err := url.Parse(strings.TrimSpace(c.showBaseURL))
	return err == nil && strings.EqualFold(parsed.Scheme, "https")
}

func (c *Client) SupportsNativeHTTPS() bool {
	return c.supportsTicketNativeProjectEndpoint()
}

func (c *Client) HTTPClient() *http.Client {
	if c == nil {
		return nil
	}
	return c.httpClient
}

func (c *Client) WarmupShow(ctx context.Context, count int) error {
	return c.WarmupBaseURL(ctx, c.showBaseURL, count)
}

func (c *Client) WarmupBaseURL(ctx context.Context, baseURL string, count int) error {
	if count <= 0 {
		count = 1
	}
	endpoint := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if endpoint == "" {
		endpoint = c.showBaseURL
	}
	errs := make([]string, 0)
	for i := 0; i < count; i++ {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err().Error())
			break
		}
		if err := c.doHead(ctx, endpoint); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("预热 keep-alive 连接失败：%s", strings.Join(errs, ";"))
	}
	return nil
}

// WarmupOrderCookies pre-seeds cookies and anchors the per-account cToken
// page dwell session for hot projects before sale start so PrepareOrder never
// pays a blocking mall.bilibili.com round-trip or sends a 0-second cToken.
func (c *Client) WarmupOrderCookies(ctx context.Context, task model.Task, cookie string) {
	if c == nil || !task.IsHotProject || task.ProjectID <= 0 {
		return
	}
	if c.cTokenStore != nil {
		c.cTokenStore.warmSession(task.AccountID, task.ProjectID, ticketUserAgent, c.nowMillis())
	}
	c.ensureOrderCookies(ctx, task, cookie)
}

func (c *Client) PrepareOrder(ctx context.Context, task model.Task, cookie string) (OrderPrepareResult, error) {
	if task.IsHotProject {
		c.ensureOrderCookies(ctx, task, cookie)
	}
	payload := map[string]any{
		"count":              task.Quantity,
		"screen_id":          task.ScreenID,
		"order_type":         firstPositiveInt(int64(task.OrderType), 1),
		"project_id":         task.ProjectID,
		"sku_id":             task.SKUID,
		"buyer_info":         orderBuyers(task.BuyerInfo),
		"ignoreRequestLimit": true,
		"ticket_agent":       "",
		"token":              "",
		"newRisk":            true,
		"requestSource":      "neul-next",
	}
	var cTokenSession cTokenSession
	if task.IsHotProject {
		nowMs := c.nowMillis()
		if c.cTokenStore != nil {
			cTokenSession = c.cTokenStore.prepareSession(task.AccountID, task.ProjectID, ticketUserAgent, nowMs)
		} else {
			cTokenSession = newCTokenSession(task.ProjectID, ticketUserAgent, nowMs, c.cTokenWindow)
		}
		payload["token"] = cTokenSession.generatePrepareAt(nowMs)
	}
	var response map[string]any
	endpoint := fmt.Sprintf("%s/api/ticket/order/prepare?project_id=%d", c.showBaseURL, task.ProjectID)
	if err := c.doJSON(ctx, http.MethodPost, endpoint, payload, cookie, neulNextOrderHeaders(task.ProjectID), &response); err != nil {
		return OrderPrepareResult{}, err
	}
	code, _ := optionalCode(response)
	if code != 0 {
		return OrderPrepareResult{Raw: response}, apiError(response, "订单准备失败")
	}
	data, ok := mapValue(response["data"])
	if !ok {
		return OrderPrepareResult{Raw: response}, errors.New("订单准备响应缺少 data")
	}
	token := stringValue(data["token"])
	if token == "" {
		return OrderPrepareResult{Raw: response}, errors.New("订单准备响应缺少 token")
	}
	prepared := OrderPrepareResult{
		Token:         token,
		PToken:        normalizePreparePToken(stringValue(data["ptoken"])),
		Raw:           response,
		cTokenSession: cTokenSession,
	}
	createPayload, createEndpoint, err := c.buildCreateRequest(task, prepared)
	if err != nil {
		return OrderPrepareResult{Raw: response}, err
	}
	prepared.createPayload = createPayload
	prepared.createEndpoint = createEndpoint
	return prepared, nil
}

func (c *Client) isOrderCookiesWarmed(projectID int64) bool {
	if c == nil || c.cookieWarm == nil || projectID <= 0 {
		return false
	}
	c.cookieWarm.mu.Lock()
	defer c.cookieWarm.mu.Unlock()
	return c.cookieWarm.warmed[projectID]
}

func (c *Client) markOrderCookiesWarmed(projectID int64) {
	if c == nil || c.cookieWarm == nil || projectID <= 0 {
		return
	}
	c.cookieWarm.mu.Lock()
	c.cookieWarm.warmed[projectID] = true
	c.cookieWarm.mu.Unlock()
}

func (c *Client) ensureOrderCookies(ctx context.Context, task model.Task, cookie string) {
	if task.ProjectID <= 0 {
		return
	}
	c.seedBaseCookies(c.showBaseURL, cookie)
	c.mirrorCookiesToBase(c.showBaseURL, c.cookieMirrorSourceBaseURLs()...)
	if cookieHeaderHasName(cookie, "kfcTime") || c.jarHasCookieName(c.showBaseURL, "kfcTime") {
		c.markOrderCookiesWarmed(task.ProjectID)
		return
	}
	if c.isOrderCookiesWarmed(task.ProjectID) {
		return
	}
	_, _ = c.fetchProjectPayloadNew(ctx, task.ProjectID, cookie)
	c.mirrorCookiesToBase(c.showBaseURL, c.cookieMirrorSourceBaseURLs()...)
	c.markOrderCookiesWarmed(task.ProjectID)
}

func (c *Client) seedBaseCookies(baseURL string, cookieHeader string) bool {
	endpoint, ok := cookieBaseURL(baseURL)
	if !ok {
		return false
	}
	return c.seedRequestCookies(endpoint, cookieHeader)
}

func (c *Client) mirrorCookiesToBase(targetBaseURL string, sourceBaseURLs ...string) int {
	if c == nil || c.httpClient == nil || c.httpClient.Jar == nil {
		return 0
	}
	targetURL, ok := cookieBaseURL(targetBaseURL)
	if !ok {
		return 0
	}
	seen := make(map[string]struct{})
	for _, cookie := range c.httpClient.Jar.Cookies(targetURL) {
		if cookie.Name != "" {
			seen[cookie.Name] = struct{}{}
		}
	}
	mirrored := make([]*http.Cookie, 0)
	for _, sourceBaseURL := range sourceBaseURLs {
		sourceURL, ok := cookieBaseURL(sourceBaseURL)
		if !ok || sameCookieHost(sourceURL, targetURL) {
			continue
		}
		for _, cookie := range c.httpClient.Jar.Cookies(sourceURL) {
			if cookie.Name == "" {
				continue
			}
			if _, exists := seen[cookie.Name]; exists {
				continue
			}
			mirrored = append(mirrored, &http.Cookie{
				Name:  cookie.Name,
				Value: cookie.Value,
				Path:  "/",
			})
			seen[cookie.Name] = struct{}{}
		}
	}
	if len(mirrored) == 0 {
		return 0
	}
	c.httpClient.Jar.SetCookies(targetURL, mirrored)
	return len(mirrored)
}

func (c *Client) cookieMirrorSourceBaseURLs(extra ...string) []string {
	values := []string{c.mallBaseURL, c.showBaseURL, c.apiBaseURL, defaultMallBaseURL, defaultShowBaseURL, defaultAPIBaseURL}
	values = append(values, extra...)
	seen := make(map[string]struct{})
	result := make([]string, 0, len(values))
	for _, value := range values {
		parsed, ok := cookieBaseURL(value)
		if !ok {
			continue
		}
		key := parsed.Scheme + "://" + parsed.Host
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, key)
	}
	return result
}

func cookieBaseURL(baseURL string) (*url.URL, bool) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return nil, false
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, false
	}
	parsed.Path = "/"
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed, true
}

func sameCookieHost(a *url.URL, b *url.URL) bool {
	if a == nil || b == nil {
		return false
	}
	return strings.EqualFold(a.Scheme, b.Scheme) && strings.EqualFold(a.Host, b.Host)
}

func (c *Client) jarHasCookieName(baseURL string, name string) bool {
	if c == nil || c.httpClient == nil || c.httpClient.Jar == nil {
		return false
	}
	parsed, err := url.Parse(baseURL)
	if err != nil {
		return false
	}
	for _, cookie := range c.httpClient.Jar.Cookies(parsed) {
		if cookie.Name == name {
			return true
		}
	}
	return false
}

func cookieHeaderHasName(cookieHeader string, name string) bool {
	req, err := http.NewRequest(http.MethodGet, "https://biligo.local/", nil)
	if err != nil {
		return false
	}
	req.Header.Set("Cookie", cookieHeader)
	for _, cookie := range req.Cookies() {
		if cookie.Name == name {
			return true
		}
	}
	return false
}

func (c *Client) buildCreateRequest(task model.Task, prepared OrderPrepareResult) (map[string]any, string, error) {
	nowMs := c.nowMillis()
	payload, err := buildOrderPayload(task, prepared.Token, nowMs)
	if err != nil {
		return nil, "", err
	}
	orderCreateURL := c.showBaseURL + "/api/ticket/order/createV2"
	endpoint := fmt.Sprintf("%s?project_id=%d", orderCreateURL, task.ProjectID)
	payloadOrderCreateURL := orderCreateURL
	if isAlternateBilibiliShowBase(c.showBaseURL) {
		payloadOrderCreateURL = defaultShowBaseURL + "/api/ticket/order/createV2"
	}
	if task.IsHotProject {
		cTokenSession := prepared.cTokenSession
		if cTokenSession.isZero() {
			cTokenSession = newCTokenSession(task.ProjectID, ticketUserAgent, nowMs, c.cTokenWindow)
		}
		payload["ctoken"] = cTokenSession.generateCreateAt(nowMs)
	}
	if task.IsHotProject || prepared.PToken != "" {
		payload["ptoken"] = prepared.PToken
		payload["orderCreateUrl"] = payloadOrderCreateURL
		endpoint += "&ptoken=" + url.QueryEscape(prepared.PToken)
	}
	return payload, endpoint, nil
}

func isAlternateBilibiliShowBase(baseURL string) bool {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || parsed.Hostname() == "" {
		return false
	}
	host := strings.ToLower(parsed.Hostname())
	return host == "www.bilibili.cn" || host == "www.biligo.com"
}

func (c *Client) CreateOrder(ctx context.Context, task model.Task, cookie string, prepared OrderPrepareResult) (OrderCreateResult, error) {
	return c.createOrderWithPayload(ctx, task, cookie, prepared, false)
}

// CreateOrderFresh rebuilds timestamp (with calibrated timeOffset) and ctoken
// on each retry attempt instead of re-sending the stale static payload cached
// during PrepareOrder.
func (c *Client) CreateOrderFresh(ctx context.Context, task model.Task, cookie string, prepared OrderPrepareResult) (OrderCreateResult, error) {
	return c.createOrderWithPayload(ctx, task, cookie, prepared, true)
}

func (c *Client) createOrderWithPayload(ctx context.Context, task model.Task, cookie string, prepared OrderPrepareResult, forceFresh bool) (OrderCreateResult, error) {
	payload := prepared.createPayload
	endpoint := prepared.createEndpoint
	if forceFresh || payload == nil || endpoint == "" {
		var err error
		payload, endpoint, err = c.buildCreateRequest(task, prepared)
		if err != nil {
			return OrderCreateResult{}, err
		}
	}

	var response map[string]any
	if err := c.doJSON(ctx, http.MethodPost, endpoint, payload, cookie, neulNextOrderHeaders(task.ProjectID), &response); err != nil {
		return OrderCreateResult{}, err
	}
	code := createV2Code(response)
	message := createV2Message(response)
	data, _ := mapValue(response["data"])
	result := OrderCreateResult{
		Code:     code,
		Message:  message,
		OrderID:  firstNonEmpty(stringValue(data["orderId"]), stringValue(data["order_id"])),
		PayMoney: int64Value(data["pay_money"]),
		Raw:      response,
	}
	if !isCreateSuccess(response, code) {
		return result, createV2Error(response)
	}
	return result, nil
}

func (c *Client) GetPayParam(ctx context.Context, orderID string, cookie string) (PayParamResult, error) {
	orderID = strings.TrimSpace(orderID)
	if orderID == "" {
		return PayParamResult{}, errors.New("订单 ID 不能为空")
	}
	endpoint := fmt.Sprintf("%s/api/ticket/order/getPayParam?order_id=%s", c.showBaseURL, url.QueryEscape(orderID))
	var response map[string]any
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, cookie, nil, &response); err != nil {
		return PayParamResult{}, err
	}
	code, _ := optionalCode(response)
	if code != 0 {
		return PayParamResult{Raw: response}, apiError(response, "获取支付参数失败")
	}
	data, ok := mapValue(response["data"])
	if !ok {
		return PayParamResult{Raw: response}, errors.New("支付参数响应缺少 data")
	}
	codeURL := stringValue(data["code_url"])
	if codeURL == "" {
		return PayParamResult{Raw: response}, errors.New("支付参数响应缺少 code_url")
	}
	png, err := qrcode.Encode(codeURL, qrcode.Medium, 256)
	if err != nil {
		return PayParamResult{}, err
	}
	return PayParamResult{
		CodeURL:        codeURL,
		QRImageDataURL: "data:image/png;base64," + base64.StdEncoding.EncodeToString(png),
		Raw:            response,
	}, nil
}

func (c *Client) fetchProjectPayload(ctx context.Context, projectID int64, cookie string) (projectPayload, error) {
	return c.fetchProjectPayloadNew(ctx, projectID, cookie)
}

// fetchProjectPayloadV2 reads the ticket-native project endpoint. Its response
// is already shaped around screen_list and ticket_list, which makes it a
// better polling source than the mall aggregation endpoint.
func (c *Client) fetchProjectPayloadV2(ctx context.Context, projectID int64, cookie string) (projectPayload, error) {
	if projectID <= 0 {
		return projectPayload{}, errors.New("项目 ID 不能为空")
	}
	endpoint := fmt.Sprintf("%s/api/ticket/project/getV2?version=134&id=%d", c.showBaseURL, projectID)
	var response map[string]any
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, cookie, map[string]string{
		"Referer":       fmt.Sprintf("%s/platform/detail.html?id=%d", c.showBaseURL, projectID),
		"Cache-Control": "no-cache",
	}, &response); err != nil {
		return projectPayload{}, err
	}
	if success, ok := response["success"].(bool); ok && !success {
		return projectPayload{}, errors.New(firstNonEmpty(stringValue(response["message"]), stringValue(response["msg"]), "项目接口返回失败"))
	}
	if code, ok := optionalCode(response); ok && code != 0 {
		return projectPayload{}, errors.New(firstNonEmpty(stringValue(response["message"]), stringValue(response["msg"]), "项目接口返回失败"))
	}
	data, ok := mapValue(response["data"])
	if !ok {
		return projectPayload{}, errors.New("项目接口缺少 data")
	}

	// Reuse the existing normalizer by translating the native snake/camel
	// fields into the representation used by buildTicketOptions.
	translated := map[string]any{
		"projectId":    firstPositiveInt(int64Value(data["id"]), int64Value(data["project_id"]), projectID),
		"projectName":  firstNonEmpty(stringValue(data["name"]), stringValue(data["project_name"])),
		"startTime":    int64Value(data["start_time"]),
		"endTime":      int64Value(data["end_time"]),
		"hotProject":   data["hotProject"],
		"has_eticket":  data["has_eticket"],
		"salesDates":   data["sales_dates"],
		"skuVenueInfo": data["venue_info"],
		"screenList":   translateV2Screens(data["screen_list"], projectID),
	}
	result, err := normalizeNewProjectPayload(translated, projectID)
	if err != nil {
		c.penalizeEndpointURL(endpoint)
		return projectPayload{}, err
	}
	return result, nil
}

func translateV2Screens(raw any, projectID int64) []map[string]any {
	items, ok := mapSliceValue(raw)
	if !ok {
		return nil
	}
	result := make([]map[string]any, 0, len(items))
	for _, rawScreen := range items {
		screen := cloneMap(rawScreen)
		screen["project_id"] = firstPositiveInt(int64Value(screen["project_id"]), projectID)
		screen["ticket_list"] = translateV2Tickets(screen["ticket_list"], projectID, stringValue(screen["name"]))
		if screen["link_id"] == nil {
			screen["link_id"] = int64Value(screen["linkId"])
		}
		result = append(result, screen)
	}
	return result
}

func translateV2Tickets(raw any, projectID int64, screenName string) []map[string]any {
	items, ok := mapSliceValue(raw)
	if !ok {
		return nil
	}
	result := make([]map[string]any, 0, len(items))
	for _, rawTicket := range items {
		ticket := cloneMap(rawTicket)
		ticket["project_id"] = firstPositiveInt(int64Value(ticket["project_id"]), projectID)
		ticket["screen_name"] = firstNonEmpty(stringValue(ticket["screen_name"]), screenName)
		if ticket["sale_flag_number"] == nil {
			if saleFlag, ok := mapValue(ticket["saleFlag"]); ok {
				ticket["sale_flag_number"] = int64Value(saleFlag["number"])
			}
		}
		if ticket["sale_start"] == nil {
			ticket["sale_start"] = ticket["saleStart"]
		}
		result = append(result, ticket)
	}
	return result
}

func (c *Client) fetchProjectPayloadNew(ctx context.Context, projectID int64, cookie string) (projectPayload, error) {
	var response map[string]any
	err := c.doJSON(ctx, http.MethodPost, c.mallBaseURL+"/mall-search-items/items_detail/info", map[string]any{
		"itemsId":             projectID,
		"itemsDetailPageType": 3,
	}, cookie, map[string]string{
		"Origin":  "https://mall.bilibili.com",
		"Referer": fmt.Sprintf("%s/neul-next/ticket-renovation/detail.html?id=%d&from=pc_ticketlist&noTitleBar=1", c.mallBaseURL, projectID),
	}, &response)
	if err != nil {
		return projectPayload{}, err
	}
	c.mirrorCookiesToBase(c.showBaseURL, c.cookieMirrorSourceBaseURLs()...)
	c.markOrderCookiesWarmed(projectID)

	if boolValue(response["success"]) == false && response["success"] != nil {
		return projectPayload{}, errors.New(firstNonEmpty(stringValue(response["message"]), stringValue(response["msg"]), "新版项目接口返回失败"))
	}
	if code, ok := optionalCode(response); ok && code != 0 {
		return projectPayload{}, errors.New(firstNonEmpty(stringValue(response["message"]), stringValue(response["msg"]), "新版项目接口返回失败"))
	}
	data, ok := mapValue(response["data"])
	if !ok {
		c.penalizeEndpointURL(c.mallBaseURL + "/mall-search-items/items_detail/info")
		return projectPayload{}, errors.New("新版项目接口缺少 data")
	}
	result, err := normalizeNewProjectPayload(data, projectID)
	if err != nil {
		c.penalizeEndpointURL(c.mallBaseURL + "/mall-search-items/items_detail/info")
		return projectPayload{}, err
	}
	return result, nil
}

var selectedTicketDatePattern = regexp.MustCompile(`\b(20\d{2}-\d{2}-\d{2})\b`)

func (c *Client) fetchProjectPayloadBySelectedDates(ctx context.Context, task model.Task, cookie string) (projectPayload, bool) {
	if task.ProjectID <= 0 {
		return projectPayload{}, false
	}
	seenDates := make(map[string]struct{})
	dates := make([]string, 0, len(task.SelectedTickets))
	for _, ticket := range task.SelectedTickets {
		// Only inspect ScreenName — never Display, which contains "【起售时间：YYYY-MM-DD HH:MM:SS】"
		// and caused infoByDate to query the sale-start date instead of the event date.
		if match := selectedTicketDatePattern.FindString(ticket.ScreenName); match != "" {
			if _, exists := seenDates[match]; !exists {
				seenDates[match] = struct{}{}
				dates = append(dates, match)
			}
		}
	}
	if len(dates) == 0 {
		return projectPayload{}, false
	}
	var allScreens []map[string]any
	for _, date := range dates {
		screens, err := c.fetchScreensByDate(ctx, task.ProjectID, date, cookie)
		if err != nil || len(screens) == 0 {
			continue
		}
		for _, screen := range screens {
			if int64Value(screen["project_id"]) == 0 {
				screen["project_id"] = task.ProjectID
			}
		}
		allScreens = mergeScreensByID(allScreens, screens)
	}
	if len(allScreens) == 0 {
		return projectPayload{}, false
	}
	return projectPayload{
		ID:         task.ProjectID,
		Name:       task.ProjectName,
		HotProject: task.IsHotProject,
		ScreenList: allScreens,
		SalesDates: dates,
	}, true
}

func (c *Client) fetchScreensByDate(ctx context.Context, projectID int64, date string, cookie string) ([]map[string]any, error) {
	if strings.TrimSpace(date) == "" {
		return nil, nil
	}
	endpoint := fmt.Sprintf("%s/api/ticket/project/infoByDate?id=%d&date=%s", c.showBaseURL, projectID, url.QueryEscape(date))
	var response map[string]any
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, cookie, nil, &response); err != nil {
		return nil, err
	}
	if code, ok := optionalCode(response); ok && code != 0 {
		return nil, errors.New(firstNonEmpty(stringValue(response["msg"]), stringValue(response["message"]), "按日期获取场次失败"))
	}
	data, ok := mapValue(response["data"])
	if !ok {
		return nil, nil
	}
	screens, _ := mapSliceValue(data["screen_list"])
	return screens, nil
}

func (c *Client) fetchLinkGoods(ctx context.Context, projectID int64, cookie string) []map[string]any {
	listURL := fmt.Sprintf("%s/api/ticket/linkgoods/list?project_id=%d&page_type=0", c.showBaseURL, projectID)
	var listResponse map[string]any
	if err := c.doJSON(ctx, http.MethodGet, listURL, nil, cookie, nil, &listResponse); err != nil {
		return nil
	}
	data, ok := mapValue(listResponse["data"])
	if !ok {
		return nil
	}
	rawList, ok := anySliceValue(data["list"])
	if !ok {
		return nil
	}

	result := make([]map[string]any, 0)
	for _, raw := range rawList {
		item, ok := mapValue(raw)
		if !ok {
			continue
		}
		linkID := int64Value(item["id"])
		if linkID <= 0 {
			continue
		}

		detailURL := fmt.Sprintf("%s/api/ticket/linkgoods/detail?link_id=%d", c.showBaseURL, linkID)
		var detailResponse map[string]any
		if err := c.doJSON(ctx, http.MethodGet, detailURL, nil, cookie, nil, &detailResponse); err != nil {
			continue
		}
		detailData, ok := mapValue(detailResponse["data"])
		if !ok {
			continue
		}
		itemID := int64Value(detailData["item_id"])
		specs, ok := mapSliceValue(detailData["specs_list"])
		if !ok {
			continue
		}
		for _, spec := range specs {
			spec["project_id"] = itemID
			spec["link_id"] = linkID
			result = append(result, spec)
		}
	}
	return result
}

func (c *Client) fetchUsername(ctx context.Context, cookie string) string {
	var response map[string]any
	if err := c.doJSON(ctx, http.MethodGet, c.apiBaseURL+"/x/web-interface/nav", nil, cookie, map[string]string{
		"Referer": showReferer,
	}, &response); err != nil {
		return ""
	}
	data, ok := mapValue(response["data"])
	if !ok {
		return ""
	}
	return stringValue(data["uname"])
}

func (c *Client) fetchBuyers(ctx context.Context, projectID int64, cookie string) ([]model.TicketBuyer, error) {
	endpoint := fmt.Sprintf("%s/api/ticket/buyer/list?is_default&projectId=%d", c.showBaseURL, projectID)
	var response map[string]any
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, cookie, nil, &response); err != nil {
		return nil, err
	}
	code, _ := optionalCode(response)
	if code != 0 {
		return nil, apiError(response, "获取购票人失败")
	}
	data, ok := mapValue(response["data"])
	if !ok {
		return nil, nil
	}
	items, ok := mapSliceValue(data["list"])
	if !ok {
		return nil, nil
	}
	buyers := make([]model.TicketBuyer, 0, len(items))
	for _, item := range items {
		buyers = append(buyers, normalizeBuyer(item))
	}
	return buyers, nil
}

func (c *Client) fetchAddresses(ctx context.Context, cookie string) ([]model.TicketAddress, error) {
	endpoint := fmt.Sprintf("%s/api/ticket/addr/list", c.showBaseURL)
	var response map[string]any
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, cookie, nil, &response); err != nil {
		return nil, err
	}
	code, _ := optionalCode(response)
	if code != 0 {
		return nil, apiError(response, "获取收货地址失败")
	}
	data, ok := mapValue(response["data"])
	if !ok {
		return nil, nil
	}
	items, ok := mapSliceValue(data["addr_list"])
	if !ok {
		return nil, nil
	}
	addresses := make([]model.TicketAddress, 0, len(items))
	for _, item := range items {
		addresses = append(addresses, normalizeAddress(item))
	}
	return addresses, nil
}

func (c *Client) doJSON(ctx context.Context, method string, endpoint string, body any, cookie string, headers map[string]string, target any) error {
	var reader io.Reader
	var payloadTimestamp int64
	if body != nil {
		buffer := &bytes.Buffer{}
		if err := json.NewEncoder(buffer).Encode(body); err != nil {
			return err
		}
		if bodyMap, ok := body.(map[string]any); ok {
			payloadTimestamp = int64Value(bodyMap["timestamp"])
		}
		reader = buffer
	}

	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Accept-Language", "zh-CN,zh;q=0.9")
	req.Header.Set("Referer", showReferer)
	req.Header.Set("User-Agent", ticketUserAgent)
	req.Header.Set("Sec-Ch-Ua", ticketSecChUA)
	req.Header.Set("Sec-Ch-Ua-Mobile", "?0")
	req.Header.Set("Sec-Ch-Ua-Platform", `"Windows"`)
	req.Header.Set("Sec-Fetch-Dest", "empty")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if cookie != "" {
		if !c.seedRequestCookies(req.URL, cookie) {
			req.Header.Set("Cookie", cookie)
		}
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	if req.Header.Get("Sec-Fetch-Site") == "" {
		req.Header.Set("Sec-Fetch-Site", computeSecFetchSite(req.URL, req.Header.Get("Origin"), req.Header.Get("Referer")))
	}

	label := orderDebugLabel(endpoint)
	startedAt := time.Now()
	resp, err := c.httpClient.Do(req)
	elapsed := time.Since(startedAt)
	if err != nil {
		if ctx.Err() == nil {
			c.penalizeActiveEdge(req.URL)
		}
		if label != "" {
			log.Printf("%s error dur=%dms host=%s err=%v", label, elapsed.Milliseconds(), req.URL.Host, err)
		}
		return err
	}
	if resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout {
		c.penalizeActiveEdge(req.URL)
	}
	if label != "" {
		if payloadTimestamp > 0 {
			log.Printf("%s proto=%s status=%d dur=%dms ts=%d host=%s", label, resp.Proto, resp.StatusCode, elapsed.Milliseconds(), payloadTimestamp, req.URL.Host)
		} else {
			log.Printf("%s proto=%s status=%d dur=%dms host=%s", label, resp.Proto, resp.StatusCode, elapsed.Milliseconds(), req.URL.Host)
		}
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return HTTPStatusError{
			StatusCode:  resp.StatusCode,
			RetryAfter:  parseRetryAfterHeader(resp.Header.Get("Retry-After"), time.Now()),
			GaiaVoucher: strings.TrimSpace(resp.Header.Get("x-bili-gaia-vvoucher")),
		}
	}

	decoder := json.NewDecoder(resp.Body)
	decoder.UseNumber()
	if err := decoder.Decode(target); err != nil {
		return err
	}

	if payload, ok := target.(*map[string]any); ok {
		if stringValue((*payload)["msg"]) == "请先登录" {
			return errors.New("当前账号未登录，请先验证或重新登录")
		}
	}
	return nil
}

func orderDebugLabel(endpoint string) string {
	switch {
	case strings.Contains(endpoint, "/api/ticket/order/prepare"):
		return "prepare"
	case strings.Contains(endpoint, "/api/ticket/order/createV2"):
		return "createV2"
	default:
		return ""
	}
}

func neulNextOrderHeaders(projectID int64) map[string]string {
	referer := defaultMallBaseURL + "/"
	if projectID > 0 {
		referer = fmt.Sprintf(defaultCTokenHrefFormat, projectID)
	}
	return map[string]string{
		"Accept":  "application/json, text/plain, */*",
		"Origin":  defaultMallBaseURL,
		"Referer": referer,
	}
}

func computeSecFetchSite(target *url.URL, originHeader string, refererHeader string) string {
	if target == nil || target.Host == "" {
		return "none"
	}
	var source *url.URL
	if rawOrigin := strings.TrimSpace(originHeader); rawOrigin != "" {
		if parsed, err := url.Parse(rawOrigin); err == nil && parsed.Scheme != "" && parsed.Host != "" {
			source = parsed
		}
	}
	if source == nil {
		if rawReferer := strings.TrimSpace(refererHeader); rawReferer != "" {
			if parsed, err := url.Parse(rawReferer); err == nil && parsed.Scheme != "" && parsed.Host != "" {
				source = parsed
			}
		}
	}
	if source == nil {
		return "none"
	}
	if strings.EqualFold(source.Scheme, target.Scheme) && strings.EqualFold(source.Host, target.Host) {
		return "same-origin"
	}
	if strings.EqualFold(source.Scheme, target.Scheme) {
		srcSite, srcErr := publicsuffix.EffectiveTLDPlusOne(strings.ToLower(source.Hostname()))
		dstSite, dstErr := publicsuffix.EffectiveTLDPlusOne(strings.ToLower(target.Hostname()))
		if srcErr == nil && dstErr == nil && srcSite != "" && strings.EqualFold(srcSite, dstSite) {
			return "same-site"
		}
	}
	return "cross-site"
}

func (c *Client) seedRequestCookies(endpoint *url.URL, cookieHeader string) bool {
	if c == nil || c.httpClient == nil || c.httpClient.Jar == nil || endpoint == nil {
		return false
	}
	hostKey := strings.ToLower(endpoint.Scheme + "://" + endpoint.Host)
	if c.cookieWarm != nil {
		c.cookieWarm.mu.Lock()
		alreadySeeded := c.cookieWarm.seeded != nil && c.cookieWarm.seeded[hostKey] == cookieHeader
		c.cookieWarm.mu.Unlock()
		if alreadySeeded {
			return true
		}
	}
	req, err := http.NewRequest(http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return false
	}
	req.Header.Set("Cookie", cookieHeader)
	cookies := req.Cookies()
	if len(cookies) == 0 {
		return false
	}
	for _, item := range cookies {
		item.Path = "/"
	}
	rootURL := &url.URL{
		Scheme: endpoint.Scheme,
		Host:   endpoint.Host,
		Path:   "/",
	}
	c.httpClient.Jar.SetCookies(rootURL, cookies)
	if c.cookieWarm != nil {
		c.cookieWarm.mu.Lock()
		if c.cookieWarm.seeded == nil {
			c.cookieWarm.seeded = make(map[string]string)
		}
		c.cookieWarm.seeded[hostKey] = cookieHeader
		c.cookieWarm.mu.Unlock()
	}
	return true
}

func (c *Client) doHead(ctx context.Context, endpoint string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Accept-Language", "zh-CN,zh;q=0.9")
	req.Header.Set("Referer", showReferer)
	req.Header.Set("User-Agent", ticketUserAgent)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			c.penalizeActiveEdge(req.URL)
		}
		return err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout {
		c.penalizeActiveEdge(req.URL)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		return fmt.Errorf("HEAD %s 返回状态码 %d", endpoint, resp.StatusCode)
	}
	return nil
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, body)
	_ = body.Close()
}

func normalizeNewProjectPayload(data map[string]any, fallbackProjectID int64) (projectPayload, error) {
	rawScreens, ok := mapSliceValue(data["screenList"])
	if !ok || len(rawScreens) == 0 {
		return projectPayload{}, errors.New("新版项目接口缺少 screenList")
	}

	projectID := firstPositiveInt(int64Value(data["projectId"]), int64Value(data["itemsId"]), fallbackProjectID)
	screenStartTimes := make([]int64, 0, len(rawScreens))
	hasDeliveryFee := false
	for _, screen := range rawScreens {
		screen["project_id"] = firstPositiveInt(int64Value(screen["project_id"]), projectID)
		if int64Value(screen["start_time"]) > 0 {
			screenStartTimes = append(screenStartTimes, int64Value(screen["start_time"]))
		}
		if int64Value(screen["express_fee"]) > 0 {
			hasDeliveryFee = true
		}
		if tickets, ok := mapSliceValue(screen["ticket_list"]); ok {
			for _, ticket := range tickets {
				ticket["project_id"] = firstPositiveInt(int64Value(ticket["project_id"]), projectID)
				ticket["screen_name"] = firstNonEmpty(stringValue(ticket["screen_name"]), stringValue(screen["name"]))
				if saleFlag, ok := mapValue(ticket["sale_flag"]); ok && int64Value(ticket["sale_flag_number"]) == 0 {
					ticket["sale_flag_number"] = int64Value(saleFlag["number"])
				}
			}
		}
	}

	venue, _ := mapValue(data["skuVenueInfo"])
	startTime := minPositive(screenStartTimes)
	endTime := firstPositiveInt(int64Value(data["endTime"]), maxPositive(screenStartTimes))
	return projectPayload{
		ID:         projectID,
		Name:       stringValue(data["projectName"]),
		HotProject: hotProjectValue(data),
		HasETicket: !hasDeliveryFee,
		ScreenList: rawScreens,
		SalesDates: extractSalesDates(data["salesDates"]),
		VenueName:  stringValue(venue["name"]),
		VenueAddr:  stringValue(venue["address_detail"]),
		StartTime:  startTime,
		EndTime:    endTime,
	}, nil
}

func buildTicketOptions(payload projectPayload, screens []map[string]any) []model.TicketOption {
	options := make([]model.TicketOption, 0)
	seen := map[string]struct{}{}
	for _, screen := range screens {
		screenName := stringValue(screen["name"])
		if screenName == "" {
			continue
		}
		screenID := int64Value(screen["id"])
		currentProjectID := firstPositiveInt(int64Value(screen["project_id"]), payload.ID)
		expressFee := int64(0)
		if !payload.HasETicket {
			expressFee = maxInt64(int64Value(screen["express_fee"]), 0)
		}
		tickets, ok := mapSliceValue(screen["ticket_list"])
		if !ok {
			continue
		}
		for _, ticket := range tickets {
			skuID := int64Value(ticket["id"])
			ticketLevel := stringValue(ticket["desc"])
			price := int64Value(ticket["price"]) + expressFee
			saleStatus := formatSaleStatus(ticket)
			clickable := boolValue(ticket["clickable"])
			saleStart := stringValue(ticket["sale_start"])
			linkID := int64Value(screen["link_id"])
			value := fmt.Sprintf("%d:%d:%d:%d", currentProjectID, screenID, skuID, linkID)
			if _, exists := seen[value]; exists {
				continue
			}
			seen[value] = struct{}{}
			priceText := formatPrice(price)
			display := fmt.Sprintf("%s - %s - %s - %s - 【起售时间：%s】", screenName, ticketLevel, priceText, saleStatus, saleStart)
			options = append(options, model.TicketOption{
				Value:        value,
				Display:      display,
				ProjectID:    currentProjectID,
				ScreenID:     screenID,
				SKUID:        skuID,
				ScreenName:   screenName,
				TicketLevel:  ticketLevel,
				Price:        price,
				PriceText:    priceText,
				SaleStatus:   saleStatus,
				SaleStart:    saleStart,
				IsHotProject: payload.HotProject,
				LinkID:       linkID,
				Clickable:    clickable,
			})
		}
	}
	sort.SliceStable(options, func(i, j int) bool {
		if options[i].ScreenName == options[j].ScreenName {
			return options[i].Price < options[j].Price
		}
		return options[i].ScreenName < options[j].ScreenName
	})
	return options
}

func isTicketOptionAvailable(option model.TicketOption) bool {
	return option.Clickable
}

func ticketOptionMatchesTask(option model.TicketOption, task model.Task) bool {
	if option.ProjectID != task.ProjectID || option.ScreenID != task.ScreenID || option.SKUID != task.SKUID {
		return false
	}
	return task.LinkID <= 0 || option.LinkID == task.LinkID
}

func selectedTicketSet(tickets []model.TicketOption) map[string]struct{} {
	result := make(map[string]struct{}, len(tickets))
	for _, ticket := range tickets {
		key := ticketOptionKey(ticket)
		if key == "" {
			continue
		}
		result[key] = struct{}{}
	}
	return result
}

func ticketOptionKey(ticket model.TicketOption) string {
	if ticket.ProjectID <= 0 || ticket.ScreenID <= 0 || ticket.SKUID <= 0 {
		return ""
	}
	return fmt.Sprintf("%d:%d:%d:%d", ticket.ProjectID, ticket.ScreenID, ticket.SKUID, ticket.LinkID)
}

func normalizeBuyer(raw map[string]any) model.TicketBuyer {
	return model.TicketBuyer{
		ID:         int64Value(firstPresent(raw, "id", "uid", "buyer_id")),
		Name:       stringValue(raw["name"]),
		PersonalID: firstNonEmpty(stringValue(raw["personal_id"]), stringValue(raw["personalId"])),
		Tel:        firstNonEmpty(stringValue(raw["tel"]), stringValue(raw["phone"])),
		Raw:        cloneMap(raw),
	}
}

func normalizeAddress(raw map[string]any) model.TicketAddress {
	address := model.TicketAddress{
		ID:    int64Value(raw["id"]),
		Name:  stringValue(raw["name"]),
		Phone: stringValue(raw["phone"]),
		Prov:  stringValue(raw["prov"]),
		City:  stringValue(raw["city"]),
		Area:  stringValue(raw["area"]),
		Addr:  stringValue(raw["addr"]),
		Raw:   cloneMap(raw),
	}
	address.FullAddress = address.Prov + address.City + address.Area + address.Addr
	return address
}

func buildOrderPayload(task model.Task, token string, nowMs int64) (map[string]any, error) {
	buyerInfo, err := json.Marshal(orderBuyers(task.BuyerInfo))
	if err != nil {
		return nil, err
	}
	deliverInfo, err := json.Marshal(orderDeliver(task.DeliverInfo))
	if err != nil {
		return nil, err
	}
	payload := map[string]any{
		"again":          1,
		"count":          task.Quantity,
		"screen_id":      task.ScreenID,
		"project_id":     strconv.FormatInt(task.ProjectID, 10),
		"is_hot_project": task.IsHotProject,
		"sku_id":         task.SKUID,
		"order_type":     firstPositiveInt(int64(task.OrderType), 1),
		"pay_money":      task.PayMoney,
		"buyer_info":     string(buyerInfo),
		"buyer":          task.Buyer,
		"tel":            task.Tel,
		"deliver_info":   string(deliverInfo),
		"phone":          task.Phone,
		"token":          token,
		"timestamp":      nowMs,
		"newRisk":        true,
		"requestSource":  "neul-next",
	}
	if task.LinkID > 0 {
		payload["link_id"] = task.LinkID
	}
	return payload, nil
}

func orderBuyers(buyers []model.TicketBuyer) []map[string]any {
	result := make([]map[string]any, 0, len(buyers))
	for _, buyer := range buyers {
		item := map[string]any{}
		if buyer.Raw != nil {
			item = cloneMap(buyer.Raw)
		}
		item["name"] = buyer.Name
		item["personal_id"] = buyer.PersonalID
		if buyer.ID > 0 {
			item["id"] = buyer.ID
		}
		if buyer.Tel != "" {
			item["tel"] = buyer.Tel
		}
		result = append(result, item)
	}
	return result
}

func orderDeliver(address *model.TicketAddress) map[string]any {
	if address == nil {
		return map[string]any{}
	}
	return map[string]any{
		"name":    address.Name,
		"tel":     address.Phone,
		"addr_id": address.ID,
		"addr":    firstNonEmpty(address.FullAddress, address.Prov+address.City+address.Area+address.Addr),
	}
}

func isCreateSuccess(response map[string]any, code int64) bool {
	if code == 100048 || code == 100079 {
		return true
	}
	message := createV2Message(response)
	return code == 0 && !IsDefaultBBRMessage(message)
}

func IsDefaultBBRMessage(message string) bool {
	return strings.Contains(strings.ToLower(message), "defaultbbr")
}

func apiError(response map[string]any, fallback string) error {
	code, _ := optionalCode(response)
	message := firstNonEmpty(stringValue(response["msg"]), stringValue(response["message"]), fallback)
	if code != 0 {
		return fmt.Errorf("[%d] %s", code, message)
	}
	return errors.New(message)
}

func createV2Error(response map[string]any) error {
	return errors.New(createV2StatusMessage(response, createV2Code(response)))
}

func createV2StatusMessage(response map[string]any, code int64) string {
	apiMessage := createV2Message(response)
	message := createV2StatusHint(response, code, apiMessage)
	if message == "" {
		message = firstNonEmpty(apiMessage, "创建订单失败")
	}
	return fmt.Sprintf("状态码：%d，提示信息：%s", code, message)
}

func createV2Code(response map[string]any) int64 {
	topCode, hasTopCode := optionalCode(response)
	data, _ := mapValue(response["data"])
	dataCode, hasDataCode := optionalCode(data)
	if hasTopCode && topCode != 0 {
		return topCode
	}
	if hasDataCode && dataCode != 0 {
		return dataCode
	}
	if hasTopCode {
		return topCode
	}
	if hasDataCode {
		return dataCode
	}
	return 0
}

func createV2Message(response map[string]any) string {
	data, _ := mapValue(response["data"])
	return firstNonEmpty(
		stringValue(response["msg"]),
		stringValue(response["message"]),
		stringValue(data["msg"]),
		stringValue(data["message"]),
	)
}

func createV2StatusHint(response map[string]any, code int64, apiMessage string) string {
	if code == 0 && IsDefaultBBRMessage(apiMessage) {
		return "createV2 返回 defaultBBR 警告，继续重试。"
	}

	switch code {
	case 504:
		return "网关超时，B 站服务响应超时，可稍后重试。"
	case 503:
		return "服务不可用，B 站服务暂时不可用，可稍后重试。"
	case 412:
		return "触发风控，建议暂停一段时间，并在平台页面确认账号状态后再重试。"
	case -401:
		return "触发全局风控或登录校验，请检查账号登录态，并手动完成平台验证。"
	case 429:
		return "请求被限流，请降低频率后再重试。"
	case 100001:
		return "请求被阻塞，可稍后重试。"
	case 900001:
		return "请求被阻塞，可稍后重试。"
	case 900002:
		return "请求被阻塞，可稍后重试。"
	case 100009:
		return "库存不足，当前票档暂无库存。"
	case 100041, 80110765:
		return "票档暂未开放购买（开售时刻边界），极速补枪重试。"
	case 100044:
		return "检测到验证码风控，请手动完成平台验证码后再继续。"
	case 100034:
		data, _ := mapValue(response["data"])
		payMoney := int64Value(data["pay_money"])
		if payMoney > 0 {
			return fmt.Sprintf("订单金额已由接口更新为 %d 分，将自动更新任务金额后重试。", payMoney)
		}
		return "订单金额已由接口更新，将自动重试。"
	case 3:
		return "触发 5 秒盾，请等待后再重试。"
	case 221:
		return "请求被阻塞，可稍后重试。"
	case 219:
		return "库存不足，当前票档暂无库存。"
	default:
		return ""
	}
}

func formatSaleStatus(ticket map[string]any) string {
	clickable, hasClickable := ticket["clickable"]
	if saleFlagNumber := int64Value(ticket["sale_flag_number"]); saleFlagNumber != 0 {
		if text, ok := saleFlagNumberMap[saleFlagNumber]; ok {
			// Bilibili uses "预售中" for tickets that are already purchasable
			// before the event date. Keep that meaning visible while exposing
			// the actionable state that the order flow actually uses.
			if saleFlagNumber == 2 && hasClickable {
				if boolValue(clickable) {
					return "预售（当前可购买）"
				}
				return "预售（当前不可购买）"
			}
			return text
		}
	}
	if hasClickable {
		if boolValue(clickable) {
			return "可购买"
		}
		return "不可购买"
	}
	return "未知状态"
}

func firstPresent(values map[string]any, keys ...string) any {
	for _, key := range keys {
		if value, ok := values[key]; ok && value != nil {
			return value
		}
	}
	return nil
}

func hotProjectValue(values map[string]any) bool {
	return boolValue(firstPresent(values, "hotProject", "isHotProject", "is_hot_project", "hot_project"))
}

func normalizePreparePToken(value string) string {
	return strings.ReplaceAll(value, "=", "")
}

func extractSalesDates(raw any) []string {
	items, ok := anySliceValue(raw)
	if !ok {
		return nil
	}
	dates := make([]string, 0, len(items))
	seen := map[string]struct{}{}
	for _, item := range items {
		date := ""
		if itemMap, ok := mapValue(item); ok {
			date = stringValue(itemMap["date"])
		} else {
			date = stringValue(item)
		}
		date = strings.TrimSpace(date)
		if date == "" {
			continue
		}
		if _, exists := seen[date]; exists {
			continue
		}
		seen[date] = struct{}{}
		dates = append(dates, date)
	}
	return dates
}

func copyScreens(screens []map[string]any) []map[string]any {
	copied := make([]map[string]any, 0, len(screens))
	for _, screen := range screens {
		copied = append(copied, cloneMap(screen))
	}
	return copied
}

func mergeScreensByID(base []map[string]any, extra []map[string]any) []map[string]any {
	merged := copyScreens(base)
	seen := map[int64]struct{}{}
	for _, screen := range merged {
		id := int64Value(screen["id"])
		if id > 0 {
			seen[id] = struct{}{}
		}
	}
	for _, screen := range extra {
		id := int64Value(screen["id"])
		if id <= 0 {
			continue
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		merged = append(merged, cloneMap(screen))
	}
	return merged
}

func cloneMap(input map[string]any) map[string]any {
	output := make(map[string]any, len(input))
	for key, value := range input {
		if nested, ok := mapValue(value); ok {
			output[key] = cloneMap(nested)
			continue
		}
		if nestedList, ok := anySliceValue(value); ok {
			list := make([]any, 0, len(nestedList))
			for _, item := range nestedList {
				if itemMap, ok := mapValue(item); ok {
					list = append(list, cloneMap(itemMap))
				} else {
					list = append(list, item)
				}
			}
			output[key] = list
			continue
		}
		output[key] = value
	}
	return output
}

func optionalCode(payload map[string]any) (int64, bool) {
	if _, ok := payload["code"]; ok {
		return int64Value(payload["code"]), true
	}
	if _, ok := payload["errno"]; ok {
		return int64Value(payload["errno"]), true
	}
	return 0, false
}

func mapValue(value any) (map[string]any, bool) {
	if value == nil {
		return nil, false
	}
	result, ok := value.(map[string]any)
	return result, ok
}

func anySliceValue(value any) ([]any, bool) {
	if value == nil {
		return nil, false
	}
	if result, ok := value.([]any); ok {
		return result, true
	}
	if values, ok := value.([]string); ok {
		result := make([]any, 0, len(values))
		for _, item := range values {
			result = append(result, item)
		}
		return result, true
	}
	return nil, false
}

func mapSliceValue(value any) ([]map[string]any, bool) {
	if typed, ok := value.([]map[string]any); ok {
		return typed, true
	}
	items, ok := anySliceValue(value)
	if !ok {
		return nil, false
	}
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		itemMap, ok := mapValue(item)
		if ok {
			result = append(result, itemMap)
		}
	}
	return result, true
}

func stringValue(value any) string {
	switch typed := value.(type) {
	case string:
		return strings.TrimSpace(typed)
	case json.Number:
		return typed.String()
	case float64:
		if typed == float64(int64(typed)) {
			return strconv.FormatInt(int64(typed), 10)
		}
		return strconv.FormatFloat(typed, 'f', -1, 64)
	case int:
		return strconv.Itoa(typed)
	case int64:
		return strconv.FormatInt(typed, 10)
	default:
		return ""
	}
}

func boolValue(value any) bool {
	switch typed := value.(type) {
	case bool:
		return typed
	case json.Number:
		num, _ := typed.Int64()
		return num != 0
	case float64:
		return typed != 0
	case string:
		return typed == "true" || typed == "1"
	default:
		return false
	}
}

func int64Value(value any) int64 {
	switch typed := value.(type) {
	case json.Number:
		num, _ := typed.Int64()
		return num
	case float64:
		return int64(typed)
	case int:
		return int64(typed)
	case int64:
		return typed
	case string:
		num, _ := strconv.ParseInt(strings.TrimSpace(typed), 10, 64)
		return num
	default:
		return 0
	}
}

func firstPositiveInt(values ...int64) int64 {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}
	return 0
}

func minPositive(values []int64) int64 {
	min := int64(0)
	for _, value := range values {
		if value <= 0 {
			continue
		}
		if min == 0 || value < min {
			min = value
		}
	}
	return min
}

func maxPositive(values []int64) int64 {
	max := int64(0)
	for _, value := range values {
		if value > max {
			max = value
		}
	}
	return max
}

func maxInt64(left int64, right int64) int64 {
	if left > right {
		return left
	}
	return right
}

func formatUnix(timestamp int64) string {
	return tickettime.FormatUnix(timestamp)
}

func formatPrice(price int64) string {
	return fmt.Sprintf("￥%s", strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.2f", float64(price)/100), "0"), "."))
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
