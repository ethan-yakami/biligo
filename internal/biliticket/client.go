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

	"github.com/fdcs99/biligo-lite/internal/model"
	"github.com/fdcs99/biligo-lite/internal/tickettime"
	"github.com/skip2/go-qrcode"
	"golang.org/x/net/http2"
	"golang.org/x/net/publicsuffix"
)

const (
	defaultShowBaseURL = "https://show.bilibili.com"
	defaultMallBaseURL = "https://mall.bilibili.com"
	// Consistent modern Chromium / Android WebView UA (no legacy Nexus 5 UA).
	ticketUserAgent = "Mozilla/5.0 (Linux; Android 14; 23127PN0CC Build/UKQ1.230804.001; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/126.0.6478.186 Mobile Safari/537.36"
	ticketSecChUA   = `"Not/A)Brand";v="8", "Chromium";v="126", "Android WebView";v="126"`
)

var (
	digitsOnlyPattern  = regexp.MustCompile(`^\d+$`)
	projectIDInURLRe   = regexp.MustCompile(`[?&]id=(\d+)`)
	screenDateRe       = regexp.MustCompile(`\d{4}-\d{2}-\d{2}`)
	saleFlagNumberText = map[int64]string{
		1: "不可售", 2: "预售", 3: "停售", 4: "售罄", 5: "不可用",
		6: "库存紧张", 8: "暂时售罄", 9: "不在白名单", 101: "未开始",
		102: "已结束", 103: "未完成", 105: "下架", 106: "已取消",
	}
)

type HTTPStatusError struct {
	StatusCode  int
	RetryAfter  time.Duration
	GaiaVoucher string
}

func (e HTTPStatusError) Error() string {
	base := fmt.Sprintf("Bilibili 接口返回状态码 %d", e.StatusCode)
	parts := make([]string, 0, 2)
	if strings.TrimSpace(e.GaiaVoucher) != "" {
		parts = append(parts, "触发 Gaia 人机验证凭据")
	}
	if e.RetryAfter > 0 {
		parts = append(parts, fmt.Sprintf("服务端 Retry-After=%s", e.RetryAfter.Round(100*time.Millisecond)))
	}
	if len(parts) == 0 {
		return base
	}
	return base + "（" + strings.Join(parts, "，") + "）"
}

func HTTPStatusCode(err error) int {
	var e HTTPStatusError
	if errors.As(err, &e) {
		return e.StatusCode
	}
	return 0
}

func HTTPRetryAfter(err error) time.Duration {
	var e HTTPStatusError
	if errors.As(err, &e) {
		return e.RetryAfter
	}
	return 0
}

func HTTPGaiaVoucher(err error) string {
	var e HTTPStatusError
	if errors.As(err, &e) {
		return e.GaiaVoucher
	}
	return ""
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

type PayParamResult struct {
	CodeURL        string
	QRImageDataURL string
	Raw            map[string]any
}

type cookieWarmState struct {
	mu     sync.Mutex
	warmed map[int64]bool
}

type Client struct {
	httpClient   *http.Client
	showBaseURL  string
	mallBaseURL  string
	cTokenWindow cTokenBrowserWindowState
	cTokenStore  *cTokenSessionStore
	timeOffset   time.Duration
	cookieWarm   *cookieWarmState
}

func NewDefaultHTTPClient() *http.Client {
	jar, _ := cookiejar.New(&cookiejar.Options{PublicSuffixList: publicsuffix.List})
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DialContext = (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	tr.TLSHandshakeTimeout = 4 * time.Second
	tr.ResponseHeaderTimeout = 6 * time.Second
	tr.ForceAttemptHTTP2 = true
	tr.MaxIdleConns = 64
	tr.MaxIdleConnsPerHost = 16
	tr.IdleConnTimeout = 90 * time.Second
	tr.TLSClientConfig = &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ClientSessionCache: tls.NewLRUClientSessionCache(128),
	}
	if h2, err := http2.ConfigureTransports(tr); err == nil {
		h2.ReadIdleTimeout = 12 * time.Second
		h2.PingTimeout = 2 * time.Second
	}
	return &http.Client{Timeout: 12 * time.Second, Transport: tr, Jar: jar}
}

func NewClient(httpClient *http.Client) *Client {
	return NewClientWithBaseURL(httpClient, defaultShowBaseURL)
}

func NewClientWithBaseURL(httpClient *http.Client, baseURL string) *Client {
	if httpClient == nil {
		httpClient = NewDefaultHTTPClient()
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		baseURL = defaultShowBaseURL
	}
	mallURL := defaultMallBaseURL
	if baseURL != defaultShowBaseURL {
		mallURL = baseURL
	}
	return &Client{
		httpClient:   httpClient,
		showBaseURL:  baseURL,
		mallBaseURL:  mallURL,
		cTokenWindow: generateCTokenBrowserWindowState(),
		cTokenStore:  newCTokenSessionStore(),
		cookieWarm:   &cookieWarmState{warmed: map[int64]bool{}},
	}
}

// WithHTTPClient clones the client config onto a fresh isolated http.Client
// (with its own CookieJar and Transport) for per-task account/IP isolation.
func (c *Client) WithHTTPClient(httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = NewDefaultHTTPClient()
	}
	if httpClient.Jar == nil {
		jar, _ := cookiejar.New(&cookiejar.Options{PublicSuffixList: publicsuffix.List})
		cloned := *httpClient
		cloned.Jar = jar
		httpClient = &cloned
	}
	return &Client{
		httpClient:   httpClient,
		showBaseURL:  c.showBaseURL,
		mallBaseURL:  c.mallBaseURL,
		cTokenWindow: generateCTokenBrowserWindowState(),
		cTokenStore:  newCTokenSessionStore(),
		timeOffset:   c.timeOffset,
		cookieWarm:   &cookieWarmState{warmed: map[int64]bool{}},
	}
}

func (c *Client) WithTimeOffset(offset time.Duration) *Client {
	cloned := *c
	cloned.timeOffset = offset
	return &cloned
}

func (c *Client) HTTPClient() *http.Client { return c.httpClient }

func (c *Client) ResetCTokenSession(accountID int64, projectID int64) {
	if c.cTokenStore != nil {
		c.cTokenStore.resetSession(accountID, projectID)
	}
}

func (c *Client) nowMillis() int64 {
	return time.Now().Add(c.timeOffset).UnixMilli()
}

func ExtractProjectID(input string) (int64, error) {
	trimmed := strings.TrimSpace(strings.TrimRight(input, "+ "))
	if trimmed == "" {
		return 0, errors.New("请输入项目 ID 或详情页链接")
	}
	if digitsOnlyPattern.MatchString(trimmed) {
		return strconv.ParseInt(trimmed, 10, 64)
	}
	if m := projectIDInURLRe.FindStringSubmatch(trimmed); len(m) >= 2 {
		return strconv.ParseInt(m[1], 10, 64)
	}
	return 0, fmt.Errorf("无法从输入中解析项目 ID：%s", input)
}

func (c *Client) WarmupShow(ctx context.Context, count int) error {
	if count <= 0 {
		count = 1
	}
	var lastErr error
	for i := 0; i < count; i++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, c.showBaseURL+"/", nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", ticketUserAgent)
		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
		lastErr = nil
	}
	return lastErr
}

func (c *Client) WarmupOrderCookies(ctx context.Context, task model.Task, cookie string) {
	if task.IsHotProject && task.ProjectID > 0 {
		c.ensureOrderCookies(ctx, task, cookie)
	}
}

func (c *Client) FetchProject(ctx context.Context, projectInput string, cookie string) (model.TicketProject, error) {
	projectID, err := ExtractProjectID(projectInput)
	if err != nil {
		return model.TicketProject{}, err
	}
	raw, err := c.fetchProjectV2(ctx, projectID, cookie)
	if err != nil {
		return model.TicketProject{}, err
	}
	project := parseProjectV2(projectID, raw)
	// Sharded calendar projects (project_type == 2) only load screens per date.
	// Normal multi-day exhibitions (project_type == 1, e.g. CP33) return full screens
	// from getV2 and calling infoByDate returns data:null.
	if project.ProjectType == 2 && len(project.SalesDates) > 0 && len(project.Options) == 0 {
		for _, date := range project.SalesDates {
			screens, err := c.fetchScreensByDate(ctx, projectID, date, cookie)
			if err != nil || len(screens) == 0 {
				continue
			}
			project.Options = append(project.Options, parseScreensToOptions(projectID, project.ProjectType, project.IsHotProject, screens)...)
		}
	}
	return project, nil
}

func (c *Client) FetchProjectHotProject(ctx context.Context, projectID int64, cookie string) (bool, error) {
	raw, err := c.fetchProjectV2(ctx, projectID, cookie)
	if err != nil {
		return false, err
	}
	data, _ := mapValue(raw["data"])
	return boolValue(data["is_hot_project"]), nil
}

func (c *Client) FetchAccountContext(ctx context.Context, projectID int64, cookie string) (model.TicketAccountContext, error) {
	var out model.TicketAccountContext
	if strings.TrimSpace(cookie) == "" {
		return out, errors.New("账号 Cookie 为空")
	}
	buyerURL := fmt.Sprintf("%s/api/ticket/buyer/list?is_default&projectId=%d", c.showBaseURL, projectID)
	var buyerResp map[string]any
	if err := c.doJSON(ctx, http.MethodGet, buyerURL, nil, cookie, defaultShowHeaders(), &buyerResp); err != nil {
		return out, err
	}
	if code, _ := optionalCode(buyerResp); code != 0 {
		return out, apiError(buyerResp, "获取实名购票人失败")
	}
	if data, ok := mapValue(buyerResp["data"]); ok {
		if items, ok := anySliceValue(data["list"]); ok {
			for _, it := range items {
				if m, ok := mapValue(it); ok {
					out.Buyers = append(out.Buyers, normalizeBuyer(m))
				}
			}
		}
	}

	addrURL := fmt.Sprintf("%s/api/ticket/addr/list", c.showBaseURL)
	var addrResp map[string]any
	if err := c.doJSON(ctx, http.MethodGet, addrURL, nil, cookie, defaultShowHeaders(), &addrResp); err == nil {
		if code, _ := optionalCode(addrResp); code == 0 {
			if data, ok := mapValue(addrResp["data"]); ok {
				if items, ok := anySliceValue(data["addr_list"]); ok {
					for _, it := range items {
						if m, ok := mapValue(it); ok {
							out.Addresses = append(out.Addresses, normalizeAddress(m))
						}
					}
				}
			}
		}
	}
	return out, nil
}

// CheckSelectedTickets queries show.bilibili.com/api/ticket/project/getV2 once.
// It short-circuits immediately on HTTP 412/429 and ONLY queries infoByDate
// for sharded calendar projects (project_type == 2), reading dates strictly
// from ScreenName (never Display).
func (c *Client) CheckSelectedTickets(ctx context.Context, task model.Task, cookie string) ([]model.TicketOption, int, error) {
	selected := make(map[string]model.TicketOption, len(task.SelectedTickets))
	for _, opt := range task.SelectedTickets {
		selected[ticketOptionKey(opt)] = opt
	}
	if len(selected) == 0 && task.ScreenID > 0 && task.SKUID > 0 {
		opt := model.TicketOption{
			ProjectID: task.ProjectID, ScreenID: task.ScreenID, SKUID: task.SKUID,
			ScreenName: task.SessionName, LinkID: task.LinkID, ProjectType: task.ProjectType,
		}
		selected[ticketOptionKey(opt)] = opt
	}
	if len(selected) == 0 {
		return nil, 0, errors.New("未选择目标票种")
	}

	var options []model.TicketOption
	var projectType = task.ProjectType
	raw, err := c.fetchProjectV2(ctx, task.ProjectID, cookie)
	if err != nil {
		if status := HTTPStatusCode(err); status == http.StatusPreconditionFailed || status == http.StatusTooManyRequests {
			return nil, 0, err
		}
		return nil, 0, err
	}
	parsed := parseProjectV2(task.ProjectID, raw)
	if parsed.ProjectType > 0 {
		projectType = parsed.ProjectType
	}
	options = parsed.Options

	if len(options) == 0 && projectType == 2 {
		seenDates := map[string]struct{}{}
		for _, opt := range selected {
			d := screenDateRe.FindString(opt.ScreenName)
			if d == "" {
				continue
			}
			if _, ok := seenDates[d]; ok {
				continue
			}
			seenDates[d] = struct{}{}
			screens, err := c.fetchScreensByDate(ctx, task.ProjectID, d, cookie)
			if err != nil {
				if status := HTTPStatusCode(err); status == http.StatusPreconditionFailed || status == http.StatusTooManyRequests {
					return nil, 0, err
				}
				continue
			}
			options = append(options, parseScreensToOptions(task.ProjectID, projectType, parsed.IsHotProject, screens)...)
		}
	}

	available := make([]model.TicketOption, 0)
	checked := 0
	for _, opt := range options {
		if _, wanted := selected[ticketOptionKey(opt)]; wanted {
			checked++
			if opt.Purchasable {
				available = append(available, opt)
			}
		}
	}
	return available, checked, nil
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
	var session cTokenSession
	if task.IsHotProject {
		nowMs := c.nowMillis()
		if c.cTokenStore != nil {
			session = c.cTokenStore.prepareSession(task.AccountID, task.ProjectID, ticketUserAgent, nowMs)
		} else {
			session = newCTokenSession(task.ProjectID, ticketUserAgent, nowMs, c.cTokenWindow)
		}
		payload["token"] = session.generatePrepareAt(nowMs)
	}
	var resp map[string]any
	endpoint := fmt.Sprintf("%s/api/ticket/order/prepare?project_id=%d", c.showBaseURL, task.ProjectID)
	if err := c.doJSON(ctx, http.MethodPost, endpoint, payload, cookie, neulNextOrderHeaders(task.ProjectID), &resp); err != nil {
		return OrderPrepareResult{}, err
	}
	if code, _ := optionalCode(resp); code != 0 {
		return OrderPrepareResult{Raw: resp}, apiError(resp, "订单准备失败")
	}
	data, ok := mapValue(resp["data"])
	if !ok {
		return OrderPrepareResult{Raw: resp}, errors.New("订单准备响应缺少 data")
	}
	token := stringValue(data["token"])
	if token == "" {
		return OrderPrepareResult{Raw: resp}, errors.New("订单准备响应缺少 token")
	}
	prepared := OrderPrepareResult{
		Token:         token,
		PToken:        strings.ReplaceAll(stringValue(data["ptoken"]), "=", ""),
		Raw:           resp,
		cTokenSession: session,
	}
	cp, ce, err := c.buildCreateRequest(task, prepared)
	if err != nil {
		return prepared, err
	}
	prepared.createPayload = cp
	prepared.createEndpoint = ce
	return prepared, nil
}

func (c *Client) CreateOrder(ctx context.Context, task model.Task, cookie string, prepared OrderPrepareResult) (OrderCreateResult, error) {
	return c.createOrderWithPayload(ctx, task, cookie, prepared, false)
}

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
	var resp map[string]any
	if err := c.doJSON(ctx, http.MethodPost, endpoint, payload, cookie, neulNextOrderHeaders(task.ProjectID), &resp); err != nil {
		return OrderCreateResult{}, err
	}
	code := createV2Code(resp)
	msg := createV2Message(resp)
	data, _ := mapValue(resp["data"])
	result := OrderCreateResult{
		Code:     code,
		Message:  msg,
		OrderID:  firstNonEmpty(stringValue(data["orderId"]), stringValue(data["order_id"])),
		PayMoney: int64Value(data["pay_money"]),
		Raw:      resp,
	}
	if !isCreateSuccess(resp, code) {
		return result, createV2Error(resp, code, msg)
	}
	return result, nil
}

// GetPayParam is copied verbatim from biligo to keep 0-yuan [100040] and
// payment parameter handling completely unchanged.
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

func (c *Client) buildCreateRequest(task model.Task, prepared OrderPrepareResult) (map[string]any, string, error) {
	nowMs := c.nowMillis()
	buyerJSON, err := json.Marshal(orderBuyers(task.BuyerInfo))
	if err != nil {
		return nil, "", err
	}
	deliverJSON, err := json.Marshal(orderDeliver(task.DeliverInfo))
	if err != nil {
		return nil, "", err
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
		"buyer_info":     string(buyerJSON),
		"buyer":          task.Buyer,
		"tel":            task.Tel,
		"deliver_info":   string(deliverJSON),
		"phone":          task.Phone,
		"token":          prepared.Token,
		"timestamp":      nowMs,
		"newRisk":        true,
		"requestSource":  "neul-next",
	}
	if task.LinkID > 0 {
		payload["link_id"] = task.LinkID
	}
	orderCreateURL := c.showBaseURL + "/api/ticket/order/createV2"
	endpoint := fmt.Sprintf("%s?project_id=%d", orderCreateURL, task.ProjectID)
	if task.IsHotProject {
		sess := prepared.cTokenSession
		if sess.isZero() {
			sess = newCTokenSession(task.ProjectID, ticketUserAgent, nowMs, c.cTokenWindow)
		}
		payload["ctoken"] = sess.generateCreateAt(nowMs)
	}
	if task.IsHotProject || prepared.PToken != "" {
		payload["ptoken"] = prepared.PToken
		payload["orderCreateUrl"] = orderCreateURL
		endpoint += "&ptoken=" + url.QueryEscape(prepared.PToken)
	}
	return payload, endpoint, nil
}

func (c *Client) ensureOrderCookies(ctx context.Context, task model.Task, cookie string) {
	c.seedCookies(c.showBaseURL, cookie)
	c.cookieWarm.mu.Lock()
	done := c.cookieWarm.warmed[task.ProjectID]
	c.cookieWarm.mu.Unlock()
	if done {
		return
	}
	_, _ = c.fetchProjectV2(ctx, task.ProjectID, cookie)
	c.cookieWarm.mu.Lock()
	c.cookieWarm.warmed[task.ProjectID] = true
	c.cookieWarm.mu.Unlock()
}

func (c *Client) seedCookies(baseURL, cookieHeader string) {
	if c.httpClient == nil || c.httpClient.Jar == nil || strings.TrimSpace(cookieHeader) == "" {
		return
	}
	u, err := url.Parse(baseURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return
	}
	u.Path = "/"
	req, _ := http.NewRequest(http.MethodGet, u.String(), nil)
	req.Header.Set("Cookie", cookieHeader)
	if cookies := req.Cookies(); len(cookies) > 0 {
		for _, ck := range cookies {
			ck.Path = "/"
		}
		c.httpClient.Jar.SetCookies(u, cookies)
	}
}

func (c *Client) fetchProjectV2(ctx context.Context, projectID int64, cookie string) (map[string]any, error) {
	endpoint := fmt.Sprintf("%s/api/ticket/project/getV2?version=134&id=%d", c.showBaseURL, projectID)
	var resp map[string]any
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, cookie, defaultShowHeaders(), &resp); err != nil {
		return nil, err
	}
	if code, _ := optionalCode(resp); code != 0 {
		return nil, apiError(resp, "获取项目信息失败")
	}
	return resp, nil
}

func (c *Client) fetchScreensByDate(ctx context.Context, projectID int64, date string, cookie string) ([]map[string]any, error) {
	endpoint := fmt.Sprintf("%s/api/ticket/project/infoByDate?id=%d&date=%s", c.showBaseURL, projectID, url.QueryEscape(date))
	var resp map[string]any
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, cookie, defaultShowHeaders(), &resp); err != nil {
		return nil, err
	}
	if code, _ := optionalCode(resp); code != 0 {
		return nil, apiError(resp, "按日期获取场次失败")
	}
	data, ok := mapValue(resp["data"])
	if !ok {
		return nil, nil
	}
	rawScreens, ok := anySliceValue(data["screen_list"])
	if !ok {
		return nil, nil
	}
	out := make([]map[string]any, 0, len(rawScreens))
	for _, s := range rawScreens {
		if m, ok := mapValue(s); ok {
			out = append(out, m)
		}
	}
	return out, nil
}

func (c *Client) doJSON(ctx context.Context, method, endpoint string, body any, cookie string, headers map[string]string, out any) error {
	var bodyReader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", ticketUserAgent)
	req.Header.Set("sec-ch-ua", ticketSecChUA)
	req.Header.Set("sec-ch-ua-mobile", "?1")
	req.Header.Set("sec-ch-ua-platform", `"Android"`)
	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Accept-Language", "zh-CN,zh;q=0.9")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if strings.TrimSpace(cookie) != "" && (c.httpClient.Jar == nil || len(c.httpClient.Jar.Cookies(req.URL)) == 0) {
		req.Header.Set("Cookie", strings.TrimSpace(cookie))
	} else if strings.TrimSpace(cookie) != "" {
		c.seedCookies(req.URL.Scheme+"://"+req.URL.Host, cookie)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return HTTPStatusError{
			StatusCode:  resp.StatusCode,
			RetryAfter:  parseRetryAfter(resp.Header.Get("Retry-After")),
			GaiaVoucher: strings.TrimSpace(resp.Header.Get("x-bili-gaia-vvoucher")),
		}
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}

func parseRetryAfter(val string) time.Duration {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0
	}
	if secs, err := strconv.Atoi(val); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(val); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

func defaultShowHeaders() map[string]string {
	return map[string]string{
		"Origin":  defaultShowBaseURL,
		"Referer": defaultShowBaseURL + "/",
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

func parseProjectV2(projectID int64, raw map[string]any) model.TicketProject {
	data, _ := mapValue(raw["data"])
	pType := int(int64Value(data["project_type"]))
	if pType <= 0 {
		pType = 1
	}
	isHot := boolValue(data["is_hot_project"])
	project := model.TicketProject{
		ProjectID:    projectID,
		ProjectName:  stringValue(data["name"]),
		ProjectType:  pType,
		IsHotProject: isHot,
		SalesDates:   extractSalesDates(data["sales_dates"]),
		Options:      []model.TicketOption{},
	}
	if rawScreens, ok := anySliceValue(data["screen_list"]); ok {
		screens := make([]map[string]any, 0, len(rawScreens))
		for _, s := range rawScreens {
			if m, ok := mapValue(s); ok {
				screens = append(screens, m)
			}
		}
		project.Options = parseScreensToOptions(projectID, pType, isHot, screens)
	}
	return project
}

func parseScreensToOptions(projectID int64, projectType int, isHot bool, screens []map[string]any) []model.TicketOption {
	out := make([]model.TicketOption, 0)
	for _, s := range screens {
		screenID := int64Value(s["id"])
		screenName := strings.TrimSpace(stringValue(s["name"]))
		rawTickets, _ := anySliceValue(s["ticket_list"])
		for _, t := range rawTickets {
			tm, ok := mapValue(t)
			if !ok {
				continue
			}
			skuID := int64Value(tm["id"])
			price := int64Value(tm["price"])
			level := strings.TrimSpace(firstNonEmpty(stringValue(tm["desc"]), stringValue(tm["name"])))
			saleFlag := int64Value(tm["sale_flag_number"])
			if saleFlag == 0 {
				if sf, ok := mapValue(tm["sale_flag"]); ok {
					saleFlag = int64Value(sf["number"])
				}
			}
			clickable := boolValue(tm["clickable"])
			statusText := firstNonEmpty(saleFlagNumberText[saleFlag], stringValue(tm["sale_flag_desc"]), "未知")
			if saleFlag == 2 || (clickable && saleFlag != 1 && saleFlag != 3 && saleFlag != 4 && saleFlag != 8 && saleFlag != 101 && saleFlag != 102 && saleFlag != 105 && saleFlag != 106) {
				statusText = "可购买"
			}
			saleStart := ""
			if ts := int64Value(tm["sale_start"]); ts > 0 {
				saleStart = tickettime.FormatUnix(ts)
			} else if raw := strings.TrimSpace(stringValue(tm["sale_start"])); raw != "" {
				saleStart = raw
			}
			display := fmt.Sprintf("%s - %s - ¥%.2f - %s", screenName, level, float64(price)/100.0, statusText)
			if saleStart != "" {
				display += fmt.Sprintf(" - 【起售时间：%s】", saleStart)
			}
			out = append(out, model.TicketOption{
				ProjectID:    projectID,
				ScreenID:     screenID,
				SKUID:        skuID,
				ScreenName:   screenName,
				TicketLevel:  level,
				Display:      display,
				Price:        price,
				SaleStart:    saleStart,
				SaleStatus:   statusText,
				Purchasable:  saleFlag == 2 || clickable,
				LinkID:       int64Value(tm["link_id"]),
				IsHotProject: isHot,
				ProjectType:  projectType,
			})
		}
	}
	return out
}

func extractSalesDates(raw any) []string {
	items, ok := anySliceValue(raw)
	if !ok {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(items))
	for _, it := range items {
		d := ""
		if m, ok := mapValue(it); ok {
			d = stringValue(m["date"])
		} else {
			d = stringValue(it)
		}
		d = strings.TrimSpace(d)
		if d == "" {
			continue
		}
		if _, exists := seen[d]; exists {
			continue
		}
		seen[d] = struct{}{}
		out = append(out, d)
	}
	sort.Strings(out)
	return out
}

func ticketOptionKey(opt model.TicketOption) string {
	return fmt.Sprintf("%d:%d:%d", opt.ProjectID, opt.ScreenID, opt.SKUID)
}

func orderBuyers(buyers []model.TicketBuyer) []map[string]any {
	out := make([]map[string]any, 0, len(buyers))
	for _, b := range buyers {
		m := map[string]any{}
		for k, v := range b.Raw {
			m[k] = v
		}
		m["name"] = b.Name
		m["personal_id"] = b.PersonalID
		if b.ID > 0 {
			m["id"] = b.ID
		}
		if b.Tel != "" {
			m["tel"] = b.Tel
		}
		out = append(out, m)
	}
	return out
}

func orderDeliver(addr *model.TicketAddress) map[string]any {
	if addr == nil {
		return map[string]any{}
	}
	return map[string]any{
		"name":    addr.Name,
		"tel":     addr.Phone,
		"addr_id": addr.ID,
		"addr":    firstNonEmpty(addr.FullAddress, addr.Prov+addr.City+addr.Area+addr.Addr),
	}
}

func normalizeBuyer(raw map[string]any) model.TicketBuyer {
	return model.TicketBuyer{
		ID:         int64Value(raw["id"]),
		Name:       stringValue(raw["name"]),
		PersonalID: stringValue(raw["personal_id"]),
		Tel:        firstNonEmpty(stringValue(raw["tel"]), stringValue(raw["phone"])),
		IDType:     int(int64Value(raw["id_type"])),
		Raw:        raw,
	}
}

func normalizeAddress(raw map[string]any) model.TicketAddress {
	prov := stringValue(raw["prov"])
	city := stringValue(raw["city"])
	area := stringValue(raw["area"])
	addr := stringValue(raw["addr"])
	return model.TicketAddress{
		ID:          int64Value(raw["id"]),
		Name:        stringValue(raw["name"]),
		Phone:       firstNonEmpty(stringValue(raw["phone"]), stringValue(raw["tel"])),
		Prov:        prov,
		City:        city,
		Area:        area,
		Addr:        addr,
		FullAddress: prov + city + area + addr,
	}
}

func createV2Code(resp map[string]any) int64 {
	top, hasTop := optionalCode(resp)
	data, _ := mapValue(resp["data"])
	dc, hasData := optionalCode(data)
	if hasTop && top != 0 {
		return top
	}
	if hasData && dc != 0 {
		return dc
	}
	if hasTop {
		return top
	}
	if hasData {
		return dc
	}
	return 0
}

func createV2Message(resp map[string]any) string {
	data, _ := mapValue(resp["data"])
	return firstNonEmpty(stringValue(resp["msg"]), stringValue(resp["message"]), stringValue(data["msg"]), stringValue(data["message"]))
}

func isCreateSuccess(resp map[string]any, code int64) bool {
	if code != 0 {
		return false
	}
	return !strings.Contains(strings.ToLower(createV2Message(resp)), "defaultbbr")
}

func createV2Error(resp map[string]any, code int64, msg string) error {
	hint := firstNonEmpty(msg, "创建订单失败")
	switch code {
	case 0:
		if strings.Contains(strings.ToLower(msg), "defaultbbr") {
			hint = "createV2 返回 defaultBBR 警告，继续重试"
		}
	case 412:
		hint = "触发风控 412，暂停冷却保护 IP"
	case 429:
		hint = "请求被限流 429"
	case 900001, 900002, 221:
		hint = "请求被软风控阻塞"
	case 80110343:
		hint = "系统拥堵，稍后重试"
	case 100009, 219, 80110430:
		hint = "库存不足"
	case 100041, 80110765:
		hint = "票档暂未开放购买（开售边界），极速补枪"
	case 100044:
		hint = "检测到验证码风控"
	case 100051:
		hint = "订单 token 过期，重新准备"
	case 100079:
		hint = "存在重复订单"
	case 100034:
		data, _ := mapValue(resp["data"])
		if pm := int64Value(data["pay_money"]); pm > 0 {
			hint = fmt.Sprintf("订单金额更新为 %d 分", pm)
		}
	}
	return fmt.Errorf("状态码：%d，提示信息：%s", code, hint)
}

func apiError(resp map[string]any, fallback string) error {
	code, _ := optionalCode(resp)
	msg := firstNonEmpty(createV2Message(resp), fallback)
	return fmt.Errorf("[%d] %s", code, msg)
}

func optionalCode(m map[string]any) (int64, bool) {
	if m == nil {
		return 0, false
	}
	for _, k := range []string{"code", "errno"} {
		if v, ok := m[k]; ok && v != nil {
			return int64Value(v), true
		}
	}
	return 0, false
}

func mapValue(v any) (map[string]any, bool) {
	m, ok := v.(map[string]any)
	return m, ok
}

func anySliceValue(v any) ([]any, bool) {
	s, ok := v.([]any)
	return s, ok
}

func stringValue(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	default:
		return ""
	}
}

func int64Value(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case json.Number:
		i, _ := x.Int64()
		return i
	case string:
		i, _ := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return i
	default:
		return 0
	}
}

func boolValue(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case float64:
		return x != 0
	case int64:
		return x != 0
	case int:
		return x != 0
	case string:
		return x == "1" || strings.EqualFold(x, "true")
	default:
		return false
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func firstPositiveInt(val, fallback int64) int64 {
	if val > 0 {
		return val
	}
	return fallback
}
