package biliauth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultSPIURL          = "https://api.bilibili.com/x/frontend/finger/spi"
	defaultGenWebTicketURL = "https://api.bilibili.com/bapis/bilibili.api.ticket.v1.Ticket/GenWebTicket"

	biliTicketKeyID       = "ec02"
	biliTicketHMACKey     = "XgwSnGZ1p"
	biliTicketDefaultTTL  = int64(259200) // 3 days
	biliTicketRefreshLead = 6 * time.Hour
	enrichStepTimeout     = 2 * time.Second

	chrome126SecChUA = `"Not/A)Brand";v="8", "Chromium";v="126", "Google Chrome";v="126"`
)

type cookieEntry struct {
	Name  string
	Value string
}

type orderedCookieJar struct {
	entries []cookieEntry
	index   map[string]int
}

func parseOrderedCookies(raw string) *orderedCookieJar {
	normalized := NormalizeCookieHeader(raw)
	jar := &orderedCookieJar{
		entries: make([]cookieEntry, 0, 12),
		index:   make(map[string]int, 12),
	}
	if normalized == "" {
		return jar
	}
	for _, part := range strings.Split(normalized, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, val, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		name = strings.TrimSpace(name)
		val = strings.TrimSpace(val)
		if name == "" {
			continue
		}
		if idx, exists := jar.index[name]; exists {
			jar.entries[idx].Value = val
			continue
		}
		jar.index[name] = len(jar.entries)
		jar.entries = append(jar.entries, cookieEntry{Name: name, Value: val})
	}
	return jar
}

func (j *orderedCookieJar) Get(name string) string {
	if j == nil {
		return ""
	}
	idx, ok := j.index[name]
	if !ok || idx < 0 || idx >= len(j.entries) {
		return ""
	}
	return j.entries[idx].Value
}

func (j *orderedCookieJar) Set(name string, value string) bool {
	name = strings.TrimSpace(name)
	value = strings.TrimSpace(value)
	if j == nil || name == "" || value == "" {
		return false
	}
	if idx, ok := j.index[name]; ok {
		if j.entries[idx].Value == value {
			return false
		}
		j.entries[idx].Value = value
		return true
	}
	j.index[name] = len(j.entries)
	j.entries = append(j.entries, cookieEntry{Name: name, Value: value})
	return true
}

func (j *orderedCookieJar) Header() string {
	if j == nil || len(j.entries) == 0 {
		return ""
	}
	parts := make([]string, 0, len(j.entries))
	for _, entry := range j.entries {
		if entry.Name == "" || entry.Value == "" {
			continue
		}
		parts = append(parts, entry.Name+"="+entry.Value)
	}
	return strings.Join(parts, "; ")
}

// NeedsBrowserCookieEnrichment checks whether a logged-in Bilibili session
// cookie is missing official browser device identifiers (buvid3/buvid4) or a
// valid Web security ticket (bili_ticket with >6h remaining validity).
func NeedsBrowserCookieEnrichment(cookie string, now time.Time) (needBuvid bool, needTicket bool) {
	jar := parseOrderedCookies(cookie)
	if jar.Get("SESSDATA") == "" {
		return false, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	needBuvid = jar.Get("buvid3") == "" || jar.Get("buvid4") == ""
	needTicket = needsBiliTicketRefresh(jar, now)
	return needBuvid, needTicket
}

func needsBiliTicketRefresh(jar *orderedCookieJar, now time.Time) bool {
	ticket := jar.Get("bili_ticket")
	if ticket == "" {
		return true
	}
	leadSeconds := int64(biliTicketRefreshLead.Seconds())
	if rawExpires := jar.Get("bili_ticket_expires"); rawExpires != "" {
		if expiresUnix, err := strconv.ParseInt(rawExpires, 10, 64); err == nil && expiresUnix > 0 {
			return expiresUnix-now.Unix() <= leadSeconds
		}
	}
	if jwtExp := parseBiliTicketJWTExp(ticket); jwtExp > 0 {
		return jwtExp-now.Unix() <= leadSeconds
	}
	return false
}

func parseBiliTicketJWTExp(ticket string) int64 {
	parts := strings.Split(strings.TrimSpace(ticket), ".")
	if len(parts) != 3 || parts[1] == "" {
		return 0
	}
	decoded, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return 0
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(decoded, &claims); err != nil {
		return 0
	}
	return claims.Exp
}

func computeBiliTicketHexSign(ts string) string {
	mac := hmac.New(sha256.New, []byte(biliTicketHMACKey))
	_, _ = mac.Write([]byte("ts" + ts))
	return hex.EncodeToString(mac.Sum(nil))
}

// EnrichBrowserCookie fetches missing official browser session cookies
// (buvid3/buvid4 from /x/frontend/finger/spi and bili_ticket from GenWebTicket)
// without overwriting existing valid fields. Any network or upstream error
// fails open and returns the original cookie unchanged.
func (c *Client) EnrichBrowserCookie(ctx context.Context, cookie string) (string, bool) {
	if c == nil {
		return EnrichBrowserCookieWithHTTPClient(ctx, nil, cookie)
	}
	return c.enrichBrowserCookie(ctx, c.httpClient, cookie)
}

// EnrichBrowserCookieWithHTTPClient runs official browser session cookie
// enrichment using a caller-supplied transport (such as a task proxy client),
// stripping any shared CookieJar so multi-account sessions remain isolated.
func EnrichBrowserCookieWithHTTPClient(ctx context.Context, httpClient *http.Client, cookie string) (string, bool) {
	client := NewClient(isolatedHTTPClient(httpClient))
	return client.enrichBrowserCookie(ctx, client.httpClient, cookie)
}

func isolatedHTTPClient(httpClient *http.Client) *http.Client {
	if httpClient == nil {
		return &http.Client{Timeout: 5 * time.Second}
	}
	clone := *httpClient
	clone.Jar = nil
	if clone.Timeout <= 0 || clone.Timeout > 10*time.Second {
		clone.Timeout = 5 * time.Second
	}
	return &clone
}

func (c *Client) enrichBrowserCookie(ctx context.Context, httpClient *http.Client, cookie string) (string, bool) {
	normalized := NormalizeCookieHeader(cookie)
	if normalized == "" {
		return "", false
	}
	now := c.now()
	jar := parseOrderedCookies(normalized)
	if jar.Get("SESSDATA") == "" {
		return normalized, false
	}

	needBuvid := jar.Get("buvid3") == "" || jar.Get("buvid4") == ""
	needTicket := needsBiliTicketRefresh(jar, now)
	if !needBuvid && !needTicket {
		return normalized, false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	httpClient = isolatedHTTPClient(httpClient)

	changed := false
	if needBuvid && strings.TrimSpace(c.spiURL) != "" {
		stepCtx, cancel := context.WithTimeout(ctx, enrichStepTimeout)
		b3, b4, err := fetchOfficialSPIBuvid(stepCtx, httpClient, c.spiURL, jar.Header())
		cancel()
		if err == nil {
			addedB3 := false
			if jar.Get("buvid3") == "" && b3 != "" {
				if jar.Set("buvid3", b3) {
					changed = true
					addedB3 = true
				}
			}
			if jar.Get("buvid4") == "" && b4 != "" {
				if jar.Set("buvid4", b4) {
					changed = true
				}
			}
			if (addedB3 || jar.Get("b_nut") == "") && jar.Get("buvid3") != "" && jar.Get("b_nut") == "" {
				if jar.Set("b_nut", strconv.FormatInt(now.Unix(), 10)) {
					changed = true
				}
			}
		}
	}

	if needTicket && strings.TrimSpace(c.genTicketURL) != "" {
		stepCtx, cancel := context.WithTimeout(ctx, enrichStepTimeout)
		ticket, expiresUnix, err := fetchOfficialGenWebTicket(stepCtx, httpClient, c.genTicketURL, jar.Header(), jar.Get("bili_jct"), now)
		cancel()
		if err == nil && ticket != "" {
			if jar.Set("bili_ticket", ticket) {
				changed = true
			}
			if expiresUnix > 0 {
				if jar.Set("bili_ticket_expires", strconv.FormatInt(expiresUnix, 10)) {
					changed = true
				}
			}
		}
	}

	if !changed {
		return normalized, false
	}
	return jar.Header(), true
}

func fetchOfficialSPIBuvid(ctx context.Context, httpClient *http.Client, endpoint string, cookie string) (string, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", "", err
	}
	setOfficialBrowserHeaders(req, cookie)

	resp, err := httpClient.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", "", fmt.Errorf("spi 接口返回状态码 %d", resp.StatusCode)
	}
	var payload spiPayload
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", "", err
	}
	if payload.Code != 0 {
		return "", "", fmt.Errorf("spi 接口返回错误码 %d", payload.Code)
	}
	return strings.TrimSpace(payload.Data.B3), strings.TrimSpace(payload.Data.B4), nil
}

func fetchOfficialGenWebTicket(ctx context.Context, httpClient *http.Client, endpoint string, cookie string, csrf string, now time.Time) (string, int64, error) {
	ts := strconv.FormatInt(now.Unix(), 10)
	query := url.Values{}
	query.Set("key_id", biliTicketKeyID)
	query.Set("hexsign", computeBiliTicketHexSign(ts))
	query.Set("context[ts]", ts)
	query.Set("csrf", strings.TrimSpace(csrf))

	separator := "?"
	if strings.Contains(endpoint, "?") {
		separator = "&"
	}
	fullURL := endpoint + separator + query.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fullURL, nil)
	if err != nil {
		return "", 0, err
	}
	setOfficialBrowserHeaders(req, cookie)

	resp, err := httpClient.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", 0, fmt.Errorf("GenWebTicket 接口返回状态码 %d", resp.StatusCode)
	}
	var payload genWebTicketPayload
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", 0, err
	}
	if payload.Code != 0 {
		return "", 0, fmt.Errorf("GenWebTicket 接口返回错误码 %d", payload.Code)
	}
	ticket := strings.TrimSpace(payload.Data.Ticket)
	if ticket == "" {
		return "", 0, fmt.Errorf("GenWebTicket 响应缺少 ticket")
	}
	createdAt := payload.Data.CreatedAt
	if createdAt <= 0 {
		createdAt = now.Unix()
	}
	ttl := payload.Data.TTL
	if ttl <= 0 {
		ttl = biliTicketDefaultTTL
	}
	return ticket, createdAt + ttl, nil
}

func setOfficialBrowserHeaders(req *http.Request, cookie string) {
	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Accept-Language", "zh-CN,zh;q=0.9")
	req.Header.Set("Origin", "https://www.bilibili.com")
	req.Header.Set("Referer", "https://www.bilibili.com/")
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Sec-Ch-Ua", chrome126SecChUA)
	req.Header.Set("Sec-Ch-Ua-Mobile", "?0")
	req.Header.Set("Sec-Ch-Ua-Platform", `"Windows"`)
	req.Header.Set("Sec-Fetch-Dest", "empty")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Site", "same-site")
	if strings.TrimSpace(cookie) != "" {
		req.Header.Set("Cookie", cookie)
	}
}

type spiPayload struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		B3 string `json:"b_3"`
		B4 string `json:"b_4"`
	} `json:"data"`
}

type genWebTicketPayload struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		Ticket    string `json:"ticket"`
		CreatedAt int64  `json:"created_at"`
		TTL       int64  `json:"ttl"`
	} `json:"data"`
}
