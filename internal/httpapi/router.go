package httpapi

import (
	"context"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/fdcs99/biligo-lite/internal/biliauth"
	"github.com/fdcs99/biligo-lite/internal/biliticket"
	"github.com/fdcs99/biligo-lite/internal/events"
	"github.com/fdcs99/biligo-lite/internal/model"
	"github.com/fdcs99/biligo-lite/internal/notify"
	proxynet "github.com/fdcs99/biligo-lite/internal/proxy"
	"github.com/fdcs99/biligo-lite/internal/runner"
	"github.com/fdcs99/biligo-lite/internal/store"
	"github.com/gin-gonic/gin"
)

type Runtime struct {
	Router *gin.Engine
	Runner *runner.Manager
}

type Handler struct {
	store  *store.Store
	auth   *biliauth.Client
	ticket *biliticket.Client
	hub    *events.Hub
	runner *runner.Manager
	notify notify.Sender
}

func NewRuntime(st *store.Store, webFS fs.FS) Runtime {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery(), localOnly())

	hub := events.NewHub()
	ticket := biliticket.NewClient(nil)
	sender := notify.NewHTTPSender(nil)
	mgr := runner.NewManager(st, ticket, hub)
	mgr.SetNotifier(notify.NewService(st, sender, hub))

	h := &Handler{
		store:  st,
		auth:   biliauth.NewClient(nil),
		ticket: ticket,
		hub:    hub,
		runner: mgr,
		notify: sender,
	}

	api := r.Group("/api")
	{
		api.GET("/health", h.health)
		api.GET("/time-sync", h.getTimeSync)
		api.POST("/time-sync", h.postTimeSync)
		api.GET("/events", h.events)

		api.POST("/auth/qr/start", h.qrStart)
		api.POST("/auth/qr/poll", h.qrPoll)
		api.POST("/auth/cookie-login", h.cookieLogin)

		api.GET("/accounts", h.listAccounts)
		api.POST("/accounts", h.createAccount)
		api.PUT("/accounts/:id", h.updateAccount)
		api.DELETE("/accounts/:id", h.deleteAccount)
		api.GET("/accounts/:id/cookie", h.getAccountCookie)
		api.POST("/accounts/:id/verify", h.verifyAccount)
		api.POST("/accounts/import", h.importAccounts)
		api.POST("/accounts/export", h.exportAccounts)

		api.GET("/proxy-groups", h.listProxyGroups)
		api.POST("/proxy-groups", h.createProxyGroup)
		api.PUT("/proxy-groups/:id", h.updateProxyGroup)
		api.DELETE("/proxy-groups/:id", h.deleteProxyGroup)
		api.GET("/proxy-groups/:id/nodes", h.listProxyNodes)
		api.POST("/proxy-groups/:id/nodes", h.createProxyNode)
		api.DELETE("/proxy-nodes/:id", h.deleteProxyNode)
		api.POST("/proxy-groups/:id/pull", h.pullProxyGroup)
		api.POST("/proxy-groups/:id/test", h.testProxyGroup)

		api.GET("/notifications", h.listNotifications)
		api.POST("/notifications", h.createNotification)
		api.PUT("/notifications/:id", h.updateNotification)
		api.DELETE("/notifications/:id", h.deleteNotification)
		api.POST("/notifications/:id/test", h.testNotification)
		api.POST("/notifications/:id/enable", h.setNotificationEnabled(true))
		api.POST("/notifications/:id/disable", h.setNotificationEnabled(false))

		api.POST("/ticket-projects/fetch", h.fetchProject)
		api.POST("/ticket-projects/account-context", h.fetchAccountContext)

		api.GET("/tasks", h.listTasks)
		api.POST("/tasks", h.createTask)
		api.PUT("/tasks/:id", h.updateTask)
		api.DELETE("/tasks/:id", h.deleteTask)
		api.POST("/tasks/:id/dispatch", h.dispatchTask)
		api.POST("/tasks/:id/pause", h.pauseTask)
		api.POST("/tasks/dispatch-all", h.dispatchAllTasks)
		api.POST("/tasks/pause-all", h.pauseAllTasks)

		api.GET("/logs", h.listLogs)
	}

	if webFS != nil {
		serveIndex := func(c *gin.Context) {
			data, err := fs.ReadFile(webFS, "index.html")
			if err != nil {
				c.String(http.StatusInternalServerError, "index.html missing")
				return
			}
			c.Data(http.StatusOK, "text/html; charset=utf-8", data)
		}
		r.GET("/", serveIndex)
		r.NoRoute(func(c *gin.Context) {
			if c.Request.URL.Path == "/api" || strings.HasPrefix(c.Request.URL.Path, "/api/") {
				c.JSON(http.StatusNotFound, gin.H{"error": "接口不存在"})
				return
			}
			name := strings.TrimPrefix(path.Clean(c.Request.URL.Path), "/")
			if name != "" && name != "." {
				if info, err := fs.Stat(webFS, name); err == nil && !info.IsDir() {
					c.FileFromFS(name, http.FS(webFS))
					return
				}
			}
			serveIndex(c)
		})
	}

	return Runtime{Router: r, Runner: mgr}
}

func localOnly() gin.HandlerFunc {
	return func(c *gin.Context) {
		host := c.Request.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if host != "127.0.0.1" && host != "localhost" && host != "::1" {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		origin := c.GetHeader("Origin")
		if origin != "" && origin != "http://"+c.Request.Host {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		c.Header("X-Frame-Options", "DENY")
		c.Next()
	}
}

func parseID(c *gin.Context) (int64, bool) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "无效 ID"})
		return 0, false
	}
	return id, true
}

func (h *Handler) health(c *gin.Context) {
	st := model.Health{Status: "ok", Database: "ok", Time: time.Now().Format(time.RFC3339)}
	if err := h.store.Ping(c.Request.Context()); err != nil {
		st.Status = "error"
		st.Database = err.Error()
		c.JSON(http.StatusServiceUnavailable, st)
		return
	}
	c.JSON(http.StatusOK, st)
}

func (h *Handler) getTimeSync(c *gin.Context) {
	c.JSON(http.StatusOK, h.runner.ClockStatus())
}

func (h *Handler) postTimeSync(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 8*time.Second)
	defer cancel()
	st, err := h.runner.SyncClock(ctx)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": "校时失败：" + err.Error()})
		return
	}
	c.JSON(http.StatusOK, st)
}

func (h *Handler) events(c *gin.Context) {
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	id, ch := h.hub.Subscribe()
	defer h.hub.Unsubscribe(id)

	tasks, _ := h.store.ListTasks(c.Request.Context())
	tasks = h.runner.EnrichTasks(tasks)
	logs := h.mergedLogs(c.Request.Context(), 0, 150)
	writeSSE(c, "snapshot", model.EventSnapshot{Tasks: tasks, Logs: logs, TimeSync: h.runner.ClockStatus()})

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.Request.Context().Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			_, _ = fmt.Fprintf(c.Writer, "event: %s\ndata: %s\n\n", ev.Name, ev.Data)
			c.Writer.Flush()
		case <-ticker.C:
			_, _ = fmt.Fprint(c.Writer, ": keepalive\n\n")
			c.Writer.Flush()
		}
	}
}

func writeSSE(c *gin.Context, name string, payload any) {
	c.SSEvent(name, payload)
	c.Writer.Flush()
}

func (h *Handler) mergedLogs(ctx context.Context, taskID int64, limit int) []model.TaskLog {
	mem := h.runner.RecentLogs(taskID, limit)
	db, _ := h.store.ListTaskLogs(ctx, taskID, limit)
	out := make([]model.TaskLog, 0, len(mem)+len(db))
	out = append(out, mem...)
	out = append(out, db...)
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

// ===== Auth & Accounts =====

func (h *Handler) qrStart(c *gin.Context) {
	res, err := h.auth.StartQRLogin(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"ok":               res.OK,
		"loginUrl":         res.LoginURL,
		"qrcodeKey":        res.QRCodeKey,
		"qrImageDataUrl":   res.QRImageDataURL,
		"expiresInSeconds": res.ExpiresInSeconds,
	})
}

func (h *Handler) qrPoll(c *gin.Context) {
	var body struct {
		QRCodeKey   string `json:"qrcodeKey"`
		AccountName string `json:"accountName"`
		Note        string `json:"note"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	res, err := h.auth.PollQRLogin(c.Request.Context(), body.QRCodeKey)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	var saved *model.Account
	if res.Status == "confirmed" && strings.TrimSpace(res.Cookie) != "" {
		name := strings.TrimSpace(body.AccountName)
		if name == "" {
			name = strings.TrimSpace(res.Username)
		}
		if name == "" {
			name = "扫码账号"
		}
		acc, err := h.store.CreateAccount(c.Request.Context(), model.AccountInput{
			Name: name, Cookie: res.Cookie, Note: body.Note,
		})
		if err == nil {
			saved = &acc
		}
	}
	c.JSON(http.StatusOK, gin.H{
		"ok": res.OK, "status": res.Status, "message": res.Message,
		"code": res.Code, "username": res.Username, "account": saved,
	})
}

func (h *Handler) cookieLogin(c *gin.Context) {
	var body struct {
		Name   string `json:"name"`
		Cookie string `json:"cookie"`
		Note   string `json:"note"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	username, loggedIn, err := h.auth.VerifyCookie(c.Request.Context(), body.Cookie)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	if !loggedIn {
		c.JSON(http.StatusOK, gin.H{"ok": false, "loggedIn": false, "message": "Cookie 已失效或未登录"})
		return
	}
	name := strings.TrimSpace(body.Name)
	if name == "" {
		name = strings.TrimSpace(username)
	}
	if name == "" {
		name = "Cookie账号"
	}
	acc, err := h.store.CreateAccount(c.Request.Context(), model.AccountInput{Name: name, Cookie: body.Cookie, Note: body.Note})
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true, "loggedIn": true, "username": username, "message": "Cookie 校验通过", "account": acc})
}

func (h *Handler) listAccounts(c *gin.Context) {
	items, err := h.store.ListAccounts(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, items)
}

func (h *Handler) createAccount(c *gin.Context) {
	var in model.AccountInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	item, err := h.store.CreateAccount(c.Request.Context(), in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, item)
}

func (h *Handler) updateAccount(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	var in model.AccountInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	item, err := h.store.UpdateAccount(c.Request.Context(), id, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, item)
}

func (h *Handler) deleteAccount(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	if err := h.store.DeleteAccount(c.Request.Context(), id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *Handler) getAccountCookie(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	acc, cookie, err := h.store.GetAccountCookie(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "账号不存在"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"accountId": acc.ID, "cookie": cookie, "cookiePreview": acc.CookiePreview})
}

func (h *Handler) verifyAccount(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	acc, cookie, err := h.store.GetAccountCookie(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "账号不存在"})
		return
	}
	username, loggedIn, err := h.auth.VerifyCookie(c.Request.Context(), cookie)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	status := "invalid"
	msg := "Cookie 已失效"
	if loggedIn {
		status = "active"
		msg = "Cookie 有效"
	}
	_ = h.store.UpdateAccountStatus(c.Request.Context(), id, status)
	acc.Status = status
	c.JSON(http.StatusOK, gin.H{"ok": loggedIn, "loggedIn": loggedIn, "username": username, "message": msg, "account": acc})
}

func (h *Handler) importAccounts(c *gin.Context) {
	var in model.AccountImportInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	imported := make([]model.Account, 0, len(in.Accounts))
	for _, item := range in.Accounts {
		if strings.TrimSpace(item.Name) == "" && strings.TrimSpace(item.Cookie) == "" {
			continue
		}
		name := strings.TrimSpace(item.Name)
		if name == "" {
			name = "导入账号"
		}
		if acc, err := h.store.CreateAccount(c.Request.Context(), model.AccountInput{Name: name, Cookie: item.Cookie, Note: item.Note}); err == nil {
			imported = append(imported, acc)
		}
	}
	c.JSON(http.StatusCreated, gin.H{"imported": len(imported), "accounts": imported})
}

func (h *Handler) exportAccounts(c *gin.Context) {
	var body struct {
		AccountIDs []int64 `json:"accountIds"`
	}
	_ = c.ShouldBindJSON(&body)
	all, err := h.store.ListAccounts(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	filter := map[int64]bool{}
	for _, id := range body.AccountIDs {
		filter[id] = true
	}
	items := make([]model.AccountExportItem, 0, len(all))
	for _, a := range all {
		if len(filter) > 0 && !filter[a.ID] {
			continue
		}
		_, cookie, err := h.store.GetAccountCookie(c.Request.Context(), a.ID)
		if err != nil {
			continue
		}
		items = append(items, model.AccountExportItem{Name: a.Name, Cookie: cookie, Note: a.Note})
	}
	c.JSON(http.StatusOK, gin.H{"version": 1, "exportedAt": time.Now().Format(time.RFC3339), "accounts": items})
}

// ===== Proxy Groups & Nodes (Qingguo + Static) =====

func (h *Handler) listProxyGroups(c *gin.Context) {
	items, err := h.store.ListProxyGroups(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, items)
}

func (h *Handler) createProxyGroup(c *gin.Context) {
	var in model.ProxyGroupInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	g, err := h.store.CreateProxyGroup(c.Request.Context(), in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, g)
}

func (h *Handler) updateProxyGroup(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	var in model.ProxyGroupInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	g, err := h.store.UpdateProxyGroup(c.Request.Context(), id, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, g)
}

func (h *Handler) deleteProxyGroup(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	if err := h.store.DeleteProxyGroup(c.Request.Context(), id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *Handler) listProxyNodes(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	items, err := h.store.ListProxyNodes(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, items)
}

func (h *Handler) createProxyNode(c *gin.Context) {
	groupID, ok := parseID(c)
	if !ok {
		return
	}
	var in model.ProxyNodeInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	n, err := h.store.CreateProxyNode(c.Request.Context(), groupID, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, n)
}

func (h *Handler) deleteProxyNode(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	_ = h.store.DeleteProxyNode(c.Request.Context(), id)
	c.Status(http.StatusNoContent)
}

func (h *Handler) pullProxyGroup(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	group, err := h.store.GetProxyGroup(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "代理组不存在"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()
	nodes, err := proxynet.PullQingguo(ctx, group)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	saved, err := h.store.ReplaceProxyNodes(c.Request.Context(), id, nodes)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	group.NodeCount = len(saved)
	c.JSON(http.StatusOK, gin.H{"group": group, "nodes": saved})
}

func (h *Handler) testProxyGroup(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	nodes, err := h.store.ListProxyNodes(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	for _, n := range nodes {
		tCtx, cancel := context.WithTimeout(c.Request.Context(), 6*time.Second)
		res, err := proxynet.TestNode(tCtx, n)
		cancel()
		if err != nil {
			_ = h.store.UpdateProxyNodeTest(c.Request.Context(), n.ID, "failed", 0, "", err.Error())
		} else {
			_ = h.store.UpdateProxyNodeTest(c.Request.Context(), n.ID, "ok", res.LatencyMillis, res.IPLocation, "ok")
		}
	}
	updated, _ := h.store.ListProxyNodes(c.Request.Context(), id)
	c.JSON(http.StatusOK, updated)
}

// ===== Notifications =====

func (h *Handler) listNotifications(c *gin.Context) {
	items, err := h.store.ListNotifications(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, items)
}

func (h *Handler) createNotification(c *gin.Context) {
	var in model.NotificationInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	n, err := h.store.CreateNotification(c.Request.Context(), in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, n)
}

func (h *Handler) updateNotification(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	var in model.NotificationInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	n, err := h.store.UpdateNotification(c.Request.Context(), id, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, n)
}

func (h *Handler) deleteNotification(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	_ = h.store.DeleteNotification(c.Request.Context(), id)
	c.Status(http.StatusNoContent)
}

func (h *Handler) setNotificationEnabled(enabled bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, ok := parseID(c)
		if !ok {
			return
		}
		n, err := h.store.SetNotificationEnabled(c.Request.Context(), id, enabled)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, n)
	}
}

func (h *Handler) testNotification(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	n, err := h.store.GetNotification(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "通知不存在"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 6*time.Second)
	defer cancel()
	if err := h.notify.Send(ctx, n, "Biligo Lite 测试通知", "推送通道连接正常！"); err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// ===== Projects & Tasks =====

func (h *Handler) fetchProject(c *gin.Context) {
	var body struct {
		AccountID    int64  `json:"accountId"`
		ProjectInput string `json:"projectInput"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	cookie := ""
	if body.AccountID > 0 {
		_, cookie, _ = h.store.GetAccountCookie(c.Request.Context(), body.AccountID)
	}
	p, err := h.ticket.FetchProject(c.Request.Context(), body.ProjectInput, cookie)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, p)
}

func (h *Handler) fetchAccountContext(c *gin.Context) {
	var body struct {
		AccountID int64 `json:"accountId"`
		ProjectID int64 `json:"projectId"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	_, cookie, err := h.store.GetAccountCookie(c.Request.Context(), body.AccountID)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "账号不存在"})
		return
	}
	ctxData, err := h.ticket.FetchAccountContext(c.Request.Context(), body.ProjectID, cookie)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, ctxData)
}

func (h *Handler) listTasks(c *gin.Context) {
	items, err := h.store.ListTasks(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, h.runner.EnrichTasks(items))
}

func (h *Handler) createTask(c *gin.Context) {
	var in model.TaskInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	t, err := h.store.CreateTask(c.Request.Context(), in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, t)
}

func (h *Handler) updateTask(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	var in model.TaskInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	t, err := h.store.UpdateTask(c.Request.Context(), id, in)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, t)
}

func (h *Handler) deleteTask(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	_, _ = h.runner.Pause(c.Request.Context(), id)
	_ = h.store.DeleteTask(c.Request.Context(), id)
	c.Status(http.StatusNoContent)
}

func (h *Handler) dispatchTask(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	t, err := h.runner.Dispatch(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, t)
}

func (h *Handler) pauseTask(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	t, err := h.runner.Pause(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, t)
}

func (h *Handler) dispatchAllTasks(c *gin.Context) {
	started, errs := h.runner.DispatchAll(c.Request.Context())
	c.JSON(http.StatusOK, gin.H{"started": started, "errors": errs})
}

func (h *Handler) pauseAllTasks(c *gin.Context) {
	stopped := h.runner.PauseAll(c.Request.Context())
	c.JSON(http.StatusOK, gin.H{"stopped": stopped})
}

func (h *Handler) listLogs(c *gin.Context) {
	var taskID int64
	if raw := strings.TrimSpace(c.Query("task_id")); raw != "" {
		taskID, _ = strconv.ParseInt(raw, 10, 64)
	}
	c.JSON(http.StatusOK, h.mergedLogs(c.Request.Context(), taskID, 200))
}
