package model

import "strings"

const (
	TaskModeRush    = "rush"
	TaskModeRestock = "restock"
	TaskModeHybrid  = "hybrid"

	DurationModeUnlimited = "unlimited"
	DurationModeLimited   = "limited"

	TimeSyncStrategyBilibili = "bilibili"
	TimeSyncStrategyLocal    = "local"

	ProxyGroupTypeStatic = "static"
	ProxyGroupTypeAPI    = "api"

	ProxyProtocolHTTP   = "http"
	ProxyProtocolHTTPS  = "https"
	ProxyProtocolSOCKS5 = "socks5"

	NotificationProviderPushPlus = "pushplus"
	NotificationProviderBark     = "bark"
)

type Health struct {
	Status   string `json:"status"`
	Database string `json:"database"`
	Time     string `json:"time"`
}

type PortTimeSyncStatus struct {
	Synced              bool   `json:"synced"`
	Source              string `json:"source"`
	OffsetMillis        int64  `json:"offsetMillis"`
	MinRTTMillis        int64  `json:"minRttMillis"`
	AverageRTTMillis    int64  `json:"averageRttMillis"`
	AveragedSampleCount int    `json:"averagedSampleCount"`
	TotalSampleCount    int    `json:"totalSampleCount"`
	SyncedAt            string `json:"syncedAt"`
}

type Account struct {
	ID            int64  `json:"id"`
	Name          string `json:"name"`
	CookiePreview string `json:"cookiePreview"`
	HasCookie     bool   `json:"hasCookie"`
	Status        string `json:"status"`
	Note          string `json:"note"`
	CreatedAt     string `json:"createdAt"`
	UpdatedAt     string `json:"updatedAt"`
}

type AccountInput struct {
	Name   string `json:"name"`
	Cookie string `json:"cookie"`
	Note   string `json:"note"`
}

type AccountExportItem struct {
	Name   string `json:"name"`
	Cookie string `json:"cookie"`
	Note   string `json:"note"`
}

type AccountImportInput struct {
	Accounts []AccountExportItem `json:"accounts"`
}

type Notification struct {
	ID        int64             `json:"id"`
	Name      string            `json:"name"`
	Provider  string            `json:"provider"`
	Config    map[string]string `json:"config"`
	Enabled   bool              `json:"enabled"`
	CreatedAt string            `json:"createdAt"`
	UpdatedAt string            `json:"updatedAt"`
}

type NotificationInput struct {
	Name     string            `json:"name"`
	Provider string            `json:"provider"`
	Config   map[string]string `json:"config"`
	Enabled  bool              `json:"enabled"`
}

type ProxyGroup struct {
	ID          int64             `json:"id"`
	Name        string            `json:"name"`
	Type        string            `json:"type"`
	APIProvider string            `json:"apiProvider"`
	APIConfig   map[string]string `json:"apiConfig"`
	NodeCount   int               `json:"nodeCount"`
	CreatedAt   string            `json:"createdAt"`
	UpdatedAt   string            `json:"updatedAt"`
}

type ProxyGroupInput struct {
	Name        string            `json:"name"`
	Type        string            `json:"type"`
	APIProvider string            `json:"apiProvider"`
	APIConfig   map[string]string `json:"apiConfig"`
}

type ProxyNode struct {
	ID              int64  `json:"id"`
	GroupID         int64  `json:"groupId"`
	Name            string `json:"name"`
	Protocol        string `json:"protocol"`
	Host            string `json:"host"`
	Port            int    `json:"port"`
	Username        string `json:"username"`
	Password        string `json:"password"`
	Enabled         bool   `json:"enabled"`
	LastTestStatus  string `json:"lastTestStatus"`
	LastLatencyMs   int64  `json:"lastLatencyMs"`
	LastIPLocation  string `json:"lastIpLocation"`
	LastTestMessage string `json:"lastTestMessage"`
	CreatedAt       string `json:"createdAt"`
	UpdatedAt       string `json:"updatedAt"`
}

type ProxyNodeInput struct {
	Name     string `json:"name"`
	Protocol string `json:"protocol"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Username string `json:"username"`
	Password string `json:"password"`
	Enabled  bool   `json:"enabled"`
}

type TicketBuyer struct {
	ID         int64          `json:"id"`
	Name       string         `json:"name"`
	PersonalID string         `json:"personalId"`
	Tel        string         `json:"tel"`
	IDType     int            `json:"idType"`
	Raw        map[string]any `json:"raw,omitempty"`
}

type TicketAddress struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	Phone       string `json:"phone"`
	Prov        string `json:"prov"`
	City        string `json:"city"`
	Area        string `json:"area"`
	Addr        string `json:"addr"`
	FullAddress string `json:"fullAddress"`
}

type TicketOption struct {
	ProjectID    int64  `json:"projectId"`
	ScreenID     int64  `json:"screenId"`
	SKUID        int64  `json:"skuId"`
	ScreenName   string `json:"screenName"`
	TicketLevel  string `json:"ticketLevel"`
	Display      string `json:"display"`
	Price        int64  `json:"price"`
	SaleStart    string `json:"saleStart"`
	SaleStatus   string `json:"saleStatus"`
	Purchasable  bool   `json:"purchasable"`
	LinkID       int64  `json:"linkId"`
	IsHotProject bool   `json:"isHotProject"`
	ProjectType  int    `json:"projectType"`
}

type TicketProject struct {
	ProjectID    int64          `json:"projectId"`
	ProjectName  string         `json:"projectName"`
	ProjectType  int            `json:"projectType"`
	IsHotProject bool           `json:"isHotProject"`
	SalesDates   []string       `json:"salesDates"`
	Options      []TicketOption `json:"options"`
}

type TicketAccountContext struct {
	Buyers    []TicketBuyer   `json:"buyers"`
	Addresses []TicketAddress `json:"addresses"`
}

type Task struct {
	ID                    int64          `json:"id"`
	Name                  string         `json:"name"`
	AccountID             int64          `json:"accountId"`
	AccountName           string         `json:"accountName"`
	TaskMode              string         `json:"taskMode"`
	DurationMode          string         `json:"durationMode"`
	TimeSyncStrategy      string         `json:"timeSyncStrategy"`
	ProjectID             int64          `json:"projectId"`
	ProjectName           string         `json:"projectName"`
	ProjectType           int            `json:"projectType"`
	IsHotProject          bool           `json:"isHotProject"`
	ScreenID              int64          `json:"screenId"`
	SKUID                 int64          `json:"skuId"`
	SessionName           string         `json:"sessionName"`
	TicketLevel           string         `json:"ticketLevel"`
	TicketDisplay         string         `json:"ticketDisplay"`
	TicketPrice           int64          `json:"ticketPrice"`
	SaleStart             string         `json:"saleStart"`
	SaleStatus            string         `json:"saleStatus"`
	LinkID                int64          `json:"linkId"`
	SelectedTickets       []TicketOption `json:"selectedTickets"`
	Quantity              int            `json:"quantity"`
	OrderType             int            `json:"orderType"`
	PayMoney              int64          `json:"payMoney"`
	BuyerInfo             []TicketBuyer  `json:"buyerInfo"`
	Buyer                 string         `json:"buyer"`
	Tel                   string         `json:"tel"`
	Phone                 string         `json:"phone"`
	DeliverInfo           *TicketAddress `json:"deliverInfo"`
	PollIntervalMillis    int            `json:"pollIntervalMillis"`
	SwitchToRestockSec    int            `json:"switchToRestockSec"`
	EndAt                 string         `json:"endAt"`
	ProxyGroupID          int64          `json:"proxyGroupId"`
	StopSiblingsOnSuccess bool           `json:"stopSiblingsOnSuccess"`
	Status                string         `json:"status"`
	LastMessage           string         `json:"lastMessage"`
	OrderID               string         `json:"orderId"`
	PaymentURL            string         `json:"paymentUrl"`
	PaymentQRImageDataURL string         `json:"paymentQrImageDataUrl"`
	EgressLabel           string         `json:"egressLabel"`
	CooldownRemainingSec  int            `json:"cooldownRemainingSec"`
	LastCheckedAt         string         `json:"lastCheckedAt"`
	TimeOffsetMillis      int64          `json:"timeOffsetMillis"`
	CreatedAt             string         `json:"createdAt"`
	UpdatedAt             string         `json:"updatedAt"`
}

type TaskInput struct {
	Name                  string         `json:"name"`
	AccountID             int64          `json:"accountId"`
	TaskMode              string         `json:"taskMode"`
	DurationMode          string         `json:"durationMode"`
	TimeSyncStrategy      string         `json:"timeSyncStrategy"`
	ProjectID             int64          `json:"projectId"`
	ProjectName           string         `json:"projectName"`
	ProjectType           int            `json:"projectType"`
	IsHotProject          bool           `json:"isHotProject"`
	ScreenID              int64          `json:"screenId"`
	SKUID                 int64          `json:"skuId"`
	SessionName           string         `json:"sessionName"`
	TicketLevel           string         `json:"ticketLevel"`
	TicketDisplay         string         `json:"ticketDisplay"`
	TicketPrice           int64          `json:"ticketPrice"`
	SaleStart             string         `json:"saleStart"`
	SaleStatus            string         `json:"saleStatus"`
	LinkID                int64          `json:"linkId"`
	SelectedTickets       []TicketOption `json:"selectedTickets"`
	Quantity              int            `json:"quantity"`
	OrderType             int            `json:"orderType"`
	PayMoney              int64          `json:"payMoney"`
	BuyerInfo             []TicketBuyer  `json:"buyerInfo"`
	Buyer                 string         `json:"buyer"`
	Tel                   string         `json:"tel"`
	Phone                 string         `json:"phone"`
	DeliverInfo           *TicketAddress `json:"deliverInfo"`
	PollIntervalMillis    int            `json:"pollIntervalMillis"`
	SwitchToRestockSec    int            `json:"switchToRestockSec"`
	EndAt                 string         `json:"endAt"`
	ProxyGroupID          int64          `json:"proxyGroupId"`
	StopSiblingsOnSuccess bool           `json:"stopSiblingsOnSuccess"`
}

type TaskRuntimeUpdate struct {
	Status                string
	LastMessage           string
	OrderID               string
	PaymentURL            string
	PaymentQRImageDataURL string
	LastCheckedAt         string
	TimeOffsetMillis      *int64
}

type TaskLog struct {
	ID        int64  `json:"id"`
	TaskID    int64  `json:"taskId"`
	Level     string `json:"level"`
	Message   string `json:"message"`
	CreatedAt string `json:"createdAt"`
}

type EventSnapshot struct {
	Tasks     []Task             `json:"tasks"`
	Logs      []TaskLog          `json:"logs"`
	TimeSync  PortTimeSyncStatus `json:"timeSync"`
}

func NormalizeTaskMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case TaskModeRestock:
		return TaskModeRestock
	case TaskModeHybrid:
		return TaskModeHybrid
	default:
		return TaskModeRush
	}
}

func NormalizeDurationMode(mode string) string {
	if strings.ToLower(strings.TrimSpace(mode)) == DurationModeLimited {
		return DurationModeLimited
	}
	return DurationModeUnlimited
}

func NormalizeTimeSyncStrategy(strategy string) string {
	if strings.ToLower(strings.TrimSpace(strategy)) == TimeSyncStrategyLocal {
		return TimeSyncStrategyLocal
	}
	return TimeSyncStrategyBilibili
}

func NormalizeProxyProtocol(protocol string) string {
	switch strings.ToLower(strings.TrimSpace(protocol)) {
	case ProxyProtocolHTTPS:
		return ProxyProtocolHTTPS
	case ProxyProtocolSOCKS5:
		return ProxyProtocolSOCKS5
	default:
		return ProxyProtocolHTTP
	}
}

func NormalizeNotificationProvider(provider string) string {
	if strings.ToLower(strings.TrimSpace(provider)) == NotificationProviderBark {
		return NotificationProviderBark
	}
	return NotificationProviderPushPlus
}
