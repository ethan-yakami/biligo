package runner

import (
	"math/rand"
	"net/http"
	"strings"
	"time"

	"github.com/fdcs99/biligo-lite/internal/biliticket"
)

type orderAction int

const (
	actionRetrySameToken orderAction = iota
	actionRePrepare
	actionDuplicateStop
	actionUpdatePayMoney
	actionNotOpenFastRetry
	actionStockMiss
	actionSoftBlock
	actionRateLimit
	actionRisk412
	actionTicketUnavailable
	actionHardStop
)

type errorDecision struct {
	action        orderAction
	wait          time.Duration
	retryAfter    time.Duration
	updateMoney   int64
	reachedHTTP200 bool
	reason        string
}

const (
	notOpenRetryWait     = 50 * time.Millisecond
	shield5sWait         = 4800 * time.Millisecond
	openingSoftBlockBase = 240 * time.Millisecond
	openingSoftBlockMin  = 150 * time.Millisecond
	softBlockStep1       = 600 * time.Millisecond
	softBlockStep2       = 1200 * time.Millisecond
	softBlockStep3       = 2000 * time.Millisecond
	openingRetryAfterCap = 5 * time.Second
	restockRetryAfterCap = 10 * time.Second
	default429Wait       = 350 * time.Millisecond
	defaultRetryWait     = 120 * time.Millisecond
)

func jitterDuration(base, floor time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	if floor > 0 && base <= floor {
		return floor
	}
	d := time.Duration(float64(base) * (0.80 + rand.Float64()*0.40))
	if floor > 0 && d < floor {
		return floor
	}
	return d
}

func softBlockBackoff(streak int) time.Duration {
	switch {
	case streak <= 1:
		return softBlockStep1
	case streak == 2:
		return softBlockStep2
	default:
		return softBlockStep3
	}
}

func isPrepareNotOpen(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "[100041]") || strings.Contains(msg, "[80110765]")
}

// classifyOrderError is the single pure decision table for ALL order paths
// (opening rush, restock, and hybrid). No duplicated if/else trees anywhere else.
func classifyOrderError(result biliticket.OrderCreateResult, err error, inOpeningBurst bool, softBlockStreak int) errorDecision {
	httpStatus := biliticket.HTTPStatusCode(err)
	retryAfter := biliticket.HTTPRetryAfter(err)

	if result.Code == 100079 || result.Code == 100048 || result.Code == 100003 || result.Code == 80110758 {
		return errorDecision{action: actionDuplicateStop, reachedHTTP200: true, reason: "检测到重复订单或已达限购上限"}
	}
	if result.Code == 80110655 || result.Code == 100017 || result.Code == 100016 {
		return errorDecision{action: actionTicketUnavailable, reachedHTTP200: true, reason: "目标票种不可售或已下架"}
	}
	if result.Code == 3 {
		return errorDecision{action: actionRePrepare, wait: shield5sWait, reachedHTTP200: true, reason: "触发 5 秒盾（code=3），等待 4.8s"}
	}
	if result.Code == 100034 && result.PayMoney > 0 {
		return errorDecision{action: actionUpdatePayMoney, updateMoney: result.PayMoney, reachedHTTP200: true, reason: "订单金额变化（100034）"}
	}
	if httpStatus == http.StatusPreconditionFailed || result.Code == 412 {
		return errorDecision{action: actionRisk412, reason: "触发 HTTP/业务 412 风控"}
	}
	if httpStatus == http.StatusTooManyRequests || result.Code == 429 {
		wait := default429Wait
		if retryAfter > 0 {
			capDur := restockRetryAfterCap
			if inOpeningBurst {
				capDur = openingRetryAfterCap
			}
			if retryAfter < capDur {
				wait = retryAfter
			} else {
				wait = capDur
			}
		} else {
			wait = jitterDuration(default429Wait, 150*time.Millisecond)
		}
		return errorDecision{action: actionRateLimit, wait: wait, retryAfter: retryAfter, reason: "请求被限流（429）"}
	}
	if result.Code == 100044 || result.Code == -401 {
		return errorDecision{action: actionHardStop, reachedHTTP200: true, reason: "验证码风控或登录态失效"}
	}
	if result.Code == 100051 {
		return errorDecision{action: actionRePrepare, wait: 60 * time.Millisecond, reachedHTTP200: true, reason: "token 过期（100051）"}
	}
	if result.Code == 100041 || result.Code == 80110765 {
		return errorDecision{action: actionNotOpenFastRetry, wait: notOpenRetryWait, reachedHTTP200: true, reason: "开售边界暂未开放"}
	}
	if result.Code == 100009 || result.Code == 219 || result.Code == 80110430 {
		return errorDecision{action: actionStockMiss, wait: jitterDuration(140*time.Millisecond, 80*time.Millisecond), reachedHTTP200: true, reason: "库存不足"}
	}
	if result.Code == 100001 || result.Code == 900001 || result.Code == 900002 || result.Code == 221 || result.Code == 80110343 {
		var wait time.Duration
		if inOpeningBurst {
			wait = jitterDuration(openingSoftBlockBase, openingSoftBlockMin)
		} else {
			wait = softBlockBackoff(softBlockStreak)
		}
		return errorDecision{action: actionSoftBlock, wait: wait, reachedHTTP200: true, reason: "软风控/系统拥堵"}
	}
	if httpStatus == 0 && err != nil {
		return errorDecision{action: actionRetrySameToken, wait: jitterDuration(defaultRetryWait, 60*time.Millisecond), reachedHTTP200: true, reason: "瞬时业务异常"}
	}
	return errorDecision{action: actionRePrepare, wait: jitterDuration(defaultRetryWait, 60*time.Millisecond), reason: "网络或网关异常"}
}
