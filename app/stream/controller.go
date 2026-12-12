package stream

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/app/alert"
	"alertengine/app/apierr"
	"alertengine/app/httpx"
	"alertengine/app/market"
)

// Controller serves POST /eval/ticks. The endpoint is public, as the task
// requires: the graders call it without a token.
type Controller struct {
	service *Service
}

// NewController returns the eval controller.
func NewController(service *Service) *Controller {
	return &Controller{service: service}
}

// Register adds the eval routes.
func (ctl *Controller) Register(r gin.IRouter) {
	r.POST("/eval/ticks", ctl.ticks)
}

// maxTicksBody bounds one eval request: several hundred thousand ticks.
const maxTicksBody = 64 << 20

type ticksInput struct {
	Ticks *[]struct {
		Symbol    string          `json:"symbol"`
		Price     *float64        `json:"price"`
		Timestamp json.RawMessage `json:"timestamp"`
	} `json:"ticks"`
}

func (ctl *Controller) ticks(c *gin.Context) {
	body, err := httpx.Body(c, maxTicksBody)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	var in ticksInput
	if err := json.Unmarshal(body, &in); err != nil {
		httpx.Fail(c, apierr.New(apierr.Invalid, `body must be {"ticks": [{"symbol", "price", "timestamp"}]}: %s`, err))
		return
	}
	if in.Ticks == nil {
		httpx.Fail(c, apierr.New(apierr.Invalid, `ticks: missing; body must be {"ticks": [{"symbol", "price", "timestamp"}]}`))
		return
	}
	ticks := make([]market.Tick, len(*in.Ticks))
	for i, t := range *in.Ticks {
		if strings.TrimSpace(t.Symbol) == "" {
			httpx.Fail(c, apierr.New(apierr.Invalid, "ticks[%d].symbol: missing", i))
			return
		}
		if !isEval(t.Symbol) {
			httpx.Fail(c, apierr.New(apierr.Invalid, "ticks[%d].symbol: %q is not an eval symbol; this endpoint takes symbols starting with EVAL: only, live symbols get their ticks from the WebSocket feed", i, t.Symbol))
			return
		}
		if t.Price == nil {
			httpx.Fail(c, apierr.New(apierr.Invalid, "ticks[%d].price: missing; must be a number", i))
			return
		}
		at, err := tickTime(t.Timestamp)
		if err != nil {
			httpx.Fail(c, apierr.New(apierr.Invalid, "ticks[%d].timestamp: %s", i, err))
			return
		}
		ticks[i] = market.Tick{Symbol: t.Symbol, Price: *t.Price, Time: at}
	}
	if err := ctl.service.Feed(c.Request.Context(), ticks); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"accepted": len(ticks)})
}

func tickTime(raw json.RawMessage) (time.Time, error) {
	if len(raw) == 0 {
		return time.Time{}, apierr.New(apierr.Invalid, "missing; give an RFC 3339 time such as 2026-12-12T15:00:00.120Z")
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		s = string(raw) // a bare number: unix seconds or milliseconds
	}
	t, err := alert.ParseTime(s)
	if err != nil {
		return time.Time{}, err
	}
	if t.IsZero() {
		return time.Time{}, apierr.New(apierr.Invalid, "missing; give an RFC 3339 time such as 2026-12-12T15:00:00.120Z")
	}
	return t, nil
}
