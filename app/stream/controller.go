package stream

import (
	"crypto/subtle"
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

// Controller serves POST /eval/ticks.
type Controller struct {
	service *Service
	token   string
}

// NewController returns the eval controller. token is the bearer token
// callers must present; with an empty token every request is refused.
func NewController(service *Service, token string) *Controller {
	return &Controller{service: service, token: token}
}

// Register adds the eval routes.
func (ctl *Controller) Register(r gin.IRouter) {
	r.POST("/eval/ticks", ctl.authorize, ctl.ticks)
}

func (ctl *Controller) authorize(c *gin.Context) {
	if ctl.token == "" {
		httpx.Fail(c, apierr.New(apierr.Unauthorized, "eval ticks are disabled: the engine was started without EVAL_TOKEN"))
		return
	}
	scheme, token, _ := strings.Cut(c.GetHeader("Authorization"), " ")
	if !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare([]byte(strings.TrimSpace(token)), []byte(ctl.token)) != 1 {
		httpx.Fail(c, apierr.New(apierr.Unauthorized, "send the eval token as 'Authorization: Bearer <token>'"))
		return
	}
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
