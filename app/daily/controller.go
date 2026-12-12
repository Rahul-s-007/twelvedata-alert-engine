package daily

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"alertengine/app/httpx"
	"alertengine/app/rule"
)

// Controller serves the backtest API.
type Controller struct {
	service *Service
	rules   *rule.Service
}

// NewController returns the backtest controller.
func NewController(service *Service, rules *rule.Service) *Controller {
	return &Controller{service: service, rules: rules}
}

// Register adds the backtest route.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/rules/:rule_id/backtest", ctl.backtest)
}

func (ctl *Controller) backtest(c *gin.Context) {
	userID, err := httpx.UserID(c)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	r, err := ctl.rules.Get(userID, c.Param("rule_id"))
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	result, err := ctl.service.Backtest(c.Request.Context(), r, c.Query("days"))
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, result)
}
