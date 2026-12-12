package rule

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"alertengine/app/httpx"
)

// Controller serves the rule CRUD API.
type Controller struct {
	service *Service
}

// NewController returns the rule controller.
func NewController(service *Service) *Controller { return &Controller{service: service} }

// Register adds the rule routes.
func (ctl *Controller) Register(r gin.IRouter) {
	r.POST("/users/:user_id/rules", ctl.create)
	r.GET("/users/:user_id/rules", ctl.list)
	r.GET("/users/:user_id/rules/:rule_id", ctl.get)
	r.DELETE("/users/:user_id/rules/:rule_id", ctl.remove)
}

func (ctl *Controller) create(c *gin.Context) {
	userID, err := httpx.UserID(c)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	body, err := httpx.Body(c, httpx.MaxBody)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	rule, err := ctl.service.Create(userID, body)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, rule)
}

func (ctl *Controller) list(c *gin.Context) {
	userID, err := httpx.UserID(c)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"rules": ctl.service.List(userID)})
}

func (ctl *Controller) get(c *gin.Context) {
	userID, err := httpx.UserID(c)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	rule, err := ctl.service.Get(userID, c.Param("rule_id"))
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, rule)
}

func (ctl *Controller) remove(c *gin.Context) {
	userID, err := httpx.UserID(c)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	ruleID := c.Param("rule_id")
	if err := ctl.service.Delete(userID, ruleID); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"deleted": true, "rule_id": ruleID})
}
