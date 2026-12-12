package alert

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"alertengine/app/httpx"
)

// Controller serves the alert read API.
type Controller struct {
	service *Service
}

// NewController returns the alert controller.
func NewController(service *Service) *Controller { return &Controller{service: service} }

// Register adds the alert routes.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/alerts", ctl.list)
}

func (ctl *Controller) list(c *gin.Context) {
	userID, err := httpx.UserID(c)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	alerts, err := ctl.service.List(userID, c.Query("since"), c.Query("limit"))
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"alerts": alerts})
}
