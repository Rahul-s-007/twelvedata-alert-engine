// Package httpapi assembles the HTTP server: middleware, the domain
// controllers, and the pages that describe and present the engine.
package httpapi

import (
	_ "embed" // static assets
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/app/apierr"
	"alertengine/app/httpx"
)

//go:embed openapi.json
var openAPI []byte

//go:embed ui.html
var ui []byte

//go:embed llms.txt
var llms []byte

// Registrar is implemented by every domain controller.
type Registrar interface {
	Register(r gin.IRouter)
}

// StatusFunc reports engine health for GET /status.
type StatusFunc func() any

// New builds the router with an explicit middleware chain.
func New(log *slog.Logger, status StatusFunc, controllers ...Registrar) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(recovery(log), accessLog(log), cors())
	r.HandleMethodNotAllowed = true
	r.NoRoute(func(c *gin.Context) {
		httpx.Fail(c, apierr.New(apierr.NotFound, "no such endpoint: %s %s; see /openapi.json", c.Request.Method, c.Request.URL.Path))
	})
	r.NoMethod(func(c *gin.Context) {
		c.AbortWithStatusJSON(http.StatusMethodNotAllowed, gin.H{"error": "method " + c.Request.Method + " is not allowed on " + c.Request.URL.Path + "; see /openapi.json"})
	})

	r.GET("/", func(c *gin.Context) { c.Data(http.StatusOK, "text/html; charset=utf-8", ui) })
	r.GET("/openapi.json", func(c *gin.Context) { c.Data(http.StatusOK, "application/json", openAPI) })
	r.GET("/llms.txt", func(c *gin.Context) { c.Data(http.StatusOK, "text/plain; charset=utf-8", llms) })
	r.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
	r.GET("/status", func(c *gin.Context) { c.JSON(http.StatusOK, status()) })
	for _, ctl := range controllers {
		ctl.Register(r)
	}
	return r
}

// recovery turns a panic in a handler into a 500 with the standard error
// body instead of a dropped connection.
func recovery(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if p := recover(); p != nil {
				log.ErrorContext(c.Request.Context(), "handler panic", "path", c.Request.URL.Path, "panic", p)
				c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
			}
		}()
		c.Next()
	}
}

// accessLog records requests that failed or were slow. Logging every
// request would put the log on the hot path of a load test.
func accessLog(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		elapsed := time.Since(start)
		if status := c.Writer.Status(); status >= 500 || elapsed > time.Second {
			log.WarnContext(c.Request.Context(), "request", "method", c.Request.Method, "path", c.Request.URL.Path,
				"status", status, "elapsed", elapsed)
		}
	}
}

// cors lets browser clients and agents on other origins call the API.
func cors() gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.Writer.Header()
		h.Set("Access-Control-Allow-Origin", "*")
		h.Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
		h.Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		if c.Request.Method == http.MethodOptions {
			c.AbortWithStatus(http.StatusNoContent)
			return
		}
		c.Next()
	}
}
