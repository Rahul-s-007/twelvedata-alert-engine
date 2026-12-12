// Package httpx holds the few HTTP conventions every controller shares:
// the error body, the status mapping and request helpers.
package httpx

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/app/apierr"
)

// MaxBody bounds an ordinary request body.
const MaxBody = 1 << 20

// TimeFormat is RFC 3339 in UTC with milliseconds, the format of every
// time the API returns.
const TimeFormat = "2006-01-02T15:04:05.000Z"

// Fail writes {"error": "..."} with the status that matches err's kind.
// Errors without a kind are internal: they are logged, not shown.
func Fail(c *gin.Context, err error) {
	status := http.StatusInternalServerError
	msg := "internal error"
	switch apierr.KindOf(err) {
	case apierr.Invalid:
		status, msg = http.StatusBadRequest, err.Error()
	case apierr.NotFound:
		status, msg = http.StatusNotFound, err.Error()
	case apierr.Unauthorized:
		status, msg = http.StatusUnauthorized, err.Error()
	case apierr.Upstream:
		status, msg = http.StatusBadGateway, err.Error()
	default:
		slog.ErrorContext(c.Request.Context(), "request failed", "path", c.Request.URL.Path, "error", err)
	}
	c.AbortWithStatusJSON(status, gin.H{"error": msg})
}

// Body reads the request body, up to limit bytes.
func Body(c *gin.Context, limit int64) ([]byte, error) {
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, limit))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return nil, apierr.New(apierr.Invalid, "body is larger than %d bytes", limit)
		}
		return nil, apierr.New(apierr.Invalid, "could not read the body: %s", err)
	}
	return body, nil
}

// UserID returns the user_id path parameter.
func UserID(c *gin.Context) (string, error) {
	id := strings.TrimSpace(c.Param("user_id"))
	if id == "" || len(id) > 128 {
		return "", apierr.New(apierr.Invalid, "user_id: must be 1 to 128 characters")
	}
	return id, nil
}

// FormatTime renders t in TimeFormat.
func FormatTime(t time.Time) string { return t.UTC().Format(TimeFormat) }
