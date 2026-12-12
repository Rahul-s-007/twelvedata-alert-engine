package stream

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func postTicks(e *engine, token, body string) (int, map[string]any) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	NewController(e.stream, "secret").Register(router)
	req := httptest.NewRequest(http.MethodPost, "/eval/ticks", strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", token)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestEvalTicksEndpoint(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("u1", "EVAL:A", priceAbove10)

	tests := []struct {
		name   string
		token  string
		body   string
		status int
	}{
		{"no token", "", `{"ticks": []}`, http.StatusUnauthorized},
		{"wrong token", "Bearer nope", `{"ticks": []}`, http.StatusUnauthorized},
		{"token without scheme", "secret", `{"ticks": []}`, http.StatusUnauthorized},
		{"not JSON", "Bearer secret", `ticks`, http.StatusBadRequest},
		{"ticks missing", "Bearer secret", `{}`, http.StatusBadRequest},
		{"symbol missing", "Bearer secret", `{"ticks": [{"price": 1, "timestamp": "2026-12-12T15:00:00Z"}]}`, http.StatusBadRequest},
		{"price missing", "Bearer secret", `{"ticks": [{"symbol": "EVAL:A", "timestamp": "2026-12-12T15:00:00Z"}]}`, http.StatusBadRequest},
		{"price null", "Bearer secret", `{"ticks": [{"symbol": "EVAL:A", "price": null, "timestamp": "2026-12-12T15:00:00Z"}]}`, http.StatusBadRequest},
		{"price not a number", "Bearer secret", `{"ticks": [{"symbol": "EVAL:A", "price": "high", "timestamp": "2026-12-12T15:00:00Z"}]}`, http.StatusBadRequest},
		{"timestamp unreadable", "Bearer secret", `{"ticks": [{"symbol": "EVAL:A", "price": 1, "timestamp": "noon"}]}`, http.StatusBadRequest},
		{"empty batch", "Bearer secret", `{"ticks": []}`, http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, body := postTicks(e, tt.token, tt.body)
			if status != tt.status {
				t.Fatalf("status %d, want %d (%v)", status, tt.status, body)
			}
			if status != http.StatusOK {
				if reason, _ := body["error"].(string); reason == "" {
					t.Errorf(`body %v, want {"error": "..."}`, body)
				}
			}
		})
	}

	t.Run("alerts are stored before the response", func(t *testing.T) {
		status, body := postTicks(e, "Bearer secret", `{"ticks": [
			{"symbol": "EVAL:A", "price": 9, "timestamp": "2026-12-12T15:00:00.120Z"},
			{"symbol": "EVAL:A", "price": 11, "timestamp": "2026-12-12T15:00:00.480Z"}]}`)
		if status != http.StatusOK || body["accepted"] != float64(2) {
			t.Fatalf("got %d %v, want 200 with accepted 2", status, body)
		}
		list, err := e.alerts.List("u1", "", "")
		if err != nil || len(list) != 1 {
			t.Fatalf("alerts right after the response: %v, %v; want one", list, err)
		}
		if got := list[0].TriggeredAt.Format("15:04:05.000"); got != "15:00:00.480" {
			t.Errorf("triggered_at %s, want the tick's own time 15:00:00.480", got)
		}
	})

	t.Run("out of order is rejected whole", func(t *testing.T) {
		status, body := postTicks(e, "Bearer secret", `{"ticks": [
			{"symbol": "EVAL:A", "price": 9, "timestamp": "2026-12-12T15:00:02Z"},
			{"symbol": "EVAL:A", "price": 12, "timestamp": "2026-12-12T15:00:01Z"}]}`)
		reason, _ := body["error"].(string)
		if status != http.StatusBadRequest || !strings.HasPrefix(reason, "ticks[1]: EVAL:A") {
			t.Fatalf("got %d %q, want 400 naming ticks[1]", status, reason)
		}
	})
}
