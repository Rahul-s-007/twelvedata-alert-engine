package alert

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	m.Run()
}

// newAPI returns the alert API on top of the alerts of newService.
func newAPI(t *testing.T) (api http.Handler, alice []*Alert, bob *Alert) {
	t.Helper()
	svc, alice, bob := newService(t)
	engine := gin.New()
	NewController(svc).Register(engine)
	return engine, alice, bob
}

// get performs a GET request against api.
func get(api http.Handler, target string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	api.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}

// decode reads a JSON response body into a T.
func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("response is not the expected JSON: %v\n%s", err, rec.Body)
	}
	return v
}

type listResponse struct {
	Alerts []*Alert `json:"alerts"`
}

func TestListAlerts(t *testing.T) {
	api, alice, bob := newAPI(t)

	tests := []struct {
		name   string
		target string
		want   []*Alert
	}{
		{name: "all of a user's alerts, oldest first", target: "/users/alice/alerts", want: alice},
		{name: "since an RFC 3339 time", target: "/users/alice/alerts?since=2026-12-12T15:00:01Z", want: alice[1:]},
		{name: "since a time with milliseconds", target: "/users/alice/alerts?since=2026-12-12T15:00:01.001Z", want: alice[2:]},
		{name: "since a time with an escaped offset", target: "/users/alice/alerts?since=" + url.QueryEscape("2026-12-12T17:00:02+02:00"), want: alice[2:]},
		{name: "since a time with a bare plus", target: "/users/alice/alerts?since=2026-12-12T17:00:02+02:00", want: alice[2:]},
		{name: "since unix seconds", target: "/users/alice/alerts?since=1797087601", want: alice[1:]},
		{name: "since unix milliseconds", target: "/users/alice/alerts?since=1797087601000", want: alice[1:]},
		{name: "empty since", target: "/users/alice/alerts?since=", want: alice},
		{name: "limit", target: "/users/alice/alerts?limit=1", want: alice[:1]},
		{name: "since and limit", target: "/users/alice/alerts?since=1797087601&limit=1", want: alice[1:2]},
		{name: "another user", target: "/users/bob/alerts", want: []*Alert{bob}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := get(api, tc.target)
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s = %d, want 200\n%s", tc.target, rec.Code, rec.Body)
			}
			if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
				t.Errorf("Content-Type = %q, want application/json", got)
			}
			got := decode[listResponse](t, rec)
			if !slices.Equal(ids(got.Alerts), ids(tc.want)) {
				t.Errorf("alerts = %v, want %v", ids(got.Alerts), ids(tc.want))
			}
			// Beyond the IDs, every field has to arrive intact.
			if asJSON(t, got.Alerts) != asJSON(t, tc.want) {
				t.Errorf("alerts = %s\nwant %s", asJSON(t, got.Alerts), asJSON(t, tc.want))
			}
		})
	}
}

func TestListAlertsBody(t *testing.T) {
	api, alice, _ := newAPI(t)

	rec := get(api, "/users/alice/alerts?limit=1")
	body := decode[map[string][]map[string]any](t, rec)
	if len(body) != 1 || len(body["alerts"]) != 1 {
		t.Fatalf(`body = %s, want {"alerts": [one alert]}`, rec.Body)
	}
	got := body["alerts"][0]

	want := map[string]any{
		"alert_id":     alice[0].ID,
		"rule_id":      "r_1",
		"rule_name":    "rule r_1",
		"user_id":      "alice",
		"symbol":       "EUR/USD",
		"triggered_at": "2026-12-12T14:59:59.960Z",
		"detected_at":  "2026-12-12T15:00:00.000Z",
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("%s = %v, want %v", key, got[key], value)
		}
	}
	if values, _ := got["values"].(map[string]any); values["price"] != 279.95 {
		t.Errorf("values = %v, want the operand values of the firing", got["values"])
	}
	if len(got) != len(want)+1 {
		t.Errorf("alert has %d fields, want %d: %v", len(got), len(want)+1, got)
	}

	timeFormat := regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$`)
	for _, key := range []string{"triggered_at", "detected_at"} {
		if s, _ := got[key].(string); !timeFormat.MatchString(s) {
			t.Errorf("%s = %v, want RFC 3339 in UTC with milliseconds", key, got[key])
		}
	}
}

func TestListAlertsEmpty(t *testing.T) {
	api, _, _ := newAPI(t)

	for _, target := range []string{
		"/users/carol/alerts",
		"/users/alice/alerts?since=2026-12-13T00:00:00Z",
	} {
		t.Run(target, func(t *testing.T) {
			rec := get(api, target)
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s = %d, want 200", target, rec.Code)
			}
			// An empty list, not null: clients iterate over it.
			if got := strings.TrimSpace(rec.Body.String()); got != `{"alerts":[]}` {
				t.Errorf(`body = %s, want {"alerts":[]}`, got)
			}
		})
	}
}

func TestListAlertsRejectsBadRequests(t *testing.T) {
	api, _, _ := newAPI(t)

	tests := []struct {
		name   string
		target string
	}{
		{name: "since is not a time", target: "/users/alice/alerts?since=yesterday"},
		{name: "since is a date without a time", target: "/users/alice/alerts?since=2026-12-12"},
		{name: "limit is zero", target: "/users/alice/alerts?limit=0"},
		{name: "limit is not a number", target: "/users/alice/alerts?limit=many"},
		{name: "blank user", target: "/users/%20/alerts"},
		{name: "user longer than 128 characters", target: "/users/" + strings.Repeat("u", 129) + "/alerts"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := get(api, tc.target)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("GET %s = %d, want 400\n%s", tc.target, rec.Code, rec.Body)
			}
			body := decode[map[string]string](t, rec)
			if len(body) != 1 || body["error"] == "" {
				t.Errorf(`body = %s, want {"error": "..."} and nothing else`, rec.Body)
			}
		})
	}
}
