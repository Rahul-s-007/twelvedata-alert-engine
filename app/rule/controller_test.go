package rule

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/app/storage"
)

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	m.Run()
}

// newAPI returns the rule API on top of store.
func newAPI(store *storage.Store) http.Handler {
	engine := gin.New()
	NewController(serviceOn(store)).Register(engine)
	return engine
}

// call performs one request against api. A nil body sends none.
func call(api http.Handler, method, target string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, bytes.NewReader(body))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	api.ServeHTTP(rec, req)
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

// wantStatus fails the test unless rec has the status.
func wantStatus(t *testing.T, rec *httptest.ResponseRecorder, status int) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d\n%s", rec.Code, status, rec.Body)
	}
}

// wantError checks that rec is the API's error response with the status.
func wantError(t *testing.T, rec *httptest.ResponseRecorder, status int) {
	t.Helper()
	wantStatus(t, rec, status)
	body := decode[map[string]string](t, rec)
	if len(body) != 1 || body["error"] == "" {
		t.Errorf(`body = %s, want {"error": "..."} and nothing else`, rec.Body)
	}
}

// ruleView is a rule as the API returns it.
type ruleView struct {
	ID        string          `json:"rule_id"`
	UserID    string          `json:"user_id"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
	Mode      string          `json:"mode"`
	CreatedAt time.Time       `json:"created_at"`
}

type rulesView struct {
	Rules []ruleView `json:"rules"`
}

// createRule posts a valid rule for user and returns it.
func createRule(t *testing.T, api http.Handler, user, name, condition string) ruleView {
	t.Helper()
	rec := call(api, http.MethodPost, "/users/"+user+"/rules", ruleBody(name, `["EUR/USD"]`, condition))
	wantStatus(t, rec, http.StatusCreated)
	return decode[ruleView](t, rec)
}

// listRules returns the IDs of the user's rules as the API lists them.
func listRules(t *testing.T, api http.Handler, user string) []string {
	t.Helper()
	rec := call(api, http.MethodGet, "/users/"+user+"/rules", nil)
	wantStatus(t, rec, http.StatusOK)
	ids := []string{}
	for _, r := range decode[rulesView](t, rec).Rules {
		ids = append(ids, r.ID)
	}
	return ids
}

func TestCreateRule(t *testing.T) {
	api := newAPI(openStore(t, storePath(t)))
	before := time.Now()

	rec := call(api, http.MethodPost, "/users/alice/rules", ruleBody("EUR/USD above 1.085", `["EUR/USD", "GBP/USD"]`, priceAbove))

	wantStatus(t, rec, http.StatusCreated)
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	created := decode[ruleView](t, rec)
	if !regexp.MustCompile(`^r_[0-9a-f]{16}$`).MatchString(created.ID) {
		t.Errorf("rule_id = %q, want r_ followed by 16 hex digits", created.ID)
	}
	if created.UserID != "alice" || created.Name != "EUR/USD above 1.085" || created.Mode != "stream" {
		t.Errorf("rule = %+v, want alice's stream rule under the name it was given", created)
	}
	if want := []string{"EUR/USD", "GBP/USD"}; !slices.Equal(created.Symbols, want) {
		t.Errorf("symbols = %v, want %v", created.Symbols, want)
	}
	if !sameJSON(t, created.Condition, []byte(priceAbove)) {
		t.Errorf("condition = %s, want the one that was sent: %s", created.Condition, priceAbove)
	}
	if created.CreatedAt.Before(before.Add(-time.Second)) || created.CreatedAt.After(time.Now().Add(time.Second)) {
		t.Errorf("created_at = %v, want about now", created.CreatedAt)
	}

	// The response has the documented fields and no internals.
	fields := decode[map[string]json.RawMessage](t, rec)
	for _, key := range []string{"rule_id", "user_id", "name", "symbols", "condition", "mode", "created_at"} {
		if _, ok := fields[key]; !ok {
			t.Errorf("response lacks %q: %s", key, rec.Body)
		}
	}
	if len(fields) != 7 {
		t.Errorf("response has %d fields, want 7: %s", len(fields), rec.Body)
	}
}

func TestCreatedRuleCanBeRead(t *testing.T) {
	api := newAPI(openStore(t, storePath(t)))
	created := createRule(t, api, "alice", "oversold", rsiDaily)

	t.Run("by ID", func(t *testing.T) {
		rec := call(api, http.MethodGet, "/users/alice/rules/"+created.ID, nil)
		wantStatus(t, rec, http.StatusOK)
		got := decode[ruleView](t, rec)
		if got.ID != created.ID || got.Name != "oversold" || got.Mode != "daily" || !got.CreatedAt.Equal(created.CreatedAt) {
			t.Errorf("GET returned %+v, want the rule as created: %+v", got, created)
		}
	})

	t.Run("in the list", func(t *testing.T) {
		rec := call(api, http.MethodGet, "/users/alice/rules", nil)
		wantStatus(t, rec, http.StatusOK)
		body := decode[map[string]json.RawMessage](t, rec)
		if _, ok := body["rules"]; !ok || len(body) != 1 {
			t.Fatalf(`body = %s, want {"rules": [...]} and nothing else`, rec.Body)
		}
		got := decode[rulesView](t, rec).Rules
		if len(got) != 1 || got[0].ID != created.ID || got[0].Name != "oversold" {
			t.Errorf("rules = %+v, want the created rule alone", got)
		}
	})
}

func TestListRules(t *testing.T) {
	api := newAPI(openStore(t, storePath(t)))

	t.Run("no rules yet", func(t *testing.T) {
		rec := call(api, http.MethodGet, "/users/alice/rules", nil)
		wantStatus(t, rec, http.StatusOK)
		// An empty list, not null: clients iterate over it.
		if got := strings.TrimSpace(rec.Body.String()); got != `{"rules":[]}` {
			t.Errorf(`body = %s, want {"rules":[]}`, got)
		}
	})

	t.Run("every rule of the user", func(t *testing.T) {
		want := []string{
			createRule(t, api, "alice", "first", priceAbove).ID,
			createRule(t, api, "alice", "second", rsiDaily).ID,
			createRule(t, api, "alice", "third", rsi5min).ID,
		}
		got := listRules(t, api, "alice")
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("rules = %v, want %v", got, want)
		}
	})
}

func TestCreateRuleRejectsInvalidBody(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "no body", body: ``},
		{name: "broken JSON", body: `{"name": "x", "symbols": ["EUR/USD"], "condition": `},
		{name: "name too long", body: string(ruleBody(strings.Repeat("n", 201), `["EUR/USD"]`, priceAbove))},
		{name: "symbols missing", body: `{"name": "x", "condition": ` + priceAbove + `}`},
		{name: "symbols empty", body: string(ruleBody("no symbols", `[]`, priceAbove))},
		{name: "symbols not an array", body: string(ruleBody("x", `"EUR/USD"`, priceAbove))},
		{name: "blank symbol", body: string(ruleBody("x", `[" "]`, priceAbove))},
		{name: "condition missing", body: `{"name": "x", "symbols": ["EUR/USD"]}`},
		{name: "unsupported interval", body: string(ruleBody("bad interval", `["EUR/USD"]`, `{"left": {"indicator": {"name": "rsi", "interval": "13min", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`))},
		{name: "unknown operator", body: string(ruleBody("bad op", `["EUR/USD"]`, `{"left": {"price": {}}, "op": "between", "right": {"value": 1}}`))},
		{name: "unknown operand", body: string(ruleBody("bad operand", `["EUR/USD"]`, `{"left": {"vibes": {}}, "op": "gt", "right": {"value": 1}}`))},
		{name: "missing right side", body: string(ruleBody("no right", `["EUR/USD"]`, `{"left": {"price": {}}, "op": "gt"}`))},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			api := newAPI(openStore(t, storePath(t)))

			rec := call(api, http.MethodPost, "/users/alice/rules", []byte(tc.body))

			wantError(t, rec, http.StatusBadRequest)
			if got := listRules(t, api, "alice"); len(got) != 0 {
				t.Errorf("a rejected rule was stored: %v", got)
			}
		})
	}
}

func TestDeleteRule(t *testing.T) {
	api := newAPI(openStore(t, storePath(t)))
	keep := createRule(t, api, "alice", "keep", priceAbove)
	drop := createRule(t, api, "alice", "drop", priceAbove)

	rec := call(api, http.MethodDelete, "/users/alice/rules/"+drop.ID, nil)

	wantStatus(t, rec, http.StatusOK)
	type deleted struct {
		Deleted bool   `json:"deleted"`
		RuleID  string `json:"rule_id"`
	}
	if got, want := decode[deleted](t, rec), (deleted{Deleted: true, RuleID: drop.ID}); got != want {
		t.Errorf("body = %s, want %+v", rec.Body, want)
	}
	wantError(t, call(api, http.MethodGet, "/users/alice/rules/"+drop.ID, nil), http.StatusNotFound)
	if got := listRules(t, api, "alice"); !slices.Equal(got, []string{keep.ID}) {
		t.Errorf("rules after the delete = %v, want only %s", got, keep.ID)
	}

	t.Run("deleting it again is not found", func(t *testing.T) {
		wantError(t, call(api, http.MethodDelete, "/users/alice/rules/"+drop.ID, nil), http.StatusNotFound)
	})
}

func TestUnknownRule(t *testing.T) {
	api := newAPI(openStore(t, storePath(t)))
	createRule(t, api, "alice", "a rule", priceAbove)

	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			wantError(t, call(api, method, "/users/alice/rules/r_0000000000000000", nil), http.StatusNotFound)
		})
	}
}

func TestRulesAreIsolatedBetweenUsers(t *testing.T) {
	api := newAPI(openStore(t, storePath(t)))
	alices := createRule(t, api, "alice", "alice's", priceAbove)
	bobs := createRule(t, api, "bob", "bob's", rsiDaily)

	if got := listRules(t, api, "alice"); !slices.Equal(got, []string{alices.ID}) {
		t.Errorf("alice lists %v, want only her rule %s", got, alices.ID)
	}
	if got := listRules(t, api, "bob"); !slices.Equal(got, []string{bobs.ID}) {
		t.Errorf("bob lists %v, want only his rule %s", got, bobs.ID)
	}
	if got := listRules(t, api, "carol"); len(got) != 0 {
		t.Errorf("carol lists %v, want nothing", got)
	}

	// Another user's rule looks exactly like one that does not exist.
	t.Run("reading another user's rule", func(t *testing.T) {
		wantError(t, call(api, http.MethodGet, "/users/bob/rules/"+alices.ID, nil), http.StatusNotFound)
	})
	t.Run("deleting another user's rule", func(t *testing.T) {
		wantError(t, call(api, http.MethodDelete, "/users/bob/rules/"+alices.ID, nil), http.StatusNotFound)
		wantStatus(t, call(api, http.MethodGet, "/users/alice/rules/"+alices.ID, nil), http.StatusOK)
	})
}

func TestRuleAPIRejectsBadUserID(t *testing.T) {
	api := newAPI(openStore(t, storePath(t)))
	long := strings.Repeat("u", 129)

	tests := []struct {
		name   string
		method string
		target string
		body   []byte
	}{
		{name: "create", method: http.MethodPost, target: "/users/" + long + "/rules", body: ruleBody("x", `["EUR/USD"]`, priceAbove)},
		{name: "list", method: http.MethodGet, target: "/users/" + long + "/rules"},
		{name: "get", method: http.MethodGet, target: "/users/" + long + "/rules/r_0000000000000000"},
		{name: "delete", method: http.MethodDelete, target: "/users/" + long + "/rules/r_0000000000000000"},
		{name: "blank user", method: http.MethodGet, target: "/users/%20/rules"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wantError(t, call(api, tc.method, tc.target, tc.body), http.StatusBadRequest)
		})
	}
}

func TestRulesSurviveRestart(t *testing.T) {
	path := storePath(t)
	store := openStore(t, path)
	api := newAPI(store)
	kept := createRule(t, api, "alice", "kept", priceAbove)
	dropped := createRule(t, api, "alice", "dropped", rsiDaily)
	wantStatus(t, call(api, http.MethodDelete, "/users/alice/rules/"+dropped.ID, nil), http.StatusOK)
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	// A new process: nothing is shared with the old one but the file.
	svc := serviceOn(openStore(t, path))
	if err := svc.Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	engine := gin.New()
	NewController(svc).Register(engine)

	if got := listRules(t, engine, "alice"); !slices.Equal(got, []string{kept.ID}) {
		t.Fatalf("rules after a restart = %v, want only %s", got, kept.ID)
	}
	rec := call(engine, http.MethodGet, "/users/alice/rules/"+kept.ID, nil)
	wantStatus(t, rec, http.StatusOK)
	got := decode[ruleView](t, rec)
	if got.Name != kept.Name || got.Mode != kept.Mode || !slices.Equal(got.Symbols, kept.Symbols) || !got.CreatedAt.Equal(kept.CreatedAt) {
		t.Errorf("rule after a restart = %+v, want %+v", got, kept)
	}
	if !sameJSON(t, got.Condition, kept.Condition) {
		t.Errorf("condition after a restart = %s, want %s", got.Condition, kept.Condition)
	}
}
