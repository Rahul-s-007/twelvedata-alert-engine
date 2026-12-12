package daily

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
	_ "time/tzdata" // exchange time zones resolve the same on every machine

	"alertengine/app/alert"
	"alertengine/app/apierr"
	"alertengine/app/market"
	"alertengine/app/rule"
	"alertengine/app/storage"
)

// fakeAPI serves daily candles and an RSI series for made-up symbols the
// way Twelve Data does: numbers as strings, oldest first on order=asc.
type fakeAPI struct {
	closes map[string][]float64 // symbol -> closes, the last one dated lastDay
	rsi    map[string][]float64
	docs   map[string]string // "endpoint/symbol" -> JSON body
	calls  atomic.Int64
}

var lastDay = time.Date(2026, 3, 20, 0, 0, 0, 0, time.UTC)

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.calls.Add(1)
	symbol := r.URL.Query().Get("symbol")
	endpoint := r.URL.Path[1:]
	var series []float64
	var field string
	switch endpoint {
	case "time_series":
		series, field = f.closes[symbol], "close"
	case "rsi":
		series, field = f.rsi[symbol], "rsi"
	default:
		if doc, ok := f.docs[endpoint+"/"+symbol]; ok {
			_, _ = io.WriteString(w, doc)
			return
		}
	}
	if series == nil {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"code": 404, "message": "symbol or data not found", "status": "error"}`)
		return
	}
	n, _ := strconv.Atoi(r.URL.Query().Get("outputsize"))
	if n > 0 && n < len(series) {
		series = series[len(series)-n:]
	}
	values := make([]map[string]string, len(series))
	for i, v := range series {
		day := lastDay.AddDate(0, 0, i-len(series)+1)
		values[i] = map[string]string{"datetime": day.Format(time.DateOnly), field: strconv.FormatFloat(v, 'f', 5, 64)}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"meta": map[string]string{"symbol": symbol}, "values": values, "status": "ok"})
}

type fixture struct {
	t      *testing.T
	api    *fakeAPI
	rules  *rule.Service
	alerts *alert.Service
	daily  *Service
	now    time.Time
}

func newFixture(t *testing.T, api *fakeAPI) *fixture {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)
	store, err := storage.Open(filepath.Join(t.TempDir(), "store.log"), false)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	repo := alert.NewRepository(store, 1000)
	alerts := alert.NewService(repo)
	client := market.NewClient(market.Config{BaseURL: srv.URL, APIKey: "test", CreditsPerMinute: 10000, CacheBytes: 1 << 20, Logger: log})
	f := &fixture{t: t, api: api, alerts: alerts, now: lastDay.AddDate(0, 0, 1).Add(time.Hour)}
	f.daily = NewService(client, alerts, store, log)
	f.daily.now = func() time.Time { return f.now }
	f.rules = rule.NewService(rule.NewRepository(store), log)
	f.rules.Subscribe(f.daily)
	return f
}

func (f *fixture) rule(symbols, cond string) *rule.Rule {
	f.t.Helper()
	r, err := f.rules.Create("u1", fmt.Appendf(nil, `{"name": "t", "symbols": %s, "condition": %s}`, symbols, cond))
	if err != nil {
		f.t.Fatalf("create rule: %v", err)
	}
	return r
}

func (f *fixture) backtest(r *rule.Rule, days string) []string {
	f.t.Helper()
	res, err := f.daily.Backtest(context.Background(), r, days)
	if err != nil {
		f.t.Fatalf("backtest: %v", err)
	}
	out := make([]string, 0, len(res.Alerts))
	for _, a := range res.Alerts {
		out = append(out, a.Symbol+" "+a.TriggeredAt)
	}
	return out
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestFires(t *testing.T) {
	frames := func(pattern string) []frame {
		out := make([]frame, len(pattern))
		for i, c := range pattern {
			out[i] = frame{date: fmt.Sprintf("d%d", i), holds: c == 'T'}
		}
		return out
	}
	tests := []struct {
		name    string
		pattern string
		days    int
		want    []string
	}{
		{"fires when it becomes true", "FFTFF", 5, []string{"d2"}},
		{"once while it stays true", "FTTTF", 5, []string{"d1"}},
		{"again after going false", "TFTFT", 5, []string{"d0", "d2", "d4"}},
		{"never true", "FFFF", 4, nil},
		{"window shorter than history", "FTFFT", 2, []string{"d4"}},
		{"true since before the window", "FTTT", 2, nil},
		{"window longer than history", "TF", 30, []string{"d0"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []string
			for _, a := range fires("X", frames(tt.pattern), tt.days) {
				got = append(got, a.TriggeredAt)
			}
			if !sameStrings(got, tt.want) {
				t.Errorf("fired on %v, want %v", got, tt.want)
			}
		})
	}
}

func TestClosedDropsTheOpenCandle(t *testing.T) {
	newYork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	day := func(d int) market.Candle {
		return market.Candle{Time: time.Date(2026, 3, d, 0, 0, 0, 0, time.UTC), Date: fmt.Sprintf("2026-03-%02d", d)}
	}
	tests := []struct {
		name string
		loc  *time.Location
		now  time.Time
		want string
	}{
		{"crypto during the day", time.UTC, time.Date(2026, 3, 20, 13, 0, 0, 0, time.UTC), "2026-03-19"},
		{"crypto just after midnight", time.UTC, time.Date(2026, 3, 21, 0, 0, 1, 0, time.UTC), "2026-03-20"},
		{"stock during the session", newYork, time.Date(2026, 3, 20, 11, 0, 0, 0, newYork), "2026-03-19"},
		{"stock after the close", newYork, time.Date(2026, 3, 20, 18, 30, 0, 0, newYork), "2026-03-20"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			series := &market.Series{Location: tt.loc, Candles: []market.Candle{day(18), day(19), day(20)}}
			got := closed(series, tt.now)
			if len(got) == 0 || got[len(got)-1].Date != tt.want {
				t.Errorf("latest closed candle: %v, want %s", got, tt.want)
			}
			if d := lastClosedDay(tt.now, tt.loc); d != tt.want {
				t.Errorf("lastClosedDay = %s, want %s", d, tt.want)
			}
			if next := nextClose(tt.now, tt.loc); !next.After(tt.now) || next.Sub(tt.now) > 24*time.Hour {
				t.Errorf("nextClose = %s, want within a day after %s", next, tt.now)
			}
		})
	}
}

func TestLookup(t *testing.T) {
	var doc any
	raw := `{"earnings": [{"eps": "1.25", "surprise_prc": 4.5}, {"eps": null}], "meta": {"name": "Acme"}}`
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		path []string
		want float64
		ok   bool
	}{
		{[]string{"earnings", "0", "surprise_prc"}, 4.5, true},
		{[]string{"earnings", "0", "eps"}, 1.25, true}, // numbers arrive as strings
		{[]string{"earnings", "1", "eps"}, 0, false},   // null
		{[]string{"earnings", "2", "eps"}, 0, false},   // past the end
		{[]string{"earnings", "x"}, 0, false},
		{[]string{"meta", "name"}, 0, false}, // not a number
		{[]string{"missing"}, 0, false},
	}
	for _, tt := range tests {
		got, ok := lookup(doc, tt.path)
		if got != tt.want || ok != tt.ok {
			t.Errorf("lookup(%v) = %v, %v; want %v, %v", tt.path, got, ok, tt.want, tt.ok)
		}
	}
}

func TestBacktest(t *testing.T) {
	api := &fakeAPI{
		closes: map[string][]float64{
			"AAA": {9, 9, 11, 12, 9, 8, 11, 12}, // 03-13 .. 03-20
			"BBB": {20, 20, 20, 20, 20, 5, 20, 20},
		},
		rsi:  map[string][]float64{"AAA": {50, 50, 50, 25, 20, 50, 28, 50}},
		docs: map[string]string{"statistics/AAA": `{"statistics": {"valuations_metrics": {"trailing_pe": "12.5"}}}`},
	}
	f := newFixture(t, api)

	t.Run("price crossing, one alert per crossing", func(t *testing.T) {
		r := f.rule(`["AAA"]`, `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 10}}`)
		want := []string{"AAA 2026-03-15", "AAA 2026-03-19"}
		if got := f.backtest(r, ""); !sameStrings(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})
	t.Run("indicator re-arms after going false", func(t *testing.T) {
		r := f.rule(`["AAA"]`, `{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`)
		want := []string{"AAA 2026-03-16", "AAA 2026-03-19"}
		if got := f.backtest(r, "30"); !sameStrings(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})
	t.Run("days limits the window", func(t *testing.T) {
		r := f.rule(`["AAA"]`, `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 10}}`)
		want := []string{"AAA 2026-03-19"}
		if got := f.backtest(r, "3"); !sameStrings(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})
	t.Run("each symbol on its own, unknown symbols skipped", func(t *testing.T) {
		r := f.rule(`["AAA", "BBB", "NOPE"]`, `{"left": {"price": {}}, "op": "lt", "right": {"value": 8.5}}`)
		res, err := f.daily.Backtest(context.Background(), r, "")
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, a := range res.Alerts {
			got = append(got, a.Symbol+" "+a.TriggeredAt)
		}
		if want := []string{"AAA 2026-03-18", "BBB 2026-03-18"}; !sameStrings(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
		if !sameStrings(res.Skipped, []string{"NOPE"}) {
			t.Errorf("skipped %v, want [NOPE]", res.Skipped)
		}
	})
	t.Run("field gates the rule; a missing path is false", func(t *testing.T) {
		cond := `{"all": [
			{"left": {"price": {}}, "op": "gt", "right": {"value": 10}},
			{"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "lt", "right": {"value": 15}}]}`
		r := f.rule(`["AAA", "BBB"]`, cond)
		want := []string{"AAA 2026-03-15", "AAA 2026-03-19"} // BBB has no statistics
		if got := f.backtest(r, ""); !sameStrings(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})
	t.Run("bad days is a 400", func(t *testing.T) {
		r := f.rule(`["AAA"]`, `{"left": {"price": {}}, "op": "gt", "right": {"value": 10}}`)
		for _, days := range []string{"0", "-1", "abc", "1.5"} {
			_, err := f.daily.Backtest(context.Background(), r, days)
			var bad *apierr.Error
			if !errors.As(err, &bad) || bad.Kind != apierr.Invalid {
				t.Errorf("days=%s: got %v, want an invalid-request error", days, err)
			}
		}
	})
	t.Run("intraday rules cannot be backtested", func(t *testing.T) {
		r := f.rule(`["AAA"]`, `{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`)
		if _, err := f.daily.Backtest(context.Background(), r, ""); err == nil {
			t.Error("want an error for a rule on a 5min indicator")
		}
	})
}

func TestEvaluateAlertsOncePerClosedCandle(t *testing.T) {
	api := &fakeAPI{
		closes: map[string][]float64{"AAA": {9, 9, 9, 11}},
		rsi:    map[string][]float64{"AAA": {40, 40, 40, 70}},
	}
	f := newFixture(t, api)
	// The 03-20 candle is still open: the latest closed one is 03-19.
	f.now = lastDay.Add(12 * time.Hour)
	f.rule(`["AAA"]`, `{"all": [
		{"left": {"price": {}}, "op": "gt", "right": {"value": 10}},
		{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}, "op": "gt", "right": {"value": 60}}]}`)

	count := func() int {
		list, err := f.alerts.List("u1", "", "")
		if err != nil {
			t.Fatal(err)
		}
		return len(list)
	}
	evaluate := func() {
		t.Helper()
		if _, _, err := f.daily.evaluate(context.Background(), "AAA"); err != nil {
			t.Fatalf("evaluate: %v", err)
		}
	}

	evaluate()
	if n := count(); n != 0 {
		t.Fatalf("%d alerts while the candle above 10 is still open", n)
	}

	f.now = lastDay.AddDate(0, 0, 1).Add(time.Minute) // 03-20 has closed at 11 with RSI 70
	evaluate()
	if n := count(); n != 1 {
		t.Fatalf("%d alerts after the candle closed above 10, want 1", n)
	}
	list, _ := f.alerts.List("u1", "", "")
	var first alert.Alert
	if err := json.Unmarshal(list[0], &first); err != nil {
		t.Fatalf("decode alert: %v", err)
	}
	if got := first.TriggeredAt.Format(time.DateOnly); got != "2026-03-20" {
		t.Errorf("triggered_at date = %s, want 2026-03-20", got)
	}

	// Looking again at the same candle costs no further data calls for the
	// rule and raises nothing.
	before := api.calls.Load()
	evaluate()
	evaluate()
	if n := count(); n != 1 {
		t.Fatalf("%d alerts after re-evaluating the same candle, want 1", n)
	}
	if extra := api.calls.Load() - before; extra != 0 {
		t.Errorf("%d upstream calls for an already judged candle, want 0 (cached)", extra)
	}
}

func TestRuleAddedDuringEvaluationIsEvaluated(t *testing.T) {
	api := &fakeAPI{
		closes: map[string][]float64{"AAA": {9, 9, 9, 11}},
		rsi:    map[string][]float64{"AAA": {40, 40, 40, 70}},
	}
	f := newFixture(t, api)
	const overbought = `{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}, "op": "gt", "right": {"value": 60}}`
	f.rule(`["AAA"]`, overbought)

	if jobs := f.daily.takeDue(); len(jobs) != 1 || jobs[0].symbol != "AAA" {
		t.Fatalf("due jobs: %v, want AAA", jobs)
	}
	// A second rule arrives while AAA is being evaluated. The run in
	// progress may already have listed the symbol's rules, so the symbol
	// must come due again right after it instead of at the next close.
	f.rule(`["AAA"]`, overbought)
	f.daily.runSymbol(context.Background(), "AAA")
	if jobs := f.daily.takeDue(); len(jobs) != 1 || jobs[0].symbol != "AAA" {
		t.Fatalf("after a rule was added mid-run, due jobs: %v, want AAA again", jobs)
	}
	f.daily.runSymbol(context.Background(), "AAA")
	if jobs := f.daily.takeDue(); len(jobs) != 0 {
		t.Fatalf("with nothing new, due jobs: %v, want none until the next close", jobs)
	}
	if list, _ := f.alerts.List("u1", "", ""); len(list) != 2 {
		t.Fatalf("%d alerts, want one per rule", len(list))
	}
}
