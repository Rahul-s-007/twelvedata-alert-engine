package market

import (
	"context"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// upstream is a fake API endpoint that answers every request with one body
// and remembers the last request it saw.
type upstream struct {
	body  string
	path  string
	query url.Values
}

func (u *upstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	u.path, u.query = r.URL.Path, r.URL.Query()
	respond(http.StatusOK, u.body)(w, r)
}

// newEndpointClient returns a client whose API always answers with body.
func newEndpointClient(body string) (*Client, *upstream) {
	up := &upstream{body: body}
	return NewClient(testConfig(serve(up))), up
}

// checkRequest compares the request the API received with what the endpoint
// method was expected to send.
func checkRequest(t *testing.T, up *upstream, wantPath string, wantQuery url.Values) {
	t.Helper()
	if up.path != wantPath {
		t.Errorf("requested %s, want %s", up.path, wantPath)
	}
	if !reflect.DeepEqual(up.query, wantQuery) {
		t.Errorf("query = %v, want %v", up.query, wantQuery)
	}
}

func day(year int, month time.Month, d int) time.Time {
	return time.Date(year, month, d, 0, 0, 0, 0, time.UTC)
}

func sameCandles(a, b []Candle) bool {
	return slices.EqualFunc(a, b, func(x, y Candle) bool {
		return x.Time.Equal(y.Time) && x.Date == y.Date && x.Close == y.Close
	})
}

func TestCandles(t *testing.T) {
	tests := []struct {
		name         string
		symbol       string
		interval     string
		n            int
		body         string
		wantQuery    url.Values
		wantLocation string
		want         []Candle
	}{
		{
			name:     "daily bars of a stock",
			symbol:   "AAPL",
			interval: "1day",
			n:        3,
			body: `{
				"meta": {"symbol": "AAPL", "interval": "1day", "currency": "USD", "exchange_timezone": "America/New_York", "exchange": "NASDAQ", "mic_code": "XNGS", "type": "Common Stock"},
				"values": [
					{"datetime": "2026-12-09", "open": "277.20000", "high": "279.69000", "low": "276.15000", "close": "278.78000", "volume": "38211000"},
					{"datetime": "2026-12-10", "open": "278.60000", "high": "279.10000", "low": "275.02000", "close": "276.39999", "volume": "41507300"},
					{"datetime": "2026-12-11", "open": "276.90000", "high": "280.38000", "low": "276.44000", "close": "279.95001", "volume": "36120400"}
				],
				"status": "ok"
			}`,
			wantQuery:    url.Values{"symbol": {"AAPL"}, "interval": {"1day"}, "outputsize": {"3"}, "order": {"asc"}},
			wantLocation: "America/New_York",
			want: []Candle{
				{Time: day(2026, time.December, 9), Date: "2026-12-09", Close: 278.78},
				{Time: day(2026, time.December, 10), Date: "2026-12-10", Close: 276.39999},
				{Time: day(2026, time.December, 11), Date: "2026-12-11", Close: 279.95001},
			},
		},
		{
			name:     "intraday bars are requested and read in UTC",
			symbol:   "EUR/USD",
			interval: "5min",
			n:        2,
			body: `{
				"meta": {"symbol": "EUR/USD", "interval": "5min", "currency_base": "Euro", "currency_quote": "US Dollar", "type": "Physical Currency"},
				"values": [
					{"datetime": "2026-12-11 14:55:00", "open": "1.08510", "high": "1.08545", "low": "1.08495", "close": "1.08530"},
					{"datetime": "2026-12-11 15:00:00", "open": "1.08530", "high": "1.08570", "low": "1.08520", "close": "1.08565"}
				],
				"status": "ok"
			}`,
			wantQuery:    url.Values{"symbol": {"EUR/USD"}, "interval": {"5min"}, "outputsize": {"2"}, "order": {"asc"}, "timezone": {"UTC"}},
			wantLocation: "UTC",
			want: []Candle{
				{Time: time.Date(2026, time.December, 11, 14, 55, 0, 0, time.UTC), Date: "2026-12-11 14:55:00", Close: 1.0853},
				{Time: time.Date(2026, time.December, 11, 15, 0, 0, 0, time.UTC), Date: "2026-12-11 15:00:00", Close: 1.08565},
			},
		},
		{
			name:     "rows that cannot be read are skipped",
			symbol:   "AAPL",
			interval: "1day",
			n:        4,
			body: `{
				"meta": {"exchange_timezone": "America/New_York"},
				"values": [
					{"datetime": "2026-12-09", "close": "278.78"},
					{"datetime": "2026-12-10", "close": ""},
					{"datetime": "not a date", "close": "276.40"},
					{"datetime": "2026-12-11", "close": "279.95"}
				],
				"status": "ok"
			}`,
			wantQuery:    url.Values{"symbol": {"AAPL"}, "interval": {"1day"}, "outputsize": {"4"}, "order": {"asc"}},
			wantLocation: "America/New_York",
			want: []Candle{
				{Time: day(2026, time.December, 9), Date: "2026-12-09", Close: 278.78},
				{Time: day(2026, time.December, 11), Date: "2026-12-11", Close: 279.95},
			},
		},
		{
			name:         "unknown time zone falls back to UTC",
			symbol:       "AAPL",
			interval:     "1day",
			n:            1,
			body:         `{"meta": {"exchange_timezone": "Mars/Olympus_Mons"}, "values": [{"datetime": "2026-12-11", "close": "279.95"}], "status": "ok"}`,
			wantQuery:    url.Values{"symbol": {"AAPL"}, "interval": {"1day"}, "outputsize": {"1"}, "order": {"asc"}},
			wantLocation: "UTC",
			want:         []Candle{{Time: day(2026, time.December, 11), Date: "2026-12-11", Close: 279.95}},
		},
		{
			name:         "no bars yet",
			symbol:       "BTC/USD",
			interval:     "1h",
			n:            50,
			body:         `{"meta": {"symbol": "BTC/USD", "interval": "1h"}, "values": [], "status": "ok"}`,
			wantQuery:    url.Values{"symbol": {"BTC/USD"}, "interval": {"1h"}, "outputsize": {"50"}, "order": {"asc"}, "timezone": {"UTC"}},
			wantLocation: "UTC",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, up := newEndpointClient(tc.body)

			series, err := c.Candles(context.Background(), tc.symbol, tc.interval, tc.n, time.Minute, Interactive)
			if err != nil {
				t.Fatalf("Candles: %v", err)
			}
			checkRequest(t, up, "/time_series", tc.wantQuery)
			if got := series.Location.String(); got != tc.wantLocation {
				t.Errorf("location = %s, want %s", got, tc.wantLocation)
			}
			if !sameCandles(series.Candles, tc.want) {
				t.Errorf("candles = %v, want %v", series.Candles, tc.want)
			}
		})
	}
}

func TestIndicator(t *testing.T) {
	tests := []struct {
		name      string
		indicator string
		interval  string
		params    map[string]string
		n         int
		body      string
		wantQuery url.Values
		want      []Point
	}{
		{
			name:      "single output",
			indicator: "rsi",
			interval:  "1day",
			params:    map[string]string{"time_period": "14"},
			n:         2,
			body: `{
				"meta": {"symbol": "AAPL", "interval": "1day", "exchange_timezone": "America/New_York", "indicator": {"name": "RSI - Relative Strength Index", "series_type": "close", "time_period": 14}},
				"values": [
					{"datetime": "2026-12-10", "rsi": "55.47213"},
					{"datetime": "2026-12-11", "rsi": "59.90188"}
				],
				"status": "ok"
			}`,
			wantQuery: url.Values{"symbol": {"AAPL"}, "interval": {"1day"}, "outputsize": {"2"}, "order": {"asc"}, "time_period": {"14"}},
			want: []Point{
				{Date: "2026-12-10", Values: map[string]float64{"rsi": 55.47213}},
				{Date: "2026-12-11", Values: map[string]float64{"rsi": 59.90188}},
			},
		},
		{
			name:      "several outputs",
			indicator: "macd",
			interval:  "1day",
			params:    map[string]string{"fast_period": "12", "slow_period": "26", "signal_period": "9"},
			n:         2,
			body: `{
				"meta": {"symbol": "AAPL", "interval": "1day", "indicator": {"name": "MACD - Moving Average Convergence Divergence", "fast_period": 12, "series_type": "close", "signal_period": 9, "slow_period": 26}},
				"values": [
					{"datetime": "2026-12-10", "macd": "2.41075", "macd_signal": "2.60310", "macd_hist": "-0.19235"},
					{"datetime": "2026-12-11", "macd": "2.68830", "macd_signal": "2.62014", "macd_hist": "0.06816"}
				],
				"status": "ok"
			}`,
			wantQuery: url.Values{
				"symbol": {"AAPL"}, "interval": {"1day"}, "outputsize": {"2"}, "order": {"asc"},
				"fast_period": {"12"}, "slow_period": {"26"}, "signal_period": {"9"},
			},
			want: []Point{
				{Date: "2026-12-10", Values: map[string]float64{"macd": 2.41075, "macd_signal": 2.6031, "macd_hist": -0.19235}},
				{Date: "2026-12-11", Values: map[string]float64{"macd": 2.6883, "macd_signal": 2.62014, "macd_hist": 0.06816}},
			},
		},
		{
			name:      "an output without a number is left out of its point",
			indicator: "bbands",
			interval:  "1day",
			n:         1,
			body: `{
				"values": [{"datetime": "2026-12-11", "upper_band": "284.10532", "middle_band": "272.83000", "lower_band": ""}],
				"status": "ok"
			}`,
			wantQuery: url.Values{"symbol": {"AAPL"}, "interval": {"1day"}, "outputsize": {"1"}, "order": {"asc"}},
			want: []Point{
				{Date: "2026-12-11", Values: map[string]float64{"upper_band": 284.10532, "middle_band": 272.83}},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, up := newEndpointClient(tc.body)

			points, err := c.Indicator(context.Background(), tc.indicator, "AAPL", tc.interval, tc.params, tc.n, time.Minute, Interactive)
			if err != nil {
				t.Fatalf("Indicator: %v", err)
			}
			checkRequest(t, up, "/"+tc.indicator, tc.wantQuery)
			if !reflect.DeepEqual(points, tc.want) {
				t.Errorf("points = %v, want %v", points, tc.want)
			}
		})
	}
}

func TestDocument(t *testing.T) {
	c, up := newEndpointClient(`{
		"meta": {"symbol": "AAPL", "name": "Apple Inc", "currency": "USD", "exchange": "NASDAQ", "mic_code": "XNGS", "exchange_timezone": "America/New_York"},
		"earnings": [
			{"date": "2027-01-28", "time": "After Hours", "eps_estimate": 2.61, "eps_actual": null, "difference": null, "surprise_prc": null},
			{"date": "2026-10-29", "time": "After Hours", "eps_estimate": 1.76, "eps_actual": 1.85, "difference": 0.09, "surprise_prc": 5.11}
		],
		"status": "ok"
	}`)

	doc, err := c.Document(context.Background(), "earnings", "AAPL", time.Hour, Background)
	if err != nil {
		t.Fatalf("Document: %v", err)
	}
	checkRequest(t, up, "/earnings", url.Values{"symbol": {"AAPL"}})

	// The document is what a rule's field path walks: objects, arrays,
	// numbers and nulls as encoding/json decodes them.
	root, _ := doc.(map[string]any)
	earnings, _ := root["earnings"].([]any)
	if len(earnings) != 2 {
		t.Fatalf("earnings = %v, want two reports", root["earnings"])
	}
	upcoming, _ := earnings[0].(map[string]any)
	if got, ok := upcoming["eps_actual"]; !ok || got != nil {
		t.Errorf("upcoming eps_actual = %v, want null", got)
	}
	reported, _ := earnings[1].(map[string]any)
	if got := reported["surprise_prc"]; got != 5.11 {
		t.Errorf("reported surprise_prc = %v, want 5.11", got)
	}
	if got := reported["date"]; got != "2026-10-29" {
		t.Errorf("reported date = %v, want 2026-10-29", got)
	}
}

func TestPressReleases(t *testing.T) {
	c, up := newEndpointClient(`{
		"meta": {"symbol": "AAPL", "name": "Apple Inc", "exchange": "NASDAQ"},
		"press_releases": [
			{"id": "pr-20261210-01", "title": "Apple announces record holiday quarter guidance", "datetime": "2026-12-10T13:30:00Z"},
			{"id": "pr-20261209-02", "title": "Apple expands services in new markets", "datetime": "2026-12-09T08:00:00-05:00"},
			{"id": "", "title": "an item without an identity cannot be tracked", "datetime": "2026-12-08T12:00:00Z"},
			{"id": "pr-20261207-01", "title": "Apple to present at investor conference", "datetime": "next week"}
		],
		"status": "ok"
	}`)

	got, err := c.PressReleases(context.Background(), "AAPL", time.Minute, Background)
	if err != nil {
		t.Fatalf("PressReleases: %v", err)
	}
	checkRequest(t, up, "/press_releases", url.Values{"symbol": {"AAPL"}, "outputsize": {"10"}})

	want := []PressRelease{
		{ID: "pr-20261210-01", Title: "Apple announces record holiday quarter guidance", Time: time.Date(2026, time.December, 10, 13, 30, 0, 0, time.UTC)},
		{ID: "pr-20261209-02", Title: "Apple expands services in new markets", Time: time.Date(2026, time.December, 9, 13, 0, 0, 0, time.UTC)},
		{ID: "pr-20261207-01", Title: "Apple to present at investor conference"},
	}
	same := slices.EqualFunc(got, want, func(a, b PressRelease) bool {
		return a.ID == b.ID && a.Title == b.Title && a.Time.Equal(b.Time)
	})
	if !same {
		t.Errorf("press releases = %v, want %v", got, want)
	}
	for _, pr := range got {
		if pr.Time.Location() != time.UTC {
			t.Errorf("%s is dated in %s, want UTC", pr.ID, pr.Time.Location())
		}
	}
}

// endpointCalls runs every endpoint method once, for the checks that apply
// to all of them alike.
var endpointCalls = []struct {
	name string
	call func(*Client) error
}{
	{"Candles", func(c *Client) error {
		_, err := c.Candles(context.Background(), "NOPE", "1day", 30, time.Minute, Interactive)
		return err
	}},
	{"Indicator", func(c *Client) error {
		_, err := c.Indicator(context.Background(), "rsi", "NOPE", "1day", nil, 30, time.Minute, Interactive)
		return err
	}},
	{"Document", func(c *Client) error {
		_, err := c.Document(context.Background(), "earnings", "NOPE", time.Minute, Interactive)
		return err
	}},
	{"PressReleases", func(c *Client) error {
		_, err := c.PressReleases(context.Background(), "NOPE", time.Minute, Interactive)
		return err
	}},
}

func TestEndpointsReportNoData(t *testing.T) {
	const notFound = `{"code":404,"message":"**symbol** not found: NOPE","status":"error"}`
	for _, tc := range endpointCalls {
		t.Run(tc.name, func(t *testing.T) {
			c := NewClient(testConfig(serve(respond(http.StatusNotFound, notFound))))
			if err := tc.call(c); !IsNoData(err) {
				t.Errorf("error = %v, want one that IsNoData recognises", err)
			}
		})
	}
}

func TestEndpointsRejectUnreadableBody(t *testing.T) {
	for _, tc := range endpointCalls {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := newEndpointClient("<html>maintenance</html>")
			err := tc.call(c)
			if err == nil {
				t.Fatal("no error for a body that is not JSON")
			}
			if IsNoData(err) {
				t.Errorf("IsNoData(%v) = true, want false: a broken answer is not an empty one", err)
			}
		})
	}
}

// The tests below run the client against fakemarket, the stand-in for
// Twelve Data that the engine itself is developed against.

func TestClientAgainstFakeMarket(t *testing.T) {
	ctx := context.Background()

	t.Run("candles", func(t *testing.T) {
		c := NewClient(testConfig(serve(newFakeMarket(t))))
		series, err := c.Candles(ctx, "AAPL", "1day", 3, time.Minute, Interactive)
		if err != nil {
			t.Fatalf("Candles: %v", err)
		}
		want := []Candle{
			{Time: day(2026, time.December, 9), Date: "2026-12-09", Close: 278.78},
			{Time: day(2026, time.December, 10), Date: "2026-12-10", Close: 276.4},
			{Time: day(2026, time.December, 11), Date: "2026-12-11", Close: 279.95},
		}
		if !sameCandles(series.Candles, want) {
			t.Errorf("candles = %v, want the last three, oldest first: %v", series.Candles, want)
		}
		if got := series.Location.String(); got != "America/New_York" {
			t.Errorf("location = %s, want America/New_York", got)
		}
	})

	t.Run("indicator", func(t *testing.T) {
		c := NewClient(testConfig(serve(newFakeMarket(t))))
		points, err := c.Indicator(ctx, "rsi", "EUR/USD", "1day", map[string]string{"time_period": "14"}, 2, time.Minute, Interactive)
		if err != nil {
			t.Fatalf("Indicator: %v", err)
		}
		want := []Point{
			{Date: "2026-12-10", Values: map[string]float64{"rsi": 47.2}},
			{Date: "2026-12-11", Values: map[string]float64{"rsi": 49.8}},
		}
		if !reflect.DeepEqual(points, want) {
			t.Errorf("points = %v, want %v", points, want)
		}
	})

	t.Run("earnings", func(t *testing.T) {
		c := NewClient(testConfig(serve(newFakeMarket(t))))
		doc, err := c.Document(ctx, "earnings", "AAPL", time.Hour, Background)
		if err != nil {
			t.Fatalf("Document: %v", err)
		}
		root, _ := doc.(map[string]any)
		if reports, _ := root["earnings"].([]any); len(reports) != 1 {
			t.Errorf("earnings = %v, want one report", root["earnings"])
		}
	})

	t.Run("no earnings for the symbol", func(t *testing.T) {
		c := NewClient(testConfig(serve(newFakeMarket(t))))
		if _, err := c.Document(ctx, "earnings", "EUR/USD", time.Hour, Background); !IsNoData(err) {
			t.Errorf("error = %v, want one that IsNoData recognises", err)
		}
	})

	t.Run("unknown symbol", func(t *testing.T) {
		c := NewClient(testConfig(serve(newFakeMarket(t))))
		if _, err := c.Candles(ctx, "NOPE", "1day", 30, time.Minute, Interactive); !IsNoData(err) {
			t.Errorf("error = %v, want one that IsNoData recognises", err)
		}
	})

	t.Run("press releases", func(t *testing.T) {
		c := NewClient(testConfig(serve(newFakeMarket(t))))
		got, err := c.PressReleases(ctx, "AAPL", time.Minute, Background)
		if err != nil {
			t.Fatalf("PressReleases: %v", err)
		}
		if len(got) != 0 {
			t.Errorf("press releases = %v, want none", got)
		}
	})

	t.Run("repeated request is served from the cache", func(t *testing.T) {
		fm := newFakeMarket(t)
		c := NewClient(testConfig(serve(fm)))
		for range 3 {
			if _, err := c.Candles(ctx, "AAPL", "1day", 30, time.Minute, Background); err != nil {
				t.Fatalf("Candles: %v", err)
			}
		}
		if got := fm.Calls.Load(); got != 1 {
			t.Errorf("fake market served %d requests, want 1", got)
		}
	})

	t.Run("out of credits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fm := newFakeMarket(t)
			fm.Fail429.Store(2)
			c := NewClient(testConfig(serve(fm)))

			start := time.Now()
			series, err := c.Candles(ctx, "AAPL", "1day", 30, time.Minute, Background)
			if err != nil {
				t.Fatalf("Candles: %v", err)
			}
			if len(series.Candles) != 4 {
				t.Errorf("got %d candles, want all 4", len(series.Candles))
			}
			if got := fm.Calls.Load(); got != 3 {
				t.Errorf("fake market served %d requests, want 3: two refused and one answered", got)
			}
			if got, want := time.Since(start), untilMinute(start, 2); got != want {
				t.Errorf("Candles took %v, want %v: it sits out both spent minutes", got, want)
			}
			if got := c.Stats().Throttled; got != 2 {
				t.Errorf("throttled = %d, want 2", got)
			}
		})
	})
}
