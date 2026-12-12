package market

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

const priceBody = `{"price":"1.08530"}`

var eurusd = url.Values{"symbol": {"EUR/USD"}}

// TestClientSendsKeyInHeader goes through a real socket to see what is on
// the wire: the key belongs in the Authorization header and never in the
// URL, which ends up in access logs and proxies.
func TestClientSendsKeyInHeader(t *testing.T) {
	type request struct{ uri, authorization string }
	requests := make(chan request, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- request{uri: r.RequestURI, authorization: r.Header.Get("Authorization")}
		_, _ = io.WriteString(w, priceBody)
	}))
	defer srv.Close()

	cfg := testConfig(srv.Client().Transport)
	cfg.BaseURL = srv.URL
	c := NewClient(cfg)

	query := url.Values{"symbol": {"EUR/USD"}, "interval": {"1day"}}
	body, err := c.Get(context.Background(), "time_series", query, time.Minute, Interactive)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(body) != priceBody {
		t.Errorf("body = %s, want %s", body, priceBody)
	}

	got := await(t, requests, "the request to reach the server")
	if want := "apikey " + testAPIKey; got.authorization != want {
		t.Errorf("Authorization = %q, want %q", got.authorization, want)
	}
	if want := "/time_series?interval=1day&symbol=EUR%2FUSD"; got.uri != want {
		t.Errorf("request URI = %q, want %q", got.uri, want)
	}
	if strings.Contains(got.uri, testAPIKey) || strings.Contains(strings.ToLower(got.uri), "apikey") {
		t.Errorf("request URI %q carries the API key", got.uri)
	}
}

func TestClientCachesResponses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		c := NewClient(testConfig(serve(counted(&calls, respond(http.StatusOK, priceBody)))))
		ctx := context.Background()

		for i := range 3 {
			body, err := c.Get(ctx, "price", eurusd, time.Minute, Interactive)
			if err != nil {
				t.Fatalf("Get #%d: %v", i+1, err)
			}
			if string(body) != priceBody {
				t.Errorf("Get #%d body = %s, want %s", i+1, body, priceBody)
			}
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("upstream served %d requests for three identical calls, want 1", got)
		}

		st := c.Stats()
		if st.Calls != 1 || st.CacheHits != 2 {
			t.Errorf("stats: calls = %d, cache hits = %d, want 1 and 2", st.Calls, st.CacheHits)
		}
		if st.Credits.TotalCredits != 1 {
			t.Errorf("credits spent = %d, want 1: a cache hit is free", st.Credits.TotalCredits)
		}
		wantBytes := len("price?symbol=EUR%2FUSD") + len(priceBody)
		if st.CacheEntries != 1 || st.CacheBytes != wantBytes {
			t.Errorf("stats: %d cache entries, %d bytes, want 1 entry, %d bytes", st.CacheEntries, st.CacheBytes, wantBytes)
		}
	})
}

func TestClientCacheIsKeyedByEndpointAndQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		c := NewClient(testConfig(serve(counted(&calls, respond(http.StatusOK, priceBody)))))

		requests := []struct {
			endpoint string
			query    url.Values
		}{
			{"price", url.Values{"symbol": {"EUR/USD"}}},
			{"price", url.Values{"symbol": {"BTC/USD"}}},
			{"quote", url.Values{"symbol": {"EUR/USD"}}},
			{"price", url.Values{"symbol": {"EUR/USD"}, "dp": {"2"}}},
		}
		for range 2 {
			for _, r := range requests {
				if _, err := c.Get(context.Background(), r.endpoint, r.query, time.Minute, Interactive); err != nil {
					t.Fatalf("Get %s?%s: %v", r.endpoint, r.query.Encode(), err)
				}
			}
		}
		if got, want := calls.Load(), int64(len(requests)); got != want {
			t.Errorf("upstream served %d requests, want %d: one per distinct request", got, want)
		}
	})
}

func TestClientCacheExpiresAfterTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		c := NewClient(testConfig(serve(counted(&calls, respond(http.StatusOK, priceBody)))))
		get := func() {
			t.Helper()
			if _, err := c.Get(context.Background(), "price", eurusd, time.Minute, Interactive); err != nil {
				t.Fatalf("Get: %v", err)
			}
		}

		get()
		time.Sleep(59 * time.Second)
		get()
		if got := calls.Load(); got != 1 {
			t.Fatalf("upstream served %d requests within the ttl, want 1", got)
		}

		time.Sleep(2 * time.Second)
		get()
		if got := calls.Load(); got != 2 {
			t.Errorf("upstream served %d requests after the ttl passed, want 2", got)
		}
	})
}

func TestClientAPIErrors(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		body        string
		wantCode    int
		wantMessage string
		wantNoData  bool
	}{
		{
			name:        "unknown symbol",
			status:      http.StatusNotFound,
			body:        `{"code":404,"message":"**symbol** not found: NOPE. Please specify it correctly according to API Documentation.","status":"error"}`,
			wantCode:    404,
			wantMessage: "**symbol** not found: NOPE. Please specify it correctly according to API Documentation.",
			wantNoData:  true,
		},
		{
			name:        "invalid parameter",
			status:      http.StatusBadRequest,
			body:        `{"code":400,"message":"Invalid **interval** provided: 7min","status":"error"}`,
			wantCode:    400,
			wantMessage: "Invalid **interval** provided: 7min",
			wantNoData:  true,
		},
		{
			name:        "error reported inside a 200",
			status:      http.StatusOK,
			body:        `{"code":404,"message":"Data not found","status":"error"}`,
			wantCode:    404,
			wantMessage: "Data not found",
			wantNoData:  true,
		},
		{
			name:        "rejected key",
			status:      http.StatusUnauthorized,
			body:        `{"code":401,"message":"**apikey** parameter is incorrect or not specified","status":"error"}`,
			wantCode:    401,
			wantMessage: "**apikey** parameter is incorrect or not specified",
		},
		{
			name:        "body that is not JSON",
			status:      http.StatusForbidden,
			body:        "Forbidden",
			wantCode:    403,
			wantMessage: "Forbidden",
		},
		{
			name:        "long body is cut short",
			status:      http.StatusForbidden,
			body:        strings.Repeat("x", 500),
			wantCode:    403,
			wantMessage: strings.Repeat("x", 200),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			c := NewClient(testConfig(serve(counted(&calls, respond(tc.status, tc.body)))))

			// The second call checks that the answer is remembered: a symbol
			// without data must not cost a credit on every evaluation.
			for i := range 2 {
				body, err := c.Get(context.Background(), "earnings", url.Values{"symbol": {"NOPE"}}, time.Hour, Background)
				if body != nil {
					t.Errorf("Get #%d body = %s, want none with an error", i+1, body)
				}
				var apiErr *APIError
				if !errors.As(err, &apiErr) {
					t.Fatalf("Get #%d error = %v, want an *APIError", i+1, err)
				}
				if apiErr.Code != tc.wantCode || apiErr.Message != tc.wantMessage {
					t.Errorf("Get #%d error = {%d %q}, want {%d %q}", i+1, apiErr.Code, apiErr.Message, tc.wantCode, tc.wantMessage)
				}
				if got := IsNoData(err); got != tc.wantNoData {
					t.Errorf("IsNoData(%v) = %v, want %v", err, got, tc.wantNoData)
				}
			}
			if got := calls.Load(); got != 1 {
				t.Errorf("upstream served %d requests, want 1: the API's answer is final and cached", got)
			}
			if st := c.Stats(); st.Failures != 0 || st.Throttled != 0 {
				t.Errorf("stats: %d failed attempts, %d throttled, want none: a 4xx is an answer, not a failure", st.Failures, st.Throttled)
			}
		})
	}
}

func TestIsNoData(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "bad request", err: &APIError{Code: 400}, want: true},
		{name: "not found", err: &APIError{Code: 404}, want: true},
		{name: "wrapped not found", err: fmt.Errorf("earnings of SPY: %w", &APIError{Code: 404}), want: true},
		{name: "unauthorized", err: &APIError{Code: 401}, want: false},
		{name: "server error", err: &APIError{Code: 500}, want: false},
		{name: "not an API error", err: context.DeadlineExceeded, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsNoData(tc.err); got != tc.want {
				t.Errorf("IsNoData(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestAPIErrorMessage(t *testing.T) {
	err := &APIError{Code: 404, Message: "symbol not found"}
	if got, want := err.Error(), "twelve data: 404 symbol not found"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

// errConnReset stands for any failure to reach the API at all.
var errConnReset = errors.New("read tcp: connection reset by peer")

// transientFailures are the ways a request can fail without the API having
// answered it: they are worth another attempt.
var transientFailures = []struct {
	name string
	fail roundTripFunc
	// wantCode is the status the final error reports, if the API said
	// anything at all.
	wantCode int
}{
	{
		name:     "server error",
		fail:     serve(respond(http.StatusServiceUnavailable, `{"code":503,"message":"Service unavailable","status":"error"}`)),
		wantCode: 503,
	},
	{
		name:     "gateway error without a JSON body",
		fail:     serve(respond(http.StatusBadGateway, "<html>502 Bad Gateway</html>")),
		wantCode: 502,
	},
	{
		name: "network error",
		fail: func(*http.Request) (*http.Response, error) { return nil, errConnReset },
	},
}

// failFirst fails the first n requests with fail and serves the rest with
// ok, counting all of them.
func failFirst(n int64, calls *atomic.Int64, fail, ok roundTripFunc) roundTripFunc {
	return func(r *http.Request) (*http.Response, error) {
		if calls.Add(1) <= n {
			return fail(r)
		}
		return ok(r)
	}
}

func TestClientRetriesTransientFailures(t *testing.T) {
	for _, tc := range transientFailures {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int64
				c := NewClient(testConfig(failFirst(2, &calls, tc.fail, serve(respond(http.StatusOK, priceBody)))))

				start := time.Now()
				body, err := c.Get(context.Background(), "price", eurusd, time.Minute, Interactive)
				if err != nil {
					t.Fatalf("Get: %v", err)
				}
				if string(body) != priceBody {
					t.Errorf("body = %s, want %s", body, priceBody)
				}
				if got := calls.Load(); got != 3 {
					t.Errorf("upstream saw %d requests, want 3: two failures and the success", got)
				}
				if got := c.Stats().Failures; got != 2 {
					t.Errorf("failed attempts = %d, want 2", got)
				}
				// The pause grows with every attempt: 500ms, then 1s.
				if got, want := time.Since(start), 1500*time.Millisecond; got != want {
					t.Errorf("retried for %v, want %v", got, want)
				}
			})
		})
	}
}

func TestClientGivesUpAfterMaxAttempts(t *testing.T) {
	for _, tc := range transientFailures {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int64
				always := int64(1 << 30)
				c := NewClient(testConfig(failFirst(always, &calls, tc.fail, nil)))

				body, err := c.Get(context.Background(), "price", eurusd, time.Minute, Interactive)
				if err == nil {
					t.Fatalf("Get = %s, want an error after every attempt failed", body)
				}
				if got := calls.Load(); got != maxAttempts {
					t.Errorf("upstream saw %d requests, want %d", got, maxAttempts)
				}
				if got := c.Stats().Failures; got != maxAttempts {
					t.Errorf("failed attempts = %d, want %d", got, maxAttempts)
				}
				if IsNoData(err) {
					t.Errorf("IsNoData(%v) = true, want false: an outage says nothing about the symbol", err)
				}

				var apiErr *APIError
				switch {
				case tc.wantCode != 0:
					if !errors.As(err, &apiErr) || apiErr.Code != tc.wantCode {
						t.Errorf("error = %v, want it to wrap an *APIError with code %d", err, tc.wantCode)
					}
				case !errors.Is(err, errConnReset):
					t.Errorf("error = %v, want it to wrap the network error", err)
				}
			})
		})
	}
}

func TestClientDoesNotCacheNetworkFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		fail := func(*http.Request) (*http.Response, error) { return nil, errConnReset }
		c := NewClient(testConfig(failFirst(maxAttempts, &calls, fail, serve(respond(http.StatusOK, priceBody)))))

		if _, err := c.Get(context.Background(), "price", eurusd, time.Hour, Interactive); err == nil {
			t.Fatal("Get succeeded while the network was down")
		}
		body, err := c.Get(context.Background(), "price", eurusd, time.Hour, Interactive)
		if err != nil {
			t.Fatalf("Get after the network came back: %v", err)
		}
		if string(body) != priceBody {
			t.Errorf("body = %s, want %s", body, priceBody)
		}
	})
}

func TestClientRetryStopsWithContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		c := NewClient(testConfig(serve(counted(&calls, respond(http.StatusInternalServerError, "boom")))))

		// The deadline falls in the pause after the first failed attempt.
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err := c.Get(ctx, "price", eurusd, time.Minute, Interactive)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Get = %v, want context.DeadlineExceeded", err)
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("upstream saw %d requests, want 1", got)
		}
	})
}

func TestClientWaitsForNextMinuteOn429(t *testing.T) {
	const outOfCredits = `{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}`
	tests := []struct {
		name      string
		throttled roundTripFunc
		times     int64
	}{
		{
			name:      "HTTP 429",
			throttled: serve(respond(http.StatusTooManyRequests, outOfCredits)),
			times:     1,
		},
		{
			name:      "429 reported inside a 200",
			throttled: serve(respond(http.StatusOK, outOfCredits)),
			times:     1,
		},
		{
			// Being throttled is not a failed attempt: it never makes the
			// request give up, however long it lasts.
			name:      "more 429s in a row than there are attempts",
			throttled: serve(respond(http.StatusTooManyRequests, outOfCredits)),
			times:     maxAttempts + 2,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int64
				c := NewClient(testConfig(failFirst(tc.times, &calls, tc.throttled, serve(respond(http.StatusOK, priceBody)))))

				start := time.Now()
				body, err := c.Get(context.Background(), "price", eurusd, time.Minute, Interactive)
				if err != nil {
					t.Fatalf("Get: %v", err)
				}
				if string(body) != priceBody {
					t.Errorf("body = %s, want %s", body, priceBody)
				}
				if got, want := calls.Load(), tc.times+1; got != want {
					t.Errorf("upstream saw %d requests, want %d", got, want)
				}
				// One request per minute while throttled: no retry storm
				// against an API that has just said it is out of credits.
				if got, want := time.Since(start), untilMinute(start, int(tc.times)); got != want {
					t.Errorf("Get took %v, want %v: one clock minute per 429", got, want)
				}
				st := c.Stats()
				if st.Throttled != uint64(tc.times) || st.Failures != 0 {
					t.Errorf("stats: throttled = %d, failed attempts = %d, want %d and 0", st.Throttled, st.Failures, tc.times)
				}
			})
		})
	}
}

func TestClient429HoldsBackOtherRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		throttled := serve(respond(http.StatusTooManyRequests, `{"code":429,"status":"error"}`))
		c := NewClient(testConfig(failFirst(1, &calls, throttled, serve(respond(http.StatusOK, priceBody)))))
		get := func(symbol string) <-chan error {
			done := make(chan error, 1)
			go func() {
				_, err := c.Get(context.Background(), "price", url.Values{"symbol": {symbol}}, time.Minute, Interactive)
				done <- err
			}()
			return done
		}

		start := time.Now()
		first := get("EUR/USD")
		synctest.Wait() // the first request got the 429 and waits

		// The local budget has hundreds of credits left, but the API said
		// the minute is spent: nothing else may go out before the next one.
		second := get("BTC/USD")
		synctest.Wait()
		if got := calls.Load(); got != 1 {
			t.Errorf("upstream saw %d requests in the minute it declared spent, want only the one it answered with 429", got)
		}

		for _, done := range []<-chan error{first, second} {
			if err := <-done; err != nil {
				t.Errorf("Get: %v", err)
			}
		}
		if got, want := time.Since(start), untilMinute(start, 1); got != want {
			t.Errorf("requests finished after %v, want %v: once the next minute started", got, want)
		}
		if got := calls.Load(); got != 3 {
			t.Errorf("upstream saw %d requests in total, want 3", got)
		}
	})
}

func TestClientThrottledGetStopsWithContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		c := NewClient(testConfig(serve(counted(&calls, respond(http.StatusTooManyRequests, "")))))

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		start := time.Now()
		_, err := c.Get(ctx, "price", eurusd, time.Minute, Interactive)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Get = %v, want context.DeadlineExceeded", err)
		}
		if got := time.Since(start); got != 30*time.Second {
			t.Errorf("Get returned after %v, want 30s: at the deadline", got)
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("upstream saw %d requests, want 1: none while waiting for the next minute", got)
		}
	})
}

func TestClientSharesIdenticalRequestsInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		release := make(chan struct{})
		c := NewClient(testConfig(serve(counted(&calls, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			<-release
			_, _ = io.WriteString(w, priceBody)
		})))))

		const callers = 25
		bodies := make([]string, callers)
		var wg sync.WaitGroup
		for i := range callers {
			wg.Go(func() {
				body, err := c.Get(context.Background(), "price", eurusd, time.Minute, Background)
				if err != nil {
					t.Errorf("caller %d: %v", i, err)
				}
				bodies[i] = string(body)
			})
		}

		// Every caller is parked now: one inside the upstream request, the
		// others behind it.
		synctest.Wait()
		if got := calls.Load(); got != 1 {
			t.Errorf("upstream saw %d requests from %d concurrent callers, want 1", got, callers)
		}

		close(release)
		wg.Wait()
		for i, body := range bodies {
			if body != priceBody {
				t.Errorf("caller %d got %q, want %s", i, body, priceBody)
			}
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("upstream saw %d requests in total, want 1", got)
		}
		if got := c.Stats().Credits.TotalCredits; got != 1 {
			t.Errorf("credits spent = %d, want 1 for the whole burst", got)
		}
	})
}

func TestClientDoesNotShareDifferentRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		release := make(chan struct{})
		c := NewClient(testConfig(serve(counted(&calls, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-release
			_, _ = io.WriteString(w, r.URL.Query().Get("symbol"))
		})))))

		symbols := []string{"EUR/USD", "BTC/USD", "AAPL"}
		bodies := make([]string, len(symbols))
		var wg sync.WaitGroup
		for i, symbol := range symbols {
			wg.Go(func() {
				body, err := c.Get(context.Background(), "price", url.Values{"symbol": {symbol}}, time.Minute, Background)
				if err != nil {
					t.Errorf("Get %s: %v", symbol, err)
				}
				bodies[i] = string(body)
			})
		}

		synctest.Wait()
		if got, want := calls.Load(), int64(len(symbols)); got != want {
			t.Errorf("upstream saw %d requests, want %d: one per symbol", got, want)
		}
		close(release)
		wg.Wait()
		for i, symbol := range symbols {
			if bodies[i] != symbol {
				t.Errorf("request for %s got the answer for %q", symbol, bodies[i])
			}
		}
	})
}

func TestClientWaiterLeavesWithItsOwnContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		c := NewClient(testConfig(serve(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			<-release
			_, _ = io.WriteString(w, priceBody)
		}))))

		first := make(chan error, 1)
		go func() {
			_, err := c.Get(context.Background(), "price", eurusd, time.Minute, Interactive)
			first <- err
		}()
		synctest.Wait() // the first caller is inside the upstream request

		ctx, cancel := context.WithCancel(context.Background())
		second := make(chan error, 1)
		go func() {
			_, err := c.Get(ctx, "price", eurusd, time.Minute, Interactive)
			second <- err
		}()
		synctest.Wait() // the second caller waits for the first one's answer

		cancel()
		if err := <-second; !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled waiter got %v, want context.Canceled", err)
		}

		close(release)
		if err := <-first; err != nil {
			t.Errorf("the request in flight failed with %v after a waiter left", err)
		}
	})
}

func TestClientBackgroundLeavesCreditsForInteractive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(serve(respond(http.StatusOK, priceBody)))
		cfg.CreditsPerMinute, cfg.InteractiveReserve = 3, 1
		c := NewClient(cfg)
		get := func(symbol string, p Priority) error {
			_, err := c.Get(context.Background(), "price", url.Values{"symbol": {symbol}}, time.Minute, p)
			return err
		}

		start := time.Now()
		for _, symbol := range []string{"AAPL", "MSFT"} {
			if err := get(symbol, Background); err != nil {
				t.Fatalf("background Get %s: %v", symbol, err)
			}
		}
		refresh := make(chan error, 1)
		go func() { refresh <- get("NVDA", Background) }()

		synctest.Wait()
		select {
		case err := <-refresh:
			t.Fatalf("third background request returned (%v), want it to wait: the last credit is reserved", err)
		default:
		}
		if err := get("TSLA", Interactive); err != nil {
			t.Fatalf("interactive Get: %v", err)
		}
		if got := time.Since(start); got != 0 {
			t.Errorf("interactive request waited %v behind background work, want no wait", got)
		}

		if err := <-refresh; err != nil {
			t.Fatalf("background Get: %v", err)
		}
		if got, want := time.Since(start), untilMinute(start, 1); got != want {
			t.Errorf("background request went out after %v, want %v: with the next minute's credits", got, want)
		}
	})
}

func TestClientFollowsCreditsReportedByAPI(t *testing.T) {
	const budget = 50
	tests := []struct {
		name   string
		header string
		want   int
	}{
		{name: "another process spent credits on the same key", header: "7", want: 7},
		{name: "no header", header: "", want: 1},
		{name: "unreadable header", header: "many", want: 1},
		{name: "more than the budget", header: "100000", want: budget},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := testConfig(serve(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					if tc.header != "" {
						w.Header().Set("Api-Credits-Used", tc.header)
					}
					_, _ = io.WriteString(w, priceBody)
				})))
				cfg.CreditsPerMinute = budget
				c := NewClient(cfg)

				if _, err := c.Get(context.Background(), "price", eurusd, time.Minute, Interactive); err != nil {
					t.Fatalf("Get: %v", err)
				}
				if got := c.Stats().Credits.UsedThisMin; got != tc.want {
					t.Errorf("credits used this minute = %d, want %d", got, tc.want)
				}
			})
		})
	}
}

// An outage is not an answer: once the upstream recovers, the next Get must
// ask again instead of serving the cached failure for the rest of the TTL.
func TestClientDoesNotCacheOutages(t *testing.T) {
	for _, tc := range transientFailures {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int64
				c := NewClient(testConfig(failFirst(maxAttempts, &calls, tc.fail, serve(respond(http.StatusOK, priceBody)))))

				start := time.Now()
				if _, err := c.Get(context.Background(), "price", eurusd, 24*time.Hour, Interactive); err == nil {
					t.Fatal("Get succeeded, want an error while the upstream is down")
				}
				// 500ms + 1s + 1.5s between four attempts, nothing after the last.
				if got, want := time.Since(start), 3*time.Second; got != want {
					t.Errorf("gave up after %v, want %v", got, want)
				}
				body, err := c.Get(context.Background(), "price", eurusd, 24*time.Hour, Interactive)
				if err != nil || string(body) != priceBody {
					t.Fatalf("Get after recovery = %s, %v; want the fresh response", body, err)
				}
			})
		})
	}
}

// A caller sharing someone else's request must not fail because that
// someone gave up.
func TestClientWaiterSurvivesLeaderCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		release := make(chan struct{})
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				select { // the leader's request hangs until it is cancelled
				case <-r.Context().Done():
					return nil, r.Context().Err()
				case <-release:
				}
			}
			return serve(respond(http.StatusOK, priceBody))(r)
		})
		c := NewClient(testConfig(transport))

		leaderCtx, cancel := context.WithCancel(context.Background())
		leader := make(chan error, 1)
		go func() {
			_, err := c.Get(leaderCtx, "price", eurusd, time.Minute, Interactive)
			leader <- err
		}()
		synctest.Wait() // the leader is in flight

		waiter := make(chan error, 1)
		go func() {
			body, err := c.Get(context.Background(), "price", eurusd, time.Minute, Interactive)
			if err == nil && string(body) != priceBody {
				err = errors.New("wrong body: " + string(body))
			}
			waiter <- err
		}()
		synctest.Wait() // the waiter has joined the leader's request

		cancel()
		if err := <-leader; !errors.Is(err, context.Canceled) {
			t.Errorf("leader: %v, want context.Canceled", err)
		}
		if err := <-waiter; err != nil {
			t.Errorf("waiter: %v, want its own successful request", err)
		}
		close(release)
	})
}
