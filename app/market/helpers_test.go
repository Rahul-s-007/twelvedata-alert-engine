package market

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
	_ "time/tzdata" // exchange time zones resolve the same on every machine

	"alertengine/internal/fakemarket"
)

const (
	testAPIKey = "test-key-3f9a1c"

	// waitLimit bounds every wait on something asynchronous, so a broken
	// feed fails the test instead of hanging it.
	waitLimit = 5 * time.Second

	// wakeMargin is how long after the minute turns the limiter wakes its
	// waiters.
	wakeMargin = 250 * time.Millisecond
)

// quietLogger discards everything. Retries and reconnects are logged by the
// code under test and are expected here.
func quietLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// roundTripFunc is an http.RoundTripper made of a function.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// serve answers requests by calling handler in process. No socket is
// involved, which keeps the REST tests off the network and lets them run in
// a synctest bubble, where waiting for the next minute takes no time.
func serve(handler http.Handler) roundTripFunc {
	return func(r *http.Request) (*http.Response, error) {
		req := httptest.NewRequestWithContext(r.Context(), r.Method, r.URL.String(), nil)
		req.Header = r.Header.Clone()
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Result(), nil
	}
}

// respond returns a handler that answers every request with status and body.
func respond(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

// counted counts the requests that reach next.
func counted(calls *atomic.Int64, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		next.ServeHTTP(w, r)
	})
}

// testConfig is a client configuration with a budget large enough that the
// limiter stays out of the way unless a test shrinks it.
func testConfig(transport http.RoundTripper) Config {
	return Config{
		BaseURL:            "http://twelvedata.test",
		APIKey:             testAPIKey,
		CreditsPerMinute:   600,
		InteractiveReserve: 100,
		CacheBytes:         1 << 20,
		HTTPClient:         &http.Client{Transport: transport},
		Logger:             quietLogger(),
	}
}

// untilMinute is how long a caller that started at start sleeps when it has
// to wait for the n-th next clock minute.
func untilMinute(start time.Time, n int) time.Duration {
	return start.Truncate(time.Minute).Add(time.Duration(n)*time.Minute + wakeMargin).Sub(start)
}

// await receives from ch, failing the test if nothing arrives in time.
func await[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitLimit):
		t.Fatalf("timed out waiting for %s", what)
	}
	var zero T
	return zero
}

// candlesFixture is a candles file in the format fakemarket loads.
const candlesFixture = `{
  "candles": {
    "AAPL": [
      {"date": "2026-12-08", "close": 277.18, "rsi_14": 58.31, "sma_20": 271.04},
      {"date": "2026-12-09", "close": 278.78, "rsi_14": 60.02, "sma_20": 271.66},
      {"date": "2026-12-10", "close": 276.4, "rsi_14": 55.47, "sma_20": 272.1},
      {"date": "2026-12-11", "close": 279.95, "rsi_14": 59.9, "sma_20": 272.83}
    ],
    "EUR/USD": [
      {"date": "2026-12-10", "close": 1.0841, "rsi_14": 47.2, "sma_20": 1.0855},
      {"date": "2026-12-11", "close": 1.0853, "rsi_14": 49.8, "sma_20": 1.0854}
    ]
  },
  "earnings": {
    "AAPL": {
      "meta": {"symbol": "AAPL", "name": "Apple Inc", "currency": "USD", "exchange": "NASDAQ"},
      "earnings": [
        {"date": "2026-10-29", "time": "After Hours", "eps_estimate": 1.76, "eps_actual": 1.85, "difference": 0.09, "surprise_prc": 5.11}
      ],
      "status": "ok"
    }
  }
}`

// newFakeMarket returns a fake Twelve Data loaded with candlesFixture.
func newFakeMarket(t *testing.T) *fakemarket.Server {
	t.Helper()
	path := filepath.Join(t.TempDir(), "candles.json")
	if err := os.WriteFile(path, []byte(candlesFixture), 0o600); err != nil {
		t.Fatalf("write candles fixture: %v", err)
	}
	fm, err := fakemarket.Load(path)
	if err != nil {
		t.Fatalf("load fake market: %v", err)
	}
	return fm
}
