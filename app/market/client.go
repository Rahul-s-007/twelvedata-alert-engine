// Package market is the only place that talks to Twelve Data: the REST
// client with its credit budget and cache, and the WebSocket price feed.
package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// APIError is an error answered by the API itself, as opposed to a failure
// to reach it. It is final for the request that caused it: asking again
// gives the same answer.
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("twelve data: %d %s", e.Code, e.Message) }

// IsNoData reports whether err is the API saying the request is valid but
// there is nothing to return: an unknown symbol, or an endpoint that does
// not apply to the instrument (earnings of an ETF).
func IsNoData(err error) bool {
	var api *APIError
	return errors.As(err, &api) && (api.Code == http.StatusBadRequest || api.Code == http.StatusNotFound)
}

// Config configures a Client.
type Config struct {
	BaseURL          string
	APIKey           string
	CreditsPerMinute int
	// InteractiveReserve is the share of the budget background work leaves
	// untouched.
	InteractiveReserve int
	CacheBytes         int
	HTTPClient         *http.Client
	Logger             *slog.Logger
}

// Client is a caching, credit-limited Twelve Data REST client.
type Client struct {
	base    string
	key     string
	hc      *http.Client
	log     *slog.Logger
	limiter *Limiter
	cache   *cache

	mu      sync.Mutex
	flights map[string]*flight

	calls     atomic.Uint64
	cacheHits atomic.Uint64
	throttled atomic.Uint64
	failures  atomic.Uint64
}

type flight struct {
	done chan struct{}
	body []byte
	err  error
}

// NewClient returns a client.
func NewClient(cfg Config) *Client {
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 20 * time.Second}
	}
	return &Client{
		base: cfg.BaseURL, key: cfg.APIKey, hc: hc, log: cfg.Logger,
		limiter: NewLimiter(cfg.CreditsPerMinute, cfg.InteractiveReserve),
		cache:   newCache(cfg.CacheBytes),
		flights: make(map[string]*flight),
	}
}

// Get returns the response body of endpoint for the query, from the cache
// when it is younger than ttl. Identical requests in flight are shared, so
// a burst of rules on one symbol costs one credit.
func (c *Client) Get(ctx context.Context, endpoint string, query url.Values, ttl time.Duration, p Priority) ([]byte, error) {
	key := endpoint + "?" + query.Encode()
	if e, ok := c.cache.get(key, time.Now()); ok {
		c.cacheHits.Add(1)
		return e.body, e.err
	}

	c.mu.Lock()
	if f, ok := c.flights[key]; ok {
		c.mu.Unlock()
		select {
		case <-f.done:
			if isCancellation(f.err) && ctx.Err() == nil {
				// The caller that made the request gave up; this one
				// has not, so it asks again.
				return c.Get(ctx, endpoint, query, ttl, p)
			}
			return f.body, f.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f := &flight{done: make(chan struct{})}
	c.flights[key] = f
	c.mu.Unlock()

	f.body, f.err = c.fetch(ctx, endpoint, query, p)
	var api *APIError
	if f.err == nil || (errors.As(f.err, &api) && api.Code < http.StatusInternalServerError) {
		// A 4xx is an answer too: cache it so a symbol without earnings
		// does not cost a credit on every evaluation. A 5xx is an outage
		// and must be asked again.
		c.cache.put(&cacheEntry{key: key, body: f.body, err: f.err, expires: time.Now().Add(ttl)})
	}
	c.mu.Lock()
	delete(c.flights, key)
	c.mu.Unlock()
	close(f.done)
	return f.body, f.err
}

func isCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

const maxAttempts = 4

func (c *Client) fetch(ctx context.Context, endpoint string, query url.Values, p Priority) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < maxAttempts; {
		if err := c.limiter.Wait(ctx, p); err != nil {
			return nil, err
		}
		body, status, err := c.do(ctx, endpoint, query)
		switch {
		case err != nil:
			lastErr = err
		case status == http.StatusTooManyRequests:
			// The minute's credits are spent. Do not retry now: wait for
			// the next minute, which is what Limiter.Wait does once told.
			// This does not count as an attempt; it is not a failure.
			c.throttled.Add(1)
			c.limiter.Exhaust()
			c.log.Warn("twelve data: out of credits, waiting for the next minute", "endpoint", endpoint)
			continue
		case status >= 500:
			lastErr = &APIError{Code: status, Message: apiMessage(body)}
		case status >= 400:
			return nil, &APIError{Code: status, Message: apiMessage(body)}
		default:
			return body, nil
		}
		attempt++
		c.failures.Add(1)
		if attempt == maxAttempts {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
		}
	}
	return nil, fmt.Errorf("twelve data: %s failed after %d attempts: %w", endpoint, maxAttempts, lastErr)
}

// do performs one request. The API reports errors both as HTTP statuses and
// as a 200 with {"status": "error", "code": N}; both come back as status.
func (c *Client) do(ctx context.Context, endpoint string, query url.Values) (body []byte, status int, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/"+endpoint+"?"+query.Encode(), nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "apikey "+c.key)
	c.calls.Add(1)
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err = io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, 0, err
	}
	if used, err := strconv.Atoi(resp.Header.Get("Api-Credits-Used")); err == nil {
		c.limiter.Observe(used)
	}
	status = resp.StatusCode
	if status == http.StatusOK {
		var envelope struct {
			Status string `json:"status"`
			Code   int    `json:"code"`
		}
		if json.Unmarshal(body, &envelope) == nil && envelope.Status == "error" && envelope.Code >= 400 {
			status = envelope.Code
		}
	}
	return body, status, nil
}

func apiMessage(body []byte) string {
	var envelope struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &envelope) == nil && envelope.Message != "" {
		return envelope.Message
	}
	if len(body) > 200 {
		body = body[:200]
	}
	return string(body)
}

// Stats is a snapshot for the status endpoint.
type Stats struct {
	Credits      LimiterStats `json:"credits"`
	Calls        uint64       `json:"calls"`
	CacheHits    uint64       `json:"cache_hits"`
	Throttled    uint64       `json:"throttled_429"`
	Failures     uint64       `json:"failed_attempts"`
	CacheEntries int          `json:"cache_entries"`
	CacheBytes   int          `json:"cache_bytes"`
}

// Stats returns a snapshot.
func (c *Client) Stats() Stats {
	entries, bytes := c.cache.stats()
	return Stats{
		Credits: c.limiter.Stats(), Calls: c.calls.Load(), CacheHits: c.cacheHits.Load(),
		Throttled: c.throttled.Load(), Failures: c.failures.Load(),
		CacheEntries: entries, CacheBytes: bytes,
	}
}
