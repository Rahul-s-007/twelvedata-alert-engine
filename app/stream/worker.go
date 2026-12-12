package stream

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"alertengine/app/market"
)

const (
	// historyBars is how many candles a series is warmed up with. EMA-type
	// indicators carry their whole past; this many bars puts the longest
	// supported period well inside the 0.5% the API comparison allows.
	historyBars    = 1500
	historyLoaders = 4
	historyTTL     = 20 * time.Second
	retryTransient = 15 * time.Second
	retryNoData    = 5 * time.Minute
	// followUpAfter is when a series is loaded a second time. The API
	// publishes a candle a minute or two after it closes, so the first
	// load can miss the newest candle; by then it is there.
	followUpAfter = 3 * time.Minute
)

// Worker runs the engine's background jobs: the WebSocket feed and the
// loading of candle history for indicator warm-up.
type Worker struct {
	service *Service
	client  *market.Client
	feed    *market.Feed
	log     *slog.Logger

	connects atomic.Uint64

	mu       sync.Mutex
	followed map[warmKey]bool
}

// NewWorker wires the feed to the engine.
func NewWorker(service *Service, client *market.Client, feedURL, apiKey string, log *slog.Logger) *Worker {
	w := &Worker{service: service, client: client, log: log, followed: make(map[warmKey]bool)}
	w.feed = market.NewFeed(market.FeedConfig{
		URL: feedURL, APIKey: apiKey, Logger: log,
		Desired: service.LiveSymbols,
		OnTick:  service.Ingest,
		OnConnect: func() {
			// After a reconnect ticks were missed and candles built here
			// may have holes: reload history. The first connection needs
			// nothing, rules request history as they bind.
			if w.connects.Add(1) > 1 {
				service.RefreshHistory()
			}
		},
	})
	return w
}

// Feed exposes the feed for status reporting.
func (w *Worker) Feed() *market.Feed { return w.feed }

// Run blocks until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	for range historyLoaders {
		go w.loadHistory(ctx)
	}
	w.feed.Run(ctx)
}

func (w *Worker) loadHistory(ctx context.Context) {
	q := w.service.warm
	for {
		key, ok := q.take()
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-q.wake:
				continue
			}
		}
		// More may be queued than the one wake-up token says.
		select {
		case q.wake <- struct{}{}:
		default:
		}
		fetchedAt := time.Now()
		series, err := w.client.Candles(ctx, key.symbol, key.interval, historyBars, historyTTL, market.Interactive)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			delay := retryTransient
			if market.IsNoData(err) {
				delay = retryNoData
			}
			w.log.Warn("history load failed; rules on this series wait", "symbol", key.symbol, "interval", key.interval, "retry_in", delay, "error", err)
			time.AfterFunc(delay, func() {
				if w.service.isLive(key.symbol) {
					q.request(key.symbol, key.interval)
				}
			})
			continue
		}
		w.service.ApplyHistory(key.symbol, key.interval, series.Candles, fetchedAt)
		w.followUp(key)
	}
}

// followUp reloads a series once, a few minutes after its first load.
func (w *Worker) followUp(key warmKey) {
	w.mu.Lock()
	first := !w.followed[key]
	w.followed[key] = true
	w.mu.Unlock()
	if !first {
		return
	}
	time.AfterFunc(followUpAfter, func() {
		if w.service.isLive(key.symbol) {
			w.service.warm.request(key.symbol, key.interval)
			return
		}
		w.mu.Lock()
		delete(w.followed, key)
		w.mu.Unlock()
	})
}
