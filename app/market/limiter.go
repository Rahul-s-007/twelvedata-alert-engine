package market

import (
	"context"
	"sync"
	"time"
)

// Priority orders callers competing for API credits.
type Priority int

const (
	// Interactive is work a caller is waiting on: a backtest, or warming
	// up a rule that was just created.
	Interactive Priority = iota
	// Background is scheduled refresh work. It leaves a reserve of credits
	// so interactive calls are not starved behind a long refresh queue.
	Background
)

// Limiter spends a per-minute credit budget. Twelve Data counts credits in
// wall-clock minutes, so the window is the clock minute, not a sliding one:
// when the budget is spent, callers sleep until the next minute starts.
type Limiter struct {
	limit   int
	reserve int
	now     func() time.Time

	mu     sync.Mutex
	window time.Time // start of the current minute
	used   int
	total  uint64
	waits  uint64
}

// NewLimiter allows limit credits per minute, keeping reserve of them for
// interactive callers.
func NewLimiter(limit, reserve int) *Limiter {
	if reserve >= limit {
		reserve = limit / 2
	}
	return &Limiter{limit: limit, reserve: reserve, now: time.Now}
}

// Wait blocks until one credit is available and takes it.
func (l *Limiter) Wait(ctx context.Context, p Priority) error {
	for {
		l.mu.Lock()
		now := l.now()
		l.roll(now)
		allowed := l.limit
		if p == Background {
			allowed -= l.reserve
		}
		if l.used < allowed {
			l.used++
			l.total++
			l.mu.Unlock()
			return nil
		}
		l.waits++
		// Wake just after the minute turns; the margin covers clock skew
		// between this host and the API.
		sleep := l.window.Add(time.Minute + 250*time.Millisecond).Sub(now)
		l.mu.Unlock()

		t := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

// Exhaust records that the API answered 429: the minute's credits are gone,
// whatever this limiter believed, so everyone waits for the next minute.
func (l *Limiter) Exhaust() {
	l.mu.Lock()
	l.roll(l.now())
	l.used = l.limit
	l.mu.Unlock()
}

// Observe aligns the limiter with the credits the API reports as used this
// minute. Another process on the same key spends from the same budget.
func (l *Limiter) Observe(usedByAPI int) {
	l.mu.Lock()
	l.roll(l.now())
	if usedByAPI > l.used {
		l.used = min(usedByAPI, l.limit)
	}
	l.mu.Unlock()
}

func (l *Limiter) roll(now time.Time) {
	if w := now.Truncate(time.Minute); !w.Equal(l.window) {
		l.window, l.used = w, 0
	}
}

// LimiterStats is a snapshot for the status endpoint.
type LimiterStats struct {
	Limit        int    `json:"limit_per_minute"`
	UsedThisMin  int    `json:"used_this_minute"`
	TotalCredits uint64 `json:"total_credits"`
	Waits        uint64 `json:"waits_for_next_minute"`
}

// Stats returns a snapshot.
func (l *Limiter) Stats() LimiterStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(l.now())
	return LimiterStats{Limit: l.limit, UsedThisMin: l.used, TotalCredits: l.total, Waits: l.waits}
}
