package market

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The limiter works on wall-clock minutes. Every test here runs in a
// synctest bubble: the clock is virtual, starts at a fixed instant and only
// moves when every goroutine is blocked, so a wait for the next minute is
// exact and takes no real time.

// grants counts the credits of priority p that l hands out before it makes
// a caller wait. It gives up on the blocked call after a second, well short
// of the next minute.
func grants(t *testing.T, l *Limiter, p Priority) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	n := 0
	for {
		err := l.Wait(ctx, p)
		if errors.Is(err, context.DeadlineExceeded) {
			return n
		}
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		n++
	}
}

func TestLimiterBudget(t *testing.T) {
	tests := []struct {
		name           string
		limit, reserve int
		priority       Priority
		want           int
	}{
		{name: "interactive spends the whole budget", limit: 8, reserve: 3, priority: Interactive, want: 8},
		{name: "background leaves the reserve", limit: 8, reserve: 3, priority: Background, want: 5},
		{name: "no reserve", limit: 8, reserve: 0, priority: Background, want: 8},
		{name: "a reserve as large as the budget is halved", limit: 8, reserve: 8, priority: Background, want: 4},
		{name: "a reserve above the budget is halved", limit: 8, reserve: 20, priority: Background, want: 4},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := NewLimiter(tc.limit, tc.reserve)
				if got := grants(t, l, tc.priority); got != tc.want {
					t.Errorf("granted %d credits in one minute, want %d", got, tc.want)
				}
			})
		})
	}
}

func TestLimiterKeepsReserveForInteractive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewLimiter(5, 2)

		if got := grants(t, l, Background); got != 3 {
			t.Fatalf("background got %d credits, want 3", got)
		}
		if got := grants(t, l, Interactive); got != 2 {
			t.Errorf("interactive got %d credits after background stopped, want the reserve of 2", got)
		}

		st := l.Stats()
		if st.Limit != 5 || st.UsedThisMin != 5 || st.TotalCredits != 5 {
			t.Errorf("stats = %+v, want limit 5, used 5, total 5", st)
		}
		if st.Waits != 2 {
			t.Errorf("waits = %d, want 2: one refused background call and one refused interactive call", st.Waits)
		}
	})
}

func TestLimiterRefillsOnTheClockMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Start mid-minute: a sliding window would wait a full minute from
		// here, the clock-minute window only what is left of this one.
		time.Sleep(42 * time.Second)
		l := NewLimiter(2, 0)
		if got := grants(t, l, Interactive); got != 2 {
			t.Fatalf("granted %d credits, want 2", got)
		}

		start := time.Now()
		if err := l.Wait(context.Background(), Interactive); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if got, want := time.Since(start), untilMinute(start, 1); got != want {
			t.Errorf("waited %v for a credit, want %v: until just after the minute turns", got, want)
		}
		if st := l.Stats(); st.UsedThisMin != 1 || st.TotalCredits != 3 {
			t.Errorf("stats after the refill = %+v, want used 1 of the new minute, total 3", st)
		}
	})
}

func TestLimiterWaitStopsWithContext(t *testing.T) {
	t.Run("cancelled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := NewLimiter(1, 0)
			grants(t, l, Interactive)

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- l.Wait(ctx, Interactive) }()

			synctest.Wait()
			select {
			case err := <-done:
				t.Fatalf("Wait returned %v with the budget spent, want it to block", err)
			default:
			}

			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Errorf("Wait = %v, want context.Canceled", err)
			}
		})
	})

	t.Run("deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := NewLimiter(1, 0)
			grants(t, l, Interactive)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			start := time.Now()
			err := l.Wait(ctx, Interactive)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Wait = %v, want context.DeadlineExceeded", err)
			}
			if got := time.Since(start); got != 5*time.Second {
				t.Errorf("Wait returned after %v, want 5s: at the deadline", got)
			}
		})
	})

	t.Run("a refused caller takes no credit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := NewLimiter(1, 0)
			grants(t, l, Interactive)
			if st := l.Stats(); st.UsedThisMin != 1 || st.TotalCredits != 1 {
				t.Errorf("stats = %+v, want used 1, total 1", st)
			}
		})
	})
}

func TestLimiterExhaust(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewLimiter(10, 2)
		l.Exhaust()

		if st := l.Stats(); st.UsedThisMin != 10 {
			t.Errorf("used = %d after Exhaust, want the whole budget of 10", st.UsedThisMin)
		}
		for _, p := range []Priority{Interactive, Background} {
			if got := grants(t, l, p); got != 0 {
				t.Errorf("priority %d got %d credits in an exhausted minute, want 0", p, got)
			}
		}

		start := time.Now()
		if err := l.Wait(context.Background(), Interactive); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if got, want := time.Since(start), untilMinute(start, 1); got != want {
			t.Errorf("waited %v after Exhaust, want %v: until the next minute", got, want)
		}
	})
}

func TestLimiterObserve(t *testing.T) {
	tests := []struct {
		name     string
		spent    int
		observed int
		want     int
	}{
		{name: "catches up with another process on the same key", spent: 2, observed: 5, want: 5},
		{name: "never lowers its own count", spent: 5, observed: 3, want: 5},
		{name: "is capped at the budget", spent: 2, observed: 50, want: 10},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := NewLimiter(10, 0)
				for range tc.spent {
					if err := l.Wait(context.Background(), Interactive); err != nil {
						t.Fatalf("Wait: %v", err)
					}
				}
				l.Observe(tc.observed)
				if got := l.Stats().UsedThisMin; got != tc.want {
					t.Errorf("used = %d after Observe(%d) with %d spent, want %d", got, tc.observed, tc.spent, tc.want)
				}
			})
		})
	}
}

func TestLimiterSharesBudgetAmongConcurrentCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit, callers = 20, 50
		l := NewLimiter(limit, 0)

		var granted atomic.Int64
		var wg sync.WaitGroup
		for range callers {
			wg.Go(func() {
				if err := l.Wait(context.Background(), Interactive); err != nil {
					t.Errorf("Wait: %v", err)
					return
				}
				granted.Add(1)
			})
		}

		// Each minute lets exactly one budget through.
		for _, want := range []int64{20, 40, 50} {
			synctest.Wait()
			if got := granted.Load(); got != want {
				t.Fatalf("%d callers got a credit, want %d", got, want)
			}
			time.Sleep(time.Minute + wakeMargin)
		}
		wg.Wait()
		if got := l.Stats().TotalCredits; got != callers {
			t.Errorf("total credits = %d, want %d", got, callers)
		}
	})
}
