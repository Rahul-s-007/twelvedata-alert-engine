package daily

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"alertengine/app/alert"
	"alertengine/app/market"
	"alertengine/app/rule"
)

const (
	evaluators = 8
	tick       = 2 * time.Second
	// A new daily candle is looked for shortly after it can close, then
	// with growing gaps: the API may lag, and on a day without trading no
	// candle comes at all.
	firstRecheck = 15 * time.Minute
	maxRecheck   = 2 * time.Hour
	errorRecheck = 2 * time.Minute
	noDataCheck  = 6 * time.Hour
	newsEvery    = 5 * time.Minute
	newsTTL      = 4 * time.Minute
)

// Worker schedules the evaluation of daily rules: each symbol is fetched
// when a new daily candle can exist, not on a fixed poll, which is what
// keeps thousands of instruments inside the credit budget.
type Worker struct {
	service *Service
}

// NewWorker returns the daily worker.
func NewWorker(service *Service) *Worker { return &Worker{service: service} }

// Run blocks until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	s := w.service
	jobs := make(chan job)
	var wg sync.WaitGroup
	for range evaluators {
		wg.Go(func() {
			for j := range jobs {
				if j.news {
					s.pollNews(ctx, j.symbol)
				} else {
					s.runSymbol(ctx, j.symbol)
				}
			}
		})
	}
	defer wg.Wait()
	defer close(jobs)

	timer := time.NewTicker(tick)
	defer timer.Stop()
	for {
		for _, j := range s.takeDue() {
			select {
			case jobs <- j:
			case <-ctx.Done():
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-s.wake:
		}
	}
}

type job struct {
	symbol string
	news   bool
}

// takeDue claims the symbols whose evaluation or news poll is due.
func (s *Service) takeDue() []job {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	var jobs []job
	for symbol, at := range s.due {
		if !at.After(now) && !s.running[symbol] {
			s.running[symbol] = true
			jobs = append(jobs, job{symbol: symbol})
		}
	}
	for symbol, at := range s.newsDue {
		if !at.After(now) {
			s.newsDue[symbol] = now.Add(newsEvery)
			jobs = append(jobs, job{symbol: symbol, news: true})
		}
	}
	return jobs
}

// runSymbol evaluates one symbol and schedules its next evaluation.
func (s *Service) runSymbol(ctx context.Context, symbol string) {
	loc, latest, err := s.evaluate(ctx, symbol)

	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.running, symbol)
	if _, tracked := s.due[symbol]; !tracked {
		return // every rule on it was deleted meanwhile
	}
	now := s.now()
	switch {
	case ctx.Err() != nil:
		return
	case s.again[symbol]:
		delete(s.again, symbol)
		s.due[symbol] = now
		s.signal()
	case market.IsNoData(err):
		s.log.Warn("no daily data for symbol; its rules cannot fire", "symbol", symbol, "error", err)
		s.due[symbol] = now.Add(noDataCheck)
	case err != nil:
		s.log.Warn("daily evaluation failed, will retry", "symbol", symbol, "error", err)
		s.due[symbol] = now.Add(errorRecheck)
	default:
		s.due[symbol] = s.nextCheck(symbol, loc, latest, now)
	}
}

// nextCheck decides when to look at symbol again. If the candle that
// should have closed most recently is in hand, sleep until the next close.
// If it is not (API lag, weekend, holiday), look again soon, backing off.
func (s *Service) nextCheck(symbol string, loc *time.Location, latest string, now time.Time) time.Time {
	jitter := time.Duration(rand.Int64N(int64(4*time.Minute))) + 20*time.Second
	if loc == nil {
		loc = time.UTC
	}
	upcoming := nextClose(now, loc)
	if latest >= lastClosedDay(now, loc) {
		delete(s.retries, symbol)
		return upcoming.Add(jitter)
	}
	wait := min(firstRecheck<<s.retries[symbol], maxRecheck)
	if wait < maxRecheck {
		s.retries[symbol]++
	}
	return minTime(now.Add(wait), upcoming.Add(jitter))
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// pollNews fetches the symbol's latest news and fires each news rule once
// per item that is fresh for it.
func (s *Service) pollNews(ctx context.Context, symbol string) {
	items, err := s.client.PressReleases(ctx, symbol, newsTTL, market.Background)
	if err != nil {
		if !market.IsNoData(err) && ctx.Err() == nil {
			s.log.Warn("news poll failed", "symbol", symbol, "error", err)
		}
		return
	}
	s.mu.Lock()
	var rules []*rule.Rule
	for _, r := range s.bySymbol[symbol] {
		if r.Profile.News {
			rules = append(rules, r)
		}
	}
	s.mu.Unlock()

	// Oldest first, so alerts come out in publication order.
	for i := len(items) - 1; i >= 0; i-- {
		item := items[i]
		for _, r := range rules {
			if !item.Time.After(r.CreatedAt.Add(-newsLookback(r))) {
				continue // published before the rule cared
			}
			id := alert.ID(r.ID, symbol, "news:"+item.ID)
			if s.alerts.Exists(id) {
				continue
			}
			// The rest of the condition is judged on the latest closed
			// candle, with the news operand at 1 for this item.
			frames, err := s.timeline(ctx, r, symbol, 1, 1, market.Background)
			if err != nil || len(frames) == 0 {
				if err != nil && ctx.Err() == nil {
					s.log.Warn("news rule evaluation failed", "symbol", symbol, "rule", r.ID, "error", err)
				}
				continue
			}
			last := frames[len(frames)-1]
			if !last.holds {
				continue
			}
			vals := map[string]any{"news_id": item.ID, "news_title": item.Title}
			for k, v := range last.values {
				vals[k] = v
			}
			a := &alert.Alert{
				ID: id, RuleID: r.ID, RuleName: r.Name, UserID: r.UserID, Symbol: symbol,
				TriggeredAt: alert.Time{Time: item.Time},
				DetectedAt:  alert.Time{Time: s.now().UTC()},
				Values:      vals,
			}
			if err := s.alerts.Commit([]*alert.Alert{a}, nil); err != nil {
				s.log.Error("store news alert", "rule", r.ID, "error", err)
			}
		}
	}
}
