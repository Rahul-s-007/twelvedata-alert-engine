package daily

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"alertengine/app/alert"
	"alertengine/app/apierr"
	"alertengine/app/condition"
	"alertengine/app/market"
	"alertengine/app/rule"
	"alertengine/app/storage"
)

const (
	defaultDays = 30
	maxDays     = 4000
	// liveDays is the window the scheduled evaluation looks at. It equals
	// the default backtest window so both share cached API responses.
	liveDays = defaultDays
)

// Service evaluates daily rules.
type Service struct {
	client *market.Client
	alerts *alert.Service
	store  *storage.Store
	log    *slog.Logger
	now    func() time.Time

	mu       sync.Mutex
	bySymbol map[string]map[string]*rule.Rule // symbol -> rule ID -> rule
	due      map[string]time.Time             // symbol -> next evaluation
	newsDue  map[string]time.Time             // symbol -> next news poll
	retries  map[string]int                   // symbol -> checks without a new candle
	running  map[string]bool
	// again marks symbols that got a new rule while being evaluated: the
	// run in progress may have missed it, so they are evaluated once more.
	again map[string]bool
	wake  chan struct{}
}

// NewService returns the daily service.
func NewService(client *market.Client, alerts *alert.Service, store *storage.Store, log *slog.Logger) *Service {
	return &Service{
		client: client, alerts: alerts, store: store, log: log, now: time.Now,
		bySymbol: make(map[string]map[string]*rule.Rule),
		due:      make(map[string]time.Time), newsDue: make(map[string]time.Time),
		retries: make(map[string]int), running: make(map[string]bool), again: make(map[string]bool),
		wake: make(chan struct{}, 1),
	}
}

// RuleAdded implements rule.Observer: the rule's symbols are evaluated as
// soon as the scheduler gets to them.
func (s *Service) RuleAdded(r *rule.Rule) {
	if r.Mode != condition.ModeDaily {
		return
	}
	s.mu.Lock()
	now := s.now()
	for _, symbol := range r.Symbols {
		if s.bySymbol[symbol] == nil {
			s.bySymbol[symbol] = make(map[string]*rule.Rule)
		}
		s.bySymbol[symbol][r.ID] = r
		s.due[symbol] = now
		if s.running[symbol] {
			s.again[symbol] = true
		}
		if r.Profile.News {
			s.newsDue[symbol] = now
		}
	}
	s.mu.Unlock()
	s.signal()
}

// RuleRemoved implements rule.Observer.
func (s *Service) RuleRemoved(r *rule.Rule) {
	if r.Mode != condition.ModeDaily {
		return
	}
	var ops []storage.Op
	s.mu.Lock()
	for _, symbol := range r.Symbols {
		delete(s.bySymbol[symbol], r.ID)
		if len(s.bySymbol[symbol]) == 0 {
			delete(s.bySymbol, symbol)
			delete(s.due, symbol)
			delete(s.newsDue, symbol)
			delete(s.retries, symbol)
			delete(s.again, symbol)
		}
		ops = append(ops, storage.Delete(stateKey(r.ID, symbol)))
	}
	s.mu.Unlock()
	if err := s.store.Write(ops...); err != nil {
		s.log.Error("forget daily rule state", "rule", r.ID, "error", err)
	}
}

func (s *Service) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// BacktestAlert is one firing a backtest found.
type BacktestAlert struct {
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"`
	Values      map[string]float64 `json:"values"`
}

// BacktestResult is the response of a backtest.
type BacktestResult struct {
	Alerts []BacktestAlert `json:"alerts"`
	// Skipped lists symbols the API has no daily data for.
	Skipped []string `json:"skipped_symbols,omitempty"`
}

// Backtest replays the rule over the last days closed daily candles of each
// of its symbols and reports what would have fired.
func (s *Service) Backtest(ctx context.Context, r *rule.Rule, daysParam string) (*BacktestResult, error) {
	days := defaultDays
	if daysParam != "" {
		n, err := strconv.Atoi(daysParam)
		if err != nil || n < 1 || n > maxDays {
			return nil, apierr.New(apierr.Invalid, "days: must be a whole number between 1 and %d, got %q", maxDays, daysParam)
		}
		days = n
	}
	if !r.Profile.Backtestable {
		return nil, apierr.New(apierr.Invalid, "rule %s uses intraday indicators; a backtest replays daily candles, so it needs a rule on price, %s indicators or fields", r.ID, condition.DailyInterval)
	}

	type outcome struct {
		alerts  []BacktestAlert
		skipped bool
		err     error
	}
	results := make([]outcome, len(r.Symbols))
	var wg sync.WaitGroup
	slots := make(chan struct{}, 8)
	for i, symbol := range r.Symbols {
		wg.Add(1)
		go func() {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			frames, err := s.timeline(ctx, r, symbol, days, 0, market.Interactive)
			switch {
			case market.IsNoData(err) || (err == nil && len(frames) == 0):
				results[i].skipped = true
			case err != nil:
				results[i].err = upstream(symbol, err)
			default:
				results[i].alerts = fires(symbol, frames, days)
			}
		}()
	}
	wg.Wait()

	res := &BacktestResult{Alerts: []BacktestAlert{}}
	for i, o := range results {
		if o.err != nil {
			return nil, o.err
		}
		if o.skipped {
			res.Skipped = append(res.Skipped, r.Symbols[i])
		}
		res.Alerts = append(res.Alerts, o.alerts...)
	}
	return res, nil
}

// fires applies the firing rule to a timeline: a rule fires on the day its
// condition becomes true and not again until it has been false. The day
// before the window primes the state, exactly as if the engine had been
// running before the window began.
func fires(symbol string, frames []frame, days int) []BacktestAlert {
	start := max(len(frames)-days, 0)
	active := start > 0 && frames[start-1].holds
	var out []BacktestAlert
	for _, f := range frames[start:] {
		if f.holds && !active {
			out = append(out, BacktestAlert{Symbol: symbol, TriggeredAt: f.date, Values: f.values})
		}
		active = f.holds
	}
	return out
}

// state is the persisted trigger state of one daily rule on one symbol.
type state struct {
	Active      bool      `json:"active"`
	LastDate    string    `json:"last_date"`
	EvaluatedAt time.Time `json:"evaluated_at"`
}

func stateKey(ruleID, symbol string) string { return "daily/" + ruleID + "/" + symbol }

func (s *Service) loadState(ruleID, symbol string) state {
	var st state
	if raw, ok := s.store.Get(stateKey(ruleID, symbol)); ok {
		_ = json.Unmarshal(raw, &st)
	}
	return st
}

// evaluate runs every daily rule on symbol against its latest closed
// candles and raises alerts. It returns the exchange location and the date
// of the latest closed candle, which the scheduler uses to decide when to
// look again.
func (s *Service) evaluate(ctx context.Context, symbol string) (loc *time.Location, latest string, err error) {
	series, err := s.client.Candles(ctx, symbol, condition.DailyInterval, liveDays+lookbehind, seriesTTL, market.Background)
	if err != nil {
		return nil, "", err
	}
	candles := closed(series, s.now())
	if len(candles) == 0 {
		return series.Location, "", nil
	}
	latest = candles[len(candles)-1].Date

	s.mu.Lock()
	rules := make([]*rule.Rule, 0, len(s.bySymbol[symbol]))
	for _, r := range s.bySymbol[symbol] {
		rules = append(rules, r)
	}
	s.mu.Unlock()

	for _, r := range rules {
		st := s.loadState(r.ID, symbol)
		// Nothing new to judge: same candle, and fundamentals are not due
		// for a refresh. This is what keeps a quiet day at one credit per
		// symbol however many rules watch it.
		if st.LastDate == latest && s.now().Sub(st.EvaluatedAt) < fundamentalsTTL {
			continue
		}
		frames, err := s.timeline(ctx, r, symbol, liveDays, 0, market.Background)
		if err != nil {
			if market.IsNoData(err) {
				continue
			}
			return series.Location, latest, err
		}
		if err := s.advance(r, symbol, st, frames); err != nil {
			return series.Location, latest, err
		}
	}
	return series.Location, latest, nil
}

// advance moves a rule's trigger state over candles it has not judged yet
// and commits the alerts with the new state in one batch.
func (s *Service) advance(r *rule.Rule, symbol string, st state, frames []frame) error {
	if len(frames) == 0 {
		return nil
	}
	// A new rule starts at the latest closed candle: it fires now if its
	// condition holds, like a stream rule on its first tick. Afterwards
	// every candle since the last one judged is replayed in order, so
	// days missed while the engine was down still alert, once each.
	from := len(frames) - 1
	if st.LastDate != "" {
		for from > 0 && frames[from-1].date >= st.LastDate {
			from--
		}
	}
	var alerts []*alert.Alert
	for _, f := range frames[from:] {
		if f.holds && !st.Active {
			vals := make(map[string]any, len(f.values))
			for k, v := range f.values {
				vals[k] = v
			}
			alerts = append(alerts, &alert.Alert{
				ID:          alert.ID(r.ID, symbol, "day:"+f.date),
				RuleID:      r.ID,
				RuleName:    r.Name,
				UserID:      r.UserID,
				Symbol:      symbol,
				TriggeredAt: alert.Time{Time: f.time},
				DetectedAt:  alert.Time{Time: s.now().UTC()},
				Values:      vals,
			})
		}
		st.Active = f.holds
		st.LastDate = f.date
	}
	st.EvaluatedAt = s.now().UTC()
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return s.alerts.Commit(alerts, []storage.Op{storage.Put(stateKey(r.ID, symbol), raw)})
}
