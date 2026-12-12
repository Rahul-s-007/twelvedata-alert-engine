// Package stream is the tick engine: it turns price ticks into candles,
// indicators and alerts. Ticks from the WebSocket feed and from POST
// /eval/ticks enter through the same shards and the same onTick.
package stream

import (
	"context"
	"hash/fnv"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	"alertengine/app/alert"
	"alertengine/app/apierr"
	"alertengine/app/condition"
	"alertengine/app/httpx"
	"alertengine/app/market"
	"alertengine/app/metrics"
	"alertengine/app/rule"
	"alertengine/app/storage"
)

// Service is the stream engine.
type Service struct {
	shards  []*shard
	store   *storage.Store
	log     *slog.Logger
	latency *metrics.Histogram

	// feedMu makes checking an eval request and queueing it one step.
	// fed is the time of the last tick fed for each symbol; it starts
	// from the restored symbol state, so the order check survives a
	// restart.
	feedMu sync.Mutex
	fed    map[string]time.Time

	mu   sync.Mutex
	live map[string]int // live symbol -> number of stream rules on it
	warm *warmQueue
}

// NewService builds the engine with one shard per CPU, restoring symbol
// state from the store. Call Start before feeding it.
func NewService(store *storage.Store, alerts *alert.Service, shards int, log *slog.Logger) (*Service, error) {
	s := &Service{
		store: store, log: log, latency: &metrics.Histogram{},
		live: make(map[string]int), warm: newWarmQueue(), fed: make(map[string]time.Time),
	}
	for i := range shards {
		s.shards = append(s.shards, &shard{
			id: i, in: make(chan event, queueLen), symbols: make(map[string]*symbolState),
			alerts: alerts, store: store, log: log, latency: s.latency,
		})
	}
	err := store.Scan("sym/", func(key string, value []byte) error {
		name := strings.TrimPrefix(key, "sym/")
		sym, err := restoreSymbol(name, value)
		if err != nil {
			log.Error("stored symbol state skipped", "symbol", name, "error", err)
			return nil
		}
		s.shardFor(name).symbols[name] = sym
		if sym.seq > 0 {
			s.fed[name] = sym.lastTime
		}
		return nil
	})
	return s, err
}

// Start runs the shard goroutines until ctx is cancelled.
func (s *Service) Start(ctx context.Context) {
	for _, sh := range s.shards {
		go sh.run(ctx)
	}
}

func (s *Service) shardFor(symbol string) *shard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(symbol))
	return s.shards[h.Sum32()%uint32(len(s.shards))]
}

// RuleAdded implements rule.Observer. The rule is bound on each symbol's
// shard, queued behind ticks already accepted, so a tick sees exactly the
// rules that existed when it arrived.
func (s *Service) RuleAdded(r *rule.Rule) {
	if r.Mode != condition.ModeStream {
		return
	}
	for _, symbol := range r.Symbols {
		if !isEval(symbol) {
			s.mu.Lock()
			s.live[symbol]++
			s.mu.Unlock()
		}
		sh := s.shardFor(symbol)
		sh.in <- event{control: func(*changeset) { sh.attach(r, symbol, s.warm.request) }}
	}
}

// RuleRemoved implements rule.Observer.
func (s *Service) RuleRemoved(r *rule.Rule) {
	if r.Mode != condition.ModeStream {
		return
	}
	for _, symbol := range r.Symbols {
		if !isEval(symbol) {
			s.mu.Lock()
			if s.live[symbol]--; s.live[symbol] <= 0 {
				delete(s.live, symbol)
			}
			s.mu.Unlock()
		}
		sh := s.shardFor(symbol)
		sh.in <- event{control: func(cs *changeset) { sh.detach(r, symbol, cs) }}
	}
}

// LiveSymbols returns the symbols that need a feed subscription.
func (s *Service) LiveSymbols() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.live))
	for symbol := range s.live {
		out = append(out, symbol)
	}
	return out
}

// Ingest queues one live tick. It blocks when the symbol's shard is full:
// backpressure reaches the socket instead of ticks being dropped.
func (s *Service) Ingest(t market.Tick) {
	s.shardFor(t.Symbol).in <- event{tick: t, received: time.Now()}
}

// Feed applies a batch of ticks and returns once every tick has been
// checked against the rules and its alerts are stored. The batch is all or
// nothing: if any tick is out of order, none is applied.
func (s *Service) Feed(ctx context.Context, ticks []market.Tick) error {
	done, err := s.queue(ticks)
	if err != nil {
		return err
	}
	// Waiting happens outside the lock, so requests that arrive together
	// share one commit and one fsync per shard.
	for _, ch := range done {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// queue checks a batch and, if every tick is in order, queues it on the
// shards. feedMu makes that one step, so a checked batch cannot be made
// out of order by another request. The check reads only the service's own
// record of the last tick fed per symbol and never waits for a shard,
// which may be busy writing to disk.
func (s *Service) queue(ticks []market.Tick) ([]chan struct{}, error) {
	s.feedMu.Lock()
	defer s.feedMu.Unlock()

	last := make(map[string]time.Time) // this batch on top of s.fed
	for i, t := range ticks {
		prev, seen := last[t.Symbol]
		if !seen {
			prev, seen = s.fed[t.Symbol]
		}
		if seen && t.Time.Before(prev) {
			return nil, apierr.New(apierr.Invalid,
				"ticks[%d]: %s timestamp %s is before the previous tick (%s); ticks for one symbol must be in timestamp order",
				i, t.Symbol, httpx.FormatTime(t.Time), httpx.FormatTime(prev))
		}
		last[t.Symbol] = t.Time
	}
	maps.Copy(s.fed, last)

	// Each shard runs its ticks through onTick, the same function live
	// ticks go through, and commits before signalling done. Requests
	// queued while a shard is committing are applied and committed
	// together.
	groups := make(map[*shard][]market.Tick)
	for _, t := range ticks {
		sh := s.shardFor(t.Symbol)
		groups[sh] = append(groups[sh], t)
	}
	done := make([]chan struct{}, 0, len(groups))
	for sh, group := range groups {
		ch := make(chan struct{})
		done = append(done, ch)
		sh.in <- event{done: ch, control: func(cs *changeset) {
			cs.durable = true
			for _, t := range group {
				sh.onTick(t, cs)
			}
		}}
	}
	return done, nil
}

// ApplyHistory installs candles loaded from /time_series for a live
// symbol's series.
func (s *Service) ApplyHistory(symbol, interval string, history []market.Candle, fetchedAt time.Time) {
	sh := s.shardFor(symbol)
	sh.in <- event{control: func(*changeset) {
		if sym := sh.symbols[symbol]; sym != nil {
			if sr := sym.series[interval]; sr != nil {
				sr.warm(history, fetchedAt)
			}
		}
	}}
}

// RefreshHistory asks for every live series to be reloaded, for example
// after the feed reconnects and ticks may have been missed.
func (s *Service) RefreshHistory() {
	for _, sh := range s.shards {
		sh.in <- event{control: func(*changeset) {
			for name, sym := range sh.symbols {
				if sym.eval {
					continue
				}
				for interval := range sym.series {
					s.warm.request(name, interval)
				}
			}
		}}
	}
}

// Stats is a snapshot for the status endpoint.
type Stats struct {
	Shards       int     `json:"shards"`
	Symbols      int     `json:"live_symbols"`
	Bindings     int64   `json:"rule_bindings"`
	Ticks        uint64  `json:"ticks"`
	Alerts       uint64  `json:"alerts_fired"`
	OutOfOrder   uint64  `json:"out_of_order_dropped"`
	Queued       int     `json:"queued_events"`
	WarmPending  int     `json:"history_loads_pending"`
	LatencyP50Ms float64 `json:"latency_p50_ms"`
	LatencyP99Ms float64 `json:"latency_p99_ms"`
	LatencyMaxMs float64 `json:"latency_max_ms"`
}

// Stats returns a snapshot.
func (s *Service) Stats() Stats {
	st := Stats{Shards: len(s.shards), WarmPending: s.warm.pending()}
	for _, sh := range s.shards {
		st.Ticks += sh.ticks.Load()
		st.Alerts += sh.fired.Load()
		st.OutOfOrder += sh.outOfOrder.Load()
		st.Bindings += sh.bindings.Load()
		st.Queued += len(sh.in)
	}
	s.mu.Lock()
	st.Symbols = len(s.live)
	s.mu.Unlock()
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	st.LatencyP50Ms, st.LatencyP99Ms, st.LatencyMaxMs = ms(s.latency.Quantile(0.5)), ms(s.latency.Quantile(0.99)), ms(s.latency.Max())
	return st
}

// warmQueue is the set of series waiting for history. A series is queued
// once however many rules ask for it.
type warmQueue struct {
	mu     sync.Mutex
	queued map[warmKey]bool
	order  []warmKey
	wake   chan struct{}
}

type warmKey struct{ symbol, interval string }

func newWarmQueue() *warmQueue {
	return &warmQueue{queued: make(map[warmKey]bool), wake: make(chan struct{}, 1)}
}

func (q *warmQueue) request(symbol, interval string) {
	key := warmKey{symbol, interval}
	q.mu.Lock()
	if !q.queued[key] {
		q.queued[key] = true
		q.order = append(q.order, key)
	}
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *warmQueue) take() (warmKey, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.order) == 0 {
		return warmKey{}, false
	}
	key := q.order[0]
	q.order = q.order[1:]
	delete(q.queued, key)
	return key, true
}

func (q *warmQueue) pending() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.order)
}

func (s *Service) isLive(symbol string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live[symbol] > 0
}
