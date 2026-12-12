package stream

import (
	"context"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"alertengine/app/alert"
	"alertengine/app/condition"
	"alertengine/app/market"
	"alertengine/app/metrics"
	"alertengine/app/rule"
	"alertengine/app/storage"
)

const (
	queueLen = 8192
	maxBatch = 1024
	// liveSaveEvery bounds how stale a live symbol's saved last price can
	// be. It only matters for detecting a crossing that happened while the
	// engine was down; see README, "Restart".
	liveSaveEvery = 2 * time.Second
)

// event is one unit of work for a shard: a tick, or a control function
// that must run on the shard goroutine in order with ticks.
type event struct {
	tick     market.Tick
	received time.Time
	control  func(cs *changeset)
	done     chan struct{} // closed once the event's batch is committed
}

// changeset collects everything one batch of events changed, so it can be
// committed to the store as a single atomic record.
type changeset struct {
	alerts  []*alert.Alert
	ops     []storage.Op
	touched []*symbolState
	// durable asks for the commit to reach the disk before the batch is
	// acknowledged, even if no alert fired.
	durable bool
}

func (cs *changeset) touch(s *symbolState) {
	if !s.inBatch {
		s.inBatch = true
		cs.touched = append(cs.touched, s)
	}
}

// shard owns a partition of symbols. One goroutine handles every event for
// its symbols, in arrival order: per-symbol ordering without locks.
type shard struct {
	id      int
	in      chan event
	symbols map[string]*symbolState
	alerts  *alert.Service
	store   *storage.Store
	log     *slog.Logger
	latency *metrics.Histogram

	// picked is scratch space for the bindings the level index selects
	// for a tick; only the shard's goroutine uses it.
	picked []*binding

	ticks      atomic.Uint64
	fired      atomic.Uint64
	outOfOrder atomic.Uint64
	bindings   atomic.Int64
}

func (sh *shard) run(ctx context.Context) {
	batch := make([]event, 0, maxBatch)
	var cs changeset
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-sh.in:
			batch = append(batch[:0], ev)
		}
		// Natural batching: take whatever else is already queued. Under
		// load batches grow and the cost per tick of the commit falls.
	drain:
		for len(batch) < maxBatch {
			select {
			case ev := <-sh.in:
				batch = append(batch, ev)
			default:
				break drain
			}
		}
		for i := range batch {
			if batch[i].control != nil {
				batch[i].control(&cs)
			} else {
				sh.onTick(batch[i].tick, &cs)
			}
		}
		sh.commit(&cs)
		now := time.Now()
		for i := range batch {
			if !batch[i].received.IsZero() {
				sh.latency.Record(now.Sub(batch[i].received))
			}
			if batch[i].done != nil {
				close(batch[i].done)
			}
			batch[i] = event{}
		}
	}
}

// onTick is the single path every tick takes, whether it came from the
// WebSocket feed or from POST /eval/ticks.
func (sh *shard) onTick(t market.Tick, cs *changeset) {
	s := sh.symbols[t.Symbol]
	if s == nil {
		s = newSymbol(t.Symbol)
		sh.symbols[t.Symbol] = s
	}
	if s.seq > 0 && t.Time.Before(s.lastTime) {
		// Eval ticks are validated before they get here. On the feed, an
		// event stamped with an older minute is a correction to the close
		// of a candle that is already closed, not a new price: it must not
		// move the current price or fire a rule. Closed candles are not
		// rewritten, so it is counted and left out.
		sh.outOfOrder.Add(1)
		return
	}
	sh.ticks.Add(1)
	s.apply(t)
	cs.touch(s)

	for _, b := range s.scan {
		sh.evaluate(s, b, t, cs)
	}
	sh.picked = s.levels.collect(sh.picked[:0], &s.price, s.seq)
	for _, b := range sh.picked {
		sh.evaluate(s, b, t, cs)
		s.levels.settle(b)
	}
}

// evaluate checks one binding against the tick just applied to its symbol
// and records what changed: an alert when the condition becomes true, the
// trigger bit either way.
func (sh *shard) evaluate(s *symbolState, b *binding, t market.Tick, cs *changeset) {
	if b.pending() {
		return
	}
	holds := b.bound.Eval()
	if holds == b.active {
		return
	}
	b.active = holds
	s.changed = true
	if !holds {
		// Re-armed: the next time the condition is true it fires.
		cs.ops = append(cs.ops, storage.Delete(triggerKey(b.rule.ID, s.name)))
		return
	}
	cs.ops = append(cs.ops, storage.Put(triggerKey(b.rule.ID, s.name), nil))
	cs.alerts = append(cs.alerts, &alert.Alert{
		ID:          alert.ID(b.rule.ID, s.name, alert.TickCause(s.seq, t.Time)),
		RuleID:      b.rule.ID,
		RuleName:    b.rule.Name,
		UserID:      b.rule.UserID,
		Symbol:      s.name,
		TriggeredAt: alert.Time{Time: t.Moment()},
		DetectedAt:  alert.Time{Time: time.Now().UTC()},
		Values:      values(b.bound),
	})
}

func values(b *condition.Bound) map[string]any {
	vals := b.Values()
	out := make(map[string]any, len(vals))
	for k, v := range vals {
		out[k] = v
	}
	return out
}

// commit writes the batch's alerts, trigger changes and symbol state as one
// record. Either all of it survives a crash or none of it does, so a
// restart can neither repeat an alert (the trigger flag is there) nor lose
// one that was acknowledged.
func (sh *shard) commit(cs *changeset) {
	now := time.Now()
	for _, s := range cs.touched {
		s.inBatch = false
		if sh.symbols[s.name] != s {
			continue // dropped later in the same batch
		}
		// A live symbol's state is saved every liveSaveEvery, and always in
		// the record of a batch that fired or re-armed one of its rules:
		// the trigger bits and the price they were decided on must not
		// come apart, or a restart would see the same crossing again.
		changed := s.changed
		s.changed = false
		if !s.eval && !changed && now.Sub(s.savedAt) < liveSaveEvery {
			continue
		}
		rec, err := s.record()
		if err != nil {
			sh.log.Error("encode symbol state", "symbol", s.name, "error", err)
			continue
		}
		s.savedAt = now
		cs.ops = append(cs.ops, storage.Put(symbolKey(s.name), rec))
	}
	var err error
	if len(cs.alerts) > 0 || cs.durable {
		err = sh.alerts.Commit(cs.alerts, cs.ops)
	} else {
		err = sh.store.Write(cs.ops...)
	}
	if err != nil {
		sh.log.Error("commit failed; state on disk is behind memory", "shard", sh.id, "error", err)
	}
	sh.fired.Add(uint64(len(cs.alerts)))
	*cs = changeset{alerts: cs.alerts[:0], ops: cs.ops[:0], touched: cs.touched[:0]}
}

// attach binds a rule to one of its symbols.
func (sh *shard) attach(r *rule.Rule, symbol string, warm func(symbol, interval string)) {
	s := sh.symbols[symbol]
	if s == nil {
		s = newSymbol(symbol)
		sh.symbols[symbol] = s
	}
	if s.bindings[r.ID] != nil {
		return
	}
	b := &binding{rule: r}
	missing := &condition.Sample{}
	b.bound = condition.Bind(r.Tree, func(o condition.Operand) *condition.Sample {
		switch o := o.(type) {
		case condition.Price:
			return &s.price
		case *condition.Indicator:
			sl, created := s.acquireSlot(o)
			b.slots = append(b.slots, sl)
			if created && sl.warming {
				warm(symbol, o.Interval)
			}
			return &sl.sample
		}
		// Operands the stream cannot serve never have a value, so their
		// comparisons are false. Rule classification keeps them out.
		return missing
	})
	// The trigger flag survives restarts: a rule that already fired for a
	// condition that is still true must not fire again.
	_, b.active = sh.store.Get(triggerKey(r.ID, symbol))
	s.bindings[r.ID] = b
	if level, crossing, ok := priceLevel(r.Tree); ok {
		b.indexed, b.crossing = true, crossing
		s.levels.add(level, b)
	} else {
		s.scan = append(s.scan, b)
	}
	sh.bindings.Add(1)
}

// detach removes a rule from a symbol and forgets its trigger state.
func (sh *shard) detach(r *rule.Rule, symbol string, cs *changeset) {
	s := sh.symbols[symbol]
	if s == nil {
		return
	}
	if b := s.bindings[r.ID]; b != nil {
		for _, sl := range b.slots {
			s.releaseSlot(sl)
		}
		delete(s.bindings, r.ID)
		if b.indexed {
			s.levels.remove(b)
		} else {
			s.scan = slices.DeleteFunc(s.scan, func(x *binding) bool { return x == b })
		}
		sh.bindings.Add(-1)
		cs.ops = append(cs.ops, storage.Delete(triggerKey(r.ID, symbol)))
	}
	if len(s.bindings) == 0 && !s.eval {
		// Nothing watches this live symbol any more: drop its state so
		// memory follows the set of active rules.
		delete(sh.symbols, symbol)
		cs.ops = append(cs.ops, storage.Delete(symbolKey(symbol)))
		return
	}
	cs.touch(s)
}

func symbolKey(symbol string) string { return "sym/" + symbol }

func triggerKey(ruleID, symbol string) string { return "trig/" + ruleID + "/" + symbol }
