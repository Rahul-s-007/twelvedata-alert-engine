package stream

import (
	"encoding/json"
	"strings"
	"time"

	"alertengine/app/condition"
	"alertengine/app/indicator"
	"alertengine/app/market"
	"alertengine/app/rule"
)

// evalPrefix marks symbols that exist only for POST /eval/ticks: they are
// never subscribed on the feed, never warmed up from REST, and their whole
// state is persisted on every batch so a restart continues exactly.
const evalPrefix = "EVAL:"

// historyLen is how many closed candles a series keeps: enough to seed a
// new indicator of the longest supported period.
const historyLen = indicator.MaxPeriod + 6

// evalIntervals are built for every EVAL symbol from its first tick, so an
// indicator rule created later still finds candle history.
var evalIntervals = []string{"1min", "5min", "1h"}

func isEval(symbol string) bool { return strings.HasPrefix(symbol, evalPrefix) }

// symbolState is everything the engine knows about one symbol. It is owned
// by exactly one shard goroutine, so nothing in it is locked.
type symbolState struct {
	name     string
	eval     bool
	seq      uint64 // ticks applied
	lastTime time.Time
	price    condition.Sample
	series   map[string]*series

	// Every rule bound to the symbol, by rule ID. A tick evaluates the
	// bindings in scan, in the order they were bound, and those the level
	// index picks for it; each binding is in one of the two.
	bindings map[string]*binding
	scan     []*binding
	levels   levelIndex

	// saved holds indicator state read from the store, until the rule that
	// owns each indicator binds again after a restart.
	saved map[string]*slotRecord

	savedAt time.Time // last time the state was written to the store
	inBatch bool      // already listed in the current changeset
}

// series is the candle history of one interval and the indicators on it.
type series struct {
	interval string
	seconds  int64

	// The candle being built from ticks.
	open   bool
	bucket int64 // unix start
	close  float64

	// Closed candles, oldest first, at most historyLen.
	times  []int64
	closes []float64

	slots map[string]*slot // by operand key
}

// slot is one indicator output on a series, shared by every rule on the
// symbol that uses the same indicator.
type slot struct {
	op      *condition.Indicator
	ind     indicator.Indicator
	sample  condition.Sample
	refs    int
	warming bool // live symbols: waiting for history from /time_series
}

// binding is one rule bound to one symbol, with its trigger state.
type binding struct {
	rule  *rule.Rule
	bound *condition.Bound
	slots []*slot
	// active is true from the tick the rule fired until the condition is
	// next false. It is what makes one crossing one alert.
	active bool
	// started is false until the rule has been evaluated once. A crossing
	// needs a previous step, and the symbol's ticks from before the rule
	// existed are not steps the rule saw.
	started bool

	// For a binding in the level index: whether its operator is a
	// crossing, and the tick number at which it was last picked.
	indexed  bool
	crossing bool
	seen     uint64
}

func newSymbol(name string) *symbolState {
	s := &symbolState{
		name: name, eval: isEval(name),
		series: make(map[string]*series), bindings: make(map[string]*binding),
	}
	if s.eval {
		for _, interval := range evalIntervals {
			s.ensureSeries(interval)
		}
	}
	return s
}

func (s *symbolState) ensureSeries(interval string) *series {
	sr := s.series[interval]
	if sr == nil {
		// slots is made on first use: most symbols never carry an indicator.
		sr = &series{interval: interval, seconds: condition.StreamIntervals[interval]}
		s.series[interval] = sr
	}
	return sr
}

// acquireSlot returns the shared slot for an indicator operand, creating
// and seeding it from the series' candle history if it is new.
func (s *symbolState) acquireSlot(op *condition.Indicator) (sl *slot, created bool) {
	sr := s.ensureSeries(op.Interval)
	sl = sr.slots[op.Key()]
	if sl == nil {
		sl = newSlot(op)
		savedKey := op.Interval + "\x00" + op.Key()
		if rec := s.saved[savedKey]; rec != nil && json.Unmarshal(rec.State, sl.ind) == nil {
			sl.sample = rec.Sample
		} else {
			sl.seed(sr.closes)
		}
		delete(s.saved, savedKey)
		// A live symbol's local history is whatever ticks happened to
		// arrive; hold the slot back until real history is loaded.
		sl.warming = !s.eval
		if sr.slots == nil {
			sr.slots = make(map[string]*slot)
		}
		sr.slots[op.Key()] = sl
		created = true
	}
	sl.refs++
	return sl, created
}

func (s *symbolState) releaseSlot(sl *slot) {
	sl.refs--
	if sl.refs > 0 {
		return
	}
	sr := s.series[sl.op.Interval]
	delete(sr.slots, sl.op.Key())
	if len(sr.slots) == 0 && !s.eval {
		delete(s.series, sl.op.Interval)
	}
}

func newSlot(op *condition.Indicator) *slot {
	def, _ := indicator.Lookup(op.Name) // validated when the rule was parsed
	return &slot{op: op, ind: def.New(op.Numeric, op.Output)}
}

// seed replays closed candles into a fresh indicator. Afterwards the
// previous value equals the current one: loading history is not a step,
// so it can never look like a crossing.
func (sl *slot) seed(closes []float64) {
	def, _ := indicator.Lookup(sl.op.Name)
	sl.ind = def.New(sl.op.Numeric, sl.op.Output)
	for _, c := range closes {
		sl.ind.Push(c)
	}
	v, ok := sl.ind.Value()
	sl.sample.Cur = condition.Value{V: v, OK: ok}
	sl.sample.Prev = sl.sample.Cur
}

// apply advances the symbol by one tick: price, candles, indicators. Rule
// evaluation follows in the shard, which owns alerts and persistence.
func (s *symbolState) apply(t market.Tick) {
	s.seq++
	s.lastTime = t.Time
	s.price.Prev = s.price.Cur
	s.price.Cur = condition.Value{V: t.Price, OK: true}
	ts := t.Time.Unix()
	for _, sr := range s.series {
		for _, sl := range sr.slots {
			sl.sample.Prev = sl.sample.Cur
		}
		sr.advance(ts, t.Price)
	}
}

// advance feeds one tick into the candle being built. A candle closes when
// the first tick of a later interval arrives; an interval without ticks
// produces no candle, as in the API's own series.
func (sr *series) advance(ts int64, price float64) {
	bucket := ts - ts%sr.seconds
	switch {
	case !sr.open:
		sr.open, sr.bucket = true, bucket
	case bucket > sr.bucket:
		sr.closeCandle()
		sr.bucket = bucket
	}
	sr.close = price
}

func (sr *series) closeCandle() {
	sr.times = append(sr.times, sr.bucket)
	sr.closes = append(sr.closes, sr.close)
	if extra := len(sr.closes) - historyLen; extra > 0 {
		sr.times = append(sr.times[:0], sr.times[extra:]...)
		sr.closes = append(sr.closes[:0], sr.closes[extra:]...)
	}
	for _, sl := range sr.slots {
		sl.ind.Push(sr.close)
		v, ok := sl.ind.Value()
		sl.sample.Cur = condition.Value{V: v, OK: ok}
	}
}

// warm replaces the series' history with candles from /time_series and
// recomputes its indicators over them. fetchedAt decides which API candles
// were closed when they were read; newer candles this engine closed itself
// are kept on top.
func (sr *series) warm(history []market.Candle, fetchedAt time.Time) {
	cutoff := fetchedAt.Unix() - fetchedAt.Unix()%sr.seconds
	closes := make([]float64, 0, len(history)+8)
	times := make([]int64, 0, len(history)+8)
	newestAPI := int64(-1)
	for _, c := range history {
		ts := c.Time.Unix()
		switch {
		case ts < cutoff:
			times, closes = append(times, ts), append(closes, c.Close)
			newestAPI = ts
		case ts == cutoff && (!sr.open || sr.bucket < ts):
			// The API's open candle is ahead of anything built here (no
			// tick has arrived in this interval yet): continue from it.
			sr.open, sr.bucket, sr.close = true, ts, c.Close
		}
	}
	// The API publishes candles a little late, so candles closed here can
	// be newer than its newest: keep those. Where both have a candle the
	// API's wins, since it saw every trade.
	for i, ts := range sr.times {
		if ts > newestAPI {
			times, closes = append(times, ts), append(closes, sr.closes[i])
		}
	}
	for _, sl := range sr.slots {
		sl.seed(closes)
		sl.warming = false
	}
	if extra := len(closes) - historyLen; extra > 0 {
		times, closes = times[extra:], closes[extra:]
	}
	sr.times, sr.closes = times, closes
}

func (b *binding) pending() bool {
	for _, sl := range b.slots {
		if sl.warming {
			return true
		}
	}
	return false
}

// symbolRecord is the persisted form of a symbol's state.
type symbolRecord struct {
	Seq      uint64                   `json:"seq"`
	LastTime time.Time                `json:"last_time"`
	Price    condition.Sample         `json:"price"`
	Series   map[string]*seriesRecord `json:"series,omitempty"`
}

type seriesRecord struct {
	Open   bool                   `json:"open"`
	Bucket int64                  `json:"bucket"`
	Close  float64                `json:"close"`
	Times  []int64                `json:"times,omitempty"`
	Closes []float64              `json:"closes,omitempty"`
	Slots  map[string]*slotRecord `json:"slots,omitempty"`
}

type slotRecord struct {
	Sample condition.Sample `json:"sample"`
	State  json.RawMessage  `json:"state"`
}

// record encodes the symbol. Live symbols persist only the last tick: their
// candles and indicators are reloaded from /time_series after a restart,
// which is both smaller and fresher than anything saved here.
func (s *symbolState) record() ([]byte, error) {
	rec := symbolRecord{Seq: s.seq, LastTime: s.lastTime, Price: s.price}
	if s.eval {
		rec.Series = make(map[string]*seriesRecord, len(s.series))
		for name, sr := range s.series {
			sRec := &seriesRecord{
				Open: sr.open, Bucket: sr.bucket, Close: sr.close, Times: sr.times, Closes: sr.closes,
				Slots: make(map[string]*slotRecord, len(sr.slots)),
			}
			for key, sl := range sr.slots {
				state, err := json.Marshal(sl.ind)
				if err != nil {
					return nil, err
				}
				sRec.Slots[key] = &slotRecord{Sample: sl.sample, State: state}
			}
			rec.Series[name] = sRec
		}
	}
	return json.Marshal(rec)
}

// restoreSymbol rebuilds a symbol from its record. Indicator state is kept
// aside in saved until a rule binds the matching slot, since only a rule's
// operand knows how to construct the indicator.
func restoreSymbol(name string, data []byte) (*symbolState, error) {
	var rec symbolRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, err
	}
	s := newSymbol(name)
	s.seq, s.lastTime, s.price = rec.Seq, rec.LastTime, rec.Price
	for interval, sRec := range rec.Series {
		if _, ok := condition.StreamIntervals[interval]; !ok {
			continue
		}
		sr := s.ensureSeries(interval)
		sr.open, sr.bucket, sr.close = sRec.Open, sRec.Bucket, sRec.Close
		sr.times, sr.closes = sRec.Times, sRec.Closes
		for key, slRec := range sRec.Slots {
			if s.saved == nil {
				s.saved = make(map[string]*slotRecord)
			}
			s.saved[interval+"\x00"+key] = slRec
		}
	}
	return s, nil
}
