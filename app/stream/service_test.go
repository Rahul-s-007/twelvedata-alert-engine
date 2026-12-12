package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"alertengine/app/alert"
	"alertengine/app/apierr"
	"alertengine/app/market"
	"alertengine/app/rule"
	"alertengine/app/storage"
)

// engine is the stream service wired to real storage, rules and alerts in a
// temporary directory, the way cmd/serve wires it.
type engine struct {
	t      *testing.T
	dir    string
	store  *storage.Store
	rules  *rule.Service
	alerts *alert.Service
	stream *Service
	stop   context.CancelFunc
}

func start(t *testing.T, dir string) *engine {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := storage.Open(filepath.Join(dir, "store.log"), false)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	repo := alert.NewRepository(store, 1000)
	if err := repo.Load(); err != nil {
		t.Fatalf("load alerts: %v", err)
	}
	alerts := alert.NewService(repo)
	stream, err := NewService(store, alerts, 4, log)
	if err != nil {
		t.Fatalf("stream service: %v", err)
	}
	ctx, stop := context.WithCancel(context.Background())
	stream.Start(ctx)
	rules := rule.NewService(rule.NewRepository(store), log)
	rules.Subscribe(stream)
	if err := rules.Load(); err != nil {
		t.Fatalf("load rules: %v", err)
	}
	e := &engine{t: t, dir: dir, store: store, rules: rules, alerts: alerts, stream: stream, stop: stop}
	t.Cleanup(e.kill)
	return e
}

// kill stops the engine without any orderly shutdown of the stream state,
// like kill -9: whatever was not committed is gone.
func (e *engine) kill() {
	if e.store == nil {
		return
	}
	e.stop()
	if err := e.store.Close(); err != nil {
		e.t.Errorf("close store: %v", err)
	}
	e.store = nil
}

// restart kills the engine and starts a new one on the same directory.
func (e *engine) restart() *engine {
	e.t.Helper()
	e.kill()
	return start(e.t, e.dir)
}

func (e *engine) rule(user, symbol, cond string) *rule.Rule {
	e.t.Helper()
	body := fmt.Sprintf(`{"name": "test", "symbols": [%q], "condition": %s}`, symbol, cond)
	r, err := e.rules.Create(user, []byte(body))
	if err != nil {
		e.t.Fatalf("create rule: %v", err)
	}
	return r
}

func (e *engine) feed(ticks ...market.Tick) {
	e.t.Helper()
	if err := e.stream.Feed(context.Background(), ticks); err != nil {
		e.t.Fatalf("feed: %v", err)
	}
}

// fired returns the tick times of the user's alerts as seconds after t0.
func (e *engine) fired(user string) []int {
	e.t.Helper()
	list := e.alertsOf(user)
	out := make([]int, 0, len(list))
	for _, a := range list {
		out = append(out, int(a.TriggeredAt.Sub(t0)/time.Second))
	}
	return out
}

// alertsOf returns the user's alerts as the API lists them, decoded.
func (e *engine) alertsOf(user string) []*alert.Alert {
	e.t.Helper()
	docs, err := e.alerts.List(user, "", "")
	if err != nil {
		e.t.Fatalf("list alerts: %v", err)
	}
	out := make([]*alert.Alert, len(docs))
	for i, doc := range docs {
		out[i] = &alert.Alert{}
		if err := json.Unmarshal(doc, out[i]); err != nil {
			e.t.Fatalf("decode alert %s: %v", doc, err)
		}
	}
	return out
}

var t0 = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

// at builds a tick sec seconds after t0.
func at(symbol string, sec int, price float64) market.Tick {
	return market.Tick{Symbol: symbol, Price: price, Time: t0.Add(time.Duration(sec) * time.Second)}
}

func equal(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

const (
	priceAbove10   = `{"left": {"price": {}}, "op": "gt", "right": {"value": 10}}`
	crossesAbove10 = `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 10}}`
	priceAboveSMA3 = `{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1min", "time_period": 3}}}`
)

func TestRuleFiresOncePerCrossing(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("u1", "EVAL:A", priceAbove10)

	e.feed(at("EVAL:A", 0, 9), at("EVAL:A", 1, 11), at("EVAL:A", 2, 12), at("EVAL:A", 3, 13))
	if got := e.fired("u1"); !equal(got, []int{1}) {
		t.Fatalf("while the condition stays true: fired at %v, want [1]", got)
	}
	e.feed(at("EVAL:A", 4, 9), at("EVAL:A", 5, 11))
	if got := e.fired("u1"); !equal(got, []int{1, 5}) {
		t.Fatalf("after going false and true again: fired at %v, want [1 5]", got)
	}
}

func TestFirstTickCanFireButCannotCross(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("level", "EVAL:A", priceAbove10)
	e.rule("cross", "EVAL:A", crossesAbove10)

	e.feed(at("EVAL:A", 0, 11))
	if got := e.fired("level"); !equal(got, []int{0}) {
		t.Errorf("gt on the first tick: fired at %v, want [0]", got)
	}
	if got := e.fired("cross"); len(got) != 0 {
		t.Errorf("crosses_above without a previous tick: fired at %v, want none", got)
	}
	e.feed(at("EVAL:A", 1, 12), at("EVAL:A", 2, 10), at("EVAL:A", 3, 10.5), at("EVAL:A", 4, 11))
	if got := e.fired("cross"); !equal(got, []int{3}) {
		t.Errorf("crosses_above: fired at %v, want [3] (10 -> 10.5)", got)
	}
}

func TestTickOnlyReachesRulesOfItsSymbol(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("u1", "EVAL:A", priceAbove10)
	e.rule("u2", "EVAL:B", priceAbove10)

	e.feed(at("EVAL:B", 0, 50), at("EVAL:C", 0, 50))
	if got := e.fired("u1"); len(got) != 0 {
		t.Errorf("u1 has a rule on EVAL:A only, fired at %v", got)
	}
	if got := e.fired("u2"); !equal(got, []int{0}) {
		t.Errorf("u2: fired at %v, want [0]", got)
	}
}

func TestFeedIsAllOrNothing(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("u1", "EVAL:A", priceAbove10)
	e.feed(at("EVAL:A", 10, 5))

	err := e.stream.Feed(context.Background(), []market.Tick{
		at("EVAL:A", 11, 50), // would fire
		at("EVAL:B", 11, 1),
		at("EVAL:A", 9, 50), // before the previous tick
	})
	var bad *apierr.Error
	if !errors.As(err, &bad) || bad.Kind != apierr.Invalid {
		t.Fatalf("out-of-order batch: got %v, want an invalid-request error", err)
	}
	if got := e.fired("u1"); len(got) != 0 {
		t.Fatalf("a rejected batch applied a tick: fired at %v", got)
	}
	// The rejected batch must not have moved the clock either.
	e.feed(at("EVAL:A", 10, 50))
	if got := e.fired("u1"); !equal(got, []int{10}) {
		t.Fatalf("after the rejected batch: fired at %v, want [10]", got)
	}
}

func TestIndicatorUsesClosedCandles(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("u1", "EVAL:A", priceAboveSMA3)

	// Minute closes are 10, 20, 30; the SMA exists once the third candle
	// closes, which happens on the first tick of minute 3.
	e.feed(
		at("EVAL:A", 0, 99), at("EVAL:A", 30, 10),
		at("EVAL:A", 60, 20),
		at("EVAL:A", 120, 99), at("EVAL:A", 150, 30),
	)
	if got := e.fired("u1"); len(got) != 0 {
		t.Fatalf("before three candles closed: fired at %v", got)
	}
	e.feed(at("EVAL:A", 180, 20)) // closes candle 3: sma = 20, price 20 is not above
	e.feed(at("EVAL:A", 200, 21)) // same candle open, sma still 20
	if got := e.fired("u1"); !equal(got, []int{200}) {
		t.Fatalf("fired at %v, want [200]", got)
	}
	// Minute 3 closes at 21: sma(20, 30, 21) = 23.67, price 22 is below.
	e.feed(at("EVAL:A", 240, 22), at("EVAL:A", 250, 24))
	if got := e.fired("u1"); !equal(got, []int{200, 250}) {
		t.Fatalf("fired at %v, want [200 250]", got)
	}
}

func TestRestartKeepsRulesStateAndAlerts(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("level", "EVAL:A", priceAbove10)
	e.rule("cross", "EVAL:A", crossesAbove10)
	e.rule("sma", "EVAL:A", priceAboveSMA3)
	e.feed(
		at("EVAL:A", 0, 11), at("EVAL:A", 60, 9), at("EVAL:A", 120, 9), // closes 11, 9
		at("EVAL:A", 130, 8),
	)

	e = e.restart()
	if got := e.fired("level"); !equal(got, []int{0}) {
		t.Fatalf("alerts after restart: %v, want [0]", got)
	}
	// Still below 10, then above: the crossing needs the tick from before
	// the restart, and the SMA needs the candles from before it.
	e.feed(at("EVAL:A", 180, 12)) // closes minute 2 at 8: sma(11, 9, 8) = 9.33
	if got := e.fired("cross"); !equal(got, []int{180}) {
		t.Errorf("crossing across a restart: fired at %v, want [180]", got)
	}
	if got := e.fired("sma"); !equal(got, []int{180}) {
		t.Errorf("indicator across a restart: fired at %v, want [180]", got)
	}
	if got := e.fired("level"); !equal(got, []int{0, 180}) {
		t.Errorf("level rule: fired at %v, want [0 180]", got)
	}

	// A condition that was already true before the restart must not fire
	// again just because the process is new.
	e = e.restart()
	e.feed(at("EVAL:A", 190, 13))
	if got := e.fired("level"); !equal(got, []int{0, 180}) {
		t.Errorf("repeated after restart: fired at %v, want [0 180]", got)
	}
}

func TestReplayedTicksDoNotDuplicateAlerts(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("u1", "EVAL:A", priceAbove10)
	e.feed(at("EVAL:A", 0, 9), at("EVAL:A", 1, 11))

	// The same tick time is allowed (ticks share a second on the feed) and
	// the rule is already active, so nothing new is stored.
	e.feed(at("EVAL:A", 1, 11), at("EVAL:A", 1, 12))
	if got := e.fired("u1"); !equal(got, []int{1}) {
		t.Fatalf("fired at %v, want [1]", got)
	}
}

func TestDeletedRuleStopsFiring(t *testing.T) {
	e := start(t, t.TempDir())
	r := e.rule("u1", "EVAL:A", priceAbove10)
	e.feed(at("EVAL:A", 0, 11), at("EVAL:A", 1, 9))
	if err := e.rules.Delete("u1", r.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	e.feed(at("EVAL:A", 2, 11))
	if got := e.fired("u1"); !equal(got, []int{0}) {
		t.Fatalf("fired at %v, want [0]", got)
	}

	// A new rule on the same symbol starts from the symbol's current state.
	e.rule("u1", "EVAL:A", crossesAbove10)
	e.feed(at("EVAL:A", 3, 9), at("EVAL:A", 4, 11))
	if got := e.fired("u1"); !equal(got, []int{0, 4}) {
		t.Fatalf("fired at %v, want [0 4]", got)
	}
}

func TestLiveIndicatorWaitsForHistory(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("u1", "LIVE/USD", priceAboveSMA3)
	if got := e.stream.LiveSymbols(); len(got) != 1 || got[0] != "LIVE/USD" {
		t.Fatalf("live symbols: %v, want [LIVE/USD]", got)
	}

	// Until /time_series history arrives the SMA is unknown, so the rule
	// is not evaluated at all.
	e.feed(at("LIVE/USD", 600, 100))
	if got := e.fired("u1"); len(got) != 0 {
		t.Fatalf("fired at %v before warm-up", got)
	}

	history := []market.Candle{
		{Time: t0.Add(7 * time.Minute), Close: 10},
		{Time: t0.Add(8 * time.Minute), Close: 20},
		{Time: t0.Add(9 * time.Minute), Close: 30},
		{Time: t0.Add(10 * time.Minute), Close: 1000}, // still open at fetch time
	}
	e.stream.ApplyHistory("LIVE/USD", "1min", history, t0.Add(10*time.Minute+5*time.Second))
	e.feed(at("LIVE/USD", 610, 21)) // sma(10, 20, 30) = 20
	if got := e.fired("u1"); !equal(got, []int{610}) {
		t.Fatalf("after warm-up: fired at %v, want [610]", got)
	}
}

func TestManyRulesAndSymbols(t *testing.T) {
	e := start(t, t.TempDir())
	const symbols, users = 40, 25
	for u := range users {
		for s := range symbols {
			e.rule(fmt.Sprintf("u%d", u), fmt.Sprintf("EVAL:S%d", s), priceAbove10)
		}
	}
	var ticks []market.Tick
	for round := range 4 { // 9, 11, 9, 11: two crossings per symbol
		for s := range symbols {
			ticks = append(ticks, at(fmt.Sprintf("EVAL:S%d", s), round, float64(9+2*(round%2))))
		}
	}
	e.feed(ticks...)
	for u := range users {
		if got := len(e.fired(fmt.Sprintf("u%d", u))); got != 2*symbols {
			t.Fatalf("u%d has %d alerts, want %d", u, got, 2*symbols)
		}
	}
	if st := e.stream.Stats(); st.Bindings != symbols*users {
		t.Errorf("bindings: %d, want %d", st.Bindings, symbols*users)
	}
}

// A crossing is "on the previous tick left <= right, on this one left >
// right". The previous tick is the symbol's: a rule created between the two
// ticks sees the crossing, and a restart in between changes nothing.
func TestNewRuleCrossesFromTheSymbolsPreviousTick(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart %v", restart), func(t *testing.T) {
			e := start(t, t.TempDir())
			e.feed(at("EVAL:A", 0, 9)) // before the rule exists
			e.rule("u1", "EVAL:A", crossesAbove10)
			if restart {
				e = e.restart()
			}
			e.feed(at("EVAL:A", 1, 11))
			if got := e.fired("u1"); !equal(got, []int{1}) {
				t.Fatalf("fired at %v, want [1]: the price went from 9 to 11", got)
			}
			e.feed(at("EVAL:A", 2, 12), at("EVAL:A", 3, 9), at("EVAL:A", 4, 11))
			if got := e.fired("u1"); !equal(got, []int{1, 4}) {
				t.Fatalf("fired at %v, want [1 4]", got)
			}
		})
	}
}

// A crossing that happened before the rule existed is not the rule's.
func TestNewRuleDoesNotReportAnEarlierCrossing(t *testing.T) {
	e := start(t, t.TempDir())
	e.feed(at("EVAL:A", 0, 9), at("EVAL:A", 1, 11))
	e.rule("u1", "EVAL:A", crossesAbove10)
	e.feed(at("EVAL:A", 2, 12))
	if got := e.fired("u1"); len(got) != 0 {
		t.Fatalf("fired at %v, want nothing: 11 -> 12 crosses nothing", got)
	}
}

// A live symbol's state is written at intervals, but never apart from the
// trigger bits: a crossing that fired and ended just before a kill must not
// be seen again from an older saved price.
func TestLiveCrossingDoesNotRepeatAfterKill(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("u1", "BTC/USD", crossesAbove10)
	e.feed(at("BTC/USD", 0, 9))
	e.feed(at("BTC/USD", 1, 11)) // fires
	e.feed(at("BTC/USD", 2, 12)) // the crossing is over: re-armed
	e = e.restart()              // well inside the save interval
	e.feed(at("BTC/USD", 3, 13))
	if got := e.fired("u1"); !equal(got, []int{1}) {
		t.Fatalf("fired at %v, want [1]: one crossing, one alert", got)
	}
}

func TestConcurrentFeedsKeepEachSymbolInOrder(t *testing.T) {
	const symbols, ticks = 8, 60
	e := start(t, t.TempDir())
	for s := range symbols {
		e.rule(fmt.Sprintf("u%d", s), fmt.Sprintf("EVAL:S%d", s), priceAbove10)
	}

	// One request per tick from eight senders at once, the way separate
	// clients would arrive, plus a sender whose batches are out of order
	// and must be refused without leaving a trace.
	var wg sync.WaitGroup
	for s := range symbols {
		wg.Go(func() {
			symbol := fmt.Sprintf("EVAL:S%d", s)
			for i := range ticks {
				price := 9.0
				if i%2 == 1 {
					price = 11
				}
				if err := e.stream.Feed(context.Background(), []market.Tick{at(symbol, i, price)}); err != nil {
					t.Errorf("feed %s tick %d: %v", symbol, i, err)
					return
				}
			}
		})
	}
	wg.Go(func() {
		for range ticks {
			err := e.stream.Feed(context.Background(), []market.Tick{at("EVAL:X", 5, 50), at("EVAL:X", 4, 50)})
			if apierr.KindOf(err) != apierr.Invalid {
				t.Errorf("out-of-order batch: got %v, want an invalid-request error", err)
				return
			}
		}
	})
	wg.Wait()

	var want []int
	for i := 1; i < ticks; i += 2 {
		want = append(want, i)
	}
	for s := range symbols {
		if got := e.fired(fmt.Sprintf("u%d", s)); !equal(got, want) {
			t.Errorf("symbol %d fired at %v, want every odd second", s, got)
		}
	}
	// The refused batches did not move EVAL:X's clock.
	e.feed(at("EVAL:X", 0, 1))
}

func TestOrderCheckSurvivesRestart(t *testing.T) {
	e := start(t, t.TempDir())
	e.feed(at("EVAL:A", 10, 5))

	e = e.restart()
	err := e.stream.Feed(context.Background(), []market.Tick{at("EVAL:A", 9, 5)})
	if apierr.KindOf(err) != apierr.Invalid {
		t.Fatalf("tick older than one from before the restart: got %v, want an invalid-request error", err)
	}
	e.feed(at("EVAL:A", 10, 6))
}

// On the WebSocket feed an event's timestamp is the minute the price
// belongs to. The moment of the price is when the event arrives, and that
// is what the alert reports; an eval tick carries its own moment.
func TestTriggeredAtIsTheMomentOfThePrice(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("live", "BTC/USD", priceAbove10)
	e.rule("eval", "EVAL:A", priceAbove10)

	minute := t0.Truncate(time.Minute)
	arrived := minute.Add(41*time.Second + 250*time.Millisecond)
	e.feed(market.Tick{Symbol: "BTC/USD", Price: 11, Time: minute, Arrived: arrived})
	e.feed(at("EVAL:A", 7, 11))

	live, eval := e.alertsOf("live"), e.alertsOf("eval")
	if len(live) != 1 || len(eval) != 1 {
		t.Fatalf("%d live and %d eval alerts, want one each", len(live), len(eval))
	}
	if got := live[0].TriggeredAt.Time; !got.Equal(arrived) {
		t.Errorf("feed alert triggered_at = %s, want the arrival time %s", got, arrived)
	}
	if got, want := eval[0].TriggeredAt.Time, t0.Add(7*time.Second); !got.Equal(want) {
		t.Errorf("eval alert triggered_at = %s, want the tick's own time %s", got, want)
	}
}

// A feed event with an older minute corrects a closed candle. It is not a
// new price: it neither fires a rule nor becomes the previous price of the
// next crossing.
func TestOlderMinuteOnTheFeedIsNotAPrice(t *testing.T) {
	e := start(t, t.TempDir())
	e.rule("u1", "BTC/USD", crossesAbove10)
	minute := t0.Truncate(time.Minute)
	tick := func(min int, sec int, price float64) market.Tick {
		return market.Tick{Symbol: "BTC/USD", Price: price, Time: minute.Add(time.Duration(min) * time.Minute), Arrived: minute.Add(time.Duration(min)*time.Minute + time.Duration(sec)*time.Second)}
	}
	e.feed(tick(0, 10, 12)) // above the level
	e.feed(tick(1, 5, 12.5))
	correction := tick(0, 0, 9) // minute 0 again, after minute 1 has begun
	correction.Arrived = minute.Add(66 * time.Second)
	// The way the feed delivers it. The shard's queue is first in, first
	// out, so the batch fed next is applied after it.
	e.stream.Ingest(correction)
	e.feed(tick(1, 20, 13)) // 12.5 -> 13: no crossing; 9 -> 13 would be one
	if got := e.alertsOf("u1"); len(got) != 0 {
		t.Fatalf("%d alerts, want none: the correction is not a price", len(got))
	}
	if st := e.stream.Stats(); st.OutOfOrder != 1 {
		t.Errorf("corrections counted: %d, want 1", st.OutOfOrder)
	}
}
