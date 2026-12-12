// Package daily evaluates rules on closed daily candles: backtests on
// request, and the scheduled evaluation that raises live alerts for daily
// rules, fundamentals and news.
package daily

import (
	"context"
	"sort"
	"strconv"
	"time"

	"alertengine/app/apierr"
	"alertengine/app/condition"
	"alertengine/app/indicator"
	"alertengine/app/market"
	"alertengine/app/rule"
)

const (
	// seriesTTL is how long daily candles and indicators are reused. It
	// only coalesces bursts; when to look for a new candle is decided by
	// the scheduler.
	seriesTTL = 10 * time.Minute
	// fundamentalsTTL keeps fundamentals no older than half a day, inside
	// the one-day freshness the brief asks for.
	fundamentalsTTL = 12 * time.Hour
	// lookbehind is how many candles are fetched beyond the requested
	// window: the day still open, plus history to prime crossings and the
	// trigger state on the first day.
	lookbehind = 5
	// exchangeCloseHour is the local hour after which an exchange's daily
	// candle is treated as closed. Regular sessions everywhere end before
	// it; the API does not say when a candle becomes final.
	exchangeCloseHour = 18
)

// frame is one closed daily candle and the rule's verdict on it.
type frame struct {
	date   string
	time   time.Time
	holds  bool
	values map[string]float64
}

// timeline evaluates a rule for one symbol on each of the last closed
// daily candles, oldest first. It returns at least days frames when the
// symbol has that much history, preceded by up to lookbehind-1 earlier ones.
//
// news is the value of the news operand: 1 while a news item is being
// handled, 0 otherwise.
func (s *Service) timeline(ctx context.Context, r *rule.Rule, symbol string, days int, news float64, p market.Priority) ([]frame, error) {
	n := days + lookbehind
	series, err := s.client.Candles(ctx, symbol, condition.DailyInterval, n, seriesTTL, p)
	if err != nil {
		return nil, err
	}
	candles := closed(series, s.now())
	if len(candles) == 0 {
		return nil, nil
	}

	// One column of values per distinct operand, aligned with candles.
	columns := make(map[string][]condition.Value)
	for _, o := range r.Tree.Operands() {
		if _, done := columns[o.Key()]; done {
			continue
		}
		col := make([]condition.Value, len(candles))
		switch o := o.(type) {
		case condition.Const:
			continue // bound by the condition package
		case condition.Price:
			for i, c := range candles {
				col[i] = condition.Value{V: c.Close, OK: true}
			}
		case *condition.Indicator:
			points, err := s.client.Indicator(ctx, o.Name, symbol, o.Interval, o.Query, n, seriesTTL, p)
			if err != nil && !market.IsNoData(err) {
				return nil, err
			}
			byDate := make(map[string]condition.Value, len(points))
			for _, pt := range points {
				if v, ok := pickOutput(o, pt.Values); ok {
					byDate[pt.Date] = condition.Value{V: v, OK: true}
				}
			}
			for i, c := range candles {
				col[i] = byDate[c.Date]
			}
		case *condition.Field:
			doc, err := s.client.Document(ctx, o.Endpoint, symbol, fundamentalsTTL, p)
			if err != nil && !market.IsNoData(err) {
				return nil, err
			}
			// A field is the current value: the same on every day.
			v, ok := fieldValue(doc, o)
			for i := range col {
				col[i] = condition.Value{V: v, OK: ok}
			}
		case *condition.News:
			for i := range col {
				col[i] = condition.Value{V: news, OK: true}
			}
		}
		columns[o.Key()] = col
	}

	samples := make(map[string]*condition.Sample, len(columns))
	bound := condition.Bind(r.Tree, func(o condition.Operand) *condition.Sample {
		sm := samples[o.Key()]
		if sm == nil {
			sm = &condition.Sample{}
			samples[o.Key()] = sm
		}
		return sm
	})
	frames := make([]frame, len(candles))
	for i, c := range candles {
		for key, sm := range samples {
			sm.Cur = columns[key][i]
			sm.Prev = condition.Value{}
			if i > 0 {
				sm.Prev = columns[key][i-1]
			}
		}
		frames[i] = frame{date: c.Date, time: c.Time, holds: bound.Eval(), values: bound.Values()}
	}
	return frames, nil
}

// closed drops the candle that is still open. Only closed candles count: a
// rule must not fire on a close that can still change.
func closed(series *market.Series, now time.Time) []market.Candle {
	candles := series.Candles
	for len(candles) > 0 {
		last := candles[len(candles)-1]
		if !now.Before(closeTime(last.Time, series.Location)) {
			break
		}
		candles = candles[:len(candles)-1]
	}
	return candles
}

// closeTime is when the daily candle dated day becomes final. Crypto and
// forex candles are UTC days and close at the next midnight. An exchange's
// candle is dated in its own time zone and closes with the session.
func closeTime(day time.Time, loc *time.Location) time.Time {
	y, m, d := day.Date()
	if loc == time.UTC {
		return time.Date(y, m, d+1, 0, 0, 0, 0, time.UTC)
	}
	return time.Date(y, m, d, exchangeCloseHour, 0, 0, 0, loc)
}

// nextClose is the next moment after now at which a daily candle in loc
// can become closed.
func nextClose(now time.Time, loc *time.Location) time.Time {
	local := now.In(loc)
	y, m, d := local.Date()
	candidate := closeTime(time.Date(y, m, d, 0, 0, 0, 0, time.UTC), loc)
	for !candidate.After(now) {
		d++
		candidate = closeTime(time.Date(y, m, d, 0, 0, 0, 0, time.UTC), loc)
	}
	return candidate
}

// lastClosedDay is the date of the newest daily candle that can be closed
// at now, if that day traded.
func lastClosedDay(now time.Time, loc *time.Location) string {
	y, m, d := now.In(loc).Date()
	day := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	for now.Before(closeTime(day, loc)) {
		day = day.AddDate(0, 0, -1)
	}
	return day.Format(time.DateOnly)
}

// pickOutput chooses which series of an indicator response an operand
// refers to: the one it names, else the one named like the indicator
// (rsi, sma, macd), else the indicator's main series (bbands: the middle
// band), else the only one there is.
func pickOutput(o *condition.Indicator, values map[string]float64) (float64, bool) {
	if o.Output != "" {
		v, ok := values[o.Output]
		return v, ok
	}
	if v, ok := values[o.Name]; ok {
		return v, true
	}
	if def, ok := indicator.Lookup(o.Name); ok {
		v, ok := values[def.Outputs[0]]
		return v, ok
	}
	if len(values) == 0 {
		return 0, false
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return values[keys[0]], true
}

// fieldValue reads a field operand from its endpoint's response. The path
// after the endpoint name is tried first (earnings.earnings.0.surprise_prc
// is earnings[0].surprise_prc in the /earnings response). Some endpoints
// wrap their payload in a key named like the endpoint, and a field may
// leave that wrapper out: statistics.valuations_metrics.trailing_pe is
// statistics.valuations_metrics.trailing_pe in the /statistics response.
func fieldValue(doc any, o *condition.Field) (float64, bool) {
	if v, ok := lookup(doc, o.Path); ok {
		return v, true
	}
	return lookup(doc, append([]string{o.Endpoint}, o.Path...))
}

// lookup follows path into a decoded JSON document. A number in the path
// indexes an array. The value must be a number, or a string holding one,
// which is how the API encodes most numbers.
func lookup(doc any, path []string) (float64, bool) {
	cur := doc
	for _, seg := range path {
		switch node := cur.(type) {
		case map[string]any:
			next, ok := node[seg]
			if !ok {
				return 0, false
			}
			cur = next
		case []any:
			i, err := strconv.Atoi(seg)
			if err != nil || i < 0 || i >= len(node) {
				return 0, false
			}
			cur = node[i]
		default:
			return 0, false
		}
	}
	switch v := cur.(type) {
	case float64:
		return v, true
	case string:
		f, err := strconv.ParseFloat(v, 64)
		return f, err == nil
	}
	return 0, false
}

// upstream turns a market data failure into an error the API can show.
func upstream(symbol string, err error) error {
	return apierr.New(apierr.Upstream, "market data for %s is unavailable right now: %s", symbol, err)
}

// newsLookback is how far before its creation a rule treats news as fresh:
// the largest lookback among its news operands.
func newsLookback(r *rule.Rule) time.Duration {
	var hours float64
	for _, o := range r.Tree.Operands() {
		if n, ok := o.(*condition.News); ok && n.LookbackHours > hours {
			hours = n.LookbackHours
		}
	}
	return time.Duration(hours * float64(time.Hour))
}
