package indicator_test

import (
	"encoding/json"
	"math"
	"testing"

	"alertengine/app/indicator"
)

// tolerance is the relative error allowed between an incremental value and
// one computed from scratch: the two differ only in floating-point rounding.
const tolerance = 1e-9

// warm marks a candle on which an indicator has no value yet.
var warm = math.NaN()

// build creates an indicator the way the stream engine does: parameters
// resolved against the definition, then one instance per output.
func build(t *testing.T, name string, params map[string]float64, output string) indicator.Indicator {
	t.Helper()
	def := lookup(t, name)
	resolved, err := def.Resolve(params)
	if err != nil {
		t.Fatalf("%s: Resolve(%v) failed: %v", name, params, err)
	}
	output, err = def.Output(output)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return def.New(resolved, output)
}

// run pushes the closes one by one and returns the value after each, with
// warm where the indicator was not ready.
func run(ind indicator.Indicator, closes []float64) []float64 {
	out := make([]float64, len(closes))
	for i, c := range closes {
		ind.Push(c)
		v, ok := ind.Value()
		if !ok {
			v = warm
		}
		out[i] = v
	}
	return out
}

func sameValue(got, want float64) bool {
	if math.IsNaN(got) || math.IsNaN(want) {
		return math.IsNaN(got) && math.IsNaN(want)
	}
	return math.Abs(got-want) <= tolerance*math.Max(1, math.Abs(want))
}

func assertSeries(t *testing.T, got, want []float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d values, want %d", len(got), len(want))
	}
	for i := range want {
		if !sameValue(got[i], want[i]) {
			t.Errorf("candle %d: got %v, want %v (NaN = not ready)", i+1, got[i], want[i])
		}
	}
}

// TestKnownAnswers checks every indicator against values worked out by
// hand on series short enough to verify on paper.
func TestKnownAnswers(t *testing.T) {
	t.Parallel()
	// Mean 5 and population standard deviation 2.
	bandCloses := []float64{2, 4, 4, 4, 5, 5, 7, 9, 10}
	bandParams := map[string]float64{"time_period": 8, "sd": 2}
	// After 10 the window is 4 4 4 5 5 7 9 10: mean 6, variance 40/8.
	bandDev := 2 * math.Sqrt(5)

	macdCloses := []float64{1, 2, 3, 4, 8}
	macdParams := map[string]float64{"fast_period": 2, "slow_period": 3, "signal_period": 2}

	tests := []struct {
		name      string
		indicator string
		params    map[string]float64
		output    string
		closes    []float64
		want      []float64
	}{
		{
			name:      "sma: mean of the last three closes",
			indicator: "sma", params: map[string]float64{"time_period": 3},
			closes: []float64{1, 2, 3, 4, 5, 3},
			want:   []float64{warm, warm, 2, 3, 4, 4},
		},
		{
			name:      "sma: period 1 is the close",
			indicator: "sma", params: map[string]float64{"time_period": 1},
			closes: []float64{7, 3},
			want:   []float64{7, 3},
		},
		{
			// Seed (10+11+12)/3 = 11, then k = 2/(3+1) = 0.5:
			// 11 + (11-11)/2 = 11, 11 + (14-11)/2 = 12.5, 12.5 + (10-12.5)/2 = 11.25.
			name:      "ema: seeded with the mean of the first three closes",
			indicator: "ema", params: map[string]float64{"time_period": 3},
			closes: []float64{10, 11, 12, 11, 14, 10},
			want:   []float64{warm, warm, 11, 11, 12.5, 11.25},
		},
		{
			// Changes +1 -1 +2 -1 +2. After three: gain 3/3, loss 1/3, RSI 75.
			// Then gain (1*2+0)/3 = 2/3, loss (1/3*2+1)/3 = 5/9, RSI 600/11.
			// Then gain (2/3*2+2)/3 = 10/9, loss (5/9*2+0)/3 = 10/27, RSI 75.
			name:      "rsi: Wilder smoothing",
			indicator: "rsi", params: map[string]float64{"time_period": 3},
			closes: []float64{10, 11, 10, 12, 11, 13},
			want:   []float64{warm, warm, warm, 75, 600.0 / 11, 75},
		},
		{
			name:      "rsi: only gains is 100",
			indicator: "rsi", params: map[string]float64{"time_period": 2},
			closes: []float64{1, 2, 3, 5},
			want:   []float64{warm, warm, 100, 100},
		},
		{
			name:      "rsi: only losses is 0",
			indicator: "rsi", params: map[string]float64{"time_period": 2},
			closes: []float64{5, 3, 2, 1},
			want:   []float64{warm, warm, 0, 0},
		},
		{
			// With neither gains nor losses the ratio is undefined; like
			// TA-Lib, and therefore the API, the engine reports 0.
			name:      "rsi: flat prices are 0",
			indicator: "rsi", params: map[string]float64{"time_period": 2},
			closes: []float64{5, 5, 5, 5},
			want:   []float64{warm, warm, 0, 0},
		},
		{
			// (121-100)/100 = 21%, (99-110)/110 = -10%.
			name:      "roc: percent change over two candles",
			indicator: "roc", params: map[string]float64{"time_period": 2},
			closes: []float64{100, 110, 121, 99},
			want:   []float64{warm, warm, 21, -10},
		},
		{
			name:      "bbands: middle band is the mean",
			indicator: "bbands", params: bandParams, output: "middle_band",
			closes: bandCloses,
			want:   []float64{warm, warm, warm, warm, warm, warm, warm, 5, 6},
		},
		{
			name:      "bbands: upper band is two population deviations above",
			indicator: "bbands", params: bandParams, output: "upper_band",
			closes: bandCloses,
			want:   []float64{warm, warm, warm, warm, warm, warm, warm, 9, 6 + bandDev},
		},
		{
			name:      "bbands: lower band is two population deviations below",
			indicator: "bbands", params: bandParams, output: "lower_band",
			closes: bandCloses,
			want:   []float64{warm, warm, warm, warm, warm, warm, warm, 1, 6 - bandDev},
		},
		{
			name:      "bbands: zero deviations collapse onto the mean",
			indicator: "bbands", params: map[string]float64{"time_period": 2, "sd": 0}, output: "upper_band",
			closes: []float64{1, 3, 7},
			want:   []float64{warm, 2, 5},
		},
		{
			// Candle 3: slow (1+2+3)/3 = 2, fast (2+3)/2 = 2.5, line 0.5.
			// Candle 4: fast 2.5 + (4-2.5)*2/3 = 3.5, slow 2 + (4-2)/2 = 3, line 0.5;
			//           signal (0.5+0.5)/2 = 0.5, the first output.
			// Candle 5: fast 3.5 + (8-3.5)*2/3 = 6.5, slow 3 + (8-3)/2 = 5.5, line 1;
			//           signal 0.5 + (1-0.5)*2/3 = 5/6.
			name:      "macd: line",
			indicator: "macd", params: macdParams, output: "macd",
			closes: macdCloses,
			want:   []float64{warm, warm, warm, 0.5, 1},
		},
		{
			name:      "macd: signal",
			indicator: "macd", params: macdParams, output: "macd_signal",
			closes: macdCloses,
			want:   []float64{warm, warm, warm, 0.5, 5.0 / 6},
		},
		{
			name:      "macd: histogram is line minus signal",
			indicator: "macd", params: macdParams, output: "macd_hist",
			closes: macdCloses,
			want:   []float64{warm, warm, warm, 0, 1.0 / 6},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := run(build(t, tt.indicator, tt.params, tt.output), tt.closes)
			assertSeries(t, got, tt.want)
		})
	}
}

// TestReadyAfterEnoughCandles pins the warm-up length of each indicator:
// not ready one candle before, ready from that candle on.
func TestReadyAfterEnoughCandles(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		indicator string
		params    map[string]float64
		wantFirst int // candles needed for the first value
	}{
		{"sma needs a full window", "sma", map[string]float64{"time_period": 5}, 5},
		{"ema needs its seed", "ema", map[string]float64{"time_period": 5}, 5},
		{"rsi needs N changes", "rsi", map[string]float64{"time_period": 5}, 6},
		{"roc needs the close N candles ago", "roc", map[string]float64{"time_period": 5}, 6},
		{"bbands needs a full window", "bbands", map[string]float64{"time_period": 5}, 5},
		{"macd needs the slow EMA and the signal", "macd", map[string]float64{"fast_period": 3, "slow_period": 6, "signal_period": 4}, 9},
		{"macd with a signal of one candle", "macd", map[string]float64{"fast_period": 3, "slow_period": 6, "signal_period": 1}, 6},
		{"macd defaults", "macd", nil, 34},
		{"sma default", "sma", nil, 9},
		{"rsi default", "rsi", nil, 15},
		{"longest period", "ema", map[string]float64{"time_period": indicator.MaxPeriod}, indicator.MaxPeriod},
	}
	for _, tt := range tests {
		for _, output := range lookup(t, tt.indicator).Outputs {
			t.Run(tt.name+"/"+output, func(t *testing.T) {
				t.Parallel()
				ind := build(t, tt.indicator, tt.params, output)
				if _, ok := ind.Value(); ok {
					t.Error("ready before the first candle")
				}
				values := run(ind, wave(tt.wantFirst+3))
				for i, v := range values {
					candle := i + 1
					if ready := !math.IsNaN(v); ready != (candle >= tt.wantFirst) {
						t.Errorf("after %d candles: ready = %v, want the first value on candle %d", candle, ready, tt.wantFirst)
					}
				}
			})
		}
	}
}

// A rate of change against a zero close is undefined, so the indicator
// reports no value instead of an infinity.
func TestROCWithoutAReference(t *testing.T) {
	t.Parallel()
	got := run(build(t, "roc", map[string]float64{"time_period": 1}, ""), []float64{0, 5, 10})
	assertSeries(t, got, []float64{warm, warm, 100})
}

// TestMatchesReference compares the incremental indicators with direct,
// from-scratch implementations of the same formulas over a series long
// enough for windows to slide and smoothing to accumulate.
func TestMatchesReference(t *testing.T) {
	t.Parallel()
	closes := wave(150)

	type reference func(closes []float64) []float64
	macd := func(fast, slow, signal int, output string) reference {
		return func(closes []float64) []float64 { return macdReference(closes, fast, slow, signal)[output] }
	}
	bands := map[string]float64{"time_period": 20, "sd": 2}
	wideMACD := map[string]float64{"fast_period": 5, "slow_period": 35, "signal_period": 5}
	tests := []struct {
		name      string
		indicator string
		params    map[string]float64
		output    string
		ref       reference
	}{
		{"sma 7", "sma", map[string]float64{"time_period": 7}, "sma", windowed(7, mean)},
		{"sma 50", "sma", map[string]float64{"time_period": 50}, "sma", windowed(50, mean)},
		{"ema 7", "ema", map[string]float64{"time_period": 7}, "ema", func(c []float64) []float64 { return padded(len(c), emaSeries(c, 7)) }},
		{"ema 50", "ema", map[string]float64{"time_period": 50}, "ema", func(c []float64) []float64 { return padded(len(c), emaSeries(c, 50)) }},
		{"rsi 14", "rsi", map[string]float64{"time_period": 14}, "rsi", func(c []float64) []float64 { return rsiReference(c, 14) }},
		{"rsi 3", "rsi", map[string]float64{"time_period": 3}, "rsi", func(c []float64) []float64 { return rsiReference(c, 3) }},
		{"roc 9", "roc", map[string]float64{"time_period": 9}, "roc", windowed(10, func(w []float64) float64 { return (w[9] - w[0]) / w[0] * 100 })},
		{"bbands 20 middle", "bbands", bands, "middle_band", windowed(20, mean)},
		{"bbands 20 upper", "bbands", bands, "upper_band", windowed(20, func(w []float64) float64 { return mean(w) + 2*populationStdDev(w) })},
		{"bbands 20 lower", "bbands", bands, "lower_band", windowed(20, func(w []float64) float64 { return mean(w) - 2*populationStdDev(w) })},
		{"bbands 5 at 1.5 deviations", "bbands", map[string]float64{"time_period": 5, "sd": 1.5}, "lower_band", windowed(5, func(w []float64) float64 { return mean(w) - 1.5*populationStdDev(w) })},
		{"macd 12-26-9 line", "macd", nil, "macd", macd(12, 26, 9, "macd")},
		{"macd 12-26-9 signal", "macd", nil, "macd_signal", macd(12, 26, 9, "macd_signal")},
		{"macd 12-26-9 histogram", "macd", nil, "macd_hist", macd(12, 26, 9, "macd_hist")},
		{"macd 5-35-5 line", "macd", wideMACD, "macd", macd(5, 35, 5, "macd")},
		{"macd 5-35-5 signal", "macd", wideMACD, "macd_signal", macd(5, 35, 5, "macd_signal")},
		{"macd 5-35-5 histogram", "macd", wideMACD, "macd_hist", macd(5, 35, 5, "macd_hist")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := run(build(t, tt.indicator, tt.params, tt.output), closes)
			assertSeries(t, got, tt.ref(closes))
		})
	}
}

// Like TA-Lib, MACD treats the shorter period as the fast one whichever
// way round the two are given.
func TestMACDOrdersItsPeriods(t *testing.T) {
	t.Parallel()
	closes := wave(80)
	for _, output := range lookup(t, "macd").Outputs {
		ordered := run(build(t, "macd", map[string]float64{"fast_period": 12, "slow_period": 26}, output), closes)
		swapped := run(build(t, "macd", map[string]float64{"fast_period": 26, "slow_period": 12}, output), closes)
		for i := range closes {
			if !sameValue(swapped[i], ordered[i]) {
				t.Fatalf("%s, candle %d: swapped periods give %v, ordered periods give %v", output, i+1, swapped[i], ordered[i])
			}
		}
	}
}

// Two instances built from one definition must not share state: the engine
// keeps one per symbol and series.
func TestInstancesAreIndependent(t *testing.T) {
	t.Parallel()
	for _, name := range indicator.Names() {
		busy := build(t, name, nil, "")
		run(busy, wave(60))
		if _, ok := build(t, name, nil, "").Value(); ok {
			t.Errorf("%s: a new instance is ready because another one was fed", name)
		}
	}
}

// TestStateSurvivesJSON is the restart path of the stream engine: the state
// of a running indicator is saved with json.Marshal and loaded into a new
// instance built from the same rule. Whatever the candle it is interrupted
// on, warm-up included, it must continue exactly as if nothing happened.
func TestStateSurvivesJSON(t *testing.T) {
	t.Parallel()
	closes := wave(70)
	variants := []struct {
		name      string
		indicator string
		params    map[string]float64
	}{
		{"sma", "sma", nil},
		{"ema", "ema", nil},
		{"rsi", "rsi", nil},
		{"roc", "roc", nil},
		{"bbands", "bbands", nil},
		{"macd", "macd", nil},
		{"sma of one candle", "sma", map[string]float64{"time_period": 1}},
		{"bbands with a fractional deviation", "bbands", map[string]float64{"time_period": 5, "sd": 1.5}},
		{"macd with swapped periods", "macd", map[string]float64{"fast_period": 26, "slow_period": 12, "signal_period": 4}},
	}
	for _, v := range variants {
		for _, output := range lookup(t, v.indicator).Outputs {
			t.Run(v.name+"/"+output, func(t *testing.T) {
				t.Parallel()
				want := run(build(t, v.indicator, v.params, output), closes)

				for cut := range len(closes) + 1 {
					before := build(t, v.indicator, v.params, output)
					run(before, closes[:cut])
					state, err := json.Marshal(before)
					if err != nil {
						t.Fatalf("saving after %d candles: %v", cut, err)
					}
					after := build(t, v.indicator, v.params, output)
					if err := json.Unmarshal(state, after); err != nil {
						t.Fatalf("loading the state saved after %d candles: %v\n%s", cut, err, state)
					}

					gotV, gotOK := after.Value()
					wantV, wantOK := before.Value()
					if gotOK != wantOK || (wantOK && gotV != wantV) {
						t.Fatalf("restored after %d candles: Value() = %v, %v; want %v, %v", cut, gotV, gotOK, wantV, wantOK)
					}
					// Exact equality: a restart must not change a single bit.
					for i, got := range run(after, closes[cut:]) {
						if w := want[cut+i]; got != w && !(math.IsNaN(got) && math.IsNaN(w)) {
							t.Fatalf("restored after %d candles: candle %d gives %v, an uninterrupted run gives %v\nstate: %s",
								cut, cut+i+1, got, w, state)
						}
					}
				}
			})
		}
	}
}

// wave is a deterministic price series with a trend, two cycles of
// different length and plenty of reversals.
func wave(n int) []float64 {
	closes := make([]float64, n)
	for i := range closes {
		x := float64(i)
		closes[i] = 100 + 0.15*x + 6*math.Sin(x/5) + 2.5*math.Cos(x/1.7)
	}
	return closes
}

// The reference implementations below favour obviousness over speed: each
// value is computed from the closes it is defined on.

func mean(values []float64) float64 {
	var sum float64
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

func populationStdDev(values []float64) float64 {
	m := mean(values)
	var squares float64
	for _, v := range values {
		squares += (v - m) * (v - m)
	}
	return math.Sqrt(squares / float64(len(values)))
}

// padded right-aligns values in a series of length n, with warm in front.
func padded(n int, values []float64) []float64 {
	out := make([]float64, n)
	lead := n - len(values)
	for i := range out {
		if i < lead {
			out[i] = warm
		} else {
			out[i] = values[i-lead]
		}
	}
	return out
}

// windowed applies fn to every full window of n consecutive closes.
func windowed(n int, fn func(window []float64) float64) func(closes []float64) []float64 {
	return func(closes []float64) []float64 {
		var values []float64
		for end := n; end <= len(closes); end++ {
			values = append(values, fn(closes[end-n:end]))
		}
		return padded(len(closes), values)
	}
}

// emaSeries is the exponential moving average of values: the first output
// is the mean of the first n values, each later one moves 2/(n+1) of the
// way to the new value. It returns len(values)-n+1 outputs.
func emaSeries(values []float64, n int) []float64 {
	if len(values) < n {
		return nil
	}
	k := 2 / float64(n+1)
	out := []float64{mean(values[:n])}
	for _, v := range values[n:] {
		prev := out[len(out)-1]
		out = append(out, v*k+prev*(1-k))
	}
	return out
}

// rsiReference is Wilder's RSI in its textbook form, 100 - 100/(1+RS).
func rsiReference(closes []float64, n int) []float64 {
	var gains, losses []float64
	for i := 1; i < len(closes); i++ {
		change := closes[i] - closes[i-1]
		gains = append(gains, math.Max(change, 0))
		losses = append(losses, math.Max(-change, 0))
	}
	wilder := func(values []float64) []float64 {
		if len(values) < n {
			return nil
		}
		out := []float64{mean(values[:n])}
		for _, v := range values[n:] {
			prev := out[len(out)-1]
			out = append(out, (prev*float64(n-1)+v)/float64(n))
		}
		return out
	}
	avgGain, avgLoss := wilder(gains), wilder(losses)
	values := make([]float64, len(avgGain))
	for i := range values {
		values[i] = 100 - 100/(1+avgGain[i]/avgLoss[i])
	}
	return padded(len(closes), values)
}

// macdReference computes the three MACD series by composing EMAs, in the
// TA-Lib convention the API follows: both EMAs start on the candle where
// the slow one is first defined, the signal is an EMA of the line, and no
// output is published before the signal exists.
func macdReference(closes []float64, fast, slow, signal int) map[string][]float64 {
	if fast > slow {
		fast, slow = slow, fast
	}
	slowEMA := emaSeries(closes, slow)
	fastEMA := emaSeries(closes[slow-fast:], fast)
	line := make([]float64, len(slowEMA))
	for i := range line {
		line[i] = fastEMA[i] - slowEMA[i]
	}
	signalEMA := emaSeries(line, signal)
	line = line[len(line)-len(signalEMA):]
	hist := make([]float64, len(signalEMA))
	for i := range hist {
		hist[i] = line[i] - signalEMA[i]
	}
	return map[string][]float64{
		"macd":        padded(len(closes), line),
		"macd_signal": padded(len(closes), signalEMA),
		"macd_hist":   padded(len(closes), hist),
	}
}
