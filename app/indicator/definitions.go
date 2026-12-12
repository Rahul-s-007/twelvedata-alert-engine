package indicator

import "math"

func init() {
	register(&Definition{
		Name: "sma", Params: []Param{period(9)}, Outputs: []string{"sma"},
		New: func(p map[string]float64, _ string) Indicator {
			return &SMA{Win: window{N: int(p["time_period"])}}
		},
	})
	register(&Definition{
		Name: "ema", Params: []Param{period(9)}, Outputs: []string{"ema"},
		New: func(p map[string]float64, _ string) Indicator {
			return &EMA{N: int(p["time_period"])}
		},
	})
	register(&Definition{
		Name: "rsi", Params: []Param{period(14)}, Outputs: []string{"rsi"},
		New: func(p map[string]float64, _ string) Indicator {
			return &RSI{N: int(p["time_period"])}
		},
	})
	register(&Definition{
		Name: "roc", Params: []Param{period(9)}, Outputs: []string{"roc"},
		New: func(p map[string]float64, _ string) Indicator {
			return &ROC{Win: window{N: int(p["time_period"]) + 1}}
		},
	})
	register(&Definition{
		Name: "bbands",
		Params: []Param{
			period(20),
			{Name: "sd", Default: 2, Min: 0, Max: 100},
		},
		Outputs: []string{"upper_band", "middle_band", "lower_band"},
		New: func(p map[string]float64, output string) Indicator {
			return &BBands{Win: window{N: int(p["time_period"])}, SD: p["sd"], Output: output}
		},
	})
	register(&Definition{
		Name: "macd",
		Params: []Param{
			{Name: "fast_period", Default: 12, Min: 1, Max: MaxPeriod, Integer: true},
			{Name: "slow_period", Default: 26, Min: 1, Max: MaxPeriod, Integer: true},
			{Name: "signal_period", Default: 9, Min: 1, Max: MaxPeriod, Integer: true},
		},
		Outputs: []string{"macd", "macd_signal", "macd_hist"},
		New: func(p map[string]float64, output string) Indicator {
			fast, slow := int(p["fast_period"]), int(p["slow_period"])
			if fast > slow { // TA-Lib swaps them rather than failing
				fast, slow = slow, fast
			}
			return &MACD{Fast: fast, Slow: slow, Signal: int(p["signal_period"]), Output: output}
		},
	})
}

// SMA is the simple moving average of the last N closes.
type SMA struct {
	Win window `json:"win"`
}

// Push implements Indicator.
func (s *SMA) Push(c float64) { s.Win.push(c) }

// Value implements Indicator.
func (s *SMA) Value() (float64, bool) {
	if !s.Win.full() {
		return 0, false
	}
	return s.Win.mean(), true
}

// EMA is the exponential moving average, seeded with the simple average of
// the first N closes.
type EMA struct {
	N     int     `json:"n"`
	Count int     `json:"count"`
	Val   float64 `json:"val"`
}

// Push implements Indicator.
func (e *EMA) Push(c float64) {
	e.Count++
	switch {
	case e.Count < e.N:
		e.Val += c
	case e.Count == e.N:
		e.Val = (e.Val + c) / float64(e.N)
	default:
		k := 2 / float64(e.N+1)
		e.Val += (c - e.Val) * k
	}
}

// Value implements Indicator.
func (e *EMA) Value() (float64, bool) { return e.Val, e.Count >= e.N }

// RSI is Wilder's relative strength index: the first average gain and loss
// are simple means over N changes, later ones are smoothed.
type RSI struct {
	N     int     `json:"n"`
	Count int     `json:"count"` // closes seen
	Prev  float64 `json:"prev"`
	Gain  float64 `json:"gain"`
	Loss  float64 `json:"loss"`
}

// Push implements Indicator.
func (r *RSI) Push(c float64) {
	r.Count++
	if r.Count == 1 {
		r.Prev = c
		return
	}
	change := c - r.Prev
	r.Prev = c
	gain, loss := math.Max(change, 0), math.Max(-change, 0)
	n := float64(r.N)
	switch changes := r.Count - 1; {
	case changes < r.N:
		r.Gain += gain
		r.Loss += loss
	case changes == r.N:
		r.Gain = (r.Gain + gain) / n
		r.Loss = (r.Loss + loss) / n
	default:
		r.Gain = (r.Gain*(n-1) + gain) / n
		r.Loss = (r.Loss*(n-1) + loss) / n
	}
}

// Value implements Indicator.
func (r *RSI) Value() (float64, bool) {
	if r.Count <= r.N {
		return 0, false
	}
	if r.Gain+r.Loss == 0 {
		return 0, true
	}
	return 100 * r.Gain / (r.Gain + r.Loss), true
}

// ROC is the rate of change in percent against the close N candles ago.
type ROC struct {
	Win window `json:"win"` // N+1 closes: the oldest is the reference
}

// Push implements Indicator.
func (r *ROC) Push(c float64) { r.Win.push(c) }

// Value implements Indicator.
func (r *ROC) Value() (float64, bool) {
	if !r.Win.full() || r.Win.Closes[0] == 0 {
		return 0, false
	}
	old, last := r.Win.Closes[0], r.Win.Closes[len(r.Win.Closes)-1]
	return (last - old) / old * 100, true
}

// BBands is Bollinger Bands around a simple moving average, using the
// population standard deviation.
type BBands struct {
	Win    window  `json:"win"`
	SD     float64 `json:"sd"`
	Output string  `json:"output"`
}

// Push implements Indicator.
func (b *BBands) Push(c float64) { b.Win.push(c) }

// Value implements Indicator.
func (b *BBands) Value() (float64, bool) {
	if !b.Win.full() {
		return 0, false
	}
	mean := b.Win.mean()
	if b.Output == "middle_band" {
		return mean, true
	}
	var sq float64
	for _, c := range b.Win.Closes {
		sq += (c - mean) * (c - mean)
	}
	dev := b.SD * math.Sqrt(sq/float64(len(b.Win.Closes)))
	if b.Output == "upper_band" {
		return mean + dev, true
	}
	return mean - dev, true
}

// MACD is the difference of a fast and a slow EMA, with a signal EMA of
// that difference. As in TA-Lib, both EMAs start on the candle where the
// slow one has enough data, and outputs appear once the signal line does.
type MACD struct {
	Fast   int    `json:"fast"`
	Slow   int    `json:"slow"`
	Signal int    `json:"signal"`
	Output string `json:"output"`

	Count     int       `json:"count"`
	Seed      []float64 `json:"seed,omitempty"` // first Slow closes, until both EMAs exist
	FastVal   float64   `json:"fast_val"`
	SlowVal   float64   `json:"slow_val"`
	MACDCount int       `json:"macd_count"`
	SignalVal float64   `json:"signal_val"`
}

// Push implements Indicator.
func (m *MACD) Push(c float64) {
	m.Count++
	switch {
	case m.Count < m.Slow:
		m.Seed = append(m.Seed, c)
		return
	case m.Count == m.Slow:
		m.Seed = append(m.Seed, c)
		var slow, fast float64
		for i, v := range m.Seed {
			slow += v
			if i >= m.Slow-m.Fast {
				fast += v
			}
		}
		m.SlowVal, m.FastVal = slow/float64(m.Slow), fast/float64(m.Fast)
		m.Seed = nil
	default:
		m.FastVal += (c - m.FastVal) * 2 / float64(m.Fast+1)
		m.SlowVal += (c - m.SlowVal) * 2 / float64(m.Slow+1)
	}
	macd := m.FastVal - m.SlowVal
	m.MACDCount++
	switch {
	case m.MACDCount < m.Signal:
		m.SignalVal += macd
	case m.MACDCount == m.Signal:
		m.SignalVal = (m.SignalVal + macd) / float64(m.Signal)
	default:
		m.SignalVal += (macd - m.SignalVal) * 2 / float64(m.Signal+1)
	}
}

// Value implements Indicator.
func (m *MACD) Value() (float64, bool) {
	if m.MACDCount < m.Signal {
		return 0, false
	}
	macd := m.FastVal - m.SlowVal
	switch m.Output {
	case "macd_signal":
		return m.SignalVal, true
	case "macd_hist":
		return macd - m.SignalVal, true
	default:
		return macd, true
	}
}
