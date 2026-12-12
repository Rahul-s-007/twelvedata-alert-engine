package condition_test

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"alertengine/app/condition"
)

// parseOperand parses one operand by placing it on the left of a
// comparison.
func parseOperand(t *testing.T, operand string) condition.Operand {
	t.Helper()
	return mustParse(t, cmp(operand, "gt", hundred)).Cmp.Left
}

func TestOperandKeyAndScope(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		operand   string
		wantKey   string
		wantScope condition.Scope
	}{
		{"constant", `{"value": 1.085}`, "value:1.085", condition.ScopeAny},
		{"negative constant", `{"value": -2.5e3}`, "value:-2500", condition.ScopeAny},
		{"price", price, "price", condition.ScopeAny},
		{"stream indicator", rsi5min, rsi5minKey, condition.ScopeIntraday},
		{"hourly indicator is intraday", `{"indicator": {"name": "ema", "interval": "1h", "time_period": 21}}`, "ema(1h,time_period=21)", condition.ScopeIntraday},
		{"daily indicator", sma1day, sma1dayKey, condition.ScopeDaily},
		{"field", peRatio, peRatioKey, condition.ScopeDaily},
		{"news", news, "news", condition.ScopeNews},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			o := parseOperand(t, tt.operand)
			if got := o.Key(); got != tt.wantKey {
				t.Errorf("Key() = %q, want %q", got, tt.wantKey)
			}
			if got := o.Scope(); got != tt.wantScope {
				t.Errorf("Scope() = %v, want %v", got, tt.wantScope)
			}
		})
	}
}

func TestParseIndicator(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		body    string // the value of the "indicator" key
		want    condition.Indicator
		wantKey string
	}{
		{
			name:    "stream indicator gets default parameters",
			body:    `{"name": "rsi", "interval": "5min"}`,
			want:    condition.Indicator{Name: "rsi", Interval: "5min", Output: "rsi", Numeric: map[string]float64{"time_period": 14}},
			wantKey: "rsi(5min,time_period=14)",
		},
		{
			name:    "name is case-insensitive",
			body:    `{"name": "RSI", "interval": "5min", "time_period": 14}`,
			want:    condition.Indicator{Name: "rsi", Interval: "5min", Output: "rsi", Numeric: map[string]float64{"time_period": 14}},
			wantKey: "rsi(5min,time_period=14)",
		},
		{
			name:    "numeric strings are numbers",
			body:    `{"name": "sma", "interval": "15min", "time_period": " 20 "}`,
			want:    condition.Indicator{Name: "sma", Interval: "15min", Output: "sma", Numeric: map[string]float64{"time_period": 20}},
			wantKey: "sma(15min,time_period=20)",
		},
		{
			name:    "the stream's fixed parameters may be spelled out",
			body:    `{"name": "ema", "interval": "1min", "time_period": 9, "series_type": "close", "ma_type": "sma"}`,
			want:    condition.Indicator{Name: "ema", Interval: "1min", Output: "ema", Numeric: map[string]float64{"time_period": 9}},
			wantKey: "ema(1min,time_period=9)",
		},
		{
			name: "multi-output indicator defaults to its main series",
			body: `{"name": "macd", "interval": "1h"}`,
			want: condition.Indicator{
				Name: "macd", Interval: "1h", Output: "macd",
				Numeric: map[string]float64{"fast_period": 12, "slow_period": 26, "signal_period": 9},
			},
			wantKey: "macd.macd(1h,fast_period=12,signal_period=9,slow_period=26)",
		},
		{
			name: "output selects a series",
			body: `{"name": "macd", "interval": "1h", "output": "macd_signal", "fast_period": 5}`,
			want: condition.Indicator{
				Name: "macd", Interval: "1h", Output: "macd_signal",
				Numeric: map[string]float64{"fast_period": 5, "slow_period": 26, "signal_period": 9},
			},
			wantKey: "macd.macd_signal(1h,fast_period=5,signal_period=9,slow_period=26)",
		},
		{
			name: "band is an alias of output",
			body: `{"name": "bbands", "interval": "30min", "band": "upper_band", "sd": 2.5}`,
			want: condition.Indicator{
				Name: "bbands", Interval: "30min", Output: "upper_band",
				Numeric: map[string]float64{"time_period": 20, "sd": 2.5},
			},
			wantKey: "bbands.upper_band(30min,sd=2.5,time_period=20)",
		},
		{
			name:    "daily indicator passes its parameters to the API",
			body:    `{"name": "adx", "interval": "1day", "time_period": 14, "series_type": "open", "include_gaps": true}`,
			want:    condition.Indicator{Name: "adx", Interval: "1day", Query: map[string]string{"time_period": "14", "series_type": "open", "include_gaps": "true"}},
			wantKey: "adx(1day,include_gaps=true,series_type=open,time_period=14)",
		},
		{
			name:    "daily indicator without parameters",
			body:    `{"name": "obv", "interval": "1day"}`,
			want:    condition.Indicator{Name: "obv", Interval: "1day"},
			wantKey: "obv(1day)",
		},
		{
			name:    "daily indicator with an output",
			body:    `{"name": "stoch", "interval": "1day", "line": "slow_k"}`,
			want:    condition.Indicator{Name: "stoch", Interval: "1day", Output: "slow_k"},
			wantKey: "stoch.slow_k(1day)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			o := parseOperand(t, `{"indicator": `+tt.body+`}`)
			got, ok := o.(*condition.Indicator)
			if !ok {
				t.Fatalf("operand is %T, want *condition.Indicator", o)
			}
			if got.Name != tt.want.Name || got.Interval != tt.want.Interval || got.Output != tt.want.Output {
				t.Errorf("got name=%q interval=%q output=%q, want name=%q interval=%q output=%q",
					got.Name, got.Interval, got.Output, tt.want.Name, tt.want.Interval, tt.want.Output)
			}
			if !maps.Equal(got.Numeric, tt.want.Numeric) {
				t.Errorf("Numeric = %v, want %v", got.Numeric, tt.want.Numeric)
			}
			if !maps.Equal(got.Query, tt.want.Query) {
				t.Errorf("Query = %v, want %v", got.Query, tt.want.Query)
			}
			if got.Key() != tt.wantKey {
				t.Errorf("Key() = %q, want %q", got.Key(), tt.wantKey)
			}
		})
	}
}

// Rules share indicator state by operand key, so two spellings of the same
// indicator must produce the same key and different indicators must not.
func TestIndicatorKeyIdentifiesTheSeries(t *testing.T) {
	t.Parallel()
	key := func(body string) string { return parseOperand(t, `{"indicator": `+body+`}`).Key() }

	same := [][2]string{
		{`{"name": "rsi", "interval": "5min"}`, `{"interval": "5min", "time_period": "14", "name": "RSI", "series_type": "close"}`},
		{`{"name": "macd", "interval": "1min"}`, `{"name": "macd", "interval": "1min", "line": "macd", "slow_period": 26}`},
	}
	for _, pair := range same {
		if a, b := key(pair[0]), key(pair[1]); a != b {
			t.Errorf("keys differ for the same indicator:\n%s -> %s\n%s -> %s", pair[0], a, pair[1], b)
		}
	}

	different := [][2]string{
		{`{"name": "rsi", "interval": "5min"}`, `{"name": "rsi", "interval": "15min"}`},
		{`{"name": "rsi", "interval": "5min"}`, `{"name": "rsi", "interval": "5min", "time_period": 7}`},
		{`{"name": "bbands", "interval": "5min", "band": "upper_band"}`, `{"name": "bbands", "interval": "5min", "band": "lower_band"}`},
		{`{"name": "sma", "interval": "1h"}`, `{"name": "ema", "interval": "1h"}`},
	}
	for _, pair := range different {
		if a, b := key(pair[0]), key(pair[1]); a == b {
			t.Errorf("key %s is shared by different indicators:\n%s\n%s", a, pair[0], pair[1])
		}
	}
}

func TestParseField(t *testing.T) {
	t.Parallel()
	o := parseOperand(t, `{"field": "earnings.earnings.0.surprise_prc"}`)
	got, ok := o.(*condition.Field)
	if !ok {
		t.Fatalf("operand is %T, want *condition.Field", o)
	}
	if got.Endpoint != "earnings" {
		t.Errorf("Endpoint = %q, want %q", got.Endpoint, "earnings")
	}
	if want := []string{"earnings", "0", "surprise_prc"}; !slices.Equal(got.Path, want) {
		t.Errorf("Path = %q, want %q", got.Path, want)
	}
	if want := "earnings.earnings.0.surprise_prc"; got.Key() != want {
		t.Errorf("Key() = %q, want %q", got.Key(), want)
	}
}

func TestParseNews(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		operand      string
		wantLookback float64
	}{
		{"no lookback", `{"news": {}}`, 0},
		{"lookback in hours", `{"news": {"lookback_hours": 24}}`, 24},
		{"fractional lookback as a string", `{"news": {"lookback_hours": "1.5"}}`, 1.5},
		{"longest lookback", `{"news": {"lookback_hours": 720}}`, 720},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			o := parseOperand(t, tt.operand)
			got, ok := o.(*condition.News)
			if !ok {
				t.Fatalf("operand is %T, want *condition.News", o)
			}
			if got.LookbackHours != tt.wantLookback {
				t.Errorf("LookbackHours = %v, want %v", got.LookbackHours, tt.wantLookback)
			}
		})
	}
}

func TestParseRejectsInvalidOperand(t *testing.T) {
	t.Parallel()
	// wantPath is relative to the operand, which sits at "condition.left".
	tests := []struct {
		name       string
		operand    string
		wantPath   string
		wantReason string
	}{
		{"not an object", `5`, "", "must be an object with one key"},
		{"no keys", `{}`, "", "exactly one key"},
		{"two keys", `{"price": {}, "value": 1}`, "", "exactly one key"},
		{"unknown operand", `{"volume": {}}`, "", `unknown operand "volume"`},

		{"constant that is a string", `{"value": "100"}`, ".value", "finite number"},
		{"constant that is an object", `{"value": {}}`, ".value", "finite number"},
		{"constant out of float range", `{"value": 1e999}`, ".value", "finite number"},

		{"price with parameters", `{"price": {"interval": "5min"}}`, ".price", "takes no parameters"},
		{"price that is not an object", `{"price": true}`, ".price", "takes no parameters"},

		{"indicator that is not an object", `{"indicator": "rsi"}`, ".indicator", "must be an object"},
		{"indicator without a name", `{"indicator": {"interval": "5min"}}`, ".indicator", `missing "name"`},
		{"indicator without an interval", `{"indicator": {"name": "rsi"}}`, ".indicator", `missing "interval"`},
		{"indicator with an empty name", `{"indicator": {"name": "", "interval": "5min"}}`, ".indicator.name", "non-empty string"},
		{"indicator with a numeric interval", `{"indicator": {"name": "rsi", "interval": 5}}`, ".indicator.interval", "non-empty string"},
		{"unsupported interval", `{"indicator": {"name": "rsi", "interval": "13min"}}`, ".indicator.interval", `unsupported interval "13min"`},
		{"weekly interval", `{"indicator": {"name": "rsi", "interval": "1week"}}`, ".indicator.interval", `unsupported interval "1week"`},
		{"output that is not a string", `{"indicator": {"name": "macd", "interval": "5min", "output": 2}}`, ".indicator.output", "must be a string"},

		{"stream: indicator the engine does not compute", `{"indicator": {"name": "adx", "interval": "5min"}}`, ".indicator.name", "not computed on the stream"},
		{"stream: period below the minimum", `{"indicator": {"name": "rsi", "interval": "5min", "time_period": 0}}`, ".indicator", "time_period must be between 1 and 250"},
		{"stream: period above the maximum", `{"indicator": {"name": "sma", "interval": "1min", "time_period": 251}}`, ".indicator", "time_period must be between 1 and 250"},
		{"stream: fractional period", `{"indicator": {"name": "ema", "interval": "1h", "time_period": 9.5}}`, ".indicator", "time_period must be a whole number"},
		{"stream: negative deviation", `{"indicator": {"name": "bbands", "interval": "5min", "sd": -1}}`, ".indicator", "sd must be between 0 and 100"},
		{"stream: unknown parameter", `{"indicator": {"name": "rsi", "interval": "5min", "period": 14}}`, ".indicator", `no parameter "period"`},
		{"stream: parameter that is not a number", `{"indicator": {"name": "rsi", "interval": "5min", "time_period": "long"}}`, ".indicator.time_period", "must be a number"},
		{"stream: boolean parameter", `{"indicator": {"name": "rsi", "interval": "5min", "time_period": true}}`, ".indicator.time_period", "must be a number"},
		{"stream: series other than close", `{"indicator": {"name": "sma", "interval": "5min", "series_type": "open"}}`, ".indicator.series_type", "series_type=close"},
		{"stream: moving average other than SMA", `{"indicator": {"name": "bbands", "interval": "5min", "ma_type": "EMA"}}`, ".indicator.ma_type", "ma_type=SMA"},
		{"stream: unknown output", `{"indicator": {"name": "bbands", "interval": "5min", "band": "upper"}}`, ".indicator.output", `no output "upper"`},

		{"daily: unknown indicator", `{"indicator": {"name": "rsii", "interval": "1day"}}`, ".indicator.name", `unknown indicator "rsii"`},
		{"daily: reserved parameter", `{"indicator": {"name": "rsi", "interval": "1day", "symbol": "AAPL"}}`, ".indicator.symbol", "set by the engine"},
		{"daily: reserved date range", `{"indicator": {"name": "rsi", "interval": "1day", "start_date": "2020-01-01"}}`, ".indicator.start_date", "set by the engine"},
		{"daily: parameter that is an array", `{"indicator": {"name": "rsi", "interval": "1day", "time_period": [14]}}`, ".indicator.time_period", "number, string or boolean"},
		{"daily: unknown output of a known indicator", `{"indicator": {"name": "macd", "interval": "1day", "output": "histogram"}}`, ".indicator.output", `no output "histogram"`},

		{"field that is not a string", `{"field": {"endpoint": "statistics"}}`, ".field", "must be a string"},
		{"field without a path", `{"field": "statistics"}`, ".field", "needs an endpoint and a path"},
		{"field with an empty segment", `{"field": "statistics..trailing_pe"}`, ".field", "empty path segment"},
		{"field with a trailing dot", `{"field": "statistics."}`, ".field", "empty path segment"},
		{"field on an unknown endpoint", `{"field": "valuation.trailing_pe"}`, ".field", `unknown endpoint "valuation"`},

		{"news that is not an object", `{"news": 1}`, ".news", "must be an object"},
		{"news with an unknown key", `{"news": {"hours": 24}}`, ".news", `unknown key "hours"`},
		{"news with a negative lookback", `{"news": {"lookback_hours": -1}}`, ".news.lookback_hours", "between 0 and 720"},
		{"news with too long a lookback", `{"news": {"lookback_hours": 721}}`, ".news.lookback_hours", "between 0 and 720"},
		{"news with a lookback that is not a number", `{"news": {"lookback_hours": "a day"}}`, ".news.lookback_hours", "between 0 and 720"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tree, err := condition.Parse(json.RawMessage(cmp(tt.operand, "gt", hundred)))
			if err == nil {
				t.Fatalf("Parse accepted the operand %s as %s", tt.operand, tree.Cmp.Left.Key())
			}
			wantError(t, err, "condition.left"+tt.wantPath, tt.wantReason)
		})
	}
}

func TestOperandNames(t *testing.T) {
	t.Parallel()
	want := []string{"field", "indicator", "news", "price", "value"}
	if got := condition.OperandNames(); !slices.Equal(got, want) {
		t.Errorf("OperandNames() = %q, want %q", got, want)
	}
}

func TestStreamIntervalsDivideAnHour(t *testing.T) {
	t.Parallel()
	if _, ok := condition.StreamIntervals[condition.DailyInterval]; ok {
		t.Errorf("the daily interval %q must not be a stream interval", condition.DailyInterval)
	}
	for name, seconds := range condition.StreamIntervals {
		if seconds <= 0 || 3600%seconds != 0 {
			t.Errorf("interval %s lasts %d seconds, which does not divide an hour", name, seconds)
		}
	}
}

func TestNullIsNotANumber(t *testing.T) {
	_, err := condition.Parse([]byte(`{"left": {"value": null}, "op": "gt", "right": {"value": 1}}`))
	var bad *condition.Error
	if !errors.As(err, &bad) || bad.Path != "condition.left.value" {
		t.Fatalf("null constant: got %v, want an error at condition.left.value", err)
	}
}

func TestIndicatorOutput(t *testing.T) {
	tests := []struct {
		name    string
		operand string
		want    string // the output the rule ends up with
		reason  string // for a rejected operand, what the error must mention
	}{
		{name: "daily macd uses its first line", operand: `{"name": "macd", "interval": "1day"}`, want: "macd"},
		{name: "daily bbands uses its first line", operand: `{"name": "bbands", "interval": "1day"}`, want: "upper_band"},
		{name: "stream bbands uses its first line", operand: `{"name": "bbands", "interval": "5min"}`, want: "upper_band"},
		{name: "stream macd uses its first line", operand: `{"name": "macd", "interval": "1min"}`, want: "macd"},
		{name: "a named line", operand: `{"name": "macd", "interval": "1day", "output": "macd_signal"}`, want: "macd_signal"},
		{name: "a named line on the stream", operand: `{"name": "bbands", "interval": "1h", "output": "lower_band"}`, want: "lower_band"},
		{name: "an API-only indicator uses its first line", operand: `{"name": "stoch", "interval": "1day"}`, want: "slow_k"},
		{name: "an API-only indicator's named line", operand: `{"name": "aroon", "interval": "1day", "output": "aroon_up"}`, want: "aroon_up"},
		{name: "a single line needs no output", operand: `{"name": "rsi", "interval": "1day"}`, want: ""},
		{name: "a single line may be named", operand: `{"name": "rsi", "interval": "1day", "output": "rsi"}`, want: "rsi"},
		{name: "unknown line of macd", operand: `{"name": "macd", "interval": "1day", "output": "histogram"}`, reason: "macd, macd_signal, macd_hist"},
		{name: "unknown line of macd on the stream", operand: `{"name": "macd", "interval": "5min", "output": "histogram"}`, reason: "macd, macd_signal, macd_hist"},
		{name: "unknown line of bbands", operand: `{"name": "bbands", "interval": "1day", "output": "top"}`, reason: "upper_band, middle_band, lower_band"},
		{name: "unknown line of an API-only indicator", operand: `{"name": "stoch", "interval": "1day", "output": "fast_k"}`, reason: "slow_k, slow_d"},
		{name: "a line of another indicator on a single-line one", operand: `{"name": "rsi", "interval": "1day", "output": "macd"}`, reason: "outputs: rsi"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw := `{"left": {"indicator": ` + tc.operand + `}, "op": "gt", "right": {"value": 0}}`
			tree, err := condition.Parse(json.RawMessage(raw))
			if tc.reason != "" {
				if err == nil || !strings.Contains(err.Error(), tc.reason) {
					t.Fatalf("Parse error = %v, want one that lists %q", err, tc.reason)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if got := tree.Cmp.Left.(*condition.Indicator).Output; got != tc.want {
				t.Errorf("output = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDailyIndicatorParameters(t *testing.T) {
	tests := []struct {
		name    string
		operand string
		reason  string // empty: the rule is accepted
	}{
		{name: "a usual period", operand: `{"name": "rsi", "interval": "1day", "time_period": 14}`},
		{name: "a period given as a string", operand: `{"name": "rsi", "interval": "1day", "time_period": "21"}`},
		{name: "the longest period", operand: `{"name": "sma", "interval": "1day", "time_period": 800}`},
		{name: "periods of an API-only indicator", operand: `{"name": "stoch", "interval": "1day", "fast_k_period": 14, "slow_d_period": 3}`},
		{name: "a parameter that is not a period", operand: `{"name": "ema", "interval": "1day", "series_type": "open"}`},
		{name: "negative period", operand: `{"name": "rsi", "interval": "1day", "time_period": -5}`, reason: "time_period: must be a whole number between 1 and 800, got -5"},
		{name: "zero period", operand: `{"name": "sma", "interval": "1day", "time_period": 0}`, reason: "time_period"},
		{name: "fractional period", operand: `{"name": "sma", "interval": "1day", "time_period": 14.5}`, reason: "time_period"},
		{name: "period that is not a number", operand: `{"name": "rsi", "interval": "1day", "time_period": "abc"}`, reason: "time_period"},
		{name: "period too long", operand: `{"name": "ema", "interval": "1day", "time_period": 801}`, reason: "time_period"},
		{name: "bad period of macd", operand: `{"name": "macd", "interval": "1day", "signal_period": -1}`, reason: "signal_period"},
		{name: "bad period of an API-only indicator", operand: `{"name": "stoch", "interval": "1day", "slow_k_period": 0}`, reason: "slow_k_period"},
		{name: "negative deviation", operand: `{"name": "bbands", "interval": "1day", "sd": -2}`, reason: "sd: must be a number above 0"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw := `{"left": {"indicator": ` + tc.operand + `}, "op": "gt", "right": {"value": 0}}`
			_, err := condition.Parse(json.RawMessage(raw))
			switch {
			case tc.reason == "" && err != nil:
				t.Fatalf("Parse: %v, want the rule accepted", err)
			case tc.reason != "" && (err == nil || !strings.Contains(err.Error(), tc.reason)):
				t.Fatalf("Parse error = %v, want one that names %q", err, tc.reason)
			}
		})
	}
}
