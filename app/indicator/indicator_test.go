package indicator_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"alertengine/app/indicator"
)

func lookup(t *testing.T, name string) *indicator.Definition {
	t.Helper()
	def, ok := indicator.Lookup(name)
	if !ok {
		t.Fatalf("Lookup(%q) found no definition", name)
	}
	return def
}

func TestNames(t *testing.T) {
	t.Parallel()
	want := []string{"bbands", "ema", "macd", "roc", "rsi", "sma"}
	if got := indicator.Names(); !slices.Equal(got, want) {
		t.Errorf("Names() = %q, want %q", got, want)
	}
}

func TestLookup(t *testing.T) {
	t.Parallel()
	for _, name := range indicator.Names() {
		def := lookup(t, name)
		if def.Name != name {
			t.Errorf("Lookup(%q) returned the definition of %q", name, def.Name)
		}
		if len(def.Outputs) == 0 {
			t.Errorf("%s has no outputs", name)
		}
	}
	for _, name := range []string{"", "adx", "RSI", "rsi "} {
		if _, ok := indicator.Lookup(name); ok {
			t.Errorf("Lookup(%q) found a definition; names are exact API names", name)
		}
	}
}

func TestResolve(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		indicator string
		given     map[string]float64
		want      map[string]float64
	}{
		{"sma default", "sma", nil, map[string]float64{"time_period": 9}},
		{"ema default", "ema", nil, map[string]float64{"time_period": 9}},
		{"rsi default", "rsi", nil, map[string]float64{"time_period": 14}},
		{"roc default", "roc", nil, map[string]float64{"time_period": 9}},
		{"bbands defaults", "bbands", nil, map[string]float64{"time_period": 20, "sd": 2}},
		{"macd defaults", "macd", nil, map[string]float64{"fast_period": 12, "slow_period": 26, "signal_period": 9}},
		{"given value replaces the default", "rsi", map[string]float64{"time_period": 7}, map[string]float64{"time_period": 7}},
		{"defaults fill what is not given", "macd", map[string]float64{"slow_period": 30}, map[string]float64{"fast_period": 12, "slow_period": 30, "signal_period": 9}},
		{"smallest period", "sma", map[string]float64{"time_period": 1}, map[string]float64{"time_period": 1}},
		{"largest period", "sma", map[string]float64{"time_period": indicator.MaxPeriod}, map[string]float64{"time_period": indicator.MaxPeriod}},
		{"deviation may be fractional", "bbands", map[string]float64{"sd": 1.5}, map[string]float64{"time_period": 20, "sd": 1.5}},
		{"deviation may be zero", "bbands", map[string]float64{"sd": 0}, map[string]float64{"time_period": 20, "sd": 0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			given := maps.Clone(tt.given)
			got, err := lookup(t, tt.indicator).Resolve(given)
			if err != nil {
				t.Fatalf("Resolve(%v) failed: %v", tt.given, err)
			}
			if !maps.Equal(got, tt.want) {
				t.Errorf("Resolve(%v) = %v, want %v", tt.given, got, tt.want)
			}
			if !maps.Equal(given, tt.given) {
				t.Errorf("Resolve changed its argument from %v to %v", tt.given, given)
			}
		})
	}
}

func TestResolveRejectsInvalidParameters(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		indicator string
		given     map[string]float64
		wantErr   string
	}{
		{"zero period", "sma", map[string]float64{"time_period": 0}, "time_period must be between 1 and 250"},
		{"negative period", "ema", map[string]float64{"time_period": -5}, "time_period must be between 1 and 250"},
		{"period above the maximum", "rsi", map[string]float64{"time_period": indicator.MaxPeriod + 1}, "time_period must be between 1 and 250"},
		{"fractional period", "roc", map[string]float64{"time_period": 9.5}, "time_period must be a whole number"},
		{"negative deviation", "bbands", map[string]float64{"sd": -0.5}, "sd must be between 0 and 100"},
		{"deviation above the maximum", "bbands", map[string]float64{"sd": 100.5}, "sd must be between 0 and 100"},
		{"one bad parameter among good ones", "macd", map[string]float64{"fast_period": 12, "slow_period": 0, "signal_period": 9}, "slow_period must be between 1 and 250"},
		{"fractional signal period", "macd", map[string]float64{"signal_period": 4.2}, "signal_period must be a whole number"},
		{"unknown parameter", "sma", map[string]float64{"period": 20}, `sma has no parameter "period" (parameters: time_period)`},
		{"parameter of another indicator", "rsi", map[string]float64{"time_period": 14, "sd": 2}, `rsi has no parameter "sd"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := lookup(t, tt.indicator).Resolve(tt.given)
			if err == nil {
				t.Fatalf("Resolve(%v) = %v, want an error", tt.given, got)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Resolve(%v) error = %q, want it to contain %q", tt.given, err, tt.wantErr)
			}
		})
	}
}

func TestOutput(t *testing.T) {
	t.Parallel()
	tests := []struct {
		indicator string
		output    string
		want      string
		wantErr   string
	}{
		{indicator: "sma", output: "", want: "sma"},
		{indicator: "rsi", output: "rsi", want: "rsi"},
		{indicator: "bbands", output: "", want: "middle_band"},
		{indicator: "bbands", output: "upper_band", want: "upper_band"},
		{indicator: "bbands", output: "lower_band", want: "lower_band"},
		{indicator: "macd", output: "", want: "macd"},
		{indicator: "macd", output: "macd_signal", want: "macd_signal"},
		{indicator: "macd", output: "macd_hist", want: "macd_hist"},
		{indicator: "macd", output: "signal", wantErr: `macd has no output "signal" (outputs: macd, macd_signal, macd_hist)`},
		{indicator: "sma", output: "upper_band", wantErr: `sma has no output "upper_band"`},
	}
	for _, tt := range tests {
		t.Run(tt.indicator+"/"+tt.output, func(t *testing.T) {
			t.Parallel()
			got, err := lookup(t, tt.indicator).Output(tt.output)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Output(%q) = %q, %v; want an error containing %q", tt.output, got, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Output(%q) failed: %v", tt.output, err)
			}
			if got != tt.want {
				t.Errorf("Output(%q) = %q, want %q", tt.output, got, tt.want)
			}
		})
	}
}
