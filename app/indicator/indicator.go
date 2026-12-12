// Package indicator computes technical indicators incrementally, one closed
// candle at a time, for the stream engine. The formulas follow the Twelve
// Data API (TA-Lib conventions), so values agree with the API on the same
// candles.
//
// Adding an indicator means adding one Definition to the registry in this
// package: validation, the rule schema and the stream engine pick it up
// from there.
package indicator

import (
	"fmt"
	"sort"
	"strings"
)

// MaxPeriod bounds every period parameter. The stream engine keeps this
// many closed candles per series, which is what a new indicator is seeded
// from.
const MaxPeriod = 250

// Indicator consumes closed-candle prices in order and exposes one output.
// Implementations are plain structs so their state round-trips through
// encoding/json, which is how stream state survives a restart.
type Indicator interface {
	// Push feeds the close of the next closed candle.
	Push(closePrice float64)
	// Value reports the current output. ok is false until enough candles
	// have been seen.
	Value() (v float64, ok bool)
}

// Param describes one numeric parameter of an indicator.
type Param struct {
	Name    string
	Default float64
	Min     float64
	Max     float64
	Integer bool
}

// Definition is everything the engine knows about one indicator.
type Definition struct {
	Name   string
	Params []Param
	// Outputs lists the series the indicator produces, as named in the API
	// response. The first is used when a rule does not choose one.
	Outputs []string
	// New builds an instance for resolved parameters and one output.
	New func(p map[string]float64, output string) Indicator
}

var registry = map[string]*Definition{}

func register(d *Definition) { registry[d.Name] = d }

// Lookup finds a definition by API name.
func Lookup(name string) (*Definition, bool) {
	d, ok := registry[name]
	return d, ok
}

// Names lists the indicators the stream engine can compute, sorted.
func Names() []string {
	names := make([]string, 0, len(registry))
	for n := range registry {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// Resolve validates given against the definition and fills in defaults. The
// result has a value for every parameter.
func (d *Definition) Resolve(given map[string]float64) (map[string]float64, error) {
	out := make(map[string]float64, len(d.Params))
	for _, p := range d.Params {
		v, ok := given[p.Name]
		if !ok {
			v = p.Default
		}
		if p.Integer && v != float64(int64(v)) {
			return nil, fmt.Errorf("%s must be a whole number, got %v", p.Name, v)
		}
		if !(v >= p.Min && v <= p.Max) { // also rejects NaN
			return nil, fmt.Errorf("%s must be between %v and %v, got %v", p.Name, p.Min, p.Max, v)
		}
		out[p.Name] = v
	}
	for name := range given {
		if _, ok := out[name]; !ok {
			return nil, fmt.Errorf("%s has no parameter %q (parameters: %s)", d.Name, name, d.paramNames())
		}
	}
	return out, nil
}

// Output validates an output name; empty selects the default.
func (d *Definition) Output(name string) (string, error) {
	if name == "" {
		return d.Outputs[0], nil
	}
	for _, o := range d.Outputs {
		if o == name {
			return o, nil
		}
	}
	return "", fmt.Errorf("%s has no output %q (outputs: %s)", d.Name, name, strings.Join(d.Outputs, ", "))
}

func (d *Definition) paramNames() string {
	names := make([]string, len(d.Params))
	for i, p := range d.Params {
		names[i] = p.Name
	}
	return strings.Join(names, ", ")
}

func period(def float64) Param {
	return Param{Name: "time_period", Default: def, Min: 1, Max: MaxPeriod, Integer: true}
}

// window keeps the last N closes. Window indicators recompute from it on
// each candle: a candle closes at most once a minute per series, so the
// O(N) pass costs nothing that matters and avoids the drift of a running
// sum.
type window struct {
	N      int       `json:"n"`
	Closes []float64 `json:"closes"`
}

func (w *window) push(v float64) {
	if len(w.Closes) == w.N {
		copy(w.Closes, w.Closes[1:])
		w.Closes[w.N-1] = v
		return
	}
	w.Closes = append(w.Closes, v)
}

func (w *window) full() bool { return len(w.Closes) == w.N }

func (w *window) mean() float64 {
	var sum float64
	for _, c := range w.Closes {
		sum += c
	}
	return sum / float64(len(w.Closes))
}
