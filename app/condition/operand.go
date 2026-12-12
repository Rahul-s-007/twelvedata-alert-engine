package condition

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"alertengine/app/indicator"
)

// Scope says what kind of data an operand needs, which decides the engine
// that can evaluate it.
type Scope int

const (
	// ScopeAny operands work everywhere: constants and price.
	ScopeAny Scope = iota
	// ScopeIntraday operands need candles built from the tick stream.
	ScopeIntraday
	// ScopeDaily operands need daily candles or fundamentals from REST.
	ScopeDaily
	// ScopeNews operands are driven by news items.
	ScopeNews
)

// Operand is one side of a comparison.
type Operand interface {
	// Key identifies the operand: two operands with the same key always
	// have the same value for a symbol. It is also the operand's label in
	// an alert's values.
	Key() string
	Scope() Scope
}

// DailyInterval is the interval of daily rules.
const DailyInterval = "1day"

// StreamIntervals maps the intervals the stream engine builds candles for
// to their length in seconds. All of them divide an hour, so candle
// boundaries align with the API's on the UTC clock.
var StreamIntervals = map[string]int64{
	"1min": 60, "5min": 300, "15min": 900, "30min": 1800, "1h": 3600,
}

// operandParsers is the operand registry, keyed by the single key of an
// operand object. To add an operand, add a parser here and resolve its type
// in the engine that serves it.
var operandParsers map[string]func(raw json.RawMessage, path string) (Operand, error)

func init() {
	operandParsers = map[string]func(json.RawMessage, string) (Operand, error){
		"value":     parseConst,
		"price":     parsePrice,
		"indicator": parseIndicator,
		"field":     parseField,
		"news":      parseNews,
	}
}

// OperandNames lists the operand types, sorted.
func OperandNames() []string {
	names := make([]string, 0, len(operandParsers))
	for n := range operandParsers {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func parseOperand(raw json.RawMessage, path string) (Operand, error) {
	obj, err := object(raw, path)
	if err != nil {
		return nil, errAt(path, `must be an object with one key, one of: %s`, strings.Join(OperandNames(), ", "))
	}
	if len(obj) != 1 {
		return nil, errAt(path, `must have exactly one key, one of: %s`, strings.Join(OperandNames(), ", "))
	}
	for name, body := range obj {
		parse, ok := operandParsers[name]
		if !ok {
			return nil, errAt(path, "unknown operand %q; use one of: %s", name, strings.Join(OperandNames(), ", "))
		}
		return parse(body, path+"."+name)
	}
	panic("unreachable")
}

// Const is a constant number.
type Const struct{ V float64 }

// Key implements Operand.
func (c Const) Key() string { return "value:" + strconv.FormatFloat(c.V, 'g', -1, 64) }

// Scope implements Operand.
func (Const) Scope() Scope { return ScopeAny }

func parseConst(raw json.RawMessage, path string) (Operand, error) {
	var v *float64 // a pointer tells null from 0
	if err := json.Unmarshal(raw, &v); err != nil || v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
		return nil, errAt(path, "must be a finite number, for example 1.085")
	}
	return Const{V: *v}, nil
}

// Price is the latest tick price on the stream and the close of the latest
// daily candle in daily rules.
type Price struct{}

// Key implements Operand.
func (Price) Key() string { return "price" }

// Scope implements Operand.
func (Price) Scope() Scope { return ScopeAny }

func parsePrice(raw json.RawMessage, path string) (Operand, error) {
	obj, err := object(raw, path)
	if err != nil || len(obj) != 0 {
		return nil, errAt(path, `takes no parameters; write {"price": {}}`)
	}
	return Price{}, nil
}

// Indicator is a technical indicator on candles of one interval.
//
// On a stream interval it is computed by the engine from ticks, so the name
// and parameters must be ones package indicator implements. On the daily
// interval it is read from the API, so any API indicator and parameter is
// accepted.
type Indicator struct {
	Name     string
	Interval string
	// Output selects one series of a multi-output indicator, for example
	// "macd_signal". Empty means the indicator's main series.
	Output string
	// Numeric holds resolved parameters for stream indicators.
	Numeric map[string]float64
	// Query holds parameters passed to the API for daily indicators.
	Query map[string]string
	key   string
}

// Key implements Operand.
func (i *Indicator) Key() string { return i.key }

// Scope implements Operand.
func (i *Indicator) Scope() Scope {
	if i.Interval == DailyInterval {
		return ScopeDaily
	}
	return ScopeIntraday
}

// outputAliases are accepted spellings of the key that selects an output.
var outputAliases = []string{"output", "line", "band"}

// reservedParams cannot be set on a daily indicator: the engine controls
// them to align the indicator with the candles.
var reservedParams = map[string]bool{
	"symbol": true, "apikey": true, "outputsize": true, "format": true, "order": true,
	"timezone": true, "start_date": true, "end_date": true, "date": true, "delimiter": true,
	"include_ohlc": true, "previous_close": true, "page": true,
}

func parseIndicator(raw json.RawMessage, path string) (Operand, error) {
	obj, err := object(raw, path)
	if err != nil {
		return nil, errAt(path, `must be an object like {"name": "rsi", "interval": "5min", "time_period": 14}`)
	}
	ind := &Indicator{}
	if err := requiredString(obj, "name", path, &ind.Name); err != nil {
		return nil, err
	}
	ind.Name = strings.ToLower(ind.Name)
	if err := requiredString(obj, "interval", path, &ind.Interval); err != nil {
		return nil, err
	}
	for _, alias := range outputAliases {
		if rawOut, ok := obj[alias]; ok {
			if err := json.Unmarshal(rawOut, &ind.Output); err != nil {
				return nil, errAt(path+"."+alias, "must be a string naming one output series")
			}
			delete(obj, alias)
		}
	}
	delete(obj, "name")
	delete(obj, "interval")

	_, isStream := StreamIntervals[ind.Interval]
	switch {
	case isStream:
		err = ind.resolveStream(obj, path)
	case ind.Interval == DailyInterval:
		err = ind.resolveDaily(obj, path)
	default:
		err = errAt(path+".interval", "unsupported interval %q; stream rules use %s, daily rules use %s",
			ind.Interval, strings.Join(streamIntervalNames(), ", "), DailyInterval)
	}
	if err != nil {
		return nil, err
	}
	return ind, nil
}

func (i *Indicator) resolveStream(params map[string]json.RawMessage, path string) error {
	def, ok := indicator.Lookup(i.Name)
	if !ok {
		return errAt(path+".name", "indicator %q is not computed on the stream; stream indicators are %s (any API indicator works with interval %s)",
			i.Name, strings.Join(indicator.Names(), ", "), DailyInterval)
	}
	given := make(map[string]float64, len(params))
	for name, raw := range params {
		// The stream has closes only, and the engine's averages are the
		// API defaults; accept those spelled out, reject anything else.
		if fixed, ok := fixedStreamParams[name]; ok {
			var s string
			if json.Unmarshal(raw, &s) != nil || !strings.EqualFold(s, fixed) {
				return errAt(path+"."+name, "stream indicators support only %s=%s", name, fixed)
			}
			continue
		}
		v, err := number(raw)
		if err != nil {
			return errAt(path+"."+name, "must be a number")
		}
		given[name] = v
	}
	resolved, err := def.Resolve(given)
	if err != nil {
		return errAt(path, "%s", err)
	}
	if i.Output, err = def.Output(i.Output); err != nil {
		return errAt(path+".output", "%s", err)
	}
	i.Numeric = resolved
	parts := make([]string, 0, len(resolved))
	for name, v := range resolved {
		parts = append(parts, name+"="+strconv.FormatFloat(v, 'g', -1, 64))
	}
	i.key = indicatorKey(i.Name, i.Output, len(def.Outputs) > 1, i.Interval, parts)
	return nil
}

var fixedStreamParams = map[string]string{"series_type": "close", "ma_type": "SMA"}

func (i *Indicator) resolveDaily(params map[string]json.RawMessage, path string) error {
	if !apiIndicators[i.Name] {
		return errAt(path+".name", "unknown indicator %q; use a Twelve Data technical indicator such as rsi, sma, ema, macd, bbands, roc", i.Name)
	}
	if lines, known := linesOf(i.Name); known {
		switch {
		case i.Output == "" && len(lines) > 1:
			i.Output = lines[0] // the first line, as the API lists them
		case i.Output != "" && !slices.Contains(lines, i.Output):
			return errAt(path+".output", "%s has no output %q (outputs: %s)", i.Name, i.Output, strings.Join(lines, ", "))
		}
	}
	i.Query = make(map[string]string, len(params))
	parts := make([]string, 0, len(params))
	for name, raw := range params {
		if reservedParams[name] {
			return errAt(path+"."+name, "%q is set by the engine and cannot be part of a rule", name)
		}
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			return errAt(path+"."+name, "must be a number, string or boolean")
		}
		var s string
		switch t := v.(type) {
		case float64:
			s = strconv.FormatFloat(t, 'f', -1, 64)
		case string:
			s = t
		case bool:
			s = strconv.FormatBool(t)
		default:
			return errAt(path+"."+name, "must be a number, string or boolean")
		}
		if err := checkDailyParam(name, s); err != nil {
			return errAt(path+"."+name, "%s", err)
		}
		i.Query[name] = s
		parts = append(parts, name+"="+s)
	}
	i.key = indicatorKey(i.Name, i.Output, i.Output != "", i.Interval, parts)
	return nil
}

// maxAPIPeriod is the longest period the Twelve Data indicators take.
const maxAPIPeriod = 800

// checkDailyParam rejects a parameter value the API is known to refuse.
// Daily indicators are computed by the API, which answers a bad parameter
// with an error; left unchecked, the rule would be stored and never fire.
// Period lengths are the same across indicators, so they are checked here;
// anything else is passed through as given.
func checkDailyParam(name, value string) error {
	switch {
	case strings.HasSuffix(name, "period"):
		n, err := strconv.ParseFloat(value, 64)
		if err != nil || n != math.Trunc(n) || n < 1 || n > maxAPIPeriod {
			return fmt.Errorf("must be a whole number between 1 and %d, got %s", maxAPIPeriod, value)
		}
	case name == "sd":
		n, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(n) || n <= 0 {
			return fmt.Errorf("must be a number above 0, got %s", value)
		}
	}
	return nil
}

func indicatorKey(name, output string, showOutput bool, interval string, params []string) string {
	sort.Strings(params)
	var b strings.Builder
	b.WriteString(name)
	if showOutput {
		b.WriteString("." + output)
	}
	b.WriteString("(" + interval)
	for _, p := range params {
		b.WriteString("," + p)
	}
	b.WriteString(")")
	return b.String()
}

// Field is a number read from a fundamentals endpoint: the endpoint name
// followed by a path into its response.
type Field struct {
	Endpoint string
	Path     []string
	raw      string
}

// Key implements Operand.
func (f *Field) Key() string { return f.raw }

// Scope implements Operand.
func (*Field) Scope() Scope { return ScopeDaily }

func parseField(raw json.RawMessage, path string) (Operand, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, errAt(path, `must be a string: an endpoint and a path into its response, for example "statistics.valuations_metrics.trailing_pe"`)
	}
	parts := strings.Split(s, ".")
	if len(parts) < 2 {
		return nil, errAt(path, `%q needs an endpoint and a path, for example "earnings.earnings.0.surprise_prc"`, s)
	}
	for _, p := range parts {
		if p == "" {
			return nil, errAt(path, "%q has an empty path segment", s)
		}
	}
	if !fieldEndpoints[parts[0]] {
		return nil, errAt(path, "unknown endpoint %q; a field starts with one of: %s", parts[0], strings.Join(fieldEndpointNames(), ", "))
	}
	return &Field{Endpoint: parts[0], Path: parts[1:], raw: s}, nil
}

// News counts fresh news items for the symbol: 1 while a new item is being
// handled, 0 otherwise. `{"left": {"news": {}}, "op": "gt", "right":
// {"value": 0}}` therefore fires once per news item.
type News struct {
	// LookbackHours also treats items published this long before the rule
	// was created as fresh. Zero means only items that appear afterwards.
	LookbackHours float64
}

// Key implements Operand.
func (*News) Key() string { return "news" }

// Scope implements Operand.
func (*News) Scope() Scope { return ScopeNews }

func parseNews(raw json.RawMessage, path string) (Operand, error) {
	obj, err := object(raw, path)
	if err != nil {
		return nil, errAt(path, `must be an object: {"news": {}} or {"news": {"lookback_hours": 24}}`)
	}
	n := &News{}
	for name, body := range obj {
		if name != "lookback_hours" {
			return nil, errAt(path, `unknown key %q; the only option is "lookback_hours"`, name)
		}
		v, err := number(body)
		if err != nil || v < 0 || v > 24*30 {
			return nil, errAt(path+"."+name, "must be a number of hours between 0 and 720")
		}
		n.LookbackHours = v
	}
	return n, nil
}

func requiredString(obj map[string]json.RawMessage, key, path string, dst *string) error {
	raw, ok := obj[key]
	if !ok {
		return errAt(path, "missing %q", key)
	}
	if err := json.Unmarshal(raw, dst); err != nil || *dst == "" {
		return errAt(path+"."+key, "must be a non-empty string")
	}
	return nil
}

// number accepts a JSON number or a numeric string, since the API itself
// returns numbers as strings and agents copy them back.
func number(raw json.RawMessage) (float64, error) {
	var v float64
	if err := json.Unmarshal(raw, &v); err == nil {
		return v, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return 0, err
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("not a number: %q", s)
	}
	return v, nil
}

func streamIntervalNames() []string {
	names := make([]string, 0, len(StreamIntervals))
	for n := range StreamIntervals {
		names = append(names, n)
	}
	sort.Slice(names, func(a, b int) bool { return StreamIntervals[names[a]] < StreamIntervals[names[b]] })
	return names
}
