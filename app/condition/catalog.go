package condition

import (
	"sort"
	"strings"
)

// apiIndicators are the technical indicator endpoints of the Twelve Data
// API. A daily rule may use any of them; the name is checked here so a typo
// is a 400 at creation instead of a rule that silently never fires.
var apiIndicators = set(`
	bbands dema ema ht_trendline ichimoku kama keltner ma mama mcginley_dynamic midpoint
	midprice pivot_points_hl sar sarext sma t3ma tema trima vwap wma adx adxr apo aroon
	aroonosc bop cci cmo coppock crsi dpo dx kst macd macd_slope macdext mfi minus_di
	minus_dm mom percent_b plus_di plus_dm ppo roc rocp rocr rocr100 rsi stoch stochf
	stochrsi ultosc willr ad adosc obv rvol atr natr supertrend supertrend_heikinashicandles
	trange add avg avgprice ceil div exp floor heikinashicandles hlc3 ln log10 medprice mult
	sqrt sub sum typprice wclprice ht_dcperiod ht_dcphase ht_phasor ht_sine ht_trendmode
	beta correl linearreg linearregangle linearregintercept linearregslope max maxindex min
	minindex minmax minmaxindex stddev tsf var`)

// fieldEndpoints are the per-symbol endpoints a field operand may read.
var fieldEndpoints = set(`
	statistics earnings income_statement balance_sheet cash_flow profile dividends splits
	market_cap key_executives quote eod price earnings_estimate revenue_estimate eps_trend
	eps_revisions growth_estimates recommendations price_target analyst_ratings
	insider_transactions institutional_holders fund_holders direct_holders tax_info
	press_releases logo`)

func set(words string) map[string]bool {
	m := make(map[string]bool)
	for _, w := range strings.Fields(words) {
		m[w] = true
	}
	return m
}

func fieldEndpointNames() []string {
	names := make([]string, 0, len(fieldEndpoints))
	for n := range fieldEndpoints {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
