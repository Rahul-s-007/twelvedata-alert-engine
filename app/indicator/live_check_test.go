package indicator

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"testing"
)

// TestMatchesAPI compares every stream indicator with the Twelve Data API
// on the same candles. It spends about ten credits, so it only runs when
// asked: TD_LIVE_CHECK=1 TWELVEDATA_API_KEY=... go test ./app/indicator -run MatchesAPI -v
func TestMatchesAPI(t *testing.T) {
	key := os.Getenv("TWELVEDATA_API_KEY")
	if os.Getenv("TD_LIVE_CHECK") == "" || key == "" {
		t.Skip("set TD_LIVE_CHECK=1 and TWELVEDATA_API_KEY to compare with the live API")
	}
	symbol := envDefault("TD_LIVE_SYMBOL", "BTC/USD")
	interval := envDefault("TD_LIVE_INTERVAL", "5min")
	history := envDefault("TD_LIVE_BARS", "1500")
	get := func(endpoint string, q url.Values) []map[string]string {
		q.Set("symbol", symbol)
		q.Set("interval", interval)
		q.Set("timezone", "UTC")
		q.Set("order", "asc")
		req, _ := http.NewRequest(http.MethodGet, "https://api.twelvedata.com/"+endpoint+"?"+q.Encode(), nil)
		req.Header.Set("Authorization", "apikey "+key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var body struct {
			Values  []map[string]string `json:"values"`
			Message string              `json:"message"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || len(body.Values) == 0 {
			t.Fatalf("%s: %v %s", endpoint, err, body.Message)
		}
		return body.Values
	}

	candles := get("time_series", url.Values{"outputsize": {history}})
	cases := []struct {
		name   string
		params map[string]float64
	}{
		{"sma", map[string]float64{"time_period": 20}},
		{"ema", map[string]float64{"time_period": 50}},
		{"rsi", map[string]float64{"time_period": 14}},
		{"roc", map[string]float64{"time_period": 9}},
		{"bbands", map[string]float64{"time_period": 20, "sd": 2}},
		{"macd", map[string]float64{}},
	}
	for _, tc := range cases {
		def, _ := Lookup(tc.name)
		resolved, err := def.Resolve(tc.params)
		if err != nil {
			t.Fatal(err)
		}
		q := url.Values{"outputsize": {"200"}}
		for k, v := range tc.params {
			q.Set(k, strconv.FormatFloat(v, 'f', -1, 64))
		}
		api := get(tc.name, q)
		for _, output := range def.Outputs {
			ind := def.New(resolved, output)
			ours := make(map[string]float64)
			for _, c := range candles {
				closePrice, _ := strconv.ParseFloat(c["close"], 64)
				ind.Push(closePrice)
				if v, ok := ind.Value(); ok {
					ours[c["datetime"]] = v
				}
			}
			var worst float64
			var worstAt string
			compared := 0
			// The newest bars may still be forming and differ between the
			// two requests; compare everything before them.
			for _, row := range api[:len(api)-3] {
				want, err := strconv.ParseFloat(row[output], 64)
				got, ok := ours[row["datetime"]]
				if err != nil || !ok {
					continue
				}
				compared++
				// Relative to the price scale for values that hover
				// around zero (macd, roc), relative to the value otherwise.
				scale := math.Max(math.Abs(want), 1e-9)
				if tc.name == "macd" || tc.name == "roc" {
					scale = math.Max(scale, 1)
				}
				if diff := math.Abs(got-want) / scale; diff > worst {
					worst, worstAt = diff, fmt.Sprintf("%s ours=%v api=%v", row["datetime"], got, want)
				}
			}
			t.Logf("%-7s %-12s compared=%d worst relative difference=%.6f%% (%s)", tc.name, output, compared, worst*100, worstAt)
			if compared < 100 || worst > 0.005 {
				t.Errorf("%s.%s differs from the API by more than 0.5%%", tc.name, output)
			}
		}
	}
}

func envDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
