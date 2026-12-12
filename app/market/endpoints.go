package market

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

// Candle is one closed or still-open bar. Only the close is kept: every
// indicator the engine supports is computed on closes.
type Candle struct {
	// Time is the start of the bar: UTC for intraday bars, midnight UTC of
	// the trading date for daily bars.
	Time time.Time
	// Date is the bar's label as the API gave it, for joining series.
	Date  string
	Close float64
}

// Series is a run of candles, oldest first.
type Series struct {
	Candles []Candle
	// Location is the exchange's time zone, which daily bars are dated in.
	Location *time.Location
}

type seriesResponse struct {
	Meta struct {
		ExchangeTimezone string `json:"exchange_timezone"`
	} `json:"meta"`
	Values []map[string]string `json:"values"`
}

// Candles returns the last n bars of symbol at interval, oldest first,
// including the bar still open if the API has one.
func (c *Client) Candles(ctx context.Context, symbol, interval string, n int, ttl time.Duration, p Priority) (*Series, error) {
	q := url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {strconv.Itoa(n)}, "order": {"asc"}}
	layout := "2006-01-02"
	if interval != "1day" {
		q.Set("timezone", "UTC")
		layout = "2006-01-02 15:04:05"
	}
	body, err := c.Get(ctx, "time_series", q, ttl, p)
	if err != nil {
		return nil, err
	}
	var resp seriesResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("twelve data: decode time_series for %s: %w", symbol, err)
	}
	s := &Series{Location: time.UTC, Candles: make([]Candle, 0, len(resp.Values))}
	if tz := resp.Meta.ExchangeTimezone; tz != "" {
		if loc, err := time.LoadLocation(tz); err == nil {
			s.Location = loc
		}
	}
	for _, v := range resp.Values {
		t, err := time.Parse(layout, v["datetime"])
		if err != nil {
			continue
		}
		closePrice, err := strconv.ParseFloat(v["close"], 64)
		if err != nil {
			continue
		}
		s.Candles = append(s.Candles, Candle{Time: t, Date: v["datetime"], Close: closePrice})
	}
	return s, nil
}

// Point is one bar's indicator outputs, keyed as in the API response.
type Point struct {
	Date   string
	Values map[string]float64
}

// Indicator returns the last n values of any technical indicator endpoint,
// oldest first. params are passed through to the API.
func (c *Client) Indicator(ctx context.Context, name, symbol, interval string, params map[string]string, n int, ttl time.Duration, p Priority) ([]Point, error) {
	q := url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {strconv.Itoa(n)}, "order": {"asc"}}
	for k, v := range params {
		q.Set(k, v)
	}
	body, err := c.Get(ctx, name, q, ttl, p)
	if err != nil {
		return nil, err
	}
	var resp seriesResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("twelve data: decode %s for %s: %w", name, symbol, err)
	}
	points := make([]Point, 0, len(resp.Values))
	for _, v := range resp.Values {
		pt := Point{Date: v["datetime"], Values: make(map[string]float64, len(v)-1)}
		for k, raw := range v {
			if k == "datetime" {
				continue
			}
			if f, err := strconv.ParseFloat(raw, 64); err == nil {
				pt.Values[k] = f
			}
		}
		points = append(points, pt)
	}
	return points, nil
}

// Document returns the decoded response of a per-symbol endpoint such as
// statistics or earnings.
func (c *Client) Document(ctx context.Context, endpoint, symbol string, ttl time.Duration, p Priority) (any, error) {
	body, err := c.Get(ctx, endpoint, url.Values{"symbol": {symbol}}, ttl, p)
	if err != nil {
		return nil, err
	}
	var doc any
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("twelve data: decode %s for %s: %w", endpoint, symbol, err)
	}
	return doc, nil
}

// PressRelease is one news item for a symbol.
type PressRelease struct {
	ID    string    `json:"id"`
	Title string    `json:"title"`
	Time  time.Time `json:"datetime"`
}

// PressReleases returns the latest news items for symbol, newest first.
func (c *Client) PressReleases(ctx context.Context, symbol string, ttl time.Duration, p Priority) ([]PressRelease, error) {
	body, err := c.Get(ctx, "press_releases", url.Values{"symbol": {symbol}, "outputsize": {"10"}}, ttl, p)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Items []struct {
			ID       string `json:"id"`
			Title    string `json:"title"`
			Datetime string `json:"datetime"`
		} `json:"press_releases"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("twelve data: decode press_releases for %s: %w", symbol, err)
	}
	out := make([]PressRelease, 0, len(resp.Items))
	for _, it := range resp.Items {
		if it.ID == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339, it.Datetime)
		if err != nil {
			t = time.Time{}
		}
		out = append(out, PressRelease{ID: it.ID, Title: it.Title, Time: t.UTC()})
	}
	return out, nil
}
