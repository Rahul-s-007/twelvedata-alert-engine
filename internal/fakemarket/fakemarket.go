// Package fakemarket is a stand-in for Twelve Data used by tests and local
// development: REST endpoints served from a candles file in the format of
// the hackathon's public_candles.json, and a WebSocket feed that emits a
// random walk for whatever is subscribed.
package fakemarket

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type row struct {
	Date  string  `json:"date"`
	Close float64 `json:"close"`
	RSI14 float64 `json:"rsi_14"`
	SMA20 float64 `json:"sma_20"`
}

// Server is the fake API. It implements http.Handler.
type Server struct {
	candles  map[string][]row
	earnings map[string]json.RawMessage
	mux      *http.ServeMux

	// TickEvery is the interval between feed ticks per symbol.
	TickEvery time.Duration
	// Fail429 makes the next N REST calls answer 429.
	Fail429 atomic.Int64
	// Calls counts REST requests served.
	Calls atomic.Int64

	mu     sync.Mutex
	prices map[string]float64
}

// Load reads a candles file.
func Load(path string) (*Server, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var file struct {
		Candles  map[string][]row           `json:"candles"`
		Earnings map[string]json.RawMessage `json:"earnings"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil, err
	}
	s := &Server{
		candles: file.Candles, earnings: file.Earnings, mux: http.NewServeMux(),
		TickEvery: 250 * time.Millisecond, prices: make(map[string]float64),
	}
	s.mux.HandleFunc("/time_series", s.rest(s.timeSeries))
	s.mux.HandleFunc("/rsi", s.rest(s.indicator("rsi", "14", func(r row) float64 { return r.RSI14 })))
	s.mux.HandleFunc("/sma", s.rest(s.indicator("sma", "20", func(r row) float64 { return r.SMA20 })))
	s.mux.HandleFunc("/earnings", s.rest(s.earningsHandler))
	s.mux.HandleFunc("/press_releases", s.rest(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"press_releases": []any{}, "status": "ok"})
	}))
	s.mux.HandleFunc("/v1/quotes/price", s.feed)
	return s, nil
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

func (s *Server) rest(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.Calls.Add(1)
		if s.Fail429.Add(-1) >= 0 {
			apiError(w, http.StatusTooManyRequests, "You have run out of API credits for the current minute.")
			return
		}
		next(w, r)
	}
}

func (s *Server) rows(w http.ResponseWriter, r *http.Request) ([]row, bool) {
	symbol := r.URL.Query().Get("symbol")
	rows, ok := s.candles[symbol]
	if !ok {
		apiError(w, http.StatusNotFound, fmt.Sprintf("**symbol** %s not found", symbol))
		return nil, false
	}
	if r.URL.Query().Get("interval") != "1day" {
		// Intraday history: nothing recorded, which is a valid answer.
		return nil, true
	}
	if n, err := strconv.Atoi(r.URL.Query().Get("outputsize")); err == nil && n < len(rows) {
		rows = rows[len(rows)-n:]
	}
	return rows, true
}

func (s *Server) timeSeries(w http.ResponseWriter, r *http.Request) {
	rows, ok := s.rows(w, r)
	if !ok {
		return
	}
	meta := map[string]string{"symbol": r.URL.Query().Get("symbol"), "interval": r.URL.Query().Get("interval")}
	if !strings.Contains(meta["symbol"], "/") {
		meta["exchange_timezone"] = "America/New_York"
	}
	values := make([]map[string]string, len(rows))
	for i, c := range rows {
		values[i] = map[string]string{"datetime": c.Date, "close": strconv.FormatFloat(c.Close, 'f', -1, 64)}
	}
	writeJSON(w, map[string]any{"meta": meta, "values": values, "status": "ok"})
}

func (s *Server) indicator(name, period string, value func(row) float64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if p := r.URL.Query().Get("time_period"); p != period {
			apiError(w, http.StatusBadRequest, fmt.Sprintf("fake market has %s only for time_period=%s, got %q", name, period, p))
			return
		}
		rows, ok := s.rows(w, r)
		if !ok {
			return
		}
		values := make([]map[string]string, len(rows))
		for i, c := range rows {
			values[i] = map[string]string{"datetime": c.Date, name: strconv.FormatFloat(value(c), 'f', -1, 64)}
		}
		writeJSON(w, map[string]any{"values": values, "status": "ok"})
	}
}

func (s *Server) earningsHandler(w http.ResponseWriter, r *http.Request) {
	symbol := r.URL.Query().Get("symbol")
	body, ok := s.earnings[symbol]
	if !ok {
		apiError(w, http.StatusNotFound, fmt.Sprintf("earnings are not available for %s", symbol))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

var upgrader = websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

// feed serves the WebSocket price stream: subscribe, unsubscribe and
// heartbeat messages in, price events out.
func (s *Server) feed(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()

	var mu sync.Mutex // guards conn writes and subscribed
	subscribed := make(map[string]bool)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			var msg struct {
				Action string `json:"action"`
				Params struct {
					Symbols string `json:"symbols"`
				} `json:"params"`
			}
			if err := conn.ReadJSON(&msg); err != nil {
				return
			}
			mu.Lock()
			switch msg.Action {
			case "subscribe", "unsubscribe":
				for _, sym := range strings.Split(msg.Params.Symbols, ",") {
					if msg.Action == "subscribe" {
						subscribed[sym] = true
					} else {
						delete(subscribed, sym)
					}
				}
				_ = conn.WriteJSON(map[string]any{"event": msg.Action + "-status", "status": "ok", "fails": []any{}})
			case "heartbeat":
				_ = conn.WriteJSON(map[string]string{"event": "heartbeat", "status": "ok"})
			}
			mu.Unlock()
		}
	}()

	ticker := time.NewTicker(s.TickEvery)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
		}
		mu.Lock()
		for sym := range subscribed {
			err = conn.WriteJSON(map[string]any{
				"event": "price", "symbol": sym, "timestamp": time.Now().Unix(), "price": s.nextPrice(sym),
			})
		}
		mu.Unlock()
		if err != nil {
			return
		}
	}
}

// nextPrice walks each symbol's price by up to 0.05% per tick, starting
// from its last daily close when the candles file has one.
func (s *Server) nextPrice(symbol string) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.prices[symbol]
	if !ok {
		p = 100
		if rows := s.candles[symbol]; len(rows) > 0 {
			p = rows[len(rows)-1].Close
		}
	}
	p *= 1 + (rand.Float64()-0.5)/1000
	s.prices[symbol] = p
	return p
}

func apiError(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"code": code, "message": message, "status": "error"})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
