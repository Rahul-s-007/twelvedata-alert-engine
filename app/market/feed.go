package market

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// Tick is one price update for a symbol.
type Tick struct {
	Symbol string
	Price  float64
	// Time is the timestamp the tick carries. It orders a symbol's ticks
	// and decides which candle a price belongs to. For an eval tick it is
	// also the moment of the price. On the WebSocket feed it is only the
	// minute the price belongs to; an event with an older minute than the
	// last one is a correction to a closed candle's close, not a new price.
	Time time.Time
	// Arrived is when a feed event was read off the socket, which is the
	// moment of that price. Zero for ticks that carry their own moment.
	Arrived time.Time
}

// Moment is the moment of the price, which an alert reports as
// triggered_at: the arrival time of a feed event, the tick's own timestamp
// otherwise.
func (t Tick) Moment() time.Time {
	if !t.Arrived.IsZero() {
		return t.Arrived
	}
	return t.Time
}

// FeedConfig configures the WebSocket price feed.
type FeedConfig struct {
	URL    string
	APIKey string
	// Desired returns the symbols that should be subscribed right now.
	Desired func() []string
	// OnTick receives every price event, on the read goroutine. It may
	// block: that is the backpressure that stops the engine from dropping
	// ticks when it is behind.
	OnTick func(Tick)
	// OnConnect, if set, is called each time a connection is established.
	OnConnect func()
	Logger    *slog.Logger
}

const (
	heartbeatEvery   = 10 * time.Second
	syncEvery        = time.Second
	readTimeout      = 35 * time.Second
	writeTimeout     = 10 * time.Second
	subscribeChunk   = 400
	minBackoff       = 200 * time.Millisecond
	maxBackoff       = 5 * time.Second
	stableConnection = 30 * time.Second
)

// Feed keeps one WebSocket connection to Twelve Data alive and its
// subscriptions equal to the desired set. It never gives up: every failure
// ends in a reconnect with backoff, and the first retry is immediate enough
// to be back within a second.
type Feed struct {
	cfg FeedConfig

	connected  atomic.Bool
	ticks      atomic.Uint64
	reconnects atomic.Uint64
	lastTick   atomic.Int64 // unix nanoseconds

	mu         sync.Mutex
	subscribed map[string]bool
	rejected   map[string]bool
}

// NewFeed returns a feed. Call Run to start it.
func NewFeed(cfg FeedConfig) *Feed {
	return &Feed{cfg: cfg, subscribed: make(map[string]bool), rejected: make(map[string]bool)}
}

// Run connects and reconnects until ctx is cancelled.
func (f *Feed) Run(ctx context.Context) {
	backoff := minBackoff
	for ctx.Err() == nil {
		started := time.Now()
		err := f.session(ctx)
		f.connected.Store(false)
		if ctx.Err() != nil {
			return
		}
		f.reconnects.Add(1)
		if time.Since(started) > stableConnection {
			backoff = minBackoff
		}
		f.cfg.Logger.Warn("price feed disconnected, reconnecting", "error", err, "in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (f *Feed) session(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	header := http.Header{"X-TD-APIKEY": {f.cfg.APIKey}}
	conn, resp, err := websocket.DefaultDialer.DialContext(ctx, f.cfg.URL, header)
	if err != nil {
		// A rejected key answers 200 with a JSON body instead of
		// upgrading; surface that body, "bad handshake" says nothing.
		if resp != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			_ = resp.Body.Close()
			f.cfg.Logger.Error("price feed handshake refused", "status", resp.StatusCode, "body", string(body))
		}
		return err
	}
	defer func() { _ = conn.Close() }()
	// Closing the connection is what unblocks the reader on shutdown.
	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	f.mu.Lock()
	f.subscribed = make(map[string]bool)
	f.mu.Unlock()
	f.connected.Store(true)
	f.cfg.Logger.Info("price feed connected")
	if f.cfg.OnConnect != nil {
		f.cfg.OnConnect()
	}

	readErr := make(chan error, 1)
	go func() { readErr <- f.read(conn) }()

	if err := f.syncSubscriptions(conn); err != nil {
		return err
	}
	heartbeat := time.NewTicker(heartbeatEvery)
	defer heartbeat.Stop()
	sync := time.NewTicker(syncEvery)
	defer sync.Stop()
	for {
		select {
		case err := <-readErr:
			return err
		case <-heartbeat.C:
			if err := f.send(conn, map[string]any{"action": "heartbeat"}); err != nil {
				return err
			}
		case <-sync.C:
			if err := f.syncSubscriptions(conn); err != nil {
				return err
			}
		}
	}
}

type feedMessage struct {
	Event     string  `json:"event"`
	Symbol    string  `json:"symbol"`
	Exchange  string  `json:"exchange"`
	Price     float64 `json:"price"`
	Timestamp int64   `json:"timestamp"`
	Status    string  `json:"status"`
	Message   string  `json:"message"`
	Fails     []struct {
		Symbol string `json:"symbol"`
	} `json:"fails"`
}

func (f *Feed) read(conn *websocket.Conn) error {
	for {
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		_, data, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var msg feedMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			continue
		}
		switch msg.Event {
		case "price":
			if msg.Price <= 0 || msg.Timestamp <= 0 {
				continue
			}
			f.ticks.Add(1)
			now := time.Now()
			f.lastTick.Store(now.UnixNano())
			t := Tick{Symbol: msg.Symbol, Price: msg.Price, Time: time.Unix(msg.Timestamp, 0).UTC(), Arrived: now.UTC()}
			f.cfg.OnTick(t)
			// A rule may name the exchange ("RY:TSX"); the feed reports
			// the bare symbol plus the exchange.
			if msg.Exchange != "" {
				qualified := msg.Symbol + ":" + msg.Exchange
				f.mu.Lock()
				wanted := f.subscribed[qualified]
				f.mu.Unlock()
				if wanted {
					t.Symbol = qualified
					f.cfg.OnTick(t)
				}
			}
		case "subscribe-status":
			if len(msg.Fails) == 0 {
				continue
			}
			f.mu.Lock()
			for _, fail := range msg.Fails {
				f.rejected[fail.Symbol] = true
			}
			f.mu.Unlock()
			f.cfg.Logger.Warn("price feed rejected symbols", "count", len(msg.Fails), "first", msg.Fails[0].Symbol)
		}
	}
}

// syncSubscriptions sends the difference between the desired and the
// subscribed sets. Changes are batched into few messages because the server
// accepts at most 100 client messages a minute.
func (f *Feed) syncSubscriptions(conn *websocket.Conn) error {
	desired := make(map[string]bool)
	for _, s := range f.cfg.Desired() {
		desired[s] = true
	}
	f.mu.Lock()
	var add, drop []string
	for s := range desired {
		if !f.subscribed[s] {
			add = append(add, s)
		}
	}
	for s := range f.subscribed {
		if !desired[s] {
			drop = append(drop, s)
		}
	}
	f.mu.Unlock()

	for _, change := range []struct {
		action  string
		symbols []string
	}{{"subscribe", add}, {"unsubscribe", drop}} {
		for len(change.symbols) > 0 {
			n := min(len(change.symbols), subscribeChunk)
			chunk := change.symbols[:n]
			change.symbols = change.symbols[n:]
			msg := map[string]any{"action": change.action, "params": map[string]string{"symbols": strings.Join(chunk, ",")}}
			if err := f.send(conn, msg); err != nil {
				return err
			}
			f.mu.Lock()
			for _, s := range chunk {
				if change.action == "subscribe" {
					f.subscribed[s] = true
				} else {
					delete(f.subscribed, s)
					delete(f.rejected, s)
				}
			}
			f.mu.Unlock()
		}
	}
	return nil
}

func (f *Feed) send(conn *websocket.Conn, msg any) error {
	_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	return conn.WriteJSON(msg)
}

// FeedStats is a snapshot for the status endpoint.
type FeedStats struct {
	Connected  bool     `json:"connected"`
	Subscribed int      `json:"subscribed_symbols"`
	Rejected   []string `json:"rejected_symbols"`
	Ticks      uint64   `json:"ticks"`
	Reconnects uint64   `json:"reconnects"`
	LastTick   string   `json:"last_tick_at,omitempty"`
}

// Stats returns a snapshot.
func (f *Feed) Stats() FeedStats {
	f.mu.Lock()
	rejected := make([]string, 0, len(f.rejected))
	for s := range f.rejected {
		rejected = append(rejected, s)
	}
	subscribed := len(f.subscribed)
	f.mu.Unlock()
	st := FeedStats{
		Connected: f.connected.Load(), Subscribed: subscribed, Rejected: rejected,
		Ticks: f.ticks.Load(), Reconnects: f.reconnects.Load(),
	}
	if ns := f.lastTick.Load(); ns > 0 {
		st.LastTick = time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
	}
	return st
}
