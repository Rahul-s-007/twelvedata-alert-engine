package market

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// feedRequest is a message the feed sends to the server.
type feedRequest struct {
	Action string `json:"action"`
	Params struct {
		Symbols string `json:"symbols"`
	} `json:"params"`
}

// symbols returns the request's symbols, sorted: the feed sends them in no
// particular order.
func (r feedRequest) symbols() []string {
	list := strings.Split(r.Params.Symbols, ",")
	slices.Sort(list)
	return list
}

// feedServer is a WebSocket price server scripted by the test: it hands
// over every connection the feed opens, so the test can read what the feed
// sent, push events to it, or cut it off.
type feedServer struct {
	url      string
	sessions chan *feedSession
	// refuse makes the next N handshakes fail the way a rejected API key
	// does: a JSON error instead of an upgrade.
	refuse     atomic.Int64
	handshakes atomic.Int64
}

// feedSession is one connection of the feed, seen from the server.
type feedSession struct {
	header   http.Header
	conn     *websocket.Conn
	requests chan feedRequest
}

func newFeedServer(t *testing.T) *feedServer {
	t.Helper()
	fs := &feedServer{sessions: make(chan *feedSession, 8)}
	var upgrader websocket.Upgrader
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fs.handshakes.Add(1)
		if fs.refuse.Add(-1) >= 0 {
			respond(http.StatusOK, `{"code":401,"message":"apikey is incorrect","status":"error"}`)(w, r)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		s := &feedSession{header: r.Header.Clone(), conn: conn, requests: make(chan feedRequest, 32)}
		fs.sessions <- s
		for {
			var req feedRequest
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			s.requests <- req
		}
	}))
	t.Cleanup(srv.Close)
	fs.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	return fs
}

// accept waits for the feed to connect.
func (fs *feedServer) accept(t *testing.T) *feedSession {
	t.Helper()
	return await(t, fs.sessions, "the feed to connect")
}

// expect waits for the feed's next message and checks what it asks for.
func (s *feedSession) expect(t *testing.T, action string, symbols ...string) {
	t.Helper()
	req := await(t, s.requests, action+" request")
	slices.Sort(symbols)
	if req.Action != action || !slices.Equal(req.symbols(), symbols) {
		t.Fatalf("feed sent %s %v, want %s %v", req.Action, req.symbols(), action, symbols)
	}
}

// send pushes one raw event to the feed.
func (s *feedSession) send(t *testing.T, event string) {
	t.Helper()
	if err := s.conn.WriteMessage(websocket.TextMessage, []byte(event)); err != nil {
		t.Fatalf("send %s: %v", event, err)
	}
}

// drop cuts the connection without a closing handshake, as a network
// failure or a server restart would.
func (s *feedSession) drop() { _ = s.conn.Close() }

// runningFeed is a feed under test together with what it reported.
type runningFeed struct {
	*Feed
	ticks    chan Tick
	connects chan struct{}
}

// runFeed starts a feed against url and stops it when the test ends.
func runFeed(t *testing.T, url string, desired func() []string) *runningFeed {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rf := &runningFeed{ticks: make(chan Tick, 64), connects: make(chan struct{}, 8)}
	rf.Feed = NewFeed(FeedConfig{
		URL:     url,
		APIKey:  testAPIKey,
		Desired: desired,
		Logger:  quietLogger(),
		OnTick: func(tick Tick) {
			// The feed lets OnTick block; give way once the test is over.
			select {
			case rf.ticks <- tick:
			case <-ctx.Done():
			}
		},
		OnConnect: func() { rf.connects <- struct{}{} },
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		rf.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		await(t, done, "the feed to stop after its context was cancelled")
	})
	return rf
}

// fixed returns a Desired function for a set of symbols that never changes.
func fixed(symbols ...string) func() []string {
	return func() []string { return symbols }
}

// eventually polls cond until it holds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func sameTicks(a, b []Tick) bool {
	return slices.EqualFunc(a, b, func(x, y Tick) bool {
		return x.Symbol == y.Symbol && x.Price == y.Price && x.Time.Equal(y.Time)
	})
}

func TestFeedSubscribesOnConnect(t *testing.T) {
	t.Parallel()
	srv := newFeedServer(t)
	feed := runFeed(t, srv.url, fixed("AAPL", "EUR/USD"))

	session := srv.accept(t)
	if got := session.header.Get("X-TD-APIKEY"); got != testAPIKey {
		t.Errorf("handshake carried API key %q, want %q", got, testAPIKey)
	}
	session.expect(t, "subscribe", "AAPL", "EUR/USD")
	await(t, feed.connects, "OnConnect")

	eventually(t, "the feed to report its subscriptions", func() bool {
		st := feed.Stats()
		return st.Connected && st.Subscribed == 2
	})
	if st := feed.Stats(); st.Reconnects != 0 || len(st.Rejected) != 0 {
		t.Errorf("stats = %+v, want no reconnects and no rejected symbols", st)
	}
}

func TestFeedDeliversTicks(t *testing.T) {
	// A sentinel tick closes every script: events arrive in order, so once
	// it shows up everything before it has been handled.
	const sentinel = `{"event":"price","symbol":"SENTINEL","timestamp":1,"price":1}`
	at := time.Date(2026, time.December, 12, 15, 0, 0, 0, time.UTC)

	tests := []struct {
		name    string
		desired []string
		events  []string
		want    []Tick
	}{
		{
			name:    "price events in order",
			desired: []string{"AAPL", "EUR/USD"},
			events: []string{
				`{"event":"price","symbol":"AAPL","currency":"USD","exchange":"NASDAQ","mic_code":"XNGS","type":"Common Stock","timestamp":1797087600,"price":279.95}`,
				`{"event":"price","symbol":"EUR/USD","currency_base":"Euro","currency_quote":"US Dollar","type":"Physical Currency","timestamp":1797087601,"price":1.0853}`,
				`{"event":"price","symbol":"AAPL","currency":"USD","exchange":"NASDAQ","mic_code":"XNGS","type":"Common Stock","timestamp":1797087602,"price":280.01}`,
			},
			want: []Tick{
				{Symbol: "AAPL", Price: 279.95, Time: at},
				{Symbol: "EUR/USD", Price: 1.0853, Time: at.Add(time.Second)},
				{Symbol: "AAPL", Price: 280.01, Time: at.Add(2 * time.Second)},
			},
		},
		{
			name:    "a symbol subscribed with its exchange is also reported under that name",
			desired: []string{"RY:TSX"},
			events: []string{
				`{"event":"price","symbol":"RY","currency":"CAD","exchange":"TSX","type":"Common Stock","timestamp":1797087600,"price":171.2}`,
			},
			want: []Tick{
				{Symbol: "RY", Price: 171.2, Time: at},
				{Symbol: "RY:TSX", Price: 171.2, Time: at},
			},
		},
		{
			name:    "everything that is not a usable price is ignored",
			desired: []string{"AAPL"},
			events: []string{
				`{"event":"subscribe-status","status":"ok","success":[{"symbol":"AAPL","exchange":"NASDAQ","type":"Common Stock"}],"fails":[]}`,
				`{"event":"heartbeat","status":"ok"}`,
				`{"event":"price","symbol":"AAPL","timestamp":1797087600,"price":0}`,
				`{"event":"price","symbol":"AAPL","timestamp":1797087600,"price":-1.5}`,
				`{"event":"price","symbol":"AAPL","price":279.95}`,
				`{"event":"price","symbol":"AAPL","timestamp":"soon","price":279.95}`,
				`not json at all`,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newFeedServer(t)
			feed := runFeed(t, srv.url, fixed(tc.desired...))
			session := srv.accept(t)
			session.expect(t, "subscribe", tc.desired...)
			eventually(t, "the feed to record its subscriptions", func() bool {
				return feed.Stats().Subscribed == len(tc.desired)
			})

			for _, event := range tc.events {
				session.send(t, event)
			}
			session.send(t, sentinel)

			var got []Tick
			for {
				tick := await(t, feed.ticks, "a tick")
				if tick.Symbol == "SENTINEL" {
					break
				}
				got = append(got, tick)
			}
			if !sameTicks(got, tc.want) {
				t.Errorf("ticks = %v, want %v", got, tc.want)
			}
			for _, tick := range got {
				if tick.Time.Location() != time.UTC {
					t.Errorf("tick for %s is timed in %s, want UTC", tick.Symbol, tick.Time.Location())
				}
			}

			if feed.Stats().LastTick == "" {
				t.Error("stats have no time of the last tick after one was delivered")
			}
		})
	}
}

func TestFeedReportsRejectedSymbols(t *testing.T) {
	t.Parallel()
	srv := newFeedServer(t)
	feed := runFeed(t, srv.url, fixed("AAPL", "NOPE"))

	session := srv.accept(t)
	session.expect(t, "subscribe", "AAPL", "NOPE")
	session.send(t, `{"event":"subscribe-status","status":"error","success":[{"symbol":"AAPL","exchange":"NASDAQ"}],"fails":[{"symbol":"NOPE"}]}`)

	eventually(t, "the rejected symbol to show up in the stats", func() bool {
		return slices.Equal(feed.Stats().Rejected, []string{"NOPE"})
	})
}

func TestFeedResubscribesAfterDrop(t *testing.T) {
	t.Parallel()
	srv := newFeedServer(t)
	feed := runFeed(t, srv.url, fixed("AAPL", "EUR/USD"))

	first := srv.accept(t)
	first.expect(t, "subscribe", "AAPL", "EUR/USD")
	await(t, feed.connects, "OnConnect")

	first.drop()

	// The new connection knows nothing of the old one's subscriptions: the
	// feed has to ask for everything again.
	second := srv.accept(t)
	second.expect(t, "subscribe", "AAPL", "EUR/USD")
	await(t, feed.connects, "OnConnect after the reconnect")

	second.send(t, `{"event":"price","symbol":"AAPL","timestamp":1797087600,"price":279.95}`)
	tick := await(t, feed.ticks, "a tick on the new connection")
	if tick.Symbol != "AAPL" || tick.Price != 279.95 {
		t.Errorf("tick = %+v, want AAPL at 279.95", tick)
	}

	st := feed.Stats()
	if st.Reconnects != 1 || !st.Connected || st.Subscribed != 2 {
		t.Errorf("stats = %+v, want 1 reconnect, connected, 2 subscriptions", st)
	}
}

func TestFeedRetriesRefusedHandshake(t *testing.T) {
	t.Parallel()
	srv := newFeedServer(t)
	srv.refuse.Store(2)
	feed := runFeed(t, srv.url, fixed("AAPL"))

	// Two refusals cost two backoffs; the third attempt gets through.
	session := srv.accept(t)
	session.expect(t, "subscribe", "AAPL")
	await(t, feed.connects, "OnConnect")

	if got := srv.handshakes.Load(); got != 3 {
		t.Errorf("server saw %d handshakes, want 3", got)
	}
	if got := feed.Stats().Reconnects; got != 2 {
		t.Errorf("reconnects = %d, want 2", got)
	}
	select {
	case <-feed.connects:
		t.Error("OnConnect was called for a handshake that was refused")
	default:
	}
}

func TestFeedFollowsDesiredSymbols(t *testing.T) {
	t.Parallel()
	var desired atomic.Pointer[[]string]
	desired.Store(&[]string{"AAPL", "EUR/USD"})

	srv := newFeedServer(t)
	feed := runFeed(t, srv.url, func() []string { return *desired.Load() })
	session := srv.accept(t)
	session.expect(t, "subscribe", "AAPL", "EUR/USD")

	// A rule on BTC/USD appears and the last rule on AAPL goes away. The
	// feed sends the difference only; EUR/USD is left alone.
	desired.Store(&[]string{"EUR/USD", "BTC/USD"})
	session.expect(t, "subscribe", "BTC/USD")
	session.expect(t, "unsubscribe", "AAPL")

	eventually(t, "the feed to settle on two subscriptions", func() bool {
		return feed.Stats().Subscribed == 2
	})
	if st := feed.Stats(); st.Reconnects != 0 {
		t.Errorf("reconnects = %d, want 0: subscriptions change on the open connection", st.Reconnects)
	}
}

func TestFeedSubscribesInChunks(t *testing.T) {
	t.Parallel()
	all := make([]string, 2*subscribeChunk+50)
	for i := range all {
		all[i] = fmt.Sprintf("SYM%04d", i)
	}
	srv := newFeedServer(t)
	feed := runFeed(t, srv.url, fixed(all...))
	session := srv.accept(t)

	// The server limits client messages per minute, so a large set goes
	// out as a few big requests, each within the size the server accepts.
	var got []string
	for _, size := range []int{subscribeChunk, subscribeChunk, 50} {
		req := await(t, session.requests, "subscribe request")
		if req.Action != "subscribe" || len(req.symbols()) != size {
			t.Fatalf("feed sent %s with %d symbols, want subscribe with %d", req.Action, len(req.symbols()), size)
		}
		got = append(got, req.symbols()...)
	}
	slices.Sort(got)
	if !slices.Equal(got, all) {
		t.Errorf("subscribed to %d symbols, want each of the %d exactly once", len(got), len(all))
	}
	eventually(t, "the feed to record every subscription", func() bool {
		return feed.Stats().Subscribed == len(all)
	})
}

// TestFeedAgainstFakeMarket runs the feed against fakemarket, the stand-in
// the engine is developed against: subscribe, then a stream of prices.
func TestFeedAgainstFakeMarket(t *testing.T) {
	t.Parallel()
	fm := newFakeMarket(t)
	fm.TickEvery = 5 * time.Millisecond
	srv := httptest.NewServer(fm)
	t.Cleanup(srv.Close)
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/quotes/price"

	feed := runFeed(t, url, fixed("AAPL", "EUR/USD"))

	// Prices walk away from the last close in the candles file by a
	// fraction of a percent per tick.
	lastClose := map[string]float64{"AAPL": 279.95, "EUR/USD": 1.0853}
	seen := make(map[string]int)
	for len(seen) < len(lastClose) || seen["AAPL"] < 3 {
		tick := await(t, feed.ticks, "a tick from the fake market")
		closePrice, ok := lastClose[tick.Symbol]
		if !ok {
			t.Fatalf("tick for %q, which was never subscribed", tick.Symbol)
		}
		if tick.Price < closePrice*0.9 || tick.Price > closePrice*1.1 {
			t.Errorf("%s ticked at %v, want a price near its last close %v", tick.Symbol, tick.Price, closePrice)
		}
		if age := time.Since(tick.Time); age < -time.Minute || age > time.Minute {
			t.Errorf("%s tick is timed %v, want about now", tick.Symbol, tick.Time)
		}
		seen[tick.Symbol]++
	}

	st := feed.Stats()
	if !st.Connected || st.Subscribed != 2 || st.Ticks == 0 {
		t.Errorf("stats = %+v, want connected, 2 subscriptions and ticks counted", st)
	}
}
