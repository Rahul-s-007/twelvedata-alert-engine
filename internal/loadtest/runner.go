// Package loadtest drives a running engine through stress scenarios and
// reports what it measured: client-side throughput and request latency,
// engine-side memory, store size and tick-to-alert latency, and whether the
// alerts that came out are exactly the ones an independent reference
// expects. Its job is to find the point where the engine bends.
package loadtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Options configures a run.
type Options struct {
	URL   string
	Token string
	// Scale multiplies every scenario's size. 1 is the full run.
	Scale float64
	// Only limits the run to these scenarios; empty means all.
	Only []string
	// Out is where the JSON report is written; empty means nowhere.
	Out string
	Log io.Writer
}

// Result is what one scenario measured.
type Result struct {
	Scenario string         `json:"scenario"`
	About    string         `json:"about"`
	Params   map[string]any `json:"params,omitempty"`
	Seconds  float64        `json:"seconds"`
	Ops      int            `json:"ops"`
	Unit     string         `json:"unit"`
	PerSec   float64        `json:"per_second"`
	Latency  *Latency       `json:"request_latency_ms,omitempty"`
	Extra    map[string]any `json:"extra,omitempty"`
	Engine   Engine         `json:"engine"`
	Checks   []Check        `json:"checks,omitempty"`
	Skipped  string         `json:"skipped,omitempty"`
	Error    string         `json:"error,omitempty"`
}

// Check is one pass/fail assertion about the engine's output.
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

// Latency summarises request latencies in milliseconds.
type Latency struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
}

// Engine is the engine's own view around a scenario.
type Engine struct {
	RSSBeforeMB float64 `json:"rss_before_mb"`
	RSSAfterMB  float64 `json:"rss_after_mb"`
	StoreLogMB  float64 `json:"store_log_mb"`
	StoreLiveMB float64 `json:"store_live_mb"`
	StoreKeys   int     `json:"store_keys"`
	Ticks       uint64  `json:"ticks"`
	AlertsFired uint64  `json:"alerts_fired"`
	Bindings    int64   `json:"rule_bindings"`
}

// status mirrors the parts of GET /status the load test reads.
type status struct {
	PID    int `json:"pid"`
	Stream struct {
		Ticks      uint64  `json:"ticks"`
		Alerts     uint64  `json:"alerts_fired"`
		Bindings   int64   `json:"rule_bindings"`
		Queued     int     `json:"queued_events"`
		OutOfOrder uint64  `json:"out_of_order_dropped"`
		P50        float64 `json:"latency_p50_ms"`
		P99        float64 `json:"latency_p99_ms"`
		Max        float64 `json:"latency_max_ms"`
	} `json:"stream"`
	Feed struct {
		Connected  bool   `json:"connected"`
		Subscribed int    `json:"subscribed_symbols"`
		Ticks      uint64 `json:"ticks"`
	} `json:"feed"`
	Store struct {
		Keys      int   `json:"keys"`
		LiveBytes int64 `json:"live_bytes"`
		LogBytes  int64 `json:"log_bytes"`
	} `json:"store"`
}

type scenario struct {
	name  string
	about string
	run   func(r *Runner, res *Result) error
}

// Runner executes scenarios against one engine.
type Runner struct {
	opt     Options
	http    *http.Client
	id      string // makes this run's users and symbols unique
	results []*Result
	base    *workload // rules created by the "rules" scenario, reused by later ones
}

// errSkip marks a scenario that cannot run in this setup.
type errSkip string

func (e errSkip) Error() string { return string(e) }

// New returns a runner.
func New(opt Options) *Runner {
	if opt.Scale <= 0 {
		opt.Scale = 1
	}
	if opt.Log == nil {
		opt.Log = io.Discard
	}
	opt.URL = strings.TrimRight(opt.URL, "/")
	return &Runner{
		opt: opt,
		id:  strconv.FormatInt(time.Now().UnixNano()%1e6, 36),
		http: &http.Client{
			Timeout:   10 * time.Minute,
			Transport: &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 512, IdleConnTimeout: time.Minute},
		},
	}
}

// Names lists the scenarios in run order.
func Names() []string {
	names := make([]string, len(scenarios))
	for i, s := range scenarios {
		names[i] = s.name
	}
	return names
}

// Run executes the selected scenarios and returns false if a check failed
// or a scenario broke.
func (r *Runner) Run() (bool, error) {
	if _, err := r.status(); err != nil {
		return false, fmt.Errorf("engine not reachable at %s: %w", r.opt.URL, err)
	}
	ok := true
	for _, sc := range scenarios {
		if len(r.opt.Only) > 0 && !slices.Contains(r.opt.Only, sc.name) {
			continue
		}
		res := r.measure(sc)
		r.results = append(r.results, res)
		r.print(res)
		if res.Error != "" {
			ok = false
		}
		for _, c := range res.Checks {
			ok = ok && c.OK
		}
	}
	if r.opt.Out != "" {
		raw, err := json.MarshalIndent(map[string]any{"url": r.opt.URL, "scale": r.opt.Scale, "results": r.results}, "", "  ")
		if err != nil {
			return ok, err
		}
		if err := os.WriteFile(r.opt.Out, raw, 0o644); err != nil {
			return ok, err
		}
	}
	return ok, nil
}

func (r *Runner) measure(sc scenario) *Result {
	res := &Result{Scenario: sc.name, About: sc.about, Params: map[string]any{}, Extra: map[string]any{}}
	r.logf("\n== %s: %s\n", sc.name, sc.about)
	before, err := r.status()
	if err != nil {
		res.Error = err.Error()
		return res
	}
	res.Engine.RSSBeforeMB = rss(before.PID)
	start := time.Now()
	err = sc.run(r, res)
	if res.Seconds == 0 {
		res.Seconds = time.Since(start).Seconds()
	}
	var skip errSkip
	switch {
	case errors.As(err, &skip):
		res.Skipped = string(skip)
		return res
	case err != nil:
		res.Error = err.Error()
	}
	if res.Seconds > 0 {
		res.PerSec = float64(res.Ops) / res.Seconds
	}
	after, err := r.waitReady(30 * time.Second)
	if err != nil {
		res.Error = strings.TrimSpace(res.Error + " engine did not answer after the scenario: " + err.Error())
		return res
	}
	res.Engine.RSSAfterMB = rss(after.PID)
	res.Engine.StoreLogMB = mb(after.Store.LogBytes)
	res.Engine.StoreLiveMB = mb(after.Store.LiveBytes)
	res.Engine.StoreKeys = after.Store.Keys
	res.Engine.Bindings = after.Stream.Bindings
	if after.Stream.Ticks >= before.Stream.Ticks { // not after a restart: counters start over
		res.Engine.Ticks = after.Stream.Ticks - before.Stream.Ticks
		res.Engine.AlertsFired = after.Stream.Alerts - before.Stream.Alerts
	}
	return res
}

func (r *Runner) print(res *Result) {
	switch {
	case res.Skipped != "":
		r.logf("   skipped: %s\n", res.Skipped)
		return
	case res.Error != "":
		r.logf("   ERROR: %s\n", res.Error)
	}
	r.logf("   %s %s in %.2fs = %s %s/s\n", commas(res.Ops), res.Unit, res.Seconds, commas(int(res.PerSec)), res.Unit)
	if l := res.Latency; l != nil {
		r.logf("   request latency ms: p50 %.1f  p95 %.1f  p99 %.1f  max %.1f  (%s requests)\n", l.P50, l.P95, l.P99, l.Max, commas(l.Count))
	}
	keys := make([]string, 0, len(res.Extra))
	for k := range res.Extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		r.logf("   %s: %v\n", k, res.Extra[k])
	}
	e := res.Engine
	r.logf("   engine: rss %.0f -> %.0f MB, store %.0f MB log / %.0f MB live, %s keys, %s bindings\n",
		e.RSSBeforeMB, e.RSSAfterMB, e.StoreLogMB, e.StoreLiveMB, commas(e.StoreKeys), commas(int(e.Bindings)))
	for _, c := range res.Checks {
		mark := "PASS"
		if !c.OK {
			mark = "FAIL"
		}
		r.logf("   [%s] %s: %s\n", mark, c.Name, c.Detail)
	}
}

func (r *Runner) logf(format string, args ...any) {
	_, _ = fmt.Fprintf(r.opt.Log, format, args...)
}

// scaled applies the run's scale to a size, never going below minimum.
func (r *Runner) scaled(n, minimum int) int {
	return max(int(float64(n)*r.opt.Scale), minimum)
}

// ---- HTTP ----

func (r *Runner) do(ctx context.Context, method, path string, body []byte, bearer bool) (int, []byte, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, method, r.opt.URL+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer {
		req.Header.Set("Authorization", "Bearer "+r.opt.Token)
	}
	start := time.Now()
	resp, err := r.http.Do(req)
	if err != nil {
		return 0, nil, time.Since(start), err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	return resp.StatusCode, out, time.Since(start), err
}

func (r *Runner) status() (*status, error) {
	code, body, _, err := r.do(context.Background(), http.MethodGet, "/status", nil, false)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("GET /status: %d", code)
	}
	var st status
	return &st, json.Unmarshal(body, &st)
}

// waitReady polls until the engine answers, for use after a crash.
func (r *Runner) waitReady(limit time.Duration) (*status, error) {
	deadline := time.Now().Add(limit)
	for {
		st, err := r.status()
		if err == nil {
			return st, nil
		}
		if time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (r *Runner) createRule(user string, symbols []string, condition string) (string, time.Duration, error) {
	syms, err := json.Marshal(symbols)
	if err != nil {
		return "", 0, err
	}
	body := fmt.Appendf(nil, `{"name":"load","symbols":%s,"condition":%s}`, syms, condition)
	code, out, took, err := r.do(context.Background(), http.MethodPost, "/users/"+user+"/rules", body, false)
	if err != nil {
		return "", took, err
	}
	if code != http.StatusCreated {
		return "", took, fmt.Errorf("create rule: %d %s", code, out)
	}
	var created struct {
		ID string `json:"rule_id"`
	}
	return created.ID, took, json.Unmarshal(out, &created)
}

func (r *Runner) alertCount(user string) (int, error) {
	code, out, _, err := r.do(context.Background(), http.MethodGet, "/users/"+user+"/alerts", nil, false)
	if err != nil {
		return 0, err
	}
	if code != http.StatusOK {
		return 0, fmt.Errorf("list alerts: %d %s", code, out)
	}
	var list struct {
		Alerts []struct {
			ID string `json:"alert_id"`
		} `json:"alerts"`
	}
	if err := json.Unmarshal(out, &list); err != nil {
		return 0, err
	}
	seen := make(map[string]bool, len(list.Alerts))
	for _, a := range list.Alerts {
		seen[a.ID] = true
	}
	if len(seen) != len(list.Alerts) {
		return len(list.Alerts), fmt.Errorf("user %s has %d alerts but only %d distinct ids", user, len(list.Alerts), len(seen))
	}
	return len(list.Alerts), nil
}

// ---- helpers ----

// parallel runs fn(0..n-1) on workers goroutines and returns the first error.
func parallel(n, workers int, fn func(i int) error) error {
	var next atomic.Int64
	var first atomic.Pointer[error]
	var wg sync.WaitGroup
	for range min(workers, n) {
		wg.Go(func() {
			for first.Load() == nil {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if err := fn(i); err != nil {
					first.CompareAndSwap(nil, &err)
				}
			}
		})
	}
	wg.Wait()
	if err := first.Load(); err != nil {
		return *err
	}
	return nil
}

// samples collects request latencies from many goroutines.
type samples struct {
	mu sync.Mutex
	d  []time.Duration
}

func (s *samples) add(d time.Duration) {
	s.mu.Lock()
	s.d = append(s.d, d)
	s.mu.Unlock()
}

func (s *samples) summary() *Latency {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.d) == 0 {
		return nil
	}
	slices.Sort(s.d)
	at := func(q float64) float64 { return ms(s.d[min(int(q*float64(len(s.d))), len(s.d)-1)]) }
	return &Latency{Count: len(s.d), P50: at(0.50), P95: at(0.95), P99: at(0.99), Max: ms(s.d[len(s.d)-1])}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func mb(n int64) float64 { return float64(n) / (1 << 20) }

// rss is the resident memory of a local process in megabytes, or 0 when
// the engine is not on this machine.
func rss(pid int) float64 {
	if pid <= 0 {
		return 0
	}
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0
	}
	kb, _ := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
	return kb / 1024
}

func commas(n int) string {
	s := strconv.Itoa(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
