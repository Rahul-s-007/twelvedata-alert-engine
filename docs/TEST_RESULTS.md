# Test results

Both test suites, run from scratch on the final engine code: the organisers' public evals, and the tests we wrote ourselves. Every command below was run once, in this order, on a fresh data directory; nothing was re-run to get a better number.

| | |
|---|---|
| Date | 12 December 2026, 18:21 to 18:25 Dubai time |
| Code | commit `41d5f8a`, the last commit that changed engine code |
| Machine | Apple M1 Pro, 10 cores, 16 GB, macOS 15.7, Go 1.26.5 |
| Engine settings | defaults: 10 shards, disk sync on every commit |

## Summary

| Suite | Against | Result |
|---|---|---|
| Organisers' public evals | the real Twelve Data API and WebSocket feed | **25/25**: levels 1 and 2 pass (validation 8/8, CRUD 5/5, daily 13/13, fundamentals 3/3, stream 9/9) |
| Organisers' restart check | the same engine after `kill -9` | **15/15**: level 3 passes (3/3); the engine answered 0.04 s after the restart |
| Our level 4/5 self-check | the same engine, `EVAL:` symbols | **PASS**: 10 indicator rules exact (294 alerts), batch rules hold, 10,185 of 10,185 alerts at scale |
| Our load and stress test | a second engine with the built-in fake market | **15 of 15 correctness checks pass** over ten scenarios, including five `kill -9` during ingestion |
| Unit tests with the race detector | | all 8 packages pass |
| `gofmt`, `go vet`, `golangci-lint` (default configuration) | | clean, 0 issues |

## 1. The organisers' public evals

Their runner and cases, unchanged ([evals/run_evals.py](../evals/run_evals.py), [evals/public_cases.json](../evals/public_cases.json)), against an engine started with an empty data directory on the real API.

```bash
python3 evals/run_evals.py --url http://127.0.0.1:18201 --cases evals/public_cases.json --save-state state.json
```

```text
Reachability
  [PASS] reachable GET /users/{id}/rules returned 200

Validation
  [PASS] V01 Unsupported interval returns 400: 400, reason: {"error": "condition.left.indicator.interval: unsupported interval \"13min\"; st
  [PASS] V02 Unknown operator returns 400: 400, reason: {"error": "condition.op: unknown operator \"between\"; use one of: crosses_above
  [PASS] V03 Unknown operand returns 400: 400, reason: {"error": "condition.left: unknown operand \"vibes\"; use one of: field, indicat
  [PASS] V04 Missing right side returns 400: 400, reason: {"error": "condition: missing \"right\"; a comparison needs \"left\", \"op\" and
  [PASS] V05 Empty symbols returns 400: 400, reason: {"error": "symbols: must contain at least one symbol"}
  [PASS] V06 Malformed JSON returns 400: 400, reason: {"error": "body is not valid JSON: unexpected end of JSON input (at byte 9)"}
  [PASS] V07 Valid daily rule is accepted: 201 with rule_id
  [PASS] V08 Valid stream rule is accepted: 201 with rule_id

CRUD
  [PASS] C01 create returns 201 with rule_id (got 201)
  [PASS] C02 new rule appears in the list
  [PASS] C03 delete returns 2xx (got 200)
  [PASS] C04 deleted rule is gone from the list
  [PASS] C05 another user does not see these rules

Daily backtest
  [PASS] D01 Price crosses above a constant
  [PASS] D02 Price crosses below a constant
  [PASS] D03 Indicator below a constant, re-arms after going false
  [PASS] D04 Price crosses above an indicator
  [PASS] D05 all: RSI low AND price below a level
  [PASS] D06 any: price below a level OR RSI very low
  [PASS] D07 One rule, several symbols
  [PASS] D08 Nested any inside all
  [PASS] D09 Never fires
  [PASS] D10 Crypto: price crosses below a constant
  [PASS] D11 Crypto: RSI below a constant, re-arms
  [PASS] D12 Forex: price crosses below a constant
  [PASS] D13 Forex: all with RSI and SMA

Fundamentals backtest (level 6)
  [PASS] F01 Earnings surprise below 5% gates a crossing, per symbol
  [PASS] F02 field compared with field: EPS beat and RSI below 45
  [PASS] F03 Path missing for an ETF: never fires

Stream (about 90 s)
  [PASS] S01 Always-true rule fires exactly once and never repeats: expected 1, got 1
  [PASS] S02 Always-false rule never fires: expected 0, got 0
  [PASS] S03 crosses_above never fires without an actual crossing (no previous tick is not a crossing): expected 0, got 0
  [PASS] S04 any with one true branch fires once: expected 1, got 1
  [PASS] S05 Forex symbol on the stream: expected 1, got 1
  [PASS] S-FIELDS alerts carry ['alert_id', 'detected_at', 'rule_id', 'symbol', 'triggered_at', 'values'] (0 incomplete)
  [PASS] S-ORDER triggered_at is the tick time, not after detected_at
  [PASS] S-UNIQUE alert_id values are unique
  [INFO] detection latency: median 0.000 s, max 0.000 s (level 5 asks for under 1 s)
  [PASS] S-ISOLATION another user receives none of these alerts

State saved to <scratch>/state.json. Now kill -9 the engine, start it, and run --after-restart.

Summary
  reachability 1/1
  validation  8/8
  crud        5/5
  daily       13/13
  fundamentals 3/3
  stream      9/9
  Level 1 (Daily data): pass, 10/10
  Level 2 (Stream): pass, 15/15
  Score: 25/25 for the levels this run covers
```

The `[INFO]` line is `detected_at` minus `triggered_at`. On the WebSocket feed an event's timestamp is the minute the price belongs to, not the moment of the price; the organisers confirmed that the moment of the price is when the event arrives and that latency is measured from there. So for live prices `triggered_at` is the arrival time, and the figure above is the engine's own delay, rounded by the runner to milliseconds. The same delay under load is in the load test below (`live`).

Then the engine was killed with `kill -9`, started again on the same data directory, and their restart check was run:

```bash
python3 evals/run_evals.py --url http://127.0.0.1:18201 --cases evals/public_cases.json --after-restart state.json
```

```text
Reachability
  [PASS] reachable GET /users/{id}/rules returned 200

After restart (about 60 s)
  [PASS] R01 all rules are still there
  [PASS] R02 no alert repeated or lost after restart
  [PASS] R03 stream is live again: a new rule fires within 30 s

Summary
  reachability 1/1
  restart     3/3
  Level 3 (Restart): pass, 15/15
  Score: 15/15 for the levels this run covers
```

## 2. Our own tests

### 2.1 Levels 4 and 5 against a reference

[evals/selfcheck.py](../evals/selfcheck.py) covers what the public evals do not: indicators on the stream and the stream at scale, through `POST /eval/ticks`, each alert count compared with a reference computed in the script.

```bash
python3 evals/selfcheck.py --url http://127.0.0.1:18201
```

```text
Level 4: stream indicators on EVAL symbols
  [PASS] rsi<35                   expected   7, got   7
  [PASS] rsi>65                   expected  16, got  16
  [PASS] price x> sma20           expected  60, got  60
  [PASS] price x< ema9 5min       expected  60, got  60
  [PASS] ema9 x> sma20            expected  10, got  10
  [PASS] macd hist>0              expected  14, got  14
  [PASS] macd x< signal           expected  13, got  13
  [PASS] price<bb lower           expected  66, got  66
  [PASS] roc>0.05                 expected  27, got  27
  [PASS] all rsi<45 & price<sma   expected  21, got  21
  alerts 294, unique ids True, feed batch max 11 ms
  [PASS] out-of-order batch -> 400 {'error': 'ticks[1]: EVAL:L4e3824a timestamp 2026-12-12T15:55:47.313Z is before the previous tick (2026-12-12T15:5…
  [PASS] rejected batch applied nothing
  [PASS] public endpoint, no token -> 200
Level 5: scale (300 users x 20 rules, 500 symbols, 60000 ticks)
  created 6000 rules in 2.8 s
  fed 60000 ticks in 0.49 s (122258 ticks/s); batch p50 16 ms, max 23 ms
  [PASS] alerts: expected 10185, got 10185, rules with a wrong count: 0
  status stream: {"shards": 10, "live_symbols": 5, "rule_bindings": 6022, "ticks": 64411, "alerts_fired": 10480, "out_of_order_dropped": 0, "queued_e…
RESULT: PASS
```

### 2.2 Load and stress test

`alertengine loadtest` ([internal/loadtest](../internal/loadtest)), all ten scenarios at full size, against a fresh engine running under `run.sh`-style supervision so that it comes back after each kill. What each scenario is for is described in [LOADTEST.md](LOADTEST.md); the raw result of this run is [loadtest/final.json](loadtest/final.json).

```bash
./alertengine loadtest --url http://127.0.0.1:18202 --out final.json
```

| Scenario | Work | Rate | Latency and notes | Correctness against the reference |
|---|---|---|---|---|
| `rules` | 20,000 rules in 2.8 s | 7,127 rules/s | request p50 8.1 ms, p99 21.6 ms | throughput only |
| `ingest` | 2,000,000 ticks in 1.7 s | 1,175,447 ticks/s | request p50 33.1 ms, p99 56.5 ms | PASS alert total: reference 155,857, engine fired 155,857; PASS per-user alerts: 25 of 25 sampled users exact, ids distinct |
| `single` | 19,968 ticks in 4.5 s | 4,419 ticks/s | request p50 13.1 ms, p99 26.5 ms | PASS alert total: reference 348, engine fired 348; PASS per-user alerts: 8 of 8 sampled users exact, ids distinct |
| `hot` | 5,000 ticks in 0.8 s | 6,253 ticks/s | request p50 79.1 ms, p99 113.8 ms | PASS alert total: reference 207,672, engine fired 207,672; PASS per-user alerts: 25 of 25 sampled users exact, ids distinct |
| `storm` | 20,000 ticks in 2.0 s | 10,040 ticks/s | request p50 192.3 ms, p99 370.8 ms | PASS alert total: reference 1,002,500, engine fired 1,002,500; PASS per-user alerts: 25 of 25 sampled users exact, ids distinct |
| `indicators` | 400,000 ticks in 0.3 s | 1,264,577 ticks/s | request p50 31.8 ms, p99 39.7 ms | PASS indicator rules fire: 15,343 alerts |
| `readers` | 480,000 ticks in 1.0 s | 483,803 ticks/s | request p50 78.7 ms, p99 154.3 ms; reads: 19,868 requests on 32 connections: p50 1.2 ms, p99 11.7 ms, max 33.8 ms | PASS alert total: reference 21,001, engine fired 21,001; PASS per-user alerts: 25 of 25 sampled users exact, ids distinct; PASS reads succeed under write load: 0 failed |
| `symbols` | 200,000 new symbols in 0.3 s | 573,610 new symbols/s | request p50 65.0 ms, p99 100.8 ms; 1389 bytes of memory per symbol | throughput only |
| `crash` | 300,000 ticks in 24.8 s | 12,078 ticks/s | 5 kills, 17 requests sent again | PASS engine was killed mid-run: 5 of 5 kills landed; PASS per-user alerts: 20 of 20 sampled users exact, ids distinct |
| `live` | 760,870 live ticks in 15.2 s | 50,015 live ticks/s | tick to alert: p50 5.505, p99 21.495, max 52.287 | PASS feed keeps up: at most 621 events queued |

Peak memory of the engine over the run: 1,730 MB.

```text
== rules: rule creation storm: many users creating rules at once
   20,000 rules in 2.81s = 7,126 rules/s
   request latency ms: p50 8.1  p95 13.3  p99 21.6  max 34.8  (20,000 requests)
   engine: rss 20 -> 85 MB, store 5 MB log / 5 MB live, 20,000 keys, 20,000 bindings

== ingest: tick flood: large batches from parallel senders over thousands of rules
   2,000,000 ticks in 1.70s = 1,175,446 ticks/s
   request latency ms: p50 33.1  p95 44.7  p99 56.5  max 56.6  (400 requests)
   alerts_per_second: 91600
   engine: rss 85 -> 271 MB, store 94 MB log / 47 MB live, 182,883 keys, 20,000 bindings
   [PASS] alert total: reference 155,857, engine fired 155,857
   [PASS] per-user alerts: 25 of 25 sampled users exact, ids distinct

== single: one tick per request from many connections: the cost of a commit
   19,968 ticks in 4.52s = 4,418 ticks/s
   request latency ms: p50 13.1  p95 21.9  p99 26.5  max 45.3  (19,968 requests)
   alerts_per_second: 77
   engine: rss 271 -> 272 MB, store 100 MB log / 47 MB live, 183,377 keys, 20,064 bindings
   [PASS] alert total: reference 348, engine fired 348
   [PASS] per-user alerts: 8 of 8 sampled users exact, ids distinct

== hot: hot symbol: tens of thousands of rules on one symbol
   5,000 ticks in 0.80s = 6,253 ticks/s
   request latency ms: p50 79.1  p95 113.8  p99 113.8  max 113.8  (10 requests)
   alerts_per_second: 259727
   rules_times_ticks_per_second: 125,065,998
   engine: rss 272 -> 454 MB, store 175 MB log / 106 MB live, 416,052 keys, 40,064 bindings
   [PASS] alert total: reference 207,672, engine fired 207,672
   [PASS] per-user alerts: 25 of 25 sampled users exact, ids distinct

== storm: alert storm: every second tick fires every rule on its symbol
   20,000 ticks in 1.99s = 10,039 ticks/s
   request latency ms: p50 192.3  p95 364.8  p99 370.8  max 370.8  (40 requests)
   alerts_per_second: 503235
   engine: rss 454 -> 1279 MB, store 513 MB log / 367 MB live, 1,433,652 keys, 50,064 bindings
   [PASS] alert total: reference 1,002,500, engine fired 1,002,500
   [PASS] per-user alerts: 25 of 25 sampled users exact, ids distinct

== indicators: indicator-heavy rules: 40 distinct indicators per symbol
   400,000 ticks in 0.32s = 1,264,577 ticks/s
   request latency ms: p50 31.8  p95 39.5  p99 39.7  max 39.7  (80 requests)
   engine_time_spanned: 1h40m0s
   engine: rss 1279 -> 1301 MB, store 538 MB log / 374 MB live, 1,452,978 keys, 58,064 bindings
   [PASS] indicator rules fire: 15,343 alerts

== readers: readers during writes: alert and rule lists while ticks pour in
   480,000 ticks in 0.99s = 483,803 ticks/s
   request latency ms: p50 78.7  p95 120.4  p99 154.3  max 154.3  (96 requests)
   alerts_per_second: 21167
   reads: 19,868 requests on 32 connections: p50 1.2 ms, p99 11.7 ms, max 33.8 ms
   engine: rss 1301 -> 1482 MB, store 555 MB log / 380 MB live, 1,474,055 keys, 58,064 bindings
   [PASS] alert total: reference 21,001, engine fired 21,001
   [PASS] per-user alerts: 25 of 25 sampled users exact, ids distinct
   [PASS] reads succeed under write load: 0 failed

== symbols: symbol explosion: a huge number of symbols seen once
   200,000 new symbols in 0.35s = 573,609 new symbols/s
   request latency ms: p50 65.0  p95 100.8  p99 100.8  max 100.8  (20 requests)
   memory_per_symbol_bytes: 1389
   store_per_symbol_bytes: 293
   engine: rss 1482 -> 1730 MB, store 612 MB log / 436 MB live, 1,674,055 keys, 58,064 bindings

== crash: kill -9 during ingestion, five times: nothing lost, nothing repeated
   300,000 ticks in 24.84s = 12,078 ticks/s
   kills: 5
   requests_resent: 17
   requests_split_per_symbol: 3
   engine: rss 1730 -> 1634 MB, store 630 MB log / 442 MB live, 1,699,364 keys, 60,064 bindings
   [PASS] engine was killed mid-run: 5 of 5 kills landed
   [PASS] per-user alerts: 20 of 20 sampled users exact, ids distinct

== live: live feed flood: the WebSocket path at full rate
   760,870 live ticks in 15.21s = 50,015 live ticks/s
   alerts_per_second: 2350
   dropped_out_of_order: 0
   max_queued_events: 621
   tick_to_alert_ms: p50 5.505, p99 21.495, max 52.287 (since engine start)
   engine: rss 1634 -> 800 MB, store 649 MB log / 453 MB live, 1,738,682 keys, 60,064 bindings
   [PASS] feed keeps up: at most 621 events queued
```

### 2.3 Unit tests, race detector and linters

```bash
gofmt -l .                  # prints nothing
go vet ./...                # prints nothing
go test -race -count=1 ./...
golangci-lint run ./...
```

```text
ok  	alertengine/app/alert	1.828s
ok  	alertengine/app/condition	1.798s
ok  	alertengine/app/daily	2.880s
ok  	alertengine/app/indicator	2.144s
ok  	alertengine/app/market	2.989s
ok  	alertengine/app/rule	2.814s
ok  	alertengine/app/storage	4.386s
ok  	alertengine/app/stream	6.939s
0 issues.
```

## Reproducing

The organisers' evals and the self-check need an engine with a Twelve Data key (see the README's Run section). The load test needs no key: start `alertengine fake-market`, point an engine at it and run `alertengine loadtest`, as described in [LOADTEST.md](LOADTEST.md). Never point the load test at an instance that matters: it creates tens of thousands of rules and kills the engine.
