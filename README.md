# Alert Engine

A market alert engine on [Twelve Data](https://twelvedata.com), written in Go for the Twelve Data hackathon (backend track). Users create rules; the engine watches prices, indicators, fundamentals and news, and stores an alert at the moment a rule's condition becomes true.

One binary, one data file, no external services.

This is the engine, built for the hackathon. What a production deployment would need around it (authentication, alert delivery, high availability, backups, bounded state) was thought through and left out on purpose; see [Beyond the hackathon](#beyond-the-hackathon) for the reasons and the build plan.

- UI: `GET /`
- API description for people and agents: `GET /openapi.json`
- Engine state (feed, credits, latency, memory): `GET /status`

Documentation:

- [docs/DESIGN.md](docs/DESIGN.md): the design decisions and why each was taken, how it was verified, known limits, and what production would need next
- [docs/architecture.html](docs/architecture.html): a walk through the life of a tick and of a rule ([diagram](docs/architecture.svg))
- [docs/LOADTEST.md](docs/LOADTEST.md): load and stress test report, bottlenecks found and fixed

![Alert engine architecture](docs/architecture.svg)

## Levels

| # | Level | State | How it was checked |
|---|-------|-------|--------------------|
| 1 | Daily data | done | public evals against the real API: validation 8/8, CRUD 5/5, daily 13/13 |
| 2 | Stream | done | public stream evals on the real WebSocket: 9/9 |
| 3 | Restart | done | public restart evals with `kill -9`: 3/3; ready 0.1 s after start with 6,000 rules |
| 4 | Indicators on the stream | done | every indicator within 0.0004% of the API on 1,500 live candles (`TestMatchesAPI`); 294 alerts from 10 indicator rules match an independent reference exactly |
| 5 | Stream at scale | done | 20,000 rules, 2,000 symbols, 2,000,000 ticks: 1.2 M ticks/s with disk sync on, all 155,857 alerts match a reference; a million alerts stored at 609,000/s; 60,000 rules on one symbol with all 1.8 M alerts exact; five `kill -9` during ingestion lose and repeat nothing ([load test](docs/LOADTEST.md)) |
| 6 | Fundamentals | done | public evals 3/3, plus `statistics`, `earnings` and `income_statement` fields on the real API |
| 7 | Thousands of instruments | done | credits are spent per symbol, not per rule: 1,200 rule-symbol pairs cost 123 credits; a 429 waits for the next minute |
| 8 | News and earnings | done | `{"news": {}}` operand, one alert per press release; earnings through `field` |
| 9 | UI | done | rule builder with templates, live alerts, inline backtests; checked in the browser with no console errors |

## Our own load and stress tests

**Why.** The organisers' public evals are a starting point: 25 cases and 3 restart checks that ask whether a rule fires at all, on a handful of rules. They cover levels 1 to 3 and fundamentals, and say nothing about levels 4 and 5 or about what happens with 20,000 rules, a million alerts or a `kill -9` in the middle of a batch. The hidden evals and the review look at exactly that ("reliability and correctness under load"), and passing the public set showed where the engine works, not where it breaks. So we built our own tests to push it until it bent, measured it there, fixed what we found and measured again.

**What we built.**

- **`alertengine loadtest`** ([internal/loadtest](internal/loadtest)): ten scenarios against a running engine, each ending in a correctness check, with the results written as JSON. Full report: [docs/LOADTEST.md](docs/LOADTEST.md).
- **An independent reference.** Speed without correctness is not a result. The load test carries its own small model of the rules, sharing no code with the engine, and compares alert totals and sampled users' alerts with what the engine stored.
- **A fake Twelve Data** (`alertengine fake-market`): REST and a WebSocket feed at any tick rate, so tests run at speeds the real feed never reaches and spend no API credits.
- **`evals/selfcheck.py`**: levels 4 and 5 against a reference, which the public evals do not cover: 10 indicator rules, then 6,000 rules for 50 users, plus the batch rules of `/eval/ticks` (out of order is a 400 and applies nothing).
- **Profiling on demand**: `--debug-addr` serves pprof, and `/status` reports queue depth, latency percentiles and memory, so a slow scenario can be explained, not just observed.

**What each scenario is for.**

| Scenario | What it does | What it tests |
|---|---|---|
| `rules` | 1,000 users create 20,000 rules over 64 connections | the API's write path: one durable write per request |
| `ingest` | 2,000,000 ticks in batches over those 20,000 rules | raw tick throughput |
| `single` | 20,000 requests of one tick each | the cost of one commit per request |
| `hot` | 20,000 rules on a single symbol | fan-out on one symbol, the worst case for rule lookup |
| `storm` | every second tick fires 100 rules on 100 symbols | the alert write path: a million alerts |
| `indicators` | 200 symbols with 40 indicators each over 100 minutes of candles | candle building and indicator updates |
| `readers` | 32 connections list alerts and rules during ingestion | readers against writers |
| `symbols` | 200,000 symbols seen once | memory and storage per symbol |
| `crash` | `kill -9` five times at random moments during ingestion | nothing lost, nothing repeated |
| `live` | 1,000 symbols on the WebSocket feed at 50 ticks/s each | the live path: queues and tick-to-alert latency |

**What it found, and what that changed.** The first full run passed every correctness check and was slow. The profile showed why: over 60 seconds of "full load" on a 10-core machine the engine used 10.9 seconds of CPU. It was waiting on the disk, not working.

| Found | Fix | Effect |
|---|---|---|
| Three locks were held across a disk sync (tick endpoint, alert repository, rule service), so requests queued behind a 4 ms sync one at a time | No lock is held across a sync; requests that arrive together share one | rule creation 273 to 6,779 per second; batch ticks 138,000 to 1.2 million per second; single-tick requests 252 to 4,077 per second |
| Every alert was in memory twice, once stored and once decoded | Alerts are kept once and served as the stored bytes | peak memory 2.4 GB to 1.6 GB; restart with 1.46 million alerts 9.6 s to 4.8 s; reads during writes p99 26 ms to 7.6 ms |
| Every symbol allocated maps it rarely used | Allocated on first use | 141 MB less for 200,000 symbols |
| A tick walked every rule on its symbol, so throughput fell as rules grew | Price rules indexed by level | 20,000 rules on one symbol: 1,186 to 6,676 ticks per second |
| Alerts detected in the same millisecond could be listed in a different order after a restart | A total order: detection time, tick time, id | the same list before and after a restart |
| Live tick-to-alert latency p50 44 ms, p99 82 ms | Follows from the lock fixes | p50 5 ms, p99 20 ms |

**What it showed.** In every run, before and after the fixes, all 15 correctness checks pass: each alert total equals the reference (155,857, 207,672 and 1,002,500 in three of the scenarios), sampled users have exactly their expected alerts with distinct ids, no read failed under write load, and after five `kill -9` during ingestion nothing was lost or repeated. The same tests now guard later changes: after the six fixes from the adversarial review, the public evals, the self-check and the tick scenarios of the load test were run again before the push.

The scenarios that still bend the engine, and what to do about each, are listed at the end of the [report](docs/LOADTEST.md).

## Run

```bash
cp .env.example .env        # put TWELVEDATA_API_KEY in it
go run . serve              # http://localhost:8080
```

`./run.sh` builds the binary and restarts it whenever it exits, which is how the public instance runs (`kill -9` it and it is back in a fraction of a second).

Or with Docker:

```bash
docker build -t alertengine .
docker run -p 8080:8080 -v "$PWD/data:/data" --env-file .env alertengine
```

| Flag | Environment | Default | Meaning |
|------|-------------|---------|---------|
| `--addr` | `ADDR`, `PORT` | `:8080` | listen address |
| `--data` | `DATA_DIR` | `data` | directory of the store file |
| `--credits` | `TWELVEDATA_CREDITS_PER_MINUTE` | `600` | API credit budget per minute |
| `--debug-addr` | `DEBUG_ADDR` | off | serve pprof on this address, for example `127.0.0.1:6060` |
| | `TWELVEDATA_API_KEY` | | Twelve Data key |

Checks:

```bash
go test -race ./...
golangci-lint run ./...
python3 evals/run_evals.py --url http://localhost:8080                       # the organisers' public evals
python3 evals/selfcheck.py --url http://localhost:8080   # levels 4 and 5 against a reference
./alertengine loadtest --url http://localhost:8787       # stress test; use a throwaway instance
```

The load test creates tens of thousands of rules and kills the engine, so it must never be pointed at the public instance. [docs/LOADTEST.md](docs/LOADTEST.md) has the setup, the results and what they changed.

`go run . fake-market` starts a stand-in for the Twelve Data REST and WebSocket APIs built from `evals/public_candles.json`, for working without spending credits (`TWELVEDATA_REST_URL`, `TWELVEDATA_WS_URL` point the engine at it).

## API

| Method | Path | |
|--------|------|-|
| `POST` | `/users/{user_id}/rules` | create a rule, `201` with the rule |
| `GET` | `/users/{user_id}/rules` | `{"rules": [...]}` |
| `DELETE` | `/users/{user_id}/rules/{rule_id}` | delete |
| `GET` | `/users/{user_id}/alerts?since=` | `{"alerts": [...]}`, oldest first |
| `GET` | `/users/{user_id}/rules/{rule_id}/backtest?days=30` | days on which the rule would have fired |
| `POST` | `/eval/ticks` | feed ticks for `EVAL:` symbols (public, no token); any other symbol is a 400, so nobody can inject prices into live symbols |

Errors are `{"error": "..."}`. A 400 names the JSON path and what to write instead:

```
condition.all[1].left.indicator.interval: unsupported interval "13min"; stream rules use 1min, 5min, 15min, 30min, 1h and daily rules use 1day
```

### Rules

```json
{"name": "BTC oversold", "symbols": ["BTC/USD"],
 "condition": {"all": [
   {"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 30}},
   {"left": {"price": {}}, "op": "lt", "right": {"indicator": {"name": "sma", "interval": "5min", "time_period": 20}}}]}}
```

Operands: `value`, `price`, `indicator`, `field`, `news`. Operators: `gt`, `gte`, `lt`, `lte`, `crosses_above`, `crosses_below`. `all` and `any` nest to 32 levels.

The operands decide what kind of rule it is:

- **Stream rule**: price and indicators on `1min`, `5min`, `15min`, `30min` or `1h`. Checked on every tick. Indicators use closed candles, price is the tick. The engine computes `sma`, `ema`, `rsi`, `roc`, `bbands` and `macd` itself.
- **Daily rule**: indicators on `1day` (any Twelve Data indicator and parameter), `field` and `news`. Checked when a daily candle closes. Price is the close of the latest closed daily candle.
- A rule on price and constants only is a stream rule and can also be backtested. Mixing an intraday indicator with a daily operand is a 400, because the two are never evaluated at the same moment.

An indicator with several lines picks one with `"output"`, the line's key in the API response: `macd`, `macd_signal`, `macd_hist` for `macd`; `upper_band`, `middle_band`, `lower_band` for `bbands`. Without `output` the rule uses the first line, `macd` and `upper_band`. An unknown `output` is a 400 that lists the valid ones. Period parameters of daily indicators (`time_period`, `fast_period`, ...) must be whole numbers from 1 to 800 and `sd` above 0; the API would refuse anything else and the rule would never fire, so it is a 400 at creation. This holds for every API indicator in daily rules (`stoch`, `aroon`, `keltner` and so on); the line names and their order were read from the API.

A `field` is an endpoint name followed by a path in its response: `earnings.earnings.0.surprise_prc`, `statistics.valuations_metrics.trailing_pe`. A path that does not exist for a symbol makes the comparison false.

`{"left": {"news": {}}, "op": "gt", "right": {"value": 0}}` fires once for every press release published after the rule was created (`{"news": {"lookback_hours": 24}}` also takes the last day's). It is an ordinary operand, so `all` can combine it with a fundamentals filter. The alert's `values` carry the item's id and title.

### When a rule fires

For each symbol of a rule the engine keeps one bit: is the condition true right now. An alert is stored when the bit goes from false to true. While the condition stays true nothing more is stored; once it has been false, it can fire again.

- A new rule fires on its first evaluation if the condition is already true.
- `crosses_above` needs a previous tick or candle. With none, it is false. The previous tick is the symbol's, not the rule's: a rule created after tick 9 fires on the next tick 11 if it watches for a cross above 10, with or without a restart in between. A crossing that happened before the rule existed is not reported.
- A comparison with a missing value (indicator still warming up, field absent) is false.
- A stream indicator on a live symbol is not evaluated until its history has been loaded from `/time_series`, so it never fires on half-warm values.

## How it works

The diagram at the top shows the whole engine; in short:

```
WebSocket feed ─┐                       ┌─ shard 0 ─ symbols A, D, ... ─┐
                ├─ hash(symbol) % N ───►├─ shard 1 ─ symbols B, E, ... ─┼─► one batch per commit ─► store
POST /eval/ticks┘                       └─ shard N ─ ...               ─┘      (alerts + state)
```

### How rules are found for a tick

There is no search. Each symbol has a state object owned by one shard goroutine (`app/stream`). When a rule is created it is *bound* to the state of each of its symbols: the condition tree is compiled against that symbol's price sample and indicator slots. A tick is routed by a hash of its symbol to the shard, the symbol's state is one map lookup, and the tick looks only at bindings on that state. Rules of other symbols are never touched, so the cost of a tick does not depend on the number of rules in the engine.

On the symbol itself, rules that are just the price against a constant (`price > 100`, `price crosses below 95`) are kept sorted by that constant. Such a rule can only change on a tick that moves the price onto or across its level, so a tick from `a` to `b` evaluates the levels between `a` and `b`, found with a binary search, and skips the rest (`app/stream/levels.go`). With 60,000 such rules on one symbol a tick still costs what its alerts cost, not 60,000 checks. Compound and indicator rules are evaluated on every tick of their symbol.

Bindings on one symbol share work. Ten rules using `rsi(14, 5min)` read one indicator slot, which is updated once when a 5-minute candle closes.

A shard is single-writer, so there are no locks on the hot path. Ticks that queue up while a shard is busy are handled as one batch and committed with one write.

`POST /eval/ticks` puts its ticks through the same `onTick` function on the same shards; the only difference is that the request waits for the commit before answering.

### How duplicate alerts are prevented

Three layers:

1. **Edge trigger.** The per-rule, per-symbol bit described above. An alert is produced only on false to true.
2. **Atomic commit.** A batch's alerts, the trigger bits it changed and the symbol state (last tick, open candle, indicator state) go to the store as one checksummed record. For live symbols the state alone is written at most every two seconds, but never apart from a trigger change: a batch that fired or re-armed a rule always carries the price it was decided on. After a crash either all of it is there or none of it. There is no moment where an alert is stored but the engine has forgotten that the rule already fired.
3. **Deterministic alert ids.** An alert's id is a hash of rule, symbol and cause (tick sequence and time, the candle's date, or the news item's id). Storing the same event twice is a no-op.

### Restart

The store (`app/storage`) is an append-only log of batches, each with a CRC-32C, replayed at start. A torn tail from `kill -9` is cut off. One process owns a data directory: the store takes a file lock, so a second engine started on the same directory (running `run.sh` twice) exits with a clear error instead of rewriting the log under the first. The log compacts itself when it is mostly garbage. Rules, alerts, trigger bits and symbol state are all in it, so after a restart crossings still see the tick from before the restart and indicators continue from their saved state. Live symbols are also re-warmed from `/time_series` after the feed reconnects, since ticks were missed while the process was down.

### Indicators on the stream

Candles are built from ticks per symbol and interval; a candle closes when the first tick of the next interval arrives. Indicators (`app/indicator`) are incremental: each closed candle is one `Push`, no history is re-read. For live symbols 1,500 candles of history are loaded from `/time_series` so that values match the API (EMA-based indicators depend on where the series starts). The API publishes candles a minute or two late, so locally closed candles that are newer than the API's newest are kept when history is applied.

### How credits are spent

Every call to Twelve Data goes through one client (`app/market`) with:

- a **limiter** on the wall-clock minute, the same window the API uses, set a little under the plan's limit. A fifth of the budget is kept for interactive requests (backtests), so a background refresh cannot starve a user.
- **429 handling**: the minute is marked as used up and the call waits for the next minute. It is not retried right away and does not count as a failed attempt.
- a **cache with single-flight**: identical requests share one upstream call and its result.

What is fetched:

| Data | When | Cost |
|------|------|------|
| Stream prices | WebSocket, one connection | none |
| Stream indicator warm-up | once per symbol and interval, and after a reconnect | 1 |
| Daily candles | per symbol when a daily candle closes | 1 |
| Daily indicators | per symbol and distinct indicator when a daily candle closes | 1 each |
| Fundamentals | per symbol and endpoint, at most every 12 hours | 1 each |
| News | per symbol with a news rule, every 5 minutes | 1 |

Cost follows distinct data, not rules or users: 30 users with rules on the same 40 symbols cost the same as one user. After a daily candle is judged, the symbol sleeps until the next close of its exchange (UTC midnight for crypto and forex), so a quiet day costs nothing. If the expected candle is not there yet (API lag, holiday) the engine looks again after 15 minutes, backing off to 2 hours.

## Design decisions

The reasoning, the alternatives and the costs are in [docs/DESIGN.md](docs/DESIGN.md). In short:

| Decision | Why |
|----------|-----|
| One binary, one data file, no external services | the demo kills the process; with nothing else to start, restart is 0.12 s and nothing can be out of step |
| Own append-only log with checksummed batches | an alert, its trigger bit and the symbol state are one record, so a crash keeps all of it or none: one firing, one alert |
| Answer after the disk sync, many requests per sync, no lock held across a sync | the task wants alerts saved before the 200; group commit took rule creation from 273 to 6,655 per second |
| One goroutine per shard owns its symbols | per-symbol order without locks on the tick path; symbols run in parallel |
| Eval ticks and WebSocket ticks share one path; the public endpoint takes `EVAL:` symbols only | the task forbids a separate path; live symbols cannot be fed or frozen from outside |
| Price rules indexed by level | a tick looks only at levels it passed: 6,676 instead of 1,186 ticks/s with 20,000 rules on one symbol |
| Crossings use the symbol's previous tick | the task's definition; the same answer with or without a restart |
| Stream and daily operands cannot be mixed (400) | two clocks in one condition would be a silent guess |
| Stream indicators computed incrementally, daily ones by the API | per-tick speed on the stream; exact API values and all 102 indicators on daily data |
| Credits follow distinct data; limiter on the API's own minute; a 429 waits | 1,800 rule-symbol pairs over 150 symbols cost 286 credits |
| UI is one embedded HTML file that inserts only text | nothing to build or break; rule names and symbols cannot inject markup |

## UI

`GET /` serves a single page, embedded in the binary:

- **New rule**: templates, a condition builder with `ALL of` / `ANY of` groups, and a preview that shows the rule as a sentence and as the exact JSON, with a button that copies it as a `curl` command.
- **Active rules**: each rule in plain words with its symbols and how often it fired; backtest on 30, 90 or 365 daily candles inline; clone back into the builder; delete with a confirmation.
- **Alerts**: live, newest first, with the values that fired the rule and the tick-to-alert time; filter by symbol or rule; optional sound.
- The header shows the feed state, subscribed symbols, credits used this minute and tick-to-alert p99. The trader id at the top switches users.

## Known limits

Found in review and left as they are; details in [docs/DESIGN.md](docs/DESIGN.md#11-known-limits).

- A price-only rule on a stock is a stream rule; if the WebSocket plan does not carry the symbol it never alerts live (shown in `/status` and on the rule's card). A daily rule works.
- After `kill -9` a live symbol resumes from state up to two seconds old unless a rule changed in between; ticks during downtime are not replayed.
- An indicator first used on an `EVAL:` symbol after more than 256 candles is seeded from the last 256; long periods can be off by more than 0.5%. Default periods are exact.
- A failed disk write is logged but still answered with 200; damage in the middle of the log drops what follows it. Neither is caused by `kill -9`.
- SIGTERM with tick requests in flight takes up to ten seconds.

## Beyond the hackathon

The hackathon scores the engine: correct alerts, no duplicates, restart, scale. All the work went there. The five systems below surround an engine in real operation. They were thought through and deliberately not built at this stage; each has a plan that starts from code already in this repository. The same plan is in [docs/DESIGN.md](docs/DESIGN.md#12-beyond-the-hackathon-what-production-needs), after the design decisions it builds on.

| Area | Today | What production needs |
|------|-------|-----------------------|
| Authentication and tenancy | The user id is a URL segment anyone can type; CORS is open | API keys, roles, per-tenant quotas, request rate limits |
| Alert delivery | Alerts are stored and polled | Push by webhook, email and mobile, with retries, a dead-letter queue and delivery receipts |
| High availability | One process, one disk, one WebSocket connection | A standby with failover, and backfill of the ticks missed while down |
| Backups and corruption handling | One log file on local disk | Off-machine copies, restore drills, and stopping on a failed write or a damaged log |
| Bounded state | Everything in memory, about 1.1 GB per million alerts | Retention, archival to cold storage, paginated reads by default |

Each plan below has a goal, steps in build order, how it would be tested and a finish line. Efforts are rough estimates for one engineer.

### Authentication and tenancy

*Why not now:* the organisers' script calls the API without credentials and picks its own user ids, so any authentication would have failed the evals.

*Goal:* every request belongs to a tenant, and a tenant can reach only its own users' rules and alerts.

1. **Tenants and keys.** A tenant record holds its quotas; a key record holds tenant, role, creation time and a revoked flag. Only the SHA-256 of a key is stored, so a leaked data file leaks no usable key. Keys are issued and revoked through `/admin/keys`, which is guarded by a bootstrap admin key from the environment.
2. **Middleware.** One handler in `app/httpapi` reads `Authorization: Bearer <key>`, looks up the hash and puts tenant and role in the request context: 401 for a missing, unknown or revoked key, 403 for the wrong tenant. Only `/healthz` stays open.
3. **Scoped user ids.** Internally a user becomes `tenant/user`, so the same user id in two tenants is two users and no controller can forget the check. Existing data moves to a default tenant at the first start.
4. **Quotas.** The per-user rule cap in `app/rule/service.go` becomes per-tenant settings: rules, symbols per rule, stored alerts. The credit limiter in `app/market` gains a share per tenant, so one tenant's rule over 5,000 symbols cannot use up everyone's API credits.
5. **Rate limits.** A token bucket per key, in memory; over the limit is a 429 with `Retry-After`.
6. **Roles and audit.** Read-only, write and admin keys. `POST /eval/ticks` needs the admin role or a start-up flag. Every rule and key change is appended to an audit trail with the key that made it.
7. **Edges.** CORS becomes an allow-list per tenant; TLS ends at the proxy in front.

- *Tested by:* table tests for the middleware (no key, revoked key, wrong tenant, read-only key writing); a randomised test in which two tenants create, list and delete at once and neither ever sees the other's data; the public evals run with a key.
- *Done when:* no endpoint except `/healthz` answers without a key, and the cross-tenant test passes.
- *Effort:* about 4 days.

### Alert delivery

*Why not now:* the task defines an alert as a stored record read through `GET /alerts`, and the comparison with the reference is made there.

*Goal:* every alert reaches every destination its rule names at least once, a receiver can discard repeats, and a failure is visible instead of silent.

1. **Destinations.** A tenant registers destinations (`webhook`, later `email` and `push`) with a URL and a signing secret; a rule lists the destinations it notifies and an optional cooldown.
2. **Outbox in the alert's record.** For each alert and destination a delivery job (attempts, next attempt time, status, last error) is written in the same batch as the alert. The all-or-nothing guarantee across a crash then covers delivery too: there is never an alert without its job. This is why delivery belongs inside the engine and not in a service beside it.
3. **Worker.** `app/notify` keeps the due jobs in a heap ordered by next attempt time, rebuilt from the store at start. It runs off the tick path with bounded concurrency per destination, backs off from 1 second to 1 hour with jitter, and gives up after 24 hours, leaving the job in a dead-letter state.
4. **Webhook contract.** `POST` of the alert JSON with `X-Alert-Id`, `X-Timestamp` and `X-Signature` (HMAC-SHA256 of timestamp and body). Any 2xx is delivered; a 410 switches the destination off; ten seconds per attempt. The alert id is deterministic, so it is the key a receiver deduplicates on. Destinations that resolve to private addresses are refused.
5. **Visibility.** Each alert in `GET /alerts` shows its deliveries and their status; dead-lettered jobs can be listed and retried by hand.
6. **Protection.** The per-rule cooldown stops a flapping condition; a circuit breaker pauses a destination after repeated failures; a storm of alerts to one destination is sent as a digest.
7. **More channels.** Email and mobile push are further implementations of one `Channel` interface behind the same outbox and worker.

- *Tested by:* a fake receiver that fails several times, times out or answers 500; `kill -9` between the alert's commit and its delivery, repeated under load; the storm scenario of the load test with delivery switched on, to show the tick path is not slowed.
- *Done when:* in a `kill -9` loop against a flaky receiver, every alert id arrives at least once and none is missing.
- *Effort:* about a week for webhooks, about 3 days for each further channel.

### High availability

*Why not now:* the demo is one instance that is killed and restarted, and the engine is back in a fraction of a second. Redundancy would not have changed an eval result.

*Goal:* no acknowledged data is lost when a machine dies, writes resume within ten seconds, and no alert is missed for good because the engine was down.

1. **Gap backfill.** Each symbol's last tick time is already in its saved state. On start and on every feed reconnect the engine fetches the 1-minute candles since then from `/time_series` (the warm-up loader already makes this call, one credit per symbol, through the limiter) and replays their closes through the normal tick path. Alerts for the downtime carry a `backfilled` mark and the candle's time. A move that crossed and came back within one minute stays unseen.
2. **Stale-feed detection.** A connection that is up but silent on symbols that normally tick is treated as down: reconnect, then backfill.
3. **Log shipping.** Every committed batch is already one self-contained, checksummed record. The store serves records from a given offset; a second engine started with `--follow` applies them to its own memory exactly as replay at start does, and can serve reads.
4. **Durability choice.** The leader answers either after the follower has the record (nothing acknowledged can be lost) or after its own disk sync only (faster, at most a second of exposure). This is a setting.
5. **Lease and failover.** The data-directory lock becomes a lease with a short time-to-live in a coordination service. When it expires the follower takes it, subscribes to the feed, backfills the gap and accepts writes. The lease number is written into every record, so a deposed leader's late writes are rejected.
6. **Routing.** A load balancer sends writes to whichever engine reports itself leader on a readiness endpoint.
7. **Deploys without downtime.** A new version starts as a follower, catches up and is handed the lease.

- *Tested by:* the crash scenario of the load test extended to two engines (kill the leader under load, compare alert totals with the reference); a network split in which the old leader must be refused; a fake-market test with a hole in the feed for the backfill.
- *Done when:* killing the leader under the load test loses and repeats nothing, and writes resume within ten seconds.
- *Effort:* about 3 days for backfill and stale-feed detection, 2 to 3 weeks for standby and failover.

### Backups and corruption handling

*Why not now:* `kill -9` is the failure the task tests, and it is covered. Disk faults and damaged files need fault injection to test properly, which did not fit the day. The first three steps close cases listed under known limits.

*Goal:* acknowledged data is never lost silently, the loss of a disk or a machine is survivable, and restore is something that is practised.

1. **Fail-stop on a failed write.** A commit error travels back to the waiting request, which gets a 500 instead of a 200. The store then refuses further writes and the health check fails, so the supervisor restarts the engine from what is durable. A partly written record is cut back to the last good offset.
2. **Remove the known trigger.** A price above a sane bound is a 400 at `/eval/ticks`, and an indicator value that is not finite counts as missing. Today a price near 1e308 can make an alert impossible to encode.
3. **Strict replay.** A torn record at the very end is cut off, with the number of bytes logged. A bad record with valid records after it stops the start, with the offset and the count of records at risk. An explicit `--repair` first moves the file aside and then keeps every record whose checksum holds.
4. **Segmented log.** The single file becomes fixed-size segments. Sealed segments never change, so they can be uploaded once and compacted one at a time.
5. **Backups.** A daily snapshot (compaction already writes a complete copy of the state) plus sealed segments as they close go to object storage, encrypted, with checksums and a manifest, kept for 30 days. Together they give restore to a point in time.
6. **Tools.** `alertengine restore --from <bucket> [--at <time>]` rebuilds a data directory; `alertengine verify` checks every checksum of a log offline.
7. **Restore drill.** A weekly job restores the latest backup into a scratch engine, compares counts of rules and alerts, and runs the evals against it.
8. **Disk-space guard.** Below a free-space threshold the engine refuses new rules and keeps storing alerts, and says so in `/status`.

- *Tested by:* a file wrapper in the storage tests that fails the Nth write, writes short or fails the sync; the corruption cases from the review (a flipped byte, truncation at any offset, appended garbage, an empty file) as tests with the expected outcome each; a backup and restore round trip.
- *Done when:* every corruption case is either recovered completely or refused loudly, and the restore drill passes.
- *Effort:* about 3 days for steps 1 to 3, about a week and a half for the rest.

### Bounded state

*Why not now:* holding everything in memory is what makes reads and ticks fast, and the evals stay far below the size where it hurts. The per-user alert cap makes the bound explicit for now.

*Goal:* memory depends on the number of rules and symbols, not on how many alerts were ever stored, and every read is bounded.

1. **Pagination.** `GET /alerts` takes `limit` and `cursor` and returns `next_cursor`, with a default page of 1,000. The total order that already exists (detection time, tick time, id) is the cursor, so pages are stable across restarts. `since` keeps working.
2. **Retention.** Per tenant, by age (90 days by default) as well as by count. The trimming code is already there; it gains the time rule and runs in the background in batches, off the tick path.
3. **Hot and cold alerts.** Rules, trigger bits and symbol state are small and stay in memory, because the tick path needs them. For alerts, memory keeps only an index of each user's recent ones (times, id, position in the log); the body is read from the log segment at that position and the operating system's page cache does the caching. That takes an alert from about 450 bytes of memory to a few dozen.
4. **Duplicates stay impossible.** What prevents a repeat is the trigger bit, which stays in memory, not the list of alerts. Alerts can therefore leave memory without weakening "one firing, one alert".
5. **Archive.** Segments older than the retention period are written per tenant and day to compressed files in object storage, or loaded into an analytical database; old alerts are then served by an export job instead of the live API.
6. **Memory budget.** A configured budget, compared with the heap the engine already reports in `/status`: at 80% the hot index shrinks, at 90% new rules are refused. That replaces an out-of-memory kill with back-pressure.

- *Tested by:* the storm scenario of the load test with a ceiling on memory; a property test that the pages of a listing, joined, equal the full list, also across a restart; retention under a fake clock.
- *Done when:* ten million stored alerts fit in under 1 GB of memory and every listing is paged.
- *Effort:* about 2 days for steps 1 and 2, about 2 weeks for the rest.

### Order of work

| Phase | What | Why this order | Rough effort |
|-------|------|----------------|--------------|
| 1. Safe to expose | Authentication, quotas and rate limits; fail-stop writes and strict replay; pagination and retention | Nothing else is safe on a public address without them, and the two silent-failure cases are small to close | 1.5 weeks |
| 2. A product | Webhook delivery through the outbox; gap backfill and stale-feed detection | Alerts that are pushed, and none missed for good after a restart | 2 weeks |
| 3. Survive a lost machine | Segmented log, backups, restore tools and drill; hot and cold alerts | Needs the segments; removes the memory ceiling | 3 weeks |
| 4. No downtime | Standby by log shipping, lease and failover, deploys without downtime; email and push; archive | Reuses the segments and shipping of phase 3 | 3 to 4 weeks |

Each phase leaves a system that can run on its own, and each step is checked the way the engine was: an independent reference, a randomised test and a `kill -9` loop.

## Extending

| To add | Change |
|--------|--------|
| an operator | one entry in the registry in `app/condition/operator.go` |
| an operand | a type and a parser in `app/condition/operand.go`, registered in `operandParsers`; the service that can supply its value resolves it |
| a stream indicator | a `Definition` in `app/indicator/definitions.go` |
| a data source | a method on `app/market.Client`; limiter, cache and retries come with it |

## Layout

```
main.go                 cmd.Execute(), nothing else
cmd/                    cobra commands: serve, fake-market, loadtest
app/condition/          rule language: parsing, operators, operands, binding
app/indicator/          incremental indicators
app/rule/               controller, service, repository
app/alert/              controller, service, repository
app/stream/             controller (/eval/ticks), service (shards), worker (feed, warm-up)
app/daily/              controller (backtest), service, worker (scheduler, news)
app/market/             Twelve Data REST client, limiter, cache, WebSocket feed
app/storage/            log-structured store
app/httpapi/            router, middleware, OpenAPI, UI
internal/fakemarket/    stand-in Twelve Data for tests and evals
internal/loadtest/      stress scenarios and the reference they are checked against
evals/                  the organisers' public evals, and a self-check for levels 4 and 5
docs/                   design decisions, architecture (diagram and explanation), load test report and raw results
```

## Assumptions

- The live feed stamps ticks with the start of their minute. `triggered_at` is the tick's own timestamp, as the task asks, so on the live feed it can be up to a minute before `detected_at`. `/status` reports the engine's own tick-to-alert latency.
- A daily candle is closed at the next UTC midnight for crypto and forex and at 18:00 exchange time for exchanges. The candle of a day still in progress is never used.
- A backtest starts with the state the rule would have had on the day before the window.
- In a backtest a `field` has today's value on every day, as the task says.
- Alerts are kept per user up to 1,000,000 (`--alerts-per-user`); the oldest are dropped beyond that. The cap bounds memory: stored alerts are held in memory, about 1.1 GB per million.
