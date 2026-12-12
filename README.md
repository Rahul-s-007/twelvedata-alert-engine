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

The hackathon scores the engine: correct alerts, no duplicates, restart, scale. All the work went there. The five systems below surround an engine in real operation. They were thought through and deliberately not built at this stage; each has a plan that starts from code already in this repository. The same section, with more detail, is in [docs/DESIGN.md](docs/DESIGN.md#12-beyond-the-hackathon-what-production-needs).

| Area | Today | What production needs |
|------|-------|-----------------------|
| Authentication and tenancy | The user id is a URL segment anyone can type; CORS is open | API keys, roles, per-tenant quotas, request rate limits |
| Alert delivery | Alerts are stored and polled | Push by webhook, email and mobile, with retries, a dead-letter queue and delivery receipts |
| High availability | One process, one disk, one WebSocket connection | A standby with failover, and backfill of the ticks missed while down |
| Backups and corruption handling | One log file on local disk | Off-machine copies, restore drills, and stopping on a failed write or a damaged log |
| Bounded state | Everything in memory, about 1.1 GB per million alerts | Retention, archival to cold storage, paginated reads by default |

### Authentication and tenancy

*Why not now:* the organisers' script calls the API without credentials and picks its own user ids, so any authentication would have failed the evals.

1. API keys: a middleware in `app/httpapi` resolves `Authorization: Bearer <key>` to a tenant; keys are stored hashed in the store, and a `keys` command issues and revokes them.
2. Tenancy: the user id in the path must belong to the key's tenant, checked in one place before any controller runs; CORS becomes an allow-list.
3. Quotas and rate limits: the per-user rule cap becomes per-tenant settings (rules, symbols per rule, stored alerts), plus a token bucket per key.
4. Roles and audit: read-only and admin keys, `POST /eval/ticks` behind an admin role or a start-up flag, and an audit trail of rule changes.

### Alert delivery

*Why not now:* the task defines an alert as a stored record read through `GET /alerts`, and the comparison with the reference is made there.

1. Outbox: a delivery job is written in the same record as its alert, so the all-or-nothing guarantee across a crash extends to "every alert has a delivery pending or done".
2. A delivery worker (`app/notify`) drains the outbox with exponential backoff; the deterministic alert id is the idempotency key for receivers.
3. Webhooks first: signed with an HMAC, a timeout per attempt, a dead-letter state after the last retry, delivery status on the alert. Email and mobile push follow behind the same interface.
4. A per-rule cooldown, so a flapping condition cannot flood a receiver.

### High availability

*Why not now:* the demo is one instance that is killed and restarted, and the engine is back in a fraction of a second. Redundancy would not have changed an eval result.

1. Backfill the gap first: each symbol's last tick time is already saved, so on start and on every reconnect the 1-minute candles since then are fetched from `/time_series` and replayed through the normal tick path. Alerts for the downtime appear late instead of never.
2. Warm standby by shipping the log: every committed batch is already one self-contained, checksummed record, and a follower applies them exactly as replay at start does.
3. Failover with a lease: the data-directory lock becomes a lease in a coordination service; the follower takes it, subscribes to the feed and backfills. The same hand-over gives deploys without downtime.
4. A second feed connection on the standby, so failover does not wait for a reconnect.

### Backups and corruption handling

*Why not now:* `kill -9` is the failure the task tests, and it is covered. Disk faults and damaged files need fault injection to test properly, which did not fit the day.

1. Fail-stop on a failed write: the request gets a 500 instead of a 200 and the store refuses further writes, so memory can never run ahead of the disk.
2. Refuse a damaged log: only a torn record at the very end is cut off; if valid records follow a bad one the engine does not start without an explicit `--repair`, which first moves the file aside.
3. Snapshots and log shipping: compaction already writes a complete copy of the state; that copy and the records after it go to object storage, which gives restore to a point in time.
4. A `restore` command and a regular restore drill.

### Bounded state

*Why not now:* holding everything in memory is what makes reads and ticks fast, and the evals stay far below the size where it hurts. The per-user alert cap makes the bound explicit for now.

1. Pagination by default: `GET /alerts` gets a default page size and a cursor; the total order that already exists (detection time, tick time, id) is the cursor.
2. Retention per tenant, by age as well as by count; the trimming code is already there.
3. Alerts leave memory: rules, trigger bits and symbol state stay, because the tick path needs them; alerts are only appended and read, so memory keeps an index of recent ones and older ones move to segment files and cold storage.
4. A memory budget that turns into back-pressure (shorter retention first, then refusing new rules) instead of an out-of-memory kill.

### Order of work

1. Authentication, quotas and rate limits: nothing else is safe to expose without them.
2. Fail-stop writes and refusing a damaged log: small changes that close the two silent-failure cases.
3. Pagination and retention.
4. Webhook delivery through the outbox.
5. Gap backfill on reconnect.
6. Snapshots to object storage, with the restore drill.
7. Warm standby and failover, which reuses the log shipping from step 6.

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
