# Design decisions

What the engine is built like, and why. Each decision names the alternative that was not taken and what the choice costs. Numbers are from the [load test](LOADTEST.md) unless stated otherwise.

![Alert engine architecture](architecture.svg)

Ticks enter on the left, from the Twelve Data WebSocket or from `POST /eval/ticks`. A hash of the symbol picks a shard; the shard's one goroutine updates the symbol's candles and indicators, evaluates the rules bound to it and hands the resulting alerts, trigger bits and symbol state to the store as one record. Daily rules take the lower path: a scheduler wakes each symbol when its daily candle closes and asks the API client for what the rules on that symbol need. A longer walk through the same picture is in [architecture.html](architecture.html).

## Contents

1. [Shape of the system](#1-shape-of-the-system)
2. [Durability and restart](#2-durability-and-restart)
3. [The tick path](#3-the-tick-path)
4. [Rule semantics](#4-rule-semantics)
5. [Indicators](#5-indicators)
6. [Daily rules and API credits](#6-daily-rules-and-api-credits)
7. [API surface](#7-api-surface)
8. [UI](#8-ui)
9. [Code](#9-code)
10. [How it was verified](#10-how-it-was-verified)
11. [Known limits](#11-known-limits)
12. [Beyond the hackathon: what production needs](#12-beyond-the-hackathon-what-production-needs)

## 1. Shape of the system

**One binary, one data file, no external services.**
The demo kills the process with `kill -9` and expects it back. Every extra process (a database, a queue, a cache) is one more thing that can be down, slow to start or out of step with the engine after a crash. With everything in one process, "restart" means "start the binary": 0.12 s with 6,000 rules, 4.8 s with 1.46 million stored alerts.
*Cost:* one machine. There is no replication and no horizontal scaling; the measured ceiling (1.2 million ticks/s on a laptop) is far above what one Twelve Data connection delivers.

**All state in memory, the disk is a log of it.**
Reads never touch the disk and a tick never waits for a query. The disk is written sequentially and read once, at start.
*Cost:* memory grows with stored alerts, about 1.1 GB per million. Alerts are capped per user (`--alerts-per-user`, default 1,000,000) so the bound is explicit.

**Three dependencies: gin, cobra, gorilla/websocket.**
The judges ask for the standard library first. The store, the rate limiter, the cache, the indicators and the candle builder are small enough to own, and owning them is what made the guarantees below possible to state and test.

## 2. Durability and restart

**An own append-only log instead of an embedded database.**
The requirement is narrow: write a batch of puts and deletes atomically, read everything back at start. A log of CRC-32C checksummed batches does exactly that in about 450 lines (`app/storage`). A batch is one record, so after a crash it is either entirely there or entirely absent; a torn tail is detected by its checksum and cut off, because it was never acknowledged.
*Alternative:* SQLite or bbolt. Both would work; both add a dependency and a second model of the data, and neither makes the "one firing, one alert" argument simpler than "it is one record".
*Cost:* a damaged record in the middle of the log ends replay there (see [Known limits](#11-known-limits)).

**An alert and the fact that the rule fired are written together.**
For each rule and symbol the engine keeps one bit: is the condition true now. An alert is produced only when the bit goes from false to true. The alert, the bit and the symbol's state (last tick, open candles, indicator state) go into the same record. There is no moment at which an alert is on disk and the engine has forgotten that the rule already fired, and none at which the bit is set and the alert is missing.

**Alert ids are derived, not generated.**
An id is a hash of rule, symbol and cause (tick sequence and time, the candle's date, the news item's id). If the same event were ever evaluated twice, the second write would be the same key. This is the third layer after the edge bit and the atomic record; it has never been needed in a test, which is the point.

**A request is answered after the disk sync, and many requests share one sync.**
`POST /eval/ticks` returns 200 only when its alerts are durable, as the task asks; rule creation likewise. On macOS a real sync (`F_FULLFSYNC`) takes about 4 ms, so one sync per request would cap the engine at 250 requests/s. Writers append under a short lock and then wait for a sync that covers their record; whoever syncs, syncs for everyone waiting (group commit).

**No lock is held across a disk sync.**
The first load test showed the engine spending its time waiting, not computing: the rule service, the alert repository and the tick endpoint each held their lock while syncing, so everything queued behind a 4 ms disk operation. Moving the sync outside every lock changed the picture:

| | Before | After |
|---|---|---|
| Rule creation, 64 connections | 273 rules/s | 6,655 rules/s |
| Batch ticks over 20,000 rules | 138,000 ticks/s | 1.19 M ticks/s |
| One tick per request | 252 requests/s | 4,063 requests/s |
| Reads during writes, p99 | 26 ms | 7.4 ms |

**Live symbols save their state every two seconds, and always with a trigger change.**
Writing the full indicator state of every symbol on every live tick would make the log grow for no benefit. So a live symbol's state alone is written at most every two seconds. But a batch that fired or re-armed a rule always carries the price it was decided on: otherwise a crossing that fired and ended just before a kill would be seen again from an older saved price. (An adversarial review found exactly that case before this rule was added.) `EVAL:` symbols are saved in every batch, since their ticks cannot be replayed.

**One process owns a data directory.**
Opening the store truncates a torn tail and may rewrite the log. A second engine pointed at the same directory, even one that then fails because its port is taken, would do that under the first one's feet. The store therefore takes a file lock before reading; the kernel releases it when the process ends, however it ends, so `kill -9` never leaves a stale lock.

## 3. The tick path

**One goroutine per shard owns its symbols; nothing on the path is locked.**
A symbol's ticks must be applied in order, and its candles, indicators and trigger bits change on every tick. Giving each symbol to exactly one goroutine (`hash(symbol) % shards`) gives order for free and removes locks from the hot path; different symbols run in parallel on different shards.
*Alternative:* a worker pool with a lock per symbol. Same parallelism, but order then depends on lock acquisition, and every structure needs its own locking story.

**Eval ticks and WebSocket ticks take the same path.**
The task says a separate code path "defeats the purpose". Both sources produce the same tick value and call the same shard function. The differences are at the edges only: `EVAL:` symbols never subscribe to the feed, are not warmed up from `/time_series`, take their time from the ticks, and the eval request waits for the commit.

**`POST /eval/ticks` takes `EVAL:` symbols only.**
The endpoint is public by the task's rules. If it accepted any symbol, one request could fire false alerts on real rules, and a tick stamped in the future would make the engine drop every later real tick for that symbol as out of order. Any other symbol is a 400 with the reason.

**A batch is checked before it is applied.**
Order is validated for the whole request against the last tick fed per symbol; one out-of-order tick rejects the request and nothing is applied, including ticks for other symbols.

**Price rules are indexed by their level.**
A rule that is just the price against a constant can only change when a tick moves the price onto or across its level. Per symbol these rules are kept sorted by level, and a tick from `a` to `b` evaluates only the levels between them, plus rules that are new or just fired. The index only selects; each selected rule is evaluated by the same code as any other. A randomised test drives the engine and a model that evaluates every rule on every tick through the same history of rules created and deleted, ticks and restarts, and requires identical alerts.

| Rules on one symbol | Walk every rule | Indexed |
|---|---|---|
| 20,000 | 1,186 ticks/s | 6,676 ticks/s |
| 60,000 | 366 ticks/s | 1,983 ticks/s |

## 4. Rule semantics

**Edge-triggered.** A rule fires when its condition becomes true and not again until it has been false. A new rule whose condition is already true fires on its first evaluation.

**A crossing uses the symbol's previous tick or candle.**
The task defines a crossing as "on the previous tick or candle `left ≤ right`, on this one `left > right`". The previous tick is the symbol's, whether or not the rule existed when it arrived: tick 9, create "crosses above 10", tick 11 fires. An earlier version ignored ticks from before the rule existed; three reviewers showed that this missed an alert when a symbol was warmed up before the rule was created, and that a restart in between changed the answer. With no previous value at all, a crossing is false. A crossing that happened before the rule existed is not reported.

**A rule is a stream rule or a daily rule; mixing is a 400.**
A stream rule is driven by ticks, a daily rule by the close of a daily candle. A condition that compares a 5-minute RSI with a daily SMA has two clocks, and any answer to "when is it evaluated, with which value" would be a guess the user cannot see. The task leaves this to the participant and says a silently wrong result costs points, so the engine refuses with a reason and suggests two rules.

**A missing value is false.** An indicator that is still warming up or a fundamental field that is absent makes its comparison false. It never makes a rule fire.

**Errors are found when the rule is created.** Unknown operators, operands, indicators, outputs, intervals, out-of-range parameters and malformed JSON are a 400 that names the JSON path and what to write instead. This includes period parameters of daily indicators, which the API would otherwise refuse later, leaving a rule that never fires.

## 5. Indicators

**On the stream: computed in the engine, incrementally.**
A tick rule must be evaluated on every closed candle of every symbol; asking the API each time is neither fast enough nor affordable. Six indicators (`sma`, `ema`, `rsi`, `roc`, `macd`, `bbands`) are implemented so that each closed candle is one push in constant time.

**Warm-up of 1,500 candles for live symbols.**
EMA-based indicators depend on where their history starts. Loading 1,500 candles from `/time_series` before the first evaluation brings every indicator within 0.0004% of the API's own value on the same candles (the task allows 0.5%). A rule is not evaluated until the warm-up has arrived, so it never fires on half-warm values.

**On daily data: computed by the API.**
A daily rule is evaluated once per symbol and day, so one API call per distinct indicator is cheap, the value is the API's own by definition, and all 102 of the API's indicators are available rather than six.

**The default line is the first line of the API response.**
The task says so for `macd` and `bbands` (`macd`, `upper_band`). To make it hold for every multi-line indicator, the line names and their order were read from the API itself for all 102 indicators; an unknown `output` is a 400 that lists the valid ones.

## 6. Daily rules and API credits

**Cost follows distinct data, not rules or users.**
All calls go through one client (`app/market`) with a cache and single-flight: identical requests share one upstream call. Thirty users with rules on the same 40 symbols cost the same as one user. A full evaluation of 1,800 rule-symbol pairs over 150 symbols on the real API cost 286 credits.

**The limiter counts in the API's own window.**
The API limits per wall-clock minute, so the limiter does too, set a little under the plan's limit. A fifth of the budget is reserved for interactive requests, so a background refresh cannot make a user's backtest wait.

**A 429 ends the minute; it is not a failure.**
The minute is marked as used up and the call waits for the next one. Nothing is retried in a tight loop, nothing is dropped, and an error is never cached as an answer (an early version cached a 5xx; a reviewer later confirmed on an injected outage that a 500 is retried the next minute).

**A symbol sleeps until its next daily close.**
After a candle is judged, the symbol is scheduled for the next close of its exchange (UTC midnight for crypto and forex). The candle of a day still in progress is never used. A quiet day costs nothing.

## 7. API surface

**Alerts are served as the bytes that were stored.**
An alert is encoded once, when it is committed. Listing alerts concatenates those bytes; nothing is decoded and re-encoded per request. This removed a second in-memory copy of every alert and is why a read during heavy writes stays under 8 ms at p99.

**Alert order is total and survives a restart.**
Alerts are listed by detection time, then tick time, then id. Detection time is stored at millisecond precision, so without the tie-breakers alerts detected in the same millisecond could be listed in a different order after a restart.

**`/status` reports what the engine is doing.** Feed connection and rejected symbols, credits used this minute, 429s, queue depth, tick-to-alert latency percentiles, memory and the process id.

**`/openapi.json` describes the API for people and agents.** It lists every registered route with its request and response shapes.

## 8. UI

**One HTML file embedded in the binary; no framework, no build step.**
The UI is level 9 of nine and must not be able to break the other eight. A single file served by the engine has nothing to install, nothing to build and nothing that can be out of date with the API.

**Everything the server returns is inserted as text.**
The page builds DOM nodes and never assigns HTML strings, so a rule name or symbol cannot inject markup or script.

**The builder shows the rule three ways at once:** the controls, a sentence in plain words ("price crosses above 1.09") and the exact JSON that will be sent, with a button that copies it as a `curl` command. Templates fill the builder with a working rule. A rule card can replay itself on past daily candles (backtest) and be cloned back into the builder.

**Polling, with an overlap.**
Alerts are polled every 1.5 s with `since`. An alert is stamped when it is detected and listed once it is stored, so each poll looks back 15 s and skips what it has already shown; an alert cannot slip between two polls. Answers that arrive after the trader was switched are discarded.

**It says when a rule cannot work.** A stream rule on a symbol the live feed does not carry (stocks on some plans) is marked on its card, with the suggestion to use a daily rule.

## 9. Code

The layout follows the judges' guide: `app/<domain>/{controller,service,repository,worker}`, `main.go` with no logic, cobra commands in `cmd/`, `gin.New()` with explicit middleware, `log/slog`, tests with the standard `testing` package only.

**Extension points are registries.** An operator is one entry in `app/condition/operator.go`; an operand is a type and a parser; a stream indicator is a `Definition`; a data source is a method on the market client and inherits the limiter, the cache and retries.

**Engines learn about rules as observers.** The rule service persists a rule, then tells the stream and daily engines in order. Neither engine knows about the HTTP layer or the other engine.

## 10. How it was verified

- **The organisers' public evals**, against both the real API and a built-in fake market: 25/25, and 15/15 after `kill -9`.
- **Independent references.** The load test and the level 4/5 self-check each carry their own model of the rules and compare every alert. Reviewers wrote two more references from the task text alone; across about 2.3 million stream alerts and every daily date recomputed from the API, there were no missing, extra or duplicate alerts.
- **Randomised differential tests** in the unit tests: the level index against a walk-everything model; restarts at random points against a run without restarts.
- **Load and stress** ([LOADTEST.md](LOADTEST.md)): ten scenarios, including five `kill -9` during ingestion, with the alert totals checked against the reference.
- **Adversarial review.** Five reviewers attacked the engine in parallel (API contract, stream and indicators, the real API, a code review against the judges' guide, hostile input and operations). Six faults were confirmed and fixed, each with a test: a live crossing repeated after `kill -9`; live symbols accepted on the public tick endpoint; crossings on a new rule's first tick; a second engine on the same data directory; bad daily indicator parameters accepted; the alert cap.
- **Tooling:** `go test -race ./...`, `gofmt`, `go vet` and `golangci-lint` with the default configuration are clean.

## 11. Known limits

These were found in review and deliberately left, in order of how likely they are to be met.

- **Price-only rules on stocks do not alert live** when the WebSocket plan does not carry the symbol. A rule that is only `price > X` is a stream rule; the feed's refusal is shown in `/status` and on the rule's card in the UI. A daily rule on the same symbol works.
- **A live symbol resumes from state up to two seconds old** after `kill -9`, unless a rule fired or re-armed in between. Ticks that arrive while the engine is down are not replayed in any case.
- **Long-period indicators created late on an `EVAL:` symbol.** The engine keeps 256 closed candles per series. An indicator first used after more history than that is seeded from the last 256 candles: `rsi(100)` after 1,200 candles was 1.9% off. Default periods are exact, and live symbols are unaffected because they are warmed from `/time_series`.
- **Memory grows with stored alerts**, about 1.1 GB per million, and `GET /alerts` has no default page size (`limit` is supported).
- **A failed disk write is logged but still answered with 200.** It needs a disk fault or a non-finite value (a price near 1e308 fed to an indicator) to occur.
- **Damage in the middle of the log** (not caused by `kill -9`) ends replay at that record; what follows is dropped without a warning.
- **SIGTERM with tick requests in flight** waits out a ten-second shutdown timeout. No acknowledged data is lost.
- **A tick batch interrupted by `kill -9`** can be applied for some symbols and not others. Nothing acknowledged is lost or repeated; resending the same batch is refused as out of order for the symbols that were applied.
- **`triggered_at` has millisecond precision.**

## 12. Beyond the hackathon: what production needs

The hackathon scores the engine: correct alerts, no duplicates, restart, scale. All the time went there. The systems below surround an engine in real operation. They were thought through and deliberately not built at this stage; each has a plan that builds on what is already in the code.

| Area | Today | What production needs |
|------|-------|-----------------------|
| Authentication and tenancy | The user id is a URL segment anyone can type; CORS is open | API keys, roles, per-tenant quotas, request rate limits |
| Alert delivery | Alerts are stored and polled | Push by webhook, email and mobile, with retries, a dead-letter queue and delivery receipts |
| High availability | One process, one disk, one WebSocket connection | A standby with failover, and backfill of the ticks missed while down |
| Backups and corruption handling | One log file on local disk | Off-machine copies, restore drills, and stopping on a failed write or a damaged log instead of carrying on |
| Bounded state | Everything in memory, about 1.1 GB per million alerts | Retention, archival to cold storage, paginated reads by default |

### Authentication and tenancy

*Why not now:* the organisers' script calls the API without credentials and picks its own user ids, so any authentication would have failed the evals.

1. **API keys.** A middleware in `app/httpapi` (the router already lists its middleware explicitly) resolves `Authorization: Bearer <key>` to a tenant. Keys are stored hashed in the store under their own prefix, next to rules and alerts; a `keys` cobra command issues and revokes them.
2. **Tenancy.** The user id in the path must belong to the key's tenant, checked in one place before any controller runs. CORS becomes an allow-list.
3. **Quotas and rate limits.** The per-user rule cap in `app/rule/service.go` becomes per-tenant settings (rules, symbols per rule, stored alerts), plus a token bucket per key for requests.
4. **Roles and audit.** Read-only and admin keys; `POST /eval/ticks` moves behind an admin role or a start-up flag; every rule change is appended to an audit trail with the key that made it.

### Alert delivery

*Why not now:* the task defines an alert as a stored record read through `GET /alerts`, and the comparison with the reference is made there.

1. **Outbox in the same record.** A delivery job is written in the same batch as the alert it belongs to, so the guarantee that already holds for alerts (all or nothing across a crash) extends to "every alert has a delivery pending or done". This is the reason to build delivery inside the engine and not beside it.
2. **A delivery worker** (`app/notify`, with the usual controller, service, repository and worker) drains the outbox with exponential backoff. The alert id is deterministic, so it serves as the idempotency key a receiver can deduplicate on.
3. **Webhooks first:** signed with an HMAC, a timeout per attempt, a dead-letter state after the last retry, and the delivery status visible on the alert. Email and mobile push follow as further channels behind the same interface.
4. **Per-rule cooldown,** so a flapping condition cannot flood a receiver.

### High availability

*Why not now:* the demo is one instance that is killed and restarted, and the engine restarts in a fraction of a second. Redundancy would not have changed a single eval result.

1. **Backfill the gap first; it is the cheapest gain.** Each symbol's last tick time is already in its saved state. On start and on every feed reconnect, fetch the 1-minute candles since then from `/time_series` (the warm-up loader already makes this call) and replay them through the normal tick path. Alerts for the downtime then appear late, at candle resolution, instead of never.
2. **Warm standby by shipping the log.** Every committed batch is already one self-contained, checksummed record. A follower receives the records as they are synced and applies them to its own memory, which is exactly what replay at start does.
3. **Failover with a lease.** The data-directory lock becomes a lease in a small coordination service. The follower takes the lease, subscribes to the feed and backfills the gap from step 1. The same hand-over gives deploys without downtime.
4. **A second feed connection** on the standby, subscribed but not evaluating, so failover does not wait for a reconnect.

### Backups and corruption handling

*Why not now:* `kill -9` is the failure the task tests, and it is covered. Disk faults and damaged files need fault injection to test properly, which did not fit the day. The two behaviours below are listed under [Known limits](#11-known-limits).

1. **Fail-stop on a failed write.** A commit error is returned to the waiting request (500, not 200) and the store refuses further writes, so memory can never run ahead of the disk. The supervisor restarts the engine from what is durable.
2. **Refuse a damaged log.** Only a torn record at the very end is cut off. If valid records follow a bad one, the engine does not start: it reports the offset and the bytes at risk, and continues only with an explicit `--repair`, which first moves the file aside.
3. **Snapshots and log shipping.** Compaction already writes a complete, compact copy of the state. On a schedule that copy goes to object storage, and the log records since then are shipped after it, which gives restore to a point in time.
4. **A `restore` command and a regular restore drill.** A backup that has never been restored is not a backup.

### Bounded state

*Why not now:* holding everything in memory is what makes reads and ticks fast, and the evals stay far below the size where it hurts. The per-user cap makes the bound explicit for now.

1. **Pagination by default.** `GET /alerts` gets a default page size and a cursor. The total order that already exists (detection time, tick time, id) is the cursor, so paging is stable across restarts.
2. **Retention per tenant,** by age as well as by count. The trimming code is already there; it gains a time rule and a setting.
3. **Alerts leave memory.** Rules, trigger bits and symbol state are small and stay in memory, because the tick path needs them. Alerts are only ever appended and read: memory keeps an index of recent alerts pointing into the log, and older ones move to segment files and then to cold storage or an analytical database.
4. **A memory budget.** `/status` already reports the heap; a configured budget turns it into back-pressure (shorter retention first, then refusing new rules) instead of an out-of-memory kill.

### Order of work

1. Authentication, quotas and rate limits: nothing else is safe to expose without them.
2. Fail-stop writes and refusing a damaged log: small changes that close the two silent-failure cases.
3. Pagination and retention: small, and they remove the memory risk for most tenants.
4. Webhook delivery through the outbox.
5. Gap backfill on reconnect.
6. Snapshots to object storage, with the restore drill.
7. Warm standby and failover, which reuses the log shipping from step 6.
