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

**On the live feed, `triggered_at` is the moment the event arrives.**
A WebSocket event's timestamp is the minute the price belongs to, not the moment of the price. The engine first reported that timestamp, which made `detected_at - triggered_at` anything from 0 to 60 seconds whatever the engine did. The organisers confirmed the reading: the moment of the price is its arrival, latency is measured from there, and an event with an older minute is a correction to a closed candle's close. So a feed tick carries two times: the minute, which orders ticks and picks the candle, and the arrival time, which the alert reports. A correction is not a new price: it fires nothing and does not become the previous price of a crossing. Closed candles are not rewritten, because re-seeding an indicator from the 256 candles kept would move its value more than the correction does. Eval ticks carry their own moment, as the task says.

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
| Backups and corruption handling | One log file on local disk | Off-machine copies, restore drills, and stopping on a failed write or a damaged log |
| Bounded state | Everything in memory, about 1.1 GB per million alerts | Retention, archival to cold storage, paginated reads by default |

Each plan below has a goal, steps in build order, how it would be tested and a finish line.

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

### Order of work

| Phase | What | Why this order |
|-------|------|----------------|
| 1. Safe to expose | Authentication, quotas and rate limits; fail-stop writes and strict replay; pagination and retention | Nothing else is safe on a public address without them, and the two silent-failure cases are small to close |
| 2. A product | Webhook delivery through the outbox; gap backfill and stale-feed detection | Alerts that are pushed, and none missed for good after a restart |
| 3. Survive a lost machine | Segmented log, backups, restore tools and drill; hot and cold alerts | Needs the segments; removes the memory ceiling |
| 4. No downtime | Standby by log shipping, lease and failover, deploys without downtime; email and push; archive | Reuses the segments and shipping of phase 3 |

Each phase leaves a system that can run on its own, and each step is checked the way the engine was: an independent reference, a randomised test and a `kill -9` loop.
