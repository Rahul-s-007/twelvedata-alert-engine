# Load and stress test

`alertengine loadtest` drives a running engine through ten scenarios built to find where it bends, and checks that the alerts that come out are exactly the ones an independent reference expects. Throughput without correctness is not a result, so every tick scenario ends with a comparison.

This report covers one full run before any tuning, the bottlenecks that run exposed, the fixes, and the same run after all of them. Raw results: [before.json](loadtest/before.json), [after.json](loadtest/after.json).

## How to run it

The test creates tens of thousands of rules and, in the crash scenario, kills the engine. Point it at a throwaway instance, never at the one the organisers use.

```bash
./alertengine fake-market --addr 127.0.0.1:9090 --tick-every 20ms
```

```bash
TWELVEDATA_API_KEY=fake TWELVEDATA_REST_URL=http://127.0.0.1:9090 TWELVEDATA_WS_URL=ws://127.0.0.1:9090/v1/quotes/price ./run.sh --addr 127.0.0.1:8787 --data /tmp/loadtest-data --debug-addr 127.0.0.1:6060
```

```bash
./alertengine loadtest --url http://127.0.0.1:8787 --out results.json
```

`--scale 0.05` is a 20-second smoke run, `--only ingest,crash` picks scenarios, and `--debug-addr` exposes pprof for profiles (`go tool pprof http://127.0.0.1:6060/debug/pprof/profile?seconds=30`). `run.sh` restarts the engine after each kill; without a supervisor the crash scenario fails by design.

## Setup

Apple M1 Pro (10 cores), 16 GB, macOS 15.7, Go 1.26.5. Engine with defaults: 10 shards, **fsync on** (on macOS that is `F_FULLFSYNC`, about 4 ms per sync, slower than `fdatasync` on a Linux SSD). Engine, fake market and load generator share the machine, so the generator takes some of the CPU.

## Scenarios

| Scenario | What it does | What it is looking for |
|---|---|---|
| `rules` | 1,000 users create 20,000 rules over 64 connections | write path of the API, one durable write per request |
| `ingest` | 2,000,000 ticks in batches of 5,000 from 8 senders, over those 20,000 rules | raw tick throughput |
| `single` | 20,000 requests of one tick each over 64 connections | the cost of one commit per request |
| `hot` | 20,000 rules on a single symbol, 5,000 ticks | per-symbol fan-out |
| `storm` | 100 symbols with 100 rules each; every second tick fires all 100 | alert write path: a million alerts |
| `indicators` | 200 symbols, 40 distinct indicators each (8,000 bindings), 400,000 ticks spanning 100 minutes of candles | candle building and indicator updates |
| `readers` | 32 connections list alerts and rules while 480,000 ticks are ingested | readers against writers |
| `symbols` | 200,000 symbols seen once | per-symbol memory and store cost |
| `crash` | `kill -9` five times at random moments during ingestion; cut-off requests are sent again | nothing lost, nothing repeated |
| `live` | 1,000 symbols subscribed on the WebSocket feed at 50 ticks/s each | the live path, queues, tick-to-alert latency |

The reference is in [workload.go](../internal/loadtest/workload.go): for every rule it keeps the level, the operator and whether the condition held on the last tick, and counts a firing on each false-to-true change. It shares no code with the engine.

## Results

Same machine, same scenarios, fresh data directory each time.

| Scenario | Before | After | Change |
|---|---|---|---|
| `rules` | 273 rules/s, p50 233 ms | 6,779 rules/s, p50 8.6 ms | 25x |
| `ingest` | 137,665 ticks/s | 1,199,384 ticks/s | 8.7x |
| `single` | 252 requests/s, p50 245 ms | 4,077 requests/s, p50 14.6 ms | 16x |
| `hot` (20,000 rules on one symbol) | 1,186 ticks/s | 6,676 ticks/s | 5.6x |
| `hot` at `--scale 3` (60,000 rules on one symbol) | 366 ticks/s | 1,983 ticks/s | 5.4x |
| `storm` | 206,000 alerts/s | 609,000 alerts/s | 3x |
| `indicators` | 124,460 ticks/s | 1,035,769 ticks/s | 8.3x |
| `readers` | 52,910 ticks/s; reads p99 26 ms, max 158 ms | 549,336 ticks/s; reads p99 7.6 ms, max 24 ms | 10x |
| `symbols` | 145,626 symbols/s | 600,345 symbols/s | 4.1x |
| `crash` | 5 kills, all alerts exact | 5 kills, all alerts exact | |
| `live` | 50,000 ticks/s; tick-to-alert p50 44 ms, p99 82 ms | 50,000 ticks/s; p50 5.0 ms, p99 20 ms | 9x lower latency |
| Peak memory (RSS) over the run | 2,436 MB | 1,612 MB | -34% |
| Restart with 1.46 M alerts (675 MB log) | 9.6 s | 4.8 s | 2x |

The 60,000-rule `hot` figure for "before" was measured after the lock fixes and before the level index (fix 7 below), which is the change that moved it.

Correctness, every run: **15 of 15 checks pass**. Every alert total matches the reference exactly (155,857 in `ingest`, 207,672 in `hot`, 1,002,500 in `storm`), sampled users have exactly their expected alerts with distinct ids, no read failed under write load, and after five `kill -9` during ingestion all 20 users of the crash scenario have exactly the alerts the reference expects.

After the fixes the organisers' public evals (25/25, restart 15/15), the level 4/5 self-check, `go test -race ./...` and `golangci-lint` were run again: all pass.

The `live` scenario was feed-limited at 50,000 ticks/s. With the fake feed at its fastest the engine took 168,500 live ticks/s with at most 2,546 events queued and none dropped; the socket reader is the limit there, not the shards.

## Bottlenecks found and fixed

The first profile was the finding: over 60 seconds of "full load" the engine used 10.9 s of CPU on 10 cores. It was not working, it was waiting. Three ceilings sat near 250 operations per second, which is one disk sync each. The store already had group commit (writers that arrive during a sync share the next one), but three locks above it were held across the sync, so writers never arrived together.

1. **`/eval/ticks` held a service-wide lock for the whole request**, including the wait for the disk. It existed so that checking a batch for order and applying it could not interleave with another request. Now the lock covers only the check and the queueing ([service.go](../app/stream/service.go), `queue`); shard queues are first in, first out, so order is still settled under the lock, and the wait for the commit happens outside it.
2. **The order check itself waited for the shards**, which are blocked while they sync. The service now keeps its own record of the last tick fed per symbol, restored from symbol state at start, so the check is a map lookup. Requests that queue up behind a syncing shard are then applied and committed as one batch.
3. **The alert repository held its lock while the batch went to disk** ([repository.go](../app/alert/repository.go), `Commit`). Ten shards committed one at a time and readers of `GET /alerts` waited behind every sync. It now reserves the alert ids, writes with no lock held, and indexes the alerts afterwards. An alert is still visible only once it is durable.
4. **Rule creation held the rule service's lock across the write** ([service.go](../app/rule/service.go)). The write now happens first; making the rule visible and telling the engines is one short step under the lock, which keeps a delete from overtaking the create it follows.

Memory was the second finding. A heap profile after the alert storm showed every alert in memory twice: once as the store's bytes and once decoded, with a `map[string]any` for its values (about 800 MB of the 1.4 GB heap).

5. **Alerts are kept once.** The repository's index holds the detection time and a reference to the store's own JSON; `GET /alerts` serves those bytes without decoding or re-encoding. The index went from about 800 MB to 78 MB for 1.46 M alerts, and restart no longer decodes every alert in full (the two fields it needs are read on all CPUs).
6. **Per-symbol maps are made on first use.** Every `EVAL:` symbol allocated three indicator maps it usually never fills; 200,000 symbols cost 141 MB for nothing.

With the waiting gone, the next run showed the one scenario where throughput fell as load grew: many rules on one symbol. A tick walked every binding on its symbol, about 35 ns each, so 20,000 rules cost 0.7 ms per tick and 60,000 rules brought the symbol down to 366 ticks/s.

7. **Price rules are indexed by level** ([levels.go](../app/stream/levels.go)). A rule that is just the price against a constant can only change state on a tick that moves the price onto or across its level. Those rules are kept sorted by level per symbol, and a tick that takes the price from `a` to `b` evaluates only the levels between them, found with one binary search, plus rules that are due a look regardless (just bound, restored after a restart, or a crossing that fired on the previous tick). The index only chooses which rules to evaluate; each is then evaluated by the same code as before. A randomised test drives the engine and a model that evaluates every rule on every tick through the same history of rules created and deleted, ticks and restarts, and requires identical alerts. Compound and indicator rules are still walked.

The hot symbol is now limited by writing its alerts (41 per tick in that scenario, 120 per tick at 60,000 rules), not by looking at rules.

8. **Alert order no longer depends on storage order.** The randomised test also showed that alerts detected within the same millisecond could be listed in a different order after a restart. Lists are now ordered by detection time, then tick time, then id, before and after a restart.

## What limits it now, and what to do next

In order of how soon a real deployment would meet them:

1. **Many compound or indicator rules on one symbol.** These are still walked on every tick, about 35 ns each. Indicator rules could be skipped on ticks that do not close a candle, since their indicator values do not change in between; rules that also read the price could not.
2. **Memory grows with stored alerts.** About 0.45 KB of live data per alert, all in memory; with the garbage collector's headroom, about 1.1 KB of RSS. A million alerts is roughly 1.1 GB. The cap is `--alerts-per-user` (1,000,000 by default; it was 100,000 during these runs). Fix: keep alert bodies on disk and only the index (48 bytes per alert) in memory, or lower the cap.
3. **Restart time grows with the store.** 0.12 s at demo size, 4.8 s at 1.46 M alerts, almost all of it reading the log back. Fix: the same as above (less to load), or a periodic snapshot.
4. **JSON and garbage collection in batch ingest.** At a million ticks per second the profile is request decoding (12%) and the collector (17%); rule evaluation is 2%. Fix: decode ticks with a streaming decoder into a reused buffer.
5. **One commit costs one disk sync.** The floor for a single-tick request is one to two syncs (p50 14.7 ms here, since requests share them). On Linux with a faster `fdatasync` it is lower; `--fsync=false` removes it at the cost of durability across power loss (it still survives `kill -9`).
6. **`GET /alerts` has no default page size.** A user with a million alerts gets them all unless `limit` is given. It is fast now, since nothing is re-encoded, but the response is large.

Not found: a wrong alert, a lost alert, a duplicate, a failed read, a data race (`go test -race`), or an error in the engine log under any scenario.
