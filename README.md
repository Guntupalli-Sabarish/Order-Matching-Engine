# Order Matching Engine

A single-server Java 21 **stock-exchange-style order matching engine**: it takes buy and sell orders over REST, matches them by **price, then arrival time**, and writes every command to a log so the exact same state can be rebuilt after a crash.

> **New here? Read in this order:** [What is this?](#what-is-this) → [Glossary](#glossary) → [Quick start](#quick-start) → [Try it](#try-it) → [How an order flows](#how-an-order-flows) → [Architecture](#architecture) → [API](#rest--websocket-api) → [Design rules](#design-rules) → [Durability and failure modes](#durability-and-failure-modes) → [Tests](#run-the-tests) → [Benchmarks](#benchmarks-profiling--optimization). The sections go from easy to detailed.

## What is this?

- A **buy order** says "I'll pay up to this price". A **sell order** says "I'll accept at least this price".
- When a buy price is at or above a sell price, they **match** and a trade happens. If several orders have the same price, the one that arrived first goes first (**price-time priority**).
- Each symbol (e.g. `AAPL`) has its own **order book**: the list of waiting buy and sell orders.
- Every incoming order is first **written to a log (WAL)**, then matched by **one thread**. After a crash, replaying the log rebuilds the same books.
- PostgreSQL and the WebSocket feed receive copies of the results **asynchronously**, so a slow database never slows matching.

## Problem Statement

Financial exchanges and trading venues must match concurrent buy and sell orders under strict **price-time priority (FIFO)** while guaranteeing deterministic execution, crash recoverability, and predictable tail latency. Traditional multi-threaded or database-backed order handling breaks down under load: lock contention across shared price levels stalls throughput, synchronous database or network I/O on the matching path inflates latency and couples availability to external systems, client retries risk double execution, and mid-write process crashes corrupt in-memory state.

This engine solves that problem on a single Java 21 server by isolating a **100% pure-Java, single-threaded deterministic matching core** behind bounded queues and an append-only binary **Write-Ahead Log (WAL)**:

- **Deterministic Sequencing & Recovery:** Every order or cancel command is assigned a monotonic sequence number and timestamp, framed with a `CRC32` checksum, and written to the WAL *before* reaching the matcher. The matcher reads no wall clock and uses no randomness, so replaying the WAL after a crash reconstructs the exact order books, trades, and idempotency state.
- **Zero I/O on the Hot Path:** The matching thread mutates in-memory books exclusively and never waits on disk reads, database transactions, or network sockets.
- **Decoupled Persistence & Market Data:** Outbound events fan out asynchronously to an in-memory read model (the matcher never blocks on it), an idempotent PostgreSQL 18 projector (which survives database outages and catches up from the WAL), and a WebSocket market data feed that evicts slow consumers without stalling healthy subscribers.

---

## Glossary

| Term | Plain meaning |
| --- | --- |
| **Order book** | The waiting buy orders (bids) and sell orders (asks) for one symbol. |
| **Limit / market order** | A limit order sets a price limit and can rest on the book. A market order takes the best available prices now; any unfilled remainder is cancelled. |
| **Price-time priority** | Better price goes first; at the same price, the earlier order goes first. |
| **Tick** | The smallest price unit. Prices are whole numbers of ticks, never decimals. |
| **WAL (write-ahead log)** | An append-only file where every command is saved before it is matched. Replaying it rebuilds the state. |
| **`fsync`** | An OS call that forces written data onto the disk. Without it, data may only be in memory and can be lost on power failure. |
| **Replay** | Re-reading the WAL at startup to rebuild the books. |
| **Idempotent retry** | Sending the same order again with the same `clientOrderId` returns the original result instead of creating a second order. |
| **Seqlock** | A reader/writer trick: the writer bumps a version number before and after an update, and readers retry if it changed, so they never see a half-applied update. |
| **Backpressure** | When the input queue is full, the API answers `503` instead of accepting more work. |
| **Projector** | The background worker that copies results into PostgreSQL. |

---

## Quick start
### Prerequisites

- Java 21 (`openjdk 21+`)
- Maven 3.9+
- Docker *(optional for trying the server — only needed for PostgreSQL 18 persistence and the Testcontainers integration tests)*

### Clone & Run the Server

```bash
git clone https://github.com/Guntupalli-Sabarish/Order-Matching-Engine.git
cd Order-Matching-Engine

# Optional: start PostgreSQL 18 if you want async DB projection
docker compose up -d

mvn spring-boot:run
```

> Note: Because HikariCP is configured with `initialization-fail-timeout: -1` and `PostgresProjector` initializes schema lazily on its background worker, the server boots and matches orders normally even if PostgreSQL is not running.

## Try it

```bash
# 1. Place a resting ask: SELL 40 AAPL @ 10005 ticks (orderId 1)
curl -s -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"clientOrderId":"ask-1","symbol":"AAPL","side":"SELL","type":"LIMIT","price":10005,"quantity":40}'

# 2. Place a second resting ask: SELL 30 AAPL @ 10006 ticks (orderId 2)
curl -s -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"clientOrderId":"ask-2","symbol":"AAPL","side":"SELL","type":"LIMIT","price":10006,"quantity":30}'

# 3. Place a crossing buy: BUY 100 AAPL @ 10006 ticks (orderId 3)
# Expected result: PARTIALLY_FILLED — 70 filled, 30 resting at 10006.
curl -s -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"clientOrderId":"buy-1","symbol":"AAPL","side":"BUY","type":"LIMIT","price":10006,"quantity":100}'

# Query order book snapshot
curl -s http://localhost:8080/books/AAPL

# Query order status by clientOrderId
curl -s http://localhost:8080/orders/buy-1

# Cancel the resting buy remainder by numeric orderId
curl -s -X DELETE http://localhost:8080/orders/3
```

> **Rerunning these examples:** State persists in `./data/engine.wal`, so running the same commands again returns the original results as duplicates (`duplicate: true`). For a fresh start, stop the server and delete `./data/engine.wal`. If you also started PostgreSQL, run `docker compose down -v` to clear its volume.

---

## How an order flows

1. **Client submits order** — `POST /orders` (`clientOrderId`, `symbol`, `side`, `type`, `price`, `quantity`).
2. **REST controller** — Validates input (`quantity > 0`, `price > 0` ticks for `LIMIT`, non-blank `symbol` and `clientOrderId`). Invalid payloads return `400 Bad Request`.
3. **Command gateway** — Allocates a `requestId`, registers a `CompletableFuture<EngineOutput>`, and performs a non-blocking `offer()` into the bounded inbound queue. If full, immediately returns `503 Service Unavailable`.
4. **Sequencer + WAL journal (single thread)** — Drains a batch (up to `max-batch-size`), stamps monotonic `seq` and `timestamp`, encodes binary frames `[length (4B) | seq (8B) | timestamp (8B) | type (1B) | payload | CRC32 (4B)]`, and flushes according to `FlushPolicy` **before** forwarding commands to the matcher.
5. **Matching thread (single thread)** — Checks the `clientOrderId` idempotency cache, matches across opposite price levels by **price, then time (FIFO)** at the passive resting order's price, rests unfilled `LIMIT` quantity, and cancels unfilled `MARKET` quantity.
6. **Outbound dispatcher** — Updates the non-blocking `ReadModel` first (so `GET /orders/{clientOrderId}` and `GET /books/{symbol}` reflect writes immediately), completes the HTTP `CompletableFuture` second, and fans out non-blocking `offer()` calls to the PostgreSQL projector and WebSocket feed third. If the HTTP wait exceeds `ome.api.request-timeout-ms`, the API returns `202 Accepted` with `statusUrl: /orders/{clientOrderId}`.

#### Worked Matching Example

| Incoming `BUY 100 @ 10006` | Trades Emitted | Book State Afterwards |
| --- | --- | --- |
| Best ask: `40 @ 10005` | `40 @ 10005` | Ask level `10005` removed |
| Next ask: `30 @ 10006` | `30 @ 10006` | Ask level `10006` removed |
| `30` remaining unfilled | None | `BUY 30 @ 10006` rests (`PARTIALLY_FILLED`) |

---

## Architecture

```mermaid
flowchart TD
    U[Client] --> A[REST Controller]
    A --> G[CommandGateway + Bounded Queue]
    G --> S[Sequencer + Binary WAL Journal]
    S --> M[Single Matching Thread]
    M --> O[Outbound Queue]
    O --> D[Outbound Dispatcher + ReadModel]
    D --> A
    A --> U
    D --> P[(PostgreSQL 18 Async Projector)]
    D --> W[WebSocket Feed /ws/market-data]
```

### Package Structure

```text
src/main/java/com/ome/
├── core/        # Pure Java: OrderBook (TreeMap levels + intrusive FIFO doubly-linked lists + LongOrderMap)
├── engine/      # CommandGateway, Sequencer, single-threaded MatchingEngine, ReadModel (seqlock-consistent book snapshots), EngineRuntime
├── journal/     # Append-only FileChannel WAL with CRC32 framing, configurable FlushPolicy, tail truncation
├── api/         # Spring Boot REST controllers, validation (400), backpressure (503), timeout (202)
├── projection/  # Async PostgreSQL 18 projector (idempotent via projector_checkpoint.last_applied_seq + WAL catch-up)
└── feed/        # WebSocket market data feed with per-client bounded queues & slow-client eviction
```

---

## REST & WebSocket API

| Endpoint | Purpose | Status Codes & Behavior |
| --- | --- | --- |
| `POST /orders` | Submit a `LIMIT` or `MARKET` order | `201` accepted/matched (`ACCEPTED`, `PARTIALLY_FILLED`, `FILLED`), `200` market remainder cancelled/rejected, `202` timeout (poll `statusUrl`), `400` bad input (including quantity/price caps and control characters), `409` reused `clientOrderId` with differing parameters, `503` inbound queue full or engine halted |
| `DELETE /orders/{orderId}` | Cancel a resting limit order | `200` cancelled in O(1) (prunes empty price level), `404` unknown or already filled/cancelled, `400` invalid ID, `202` timeout, `503` queue full or engine halted |
| `GET /orders/{clientOrderId}` | Query order status and fills | `200` current order state & trade list from `ReadModel`, `404` unknown `clientOrderId` |
| `GET /books/{symbol}` | Non-blocking order book snapshot | `200` aggregated bids (descending) and asks (ascending) read from the in-memory `ReadModel`; never touches the matcher thread |
| `GET /health` | Pipeline and projector health check | `200` (`UP`) when sequencer, matcher, and outbound threads are alive — **even if the projector is unhealthy** (reported as `projectorHealthy: false` in the JSON body); `503` (`DOWN`) if any pipeline thread halted |
| `WS /ws/market-data` | Live trades & level deltas (`?symbol=AAPL` optional) | Streams `TRADE` and `BOOK_DELTA` JSON frames; per-client bounded queue drops slow consumers with WebSocket close code `1008` (`POLICY_VIOLATION`) |

---

## Design Rules

1. **The matching thread never waits on the database or network.** All PostgreSQL writes and WebSocket broadcasts run asynchronously off bounded queues downstream of matching.
2. **Prices are `long` integer ticks.** No floating-point or `BigDecimal` arithmetic on the hot path.
3. **The matcher reads no clock and uses no randomness.** The sequencer stamps monotonic `seq` and `timestamp` before writing to the WAL; `orderId = seq` and `tradeId` is a deterministic counter inside `MatchingEngine`.
4. **Every command is journaled before it is matched.** On restart, replaying the WAL rebuilds identical order books, trades, and idempotency results.
5. **Idempotent `clientOrderId` handling.** A repeated submission with the same `clientOrderId` and identical parameters returns the original `MatchResult` (`duplicate: true`) without matching twice; the same ID with different parameters is rejected with `409 Conflict`. The cache is rebuilt during WAL replay.
6. **Engine rules never rewrite history.** A change to what the engine accepts must not change how existing journal records replay. Input rules that only screen new requests (for example, rejecting `/` and `\\` in IDs) live in the API layer, not in the engine. If engine rules ever must change, a rules version has to be recorded in the journal first.
7. **Pure-Java core.** `com.ome.core`, `com.ome.engine`, and `com.ome.journal` have zero Spring, Jakarta, or Jackson dependencies (enforced by `CoreArchitectureTest`).

---

## Durability and failure modes

### Disk flush policy

Configured via `ome.flush-policy` in `src/main/resources/application.yml` (default: `FSYNC_EVERY_BATCH`):

| Policy | Mechanism | Tradeoff & Crash-Loss Window |
| --- | --- | --- |
| `FSYNC_EVERY_BATCH` *(default)* | `FileChannel.force(false)` once per drained batch of queued commands (up to 256 records) **before** handing the batch to the matcher | Amortizes disk `fsync` latency across concurrent requests. Every matched/acknowledged order is already on disk; only requests not yet drained from the in-memory inbound queue can be lost on power cut. |
| `FSYNC_EVERY_COMMAND` | `FileChannel.force(false)` on every individual WAL record prior to matching | Strongest single-record durability boundary; throughput is strictly capped by storage `fsync` latency (~4 ms/op on cloud block storage). |
| `NO_FSYNC` | Writes frames to the OS page cache without calling `force()` | Highest throughput (useful for benchmarking matching + serialization overhead). Survives JVM `SIGKILL` if the OS remains up, but recent page-cache writes may be lost on kernel panic or sudden power loss. |

### Failure modes & known limits

| Failure / Limit | System Behavior |
| --- | --- |
| **Process crash (`SIGKILL`)** | On startup, `EngineRuntime` replays the binary WAL to deterministically rebuild all order books, resting order IDs, `ReadModel` views, and the `clientOrderId` idempotency cache. |
| **Incomplete trailing WAL record vs. mid-file corruption** | `BinaryJournal.replay` truncates **only** an incomplete or corrupted final trailing record at EOF (`FileChannel.truncate(validBytes)` + `force(true)`). On mid-file corruption or an invalid frame header, replay throws `JournalCorruptionException`, refuses to start, and leaves the WAL file completely untouched. |
| **Fatal pipeline thread failure (sequencer / matcher / outbound)** | `EngineRuntime` immediately stops accepting commands, fails all in-flight futures with `EngineUnavailableException` (`503 Service Unavailable`), halts sibling pipeline threads, and reports `DOWN` (`503`) on `GET /health`. |
| **Client retries or reuses `clientOrderId`** | An identical retry returns the original `MatchResult` (`duplicate: true`) without matching twice. Reusing an existing `clientOrderId` with different symbol, side, type, price, or quantity is rejected with HTTP `409 Conflict` without modifying the original order. |
| **PostgreSQL is down (at boot or mid-run)** | Matching, journaling, REST queries, and WebSocket streaming continue unaffected. `PostgresProjector` backs off and replays missed records from the WAL via a separate read-only `FileChannel`, skipping any `seq <= projector_checkpoint.last_applied_seq`. If the WAL's max sequence is behind the database checkpoint (e.g., deleted WAL), the projector refuses to silently skip new orders and reports unhealthy. |
| **WebSocket broadcast queue full** | The shared broadcast queue drops events and only increments a counter. Subscribers are not notified and receive no gap marker, so their locally built books can silently diverge; reconnect or re-fetch `GET /books/{symbol}` to resync. |
| **Acknowledged but torn final WAL record** | A damaged final record is truncated even if it was acknowledged — whether from `NO_FSYNC` after power loss or from later disk damage to an `fsync`ed final record. |
| **Zero-filled WAL tail (power loss on some filesystems)** | Treated as corruption: startup fails closed. An operator must back up the WAL, verify the tail is all zero, and truncate manually; not automated. |
| **Slow WebSocket consumer** | Each WebSocket client has a bounded outbound queue (`ome.feed.client-queue-capacity`, default `1024`). Overflow evicts only that client asynchronously with close status `1008 POLICY_VIOLATION`. |
| **Power cut before disk flush** | Under `FSYNC_EVERY_BATCH` and `FSYNC_EVERY_COMMAND`, any order that has entered the matcher or returned `200`/`201` was already `fsync`ed; in-flight orders not yet drained by the sequencer (or page-cache writes under `NO_FSYNC`) can be lost. |
| **Known architectural limits** | 1. **Single-JVM memory ceiling:** Open resting orders and the `clientOrderId` idempotency map reside in heap; long-running deployments would need periodic book snapshotting, WAL log compaction/rotation, and TTL eviction on the idempotency cache.<br>2. **Single matching thread:** Eliminates lock contention and preserves global ordering across symbols, at the cost of bounding CPU matching capacity to one core.<br>3. **No TLS, authentication, or user accounts:** Designed strictly as an internal/local single-node engine prototype. |

---

## Run the tests

```bash
mvn test
```

Covers pure-Java architecture boundaries, FIFO/partial-fill/cancel/market matching, 16-thread concurrent order conservation, WAL CRC32 tail truncation, real `SIGKILL` subprocess crash-and-replay verification, HTTP `400`/`202`/`503`/idempotency behavior, slow WebSocket consumer eviction, and Testcontainers `postgres:18-alpine` container pause/unpause outage recovery.

---

## Benchmarks, Profiling & Optimization

### Benchmark Environment

| Component | Specification |
| --- | --- |
| CPU | Intel(R) Xeon(R) CPU @ 2.00GHz — 4 vCPUs (1 socket, 4 cores, KVM virtualized) |
| Memory | 15 GiB RAM |
| OS & Kernel | Ubuntu 24.04 LTS, Linux `6.18.65` (`x86_64`) |
| JVM | OpenJDK 64-Bit Server VM `21.0.13` (mixed mode, sharing, default G1GC) |
| Storage | Virtualized network block disk (~4.1 ms single `fsync` median latency) |

---

### Profiled Optimization (Before vs. After)

We profiled `OrderBookBenchmark` on a pre-populated 1,000-level order book (500 bid levels + 500 ask levels) using **JDK Flight Recorder (`-prof jfr`)** and **JMH GC allocation profiling (`-prof gc`)**.

#### 1. Baseline Profile Findings

- **`jfr view allocation-by-class`:**
  - In `limitCrossingMatch`, `java.util.HashMap$Node` accounted for **58.18%** of sampled allocation (JFR); total allocation was 721.4 B/op, followed by `java.lang.Object[]` at **11.90%** (caused by eagerly allocating `new ArrayList<>()` on every match and copying it again in `List.copyOf(trades)`), and `java.lang.Long` autoboxing at **1.21%**.
  - In `limitRestAndCancel`, `java.util.HashMap$Node` accounted for **39.35%** of allocation pressure (392.5 B/op).
- **`jfr view hot-methods`:**
  - `TreeMap.getFirstEntry()` consumed **7.84%** of CPU samples in `limitCrossingMatch` (**3.76%** in `limitRestAndCancel`) just to inspect the top-of-book price on every incoming order.
  - `HashMap.putVal`, `HashMap.removeNode`, `HashMap.newNode`, and `Long.valueOf` consumed **~14%** of CPU samples.

#### 2. Optimization Applied (`com.ome.core`)

While preserving `TreeMap<Long, PriceLevel>` for sorted price levels and the custom intrusive doubly-linked FIFO list per `PriceLevel`:

1. **Primitive open-addressing order map (`LongOrderMap`):** Replaced `HashMap<Long, OrderNode>` with a custom power-of-two linear-probing primitive `long -> OrderNode` table (0.50 max load factor, backward-shift deletion with zero tombstones), eliminating `Long` boxing and `HashMap$Node` allocations on order insert, fill, and cancel.
2. **Cached top-of-book & active `PriceLevel` pointers + cached boxed `Long` key:** Maintained `bestBid`, `bestAsk`, `lastBidLevel`, and `lastAskLevel` references on `OrderBook` and cached `boxedPrice` once per `PriceLevel`, avoiding `TreeMap.getFirstEntry()` traversal on non-crossing checks and repeated `Long.valueOf(price)` boxing on active quoting levels.
3. **Zero-waste trade list allocation:** Replaced eager `new ArrayList<>()` allocation in `OrderBook.match(...)` with `List.of()` for 0 trades, `List.of(singleTrade)` for 1 trade, and `ArrayList` only when an order sweeps 2+ resting orders.

#### 3. Post-Optimization Verification (JMH + JFR + GC)

Post-optimization JFR `allocation-by-class` confirmed **`HashMap$Node` (0.00%)**, **`Object[]` (0.00% on 0/1-trade paths)**, and **`Long` autoboxing (0.00% on `limitRestAndCancel`)** were eliminated from the hot path — leaving 100% domain records/nodes (`OrderNode`, `MatchResult`, `CancelResult`, `Trade`).

| JMH Benchmark (1,000-level book) | Baseline Throughput | Optimized Throughput | Throughput Delta | Baseline Alloc | Optimized Alloc | Alloc Delta |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `OrderBookBenchmark.limitRestAndCancel` | 6,100,553 ops/s | **8,817,556 ops/s** | **+44.5%** | 392.5 B/op | **288.4 B/op** | **-26.5%** |
| `OrderBookBenchmark.limitCrossingMatch` | 3,021,006 ops/s | **3,397,160 ops/s** | **+12.5%** | 721.4 B/op | **544.8 B/op** | **-24.5%** |
| `OrderBookBenchmark.marketSweepFiveLevels` *(6 orders + 5 fills/op)* | 643,255 ops/s | **543,701 ops/s** | -15.5%* | 2,796.3 B/op | **2,452.9 B/op** | **-12.3%** |
| `JournalCodecBenchmark.encodeSubmitFrame` | 5,628,150 ops/s | **5,553,893 ops/s** | ~0% (unchanged) | 112.4 B/op | **112.4 B/op** | 0.0% |
| `JournalCodecBenchmark.decodeSubmitFrame` | 5,179,178 ops/s | **5,949,322 ops/s** | +14.9% (unchanged) | 224.5 B/op | **224.4 B/op** | 0.0% |

*\*Note: Both runs executed with active `-prof gc` and `-prof jfr` instrumentation on a shared 4-vCPU KVM guest; `marketSweepFiveLevels` creates and deletes 5 fresh `TreeMap` levels per benchmark call, the cause of the 15.5% throughput drop is unknown (not isolated); allocation per op did fall by 343 B/op (-12.3%).*

---

### End-to-End Load Test Results (`LoadTestRunner`)

Measured end-to-end from caller submission (`CompletableFuture` enqueue or HTTP client request) through WAL journaling, single-thread matching, `ReadModel` update, and response completion across 4 symbols (`AAPL`, `MSFT`, `NVDA`, `GOOG`):

| Scenario | Concurrent clients | Measured Ops | Throughput (ops/s) | p50 | p95 | p99 | p99.9 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Engine pipeline (`NO_FSYNC`) | 4 | 100,000 | **28,216** | 0.12 ms | 0.21 ms | **0.34 ms** | 2.48 ms |
| Engine pipeline (`FSYNC_EVERY_BATCH`, max batch 256) | 64 | 20,000 | **5,923** | 9.83 ms | 13.37 ms | **15.38 ms** | 39.48 ms |
| Engine pipeline (`FSYNC_EVERY_BATCH`, max batch 256) | 256 | 20,000 | **19,032** | 10.22 ms | 19.08 ms | **29.78 ms** | 30.79 ms |
| Engine pipeline (`FSYNC_EVERY_BATCH`, max batch 256) | 1,024 | 20,480 | **41,508** | 21.51 ms | 42.15 ms | **52.39 ms** | 52.61 ms |
| Engine pipeline (`FSYNC_EVERY_COMMAND`) | 1 | 400 | **202** | 4.82 ms | 5.87 ms | **7.64 ms** | 13.28 ms |
| Live HTTP `POST /orders` (`FSYNC_EVERY_BATCH`) | 32 (virtual) | 6,000 | **1,197** | 22.75 ms | 47.34 ms | **61.60 ms** | 72.93 ms |

*Single run each on a 4-vCPU KVM guest, measured at commit `6326f1a` (after the `ReadModel` and validation changes). Closed-loop clients: with `FSYNC_EVERY_BATCH`, throughput rises with concurrency (5.9k at 64, 19k at 256, 41.5k at 1,024 clients) because more commands share each `fsync`; latency rises too. Tail latency under fsync policies is dominated by virtualized storage `fsync` jitter. Results are single runs, not averaged.*

### Reproduce the benchmarks

```bash
mvn -B test-compile dependency:build-classpath -Dmdep.outputFile=target/test-cp.txt -DincludeScope=test
CP="target/test-classes:target/classes:$(cat target/test-cp.txt)"

# Run JMH microbenchmarks with GC profiler
java -cp "$CP" org.openjdk.jmh.Main "com.ome.benchmark.*Benchmark" -bm thrpt -tu s -wi 3 -w 2s -i 5 -r 2s -f 1 -prof gc

# Run end-to-end pipeline + HTTP load test (p50 / p95 / p99 / p99.9)
java -cp "$CP" com.ome.benchmark.LoadTestRunner
```

---

## Scope

| In Scope | Out of Scope |
| --- | --- |
| Limit and market orders, O(1) cancel | Kafka, microservices, Redis |
| One order book per symbol, price-time priority (FIFO) | User accounts, authentication, multi-node clustering |
| Binary WAL journal with CRC32 checksums, deterministic replay, JMH + load benchmarks | Kernel-bypass / co-located HFT hardware claims |
