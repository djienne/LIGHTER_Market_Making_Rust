# lighter_MM_RUST

A high-performance **Rust** version of a Python market-making bot for the Lighter (zkLighter)
perpetuals exchange, with a **paper grid** that tests many settings at once on the real order flow
([below](#paper-grid-many-settings-at-once)). It keeps the same market-making model while moving the live hot
path to native Rust, so it uses substantially less CPU and RAM than the Python version. The port
uses a clean **hot-path / cold-path** split and Rust-specific optimizations (lock-free cache-aligned
atomics, Welford ring buffers, single-writer hot path, freshest-wins mailbox, FFI signing off the
hot path).

Observed resource use in live BTC runs on the current host: about **0.8% CPU** and **35 MB RSS**
while managing live orders. Treat this as an environment-specific runtime observation, not a fixed
guarantee.

Strategy: **volatility + order-book-imbalance (OBI) alpha**, with an external Binance OBI feed —
the same model as the live Python bot and the `standx` reference.

## Architecture

```
 Binance @depth@100ms ─► depth_client ─┐ atomic store
 Binance @bookTicker  ─► book_ticker  ─┤
                                       ▼
                           SharedAlpha / SharedBbo (cache-line aligned AtomicU64)   COLD (tokio)
                                       ▲ ~1ns lock-free read
 Lighter WS /stream ─► market-data task (HOT, single writer, synchronous) ──────────────┐
   order_book/{m}      • parse → LocalBook (sorted Vec, snapshot/delta, offset guard)    │
   ticker/{m}          • mid → VolObiCalculator (Welford vol + OBI z-score)              │
                       • read SharedAlpha/Position/Derived (atomics)                     │
                       • quote ladder → quality/inventory bias → collect ops             │
                       • watch::send(ops)  ───────────► freshest-wins mailbox            │
 paced_send ◄──────────────────────────────────────── watch::Receiver                   │
   • rate-limit gate (40/60s window + quota pacing + 429 backoff)                        │
   • sign batch via native signer FFI (spawn_blocking)                                   │
   • persistent TxWebSocket (recv loop + keepalive ping); Unknown ⇒ pause+refresh+reconcile │
 account WS / reconcile / risk ──► OrderEvent (lossless) + reconcile snapshot ──────────►┘
```

The synchronous hot path (WS callback) owns `LocalBook` + `VolObiCalculator` + `OrderManager`
outright (no locks); cross-task signals are read through lock-free atomics; the only output is a
single-slot `watch` mailbox. All I/O (signing, sending, account, reconcile) is on the async cold path.

## Module map (`src/`)

| Module | Role | Status |
|---|---|---|
| `lighter/signer.rs` | FFI into the official native signer `.so` (`libloading`) | ✅ verified byte-parity to Python |
| `lighter/{rest,nonce,ws,tx_ws,auth,messages}.rs` | REST, optimistic nonce, WS subscribe, tx WebSocket, auth token, payloads | ✅ |
| `strategy/{rolling,vol_obi,quotes}.rs` | Welford rolling stats, vol/OBI engine, quote ladder | ✅ vol/OBI verified to 1e-17 vs Cython |
| `strategy/quoter.rs` | the whole quoting decision, shared by the live bot and the paper grid | ✅ |
| `book/{local_book,feed}.rs` | CBookSide-equivalent sorted book; sequence checks and signal sampling | ✅ |
| `sim/{exchange,grid,validate}.rs` | simulated exchange, paper grid, fill model check on real orders | ✅ |
| `binance/{obi,depth_client,book_ticker}.rs` | Binance OBI alpha + BBO feeds | ✅ |
| `shared.rs` | lock-free `SharedAlpha`/`SharedBbo`/`SharedPosition`/`Derived` | ✅ |
| `exec/{rate_limit,order_manager,collect,signing,paced_send}.rs` | rate limiter, order lifecycle, op collection, sign bridge, sender | ✅ |
| `account/{fill_accounting,persistence,pnl_actor}.rs` | VWAP/PnL, live-state JSON, live session PnL actor | ✅ |
| `metrics/{trade_log,live_metrics}.rs` | buffered CSV, markout quality adjustment | ✅ |
| `risk.rs` | circuit breaker / pause | ✅ |
| `orchestrator.rs` | bootstrap + hot task + feeds; dry-run/live wiring, health logging | ✅ |
| `config.rs`, `types.rs`, `util.rs`, `logging.rs` | config, core types, numeric helpers (banker's rounding), logging | ✅ |

## Build & run

```bash
cargo build --release            # optimized (LTO, panic=unwind for clean cancel-all on task panic)
cargo test                       # unit tests incl. parity, feed-sync, order management and simulated fills

# Verify the native signer FFI matches the Python SDK (offline, no orders):
cargo run --bin test_sign -- /home/ubuntu/lighter_MM/.env

# Parity of the vol/OBI engine vs the live Cython engine:
cargo run --bin test_obi_parity        # compare to: python3 /home/ubuntu/lighter_MM/_obi_parity_ref.py

# PAPER GRID — many settings at once, simulated fills on the live order flow, no credentials:
RUST_LOG=info cargo run --release -- --symbol BTC --grid grid_config.json
python check_grid_results.py

# DRY-RUN mode — full hot path against LIVE market data, NO orders sent (safe):
RUST_LOG=info cargo run --release -- --symbol BTC --dry-run

# LIVE mode (gated; sends real orders — requires .env credentials):
RUST_LOG=info cargo run --release -- --symbol BTC --live
```

`config.json` mirrors the Python bot's schema. Credentials come from `.env`
(`API_KEY_PRIVATE_KEY`, `API_KEY_INDEX`, `ACCOUNT_INDEX`, `WALLET_ADDRESS`, `MARKET_SYMBOL`).
The native signer binaries live in `signers/` (copied from the Python SDK).

### Docker

`docker compose up -d` starts the **paper grid** and nothing else. Live trading is a separate service
behind a profile, so it never starts by accident:

```bash
mkdir -p logs
docker compose build
docker compose up -d                          # paper grid
docker compose --profile live up -d lighter-mm-live   # REAL orders
```

The live service reads credentials from `/home/ubuntu/lighter_MM/.env` by default, runs a startup
cancel-all with verification, then waits `trading.vol_obi.warmup_seconds` (`600` seconds in the
checked-in config) before its first normal quote.

To use a different credentials file, set `LIGHTER_ENV_FILE`:

```bash
LIGHTER_ENV_FILE=/path/to/.env docker compose --profile live up -d lighter-mm-live
```

Set `LIGHTER_UID` and `LIGHTER_GID` if the host `logs/` directory should be written by a user other
than UID/GID `1000:1000`.

See `docs/DOCKER.md` for the full Docker run-mode and shutdown notes.

For manual live runs, run `lighter-mm` as the foreground process or as the direct service process
and redirect logs to a file. Avoid wrapping the live process in `| tee` for production-style runs;
stop the actual `lighter-mm` PID with SIGINT/SIGTERM and confirm the log contains
`shutdown signal received`, `cancel-all OK`, `verified 0 active orders`, and `PNL_SUMMARY`.

```bash
mkdir -p logs
set -a
. /home/ubuntu/lighter_MM/.env
set +a
RUST_LOG=info ./target/release/lighter-mm --symbol BTC --live > "logs/live_$(date -u +%Y%m%d_%H%M%S).log" 2>&1
```

## Paper grid: many settings at once

`--grid grid_config.json` runs one paper account per combination of settings, all on the same market
data, plus reference accounts with the unchanged `config.json`. Everything not listed in the grid
comes from `config.json`. It cannot trade: it never loads the signer or an order connection.

**The same bot.** Each account runs the live code for the quoting decision (`strategy/quoter.rs`), order
slots, rate limiter, post-fill hold, warm-up and 3-second order check. A test pins 790 live order
operations, so the shared code cannot drift.

**The delay of the server you will trade from, not of this one.** Everything runs on the exchange's own
timestamps: a message counts as seen `market_feed_ms` after Lighter sent it, and an order acts
`order_latency_ms` after the decision. Where the grid itself runs does not matter, and a stall here
changes nothing. The delay is part of the grid:

| `order_latency_ms` | Stands for |
|---|---|
| 12 | a server in Tokyo, half of the orders are faster |
| 30 | in between |
| 70 | a server in Tokyo, 1 order in 10 is slower |
| 250 | a server on another continent |

The Tokyo values are measured: 97 real orders sent from a Tokyo server in November and December 2026, from the
decision to the match (p25 10 ms, p50 12.5 ms, p75 20 ms, p90 69 ms, slowest 471 ms). They were taker orders
of a Standard account, whose fixed 300 ms delay is subtracted; the Advanced account has none for post-only
orders and changes. Each paper account uses one fixed delay, without jitter. Slow orders come when the
market is busy, which a random draw would miss; read the 12 and 70 ms rows as the two ends.

The feeds were timed there on 2026-12-23: 5.1 ms round trip to Lighter, 2.2 ms to Binance. Time round
trips, not `arrival - timestamp`: a server's clock can be tens of ms off while reporting itself synchronised.

**Fills come from real trades.** Every public trade has a price, a size and an exact time.

- An order joins the back of the size shown at its price. Trades there use up the queue first, then
  fill it, partly if needed. A trade at a worse price means the order was passed, so it fills. One trade
  never fills an account for more than its size.
- Orders can still fill while their cancel is on its way. Changing an order sends it to the back.
- A post-only order that would cross on arrival is cancelled, and the bot notices only at its next check.
- Changing an order that has just filled gets the whole batch refused, as in live.
- The volume quota is counted: 1,000 to start, 1 per create or change, 1 earned per $2 traded.
- Fees (`maker_fee_rate`, 0.4 bps for the Advanced account) and hourly funding are charged.
- 10 s without market data pulls all orders and pauses the account, like the live safety switch.

**The one free assumption** is where cancelled orders stood in the queue: ahead of ours or behind. Trades
explain under 1% of the size that leaves the book, so this decides how fast an order moves up.
`cancel_weight` sets it (0 = all behind us, 1 = spread evenly), and it is measured, not guessed:

```bash
python scripts/record_tape.py tape.jsonl.gz 60
zcat tape.jsonl.gz | lighter-mm --validate-fills
```

The check follows real resting orders within about 2 bps of the price from one snapshot to the next (10 s), gives
the model the same place in the queue, and compares. One hour of BTC on 2026-12-23 (30,433 trades):

| Place in the queue | Real orders that traded | Model also filled | Did not trade, model filled | Filled volume, model / real | Queue left, model / real: weight 0 | weight 1 |
|---|---|---|---|---|---|---|
| front half | 777 | 94% | 0.1% | 0.90 | 1.04 | 0.35 |
| back half | 59 | 90% | 0.1% | 0.89 | 1.03 | 0.58 |
| last (where ours start) | 189 | 82% | 0.6% | 0.87 | 1.03 | 0.67 |

So cancelled orders stood almost entirely behind (weight 0), and the model fills slightly less than reality.
It says nothing about orders further from the price than 2 bps. Orders whose owner moved them are left out.

**Not simulated:** random rejections, liquidation, delay jitter, margin held by resting orders, and our own
effect on the market. Only a small live run can confirm the PnL itself.

Results are in `logs/grid/`: `state_BTC.json` (all accounts, resumed after a restart), and per day
`fills_BTC_*.csv` and `equity_BTC_*.csv`, compressed after the day ends and capped at 500 MB.
A new `capital` or `maker_fee_rate` needs a new `--grid-dir`. `check_grid_results.py` shows the best settings
per delay, where the PnL comes from, and, after 25 hours, whether the best is more than luck. `--tape` replays a recording from stdin instead of the live market.

## Live PnL tracking

Live mode starts a cold-path PnL actor when `pnl.enabled=true` in `config.json`. It does not run in
dry-run mode and does not add disk I/O, locks, or awaits to the quote loop. The actor consumes
accepted bot client IDs from the paced sender and deduped `account_all` fills from the private
websocket. Fills are attributed by ACCOUNT id: strategy fills feed `strategy_realized_pnl_usdc`,
while account fills without a client id (liquidations, manual orders) are still booked to position
accounting and tracked separately in `unattributed_realized_pnl_usdc` — never silently dropped and
never mixed into strategy PnL.

Artifacts are written under `pnl.persist_dir` (default `logs/`):

- `trades_{symbol}.csv`: one row per deduped account fill (tagged by `fill_source`).
- `pnl_session_{symbol}.json`: latest live session summary.
- `pnl_snapshots_{symbol}.csv`: periodic session snapshots.
- `live_state_{symbol}.json`: durable accounting state — cumulative realized PnL, fill count, and
  notional survive bot restarts.

The headline field is `strategy_realized_pnl_usdc`. `strategy_mtm_pnl_usdc` adds estimated
unrealized PnL for any open inventory, marked against the **Lighter** mid when fresh (falling back
to the Binance BBO); when both feeds are stale the summary carries the last value and sets
`mid_stale=true` instead of silently marking against an old price.

## What's verified

- **Signer**: Rust FFI produces byte-identical `tx_info` to the Python SDK across all controllable
  fields (`tx_type=14`, valid `Sig`). No crypto reimplemented — same official `.so`.
- **Quote math**: volatility, OBI alpha, and bid/ask match the live Cython engine to 1e-17 on a
  deterministic scenario.
- **Hot path**: dry-run mode runs WS → book → signal → quote ladder → order ops on live BTC data
  with the Binance alpha feed, no errors.
- **WebSockets**: Lighter subscription sockets and the tx WebSocket send proactive keepalive frames
  under the documented 2-minute requirement, continuously drain reads, handle app-level pings with
  pongs, reconnect with stable-session backoff reset, and have local tests for tx response routing
  plus unknown-after-write handling.
- **Feed integrity**: the Binance depth client implements the official USDⓈ-M futures sync rules
  (bracketing first event, `pu` continuity, in-session re-snapshot); the Lighter book detects
  missed updates via `begin_nonce`/`nonce` continuity (the `offset` field is not contiguous) and
  cross-checks the book mid against the ticker, forcing a fresh snapshot on divergence.
- **Live safety**: config parse errors abort startup (live validates leverage/levels/sizing);
  leverage + margin mode are pushed to the exchange at startup; startup/shutdown use cancel-all +
  REST verification; a dead-man switch (`safety.md_deadman_sec`) pulls all resting orders when the
  market-data feed stalls; the ladder is also pulled if capital hits zero or the position feed is
  lost. Live mode has a per-account single-instance lock, a reconcile poller, orphan cancellation,
  max-live-order cap enforcement, and minute-level health logs for feed ages, position, capital,
  quota, and max-position state. Rejected order batches log the exchange code, reject class, and
  exact op summary; business rejections force an immediate active-order reconcile before the next
  retry. Live PnL logs emit `PNL_FILL`, `PNL_HEALTH`, and `PNL_SUMMARY` lines.
- **Post-fill latency**: exchange order ids resolve in ~100ms via the `account_orders` stream
  (id-mapping only), own fills clear the exact slot immediately, and the post-fill hold
  (`safety.position_change_hold_sec`, default 3s) blocks only Modify/Cancel ops — Creates keep
  flowing, so a filled level re-quotes in under a second.
- **Docker live run**: Docker live mode has been validated on BTC with the 600-second warmup gate,
  live order placement, fills, PnL accounting, and clean SIGINT shutdown verification.

## Status / remaining

- LIVE mode is wired through `account_all`, `user_stats`, `account_orders`, the REST stale-order
  reconcile poller, and the paced sender. The incremental `account_orders` stream feeds
  client→exchange id mapping (and only that) — full reconcile stays REST-snapshot-driven because
  the stream emits deltas rather than authoritative full active-order snapshots.
- **Vol calibration**: the vol/OBI windows sample on the `vol_obi.step_ns` clock (100ms) rather
  than on every raw book message — dry-run measured ~20 Lighter updates/s, which previously
  underscaled volatility by ~√2 (spreads ~30% tighter than configured). The hot loop logs
  `book update cadence` once per minute as a diagnostic; warmup now spans
  `min_warmup_samples × step_ns` of wall time.
- Before the next live run: verify `SignUpdateLeverage` FFI arity against the Linux signer `.so`
  (`cargo run --bin test_sign` now signs an update-leverage tx offline).
- A hot-path latency benchmark is pending.
