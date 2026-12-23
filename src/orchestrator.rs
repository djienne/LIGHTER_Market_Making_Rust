//! Top-level orchestration: bootstrap, the synchronous market-data HOT task (book ->
//! vol/OBI signal -> quote ladder -> order ops), Binance alpha feeds, and (live) the cold
//! send/account/reconcile tasks. Mirrors `main()` + `market_making_loop`.
//!
//! HOT PATH (single-writer, lock-free): the market-data task owns `LocalBook`,
//! `VolObiCalculator`, and `OrderManager`. It reads cross-task signals (Binance alpha,
//! position, capital-derived params) via lock-free atomics, and emits order ops to the
//! freshest-wins `watch` mailbox. COLD PATH: everything async/IO behind that boundary.

use crate::account::pnl_actor::{PnlActor, PnlEvent, PositionSnapshot};
use crate::book::feed::{Accept, MarketFeed};
use crate::config::{Config, Credentials};
use crate::exec::instance_lock::InstanceLock;
use crate::exec::paced_send::{self, SenderCtx};
use crate::exec::rate_limit::RateLimiter;
use crate::lighter::auth::generate_ws_auth_token;
use crate::lighter::messages::{
    AccountAllMsg, AccountOrdersMsg, OrderBookMsg, RemoteOrder, TickerMsg, UserStatsMsg,
};
use crate::lighter::nonce::NonceManager;
use crate::lighter::rest::{RestClient, BASE_URL};
use crate::lighter::signer::Signer;
use crate::lighter::tx_ws::TxWebSocket;
use crate::lighter::ws::{subscribe_loop, subscribe_loop_authed, SubscribeOptions, WS_URL};
use crate::risk::RiskController;
use crate::shared::{Derived, SharedAlpha, SharedBbo, SharedPosition};
use crate::strategy::quoter::{QuoteInputs, Quoter};
use crate::strategy::vol_obi::{VolObiCalculator, VolObiConfig};
use crate::types::{BatchOp, MarketConfig, OrderAction, OrderEvent};
use anyhow::{Context, Result};
use arc_swap::{ArcSwap, ArcSwapOption};
use parking_lot::Mutex as PMutex;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Notify};

type ReconcileSwap = Arc<ArcSwapOption<Vec<RemoteOrder>>>;
/// Client order-ids the hot task currently tracks, published for the reconcile poller's
/// orphan detection.
type TrackedIds = Arc<ArcSwap<Vec<i64>>>;
/// Set by shutdown to stop the sender placing new orders before cancel-all.
type Halt = Arc<AtomicBool>;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Full hot path against live data, but NO orders sent (safe verification).
    DryRun,
    /// Live trading (sends real orders). Gated behind --live + order.enabled.
    Live,
}

pub struct App {
    pub config: Config,
    pub creds: Credentials,
    pub market: MarketConfig,
    pub rest: Arc<RestClient>,
}

/// Live cold-path handles returned to `run()` so it can (a) hold the single-instance lock for
/// the process lifetime, (b) serialize the shutdown cancel-all on the nonce, and (c) watch the
/// critical tasks so an unexpected death triggers a clean cancel-all instead of leaving orders.
struct LiveDeps {
    signer: Arc<Signer>,
    nonce: Arc<NonceManager>,
    sdk_lock: Arc<tokio::sync::Mutex<()>>,
    reconcile_notify: Arc<Notify>,
    sender: tokio::task::JoinHandle<()>,
    pnl_tx: Option<mpsc::UnboundedSender<PnlEvent>>,
    pnl: Option<tokio::task::JoinHandle<()>>,
    /// Held (not used) for the process lifetime; releasing it frees the per-account flock.
    _instance_lock: InstanceLock,
}

impl App {
    /// Resolve market details (ticks, mins) from REST and build the app context.
    pub async fn bootstrap(config: Config, creds: Credentials) -> Result<Self> {
        let rest = Arc::new(RestClient::new(BASE_URL)?);
        let detail = rest
            .market_detail(&creds.market_symbol)
            .await
            .with_context(|| format!("resolving market {}", creds.market_symbol))?;
        let market = MarketConfig {
            market_id: detail.market_id,
            symbol: detail.symbol.clone(),
            price_tick: 10f64.powi(-(detail.supported_price_decimals as i32)),
            amount_tick: 10f64.powi(-(detail.supported_size_decimals as i32)),
            min_base_amount: crate::lighter::messages::parse_f64(&detail.min_base_amount),
            min_quote_amount: crate::lighter::messages::parse_f64(&detail.min_quote_amount),
            price_decimals: detail.supported_price_decimals,
            size_decimals: detail.supported_size_decimals,
        };
        tracing::info!(
            "market {} id={} price_tick={} amount_tick={} min_base={} min_quote={}",
            market.symbol,
            market.market_id,
            market.price_tick,
            market.amount_tick,
            market.min_base_amount,
            market.min_quote_amount
        );
        Ok(Self {
            config,
            creds,
            market,
            rest,
        })
    }

    fn binance_symbol(&self) -> String {
        format!("{}usdt", self.creds.market_symbol.to_lowercase())
    }

    pub async fn run(self, mode: Mode) -> Result<()> {
        let shared_alpha = Arc::new(SharedAlpha::new(self.config.trading.alpha.min_samples));
        let shared_bbo = Arc::new(SharedBbo::new(self.config.trading.alpha.bbo_min_samples));
        let shared_pos = Arc::new(SharedPosition::new());
        let derived = Arc::new(Derived::new());

        // Seed derived params (refined by user_stats in live mode).
        let base_amount = if self.config.trading.base_amount > 0.0 {
            self.config.trading.base_amount
        } else {
            self.market.min_base_amount.max(0.00001)
        };
        tracing::info!(
            "runtime config: mode={:?} symbol={} market_id={} levels_per_side={} base_amount_seed={:.8} capital_usage_pct={:.4} leverage={} min_order_value_usd={:.2} warmup_seconds={:.1} quote_threshold_bps={:.2} send_interval_sec={:.3} max_live_orders={} stale_poller_sec={:.1} ws_ping_interval_sec={:.1} ws_recv_timeout_sec={:.1} ws_account_timeout_sec={:.1} reconnect_base_sec={:.1} reconnect_max_sec={:.1}",
            mode,
            self.market.symbol,
            self.market.market_id,
            self.config.trading.levels_per_side,
            base_amount,
            self.config.trading.capital_usage_percent,
            self.config.trading.leverage,
            self.config.trading.min_order_value_usd,
            self.config.trading.vol_obi.warmup_seconds,
            self.config.trading.default_quote_update_threshold_bps,
            self.config.performance.rate_limit_send_interval,
            self.config.safety.max_live_orders_per_market,
            self.config.safety.stale_order_poller_interval_sec,
            self.config.websocket.ping_interval,
            self.config.websocket.recv_timeout,
            self.config.websocket.account_recv_timeout,
            self.config.websocket.reconnect_base_delay,
            self.config.websocket.reconnect_max_delay,
        );
        derived.set_base_amount(base_amount);
        // Live: seed 0 so we NEVER quote before capital+position feeds arrive (codex #7).
        // Dry-run: effectively unlimited so the pipeline is exercised without account feeds.
        derived.set_max_pos_usd(if mode == Mode::Live { 0.0 } else { 1.0e12 });

        // --- Binance alpha feeds (cold) ---
        if self
            .config
            .trading
            .alpha
            .source
            .eq_ignore_ascii_case("binance")
        {
            let depth = crate::binance::depth_client::BinanceDepthClient::new(
                &self.binance_symbol(),
                self.config.trading.alpha.depth_snapshot_limit,
                self.config.trading.alpha.window_size,
                self.config.trading.alpha.looking_depth,
                shared_alpha.clone(),
            );
            tokio::spawn(depth.run());
            let bt = crate::binance::book_ticker::BinanceBookTickerClient::new(
                &self.binance_symbol(),
                shared_bbo.clone(),
            );
            tokio::spawn(bt.run());
        }

        // --- Channels: hot->cold ops mailbox; cold->hot lossless events; reconcile snapshot ---
        let (ops_tx, ops_rx) = watch::channel::<Vec<BatchOp>>(Vec::new());
        let (evt_tx, evt_rx) = mpsc::unbounded_channel::<OrderEvent>();
        let reconcile_swap: ReconcileSwap = Arc::new(ArcSwapOption::empty());
        let tracked_ids: TrackedIds = Arc::new(ArcSwap::from_pointee(Vec::new()));
        let halt: Halt = Arc::new(AtomicBool::new(false));

        let mut live_deps = if mode == Mode::Live {
            Some(
                self.spawn_live_cold_tasks(
                    shared_pos.clone(),
                    derived.clone(),
                    ops_rx,
                    evt_tx,
                    reconcile_swap.clone(),
                    tracked_ids.clone(),
                    halt.clone(),
                    shared_bbo.clone(),
                )
                .await?,
            )
        } else {
            None
        };
        if mode == Mode::Live {
            spawn_live_health_logger(
                self.market.symbol.clone(),
                shared_alpha.clone(),
                shared_bbo.clone(),
                shared_pos.clone(),
                derived.clone(),
            );
        }

        // --- HOT market-data task (owns book + signal + order state) ---
        let hot = HotTask::new(
            self.market.clone(),
            &self.config,
            base_amount,
            shared_alpha.clone(),
            shared_pos.clone(),
            derived.clone(),
            ops_tx,
            evt_rx,
            reconcile_swap,
            tracked_ids,
            live_deps.as_ref().map(|d| d.reconcile_notify.clone()),
            mode,
        );
        // The HOT task runs on its OWN OS thread with a current-thread runtime (optionally
        // core-pinned): cold-path work (REST, PnL CSV/fsync, logging) can never add scheduler
        // jitter to the market-data tick. All cross-task primitives in use (watch/mpsc/
        // Notify/atomics/ArcSwap) are runtime-agnostic.
        //
        // Death detection: the oneshot resolves Ok on loop exit and Err when a panic unwinds
        // the thread (sender dropped) — same semantics the JoinHandle gave, so a hot-path
        // crash still reaches the cancel-all below and never leaves orders resting. On
        // shutdown the thread is left running (nothing to abort); the sender halt + verified
        // cancel-all are what matter, and process exit reaps it.
        let (md_dead_tx, mut md_dead_rx) = tokio::sync::oneshot::channel::<()>();
        {
            let cfg = self.config.clone();
            let market = self.market.clone();
            let pin_core = self.config.performance.pin_hot_core;
            std::thread::Builder::new()
                .name("hot-md".into())
                .spawn(move || {
                    if let Some(core) = pin_core {
                        pin_current_thread(core);
                    }
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("hot-md runtime");
                    rt.block_on(hot.run(cfg, market));
                    let _ = md_dead_tx.send(());
                })
                .context("spawning hot-md thread")?;
        }

        if let Some(deps) = live_deps.as_mut() {
            tokio::select! {
                _ = wait_for_shutdown() => tracing::info!("shutdown signal received"),
                r = &mut md_dead_rx => tracing::error!("HOT (market-data) thread exited unexpectedly ({r:?}); shutting down"),
                r = &mut deps.sender => tracing::error!("paced sender task exited unexpectedly ({r:?}); shutting down"),
            }
        } else {
            tokio::select! {
                _ = wait_for_shutdown() => tracing::info!("shutdown signal received"),
                r = &mut md_dead_rx => tracing::error!("HOT (market-data) thread exited unexpectedly ({r:?}); shutting down"),
            }
        }

        // SAFETY shutdown: stop placing NEW orders, drain any in-flight send, then verify flat.
        halt.store(true, Ordering::SeqCst);
        if let Some(deps) = live_deps {
            // Acquire sdk_lock BEFORE aborting the sender: this WAITS for any in-flight send_once
            // to finish its outcome handling and RELEASE the lock. Aborting it mid-send could let
            // a tx land on the exchange AFTER our cancel-all verified zero — a resting orphan
            // post-exit (codex). With `halt` set, once the sender releases the lock it will not
            // start another send, so it is safe to stop it now and then verify a flat book.
            let _g = deps.sdk_lock.lock().await;
            deps.sender.abort();
            cancel_all_and_verify(
                &deps.signer,
                &deps.nonce,
                &self.rest,
                self.creds.api_key_index,
                self.creds.account_index,
                self.market.market_id,
            )
            .await;
            if let Some(pnl_tx) = deps.pnl_tx {
                let _ = pnl_tx.send(PnlEvent::Shutdown);
            }
            if let Some(pnl) = deps.pnl {
                let _ = tokio::time::timeout(Duration::from_secs(5), pnl).await;
            }
        }
        Ok(())
    }

    /// Build and spawn the LIVE cold-path tasks: paced sender, account WS streams
    /// (orders/all/user_stats with 9-min auth-token refresh), and the reconcile poller.
    async fn spawn_live_cold_tasks(
        &self,
        shared_pos: Arc<SharedPosition>,
        derived: Arc<Derived>,
        ops_rx: watch::Receiver<Vec<BatchOp>>,
        evt_tx: mpsc::UnboundedSender<OrderEvent>,
        reconcile_swap: ReconcileSwap,
        tracked_ids: TrackedIds,
        halt: Halt,
        shared_bbo: Arc<SharedBbo>,
    ) -> Result<LiveDeps> {
        let aki = self.creds.api_key_index;
        let acct = self.creds.account_index;
        let mkt_id = self.market.market_id;
        if self.creds.api_key_private_key.is_empty() {
            anyhow::bail!("LIVE mode requires API_KEY_PRIVATE_KEY in .env");
        }

        // SAFETY (single-instance): acquire the per-(account, api-key) lock BEFORE touching the
        // nonce or placing any order. Two bots on the same pair share one exchange nonce sequence
        // and would corrupt each other ('invalid nonce' cascade) + double-place orders — the
        // dominant failure of the first smoke test (two Rust instances ran at once).
        let instance_lock = InstanceLock::acquire(acct, aki)?;
        // The flock only guards same-host processes; a containerized bot with the same creds is
        // invisible to it. Make the operator rule explicit and loud.
        tracing::warn!(
            "LIVE single-instance lock held for account_index={acct} api_key_index={aki}. \
             Do NOT run any other bot (e.g. the production `lighter-mm` docker container or the \
             Python market_maker_v2) on these SAME credentials concurrently — they share one \
             nonce sequence and will collide."
        );
        let signers_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("signers");
        let signer = Arc::new(Signer::load(
            &signers_dir,
            BASE_URL,
            &self.creds.api_key_private_key,
            aki,
            acct,
        )?);
        let nonce = Arc::new(NonceManager::init(&self.rest, acct, aki).await?);

        // Align the venue's margin model with the config used for sizing — leverage/margin_mode
        // previously drove only the LOCAL max-position math and were never sent to the exchange,
        // so an account configured differently would invalidate every sizing assumption.
        // imf = 10000/leverage mirrors the Python SDK's update_leverage.
        if self.config.trading.set_leverage_on_startup {
            let margin_mode = if self.config.trading.margin_mode.eq_ignore_ascii_case("isolated") {
                crate::lighter::signer::MARGIN_MODE_ISOLATED
            } else {
                crate::lighter::signer::MARGIN_MODE_CROSS
            };
            let leverage = self.config.trading.leverage.max(1);
            let imf = 10_000 / leverage;
            let n = nonce.next();
            let tx = match signer.sign_update_leverage(mkt_id as i32, imf, margin_mode, n, aki) {
                Ok(t) => t,
                Err(e) => {
                    nonce.acknowledge_failure();
                    anyhow::bail!("startup update-leverage sign failed: {e}");
                }
            };
            let resp = self.rest.send_tx(tx.tx_type, &tx.tx_info).await.map_err(|e| {
                anyhow::anyhow!(
                    "startup update-leverage send failed: {e} \
                     (align the account manually and set trading.set_leverage_on_startup=false to skip)"
                )
            })?;
            if resp.code != 0 && resp.code != 200 {
                anyhow::bail!(
                    "startup update-leverage rejected: code={} msg={} — align the account \
                     manually or set trading.set_leverage_on_startup=false",
                    resp.code,
                    resp.message
                );
            }
            tracing::info!(
                "update-leverage OK: {}x {} (imf={}) market_id={}",
                leverage,
                if margin_mode == crate::lighter::signer::MARGIN_MODE_ISOLATED {
                    "isolated"
                } else {
                    "cross"
                },
                imf,
                mkt_id
            );
        }

        let tx_ws = Arc::new(TxWebSocket::with_ping_interval(
            WS_URL,
            Duration::from_secs_f64(self.config.websocket.ping_interval.max(1.0)),
        ));
        let _ = tx_ws.connect().await;

        // SAFETY: clear any pre-existing orders AND verify a flat book before enabling sending.
        if !cancel_all_and_verify(&signer, &nonce, &self.rest, aki, acct, mkt_id).await {
            anyhow::bail!("startup: could not verify a flat order book; aborting LIVE start");
        }
        let rate = RateLimiter::new(
            self.config.trading.default_quote_update_threshold_bps,
            self.config.performance.rate_limit_send_interval,
        );
        let risk = Arc::new(PMutex::new(RiskController::new(
            self.config.safety.max_consecutive_order_rejections,
            self.config.safety.circuit_breaker_cooldown_sec,
        )));
        let reconcile_notify = Arc::new(Notify::new());
        let sdk_lock = Arc::new(tokio::sync::Mutex::new(()));
        // Nonce-trust flag: set false if a mandatory hard_refresh exhausts retries; the sender then
        // refuses new orders and the reconcile poller re-syncs the nonce + clears it (codex).
        let nonce_ok = Arc::new(AtomicBool::new(true));
        let recv_to = self.config.websocket.account_recv_timeout;
        let ping_iv = self.config.websocket.ping_interval;
        let (pnl_tx, pnl) = if self.config.pnl.enabled {
            let (tx, rx) = mpsc::unbounded_channel();
            let actor = PnlActor::new(
                self.config.pnl.clone(),
                self.market.symbol.clone(),
                self.market.market_id,
                acct,
                self.config.trading.maker_fee_rate,
                shared_bbo.clone(),
                derived.clone(),
            )
            .context("starting live PnL actor")?;
            (Some(tx), Some(tokio::spawn(actor.run(rx))))
        } else {
            (None, None)
        };

        // Paced sender (mailbox -> rate gate -> sign -> send). Handle is watched by `run()` so a
        // sender death triggers a clean cancel-all shutdown.
        let sender = tokio::spawn(paced_send::run(
            SenderCtx {
                signer: signer.clone(),
                nonce: nonce.clone(),
                rest: self.rest.clone(),
                tx_ws: tx_ws.clone(),
                market: self.market.clone(),
                account_index: acct,
                derived: derived.clone(),
                risk: risk.clone(),
                reconcile: reconcile_notify.clone(),
                sdk_lock: sdk_lock.clone(),
                events: evt_tx.clone(),
                halt: halt.clone(),
                nonce_ok: nonce_ok.clone(),
                pnl: pnl_tx.clone(),
            },
            rate,
            ops_rx,
        ));

        // NOTE: order-state reconciliation is driven ONLY by the REST stale-poller below,
        // which returns FULL active-order snapshots (correct for process_reconcile). The
        // account_orders WS sends INCREMENTAL deltas that must NOT go through full reconcile
        // (codex #1: would clear real resting orders and cause duplicates) — it is wired
        // below for client->exchange ID MAPPING ONLY (IdResolved events), which cuts the
        // create->modifiable latency from the ~3s REST poll to ~100ms.
        {
            let sgn = signer.clone();
            let evt = evt_tx.clone();
            let ch = format!("account_orders/{}/{}", mkt_id, acct);
            let ch_auth = ch.clone();
            let mut opts = SubscribeOptions::new("account_orders", vec![ch]);
            opts.recv_timeout = recv_to;
            opts.ping_interval = ping_iv;
            tokio::spawn(async move {
                subscribe_loop_authed(
                    opts,
                    move || auth_map(&sgn, aki, &ch_auth),
                    move |_mtype, raw| {
                        if let Ok(msg) = serde_json::from_str::<AccountOrdersMsg>(raw) {
                            for orders in msg.orders.values() {
                                for o in orders {
                                    if let (Some(c), Some(e)) = (o.client_order_index, o.order_index)
                                    {
                                        let _ = evt.send(OrderEvent::IdResolved {
                                            client_order_id: c,
                                            exchange_id: e,
                                        });
                                    }
                                }
                            }
                        }
                    },
                )
                .await;
            });
        }

        // account_all -> position (atomic, lock-free read in hot path) + own-fill events
        // (hot task clears/shrinks the filled slot immediately -> instant re-quote).
        {
            let sp = shared_pos.clone();
            let sgn = signer.clone();
            let evt = evt_tx.clone();
            let ch = format!("account_all/{}", acct);
            let ch_auth = ch.clone();
            let mkt_str = mkt_id.to_string();
            let mut opts = SubscribeOptions::new("account_all", vec![ch]);
            opts.recv_timeout = recv_to;
            opts.ping_interval = ping_iv;
            let pnl = pnl_tx.clone();
            tokio::spawn(async move {
                subscribe_loop_authed(
                    opts,
                    move || auth_map(&sgn, aki, &ch_auth),
                    move |_mtype, raw| {
                        if let Ok(msg) = serde_json::from_str::<AccountAllMsg>(raw) {
                            let position = msg.positions.get(&mkt_str).map(|p| PositionSnapshot {
                                signed_position: p.signed(),
                                entry_vwap: p
                                    .avg_entry_price
                                    .as_deref()
                                    .and_then(|s| fast_float::parse(s).ok()),
                            });
                            if let Some(p) = position {
                                sp.set(p.signed_position);
                            }
                            let trades = msg.trades.get(&mkt_str).cloned().unwrap_or_default();
                            // Own-fill events for the hot task (both sides can be ours only on
                            // a self-cross, which post-only prevents; emit each match anyway).
                            for t in &trades {
                                let size = t.size_f64().unwrap_or(0.0);
                                if size <= 0.0 {
                                    continue;
                                }
                                if t.ask_account_id == Some(acct) {
                                    if let Some(cid) = t.ask_client_id {
                                        let _ = evt.send(OrderEvent::Fill {
                                            client_order_id: cid,
                                            filled_size: size,
                                        });
                                    }
                                }
                                if t.bid_account_id == Some(acct) {
                                    if let Some(cid) = t.bid_client_id {
                                        let _ = evt.send(OrderEvent::Fill {
                                            client_order_id: cid,
                                            filled_size: size,
                                        });
                                    }
                                }
                            }
                            if let Some(pnl) = &pnl {
                                if position.is_some() || !trades.is_empty() {
                                    let _ = pnl.send(PnlEvent::AccountAll { position, trades });
                                }
                            }
                        }
                    },
                )
                .await;
            });
        }

        // user_stats -> available capital (hot task recomputes base/max-pos from it + mid).
        {
            let der = derived.clone();
            let sgn = signer.clone();
            let ch = format!("user_stats/{}", acct);
            let ch_auth = ch.clone();
            let mut opts = SubscribeOptions::new("user_stats", vec![ch]);
            opts.recv_timeout = recv_to;
            opts.ping_interval = ping_iv;
            let pnl = pnl_tx.clone();
            tokio::spawn(async move {
                subscribe_loop_authed(
                    opts,
                    move || auth_map(&sgn, aki, &ch_auth),
                    move |_mtype, raw| {
                        if let Ok(msg) = serde_json::from_str::<UserStatsMsg>(raw) {
                            let available_capital = msg.stats.available_capital();
                            let portfolio_value = msg.stats.portfolio_value();
                            if let Some(c) = available_capital {
                                der.set_capital(c);
                            }
                            if let Some(pnl) = &pnl {
                                if available_capital.is_some() || portfolio_value.is_some() {
                                    let _ = pnl.send(PnlEvent::Capital {
                                        available_capital,
                                        portfolio_value,
                                    });
                                }
                            }
                        }
                    },
                )
                .await;
            });
        }

        // REST reconcile stale-poller: full active-order snapshots drive process_reconcile, and
        // it enforces safety — cancels orphan exchange orders (codex #2) and caps live count.
        {
            let rsw = reconcile_swap.clone();
            let sgn = signer.clone();
            let nm = nonce.clone();
            let rest = self.rest.clone();
            let notify = reconcile_notify.clone();
            let tids = tracked_ids.clone();
            let sdk = sdk_lock.clone();
            let sp = shared_pos.clone();
            let rsk = risk.clone();
            let nok = nonce_ok.clone();
            let der = derived.clone();
            let interval = self.config.safety.stale_order_poller_interval_sec.max(1.0);
            let max_live = self.config.safety.max_live_orders_per_market.max(1);
            // Dead-man threshold: market data older than this parks trading + pulls the book.
            let deadman_ms = (self.config.safety.md_deadman_sec.max(1.0) * 1000.0) as u64;
            // REST position is only a FALLBACK when the account WS has gone quiet this long.
            let pos_fallback_ms = (2.0 * interval * 1000.0) as u64;
            // Consecutive reconcile-mismatch polls before the circuit breaker arms a cooldown pause
            // (Python `STALE_ORDER_DEBOUNCE_COUNT`, floored at 1).
            let debounce_min = self.config.safety.stale_order_debounce_count.max(1) as u32;
            tokio::spawn(async move {
                // Arm a cooldown pause once reconcile mismatches persist past the debounce
                // (Python L2496-2499). Called under one lock right after a not-ok mark_reconcile.
                let pause_if_streak = |reason: &str| {
                    let mut r = rsk.lock();
                    let streak = r.mismatch_streak();
                    if streak >= debounce_min {
                        r.trigger_pause(&format!("reconcile mismatch ({reason}) streak={streak}"));
                    }
                };
                let mut prev_orphans: HashSet<i64> = HashSet::new();
                loop {
                    tokio::select! {
                        _ = notify.notified() => {}
                        _ = tokio::time::sleep(std::time::Duration::from_secs_f64(interval)) => {}
                    }

                    // DEAD-MAN SWITCH: a stalled market-data feed must never leave stale quotes
                    // resting (the WS watchdog only reconnects; nothing else pulls orders). Park
                    // trading and cancel-all ONCE per pause (pause_cancel_done re-arms on the
                    // next pause / after recovery). Recovery is the normal path: cooldown +
                    // fresh market data (ws_healthy) + a clean reconcile.
                    let md_age = der.md_age_ms();
                    if md_age != u64::MAX && md_age > deadman_ms {
                        let need_cancel = {
                            let mut r = rsk.lock();
                            r.mark_reconcile(false, "md_stale");
                            if !r.is_paused() {
                                r.trigger_pause(&format!("market data stale {md_age}ms"));
                            }
                            let need = !r.pause_cancel_done();
                            if need {
                                r.set_pause_cancel_done(true);
                            }
                            need
                        };
                        if need_cancel {
                            tracing::error!(
                                "DEAD-MAN: market data stale {md_age}ms -> cancel-all + pause"
                            );
                            let _g = sdk.lock().await;
                            let _ = cancel_all_and_verify(&sgn, &nm, &rest, aki, acct, mkt_id).await;
                        }
                    }

                    let tok = match generate_ws_auth_token(&sgn, aki) {
                        Ok(t) => t,
                        // A failed reconcile must BLOCK pause-recovery (Python mark_reconcile(ok=False))
                        // and, once it persists past the debounce, arm the cooldown pause.
                        Err(_) => {
                            rsk.lock().mark_reconcile(false, "auth_token");
                            pause_if_streak("auth_token");
                            continue;
                        }
                    };
                    let orders = match rest.account_active_orders(acct, mkt_id, &tok).await {
                        Ok(o) => o,
                        Err(_) => {
                            rsk.lock().mark_reconcile(false, "rest_active_orders");
                            pause_if_streak("rest_active_orders");
                            continue;
                        }
                    };

                    // Record reconcile HEALTH synchronously, the instant the snapshot is in hand —
                    // BEFORE rsw.store and BEFORE any `.await` (codex TOCTOU): otherwise a paused
                    // sender could recover on the previous `last_reconcile_ok=true` during the
                    // position-fetch await while an orphan/over-cap snapshot is already known, then
                    // place a full tracked set on top → exceeding the hard ≤max_live cap.
                    // A snapshot is CLEAN only if it is in-bounds AND has NO untracked (orphan) orders.
                    let tracked: HashSet<i64> = tids.load().iter().copied().collect();
                    let now_orphans: HashSet<i64> = orders
                        .iter()
                        .filter_map(|o| o.client_order_index)
                        .filter(|cid| !tracked.contains(cid))
                        .collect();
                    let over_cap = orders.len() > max_live;
                    if over_cap {
                        // Hard desync — arm the cooldown pause directly (Python L2390-2396) so
                        // trading does not resume the instant the cancel-all below clears the book.
                        let mut r = rsk.lock();
                        r.mark_reconcile(false, "too_many_orders");
                        r.trigger_pause(&format!(
                            "exchange has {} live orders (> {})",
                            orders.len(),
                            max_live
                        ));
                    } else if now_orphans.is_empty() {
                        rsk.lock().mark_reconcile(true, "poll_ok");
                    } else {
                        rsk.lock().mark_reconcile(false, "orphans_present");
                        pause_if_streak("orphans_present");
                    }

                    // Full snapshot -> hot task refreshes/clears tracked slots.
                    rsw.store(Some(Arc::new(orders.clone())));
                    // REST position is a FALLBACK for a dead/quiet account WS only. Never
                    // overwrite a fresh WS value: an in-flight REST read taken just before a
                    // fill would clobber the newer WS position, flap it back, and re-arm the
                    // position hold spuriously.
                    let ws_pos_age = sp.age_ms();
                    if ws_pos_age == u64::MAX || ws_pos_age > pos_fallback_ms {
                        if let Ok(pos) = rest.account_position(acct, mkt_id).await {
                            sp.set(pos);
                        }
                    }

                    // SAFETY: too many live orders => something desynced; cancel-all + keep pause parked.
                    if over_cap {
                        tracing::error!(
                            "SAFETY: {} active orders > max {} -> cancel-all",
                            orders.len(),
                            max_live
                        );
                        let _g = sdk.lock().await; // serialize nonce use with the sender
                        let _ = cancel_all_and_verify(&sgn, &nm, &rest, aki, acct, mkt_id).await;
                        prev_orphans.clear();
                        continue;
                    }

                    // If the nonce is untrusted (a prior mandatory refresh failed), REST is clearly
                    // reachable now (we just fetched orders), so re-sync it under sdk_lock and clear
                    // the flag — resume must never fire a batch with a known-bad nonce (codex).
                    if !nok.load(Ordering::SeqCst) {
                        let _g = sdk.lock().await;
                        if nm.hard_refresh(&rest).await.is_ok() {
                            nok.store(true, Ordering::SeqCst);
                            tracing::info!("nonce re-synced by reconcile poller; resume unblocked");
                        }
                    }

                    // Cancel orphans, but only after TWO consecutive polls (debounce vs the
                    // create->appear race). Runs even while paused (mirrors Python; an orphan is an
                    // extra resting order). sdk.lock() serializes nonce use with the sender.
                    for o in &orders {
                        if let Some(cid) = o.client_order_index {
                            if !tracked.contains(&cid) && prev_orphans.contains(&cid) {
                                if let Some(eid) = o.order_index {
                                    let _g = sdk.lock().await;
                                    let n = nm.next();
                                    match sgn.sign_cancel_order(mkt_id as i32, eid, n, aki) {
                                        Ok(tx) => {
                                            match rest.send_tx(tx.tx_type, &tx.tx_info).await {
                                                Ok(r) if r.code == 0 || r.code == 200 => {
                                                    tracing::warn!("cancelled orphan client_id={cid} exch={eid}");
                                                }
                                                Ok(r) => {
                                                    tracing::warn!(
                                                        "orphan cancel rejected code={} msg={}",
                                                        r.code,
                                                        r.message
                                                    );
                                                    if nm.hard_refresh(&rest).await.is_err() {
                                                        nok.store(false, Ordering::SeqCst);
                                                    }
                                                }
                                                Err(e) => {
                                                    tracing::warn!("orphan cancel send err: {e}");
                                                    if nm.hard_refresh(&rest).await.is_err() {
                                                        nok.store(false, Ordering::SeqCst);
                                                    }
                                                }
                                            }
                                        }
                                        Err(e) => {
                                            nm.acknowledge_failure();
                                            tracing::warn!("orphan cancel sign failed: {e}");
                                        }
                                    }
                                }
                            }
                        }
                    }
                    prev_orphans = now_orphans;
                }
            });
        }

        tracing::warn!(
            "LIVE mode: order sending ENABLED for {} (market_id={})",
            self.market.symbol,
            mkt_id
        );
        Ok(LiveDeps {
            signer,
            nonce,
            sdk_lock,
            reconcile_notify,
            sender,
            pnl_tx,
            pnl,
            _instance_lock: instance_lock,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_market() -> MarketConfig {
        MarketConfig {
            market_id: 1,
            symbol: "BTC".to_string(),
            price_tick: 0.1,
            amount_tick: 0.00001,
            min_base_amount: 0.0002,
            min_quote_amount: 10.0,
            price_decimals: 1,
            size_decimals: 5,
        }
    }

    fn test_config() -> Config {
        let mut cfg = Config {
            trading: crate::config::Trading::default(),
            performance: crate::config::Performance::default(),
            websocket: crate::config::WebsocketCfg::default(),
            safety: crate::config::Safety::default(),
            pnl: crate::config::PnlCfg::default(),
        };
        cfg.trading.leverage = 2;
        cfg.trading.levels_per_side = 2;
        cfg.trading.base_amount = 0.0002;
        cfg.trading.capital_usage_percent = 0.15;
        cfg.trading.default_quote_update_threshold_bps = 8.0;
        cfg.trading.spread_factor_level1 = 1.0;
        cfg.trading.min_order_value_usd = 14.5;
        cfg.trading.position_value_threshold_usd = 1.0;
        cfg.performance.min_loop_interval = 0.0;
        cfg.safety.stale_order_poller_interval_sec = 3.0;
        cfg
    }

    fn test_hot_task(mode: Mode, reconcile_notify: Option<Arc<Notify>>) -> HotTask {
        let cfg = test_config();
        let (ops_tx, _ops_rx) = watch::channel(Vec::<BatchOp>::new());
        let (_evt_tx, evt_rx) = mpsc::unbounded_channel();
        HotTask::new(
            test_market(),
            &cfg,
            cfg.trading.base_amount,
            Arc::new(SharedAlpha::new(1)),
            Arc::new(SharedPosition::new()),
            Arc::new(Derived::new()),
            ops_tx,
            evt_rx,
            Arc::new(ArcSwapOption::empty()),
            Arc::new(ArcSwap::from_pointee(Vec::new())),
            reconcile_notify,
            mode,
        )
    }

    #[tokio::test]
    async fn live_position_change_notifies_reconcile() {
        let notify = Arc::new(Notify::new());
        let mut hot = test_hot_task(Mode::Live, Some(notify.clone()));
        hot.derived.set_capital(1000.0);
        for (i, position) in [0.0, 0.00046].into_iter().enumerate() {
            hot.shared_pos.set(position);
            let kind = ["subscribed/order_book", "update/order_book"][i];
            hot.on_message(
                kind,
                &format!(
                    r#"{{"type":"{kind}","order_book":{{"bids":[{{"price":"99.0","size":"1"}}],"asks":[{{"price":"101.0","size":"1"}}],"nonce":{},"begin_nonce":{i}}}}}"#,
                    i + 1
                ),
            );
            let notified = tokio::time::timeout(Duration::from_millis(10), notify.notified()).await;
            assert_eq!(notified.is_ok(), i == 1);
        }
    }

    /// Every order decision of the LIVE hot path over a scripted market, as (count, FNV hash).
    fn scripted_live_decisions(hold_sec: f64) -> (usize, u64) {
        let mut cfg = test_config();
        cfg.trading.vol_obi.step_ns = 1_000_000;
        cfg.trading.vol_obi.window_steps = 200;
        cfg.trading.vol_obi.min_warmup_samples = 20;
        cfg.trading.vol_obi.warmup_seconds = 0.0;
        cfg.trading.vol_obi.vol_to_half_spread = 0.02;
        cfg.trading.vol_obi.skew = 1.5;
        cfg.trading.vol_obi.c1_ticks = 20.0;
        cfg.safety.position_change_hold_sec = hold_sec;
        cfg.trading.default_quote_update_threshold_bps = 0.5;
        let (ops_tx, mut ops_rx) = watch::channel(Vec::<BatchOp>::new());
        let (evt_tx, evt_rx) = mpsc::unbounded_channel();
        let alpha = Arc::new(SharedAlpha::new(1));
        let pos = Arc::new(SharedPosition::new());
        let derived = Arc::new(Derived::new());
        let mut hot = HotTask::new(
            test_market(),
            &cfg,
            cfg.trading.base_amount,
            alpha.clone(),
            pos.clone(),
            derived.clone(),
            ops_tx,
            evt_rx,
            Arc::new(ArcSwapOption::empty()),
            Arc::new(ArcSwap::from_pointee(Vec::new())),
            None,
            Mode::Live,
        );
        hot.quoter.started = Some(Instant::now());
        derived.set_capital(1000.0);
        pos.set(0.0);

        let mut rng = 12345u64;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (rng >> 33) as f64 / (1u64 << 31) as f64
        };
        let (mut mid, mut count, mut hash) = (50_000.0f64, 0usize, 0xcbf29ce484222325u64);
        let (mut last_bid, mut last_ask) = (0.0f64, 0.0f64);
        for i in 0..400u32 {
            std::thread::sleep(Duration::from_millis(2)); // one volatility sample per message
            mid = ((mid + (next() - 0.5) * 12.0) * 10.0).round() / 10.0;
            let (b, a) = (mid - 0.5, mid + 0.5);
            let level = |p: f64, s: f64| format!(r#"{{"price":"{p:.1}","size":"{s:.5}"}}"#);
            let mut bids = vec![level(b, 0.1 + next())];
            let mut asks = vec![level(a, 0.1 + next())];
            if i > 0 && last_bid != b {
                bids.push(level(last_bid, 0.0));
            }
            if i > 0 && last_ask != a {
                asks.push(level(last_ask, 0.0));
            }
            (last_bid, last_ask) = (b, a);
            let kind = if i == 0 { "subscribed/order_book" } else { "update/order_book" };
            let raw = format!(
                r#"{{"type":"{kind}","offset":{},"order_book":{{"bids":[{}],"asks":[{}],"nonce":{},"begin_nonce":{i}}}}}"#,
                i + 1,
                bids.join(","),
                asks.join(","),
                i + 1,
            );
            alpha.update(next() * 4.0 - 2.0);
            derived.set_quota(match i {
                0..=149 => None,
                150..=199 => Some(100),
                200..=249 => Some(20),
                _ => Some(5000),
            });
            match i {
                100 => pos.set(0.004),
                180 => pos.set(-0.012),
                230 => pos.set(0.045), // above the position limit
                300 => pos.set(0.0),
                340 => derived.set_capital(0.0), // gate trips: cancel-only
                360 => derived.set_capital(800.0),
                _ => {}
            }
            ops_rx.borrow_and_update();
            hot.on_message(kind, &raw);
            if !ops_rx.has_changed().unwrap() {
                continue;
            }
            for op in ops_rx.borrow_and_update().clone() {
                count += 1;
                let line = format!(
                    "{i} {} {} {:?} {:.1} {:.5} {}",
                    op.side, op.level, op.action, op.price, op.size, op.reduce_only
                );
                for byte in line.bytes() {
                    hash = (hash ^ byte as u64).wrapping_mul(0x100000001b3);
                }
                let (side, level, client_order_id) = (op.side, op.level, op.client_order_id);
                let _ = evt_tx.send(match op.action {
                    OrderAction::Cancel => OrderEvent::ClearLive { side, level, client_order_id },
                    _ => OrderEvent::BindLive {
                        side,
                        level,
                        client_order_id,
                        exchange_id: Some(client_order_id),
                        price: op.price,
                        size: op.size,
                    },
                });
            }
        }
        (count, hash)
    }

    /// Recorded on commit 7cb9929, before the decision code was shared with the simulator: a
    /// refactor must not change one price, size or action of the live bot.
    #[test]
    fn live_decisions_match_the_recorded_fingerprint() {
        assert_eq!([scripted_live_decisions(0.0), scripted_live_decisions(1e6)], [(602, 3142983441689501439), (188, 15481919162408966564)]);
    }
}

/// Sign + send an immediate cancel-all (used at startup and on shutdown for a clean book).
async fn cancel_all_orders(
    signer: &Signer,
    nonce: &NonceManager,
    rest: &RestClient,
    aki: i32,
) -> Result<()> {
    // IMMEDIATE cancel-all requires a nil time (the signer rejects a real timestamp with
    // "CancelAllTime should be nil"); Python passes timestamp_ms=0.
    let ts = 0i64;
    let n = nonce.next();
    let tx = match signer.sign_cancel_all_orders(
        crate::lighter::signer::CANCEL_ALL_TIF_IMMEDIATE,
        ts,
        n,
        aki,
    ) {
        Ok(t) => t,
        Err(e) => {
            nonce.acknowledge_failure();
            return Err(e);
        }
    };
    let resp = rest.send_tx(tx.tx_type, &tx.tx_info).await?;
    if resp.code != 0 && resp.code != 200 {
        anyhow::bail!(
            "cancel-all rejected: code={} msg={}",
            resp.code,
            resp.message
        );
    }
    tracing::info!("cancel-all OK (code={})", resp.code);
    Ok(())
}

/// Pin the calling thread to `core` (best effort; logs the outcome).
fn pin_current_thread(core: usize) {
    let ids = core_affinity::get_core_ids().unwrap_or_default();
    match ids.into_iter().find(|c| c.id == core) {
        Some(c) if core_affinity::set_for_current(c) => {
            tracing::info!("hot-md thread pinned to core {core}");
        }
        Some(_) => tracing::warn!("failed to pin hot-md thread to core {core}"),
        None => tracing::warn!("pin_hot_core={core} not present on this host; running unpinned"),
    }
}

/// Wait for SIGINT or SIGTERM (so service stop also triggers the clean shutdown path).
pub(crate) async fn wait_for_shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match (
            signal(SignalKind::interrupt()),
            signal(SignalKind::terminate()),
        ) {
            (Ok(mut sigint), Ok(mut sigterm)) => {
                tokio::select! { _ = sigint.recv() => {}, _ = sigterm.recv() => {} }
            }
            _ => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Cancel-all on shutdown, retrying with nonce refresh, then REST-verify zero active orders
/// before returning (codex #5). Logs loudly if it cannot confirm a flat book.
/// Cancel-all, retrying with nonce refresh, then REST-verify zero active orders. Returns true
/// only if a flat book was confirmed. Used both at startup (abort live if false) and shutdown.
pub(crate) async fn cancel_all_and_verify(
    signer: &Signer,
    nonce: &NonceManager,
    rest: &RestClient,
    aki: i32,
    acct: i64,
    market_id: u32,
) -> bool {
    tracing::info!("cancelling all orders and verifying flat...");
    for attempt in 1..=5 {
        if let Err(e) = cancel_all_orders(signer, nonce, rest, aki).await {
            tracing::error!("cancel-all attempt {attempt}: {e}");
            let _ = nonce.hard_refresh(rest).await;
        }
        if let Ok(tok) = generate_ws_auth_token(signer, aki) {
            if let Ok(orders) = rest.account_active_orders(acct, market_id, &tok).await {
                if orders.is_empty() {
                    tracing::info!("verified 0 active orders");
                    return true;
                }
                tracing::warn!(
                    "{} orders still active after attempt {attempt}",
                    orders.len()
                );
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(700)).await;
    }
    tracing::error!("WARNING: could NOT verify zero active orders — CHECK MANUALLY");
    false
}

/// One-shot channel->token map for an authed subscription.
fn auth_map(signer: &Signer, aki: i32, channel: &str) -> HashMap<String, String> {
    let mut m = HashMap::new();
    if let Ok(tok) = generate_ws_auth_token(signer, aki) {
        m.insert(channel.to_string(), tok);
    }
    m
}

fn age_for_log(age_ms: u64) -> String {
    if age_ms == u64::MAX {
        "none".to_string()
    } else {
        age_ms.to_string()
    }
}

fn spawn_live_health_logger(
    symbol: String,
    shared_alpha: Arc<SharedAlpha>,
    shared_bbo: Arc<SharedBbo>,
    shared_pos: Arc<SharedPosition>,
    derived: Arc<Derived>,
) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await; // skip immediate tick; startup logs already describe initial state.
        loop {
            tick.tick().await;
            tracing::info!(
                target: "lighter_mm::health",
                "HEALTH symbol={} position={:.8} position_age_ms={} capital_usd={:.4} max_pos_usd={:.2} quota_remaining={:?} md_age_ms={} alpha={:.6} alpha_age_ms={} alpha_samples={} alpha_warmed={} bbo_mid={:.2} bbo_age_ms={} bbo_samples={} bbo_warmed={}",
                symbol,
                shared_pos.get(),
                age_for_log(shared_pos.age_ms()),
                derived.capital(),
                derived.max_pos_usd(),
                derived.quota(),
                age_for_log(derived.md_age_ms()),
                shared_alpha.alpha(),
                age_for_log(shared_alpha.age_ms()),
                shared_alpha.sample_count(),
                shared_alpha.warmed_up(),
                shared_bbo.mid(),
                age_for_log(shared_bbo.age_ms()),
                shared_bbo.sample_count(),
                shared_bbo.warmed_up(),
            );
        }
    });
}

/// Owned hot-path state: the market feed, the quoting decision and the links to the cold tasks.
struct HotTask {
    feed: MarketFeed,
    quoter: Quoter,
    alpha_stale_ms: u64,
    /// vol_obi step_ns assumption (for the cadence-calibration log).
    step_ns: i64,
    cadence_start: Option<Instant>,
    cadence_count: u64,
    shared_alpha: Arc<SharedAlpha>,
    shared_pos: Arc<SharedPosition>,
    derived: Arc<Derived>,
    ops_tx: watch::Sender<Vec<BatchOp>>,
    evt_rx: mpsc::UnboundedReceiver<OrderEvent>,
    reconcile_swap: ReconcileSwap,
    tracked_ids: TrackedIds,
    reconcile_notify: Option<Arc<Notify>>,
    mode: Mode,
    /// Last published tracked-id set (publish-on-change only).
    last_tracked: Vec<i64>,
}

impl HotTask {
    #[allow(clippy::too_many_arguments)]
    fn new(
        market: MarketConfig,
        config: &Config,
        base_amount: f64,
        shared_alpha: Arc<SharedAlpha>,
        shared_pos: Arc<SharedPosition>,
        derived: Arc<Derived>,
        ops_tx: watch::Sender<Vec<BatchOp>>,
        evt_rx: mpsc::UnboundedReceiver<OrderEvent>,
        reconcile_swap: ReconcileSwap,
        tracked_ids: TrackedIds,
        reconcile_notify: Option<Arc<Notify>>,
        mode: Mode,
    ) -> Self {
        let vo = &config.trading.vol_obi;
        let calc = VolObiCalculator::new(&VolObiConfig::from(vo), market.price_tick, derived.max_pos_usd());
        Self {
            feed: MarketFeed::new(calc, config.safety.book_sanity_divergence_bps),
            quoter: Quoter::new(market, config, base_amount, mode == Mode::Live),
            alpha_stale_ms: (config.trading.alpha.stale_seconds * 1000.0) as u64,
            step_ns: vo.step_ns.max(1),
            cadence_start: None,
            cadence_count: 0,
            shared_alpha,
            shared_pos,
            derived,
            ops_tx,
            evt_rx,
            reconcile_swap,
            tracked_ids,
            reconcile_notify,
            mode,
            last_tracked: Vec::new(),
        }
    }

    async fn run(mut self, config: Config, market: MarketConfig) {
        let opts = market_data_options(&config, &market, &["order_book", "ticker"]);

        // Start the wall-clock warmup window now (Python `_loop_start_time` at loop start).
        self.quoter.started = Some(Instant::now());
        // on_disconnect flag (set from a separate closure that cannot borrow `self`): the next
        // tick discards stale book + vol/OBI state. Mirrors Python resetting the calc on DISCONNECT.
        let reset_flag = self.feed.reset_flag.clone();

        // The subscribe callback IS the synchronous hot path. The reconnect Notify lets the
        // hot path force a fresh snapshot on nonce gaps / sanity divergence (1.2/1.3).
        let md_reconnect = self.feed.reconnect.clone();
        subscribe_loop(
            opts,
            Some(md_reconnect),
            |mtype, raw| self.on_message(mtype, raw),
            move || {
                reset_flag.store(true, Ordering::SeqCst);
            },
        )
        .await;
    }

    /// The synchronous hot path: ONE typed deserialize per message, straight from the text.
    fn on_message(&mut self, mtype: &str, raw: &str) {
        if mtype.contains("order_book") {
            if let Ok(msg) = serde_json::from_str::<OrderBookMsg>(raw) {
                self.on_orderbook(msg);
            }
        } else if mtype.contains("ticker") {
            if let Ok(msg) = serde_json::from_str::<TickerMsg>(raw) {
                self.feed.on_ticker(&msg, Instant::now());
            }
        }
    }

    fn on_orderbook(&mut self, msg: OrderBookMsg) {
        match self.feed.accept(&msg) {
            Accept::Apply => self.feed.apply(&msg),
            Accept::Ignore => return,
            Accept::Gap => {
                // Stop quoting: drop any pending unsent batch.
                let _ = self.ops_tx.send(Vec::new());
                return;
            }
        }

        // Stamp market-data freshness (read by the sender as a WS-health proxy for pause
        // recovery, and by the reconcile poller's dead-man switch).
        self.derived.set_md_now();

        // Hot signal update.
        if let Some(mid) = self.feed.book.mid() {
            if self.feed.diverged(mid, Instant::now()) {
                let _ = self.ops_tx.send(Vec::new());
                return;
            }
            // Publish the Lighter mid for the PnL actor (same-venue MTM; no Binance basis).
            self.derived.set_mid(mid);
            // ms-resolution wall clock is plenty for the 100ms sampling step.
            self.feed.sample(crate::shared::now_ms() as i64 * 1_000_000, mid);
            self.maybe_quote(mid);
        }
    }

    fn maybe_quote(&mut self, mid: f64) {
        let now = Instant::now();
        // Drain inbound order events (lossless) + the latest reconcile snapshot EVERY tick,
        // before the quote throttle, so order state never lags by min_loop_interval.
        self.quoter.om.now = now;
        while let Ok(evt) = self.evt_rx.try_recv() {
            self.quoter.om.apply_event(evt);
        }
        if let Some(orders) = self.reconcile_swap.swap(None) {
            self.quoter.om.process_reconcile(&orders);
        }

        // Observed raw book-update rate vs the step_ns sampling clock. Informational only:
        // the vol/OBI windows sample on the step clock (VolObiCalculator cadence gate), so a
        // faster feed no longer mis-scales volatility — this log just shows the drop ratio.
        self.cadence_count += 1;
        match self.cadence_start {
            None => self.cadence_start = Some(now),
            Some(t0) => {
                let elapsed = now.duration_since(t0).as_secs_f64();
                if elapsed >= 60.0 {
                    let observed_hz = self.cadence_count as f64 / elapsed;
                    let assumed_hz = 1e9 / self.step_ns as f64;
                    tracing::info!(
                        target: "lighter_mm::cadence",
                        "book update cadence: observed {:.2}/s vs step_ns-assumed {:.2}/s (vol_scale calibration)",
                        observed_hz,
                        assumed_hz
                    );
                    self.cadence_start = Some(now);
                    self.cadence_count = 0;
                }
            }
        }

        if !self.quoter.due(now) {
            return;
        }

        // Inject Binance alpha override (lock-free read).
        let ov = self.shared_alpha.usable_alpha(self.alpha_stale_ms);
        self.feed.calc.set_alpha_override(ov);

        let decision = self.quoter.decide(
            &self.feed.calc,
            &QuoteInputs {
                now,
                now_ns: crate::shared::now_ms() as i64 * 1_000_000,
                mid,
                position: self.shared_pos.get(),
                position_known: self.shared_pos.age_ms() != u64::MAX,
                capital: self.derived.capital(),
                quota: self.derived.quota(),
                fallback_max_pos_usd: self.derived.max_pos_usd(),
            },
        );
        if let Some(max_pos_usd) = decision.max_pos_usd {
            self.derived.set_max_pos_usd(max_pos_usd);
        }
        if decision.position_changed {
            if let Some(notify) = &self.reconcile_notify {
                notify.notify_one();
            }
            tracing::warn!(
                "position changed to {:.8}; holding modify/cancel ops pending reconcile (creates keep flowing)",
                self.shared_pos.get()
            );
        }

        // Publish tracked client-ids for the reconcile poller's orphan check (on change only —
        // steady-state cycles skip the Vec + Arc allocation).
        if !self.quoter.om.tracked_ids_equal(&self.last_tracked) {
            let tracked = self.quoter.om.tracked_client_ids();
            self.tracked_ids.store(Arc::new(tracked.clone()));
            self.last_tracked = tracked;
        }

        if self.mode == Mode::Live {
            if let Some(batch) = decision.batch {
                let _ = self.ops_tx.send(batch);
            }
            return;
        }
        // Dry run: simulate the sender's optimistic bind with fake exchange ids so it
        // exercises the modify/cancel flow.
        let ops = decision.batch.unwrap_or_default();
        for op in &ops {
            let (side, level, client_order_id) = (op.side, op.level, op.client_order_id);
            self.quoter.om.apply_event(match op.action {
                OrderAction::Create | OrderAction::Modify => OrderEvent::BindLive {
                    side,
                    level,
                    client_order_id,
                    exchange_id: Some(op.exchange_id.unwrap_or(client_order_id)),
                    price: op.price,
                    size: op.size,
                },
                OrderAction::Cancel => OrderEvent::ClearLive { side, level, client_order_id },
            });
        }
        if let Some((b, a)) = decision.l0 {
            tracing::info!(
                "DRY-RUN vol={:.6} alpha={:.4} mid={:.4} L0_bid={:?} L0_ask={:?} ops={}",
                self.feed.calc.volatility(),
                self.feed.calc.alpha(),
                mid,
                b,
                a,
                ops.len()
            );
        }
    }
}

/// Subscription options for the public channels of one market.
pub(crate) fn market_data_options(config: &Config, market: &MarketConfig, channels: &[&str]) -> SubscribeOptions {
    let channels = channels.iter().map(|c| format!("{c}/{}", market.market_id)).collect();
    let mut opts = SubscribeOptions::new("market-data", channels);
    opts.recv_timeout = config.websocket.recv_timeout;
    opts.reconnect_base = config.websocket.reconnect_base_delay;
    opts.reconnect_max = config.websocket.reconnect_max_delay;
    opts.ping_interval = config.websocket.ping_interval;
    opts
}
