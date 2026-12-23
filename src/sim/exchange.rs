//! One paper account at a simulated Lighter exchange.
//!
//! Time is the EXCHANGE's own clock (microseconds, from the timestamps in its messages), never
//! this machine's. Delays are therefore those of the simulated server (Tokyo by default), wherever
//! the simulation runs: a decision made on a book the server would see at `t` reaches the
//! matching engine at `t + latency`.
//!
//! Fill model. Public trades carry a price, a size and an exact time; the book gives the size
//! shown at every price each 50 ms. An order joins the back of the size shown at its price.
//! Trades at that price use up the queue ahead, then fill it. A trade at a worse price means the
//! order was passed: it fills. Size that leaves without a trade was cancelled: a share of it
//! (`cancel_weight`) was ahead of us. That share is the one free parameter;
//! `sim::validate` measures it on real orders.
//!
//! Not simulated: random rejections (429, nonce errors), liquidation, latency jitter, and our own
//! effect on the market (orders are ~0.01 BTC; the validity of the paper result ends when they
//! are no longer small against the size at one price).

use crate::account::fill_accounting::FillAccounting;
use crate::book::local_book::LocalBook;
use crate::config::Config;
use crate::exec::order_manager::EPSILON;
use crate::exec::rate_limit::RateLimiter;
use crate::lighter::messages::RemoteOrder;
use crate::strategy::quoter::{QuoteInputs, Quoter};
use crate::strategy::vol_obi::VolObiCalculator;
use crate::types::{BatchOp, MarketConfig, OrderAction, OrderEvent, Side};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

const SECOND: i64 = 1_000_000;
/// Volume quota of a new account; creating or changing an order costs 1, cancelling is free.
const QUOTA_START: f64 = 1_000.0;
/// USD traded per quota point earned on BTC.
const QUOTA_USD: f64 = 2.0;
/// Without quota, one single transaction is free this often.
const QUOTA_FREE_SEND: i64 = 15 * SECOND;

/// The live sender's pause after such a refusal, while it checks its orders.
const REJECT_GRACE: i64 = 750_000;

/// One public trade.
#[derive(Debug, Clone, Copy)]
pub struct Print {
    pub nonce: i64,
    pub id: i64,
    pub time_us: i64,
    pub price: f64,
    pub size: f64,
    /// The resting order that was hit was an ask (the taker bought).
    pub maker_is_ask: bool,
    pub maker_order: i64,
}

/// The queue in front of one resting order.
#[derive(Debug, Clone, Copy)]
pub struct Queue {
    pub side: Side,
    pub price: f64,
    /// Our size still to fill.
    pub size: f64,
    /// Size of others that must trade or leave before us.
    pub ahead: f64,
    /// Size of others at this price in the last book, and what traded there since.
    level: f64,
    pub(super) traded: f64,
}

impl Queue {
    /// Join the back of the queue: `level` was shown by the last book, `traded` has traded since.
    pub fn join(side: Side, price: f64, size: f64, level: f64, traded: f64) -> Self {
        let ahead = (level - traded).max(0.0);
        Self { side, price, size, ahead, level, traded }
    }

    /// The size of ours that this trade fills; `left` of it is not yet taken by our better orders.
    pub fn on_print(&mut self, p: &Print, left: f64) -> f64 {
        if p.maker_is_ask != self.side.is_ask() {
            return 0.0;
        }
        let reached = if p.price == self.price {
            self.traded += p.size;
            let reached = p.size - self.ahead;
            self.ahead = (self.ahead - p.size).max(0.0);
            reached.max(0.0)
        } else if (p.price < self.price) == (self.side == Side::Buy) {
            self.ahead = 0.0; // traded beyond our price: everything here was taken first
            p.size
        } else {
            0.0
        };
        let filled = reached.min(self.size).min(left);
        self.size -= filled;
        filled
    }

    /// A new book shows `after` at our price.
    pub fn on_level(&mut self, after: f64, cancel_weight: f64) {
        let untraded = self.level - self.traded;
        let cancelled = untraded - after;
        if cancelled > 0.0 {
            self.ahead *= (1.0 - cancel_weight * cancelled / untraded).max(0.0);
        }
        // Whatever left, the queue ahead cannot exceed what is still shown.
        self.ahead = self.ahead.min(after);
        self.level = after;
        self.traded = 0.0;
    }
}

struct Resting {
    queue: Queue,
    client_id: i64,
    reduce_only: bool,
    /// Landed since the last book.
    fresh: bool,
    /// Opposite size at or through our price in the last book: it hits us only once.
    crossed: f64,
    /// Unknown to the bot at its last order check; cancelled at the second one.
    orphan: bool,
}

enum Notice {
    Order(OrderEvent),
    Fill { event: OrderEvent, position: f64 },
}

struct InFlight {
    ops: Vec<BatchOp>,
    lands_at: i64,
}

/// What one account runs with.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Spec {
    pub key: String,
    pub vol_to_half_spread: f64,
    pub skew: f64,
    pub c1_ticks: f64,
    /// From the decision to the order acting in the matching engine.
    pub latency_ms: f64,
    pub cancel_weight: f64,
    /// Runs the untouched live config.
    pub reference: bool,
}

/// Results since the account was opened; survives restarts.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Ledger {
    pub position: f64,
    pub entry_vwap: f64,
    /// Realized PnL net of fees, without funding.
    pub realized: f64,
    pub fees: f64,
    pub funding: f64,
    /// Distance between fill price and mid, earned at every fill.
    pub spread: f64,
    /// What the mid did in the 60 s after each fill, signed for our side.
    pub markout_60s: f64,
    pub fills: u64,
    pub volume_usd: f64,
    pub quota: f64,
    pub ops_sent: u64,
    pub post_only_rejects: u64,
    pub quota_rejects: u64,
    /// Batches refused for changing an order that had just filled.
    pub stale_rejects: u64,
    /// Time the sender waited for the rate limit or the quota, or was paused.
    pub throttled_s: f64,
    pub active_s: f64,
}

/// A simulated fill, reported to the runner.
#[derive(Debug, Clone, Copy)]
pub struct Fill {
    pub account: usize,
    pub time_us: i64,
    pub side: Side,
    pub price: f64,
    pub size: f64,
    pub mid: f64,
    pub position: f64,
}

/// Maps exchange time to the `Instant`s the live code works with.
#[derive(Clone, Copy)]
pub struct Clock {
    base: Instant,
    base_us: i64,
}

impl Clock {
    pub fn new(base_us: i64) -> Self {
        Self { base: Instant::now(), base_us }
    }
    pub fn at(&self, us: i64) -> Instant {
        self.base + Duration::from_micros((us - self.base_us).max(0) as u64)
    }
    fn us(&self, at: Instant) -> i64 {
        self.base_us + at.saturating_duration_since(self.base).as_micros() as i64
    }
}

pub struct Account {
    pub spec: Spec,
    pub ledger: Ledger,
    index: usize,
    capital: f64,
    leverage: f64,
    /// 10^decimals: prices are rebuilt as integer / scale, which gives the same f64 as the
    /// exchange's decimal text, so prices compare with `==`.
    price_scale: f64,
    latency: i64,
    notice_delay: i64,
    poll_interval: i64,
    max_live_orders: usize,
    max_rejects: u32,
    max_orphan_checks: u32,
    pause: i64,
    deadman: i64,

    clock: Clock,
    quoter: Quoter,
    rate: RateLimiter,
    books: FillAccounting,
    resting: Vec<Resting>,
    /// Newest batch the sender has not picked up (a newer one replaces it, as in live).
    mailbox: Option<Vec<BatchOp>>,
    in_flight: Option<InFlight>,
    sender_free_at: i64,
    /// (visible to the bot at, what), in time order.
    notices: Vec<(i64, Notice)>,
    seen_position: f64,
    seen_quota: Option<i64>,
    free_send_at: i64,
    rejects: u32,
    /// Order checks in a row that found an order the bot does not know.
    orphan_checks: u32,
    paused_until: i64,
    /// Since when batches are dropped instead of sent.
    blocked_since: Option<i64>,
    next_poll: i64,
    last_tick: i64,
    last_book: i64,
}

impl Account {
    pub fn new(
        index: usize,
        spec: Spec,
        config: &Config,
        market: &MarketConfig,
        capital: f64,
        notice_delay: i64,
        clock: Clock,
        ledger: Option<Ledger>,
    ) -> Self {
        let mut config = config.clone();
        let t = &mut config.trading;
        t.vol_obi.vol_to_half_spread = spec.vol_to_half_spread;
        t.vol_obi.skew = spec.skew;
        t.vol_obi.c1_ticks = spec.c1_ticks;
        let ledger = ledger.unwrap_or(Ledger { quota: QUOTA_START, ..Default::default() });
        let base_amount = if t.base_amount > 0.0 { t.base_amount } else { market.min_base_amount };
        let s = &config.safety;
        let us = |seconds: f64| (seconds * SECOND as f64) as i64;
        let poll_interval = us(s.stale_order_poller_interval_sec.max(1.0));
        Self {
            index,
            capital,
            leverage: config.trading.leverage.max(1) as f64,
            price_scale: 10f64.powi(market.price_decimals as i32),
            latency: (spec.latency_ms * 1000.0) as i64,
            notice_delay,
            poll_interval,
            max_live_orders: s.max_live_orders_per_market.max(1),
            max_rejects: s.max_consecutive_order_rejections.max(1),
            max_orphan_checks: s.stale_order_debounce_count.max(1),
            pause: us(s.circuit_breaker_cooldown_sec),
            deadman: us(s.md_deadman_sec.max(1.0)),
            clock,
            quoter: Quoter::new(market.clone(), &config, base_amount, true),
            rate: RateLimiter::new(
                config.trading.default_quote_update_threshold_bps,
                config.performance.rate_limit_send_interval,
            ),
            books: FillAccounting::from_snapshot(
                config.trading.maker_fee_rate,
                ledger.position,
                ledger.entry_vwap,
                ledger.realized,
            ),
            resting: Vec::new(),
            mailbox: None,
            in_flight: None,
            sender_free_at: 0,
            notices: Vec::new(),
            seen_position: ledger.position,
            seen_quota: None,
            free_send_at: 0,
            rejects: 0,
            orphan_checks: 0,
            paused_until: 0,
            blocked_since: None,
            next_poll: 0,
            last_tick: 0,
            last_book: 0,
            spec,
            ledger,
        }
    }

    pub fn equity(&self, mid: f64) -> f64 {
        let l = &self.ledger;
        self.capital + l.realized + l.funding + l.position * (mid - l.entry_vwap)
    }

    pub fn resting_orders(&self) -> usize {
        self.resting.len()
    }

    /// Everything between two books: trades in time order, with our orders landing among them.
    /// `book` is the last book before the trades, `end` the time of the next one.
    pub fn trade_through(&mut self, prints: &[Print], book: &LocalBook, end: i64, fills: &mut Vec<Fill>) {
        // Without market data the live safety switch pulls all orders, and pauses again and again
        // until the data is back.
        let limit = if self.last_book > 0 { self.last_book + self.deadman } else { i64::MAX };
        for (i, p) in prints.iter().enumerate().take_while(|(_, p)| p.time_us <= limit) {
            self.land_until(p.time_us, &prints[..i], book);
            let mut left = p.size;
            for k in 0..self.resting.len() {
                let size = self.resting[k].queue.on_print(p, left);
                if size > 0.0 {
                    left -= size;
                    self.fill(k, size, p.time_us, book, fills);
                }
            }
            self.resting.retain(|o| o.queue.size > EPSILON);
        }
        self.land_until(end.min(limit), prints, book);
        if end > limit {
            self.pull_and_pause(limit);
            self.paused_until += (end - limit) / self.pause.max(1) * self.pause;
        }
    }

    /// The next book is in: update the queues, and settle orders it has crossed.
    pub fn on_book(&mut self, book: &LocalBook, now: i64, fills: &mut Vec<Fill>) {
        self.last_book = now;
        let mut taken = [0.0; 2]; // by our better orders, per side
        for k in 0..self.resting.len() {
            let q = &mut self.resting[k].queue;
            let (own, other) = match q.side {
                Side::Buy => (&book.bids, &book.asks),
                Side::Sell => (&book.asks, &book.bids),
            };
            q.on_level(own.size_at(q.price), self.spec.cancel_weight);
            let crossing = match q.side {
                Side::Buy if book.best_ask().is_some_and(|a| a <= q.price) => other.sum_sizes_to(q.price),
                Side::Sell if book.best_bid().is_some_and(|b| b >= q.price) => other.sum_sizes_from(q.price),
                _ => 0.0,
            };
            if crossing > 0.0 {
                if self.resting[k].fresh {
                    // It landed on a price that had already gone: post-only, so cancelled.
                    self.ledger.post_only_rejects += 1;
                    self.resting[k].queue.size = 0.0;
                } else {
                    // An opposite order now rests at our price: it would have hit us.
                    let o = &mut self.resting[k];
                    let taken = &mut taken[o.queue.side.is_ask() as usize];
                    let size = (crossing - o.crossed - *taken).clamp(0.0, o.queue.size);
                    if size > 0.0 {
                        *taken += size;
                        o.queue.size -= size;
                        self.fill(k, size, now, book, fills);
                    }
                }
            }
            self.resting[k].crossed = crossing;
            self.resting[k].fresh = false;
        }
        self.resting.retain(|o| o.queue.size > EPSILON);
    }

    /// The bot's turn: news, order check, decision, sending.
    pub fn tick(&mut self, now: i64, mid: f64, calc: &VolObiCalculator) {
        let instant = self.clock.at(now);
        if self.last_tick > 0 {
            self.ledger.active_s += (now - self.last_tick).clamp(0, 10 * SECOND) as f64 / SECOND as f64;
        }
        self.last_tick = now;
        self.quoter.started.get_or_insert(instant);
        self.quoter.om.now = instant;

        if self.notices.first().is_some_and(|(at, _)| *at <= now) {
            let due = self.notices.partition_point(|(at, _)| *at <= now);
            for (_, notice) in self.notices.drain(..due) {
                match notice {
                    Notice::Order(event) => self.quoter.om.apply_event(event),
                    Notice::Fill { event, position } => {
                        self.quoter.om.apply_event(event);
                        self.seen_position = position;
                    }
                }
            }
        }
        if now >= self.next_poll {
            self.check_orders(now);
        }
        self.pick_up(now);
        if !self.quoter.due(instant) {
            return;
        }

        // `available_balance`: equity minus the margin of the position. ponytail: margin held by
        // resting orders is not deducted (undocumented); if live shows it is, orders are smaller.
        let capital = self.equity(mid) - self.ledger.position.abs() * mid / self.leverage;
        let decision = self.quoter.decide(
            calc,
            &QuoteInputs {
                now: instant,
                now_ns: now * 1000,
                mid,
                position: self.seen_position,
                position_known: true,
                capital,
                quota: self.seen_quota,
                fallback_max_pos_usd: 0.0,
            },
        );
        if decision.position_changed {
            self.next_poll = self.next_poll.min(now + self.latency);
        }
        if let Some(batch) = decision.batch {
            self.mailbox = Some(batch);
            self.pick_up(now);
        }
    }

    pub fn on_funding(&mut self, mark_price: f64, rate: f64) {
        self.ledger.funding -= self.ledger.position * mark_price * rate;
    }

    /// The 3 s REST check: the full list of resting orders goes to the bot's order manager.
    fn check_orders(&mut self, now: i64) {
        // Spread the accounts' first checks over one interval.
        self.next_poll = if self.next_poll == 0 {
            now + self.poll_interval * (self.index as i64 % 60) / 60
        } else {
            now + self.latency + self.poll_interval
        };
        let orders: Vec<RemoteOrder> = self
            .resting
            .iter()
            .map(|o| RemoteOrder {
                client_order_index: Some(o.client_id),
                order_index: Some(o.client_id),
                is_ask: Some(o.queue.side.is_ask()),
                price: Some(o.queue.price.to_string()),
                remaining_base_amount: Some(o.queue.size.to_string()),
                ..Default::default()
            })
            .collect();
        if orders.len() > self.max_live_orders {
            self.pull_and_pause(now);
        }
        let tracked = self.quoter.om.tracked_client_ids();
        let mut orphans = false;
        self.resting.retain_mut(|o| {
            let unknown = !tracked.contains(&o.client_id);
            let cancel = unknown && o.orphan;
            o.orphan = unknown;
            orphans |= unknown;
            !cancel
        });
        self.orphan_checks = if orphans { self.orphan_checks + 1 } else { 0 };
        if self.orphan_checks >= self.max_orphan_checks {
            self.paused_until = self.paused_until.max(now + self.pause);
        }
        self.quoter.om.process_reconcile(&orders);
    }

    /// Cancel everything, a batch on its way included.
    fn pull_and_pause(&mut self, now: i64) {
        self.resting.clear();
        if let Some(batch) = self.in_flight.take() {
            self.release_creates(&batch.ops, now);
        }
        self.paused_until = self.paused_until.max(now + self.pause);
    }

    /// The answer to every batch carries the quota, which paces the next one.
    fn see_quota(&mut self, quota: i64) {
        self.seen_quota = Some(quota);
        self.rate.set_quota(Some(quota));
    }

    fn notify(&mut self, at: i64, notice: Notice) {
        let i = self.notices.partition_point(|(t, _)| *t <= at);
        self.notices.insert(i, (at, notice));
    }

    /// Unsent creates free their slots so the bot tries again.
    fn release_creates(&mut self, ops: &[BatchOp], at: i64) {
        for op in ops.iter().filter(|op| op.action == OrderAction::Create) {
            let (side, level, client_order_id) = (op.side, op.level, op.client_order_id);
            self.notify(at, Notice::Order(OrderEvent::ClearLive { side, level, client_order_id }));
        }
    }

    /// The sender: one batch at a time, through the live rate limiter.
    fn pick_up(&mut self, now: i64) {
        if self.in_flight.is_some() || now < self.sender_free_at {
            return;
        }
        let Some(ops) = self.mailbox.take().filter(|ops| !ops.is_empty()) else {
            return;
        };
        let cancel_only = ops.iter().all(|op| op.action == OrderAction::Cancel);
        let slot = if now < self.paused_until && !cancel_only {
            None
        } else {
            self.rate.next_send_at(ops.len(), cancel_only, self.clock.at(now))
        };
        match slot {
            None => {
                self.blocked_since.get_or_insert(now);
                self.release_creates(&ops, now);
            }
            Some(at) => {
                let send = self.clock.us(at).max(now);
                let since = self.blocked_since.take().unwrap_or(now);
                self.ledger.throttled_s += (send - since) as f64 / SECOND as f64;
                self.in_flight = Some(InFlight { ops, lands_at: send + self.latency });
            }
        }
    }

    fn land_until(&mut self, time: i64, traded: &[Print], book: &LocalBook) {
        while let Some(batch) = self.in_flight.take() {
            if batch.lands_at > time {
                self.in_flight = Some(batch);
                return;
            }
            self.land(&batch.ops, batch.lands_at, traded, book);
            self.pick_up(batch.lands_at);
        }
    }

    /// A batch reaches the matching engine, and its answer the bot: with all delay booked on the
    /// way out, both happen at the same time.
    fn land(&mut self, ops: &[BatchOp], at: i64, traded: &[Print], book: &LocalBook) {
        self.rate.record_ops_sent_at(ops.len(), self.clock.at(at));
        // The gateway refuses a whole batch when it changes an order that just filled.
        let gone = |op: &BatchOp| !self.resting.iter().any(|o| o.client_id == op.client_order_id);
        if ops.iter().any(|op| op.action == OrderAction::Modify && gone(op)) {
            self.ledger.stale_rejects += 1;
            self.reject(ops, at);
            self.sender_free_at = at + REJECT_GRACE;
            self.next_poll = self.next_poll.min(at + self.latency);
            return;
        }
        let cost = ops.iter().filter(|op| op.action != OrderAction::Cancel).count() as f64;
        if self.ledger.quota >= cost {
            self.ledger.quota -= cost;
        } else if ops.len() == 1 && self.ledger.quota < 1.0 && at >= self.free_send_at {
            self.free_send_at = at + QUOTA_FREE_SEND;
        } else {
            self.ledger.quota_rejects += 1;
            self.see_quota(0);
            self.reject(ops, at);
            return;
        }
        self.rejects = 0;
        self.ledger.ops_sent += ops.len() as u64;
        self.see_quota(self.ledger.quota as i64);

        for op in ops {
            let (side, level, client_order_id) = (op.side, op.level, op.client_order_id);
            let known = self.resting.iter().position(|o| o.client_id == client_order_id);
            if op.action == OrderAction::Cancel {
                if let Some(k) = known {
                    self.resting.remove(k);
                }
                self.notify(at, Notice::Order(OrderEvent::ClearLive { side, level, client_order_id }));
                continue;
            }
            // The gateway accepts the transaction; the matching engine may still refuse the order,
            // and the bot finds out only at its next order check. A change also loses the place in
            // the queue (undocumented; the pessimistic reading), but not its reduce-only flag: the
            // signed change has no field for it.
            let reduce_only = known.map_or(op.reduce_only, |k| self.resting.remove(k).reduce_only);
            self.place(op, reduce_only, traded, book);
            self.notify(
                at,
                Notice::Order(OrderEvent::BindLive {
                    side,
                    level,
                    client_order_id,
                    exchange_id: op.exchange_id,
                    price: op.price,
                    size: op.size,
                }),
            );
            if op.action == OrderAction::Create {
                let event = OrderEvent::IdResolved { client_order_id, exchange_id: client_order_id };
                self.notify(at + self.notice_delay, Notice::Order(event));
            }
        }
    }

    fn reject(&mut self, ops: &[BatchOp], at: i64) {
        self.release_creates(ops, at);
        self.rejects += 1;
        if self.rejects >= self.max_rejects {
            self.rejects = 0;
            self.pull_and_pause(at);
        }
    }

    fn place(&mut self, op: &BatchOp, reduce_only: bool, traded: &[Print], book: &LocalBook) {
        let price = (op.price * self.price_scale).round() / self.price_scale;
        let (own, crosses) = match op.side {
            Side::Buy => (&book.bids, book.best_ask().is_some_and(|a| a <= price)),
            Side::Sell => (&book.asks, book.best_bid().is_some_and(|b| b >= price)),
        };
        // The last trade on the other side is newer than the book.
        let hit = traded.iter().rev().find(|p| p.maker_is_ask != op.side.is_ask());
        let passed = hit.is_some_and(|p| if op.side == Side::Buy { p.price <= price } else { p.price >= price });
        if crosses || passed {
            self.ledger.post_only_rejects += 1;
            return;
        }
        let traded = traded
            .iter()
            .filter(|p| p.price == price && p.maker_is_ask == op.side.is_ask())
            .map(|p| p.size)
            .sum();
        self.resting.push(Resting {
            queue: Queue::join(op.side, price, op.size, own.size_at(price), traded),
            client_id: op.client_order_id,
            reduce_only,
            fresh: true,
            crossed: 0.0,
            orphan: false,
        });
        // Best price first: a trade reaches that order before the others.
        let depth = |o: &Resting| if o.queue.side == Side::Buy { -o.queue.price } else { o.queue.price };
        self.resting.sort_by(|a, b| depth(a).total_cmp(&depth(b)));
    }

    /// Book a fill of `size`, which `on_print`/`on_book` already took off the order.
    fn fill(&mut self, k: usize, size: f64, time_us: i64, book: &LocalBook, fills: &mut Vec<Fill>) {
        let order = &mut self.resting[k];
        order.fresh = false; // it did rest
        let (side, price) = (order.queue.side, order.queue.price);
        let sign = if side == Side::Buy { 1.0 } else { -1.0 };
        let mut size = size;
        if order.reduce_only {
            // Never past flat; the exchange cancels the rest.
            let open = (-sign * self.ledger.position).max(0.0);
            if size >= open {
                size = open;
                order.queue.size = 0.0;
            }
            if size <= EPSILON {
                return;
            }
        }
        let event = OrderEvent::Fill { client_order_id: order.client_id, filled_size: size };
        let mid = book.mid().unwrap_or(price);
        let result = self.books.apply(side, price, size);
        let l = &mut self.ledger;
        l.position = result.position_after;
        l.entry_vwap = result.entry_vwap_after;
        l.realized = result.realized_cumulative;
        l.fees += result.fee_usd;
        l.spread += sign * (mid - price) * size;
        l.fills += 1;
        l.volume_usd += price * size;
        l.quota += price * size / QUOTA_USD;
        let position = l.position;
        self.notify(time_us + self.notice_delay, Notice::Fill { event, position });
        fills.push(Fill { account: self.index, time_us, side, price, size, mid, position });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: i64 = 1_798_000_000 * SECOND;
    const MS: i64 = 1_000;

    fn print(at: i64, price: f64, size: f64, maker_is_ask: bool) -> Print {
        Print { nonce: 0, id: 0, time_us: at, price, size, maker_is_ask, maker_order: 0 }
    }

    fn book(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> LocalBook {
        let mut b = LocalBook::new();
        b.apply_snapshot(bids.to_vec(), asks.to_vec());
        b
    }

    /// 100.0 bid / 100.1 ask, 1 BTC shown at each of our prices.
    fn market() -> LocalBook {
        book(&[(99.0, 1.0), (99.5, 1.0), (100.0, 1.0)], &[(100.1, 1.0), (101.0, 1.0)])
    }

    fn account(latency_ms: f64) -> Account {
        let spec = Spec {
            key: "test".into(),
            vol_to_half_spread: 60.0,
            skew: 0.1,
            c1_ticks: 40.0,
            latency_ms,
            cancel_weight: 0.0,
            reference: false,
        };
        let config: Config = serde_json::from_str(
            r#"{"trading":{"leverage":2,"levels_per_side":2,"maker_fee_rate":0.00004}}"#,
        )
        .unwrap();
        let m = MarketConfig {
            market_id: 1,
            symbol: "BTC".into(),
            price_tick: 0.1,
            amount_tick: 0.00001,
            min_base_amount: 0.0002,
            min_quote_amount: 10.0,
            price_decimals: 1,
            size_decimals: 5,
        };
        Account::new(0, spec, &config, &m, 1000.0, 0, Clock::new(T0), None)
    }

    fn op(action: OrderAction, side: Side, price: f64, size: f64, id: i64) -> BatchOp {
        BatchOp { side, level: 0, action, price, size, client_order_id: id, exchange_id: Some(id), reduce_only: false }
    }

    fn send(a: &mut Account, now: i64, ops: Vec<BatchOp>) {
        a.mailbox = Some(ops);
        a.pick_up(now);
    }

    #[test]
    fn trades_use_up_the_queue_before_filling_us() {
        let mut q = Queue::join(Side::Buy, 99.0, 0.5, 1.0, 0.0);
        assert_eq!(q.on_print(&print(0, 99.0, 0.6, false), 0.6), 0.0);
        assert_eq!(q.on_print(&print(0, 99.0, 0.6, true), 0.6), 0.0, "the other side of the book");
        assert_eq!(q.on_print(&print(0, 99.1, 5.0, false), 5.0), 0.0, "a better price than ours");
        assert!((q.on_print(&print(0, 99.0, 0.6, false), 0.6) - 0.2).abs() < 1e-12);
        // A trade below our bid: everything at our price went first.
        let mut q = Queue::join(Side::Buy, 99.0, 0.5, 10.0, 0.0);
        assert_eq!(q.on_print(&print(0, 98.9, 0.3, false), 0.3), 0.3);
        assert_eq!(q.on_print(&print(0, 98.9, 0.3, false), 0.3), 0.2);
        let mut q = Queue::join(Side::Sell, 101.0, 0.5, 10.0, 0.0);
        assert_eq!(q.on_print(&print(0, 101.1, 9.0, true), 9.0), 0.5);
    }

    #[test]
    fn cancelled_size_moves_us_up_by_its_weight() {
        // 1.0 ahead, then 3.0 joins behind; 1.0 trades and 1.0 of the remaining 3.0 is cancelled.
        for (weight, ahead) in [(0.0, 0.5), (1.0, 0.5 * (1.0 - 1.0 / 3.5))] {
            let mut q = Queue::join(Side::Buy, 99.0, 0.5, 1.0, 0.0);
            q.on_level(4.0, weight);
            assert_eq!(q.ahead, 1.0, "new orders join behind us");
            q.on_print(&print(0, 99.0, 0.5, false), 0.5);
            q.on_level(2.5, weight);
            assert!((q.ahead - ahead).abs() < 1e-12, "weight {weight}: {}", q.ahead);
        }
        let mut q = Queue::join(Side::Buy, 99.0, 0.5, 4.0, 0.0);
        q.on_level(0.3, 0.0);
        assert_eq!(q.ahead, 0.3, "never more than is shown");
    }

    #[test]
    fn an_order_acts_only_after_its_delay() {
        let (m, mut fills) = (market(), Vec::new());
        let mut a = account(100.0);
        send(&mut a, T0, vec![op(OrderAction::Create, Side::Buy, 99.5, 0.01, 1)]);
        // Before it lands a sweep passes unnoticed; after it, the queue left at 99.5 is 0.4.
        let sweep = [print(T0 + 50 * MS, 99.0, 9.0, false), print(T0 + 60 * MS, 99.5, 0.6, false)];
        a.trade_through(&sweep, &m, T0 + 150 * MS, &mut fills);
        assert!(fills.is_empty());
        assert!((a.resting[0].queue.ahead - 0.4).abs() < 1e-12);
        // The cancel is on its way: the order can still fill until it lands.
        send(&mut a, T0 + 900 * MS, vec![op(OrderAction::Cancel, Side::Buy, 0.0, 0.0, 1)]);
        let late = [print(T0 + 950 * MS, 99.0, 0.004, false), print(T0 + 1050 * MS, 99.0, 1.0, false)];
        a.trade_through(&late, &m, T0 + 1100 * MS, &mut fills);
        assert_eq!(fills.len(), 1);
        assert!((fills[0].size - 0.004).abs() < 1e-12);
        assert!(a.resting.is_empty());
    }

    #[test]
    fn post_only_orders_that_would_cross_never_rest() {
        let (m, mut fills) = (market(), Vec::new());
        let mut a = account(10.0);
        send(&mut a, T0, vec![op(OrderAction::Create, Side::Buy, 100.1, 0.01, 1)]);
        a.trade_through(&[], &m, T0 + 50 * MS, &mut fills);
        assert_eq!((a.resting.len(), a.ledger.post_only_rejects), (0, 1));
        // The price fell between two books, before the order landed.
        send(&mut a, T0 + SECOND, vec![op(OrderAction::Create, Side::Buy, 100.0, 0.01, 2)]);
        a.trade_through(&[], &m, T0 + 2 * SECOND, &mut fills);
        a.on_book(&book(&[(99.0, 1.0)], &[(99.9, 1.0)]), T0 + 2 * SECOND, &mut fills);
        assert_eq!((a.resting.len(), a.ledger.post_only_rejects, fills.len()), (0, 2, 0));
        // An order that was already resting is hit instead.
        send(&mut a, T0 + 3 * SECOND, vec![op(OrderAction::Create, Side::Buy, 99.5, 0.01, 3)]);
        a.trade_through(&[], &m, T0 + 4 * SECOND, &mut fills);
        a.on_book(&m, T0 + 4 * SECOND, &mut fills);
        a.on_book(&book(&[(99.0, 1.0)], &[(99.5, 1.0)]), T0 + 5 * SECOND, &mut fills);
        assert_eq!((a.resting.len(), fills.len()), (0, 1));
    }

    #[test]
    fn a_change_goes_to_the_back_and_a_stale_one_is_refused() {
        let (m, mut fills) = (market(), Vec::new());
        let mut a = account(10.0);
        send(&mut a, T0, vec![op(OrderAction::Create, Side::Buy, 99.5, 0.01, 1)]);
        a.trade_through(&[print(T0 + 20 * MS, 99.5, 0.9, false)], &m, T0 + 50 * MS, &mut fills);
        assert!(a.resting[0].queue.ahead < 0.11);
        a.on_book(&m, T0 + 50 * MS, &mut fills);
        send(&mut a, T0 + SECOND, vec![op(OrderAction::Modify, Side::Buy, 99.5, 0.02, 1)]);
        a.trade_through(&[], &m, T0 + 2 * SECOND, &mut fills);
        assert_eq!((a.resting[0].queue.ahead, a.resting[0].queue.size), (1.0, 0.02));
        assert_eq!(a.ledger.quota, QUOTA_START - 2.0);
        // Filled while the next change is on its way.
        send(&mut a, T0 + 3 * SECOND, vec![op(OrderAction::Modify, Side::Buy, 99.0, 0.02, 1)]);
        a.trade_through(&[print(T0 + 3 * SECOND + MS, 99.4, 1.0, false)], &m, T0 + 4 * SECOND, &mut fills);
        assert_eq!((a.resting.len(), a.ledger.stale_rejects, fills.len()), (0, 1, 1));
        assert!(a.sender_free_at > T0 + 3 * SECOND + REJECT_GRACE);
    }

    #[test]
    fn without_quota_only_one_free_send_every_15_seconds() {
        let (m, mut fills) = (market(), Vec::new());
        let mut a = account(10.0);
        a.ledger.quota = 0.0;
        let create = |id| op(OrderAction::Create, Side::Buy, 99.5, 0.01, id);
        send(&mut a, T0, vec![create(1), create(2)]);
        a.trade_through(&[], &m, T0 + SECOND, &mut fills);
        assert_eq!((a.resting.len(), a.ledger.quota_rejects), (0, 1));
        send(&mut a, T0 + 20 * SECOND, vec![create(3)]);
        a.trade_through(&[], &m, T0 + 21 * SECOND, &mut fills);
        assert_eq!(a.resting.len(), 1);
        // Trading earns quota back.
        a.trade_through(&[print(T0 + 22 * SECOND, 99.0, 1.0, false)], &m, T0 + 23 * SECOND, &mut fills);
        assert!((a.ledger.quota - 99.5 * 0.01 / QUOTA_USD).abs() < 1e-9);
    }

    #[test]
    fn money_adds_up() {
        let (m, mut fills) = (market(), Vec::new());
        let mut a = account(0.0);
        let mut cash = 0.0;
        let paid = |fills: &mut Vec<Fill>| -> f64 {
            fills
                .drain(..)
                .map(|f| f.price * f.size * (if f.side == Side::Buy { -1.0 } else { 1.0 } - 0.00004))
                .sum()
        };
        send(&mut a, T0, vec![op(OrderAction::Create, Side::Buy, 99.5, 0.3, 1)]);
        a.trade_through(&[print(T0 + MS, 99.0, 1.0, false)], &m, T0 + SECOND, &mut fills);
        cash += paid(&mut fills);
        a.on_funding(100.0, 0.001);
        assert!((a.ledger.funding + 0.3 * 100.0 * 0.001).abs() < 1e-12, "longs pay a positive rate");
        // A reduce-only order larger than the position stops at flat.
        let mut exit = op(OrderAction::Create, Side::Sell, 101.0, 0.5, 2);
        exit.reduce_only = true;
        send(&mut a, T0 + 2 * SECOND, vec![exit]);
        a.trade_through(&[print(T0 + 3 * SECOND, 102.0, 0.1, true)], &m, T0 + 4 * SECOND, &mut fills);
        cash += paid(&mut fills);
        assert!((a.ledger.position - 0.2).abs() < 1e-12);
        let mark = 100.05;
        assert!((a.equity(mark) - (1000.0 + cash + a.ledger.funding + 0.2 * mark)).abs() < 1e-9);
        a.trade_through(&[print(T0 + 5 * SECOND, 102.0, 1.0, true)], &m, T0 + 6 * SECOND, &mut fills);
        cash += paid(&mut fills);
        assert_eq!((a.ledger.position.abs() < 1e-12, a.resting.len()), (true, 0));
        assert!((a.equity(mark) - (1000.0 + cash + a.ledger.funding)).abs() < 1e-9);
        assert!((a.ledger.spread - (0.3 * 0.55 + 0.3 * 0.95)).abs() < 1e-9);
    }

    #[test]
    fn silence_beyond_the_limit_pulls_the_orders() {
        let (m, mut fills) = (market(), Vec::new());
        let mut a = account(10.0);
        let sweep = |s: i64| [print(T0 + s * SECOND, 99.0, 0.004, false)];
        send(&mut a, T0, vec![op(OrderAction::Create, Side::Buy, 99.5, 0.01, 1)]);
        a.trade_through(&[], &m, T0 + SECOND, &mut fills);
        a.on_book(&m, T0 + SECOND, &mut fills);
        // The default limit is 10 s: a trade 9 s later fills, one after 11 s finds nothing.
        a.trade_through(&sweep(10), &m, T0 + 10 * SECOND, &mut fills);
        assert_eq!((a.resting.len(), fills.len()), (1, 1));
        a.trade_through(&sweep(12), &m, T0 + 80 * SECOND, &mut fills);
        assert_eq!((a.resting.len(), fills.len()), (0, 1));
        // Paused at 11 s and again at 71 s, for 60 s each.
        assert_eq!(a.paused_until, T0 + 131 * SECOND);
        send(&mut a, T0 + 81 * SECOND, vec![op(OrderAction::Create, Side::Buy, 99.5, 0.01, 2)]);
        assert!(a.in_flight.is_none(), "paused");
        send(&mut a, T0 + 131 * SECOND, vec![op(OrderAction::Create, Side::Buy, 99.5, 0.01, 3)]);
        assert!(a.in_flight.is_some() && (a.ledger.throttled_s - 50.0).abs() < 1e-6);
    }

    #[test]
    fn market_size_fills_us_only_once() {
        let (m, mut fills) = (market(), Vec::new());
        let mut a = account(10.0);
        let two = [op(OrderAction::Create, Side::Buy, 99.0, 0.01, 1), op(OrderAction::Create, Side::Buy, 99.5, 0.01, 2)];
        send(&mut a, T0, two.to_vec());
        a.trade_through(&[], &m, T0 + SECOND, &mut fills);
        a.on_book(&m, T0 + SECOND, &mut fills);
        // 0.012 trades below both bids: the better one is filled first.
        a.trade_through(&[print(T0 + 2 * SECOND, 98.0, 0.012, false)], &m, T0 + 3 * SECOND, &mut fills);
        assert_eq!(fills.iter().map(|f| f.price).collect::<Vec<_>>(), [99.5, 99.0]);
        assert!((fills[0].size - 0.01).abs() < 1e-12 && (fills[1].size - 0.002).abs() < 1e-12);
        // An ask of 0.003 stays at our price for several books: it hits us once.
        let crossed = book(&[(98.0, 1.0)], &[(99.0, 0.003)]);
        for i in 4..8 {
            a.on_book(&crossed, T0 + i * SECOND, &mut fills);
        }
        assert!((fills.len(), a.resting.len()) == (3, 1) && (fills[2].size - 0.003).abs() < 1e-12);
    }

    #[test]
    fn a_price_passed_by_a_trade_is_refused_and_a_change_keeps_its_flag() {
        let (m, mut fills) = (market(), Vec::new());
        let mut a = account(10.0);
        // Someone bought at 99.4 before our bid of 99.5 arrived: asks were already below it.
        send(&mut a, T0, vec![op(OrderAction::Create, Side::Buy, 99.5, 0.01, 1)]);
        a.trade_through(&[print(T0 + 5 * MS, 99.4, 0.1, true)], &m, T0 + 50 * MS, &mut fills);
        assert_eq!((a.resting.len(), a.ledger.post_only_rejects), (0, 1));
        send(&mut a, T0 + SECOND, vec![op(OrderAction::Create, Side::Buy, 99.5, 0.01, 2)]);
        a.trade_through(&[], &m, T0 + 2 * SECOND, &mut fills);
        let mut change = op(OrderAction::Modify, Side::Buy, 99.0, 0.01, 2);
        change.reduce_only = true;
        send(&mut a, T0 + 3 * SECOND, vec![change]);
        a.trade_through(&[], &m, T0 + 4 * SECOND, &mut fills);
        assert!(a.resting[0].queue.price == 99.0 && !a.resting[0].reduce_only);
    }
}
