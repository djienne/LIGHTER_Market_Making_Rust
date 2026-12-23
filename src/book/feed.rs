//! The Lighter market feed: order book, continuity checks and the volatility/alpha signal.
//! Shared by the live bot and the simulator.

use crate::book::local_book::LocalBook;
use crate::lighter::messages::{OrderBookMsg, TickerMsg};
use crate::strategy::vol_obi::VolObiCalculator;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Ticker BBO older than this is ignored by the book-sanity cross-check.
const SANITY_TICKER_FRESH: Duration = Duration::from_secs(5);
/// Consecutive diverged book ticks before the sanity check forces a fresh snapshot.
const SANITY_STREAK_TRIP: u32 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Accept {
    /// In sequence: apply it.
    Apply,
    /// Stale, or waiting for a snapshot: drop it.
    Ignore,
    /// Updates were missed: a fresh snapshot was requested, stop quoting until it lands.
    Gap,
}

pub struct MarketFeed {
    pub book: LocalBook,
    pub calc: VolObiCalculator,
    /// Set true by the market-data WS `on_disconnect`; the next message discards the stale book +
    /// vol/OBI state (Python resets the calc on DISCONNECT, not on in-connection snapshots).
    pub reset_flag: Arc<AtomicBool>,
    /// Force-reconnect handle for the market-data WS: notified on a nonce gap or sanity
    /// divergence so the session drops and resubscribes for a fresh snapshot.
    pub reconnect: Arc<Notify>,
    /// Set on a detected gap/divergence: deltas are ignored (and quoting suppressed) until
    /// the next snapshot re-initializes the book — a diverged book must never price quotes.
    awaiting_resnapshot: bool,
    /// Per-message level scratch (reused; no per-tick allocation).
    bid_scratch: Vec<(f64, f64)>,
    ask_scratch: Vec<(f64, f64)>,
    /// Last Lighter ticker BBO (same market) for the book-sanity cross-check.
    ticker_bbo: Option<(f64, f64, Instant)>,
    sanity_streak: u32,
    /// Divergence threshold (bps) between book mid and ticker mid; <=0 disables the check.
    sanity_bps: f64,
}

impl MarketFeed {
    pub fn new(calc: VolObiCalculator, sanity_bps: f64) -> Self {
        Self {
            book: LocalBook::new(),
            calc,
            reset_flag: Arc::new(AtomicBool::new(false)),
            reconnect: Arc::new(Notify::new()),
            awaiting_resnapshot: false,
            bid_scratch: Vec::with_capacity(256),
            ask_scratch: Vec::with_capacity(256),
            ticker_bbo: None,
            sanity_streak: 0,
            sanity_bps,
        }
    }

    /// Same-market BBO, kept for the book-sanity cross-check.
    pub fn on_ticker(&mut self, msg: &TickerMsg, now: Instant) {
        if let (Some(b), Some(a)) = (msg.best_bid(), msg.best_ask()) {
            if b > 0.0 && a > b {
                self.ticker_bbo = Some((b, a, now));
            }
        }
    }

    /// Book can no longer be trusted (nonce gap / sanity divergence): force the WS session to
    /// reconnect for a fresh snapshot.
    fn request_resnapshot(&mut self) {
        self.awaiting_resnapshot = true;
        self.sanity_streak = 0;
        self.reconnect.notify_one();
    }

    /// Sequence checks, before the message touches the book.
    pub fn accept(&mut self, msg: &OrderBookMsg) -> Accept {
        // WS reconnected since the last message — discard stale book + vol/OBI state so the
        // upcoming snapshot is a fresh (re)initialization (Python resets the calc on DISCONNECT).
        if self.reset_flag.swap(false, Ordering::SeqCst) {
            self.book = LocalBook::new();
            self.calc.reset();
            self.awaiting_resnapshot = false;
            self.sanity_streak = 0;
        }
        if msg.is_snapshot() {
            // A fresh snapshot re-initializes a diverged book.
            self.awaiting_resnapshot = false;
            return Accept::Apply;
        }
        // Book flagged diverged: ignore deltas until the reconnect delivers a snapshot.
        if self.awaiting_resnapshot {
            return Accept::Ignore;
        }
        if self.book.initialized {
            // Offset stale-guard (secondary; offsets are NOT contiguous per Lighter docs).
            if let (Some(off), Some(last)) = (msg.effective_offset(), self.book.last_offset) {
                if off <= last {
                    return Accept::Ignore; // stale/out-of-order delta
                }
            }
            // Nonce continuity — the AUTHORITATIVE gap check (docs: current update's
            // begin_nonce must equal the previous update's nonce). A gap means missed
            // updates: the book is silently diverged and must be re-snapshotted.
            if let (Some(bn), Some(last)) = (msg.effective_begin_nonce(), self.book.last_nonce) {
                if bn != last {
                    tracing::warn!(
                        "order_book nonce gap: begin_nonce={bn} != last nonce={last} -> fresh snapshot"
                    );
                    self.request_resnapshot();
                    return Accept::Gap;
                }
            }
        }
        Accept::Apply
    }

    /// Apply an accepted message to the book.
    pub fn apply(&mut self, msg: &OrderBookMsg) {
        // Reused scratch buffers: levels are already f64 (parsed at deserialize time); this
        // copy is allocation-free in steady state (capacity retained across messages).
        self.bid_scratch.clear();
        self.bid_scratch
            .extend(msg.order_book.bids.iter().map(|l| (l.price, l.size)));
        self.ask_scratch.clear();
        self.ask_scratch
            .extend(msg.order_book.asks.iter().map(|l| (l.price, l.size)));
        // Reset the vol/OBI calc ONLY on the FIRST snapshot of a connection (book not yet
        // initialized) — NOT on in-connection server snapshot refreshes, which would wipe the
        // accumulated volatility/OBI windows and re-trigger warmup.
        if msg.is_snapshot() || !self.book.initialized {
            let was_initialized = self.book.initialized;
            self.book
                .apply_snapshot_scratch(&mut self.bid_scratch, &mut self.ask_scratch);
            if !was_initialized {
                self.calc.reset();
            }
        } else {
            self.book.apply_delta(&self.bid_scratch, &self.ask_scratch);
        }
        if let Some(off) = msg.effective_offset() {
            self.book.last_offset = Some(off);
        }
        if let Some(n) = msg.effective_nonce() {
            self.book.last_nonce = Some(n);
        }
    }

    /// True when the local book mid has diverged from the (fresh) ticker mid beyond the
    /// configured threshold for several consecutive ticks — a symptom of a corrupted book
    /// that nonce checking cannot catch (e.g. a bad snapshot). Requests a fresh snapshot.
    pub fn diverged(&mut self, mid: f64, now: Instant) -> bool {
        let Some((b, a, at)) = self.ticker_bbo else {
            return false;
        };
        let tmid = (b + a) * 0.5;
        if self.sanity_bps <= 0.0 || now.saturating_duration_since(at) > SANITY_TICKER_FRESH || tmid <= 0.0 {
            return false;
        }
        let dev_bps = ((mid - tmid).abs() / tmid) * 10_000.0;
        if dev_bps <= self.sanity_bps {
            self.sanity_streak = 0;
            return false;
        }
        self.sanity_streak += 1;
        if self.sanity_streak < SANITY_STREAK_TRIP {
            return false;
        }
        tracing::warn!(
            "book sanity: mid {:.4} vs ticker {:.4} diverged {:.1}bps for {} ticks -> fresh snapshot",
            mid,
            tmid,
            dev_bps,
            self.sanity_streak
        );
        self.request_resnapshot();
        true
    }

    /// Feed the volatility/alpha windows with the current book.
    pub fn sample(&mut self, now_ns: i64, mid: f64) {
        self.calc
            .on_book_update(now_ns, mid, &self.book.bids, &self.book.asks);
    }
}
