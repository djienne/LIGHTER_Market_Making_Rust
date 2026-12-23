//! The quoting decision: position and capital in, order operations out.
//!
//! The live bot and every simulated account of `sim` run THIS code, so a paper result is about
//! the bot that would trade. It reads no clock and no shared state: the caller passes both in,
//! which lets the simulator run on the exchange's time instead of this machine's.

use crate::config::{Config, InventoryExitBias};
use crate::exec::order_manager::OrderManager;
use crate::exec::rate_limit::quota_adaptive_threshold_bps;
use crate::strategy::quotes::{
    apply_inventory_exit_bias, apply_quality_spread_multiplier, build_quote_levels,
    fallback_reduce_only, normalize_live_order_size, spread_factors, Level, EPSILON,
};
use crate::strategy::vol_obi::{QuoteParams, VolObiCalculator};
use crate::types::{BatchOp, MarketConfig};
use crate::util::dynamic_max_position;
use std::time::{Duration, Instant};

pub struct QuoteInputs {
    pub now: Instant,
    /// Wall-clock ns, the seed of client order ids.
    pub now_ns: i64,
    pub mid: f64,
    pub position: f64,
    /// False until the account feed has delivered a position.
    pub position_known: bool,
    pub capital: f64,
    pub quota: Option<i64>,
    /// Position limit while capital is unknown (dry run without an account).
    pub fallback_max_pos_usd: f64,
}

#[derive(Default)]
pub struct Decision {
    /// Batch for the sender. An EMPTY batch withdraws one still waiting there; `None` leaves it.
    pub batch: Option<Vec<BatchOp>>,
    /// Innermost quote, when a ladder was built.
    pub l0: Option<Level>,
    /// Position limit derived from capital, when capital is known.
    pub max_pos_usd: Option<f64>,
    /// The position moved since the last decision: reconcile soon.
    pub position_changed: bool,
}

pub struct Quoter {
    pub om: OrderManager,
    market: MarketConfig,
    params: QuoteParams,
    base_amount: f64,
    num_levels: usize,
    factors: Vec<f64>,
    fallback_bps: f64,
    min_loop_interval: f64,
    adverse_threshold_bps: f64,
    /// Base requote threshold (bps) from config; widened under quota pressure each cycle
    /// (Python `_adaptive_threshold_bps`). A modify is suppressed unless the price moves more.
    quote_threshold_bps: f64,
    inv_bias: InventoryExitBias,
    /// Per-order size as a fraction of capital (Python `CAPITAL_USAGE_PERCENT`); drives the
    /// capital-derived dynamic base size in live mode.
    capital_usage_percent: f64,
    /// Minimum order value (USD) for quota generation; folds into the size min-quote floor.
    min_order_value_usd: f64,
    /// Positions worth less than this (USD) are treated as FLAT for quoting decisions
    /// (Python `position_value_threshold_usd`).
    position_dust_usd: f64,
    leverage: i32,
    /// Wall-clock warmup: suppress ALL quoting for this many seconds after start (Python
    /// `WARMUP_SECONDS`), except a reduce-only exit if already holding inventory.
    warmup_seconds: f64,
    /// The warmup window is measured from here.
    pub started: Option<Instant>,
    /// Real-account rules: feed-readiness gate, wall-clock warmup, post-fill hold. The live bot
    /// and the simulator set it; the order-less `--dry-run` pipeline check does not.
    account_rules: bool,
    last_quote: Option<Instant>,
    last_seen_position: Option<f64>,
    position_hold_until: Option<Instant>,
    position_hold: Duration,
}

impl Quoter {
    pub fn new(market: MarketConfig, config: &Config, base_amount: f64, account_rules: bool) -> Self {
        let t = &config.trading;
        let num_levels = t.levels_per_side.max(1);
        Self {
            om: OrderManager::new(num_levels, market.amount_tick),
            params: QuoteParams::from_config(&t.vol_obi, market.price_tick),
            factors: spread_factors(t.spread_factor_level1, num_levels),
            fallback_bps: t.vol_obi.min_half_spread_bps.max(1.0),
            min_loop_interval: config.performance.min_loop_interval,
            adverse_threshold_bps: t.live_quality.adverse_threshold_bps,
            quote_threshold_bps: t.default_quote_update_threshold_bps,
            inv_bias: t.inventory_exit_bias.clone(),
            capital_usage_percent: t.capital_usage_percent,
            min_order_value_usd: t.min_order_value_usd,
            position_dust_usd: t.position_value_threshold_usd.max(0.0),
            leverage: t.leverage,
            warmup_seconds: t.vol_obi.warmup_seconds,
            started: None,
            // Post-fill settle window (Modify/Cancel suppression). Ids resolve via the
            // account_orders WS + Fill events rather than only the 3s REST poll, so this can
            // be short.
            position_hold: Duration::from_secs_f64(config.safety.position_change_hold_sec.max(0.0)),
            market,
            base_amount,
            num_levels,
            account_rules,
            last_quote: None,
            last_seen_position: None,
            position_hold_until: None,
        }
    }

    /// Throttle the quote step to `min_loop_interval`.
    pub fn due(&mut self, now: Instant) -> bool {
        if let Some(t) = self.last_quote {
            if now.duration_since(t).as_secs_f64() < self.min_loop_interval {
                return false;
            }
        }
        self.last_quote = Some(now);
        true
    }

    /// `(hold modify/cancel ops now, position changed)`. Creates keep flowing during a hold.
    fn position_hold(&mut self, position: f64, now: Instant) -> (bool, bool) {
        if !self.account_rules {
            return (false, false);
        }
        let changed = self
            .last_seen_position
            .is_some_and(|prev| (position - prev).abs() >= EPSILON);
        if changed {
            self.position_hold_until = Some(now + self.position_hold);
        }
        self.last_seen_position = Some(position);
        if let Some(until) = self.position_hold_until {
            if now < until {
                return (true, changed);
            }
            self.position_hold_until = None;
        }
        (false, changed)
    }

    /// One quote cycle. `calc` supplies the market signal (volatility, alpha), which does not
    /// depend on this account's settings.
    pub fn decide(&mut self, calc: &VolObiCalculator, q: &QuoteInputs) -> Decision {
        let mut out = Decision::default();
        // Live feed-readiness gate (codex #7): never quote before capital + position snapshots
        // have arrived, so we never quote (or decide reduce-only) on a stale/zero position. This
        // runs BEFORE the warmup/warmed checks so the reduce-only-during-warmup bypass below has a
        // trustworthy position. If the gate trips MID-RUN (capital exhausted / position feed
        // lost) with a ladder resting, pull it — cancel-only batches pass the sender even while
        // trading is paused; a stale frozen ladder must never keep resting.
        if self.account_rules && (q.capital <= 0.0 || !q.position_known) {
            let cancels = self.om.collect_cancel_ops();
            for op in &cancels {
                self.om.mark_pending(op);
            }
            out.batch = Some(cancels);
            return out;
        }
        let (mid, capital, tick) = (q.mid, q.capital, self.market.price_tick);
        // Dust positions (value below the config threshold) are treated as FLAT for all
        // quoting decisions — reduce-only flags, fallback exits, side suppression.
        let position = if q.position.abs() * mid < self.position_dust_usd {
            0.0
        } else {
            q.position
        };
        // Post-fill settle window: suppress Modify/Cancel ops (their exchange ids are
        // unverified until fills/reconcile land) but KEEP quoting — Creates still flow, so a
        // just-filled level re-quotes immediately instead of freezing the whole ladder.
        // Detection uses the RAW position so every real change arms the window.
        let (hold_mutations, changed) = self.position_hold(q.position, q.now);
        out.position_changed = changed;

        // Capital-derived dynamic order size (Python `calculate_dynamic_base_amount`): a fixed
        // fraction of capital * leverage / mid, normalized to exchange minimums. Falls back to the
        // static seed when capital is unknown (dry-run).
        let min_quote = self.market.min_quote_amount.max(self.min_order_value_usd);
        let order_size = if capital > 0.0 {
            normalize_live_order_size(
                capital * self.capital_usage_percent * (self.leverage as f64) / mid,
                mid,
                self.market.amount_tick,
                self.market.min_base_amount,
                min_quote,
            )
        } else {
            self.base_amount
        };

        // Position limit from live capital + the ACTUAL (dynamic) order size (margin reserved for
        // the resting ladder scales with the real clip size).
        let max_pos_usd = if capital > 0.0 {
            let mp = dynamic_max_position(mid, capital, self.leverage, order_size, self.num_levels as i32);
            out.max_pos_usd = Some(mp);
            mp
        } else {
            q.fallback_max_pos_usd
        };

        // Requote threshold: config base, widened under quota pressure (Python _adaptive_threshold_bps).
        // A resting order is only modified when the price moves more than this — sub-threshold ticks
        // are skipped (conserves quota, which is why it scales with quota).
        let threshold_bps = quota_adaptive_threshold_bps(self.quote_threshold_bps, q.quota);

        // NOT READY for normal quoting if EITHER the count-based vol/OBI warmup is incomplete
        // (`!calc.warmed_up()`) OR we are inside the MANDATORY wall-clock warmup window (Python
        // `WARMUP_SECONDS`). In both cases we suppress normal quotes but STILL emit a passive
        // reduce-only exit if we hold inventory (the exit is a fixed-bps fallback that needs no
        // vol/OBI).
        let in_wallclock_warmup = self.account_rules
            && self
                .started
                .is_none_or(|s| q.now.duration_since(s).as_secs_f64() < self.warmup_seconds);
        let (levels, quote_size) = if !calc.warmed_up() || in_wallclock_warmup {
            if position.abs() < EPSILON {
                // Flat and not ready -> no quotes at all.
                out.batch = Some(Vec::new());
                return out;
            }
            // Holding inventory while not ready -> quote only a passive reduce-only exit,
            // sized to the ACTUAL inventory (the exchange clips reduce-only excess anyway;
            // matching the position avoids the leftover-remainder churn).
            let exit_size = normalize_live_order_size(
                order_size.min(position.abs()),
                mid,
                self.market.amount_tick,
                self.market.min_base_amount,
                min_quote,
            );
            (
                fallback_reduce_only(mid, position, tick, self.fallback_bps, self.num_levels),
                exit_size,
            )
        } else {
            let mut lv = build_quote_levels(
                calc.quote_with(&self.params, max_pos_usd, mid, position),
                mid,
                position,
                max_pos_usd,
                tick,
                self.num_levels,
                &self.factors,
                self.fallback_bps,
            );
            // Quality multiplier + inventory-exit bias (in place, no Vec churn). The
            // live-metrics adverse-selection quality loop is NOT used in the Python
            // production path, so neutral 1.0 / 0.0 is correct parity.
            apply_quality_spread_multiplier(&mut lv, mid, 1.0, tick);
            apply_inventory_exit_bias(
                &mut lv,
                mid,
                position,
                max_pos_usd,
                0.0,
                self.adverse_threshold_bps,
                &self.inv_bias,
                tick,
            );
            (lv, order_size)
        };

        let ops = self.om.collect_order_operations(
            &levels,
            quote_size,
            position,
            threshold_bps,
            q.now_ns,
            hold_mutations,
        );
        // KEYSTONE: occupy slots the instant ops are emitted (before signing/sending) so the
        // next quote cycle's collect can never duplicate an in-flight order. On send failure
        // the sender enqueues ClearLive to reset the slot; reconcile clears any that never go live.
        for op in &ops {
            self.om.mark_pending(op);
        }
        out.l0 = levels.first().copied();
        out.batch = (!ops.is_empty()).then_some(ops);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quoter(account_rules: bool) -> Quoter {
        let market = MarketConfig {
            market_id: 1,
            symbol: "BTC".into(),
            price_tick: 0.1,
            amount_tick: 0.00001,
            min_base_amount: 0.0002,
            min_quote_amount: 10.0,
            price_decimals: 1,
            size_decimals: 5,
        };
        Quoter::new(market, &serde_json::from_str("{}").unwrap(), 0.0002, account_rules)
    }

    #[test]
    fn position_change_holds_mutations_for_the_configured_time() {
        let mut q = quoter(true);
        let t = Instant::now();
        // Hold duration comes from safety.position_change_hold_sec (default 3.0).
        assert_eq!(q.position_hold(0.0, t), (false, false));
        let changed_at = t + Duration::from_millis(1);
        assert_eq!(q.position_hold(0.00046, changed_at), (true, true));
        assert_eq!(q.position_hold(0.00046, changed_at + Duration::from_secs(1)), (true, false));
        let after = changed_at + Duration::from_millis(3001);
        assert_eq!(q.position_hold(0.00046, after), (false, false));
        assert!(q.position_hold_until.is_none());
    }

    #[test]
    fn no_hold_without_account_rules() {
        let mut q = quoter(false);
        let t = Instant::now();
        assert_eq!(q.position_hold(0.0, t), (false, false));
        assert_eq!(q.position_hold(0.00046, t + Duration::from_millis(1)), (false, false));
    }
}
