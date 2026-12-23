//! Many paper accounts on one market feed: the parameter grid, plus the live config as a reference.
//!
//! Messages are put back in the order the simulated server would see them (exchange time plus that
//! server's feed delay) after waiting `HOLD`, so neither this machine's distance from the
//! exchange nor a stall here changes the result.

use crate::binance::depth_client::BinanceDepthClient;
use crate::binance::obi::AlphaTick;
use crate::book::feed::{Accept, MarketFeed};
use crate::config::{Config, Credentials};
use crate::lighter::messages::{OrderBookMsg, TickerMsg};
use crate::lighter::ws::subscribe_loop;
use crate::orchestrator::{market_data_options, wait_for_shutdown, App};
use crate::shared::SharedAlpha;
use crate::sim::exchange::{Account, Clock, Fill, Ledger, Print, Spec};
use crate::strategy::vol_obi::{VolObiCalculator, VolObiConfig};
use crate::types::{MarketConfig, Side};
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::mpsc;

const SECOND: i64 = 1_000_000;
/// How long a message waits for older ones from the other feed. Costs nothing but a later display.
const HOLD: i64 = 5 * SECOND;
const SAVE_EVERY: i64 = 60 * SECOND;
const EQUITY_EVERY: i64 = 600 * SECOND;
const MARKOUTS: [i64; 3] = [5 * SECOND, 30 * SECOND, 60 * SECOND];
/// Oldest daily files go first beyond this.
const DISK_CAP_BYTES: u64 = 500_000_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GridConfig {
    /// USD in each paper account.
    pub capital: f64,
    /// Maker fee of the simulated account type (0.00004 = 0.4 bps, Advanced).
    pub maker_fee_rate: f64,
    /// Decision to matching engine, one set of accounts each.
    pub order_latency_ms: Vec<f64>,
    /// Exchange timestamp to the simulated server: book, own fills, Binance.
    pub market_feed_ms: f64,
    pub account_feed_ms: f64,
    pub binance_feed_ms: f64,
    /// Share of cancelled size that was ahead of us (see `sim::validate`).
    pub cancel_weight: f64,
    /// Same, for the extra accounts that run the unchanged live config.
    pub reference_cancel_weights: Vec<f64>,
    pub parameters: Parameters,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parameters {
    pub vol_to_half_spread: Vec<f64>,
    pub skew: Vec<f64>,
    pub c1_ticks: Vec<f64>,
}

impl GridConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let c: Self = serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        ensure!(c.capital > 0.0, "capital must be positive");
        let feeds = [c.market_feed_ms, c.account_feed_ms, c.binance_feed_ms, c.cancel_weight];
        ensure!(
            feeds.iter().chain(&c.order_latency_ms).chain(&c.reference_cancel_weights).all(|x| *x >= 0.0),
            "delays and cancel weights cannot be negative"
        );
        ensure!(!c.specs(&serde_json::from_str("{}")?).is_empty(), "the grid is empty");
        Ok(c)
    }

    fn specs(&self, live: &Config) -> Vec<Spec> {
        let mut specs = Vec::new();
        let p = &self.parameters;
        let vo = &live.trading.vol_obi;
        for &latency_ms in &self.order_latency_ms {
            let mut add = |v: f64, skew: f64, c1: f64, cancel_weight: f64, reference: bool| {
                let key = if reference {
                    format!("live L{latency_ms} w{cancel_weight}")
                } else {
                    format!("v{v} s{skew} c{c1} L{latency_ms}")
                };
                specs.push(Spec {
                    key,
                    vol_to_half_spread: v,
                    skew,
                    c1_ticks: c1,
                    latency_ms,
                    cancel_weight,
                    reference,
                });
            };
            for &w in &self.reference_cancel_weights {
                add(vo.vol_to_half_spread, vo.skew, vo.c1_ticks, w, true);
            }
            for &v in &p.vol_to_half_spread {
                for &skew in &p.skew {
                    for &c1 in &p.c1_ticks {
                        add(v, skew, c1, self.cancel_weight, false);
                    }
                }
            }
        }
        specs
    }
}

enum Event {
    Book(OrderBookMsg),
    Ticker(TickerMsg),
    Funding { settled_at: i64, rate: f64, mark: f64 },
    Alpha(Option<f64>),
    Disconnect,
}

/// Heap entry: by time at the simulated server, then arrival order.
struct Queued(i64, u64, Event);
impl PartialEq for Queued {
    fn eq(&self, o: &Self) -> bool {
        (self.0, self.1) == (o.0, o.1)
    }
}
impl Eq for Queued {}
impl PartialOrd for Queued {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Queued {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        (self.0, self.1).cmp(&(o.0, o.1))
    }
}

#[derive(Default)]
struct Alpha {
    value: f64,
    samples: usize,
    at: i64,
}

#[derive(Default)]
struct Stats {
    books: u64,
    late: u64,
    outages: u64,
    outage_s: f64,
}

struct MarkedFill {
    fill: Fill,
    mids: [f64; 3],
}

/// Trades of a `trade/{market}` message that hit the order book.
pub fn prints(msg: &Value) -> Vec<Print> {
    let nonce = msg["nonce"].as_i64().unwrap_or(i64::MAX); // unknown: only the time counts
    let number = |v: &Value| v.as_str().and_then(|s| fast_float::parse::<f64, _>(s).ok());
    ["trades", "liquidation_trades"]
        .iter()
        .filter_map(|k| msg[*k].as_array())
        .flatten()
        // Deleveraging and settlements are transfers between accounts, not order-book trades.
        .filter(|t| matches!(t["type"].as_str(), Some("trade" | "liquidation")))
        .filter_map(|t| {
            let maker_is_ask = t["is_maker_ask"].as_bool()?;
            Some(Print {
                nonce,
                id: t["trade_id"].as_i64()?,
                time_us: t["transaction_time"].as_i64()?,
                price: number(&t["price"])?,
                size: number(&t["size"])?,
                maker_is_ask,
                maker_order: t[if maker_is_ask { "ask_id" } else { "bid_id" }].as_i64()?,
            })
        })
        .collect()
}

/// Trades waiting for the book that includes them.
#[derive(Default)]
pub struct PrintQueue {
    waiting: Vec<Print>,
    last_id: i64,
}

impl PrintQueue {
    /// A new subscription repeats recent trades: each id counts once.
    pub fn push(&mut self, mut new: Vec<Print>) {
        new.sort_by_key(|p| p.id);
        for p in new {
            if p.id > self.last_id {
                self.last_id = p.id;
                self.waiting.push(p);
            }
        }
    }

    pub fn take(&mut self, book_nonce: i64, book_time: i64) -> Vec<Print> {
        let (mut due, rest): (Vec<Print>, Vec<Print>) =
            self.waiting.drain(..).partition(|p| p.nonce <= book_nonce || p.time_us <= book_time);
        self.waiting = rest;
        due.sort_by_key(|p| (p.time_us, p.id));
        due
    }
}

pub struct Grid {
    config: GridConfig,
    symbol: String,
    dir: PathBuf,
    feed: MarketFeed,
    accounts: Vec<Account>,
    /// Accounts in the state file that this grid does not run; written back untouched.
    retired: Vec<Value>,
    specs: Vec<(Spec, Option<Ledger>)>,
    live: Config,
    market: MarketConfig,
    started_at: Option<i64>,

    prints: PrintQueue,
    events: BinaryHeap<Reverse<Queued>>,
    arrivals: u64,
    /// Newest book time received, and newest event time processed.
    received: i64,
    processed: i64,
    book_time: i64,
    alpha: Alpha,
    alpha_rx: Option<mpsc::UnboundedReceiver<AlphaTick>>,
    funding_settled_at: i64,
    clock: Clock,

    fills: Vec<Fill>,
    marking: VecDeque<MarkedFill>,
    marked: [usize; 3],
    day: String,
    fills_file: Option<BufWriter<File>>,
    equity_file: Option<BufWriter<File>>,
    next_save: i64,
    next_equity: i64,
    stats: Stats,
}

fn day_of(us: i64) -> String {
    chrono::DateTime::from_timestamp_micros(us).unwrap_or_default().format("%Y-%m-%d").to_string()
}

impl Grid {
    pub fn new(
        config: GridConfig,
        mut live: Config,
        market: MarketConfig,
        dir: PathBuf,
        alpha_rx: Option<mpsc::UnboundedReceiver<AlphaTick>>,
    ) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        live.trading.maker_fee_rate = config.maker_fee_rate;
        let symbol = market.symbol.clone();
        let state_path = dir.join(format!("state_{symbol}.json"));
        let state: Value = if state_path.exists() {
            serde_json::from_str(&fs::read_to_string(&state_path)?)
                .with_context(|| format!("{} is damaged; not overwriting it", state_path.display()))?
        } else {
            Value::Null
        };
        for (name, now) in [("capital", config.capital), ("maker_fee_rate", config.maker_fee_rate)] {
            let before = state[name].as_f64().unwrap_or(now);
            ensure!(before == now, "{} was made with {name} {before}: use another --grid-dir", state_path.display());
        }
        let mut saved = state["accounts"].as_array().cloned().unwrap_or_default();
        let mut specs = Vec::new();
        for spec in config.specs(&live) {
            // Same key and same settings: the account goes on. Anything else is a new account.
            let same = |a: &Value| {
                serde_json::from_value::<Spec>(a["spec"].clone())
                    .is_ok_and(|s| json!(s) == json!(spec))
            };
            let ledger = match saved.iter().position(same) {
                Some(i) => Some(serde_json::from_value(saved.swap_remove(i)["ledger"].clone())?),
                None => None,
            };
            specs.push((spec, ledger));
        }
        for a in &mut saved {
            a["active"] = json!(false);
        }
        let calc = VolObiCalculator::new(&VolObiConfig::from(&live.trading.vol_obi), market.price_tick, 1.0);
        Ok(Self {
            symbol,
            dir,
            feed: MarketFeed::new(calc, live.safety.book_sanity_divergence_bps),
            accounts: Vec::new(),
            retired: saved,
            specs,
            started_at: state["started_at_us"].as_i64(),
            live,
            market,
            config,
            prints: PrintQueue::default(),
            events: BinaryHeap::new(),
            arrivals: 0,
            received: 0,
            processed: 0,
            book_time: 0,
            alpha: Alpha::default(),
            alpha_rx,
            funding_settled_at: 0,
            clock: Clock::new(0),
            fills: Vec::new(),
            marking: VecDeque::new(),
            marked: [0; 3],
            day: String::new(),
            fills_file: None,
            equity_file: None,
            next_save: 0,
            next_equity: 0,
            stats: Stats::default(),
        })
    }

    fn queue(&mut self, at: i64, event: Event) {
        if at < self.processed {
            self.stats.late += 1;
        }
        self.arrivals += 1;
        self.events.push(Reverse(Queued(at, self.arrivals, event)));
    }

    /// One raw Lighter message.
    pub fn on_message(&mut self, kind: &str, raw: &str) {
        let feed_delay = (self.config.market_feed_ms * 1000.0) as i64;
        // A message without a timestamp counts as sent with the newest book.
        let received = (self.received > 0).then_some(self.received);
        let sent = |ms: Option<i64>| ms.map(|ms| ms * 1000 + feed_delay).or(received);
        if kind.contains("order_book") {
            let Ok(msg) = serde_json::from_str::<OrderBookMsg>(raw) else { return };
            let Some(at) = sent(msg.timestamp) else { return };
            self.received = self.received.max(at);
            self.queue(at, Event::Book(msg));
        } else if kind.contains("trade") {
            if let Ok(msg) = serde_json::from_str::<Value>(raw) {
                self.prints.push(prints(&msg));
            }
        } else if kind.contains("ticker") {
            let Ok(msg) = serde_json::from_str::<TickerMsg>(raw) else { return };
            let Some(at) = sent(msg.timestamp) else { return };
            self.queue(at, Event::Ticker(msg));
        } else if kind.contains("market_stats") {
            let Ok(msg) = serde_json::from_str::<Value>(raw) else { return };
            let s = &msg["market_stats"];
            let number = |k: &str| s[k].as_str().and_then(|x| x.parse::<f64>().ok());
            if let (Some(settled_at), Some(rate), Some(mark)) =
                (s["funding_timestamp"].as_i64(), number("funding_rate"), number("mark_price"))
            {
                let Some(at) = sent(msg["timestamp"].as_i64()) else { return };
                // The rate is in percent per hour; positive means longs pay.
                self.queue(at, Event::Funding { settled_at, rate: rate / 100.0, mark });
            }
        }
        let binance_delay = (self.config.binance_feed_ms * 1000.0) as i64;
        while let Some(Ok(tick)) = self.alpha_rx.as_mut().map(|rx| rx.try_recv()) {
            // A reset carries no exchange time: it applies from the last value on.
            let at = tick.event_ms.map_or(self.received, |ms| ms * 1000 + binance_delay);
            self.queue(at, Event::Alpha(tick.alpha));
        }
        self.process_until(self.received - HOLD);
        // Normally ~200 wait. Everything else goes on but the book does not: subscribe again.
        if self.events.len() % 10_000 == 9_999 {
            tracing::error!("no order book for minutes: reconnecting");
            self.feed.reconnect.notify_one();
        }
    }

    pub fn on_disconnect(&mut self) {
        self.queue(self.received, Event::Disconnect);
    }

    fn process_until(&mut self, time: i64) {
        while self.events.peek().is_some_and(|Reverse(e)| e.0 <= time) {
            let Reverse(Queued(at, _, event)) = self.events.pop().unwrap();
            self.processed = self.processed.max(at);
            match event {
                // A message later than `HOLD` counts as arriving now: time never runs backwards.
                Event::Book(msg) => self.on_book(msg, self.processed),
                Event::Ticker(msg) => self.feed.on_ticker(&msg, self.clock.at(at)),
                Event::Alpha(Some(value)) => {
                    self.alpha = Alpha { value, samples: self.alpha.samples + 1, at };
                }
                Event::Alpha(None) => self.alpha = Alpha::default(),
                Event::Funding { settled_at, rate, mark } => {
                    if self.funding_settled_at > 0 && settled_at > self.funding_settled_at {
                        for a in &mut self.accounts {
                            a.on_funding(mark, rate);
                        }
                    }
                    self.funding_settled_at = self.funding_settled_at.max(settled_at);
                }
                Event::Disconnect => self.feed.reset_flag.store(true, Ordering::SeqCst),
            }
        }
    }

    fn on_book(&mut self, msg: OrderBookMsg, now: i64) {
        // A reconnect empties the book, but the orders were queued in the old one.
        let old = msg.is_snapshot().then(|| self.feed.book.clone()).filter(|b| b.initialized);
        if self.feed.accept(&msg) != Accept::Apply {
            return;
        }
        let book_time = msg.last_updated_at.unwrap_or(now);
        let trades = self.prints.take(msg.effective_nonce().unwrap_or(0), book_time);
        if self.accounts.is_empty() {
            self.open(now);
        } else {
            let before = old.as_ref().unwrap_or(&self.feed.book);
            for a in &mut self.accounts {
                a.trade_through(&trades, before, book_time, &mut self.fills);
            }
        }
        self.feed.apply(&msg);
        for a in &mut self.accounts {
            a.on_book(&self.feed.book, book_time, &mut self.fills);
        }
        let silence = book_time - self.book_time;
        if self.book_time > 0 && (msg.is_snapshot() || silence > 10 * SECOND) {
            self.stats.outages += 1;
            self.stats.outage_s += silence as f64 / SECOND as f64;
            tracing::warn!("market data gap of {:.1} s", silence as f64 / SECOND as f64);
        }
        self.book_time = book_time;
        self.stats.books += 1;

        let Some(mid) = self.feed.book.mid() else { return };
        if self.feed.diverged(mid, self.clock.at(now)) {
            return;
        }
        self.feed.sample(now * 1000, mid);
        let cfg = &self.live.trading.alpha;
        let usable = self.alpha.samples >= cfg.min_samples
            && now - self.alpha.at <= (cfg.stale_seconds * SECOND as f64) as i64;
        self.feed.calc.set_alpha_override(usable.then_some(self.alpha.value));
        for a in &mut self.accounts {
            a.tick(now, mid, &self.feed.calc);
        }
        self.record(now, mid);
    }

    fn open(&mut self, now: i64) {
        let notice_delay = (self.config.account_feed_ms * 1000.0) as i64;
        let restored = self.specs.iter().filter(|(_, l)| l.is_some()).count();
        for (index, (spec, ledger)) in std::mem::take(&mut self.specs).into_iter().enumerate() {
            self.accounts.push(Account::new(
                index,
                spec,
                &self.live,
                &self.market,
                self.config.capital,
                notice_delay,
                self.clock,
                ledger,
            ));
        }
        self.started_at.get_or_insert(now);
        self.next_save = now + SAVE_EVERY;
        self.next_equity = now;
        tracing::info!(
            "GRID open: {} accounts ({restored} restored, {} kept but not run), delays {:?} ms",
            self.accounts.len(),
            self.retired.len(),
            self.config.order_latency_ms
        );
    }

    fn record(&mut self, now: i64, mid: f64) {
        for fill in self.fills.drain(..) {
            self.marking.push_back(MarkedFill { fill, mids: [f64::NAN; 3] });
        }
        for (h, horizon) in MARKOUTS.iter().enumerate() {
            while self.marking.get(self.marked[h]).is_some_and(|m| m.fill.time_us + horizon <= now) {
                self.marking[self.marked[h]].mids[h] = mid;
                self.marked[h] += 1;
            }
        }
        let result = self.write(now, mid);
        if let Err(e) = result {
            tracing::error!("writing results: {e:#}");
        }
    }

    fn write(&mut self, now: i64, mid: f64) -> Result<()> {
        if self.day != day_of(now) {
            self.start_day(day_of(now))?;
        }
        while self.marked[2] > 0 {
            let m = self.marking.pop_front().expect("marked fills are queued");
            self.marked = self.marked.map(|n| n - 1);
            self.write_fill(m)?;
        }
        if now >= self.next_equity {
            self.next_equity = now + EQUITY_EVERY;
            let file = self.equity_file.as_mut().context("no equity file")?;
            for a in &self.accounts {
                writeln!(
                    file,
                    "{},{},{:.4},{:.5},{}",
                    now / 1000,
                    a.spec.key,
                    a.equity(mid),
                    a.ledger.position,
                    a.ledger.fills
                )?;
            }
        }
        if now >= self.next_save {
            self.next_save = now + SAVE_EVERY;
            self.save(now, mid)?;
            let s = &self.stats;
            tracing::info!(
                "GRID mid={mid:.1} fills={} resting={} books={} late={} gaps={} ({:.0} s) alpha={} vol={:.6}",
                self.accounts.iter().map(|a| a.ledger.fills).sum::<u64>(),
                self.accounts.iter().map(|a| a.resting_orders()).sum::<usize>(),
                s.books,
                s.late,
                s.outages,
                s.outage_s,
                match self.alpha.samples {
                    0 => "none".to_string(),
                    n => format!("{:.2} ({n} samples, {} ms old)", self.alpha.value, (now - self.alpha.at) / 1000),
                },
                self.feed.calc.volatility(),
            );
        }
        Ok(())
    }

    fn write_fill(&mut self, m: MarkedFill) -> Result<()> {
        let (f, sign) = (m.fill, if m.fill.side == Side::Buy { 1.0 } else { -1.0 });
        let account = &mut self.accounts[f.account];
        if m.mids[2].is_finite() {
            account.ledger.markout_60s += sign * (m.mids[2] - f.mid) * f.size;
        }
        // Price moves after the fill, in bps, positive = in our favour; empty when not known.
        let moves = m.mids.map(|x| if x.is_finite() { format!("{:.3}", sign * (x / f.mid - 1.0) * 1e4) } else { String::new() });
        writeln!(
            self.fills_file.as_mut().context("no fills file")?,
            "{},{},{},{:.1},{:.5},{:.2},{:.5},{}",
            f.time_us / 1000,
            account.spec.key,
            f.side,
            f.price,
            f.size,
            f.mid,
            f.position,
            moves.join(",")
        )?;
        Ok(())
    }

    fn save(&mut self, now: i64, mid: f64) -> Result<()> {
        for file in [&mut self.fills_file, &mut self.equity_file].into_iter().flatten() {
            file.flush()?;
        }
        let s = &self.stats;
        let accounts: Vec<Value> = self
            .accounts
            .iter()
            .map(|a| json!({"active": true, "spec": a.spec, "equity": a.equity(mid), "ledger": a.ledger}))
            .chain(self.retired.iter().cloned())
            .collect();
        let state = json!({
            "symbol": self.symbol,
            "capital": self.config.capital,
            "maker_fee_rate": self.config.maker_fee_rate,
            "started_at_us": self.started_at,
            "saved_at_us": now,
            "mid": mid,
            "since_restart": {"books": s.books, "late": s.late, "outages": s.outages, "outage_s": s.outage_s},
            "accounts": accounts,
        });
        let path = self.dir.join(format!("state_{}.json", self.symbol));
        let tmp = path.with_extension("tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(&serde_json::to_vec(&state)?)?;
        file.sync_all()?;
        fs::rename(&tmp, &path)?;
        Ok(())
    }

    /// New UTC day: new files, older ones compressed, the oldest dropped beyond the disk cap.
    fn start_day(&mut self, day: String) -> Result<()> {
        for file in [&mut self.fills_file, &mut self.equity_file] {
            if let Some(mut f) = file.take() {
                f.flush()?;
            }
        }
        let open = |kind: &str, header: &str| -> Result<BufWriter<File>> {
            let path = self.dir.join(format!("{kind}_{}_{day}.csv", self.symbol));
            let new = !path.exists();
            let mut file = BufWriter::new(OpenOptions::new().create(true).append(true).open(path)?);
            if new {
                writeln!(file, "{header}")?;
            }
            Ok(file)
        };
        self.fills_file =
            Some(open("fills", "time_ms,account,side,price,size,mid,position,move_5s_bps,move_30s_bps,move_60s_bps")?);
        self.equity_file = Some(open("equity", "time_ms,account,equity,position,fills")?);
        self.day = day.clone();
        let (dir, symbol) = (self.dir.clone(), self.symbol.clone());
        // Off this thread: a day of fills takes gzip a few seconds.
        std::thread::spawn(move || {
            if let Err(e) = tidy(&dir, &symbol, &day) {
                tracing::error!("compressing old results: {e:#}");
            }
        });
        Ok(())
    }

    /// Process what is still waiting and write everything down.
    pub fn close(&mut self) -> Result<()> {
        self.process_until(i64::MAX);
        if self.accounts.is_empty() {
            return Ok(());
        }
        let mid = self.feed.book.mid().unwrap_or(0.0);
        if mid <= 0.0 {
            // Between connections there is no price to value positions with; the last save stands.
            return Ok(());
        }
        self.marked = [0; 3];
        while let Some(m) = self.marking.pop_front() {
            self.write_fill(m)?;
        }
        self.save(self.processed, mid)?;
        tracing::info!("GRID saved {} accounts", self.accounts.len());
        Ok(())
    }
}

fn tidy(dir: &Path, symbol: &str, today: &str) -> Result<()> {
    let daily = |extension: &str| -> Result<Vec<PathBuf>> {
        let mut found: Vec<PathBuf> = fs::read_dir(dir)?
            .filter_map(|e| Some(e.ok()?.path()))
            .filter(|p| {
                let name = p.file_name().unwrap_or_default().to_string_lossy();
                name.ends_with(extension)
                    && ["fills", "equity"].iter().any(|k| name.starts_with(&format!("{k}_{symbol}_")))
                    && !name.contains(today)
            })
            .collect();
        // By date, which ends the name; fills before the equity curves, which the report needs more.
        found.sort_by_key(|p| {
            let path = p.to_string_lossy();
            (path.rsplit('_').next().map(str::to_owned), path.contains("equity_"))
        });
        Ok(found)
    };
    for path in daily(".csv")? {
        let status = std::process::Command::new("gzip").arg("-f").arg(&path).status()?;
        ensure!(status.success(), "gzip {} failed", path.display());
    }
    let archives = daily(".csv.gz")?;
    let sizes: Vec<u64> = archives.iter().map(|p| fs::metadata(p).map_or(0, |m| m.len())).collect();
    let mut total: u64 = sizes.iter().sum();
    for (path, size) in archives.iter().zip(sizes) {
        if total <= DISK_CAP_BYTES {
            break;
        }
        tracing::warn!("over the disk cap: removing {}", path.display());
        fs::remove_file(path)?;
        total -= size;
    }
    Ok(())
}

/// Lines recorded by `scripts/record_tape.py`: `{"k": kind, "m": message}`.
pub fn tape(input: impl BufRead) -> impl Iterator<Item = (String, String, i64)> {
    input.lines().map_while(Result::ok).filter_map(|line| {
        let v: Value = serde_json::from_str(&line).ok()?;
        Some((v["k"].as_str()?.to_string(), v["m"].as_str()?.to_string(), v["t"].as_i64()?))
    })
}

pub fn kind_of(raw: &str) -> String {
    #[derive(Deserialize)]
    struct Kind {
        #[serde(rename = "type", default)]
        kind: String,
    }
    serde_json::from_str::<Kind>(raw).map(|k| k.kind).unwrap_or_default()
}

/// Run the grid on the live feeds, or on a recorded tape from stdin. No credentials, no signer, no
/// order connection: this code cannot trade.
pub async fn run(live: Config, symbol: String, grid_path: &Path, dir: PathBuf, from_tape: bool) -> Result<()> {
    let config = GridConfig::load(grid_path)?;
    let nobody = Credentials {
        api_key_private_key: String::new(),
        api_key_index: 0,
        account_index: 0,
        wallet_address: String::new(),
        market_symbol: symbol.clone(),
    };
    let market = App::bootstrap(live.clone(), nobody).await?.market;
    if from_tape {
        let mut grid = Grid::new(config, live, market, dir, None)?;
        for (kind, raw, _) in tape(std::io::stdin().lock()) {
            match kind.as_str() {
                "ws" => grid.on_message(&kind_of(&raw), &raw),
                "disconnect" => grid.on_disconnect(),
                _ => {}
            }
        }
        return grid.close();
    }

    let mut alpha_rx = None;
    if live.trading.alpha.source.eq_ignore_ascii_case("binance") {
        let (tx, rx) = mpsc::unbounded_channel();
        alpha_rx = Some(rx);
        let a = &live.trading.alpha;
        let shared = Arc::new(SharedAlpha::new(a.min_samples));
        let mut depth = BinanceDepthClient::new(
            &format!("{}usdt", symbol.to_lowercase()),
            a.depth_snapshot_limit,
            a.window_size,
            a.looking_depth,
            shared,
        );
        depth.tap(tx);
        tokio::spawn(depth.run());
    }
    let opts = market_data_options(&live, &market, &["trade", "order_book", "ticker", "market_stats"]);
    let grid = RefCell::new(Grid::new(config, live, market, dir, alpha_rx)?);
    let reconnect = grid.borrow().feed.reconnect.clone();
    tokio::select! {
        _ = subscribe_loop(
            opts,
            Some(reconnect),
            |kind, raw| grid.borrow_mut().on_message(kind, raw),
            || grid.borrow_mut().on_disconnect(),
        ) => {}
        _ = wait_for_shutdown() => tracing::info!("shutdown signal received"),
    }
    grid.into_inner().close()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn book_message(i: i64, mid: f64) -> String {
        let kind = if i == 0 { "subscribed" } else { "update" };
        let (ms, before) = (1_798_000_000_000 + i * 50, i.max(1) - 1);
        let gone = |side: &str, x: f64| format!(r#"{{"price":"{x:.1}","size":"0"}},"#).replace("side", side);
        let (old_bid, old_ask) = if i > 0 { (gone("b", mid - 1.5), gone("a", mid + 1.5)) } else { Default::default() };
        format!(
            r#"{{"type":"{kind}/order_book","timestamp":{ms},"last_updated_at":{},"order_book":{{
                "bids":[{old_bid}{{"price":"{:.1}","size":"1"}}],"asks":[{old_ask}{{"price":"{:.1}","size":"1"}}],
                "nonce":{},"begin_nonce":{}}}}}"#,
            ms * 1000 - 5000,
            mid - 0.5,
            mid + 0.5,
            i + 1,
            before + 1,
        )
    }

    fn market() -> MarketConfig {
        MarketConfig {
            market_id: 1,
            symbol: "TEST".into(),
            price_tick: 0.1,
            amount_tick: 0.00001,
            min_base_amount: 0.0002,
            min_quote_amount: 10.0,
            price_decimals: 1,
            size_decimals: 5,
        }
    }

    fn grid(dir: &Path) -> Grid {
        let config: GridConfig = serde_json::from_str(
            r#"{"capital":1000,"maker_fee_rate":0.00004,"order_latency_ms":[8,250],"market_feed_ms":5,
                "account_feed_ms":5,"binance_feed_ms":5,"cancel_weight":0,"reference_cancel_weights":[1],
                "parameters":{"vol_to_half_spread":[0.01],"skew":[0.1],"c1_ticks":[0]}}"#,
        )
        .unwrap();
        let live: Config = serde_json::from_str(
            r#"{"trading":{"leverage":2,"levels_per_side":1,"capital_usage_percent":0.1,
                "vol_obi":{"min_half_spread_bps":0.2,"warmup_seconds":0,"min_warmup_samples":5}}}"#,
        )
        .unwrap();
        Grid::new(config, live, market(), dir.to_path_buf(), None).unwrap()
    }

    #[test]
    fn results_survive_a_restart_and_do_not_depend_on_arrival_order() {
        let root = std::env::temp_dir().join(format!("lighter-grid-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let run = |name: &str, shuffle: bool| -> Value {
            let dir = root.join(name);
            let mut g = grid(&dir);
            for i in 0..600 {
                g.on_message("update/order_book", &book_message(i, 50_000.0));
                // A sweep through both quotes every 100 books, on time or just before its book.
                let at = if shuffle { 99 } else { 97 };
                if i % 100 == at {
                    let trades: Vec<Value> = [(49_990.0, false), (50_010.0, true)]
                        .iter()
                        .enumerate()
                        .map(|(k, (price, ask))| {
                            json!({"trade_id": i / 100 * 10 + k as i64 + 1, "type": "trade", "price": price.to_string(),
                                "size": "0.001", "is_maker_ask": ask, "ask_id": 1, "bid_id": 2,
                                "transaction_time": (1_798_000_000_000i64 + (i / 100 * 100 + 99) * 50) * 1000 - 9000})
                        })
                        .collect();
                    let nonce = i / 100 * 100 + 100;
                    g.on_message("update/trade", &json!({"nonce": nonce, "trades": trades}).to_string());
                }
            }
            g.on_disconnect(); // stopping between two connections loses nothing
            g.close().unwrap();
            serde_json::from_str(&fs::read_to_string(dir.join("state_TEST.json")).unwrap()).unwrap()
        };
        let state = run("a", false);
        let accounts = state["accounts"].as_array().unwrap();
        assert_eq!(accounts.len(), 4);
        for a in accounts {
            assert!(a["ledger"]["fills"].as_u64().unwrap() >= 4, "{a}");
        }
        assert_eq!(state["accounts"], run("b", true)["accounts"]);

        // Reopen: every account continues; one whose settings changed starts again, the old kept.
        let mut g = grid(&root.join("a"));
        assert!(g.specs.iter().all(|(_, ledger)| ledger.is_some()));
        g.specs.clear();
        let mut c = grid(&root.join("a")).config;
        c.parameters.skew = vec![0.2];
        let other = GridConfig { capital: 500.0, ..c.clone() };
        let live = || serde_json::from_str("{}").unwrap();
        assert!(Grid::new(other, live(), market(), root.join("a"), None).is_err(), "no mixing of two capitals");
        let g = Grid::new(c, live(), market(), root.join("a"), None).unwrap();
        assert!(g.specs.iter().filter(|(s, _)| !s.reference).all(|(_, ledger)| ledger.is_none()));
        assert!(g.retired.iter().filter(|a| a["spec"]["reference"] == false).count() == 2);
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn repeated_and_transfer_trades_do_not_count() {
        let trade = |id: i64, kind: &str| {
            json!({"trade_id": id, "type": kind, "price": "100.0", "size": "1", "is_maker_ask": false,
                "ask_id": 1, "bid_id": 2, "transaction_time": id})
        };
        let message = json!({"nonce": 7, "trades": [trade(2, "trade"), trade(1, "trade"), trade(3, "deleverage")],
            "liquidation_trades": [trade(4, "liquidation")]});
        let mut q = PrintQueue::default();
        q.push(prints(&message));
        q.push(prints(&message));
        assert!(q.take(6, 0).is_empty());
        assert_eq!(q.take(7, 0).iter().map(|p| p.id).collect::<Vec<_>>(), [1, 2, 4]);
    }
}
