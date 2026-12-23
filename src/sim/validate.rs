//! Is the fill model right? Test it on other people's real orders, at no cost.
//!
//! The public REST list of resting orders shows every order near the price with its place in the
//! queue. Each snapshot is matched to the book state it was taken from; the model then gets the
//! same orders in the same places and runs to the next snapshot (~10 s) on the real trades and
//! books. There we know the truth: which orders traded (trades carry the maker's order id), and
//! how far the others moved up the queue. Orders cancelled or changed by their owner in between
//! say nothing about fills and are left out.
//!
//! Limit: the list covers ~2 bps on each side of BTC's price; the bot rests 4 bps away and more.

use crate::book::local_book::LocalBook;
use crate::lighter::messages::{parse_f64, OrderBookMsg};
use crate::sim::exchange::{Print, Queue};
use crate::sim::grid::{kind_of, prints, tape, PrintQueue};
use crate::types::Side;
use anyhow::{ensure, Result};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::BufRead;

const WEIGHTS: [f64; 6] = [0.0, 0.05, 0.1, 0.2, 0.5, 1.0];
/// Book states kept: 40 s, enough for two snapshots.
const STATES: usize = 800;
/// A snapshot is used if at most this share of its price levels differs from the matched book (it
/// may fall between two books). Only orders at levels that agree exactly are compared.
const MAX_MISMATCH: f64 = 0.25;
/// Results are split by the share of the size at its price that was in front of the order. The
/// bot's orders start at the back, so the last group is the one that matters most.
const PLACES: [(f64, &str); 3] = [(0.5, "front half"), (0.95, "back half"), (f64::INFINITY, "last in the queue")];

struct State {
    number: u64,
    book: LocalBook,
    /// Trades between the previous state and this one.
    prints: Vec<Print>,
}

#[derive(Clone)]
struct Order {
    id: i64,
    side: Side,
    price: f64,
    size: f64,
    /// Size in front of it at the same price.
    ahead: f64,
    /// The size at its price agrees with the matched book.
    exact: bool,
}

struct Snapshot {
    state: u64,
    orders: Vec<Order>,
    /// The list is cut at a number of orders: beyond these prices it says nothing.
    lowest_bid: f64,
    highest_ask: f64,
}

#[derive(Default, Clone, Copy)]
struct Score {
    traded: u32,
    traded_caught: u32,
    untraded: u32,
    untraded_filled: u32,
    real_volume: f64,
    model_volume: f64,
    ahead_real: f64,
    ahead_model: f64,
    ahead_error: f64,
}

fn parse_orders(raw: &str) -> Option<(Vec<Order>, f64, f64)> {
    let v: Value = serde_json::from_str(raw).ok()?;
    let mut orders = Vec::new();
    let mut edges = [0.0f64; 2];
    for (i, (key, side)) in [("bids", Side::Buy), ("asks", Side::Sell)].into_iter().enumerate() {
        let list = v[key].as_array()?;
        edges[i] = parse_f64(list.last()?["price"].as_str()?);
        let mut ahead: HashMap<u64, f64> = HashMap::new();
        for o in list {
            let price = parse_f64(o["price"].as_str()?);
            let size = parse_f64(o["remaining_base_amount"].as_str()?);
            let queue = ahead.entry(price.to_bits()).or_default();
            if price != edges[i] {
                orders.push(Order { id: o["order_index"].as_i64()?, side, price, size, ahead: *queue, exact: false });
            }
            *queue += size;
        }
    }
    Some((orders, edges[0], edges[1]))
}

/// Size listed at each (is ask, price) that the book shows differently, and the number of levels.
fn mismatches(orders: &[Order], book: &LocalBook) -> (HashSet<(bool, u64)>, usize) {
    let mut levels: HashMap<(bool, u64), f64> = HashMap::new();
    for o in orders {
        *levels.entry((o.side.is_ask(), o.price.to_bits())).or_default() += o.size;
    }
    let count = levels.len();
    levels.retain(|(ask, price), size| {
        let side = if *ask { &book.asks } else { &book.bids };
        (side.size_at(f64::from_bits(*price)) - *size).abs() > 5e-6
    });
    (levels.into_keys().collect(), count)
}

#[derive(Default)]
struct Validator {
    states: VecDeque<State>,
    next_state: u64,
    last: Option<Snapshot>,
    scores: [[Score; WEIGHTS.len()]; PLACES.len()],
    snapshots: u32,
    matched: u32,
    owner_left: u32,
    /// Share of levels that differ from the best matching book, per snapshot.
    mismatches: Vec<f64>,
}

impl Validator {
    fn on_snapshot(&mut self, raw: &str) {
        self.snapshots += 1;
        let Some((mut orders, lowest_bid, highest_ask)) = parse_orders(raw) else { return };
        let best = self
            .states
            .iter()
            .rev()
            .take(120)
            .map(|s| (mismatches(&orders, &s.book), s.number))
            .min_by_key(|((wrong, _), _)| wrong.len());
        let Some(((wrong, levels), state)) = best else { return };
        let share = wrong.len() as f64 / levels.max(1) as f64;
        self.mismatches.push(share);
        if share > MAX_MISMATCH {
            return;
        }
        self.matched += 1;
        for o in &mut orders {
            o.exact = !wrong.contains(&(o.side.is_ask(), o.price.to_bits()));
        }
        let now = Snapshot { state, orders, lowest_bid, highest_ask };
        if let Some(before) = self.last.take() {
            if now.state > before.state && self.states.front().is_some_and(|s| s.number <= before.state) {
                self.compare(&before, &now);
            }
        }
        self.last = Some(now);
    }

    fn compare(&mut self, before: &Snapshot, now: &Snapshot) {
        let window: Vec<&State> =
            self.states.iter().filter(|s| s.number > before.state && s.number <= now.state).collect();
        let after: HashMap<i64, &Order> = now.orders.iter().map(|o| (o.id, o)).collect();
        let traded_ids: HashSet<i64> = window.iter().flat_map(|s| &s.prints).map(|p| p.maker_order).collect();
        let start = self.states.iter().find(|s| s.number == before.state).unwrap();
        for order in before.orders.iter().filter(|o| o.exact) {
            let level = |book: &LocalBook| match order.side {
                Side::Buy => book.bids.size_at(order.price),
                Side::Sell => book.asks.size_at(order.price),
            };
            let shown = (level(&start.book) - order.size).max(0.0);
            let mut models = WEIGHTS.map(|_| {
                let mut q = Queue::join(order.side, order.price, order.size, shown, 0.0);
                q.ahead = order.ahead;
                q
            });
            let mut real = 0.0;
            for s in &window {
                for p in &s.prints {
                    let own = if p.maker_order == order.id { p.size } else { 0.0 };
                    real += own;
                    for q in &mut models {
                        q.on_print(p, p.size);
                        q.traded -= own; // `others` below never contained it
                    }
                }
                let others = (level(&s.book) - (order.size - real).max(0.0)).max(0.0);
                for (q, w) in models.iter_mut().zip(WEIGHTS) {
                    q.on_level(others, w);
                }
            }
            let survivor = after.get(&order.id).filter(|o| o.price == order.price);
            let traded = traded_ids.contains(&order.id);
            let gone_by_trading = real >= order.size - 5e-6;
            let covered = order.price > now.lowest_bid && order.price < now.highest_ask;
            if !gone_by_trading && (survivor.is_none() || !covered) {
                self.owner_left += 1;
                continue;
            }
            let place = if shown > 0.0 { order.ahead / shown } else { 0.0 };
            let bucket = PLACES.iter().position(|(limit, _)| place <= *limit).unwrap();
            for (q, score) in models.iter().zip(&mut self.scores[bucket]) {
                let model = order.size - q.size;
                score.real_volume += real;
                score.model_volume += model;
                if traded {
                    score.traded += 1;
                    score.traded_caught += (model > 0.0) as u32;
                } else {
                    score.untraded += 1;
                    score.untraded_filled += (model > 0.0) as u32;
                    if let Some(o) = survivor.filter(|o| o.exact && order.ahead > 0.0) {
                        score.ahead_real += o.ahead;
                        score.ahead_model += q.ahead;
                        score.ahead_error += (q.ahead - o.ahead).abs();
                    }
                }
            }
        }
    }

    fn report(&self) {
        println!(
            "snapshots {} (matched to a book: {}), orders left out because their owner moved them: {}",
            self.snapshots, self.matched, self.owner_left
        );
        let mut m = self.mismatches.clone();
        m.sort_by(f64::total_cmp);
        let at = |q: f64| 100.0 * m[((m.len() - 1) as f64 * q) as usize];
        println!("price levels unlike the matched book: p10 {:.1}%, p50 {:.1}%, p90 {:.1}%", at(0.1), at(0.5), at(0.9));
        for (bucket, (_, name)) in self.scores.iter().zip(PLACES) {
            println!("\n{name}: {} orders traded, {} did not", bucket[0].traded, bucket[0].untraded);
            println!("  weight | traded, model agrees | not traded, model fills | volume model/real | queue left model/real | mean error/real");
            for (s, w) in bucket.iter().zip(WEIGHTS) {
                println!(
                    "  {w:>6} | {:>19.1}% | {:>22.2}% | {:>17.2} | {:>21.2} | {:>15.2}",
                    100.0 * s.traded_caught as f64 / s.traded.max(1) as f64,
                    100.0 * s.untraded_filled as f64 / s.untraded.max(1) as f64,
                    s.model_volume / s.real_volume,
                    s.ahead_model / s.ahead_real,
                    s.ahead_error / s.ahead_real,
                );
            }
        }
    }
}

/// `lighter-mm --validate-fills < tape` (record one with `scripts/record_tape.py`).
pub fn run(input: impl BufRead) -> Result<()> {
    let mut v = Validator::default();
    let mut book = LocalBook::new();
    let mut queue = PrintQueue::default();
    let mut waiting: VecDeque<(i64, String)> = VecDeque::new();
    for (kind, raw, at) in tape(input) {
        match kind.as_str() {
            "rest" => waiting.push_back((at, raw)),
            "disconnect" => {
                book = LocalBook::new();
                v.states.clear();
                v.last = None;
            }
            "ws" => {
                let kind = kind_of(&raw);
                if kind.contains("trade") {
                    queue.push(prints(&serde_json::from_str(&raw)?));
                } else if kind.contains("order_book") {
                    let msg: OrderBookMsg = serde_json::from_str(&raw)?;
                    let levels = |l: &[crate::lighter::messages::PriceLevel]| l.iter().map(|x| x.parsed()).collect::<Vec<_>>();
                    let (bids, asks) = (levels(&msg.order_book.bids), levels(&msg.order_book.asks));
                    if msg.is_snapshot() {
                        book.apply_snapshot(bids, asks);
                    } else {
                        ensure!(msg.effective_begin_nonce() == book.last_nonce, "the tape misses book updates");
                        book.apply_delta(&bids, &asks);
                    }
                    book.last_nonce = msg.effective_nonce();
                    let prints = queue.take(book.last_nonce.unwrap_or(0), msg.last_updated_at.unwrap_or(0));
                    v.states.push_back(State { number: v.next_state, book: book.clone(), prints });
                    v.next_state += 1;
                    if v.states.len() > STATES {
                        v.states.pop_front();
                    }
                }
            }
            _ => {}
        }
        // The book the list was taken from may still have been on its way.
        while waiting.front().is_some_and(|(t, _)| t + 1500 <= at) {
            let (_, raw) = waiting.pop_front().unwrap();
            v.on_snapshot(&raw);
        }
    }
    ensure!(v.matched > 1, "no usable snapshots in the tape");
    v.report();
    Ok(())
}
