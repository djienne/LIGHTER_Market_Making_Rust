//! Paper trading against the real public order flow: `exchange` fills one account's orders,
//! `grid` runs many accounts at once, `validate` checks the fills against real resting orders.

pub mod exchange;
pub mod grid;
pub mod validate;
