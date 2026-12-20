//! Verus crate root. Each module is also compiled by its Cargo library or example.
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]

#[path = "src/recovery_policy.rs"]
mod recovery_policy;
#[cfg(verus_keep_ghost)]
#[path = "examples/support/order.rs"]
mod order;
#[path = "examples/support/business_policy.rs"]
mod order_policy;
#[path = "examples/order_cluster/board_policy.rs"]
mod board_policy;
#[path = "examples/order_cluster/live_policy.rs"]
mod live_policy;
#[path = "examples/order_cluster/ranking_policy.rs"]
mod ranking_policy;
#[path = "examples/order_cluster/lease_policy.rs"]
mod lease_policy;
#[path = "examples/order_cluster/watchlist_policy.rs"]
mod watchlist_policy;
#[path = "examples/statistics/policy.rs"]
mod statistics_policy;
