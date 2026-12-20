#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Day zero is January 1 UTC. A merchant contributes at most once per window.
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        result[0] == (seen[0] || (day < 7 && (sales > 0 || refunds > 0))),
        result[1] == (seen[1] || (1 <= day < 8 && (sales > 0 || refunds > 0)))
))]
pub fn activity(seen: [bool; 2], day: usize, sales: u32, refunds: u32) -> [bool; 2] {
    let active = sales != 0 || refunds != 0;
    [
        seen[0] || (active && day < 7),
        seen[1] || (active && day > 0 && day < 8),
    ]
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        result.is_some() == (total + value <= u64::MAX),
        result.is_some() ==> result.unwrap() == total + value
))]
pub fn add(total: u64, value: u32) -> Option<u64> {
    total.checked_add(u64::from(value))
}
