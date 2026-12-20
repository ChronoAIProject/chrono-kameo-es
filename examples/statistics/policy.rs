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

/// A BSON integer must fit in i64. A duplicate can repair a missed publication.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r.is_some() == (previous == Some(cents) || (previous.is_none() && total + cents <= i64::MAX)),
        r matches Some((next, fresh)) ==> fresh == previous.is_none()
            && next == (if fresh { total + cents } else { total as int })
))]
pub fn record(previous: Option<u32>, total: u64, cents: u32) -> Option<(u64, bool)> {
    match previous {
        Some(old) if old == cents => Some((total, false)),
        Some(_) => None,
        None => {
            let next = add(total, cents)?;
            if next > i64::MAX as u64 {
                None
            } else {
                Some((next, true))
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures r == (first <= last)
))]
pub fn ordered(first: i64, last: i64) -> bool {
    first <= last
}
