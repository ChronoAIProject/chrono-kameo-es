//! Dispatch to the three order instances, and account for committed projections.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(jobs =>
    ensures forall|i: int| 0 <= i < 3 ==> #[trigger] jobs[i] == (
        match key {
            None => true,
            Some(byte) => i == byte as int % 3,
        }
    )
))]
pub(crate) fn assignments(key: Option<u8>) -> [bool; 3] {
    let Some(byte) = key else { return [true; 3] };
    let slot = byte % 3;
    [slot == 0, slot == 1, slot == 2]
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok => ensures ok == (revision > 0)))]
pub(crate) fn has_projection(revision: i64) -> bool {
    revision > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures
        next.is_some() == (count as int + (if revision > 0 { 1int } else { 0int }) <= usize::MAX as int),
        next.is_some() ==> next.unwrap() as int == count as int + (if revision > 0 { 1int } else { 0int })
))]
pub(crate) fn count_projection(count: usize, revision: i64) -> Option<usize> {
    if has_projection(revision) {
        count.checked_add(1)
    } else {
        Some(count)
    }
}
