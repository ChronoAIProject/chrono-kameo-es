//! Production storage and entity decision functions shared with the Verus check.

#[path = "command_policy.rs"]
pub(crate) mod command_policy;
#[path = "storage_policy.rs"]
pub(crate) mod storage_policy;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(limit =>
    ensures
        limit.is_some() == (overhead as int + stream_bytes as int <= document_limit as int),
        limit.is_some() ==> limit.unwrap() as int + overhead as int + stream_bytes as int == document_limit as int
))]
pub(crate) fn payload_limit(
    document_limit: usize,
    overhead: usize,
    stream_bytes: usize,
) -> Option<usize> {
    let room = document_limit.checked_sub(overhead)?;
    room.checked_sub(stream_bytes)
}

#[cfg(any(feature = "kafka", verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(position =>
    ensures
        position.is_some() ==> 0 <= low <= position.unwrap() <= high,
        committed.is_some() && position.is_some() ==> position == committed,
        position.is_some() == (0 <= low <= high && (
            (committed.is_some() && low <= committed.unwrap() <= high)
            || (committed.is_none() && low == 0))),
        committed.is_none() && position.is_some() ==> position.unwrap() == 0
))]
pub(crate) fn kafka_start(low: i64, high: i64, committed: Option<i64>) -> Option<i64> {
    if low < 0 || high < low {
        return None;
    }
    match committed {
        Some(offset) if low <= offset && offset <= high => Some(offset),
        None if low == 0 => Some(0),
        _ => None,
    }
}

/// Only walk the history that was retained when the missing group offset
/// was observed. Keep at least one delivery for journal confirmation before
/// opening the writer. A confirmed commit ends reconstruction.
#[cfg(any(feature = "kafka", verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures
        next.is_some() == (end.is_some() && 0 <= offset && offset as int + 1 < end.unwrap()),
        next.is_some() ==> next.unwrap() as int == offset as int + 1,
        next.is_some() ==> next.unwrap() < end.unwrap()
))]
pub(crate) fn next_history_offset(offset: i64, end: Option<i64>) -> Option<i64> {
    match end {
        Some(end) if 0 <= offset && offset < end && offset + 1 < end => Some(offset + 1),
        _ => None,
    }
}

// A retained but mismatched payload is rejected separately by the journal.
#[cfg_attr(verus_keep_ghost, verus_spec(covered =>
    ensures covered == (0 < revision <= snapshot && revision < head)
))]
pub(crate) fn covered_history(revision: i64, snapshot: i64, head: i64) -> bool {
    revision > 0 && revision <= snapshot && revision < head
}
