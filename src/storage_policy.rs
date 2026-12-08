//! State transitions and bounds used by the storage adapters.
use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(accepted =>
    ensures
        accepted == (old(queue)@.len() < capacity),
        accepted ==> queue@ == old(queue)@.push(item) && queue@.len() <= capacity,
        !accepted ==> queue@ == old(queue)@
))]
pub(crate) fn enqueue<T>(queue: &mut VecDeque<T>, capacity: usize, item: T) -> bool {
    if queue.len() >= capacity {
        return false;
    }
    queue.push_back(item);
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(removed =>
    ensures
        removed == (old(queue)@.len() > 0 && record_matches && receipt_matches),
        removed ==> queue@ == old(queue)@.subrange(1, old(queue)@.len() as int),
        !removed ==> queue@ == old(queue)@
))]
pub(crate) fn acknowledge_front<T>(
    queue: &mut VecDeque<T>,
    record_matches: bool,
    receipt_matches: bool,
) -> bool {
    receipt_matches_front(record_matches, receipt_matches) && queue.pop_front().is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures matches == (record_matches && receipt_matches)
))]
pub(crate) fn receipt_matches_front(record_matches: bool, receipt_matches: bool) -> bool {
    record_matches && receipt_matches
}

/// Actions for the leaves of the Redis append script. The renderer obtains
/// each effect from this function and executes it inside the same Redis EVAL.
pub(crate) enum RedisAppend {
    Conflict,
    Full,
    Insert,
}

#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (action is Conflict) == !expected_matches,
        (action is Full) == (expected_matches && full),
        (action is Insert) == (expected_matches && !full)
))]
pub(crate) fn redis_append(expected_matches: bool, full: bool) -> RedisAppend {
    if !expected_matches {
        RedisAppend::Conflict
    } else if full {
        RedisAppend::Full
    } else {
        RedisAppend::Insert
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(durable =>
    ensures durable == (local == 1 && replicas >= required)
))]
pub(crate) fn aof_durable(local: u32, replicas: u32, required: u32) -> bool {
    local == 1 && replicas >= required
}

/// Redis checks XLEN against this inclusive bound inside its atomic script.
/// None selects the unbounded case. Configured capacities leave room for a
/// successor while the last snapshot-covered record is still retained.
#[cfg_attr(verus_keep_ghost, verus_spec(bound =>
    ensures
        bound.is_none() == (limit == 0),
        bound.is_some() ==> bound.unwrap() as int + 1 == limit as int
))]
pub(crate) fn redis_last_admissible_len(limit: u32) -> Option<u32> {
    limit.checked_sub(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(usable =>
    ensures usable == (limit as int >= 1 + 1)
))]
pub(crate) fn capacity_allows_recovery(limit: u32) -> bool {
    limit >= 2
}

/// Find the highest revision of a batch beginning with a positive retained
/// event. Empty or invalid intervals have no trim boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(end =>
    ensures
        end.is_some() == (0 < first <= through && 0 < limit),
        end.is_some() ==> first <= end.unwrap() <= through,
        end.is_some() ==> (end.unwrap() as int - first as int) < limit as int,
        end.is_some() ==> end.unwrap() == through || end.unwrap() as int - first as int + 1 == limit as int
))]
pub(crate) fn batch_end(first: i64, through: i64, limit: usize) -> Option<i64> {
    if first <= 0 || first > through || limit == 0 {
        return None;
    }
    let span = limit - 1;
    let available = (through - first) as u64;
    if span as u64 >= available {
        Some(through)
    } else {
        Some(first + span as i64)
    }
}

/// Inclusive watermark shared by archive deletion and active-page pruning.
#[cfg_attr(verus_keep_ghost, verus_spec(cut =>
    ensures cut <= requested && cut <= last && (cut == requested || cut == last)
))]
pub(crate) fn prune_through(requested: i64, last: i64) -> i64 {
    requested.min(last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(visible =>
    ensures visible == (after < revision <= through && revision > watermark && 0 < revision)
))]
pub(crate) fn visible_revision(after: i64, through: i64, watermark: i64, revision: i64) -> bool {
    revision > after && revision > watermark && revision > 0 && revision <= through
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn stored_within_bound(stored: i64, bound: Option<i64>) -> bool {
        bound.is_some() && stored <= bound.unwrap()
    }
}

/// The MongoDB query compares the stored revision with this inclusive bound.
/// At i64::MIN no signed stored revision can be replaced.
#[cfg_attr(verus_keep_ghost, verus_spec(bound =>
    ensures
        bound.is_none() == (incoming == i64::MIN),
        bound.is_some() ==> bound.unwrap() as int + 1 == incoming as int,
        forall |stored: i64| (stored < incoming) <==> #[trigger] stored_within_bound(stored, bound)
))]
pub(crate) fn newest_replaceable_revision(incoming: i64) -> Option<i64> {
    incoming.checked_sub(1)
}

/// Room left for the old document and the decimal BSON array index after
/// charging the new element, its BSON type byte, and the index terminator.
#[cfg_attr(verus_keep_ghost, verus_spec(room =>
    ensures
        room.is_some() == (overhead as int + payload as int + 2 <= limit as int),
        room.is_some() ==> overhead as int + payload as int + 2 + room.unwrap() as int == limit as int
))]
pub(crate) fn page_room(limit: usize, overhead: usize, payload: usize) -> Option<usize> {
    limit
        .checked_sub(overhead)?
        .checked_sub(payload)?
        .checked_sub(2)
}

#[cfg(any(feature = "kafka", verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(available =>
    ensures
        available.is_some() == (0 <= low <= offset <= high),
        available == Some(true) <==> 0 <= low <= offset < high,
        available == Some(false) <==> 0 <= low <= offset == high
))]
pub(crate) fn kafka_available(low: i64, high: i64, offset: i64) -> Option<bool> {
    if low < 0 || offset < low || offset > high {
        None
    } else {
        Some(offset < high)
    }
}

#[cfg(any(feature = "elasticsearch", verus_keep_ghost))]
pub(crate) enum ElasticResponse {
    Receipt,
    Conflict,
    Redirect,
    HttpError,
}

#[cfg(any(feature = "elasticsearch", verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (action is Redirect) == !same_url,
        (action is Receipt) == (same_url && 200 <= status < 300),
        (action is Conflict) == (same_url && status == 409),
        (action is HttpError) == (same_url && !(200 <= status < 300) && status != 409)
))]
pub(crate) fn elastic_response(same_url: bool, status: u16) -> ElasticResponse {
    if !same_url {
        ElasticResponse::Redirect
    } else {
        match status {
            200..=299 => ElasticResponse::Receipt,
            409 => ElasticResponse::Conflict,
            _ => ElasticResponse::HttpError,
        }
    }
}

#[cfg(any(feature = "elasticsearch", verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(confirmed =>
    ensures confirmed == (same_id && received == Some(requested) && created_or_updated)
))]
pub(crate) fn elastic_receipt(
    same_id: bool,
    received: Option<i64>,
    requested: i64,
    created_or_updated: bool,
) -> bool {
    same_id && received == Some(requested) && created_or_updated
}
