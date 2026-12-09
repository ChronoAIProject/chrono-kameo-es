//! State transitions and bounds used by the storage adapters.
use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use vstd::{laws_eq::obeys_concrete_eq, prelude::*, string::StringSliceAdditionalSpecFns};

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

/// Both brokers bind an acknowledgement to the actual pending delivery, including its payload.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    requires obeys_concrete_eq::<D>(),
    ensures matches == (pending == Some(requested))
))]
pub(crate) fn pending_matches<D: Eq>(pending: Option<&D>, requested: &D) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(obeys_concrete_eq); }
    match pending {
        Some(actual) => *actual == *requested,
        None => false,
    }
}

/// Under atomic EVAL, XRANGE and XDEL act on the same key and compare the same receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(script =>
    ensures script.spec_bytes() ==
        "local front=redis.call('XRANGE',KEYS[1],'-','+','COUNT',1)\nif #front==0 or front[1][1]~=ARGV[1] then return 0 end\nreturn redis.call('XDEL',KEYS[1],ARGV[1])".spec_bytes()
))]
pub(crate) fn delete_front_script() -> &'static str {
    concat!(
        "local front=redis.call('XRANGE',KEYS[1],'-','+','COUNT',1)\n",
        "if #front==0 or front[1][1]~=ARGV[1] then return 0 end\n",
        "return redis.call('XDEL',KEYS[1],ARGV[1])"
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok => ensures ok == (count == 1)))]
pub(crate) fn removed_one(count: u64) -> bool {
    count == 1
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

// The grammar here is small enough to bind the complete EVAL source. Byte
// contracts include argument positions, comparisons, side effects and replies.
#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn head_lua() -> Seq<u8> {
        "local last='0-0'\n".spec_bytes()
        + "if redis.call('EXISTS',KEYS[1])==1 then\n".spec_bytes()
        + "local info=redis.call('XINFO','STREAM',KEYS[1])\n".spec_bytes()
        + "for i=1,#info,2 do if info[i]=='last-generated-id' then last=info[i+1]; break end end\n".spec_bytes()
        + "end\n".spec_bytes()
    }

    pub(crate) open spec fn action_lua(action: RedisAppend) -> Seq<u8> {
        match action {
            RedisAppend::Conflict => "return 0".spec_bytes(),
            RedisAppend::Full => "return -1".spec_bytes(),
            RedisAppend::Insert => "redis.call('XADD',KEYS[1],ARGV[2],'payload',ARGV[3]); return 1".spec_bytes(),
        }
    }

    pub(crate) open spec fn append_lua() -> Seq<u8> {
        "if last ~= ARGV[1] then ".spec_bytes() + action_lua(RedisAppend::Conflict) + " end\n".spec_bytes()
        + "local bound=tonumber(ARGV[4])\n".spec_bytes()
        + "if bound >= 0 and redis.call('XLEN',KEYS[1]) > bound then ".spec_bytes()
        + action_lua(RedisAppend::Full) + " end\n".spec_bytes() + action_lua(RedisAppend::Insert)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(text =>
    ensures text.spec_bytes() == action_lua(action)
))]
fn action_text(action: RedisAppend) -> &'static str {
    match action {
        RedisAppend::Conflict => "return 0",
        RedisAppend::Full => "return -1",
        RedisAppend::Insert => "redis.call('XADD',KEYS[1],ARGV[2],'payload',ARGV[3]); return 1",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(script =>
    ensures script@ == head_lua() + if append { append_lua() } else { "return last".spec_bytes() }
))]
pub(crate) fn redis_stream_script(append: bool) -> Vec<u8> {
    let mut script = Vec::new();
    script.extend_from_slice("local last='0-0'\n".as_bytes());
    script.extend_from_slice("if redis.call('EXISTS',KEYS[1])==1 then\n".as_bytes());
    script.extend_from_slice("local info=redis.call('XINFO','STREAM',KEYS[1])\n".as_bytes());
    script.extend_from_slice(
        "for i=1,#info,2 do if info[i]=='last-generated-id' then last=info[i+1]; break end end\n"
            .as_bytes(),
    );
    script.extend_from_slice("end\n".as_bytes());
    if append {
        script.extend_from_slice("if last ~= ARGV[1] then ".as_bytes());
        script.extend_from_slice(action_text(redis_append(false, false)).as_bytes());
        script.extend_from_slice(" end\n".as_bytes());
        script.extend_from_slice("local bound=tonumber(ARGV[4])\n".as_bytes());
        script.extend_from_slice(
            "if bound >= 0 and redis.call('XLEN',KEYS[1]) > bound then ".as_bytes(),
        );
        script.extend_from_slice(action_text(redis_append(true, true)).as_bytes());
        script.extend_from_slice(" end\n".as_bytes());
        script.extend_from_slice(action_text(redis_append(true, false)).as_bytes());
    } else {
        script.extend_from_slice("return last".as_bytes());
    }
    script
}

#[cfg_attr(verus_keep_ghost, verus_spec(durable =>
    ensures durable == (local == 1 && replicas >= required)
))]
pub(crate) fn aof_durable(local: u32, replicas: u32, required: u32) -> bool {
    local == 1 && replicas >= required
}

pub(crate) enum AppendReply {
    Durable,
    Conflict,
    AtCapacity,
    Unconfirmed,
    Invalid,
}

#[cfg_attr(verus_keep_ghost, verus_spec(reply =>
    ensures
        (reply is Durable) == (status == 1 && local == 1 && replicas >= required),
        (reply is Conflict) == (status == 0),
        (reply is AtCapacity) == (status == -1),
        (reply is Unconfirmed) == (status == 1 && (local != 1 || replicas < required)),
        (reply is Invalid) == (status != -1 && status != 0 && status != 1)
))]
pub(crate) fn append_reply(status: i64, local: u32, replicas: u32, required: u32) -> AppendReply {
    match status {
        -1 => AppendReply::AtCapacity,
        0 => AppendReply::Conflict,
        1 if aof_durable(local, replicas, required) => AppendReply::Durable,
        1 => AppendReply::Unconfirmed,
        _ => AppendReply::Invalid,
    }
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
    pub open spec fn stored_within_bound(stored: i64, predicate: Option<(&str, i64)>) -> bool {
        predicate.is_some() && predicate.unwrap().0@ == "$lte"@ && stored <= predicate.unwrap().1
    }
}

/// The actual MongoDB predicate is an inclusive comparison against incoming - 1.
#[cfg_attr(verus_keep_ghost, verus_spec(predicate =>
    ensures
        predicate.is_none() == (incoming == i64::MIN),
        predicate.is_some() ==> (
            predicate.unwrap().0@ == "$lte"@ && predicate.unwrap().1 as int + 1 == incoming as int),
        forall |stored: i64| (stored < incoming) <==>
            #[trigger] stored_within_bound(stored, predicate)
))]
pub(crate) fn revision_predicate(incoming: i64) -> Option<(&'static str, i64)> {
    Some(("$lte", incoming.checked_sub(1)?))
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

#[cfg(any(feature = "kafka", verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(accepted =>
    ensures accepted == (actual == expected && match key {
        Some(k) => k@ == stream@,
        None => false,
    })
))]
pub(crate) fn expected_message(
    expected: i64,
    stream: &[u8],
    actual: i64,
    key: Option<&[u8]>,
) -> bool {
    let Some(bytes) = key else { return false };
    if actual != expected || bytes.len() != stream.len() {
        return false;
    }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant key == Some(bytes), expected == actual, i <= bytes.len(), bytes.len() == stream.len(),
                  forall |j: int| 0 <= j < i ==> #[trigger] bytes[j] == stream[j],
        decreases bytes.len() - i
    ))]
    while i < bytes.len() {
        if bytes[i] != stream[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[i as int] != stream@[i as int]); }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= stream@); }
    true
}

#[cfg(any(feature = "elasticsearch", verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(params =>
    ensures params[0] == ("version", version), params[1] == ("version_type", "external")
))]
pub(crate) fn external_version_query(version: &str) -> [(&str, &str); 2] {
    [("version", version), ("version_type", "external")]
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
