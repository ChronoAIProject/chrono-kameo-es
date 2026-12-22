//! State transitions and bounds used by the storage adapters.
use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use vstd::{laws_eq::obeys_concrete_eq, prelude::*, string::StringSliceAdditionalSpecFns};

#[cfg_attr(verus_keep_ghost, verus_spec(accepted =>
    ensures
        accepted == (old(queue)@.len() < capacity),
        accepted ==> final(queue)@ == old(queue)@.push(item) && final(queue)@.len() <= capacity,
        !accepted ==> final(queue)@ == old(queue)@
))]
pub(crate) fn enqueue<T>(queue: &mut VecDeque<T>, capacity: usize, item: T) -> bool {
    if queue.len() >= capacity {
        return false;
    }
    queue.push_back(item);
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(capacity =>
    ensures
        capacity > 0,
        waiting < usize::MAX ==> capacity as int == waiting as int + 1,
        waiting == usize::MAX ==> capacity == waiting
))]
pub(crate) fn writer_capacity(waiting: usize) -> usize {
    waiting.saturating_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(removed =>
    requires obeys_concrete_eq::<T>(),
    ensures
        removed == (old(queue)@.len() > 0 && old(queue)@[0] == *record && receipt_matches),
        removed ==> final(queue)@ == old(queue)@.subrange(1, old(queue)@.len() as int),
        !removed ==> final(queue)@ == old(queue)@
))]
pub(crate) fn acknowledge_front<T: Eq>(
    queue: &mut VecDeque<T>,
    record: &T,
    receipt_matches: bool,
) -> bool {
    match (receipt_matches, queue.len()) {
        (false, _) | (_, 0) => false,
        (true, _) => pending_matches(Some(&queue[0]), record) && queue.pop_front().is_some(),
    }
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

/// Round up so a fractional millisecond cannot shorten the idle lease.
/// The Redis adapter checks the signed wire range before issuing XAUTOCLAIM.
#[cfg_attr(verus_keep_ghost, verus_spec(ms =>
    ensures
        (ms == 0) == (nanos == 0),
        nanos <= ms as int * 1_000_000,
        (ms as int - 1) * 1_000_000 < nanos,
        (ms <= i64::MAX as u128) == (nanos <= i64::MAX as int * 1_000_000)
))]
pub(crate) fn claim_idle_ms(nanos: u128) -> u128 {
    if nanos == 0 {
        0
    } else {
        (nanos - 1) / 1_000_000 + 1
    }
}

/// Automatic recovery includes the initial delivery and at most two retries.
/// Keep locally running work out of the retry path even after its lease expires.
#[cfg_attr(verus_keep_ghost, verus_spec(retry =>
    ensures retry == (!active && deliveries < 3)
))]
pub(crate) fn retry_pending(deliveries: usize, active: bool) -> bool {
    !active && deliveries < 3
}

/// An atomic compare-and-claim. A competing claim invalidates the delivery
/// count that retry_pending approved, even with a zero idle threshold.
#[cfg_attr(verus_keep_ghost, verus_spec(script =>
    ensures script.spec_bytes() ==
        "local p=redis.call('XPENDING',KEYS[1],ARGV[1],ARGV[4],ARGV[4],1)\nif #p==0 or p[1][4]~=tonumber(ARGV[5]) then return {} end\nreturn redis.call('XCLAIM',KEYS[1],ARGV[1],ARGV[2],ARGV[3],ARGV[4])".spec_bytes()
))]
pub(crate) fn reclaim_script() -> &'static str {
    concat!(
        "local p=redis.call('XPENDING',KEYS[1],ARGV[1],ARGV[4],ARGV[4],1)\n",
        "if #p==0 or p[1][4]~=tonumber(ARGV[5]) then return {} end\n",
        "return redis.call('XCLAIM',KEYS[1],ARGV[1],ARGV[2],ARGV[3],ARGV[4])"
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(room =>
    ensures room == (in_flight < limit)
))]
pub(crate) fn can_receive(in_flight: usize, limit: usize) -> bool {
    in_flight < limit
}

#[derive(Debug, PartialEq, Eq)]
pub enum FailureKind {
    MissingMessage,
    InvalidMessage,
    MissingPredecessor,
    Handler,
    Acknowledge,
}

/// Only success permits XACK. Preserve an ordering gap separately from other
/// handler errors without retaining the original diagnostics.
#[cfg_attr(verus_keep_ghost, verus_spec(reason =>
    ensures
        reason.is_none() == result.is_ok(),
        (reason == Some(FailureKind::MissingPredecessor)) == (result == Err::<(), bool>(true)),
        (reason == Some(FailureKind::Handler)) == (result == Err::<(), bool>(false))
))]
pub(crate) fn acknowledge_processed(result: Result<(), bool>) -> Option<FailureKind> {
    match result {
        Ok(()) => None,
        Err(true) => Some(FailureKind::MissingPredecessor),
        Err(false) => Some(FailureKind::Handler),
    }
}

pub(crate) enum GroupError {
    Missing,
    AlreadyExists,
    Other,
}

#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        (kind is Missing) == (code.is_some() && code.unwrap()@ == "NOGROUP"@),
        (kind is AlreadyExists) == (code.is_some() && code.unwrap()@ == "BUSYGROUP"@),
        (kind is Other) == (code.is_none() ||
            (code.unwrap()@ != "NOGROUP"@ && code.unwrap()@ != "BUSYGROUP"@))
))]
pub(crate) fn group_error(code: Option<&str>) -> GroupError {
    let Some(code) = code else {
        return GroupError::Other;
    };
    if code == "NOGROUP" {
        GroupError::Missing
    } else if code == "BUSYGROUP" {
        GroupError::AlreadyExists
    } else {
        GroupError::Other
    }
}

pub(crate) enum ClaimStep<'a, T> {
    Lost,
    Deliver(T),
    Continue(&'a str),
    ReadNew,
}

/// Only a clean, exhausted scan with no claimed entry permits XREADGROUP.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        (step is Lost) == (deleted > 0 || invalid),
        (step is Deliver) == (deleted == 0 && !invalid && claimed.is_some()),
        (step is Continue) == (deleted == 0 && !invalid && claimed.is_none() && cursor@ != "0-0"@),
        (step is ReadNew) == (deleted == 0 && !invalid && claimed.is_none() && cursor@ == "0-0"@),
        match step {
            ClaimStep::Deliver(entry) => claimed == Some(entry),
            ClaimStep::Continue(next) => next == cursor,
            ClaimStep::Lost | ClaimStep::ReadNew => true,
        }
))]
pub(crate) fn claim_step<T>(
    deleted: usize,
    invalid: bool,
    claimed: Option<T>,
    cursor: &str,
) -> ClaimStep<'_, T> {
    if deleted > 0 || invalid {
        ClaimStep::Lost
    } else if let Some(entry) = claimed {
        ClaimStep::Deliver(entry)
    } else if cursor == "0-0" {
        ClaimStep::ReadNew
    } else {
        ClaimStep::Continue(cursor)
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

/// Only an exact XRANGE match is followed by a write on the WAITAOF connection.
#[cfg_attr(verus_keep_ghost, verus_spec(script =>
    ensures script.spec_bytes() ==
        "local row = redis.call('XRANGE',KEYS[1],ARGV[1],ARGV[1])\nif #row ~= 1 or row[1][2][1] ~= 'payload' or row[1][2][2] ~= ARGV[2] then return 0 end\nredis.call('SET',KEYS[2],'1','PX',60000)\nreturn 1".spec_bytes()
))]
pub(crate) fn confirm_script() -> &'static str {
    concat!(
        "local row = redis.call('XRANGE',KEYS[1],ARGV[1],ARGV[1])\n",
        "if #row ~= 1 or row[1][2][1] ~= 'payload' or row[1][2][2] ~= ARGV[2] then return 0 end\n",
        "redis.call('SET',KEYS[2],'1','PX',60000)\n",
        "return 1"
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(reply =>
    ensures
        (reply == Some(true)) == (same && local == 1 && replicas >= required),
        (reply == Some(false)) == !same,
        reply.is_none() == (same && (local != 1 || replicas < required))
))]
pub(crate) fn confirmation_reply(
    same: bool,
    local: u32,
    replicas: u32,
    required: u32,
) -> Option<bool> {
    if same && !aof_durable(local, replicas, required) {
        None
    } else {
        Some(same)
    }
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

#[cfg_attr(verus_keep_ghost, verus_spec(more =>
    ensures more == (store_has_more || end < through)
))]
pub(crate) fn prune_again(store_has_more: bool, end: i64, through: i64) -> bool {
    store_has_more || end < through
}

pub(crate) enum TrimRecord {
    Last,
    First,
    Lookup(i64),
}

/// XRANGE and XREVRANGE may straddle a concurrent prune. Reuse an observed
/// record only when it already identifies the end of the eligible prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures
        plan.is_some() == (0 < first <= through && limit > 0),
        plan.is_some() ==> ({
            let (more, record) = plan.unwrap();
            let end = if first as int + limit as int - 1 < through {
                first as int + limit as int - 1
            } else { through as int };
            more == (last > end) && match record {
                TrimRecord::Last => last <= end,
                TrimRecord::First => last > end && end == first,
                TrimRecord::Lookup(at) => last > end && first < at <= through && at == end,
            }
        })
))]
pub(crate) fn trim_record(
    first: i64,
    last: i64,
    through: i64,
    limit: usize,
) -> Option<(bool, TrimRecord)> {
    let end = batch_end(first, through, limit)?;
    let record = if last <= end {
        TrimRecord::Last
    } else if first == end {
        TrimRecord::First
    } else {
        TrimRecord::Lookup(end)
    };
    Some((last > end, record))
}

/// Inclusive watermark shared by archive deletion and active-page pruning.
#[cfg_attr(verus_keep_ghost, verus_spec(cut =>
    ensures cut <= requested && cut <= last && (cut == requested || cut == last)
))]
pub(crate) fn prune_through(requested: i64, last: i64) -> i64 {
    requested.min(last)
}

/// Pin the watermark and the kind of archive update to the same endpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures
        plan.0 <= through && plan.0 <= last,
        plan.1 == (last <= through),
        plan.1 ==> plan.0 == last,
        !plan.1 ==> plan.0 == through && plan.0 < last
))]
pub(crate) fn archive_prune(through: i64, last: i64) -> (i64, bool) {
    let end = prune_through(through, last);
    (end, end == last)
}

pub const PAGE: usize = 256;

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        (result == Ok::<bool, &str>(true)) == (stored@ == expected@ && revision > 0),
        (result == Ok::<bool, &str>(false)) == (stored@ == expected@ && revision == 0),
        result.is_err() == (stored@ != expected@ || revision < 0)
))]
pub(crate) fn snapshot_has_payload(
    stored: &str,
    expected: &str,
    revision: i64,
) -> Result<bool, &'static str> {
    if stored != expected {
        Err("stream already bound to another event store")
    } else if revision < 0 {
        Err("invalid snapshot revision")
    } else {
        Ok(revision > 0)
    }
}

/// Legacy buckets cover revisions (bucket * PAGE, (bucket + 1) * PAGE].
#[cfg_attr(verus_keep_ghost, verus_spec(bucket =>
    ensures
        bucket.is_some() == (revision > 0),
        bucket.is_some() ==> 0 <= bucket.unwrap() &&
            bucket.unwrap() as int * (PAGE as int) < revision <= (bucket.unwrap() as int + 1) * PAGE as int
))]
pub(crate) fn legacy_bucket(revision: i64) -> Option<i64> {
    if revision <= 0 {
        return None;
    }
    Some((revision - 1) / PAGE as i64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(window =>
    ensures
        window.is_some() == (0 < through && after < through && watermark < through),
        window.is_some() ==> ({
            let (start, bucket, last) = window.unwrap();
            0 <= start < through && start >= after && start >= watermark &&
            (start == 0 || start == after || start == watermark) &&
            bucket as int == start as int / PAGE as int &&
            start < last && (last as int) <= start as int + PAGE as int &&
            last as int == if (start as int / PAGE as int + 1) * PAGE as int > i64::MAX {
                i64::MAX as int
            } else { (start as int / PAGE as int + 1) * PAGE as int }
        })
))]
pub(crate) fn read_window(after: i64, through: i64, watermark: i64) -> Option<(i64, i64, i64)> {
    let start = after.max(0).max(watermark);
    if start >= through {
        return None;
    }
    let bucket = start / PAGE as i64;
    let last = if bucket >= i64::MAX / PAGE as i64 {
        i64::MAX
    } else {
        (bucket + 1) * PAGE as i64
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bucket as int * PAGE as int <= start < (bucket as int + 1) * PAGE as int);
        assert(bucket as int == start as int / PAGE as int);
        assert(start < last);
        assert(last as int <= start as int + PAGE as int);
    }
    Some((start, bucket, last))
}

#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == (maximum.is_some() && bytes <= maximum.unwrap())
))]
pub(crate) fn payload_fits(bytes: usize, maximum: Option<usize>) -> bool {
    match maximum {
        Some(max) => bytes <= max,
        None => false,
    }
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

#[cfg_attr(verus_keep_ghost, verus_spec(valid => ensures valid == (minimum >= 0)))]
pub(crate) fn valid_minimum(minimum: i64) -> bool {
    minimum >= 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures result.is_ok() == (head == 0)
))]
pub(crate) fn check_unbound_head(head: i64) -> Result<(), &'static str> {
    if head == 0 {
        Ok(())
    } else {
        Err("unbound nonempty stream: confirm the original provider and restore before projecting")
    }
}

pub(crate) enum ProjectionAction {
    Behind,
    Empty,
    Put,
}

#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (action is Behind) == (minimum < 0 || revision < minimum),
        (action is Empty) == (minimum == 0 && revision == 0),
        (action is Put) == (0 <= minimum <= revision && revision > 0)
))]
pub(crate) fn projection_action(revision: i64, minimum: i64) -> ProjectionAction {
    if !valid_minimum(minimum) || revision < minimum {
        ProjectionAction::Behind
    } else if revision == 0 {
        ProjectionAction::Empty
    } else {
        ProjectionAction::Put
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(matches => ensures matches == (stored@ == requested@)))]
pub(crate) fn projection_id(stored: &str, requested: &str) -> bool {
    stored == requested
}

/// A deletion carries no user fields. Recreating an ID requires its current revision.
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(not(verus_keep_ghost), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    not(verus_keep_ghost),
    serde(tag = "kind", content = "data", deny_unknown_fields)
)]
pub enum State<T> {
    Live(T),
    Deleted,
}

#[cfg_attr(verus_keep_ghost, verus_spec(deleted =>
    ensures deleted == (state is Deleted)
))]
pub(crate) fn is_deleted<T>(state: &State<T>) -> bool {
    matches!(state, State::Deleted)
}

#[cfg_attr(verus_keep_ghost, verus_spec(valid => ensures valid == (id.len() > 0)))]
pub(crate) fn valid_crud_id(id: &[u8]) -> bool {
    !id.is_empty()
}

/// A committed source version or a rejected compare-and-set.
#[derive(Debug, PartialEq, Eq)]
pub enum WriteResult {
    Committed(i64),
    Conflict,
}

pub(crate) struct CrudWrite {
    pub create: bool,
    pub revision: i64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures
        plan.is_some() == (id.len() > 0 && 0 <= expected < i64::MAX &&
            (expected > 0 || !delete)),
        plan.is_some() ==> plan.unwrap().create == (expected == 0),
        plan.is_some() ==> plan.unwrap().revision as int == expected as int + 1
))]
pub(crate) fn crud_write(id: &[u8], expected: i64, delete: bool) -> Option<CrudWrite> {
    if !valid_crud_id(id) || expected < 0 || (expected == 0 && delete) {
        return None;
    }
    Some(CrudWrite {
        create: expected == 0,
        revision: expected.checked_add(1)?,
    })
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        (result is Committed) == (if plan.create { inserted } else { matched == 1 }),
        result is Committed ==> result == WriteResult::Committed(plan.revision)
))]
pub(crate) fn crud_receipt(plan: CrudWrite, inserted: bool, matched: u64) -> WriteResult {
    let accepted = if plan.create { inserted } else { matched == 1 };
    if accepted {
        WriteResult::Committed(plan.revision)
    } else {
        WriteResult::Conflict
    }
}

/// A single read of a versioned projection.
#[derive(Debug, PartialEq, Eq)]
pub enum QueryResult<T> {
    Missing,
    Behind { revision: i64 },
    Ready { revision: i64, value: T },
}

/// Decode even a stale row. Its decoding error takes precedence over lag.
#[cfg_attr(verus_keep_ghost, verus_spec(answer =>
    ensures match row {
        None => answer == Ok::<QueryResult<T>, E>(QueryResult::Missing),
        Some((_, Err(error))) => answer == Err::<QueryResult<T>, E>(error),
        Some((revision, Ok(value))) => if revision < minimum {
            answer == Ok::<QueryResult<T>, E>(QueryResult::Behind { revision })
        } else {
            answer == Ok::<QueryResult<T>, E>(QueryResult::Ready { revision, value })
        },
    }
))]
pub(crate) fn query_result<T, E>(
    minimum: i64,
    row: Option<(i64, Result<T, E>)>,
) -> Result<QueryResult<T>, E> {
    let Some((revision, decoded)) = row else {
        return Ok(QueryResult::Missing);
    };
    let value = decoded?;
    if revision < minimum {
        Ok(QueryResult::Behind { revision })
    } else {
        Ok(QueryResult::Ready { revision, value })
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

#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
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

#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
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
    proof! { vstd::assert_seqs_equal!(bytes@, stream@); }
    true
}

#[cfg_attr(not(feature = "elasticsearch"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(params =>
    ensures params[0] == ("version", version), params[1] == ("version_type", "external")
))]
pub(crate) fn external_version_query(version: &str) -> [(&str, &str); 2] {
    [("version", version), ("version_type", "external")]
}

#[cfg_attr(not(feature = "elasticsearch"), allow(dead_code))]
pub(crate) enum ElasticResponse {
    Receipt,
    Conflict,
    Redirect,
    HttpError,
}

#[cfg_attr(not(feature = "elasticsearch"), allow(dead_code))]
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

#[cfg_attr(not(feature = "elasticsearch"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(confirmed =>
    ensures confirmed == (received_id.is_some() && received_id.unwrap()@ == id@ &&
        received == Some(requested) && result.is_some() &&
        (result.unwrap()@ == "created"@ || result.unwrap()@ == "updated"@))
))]
pub(crate) fn elastic_receipt(
    id: &str,
    received_id: Option<&str>,
    received: Option<i64>,
    requested: i64,
    result: Option<&str>,
) -> bool {
    let (Some(actual), Some(result)) = (received_id, result) else {
        return false;
    };
    actual == id && received == Some(requested) && (result == "created" || result == "updated")
}

#[cfg_attr(not(feature = "elasticsearch"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(ignored =>
    ensures ignored == (error.is_some() && error.unwrap()@ == "version_conflict_engine_exception"@)
))]
pub(crate) fn elastic_version_conflict(error: Option<&str>) -> bool {
    match error {
        Some(kind) => kind == "version_conflict_engine_exception",
        None => false,
    }
}

#[cfg_attr(not(feature = "elasticsearch"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == ((scheme@ == "http"@ || scheme@ == "https"@) &&
        host && index && !query && !fragment)
))]
pub(crate) fn elastic_index(
    scheme: &str,
    host: bool,
    index: bool,
    query: bool,
    fragment: bool,
) -> bool {
    (scheme == "http" || scheme == "https") && host && index && !query && !fragment
}
