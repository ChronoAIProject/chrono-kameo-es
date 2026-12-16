//! Decisions used by live audience commands and the three-peer workload.
use std::ops::Range;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::StringSliceAdditionalSpecFns};

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PEERS: usize = 3;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_OPERATIONS: usize = 1_000_000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_CLIENTS: usize = 256;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const TOP_LIMIT: u32 = 10;

#[cfg_attr(verus_keep_ghost, verus_spec(count =>
    ensures count == if rows <= 10 { rows } else { 10usize }
))]
pub(crate) fn top_count(rows: usize) -> usize {
    rows.min(TOP_LIMIT as usize)
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key == if bytes <= 4096 { candidate } else { None }
))]
pub(crate) fn cache_fill(candidate: Option<String>, bytes: usize) -> Option<String> {
    if bytes <= 4096 {
        candidate
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == (3 <= count <= 1_000_000)
))]
pub(crate) fn valid_load(count: usize) -> bool {
    (PEERS..=MAX_OPERATIONS).contains(&count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == (1 <= clients <= 256)
))]
pub(crate) fn valid_clients(clients: usize) -> bool {
    clients > 0 && clients <= MAX_CLIENTS
}

#[cfg_attr(verus_keep_ghost, verus_spec(n =>
    requires 3 <= results <= MAX_OPERATIONS, 3 <= requests <= MAX_OPERATIONS,
             1 <= clients <= MAX_CLIENTS,
    ensures 3 <= n <= results, n <= requests, n <= 3 * clients,
            n == results || n == requests || n == 3 * clients
))]
pub(crate) fn warmup_size(results: usize, requests: usize, clients: usize) -> usize {
    (PEERS * clients).min(results).min(requests)
}

#[cfg_attr(verus_keep_ghost, verus_spec(count =>
    ensures count.is_some() == (1 <= samples <= 10_000),
            count.is_some() ==> count.unwrap() == 2 * samples
))]
pub(crate) fn deliveries(samples: usize) -> Option<usize> {
    if (1..=10_000).contains(&samples) {
        Some(samples * 2)
    } else {
        None
    }
}

pub(crate) struct Fixture {
    pub(crate) result: usize,
    pub(crate) player: usize,
    pub(crate) points: i32,
    pub(crate) expected: &'static str,
}

#[cfg_attr(verus_keep_ghost, verus_spec(score =>
    ensures score.result == if duplicate { 0 } else { index },
            score.player == score.result % 32,
            score.points == 1 + score.result % 7,
            score.expected@ == if duplicate { "duplicate"@ } else { "recorded"@ }
))]
pub(crate) fn fixture(index: usize, duplicate: bool) -> Fixture {
    let result = if duplicate { 0 } else { index };
    Fixture {
        result,
        player: result % 32,
        points: 1 + (result % 7) as i32,
        expected: if duplicate { "duplicate" } else { "recorded" },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(end =>
    ensures
        end.is_some() == (count > 0 && start as int + count as int <= 1_000_000),
        end.is_some() ==> end.unwrap() as int == start as int + count as int
))]
pub(crate) fn range_end(start: usize, count: usize) -> Option<usize> {
    let end = start.checked_add(count)?;
    if count > 0 && end <= MAX_OPERATIONS {
        Some(end)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(range =>
    ensures range.is_ok() == (count > 0 && start + count <= MAX_OPERATIONS),
            range.is_ok() ==> range.unwrap().start == start && range.unwrap().end == start + count
))]
pub(crate) fn checked_range(start: usize, count: usize) -> Result<Range<usize>, &'static str> {
    let end = range_end(start, count).ok_or("empty range or end exceeds 1000000")?;
    Ok(start..end)
}

// A worker's end and its successor's start use the same exclusive boundary.
#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn boundary(total: usize, peer: int) -> int {
        peer * (total as int / 3) + if peer < total as int % 3 { peer } else { total as int % 3 }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(offset =>
    requires peer <= 3,
    ensures
        offset <= total,
        offset as int == boundary(total, peer as int),
        peer == 0 ==> offset == 0,
        peer == 3 ==> offset == total
))]
pub(crate) fn shard_boundary(total: usize, peer: usize) -> usize {
    let q = total / PEERS;
    let r = total % PEERS;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(total == 3 * q + r);
        assert(peer == 0 ==> peer * q == 0) by (nonlinear_arith);
        assert(peer == 3 ==> peer * q == 3 * q) by (nonlinear_arith);
        assert(peer * q <= 3 * q) by (nonlinear_arith)
            requires peer <= 3, q >= 0;
    }
    peer * q + peer.min(r)
}

#[cfg_attr(verus_keep_ghost, verus_spec(range =>
    requires index < PEERS,
    ensures range.start == boundary(total, index as int), range.end == boundary(total, index + 1),
            range.start <= range.end <= total, total >= PEERS ==> range.start < range.end,
            index == 0 ==> range.start == 0, index == 2 ==> range.end == total
))]
pub(crate) fn shard(total: usize, index: usize) -> Range<usize> {
    #[cfg(verus_keep_ghost)]
    proof! { assert(index == 0 || index == 1 || index == 2); }
    shard_boundary(total, index)..shard_boundary(total, index + 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(value =>
    requires sorted.len() > 0, 1 <= percent <= 100,
    ensures exists|i: int| 0 <= i < sorted.len() && #[trigger] sorted[i] == value
        && i * 100 < sorted.len() * percent <= (i + 1) * 100
))]
pub(crate) fn percentile(sorted: &[u64], percent: usize) -> u64 {
    sorted[percentile_index(sorted.len(), percent)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(index =>
    requires samples > 0, 1 <= percent <= 100,
    ensures
        index < samples,
        index as int * 100 < samples as int * percent as int <= (index as int + 1) * 100
))]
pub(crate) fn percentile_index(samples: usize, percent: usize) -> usize {
    // usize is at most 64 bits on the supported platforms.
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 < samples as int * percent as int <= 100 * samples as int) by (nonlinear_arith)
            requires samples > 0, 1 <= percent <= 100;
        assert(samples <= u64::MAX);
    }
    let product = samples as u128 * percent as u128;
    ((product - 1) / 100) as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == (1 <= ttl_ms <= 60_000)
))]
pub(crate) fn valid_lease(ttl_ms: u64) -> bool {
    ttl_ms > 0 && ttl_ms <= 60_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == (1 <= wait_ms <= 5_000)
))]
pub(crate) fn valid_wait(wait_ms: u64) -> bool {
    wait_ms > 0 && wait_ms <= 5_000
}

/// Keep the previous inbox until the replacement has an acknowledged subscription.
#[cfg_attr(verus_keep_ghost, verus_spec(reply =>
    ensures match outcome {
        Ok(new) => reply.is_ok() && *final(subscription) == Some(new),
        Err(err) => reply == Result::<(), E>::Err(err) && *final(subscription) == *old(subscription),
    }
))]
pub(crate) fn finish_subscribe<C, E>(
    subscription: &mut Option<C>,
    outcome: Result<C, E>,
) -> Result<(), E> {
    *subscription = Some(outcome?);
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(slot).is_none()
))]
pub(crate) fn disconnect<C>(slot: &mut Option<C>) {
    *slot = None;
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures match old(first) {
        None => *final(first) == Some(error),
        Some(_) => *final(first) == *old(first),
    }
))]
pub(crate) fn remember_failure<E>(first: &mut Option<E>, error: E) {
    if first.is_none() {
        *first = Some(error);
    }
}

/// Apply Tokio's timeout / stream-closed / delivered result to the receiver.
/// Closed streams must be removed before the next command can reuse them.
#[cfg_attr(verus_keep_ghost, verus_spec(reply =>
    ensures
        match input {
            Err(_) => reply == Result::<Option<M>, ()>::Ok(None) && *final(subscription) == *old(subscription),
            Ok(None) => reply == Result::<Option<M>, ()>::Err(()) && final(subscription).is_none(),
            Ok(Some(message)) => reply == Result::<Option<M>, ()>::Ok(Some(message)) && *final(subscription) == *old(subscription),
        }
))]
pub(crate) fn finish_receive<C, M, E>(
    subscription: &mut Option<C>,
    input: Result<Option<M>, E>,
) -> Result<Option<M>, ()> {
    match input {
        Err(_) => Ok(None),
        Ok(None) => {
            *subscription = None;
            Err(())
        }
        Ok(Some(message)) => Ok(Some(message)),
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    // Points owed to one player by the first n distinct fixture results.
    pub open spec fn player_points(n: nat, player: int) -> int
        decreases n,
    {
        if n == 0 { 0 } else {
            let index = n - 1;
            player_points(index as nat, player)
                + if index % 32 == player { 1 + index % 7 } else { 0 }
        }
    }
}

/// Independent benchmark oracle; the scoring workers construct their own requests.
#[cfg_attr(verus_keep_ghost, verus_spec(totals =>
    requires results <= MAX_OPERATIONS,
    ensures forall|p: int| 0 <= p < 32 ==> #[trigger] totals[p] == player_points(results as nat, p)
))]
pub(crate) fn expected_points(results: usize) -> [i64; 32] {
    let mut totals = [0_i64; 32];
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant index <= results <= MAX_OPERATIONS,
                  forall|p: int| 0 <= p < 32 ==> 0 <= #[trigger] totals[p] <= 7 * index,
                  forall|p: int| 0 <= p < 32 ==> #[trigger] totals[p] == player_points(index as nat, p),
        decreases results - index
    ))]
    while index < results {
        let player = index % 32;
        totals[player] += 1 + (index % 7) as i64;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|p: int| 0 <= p < 32 implies #[trigger] totals[p] == player_points((index + 1) as nat, p) by {
                reveal_with_fuel(player_points, 2);
            }
        }
        index += 1;
    }
    totals
}

#[cfg_attr(verus_keep_ghost, verus_spec(name =>
    requires player < 32,
    ensures name@.len() == 3, name@[0] == 'p',
            name@[1] as int == 48 + player / 10, name@[2] as int == 48 + player % 10
))]
pub(crate) fn player_name(player: usize) -> String {
    #[cfg(verus_keep_ghost)]
    proof! { reveal_strlit("p"); }
    let mut name = "p".to_owned();
    name.push((b'0' + (player / 10) as u8) as char);
    name.push((b'0' + (player % 10) as u8) as char);
    name
}

// The 32 player names have equal-width decimal suffixes, so the smaller index wins ties.
#[cfg_attr(verus_keep_ghost, verus_spec(best =>
    ensures best < 32,
            forall|p: int| 0 <= p < 32 ==> #[trigger] points[p] <= points[best as int],
            forall|p: int| 0 <= p < best ==> #[trigger] points[p] < points[best as int]
))]
fn first_best(points: &[i64; 32]) -> usize {
    let mut best = 0;
    let mut i = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant best < i <= 32,
                  forall|p: int| 0 <= p < i ==> #[trigger] points[p] <= points[best as int],
                  forall|p: int| 0 <= p < best ==> #[trigger] points[p] < points[best as int],
        decreases 32 - i
    ))]
    while i < 32 {
        if points[i] > points[best] {
            best = i;
        }
        i += 1;
    }
    best
}

#[cfg(verus_keep_ghost)]
verus! {
    spec fn pending(points: [i64; 32]) -> Set<int> {
        Seq::new(32, |i: int| i).to_set().filter(|p: int| points[p] > 0)
    }

    pub open spec fn ranked(rows: Seq<(usize, i64)>, points: [i64; 32]) -> bool {
        &&& forall|i: int| 0 <= i < rows.len() ==> {
            &&& (#[trigger] rows[i]).0 < 32
            &&& rows[i].1 == points[rows[i].0 as int] > 0
        }
        &&& forall|i: int, j: int| 0 <= i < j < rows.len() ==>
            ((#[trigger] rows[i]).1 > (#[trigger] rows[j]).1 ||
             (rows[i].1 == rows[j].1 && rows[i].0 < rows[j].0))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(rows =>
    ensures ranked(rows@, points),
            forall|p: int| 0 <= p < 32 && #[trigger] points[p] > 0 ==>
                rows@.contains((p as usize, points[p]))
))]
pub(crate) fn ranked_players(points: [i64; 32]) -> Vec<(usize, i64)> {
    let mut left = points;
    let mut rows = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant ranked(rows@, points),
            forall|p: int| 0 <= p < 32 ==> (#[trigger] left[p] == #[trigger] points[p] ||
                (left[p] == 0 && rows@.contains((p as usize, points[p])))),
            forall|i: int, p: int| 0 <= i < rows.len() && 0 <= p < 32 ==>
                ((#[trigger] rows@[i]).1 > #[trigger] left[p] ||
                  (rows@[i].1 == left[p] && rows@[i].0 < p)),
        decreases pending(left).len()
    ))]
    loop {
        let best = first_best(&left);
        if left[best] <= 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|p: int| 0 <= p < 32 && #[trigger] points[p] > 0 implies
                    rows@.contains((p as usize, points[p])) by {
                    assert(left[p] <= left[best as int]);
                }
            }
            return rows;
        }
        #[cfg(verus_keep_ghost)]
        let prior: Ghost<([i64; 32], Seq<(usize, i64)>)> = verus_exec_expr!(Ghost((left, rows@)));
        rows.push((best, left[best]));
        left[best] = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (old_points, old_rows) = prior@;
            let b = best as int;
            let indices = Seq::new(32, |i: int| i);
            assert(indices[b] == b);
            assert(indices.contains(b));
            assert(pending(old_points).contains(b));
            assert(pending(left) == pending(old_points).remove(b));
            assert forall|p: int| 0 <= p < 32 implies
                (#[trigger] left[p] == points[p] || (left[p] == 0 && rows@.contains((p as usize, points[p])))) by {
                if p == b {
                    assert(rows@[old_rows.len() as int] == (best, points[b]));
                } else if left[p] != points[p] {
                    let i = choose|i: int| 0 <= i < old_rows.len() && old_rows[i] == (p as usize, points[p]);
                    assert(rows@[i] == old_rows[i]);
                }
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ranking =>
    requires results <= MAX_OPERATIONS,
    ensures exists|rows: Seq<(usize, i64)>, points: [i64; 32]| {
        &&& ranked(rows, points)
        &&& forall|p: int| 0 <= p < 32 ==> #[trigger] points[p] == player_points(results as nat, p)
        &&& forall|p: int| 0 <= p < 32 && #[trigger] points[p] > 0 ==> rows.contains((p as usize, points[p]))
        &&& rows.len() == ranking.len()
        &&& forall|i: int| 0 <= i < rows.len() ==> {
            &&& (#[trigger] ranking[i]).1 == rows[i].1
            &&& ranking[i].0@.len() == 3 && ranking[i].0@[0] == 'p'
            &&& ranking[i].0@[1] as int == 48 + rows[i].0 / 10
            &&& ranking[i].0@[2] as int == 48 + rows[i].0 % 10
        }
    }
))]
pub(crate) fn expected_ranking(results: usize) -> Vec<(String, i64)> {
    let totals = expected_points(results);
    let rows = ranked_players(totals);
    let mut ranking: Vec<(String, i64)> = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i == ranking.len() <= rows.len(), ranked(rows@, totals),
            forall|j: int| 0 <= j < i ==> {
                &&& (#[trigger] ranking[j]).1 == rows[j].1
                &&& ranking[j].0@.len() == 3 && ranking[j].0@[0] == 'p'
                &&& ranking[j].0@[1] as int == 48 + rows[j].0 / 10
                &&& ranking[j].0@[2] as int == 48 + rows[j].0 % 10
            },
        decreases rows.len() - i
    ))]
    while i < rows.len() {
        let (player, points) = rows[i];
        ranking.push((player_name(player), points));
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ranked(rows@, totals));
    }
    ranking
}

#[cfg_attr(verus_keep_ghost, verus_spec(same =>
    ensures same == (left@ == right@)
))]
fn same_phase(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= left.len(), left.len() == right.len(),
                  forall |j: int| 0 <= j < i ==> #[trigger] left[j] == right[j],
        decreases left.len() - i
    ))]
    while i < left.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ == right@); }
    true
}

/// Only a staff phase can replace the current value and begin a new 120-second lease.
#[cfg_attr(verus_keep_ghost, verus_spec(lease =>
    ensures
        lease.is_some() == (phase.spec_bytes().len() <= 7 && (
            phase.spec_bytes() == "warmup".spec_bytes() || phase.spec_bytes() == "running".spec_bytes() ||
            phase.spec_bytes() == "paused".spec_bytes())),
        lease.is_some() ==> lease.unwrap() == 120,
))]
pub(crate) fn phase_lease(phase: &str) -> Option<u32> {
    let bytes = phase.as_bytes();
    if bytes.len() <= 7
        && (same_phase(bytes, "warmup".as_bytes())
            || same_phase(bytes, "running".as_bytes())
            || same_phase(bytes, "paused".as_bytes()))
    {
        Some(120)
    } else {
        None
    }
}
