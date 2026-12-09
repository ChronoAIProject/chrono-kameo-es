//! Decisions used by live audience commands and the three-peer workload.
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::StringSliceAdditionalSpecFns};

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PEERS: usize = 3;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_OPERATIONS: usize = 1_000_000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_CLIENTS: usize = 256;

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

// A worker's end and its successor's start use the same exclusive boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(offset =>
    requires peer <= 3,
    ensures
        offset <= total,
        offset as int == peer as int * (total as int / 3)
            + if peer < total as int % 3 { peer as int } else { total as int % 3 },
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
        Ok(new) => reply.is_ok() && *subscription == Some(new),
        Err(err) => reply == Result::<(), E>::Err(err) && *subscription == *old(subscription),
    }
))]
pub(crate) fn finish_subscribe<C, E>(
    subscription: &mut Option<C>,
    outcome: Result<C, E>,
) -> Result<(), E> {
    *subscription = Some(outcome?);
    Ok(())
}

/// Apply Tokio's timeout / stream-closed / delivered result to the receiver.
/// Closed streams must be removed before the next command can reuse them.
#[cfg_attr(verus_keep_ghost, verus_spec(reply =>
    ensures
        match input {
            Err(_) => reply == Result::<Option<M>, ()>::Ok(None) && *subscription == *old(subscription),
            Ok(None) => reply == Result::<Option<M>, ()>::Err(()) && subscription.is_none(),
            Ok(Some(message)) => reply == Result::<Option<M>, ()>::Ok(Some(message)) && *subscription == *old(subscription),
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
    proof! { assert(left@ =~= right@); }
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
