//! Revision decisions used by command execution, replay and checkpoint cleanup.
use std::future::Future;
#[cfg(verus_keep_ghost)]
use vstd::{future::FutureAdditionalSpecFns, prelude::*};

/// Revision zero denotes an empty stream. A new event must have a positive
/// representable revision, whether it is folded locally or sent to a store.
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures
        next.is_some() == (0 <= current < i64::MAX),
        next.is_some() ==> next.unwrap() as int == current as int + 1
))]
pub(crate) fn next_revision(current: i64) -> Option<i64> {
    if current < 0 {
        None
    } else {
        current.checked_add(1)
    }
}

/// Each page retains the last observed revision separately from the last fold.
/// After a gap, validate the rest of the page so a later duplicate or reversed
/// record cannot be mistaken for a recoverable prune.
pub(crate) struct ReplayPage {
    pub(crate) applied: i64,
    pub(crate) seen: i64,
    pub(crate) end: i64,
}

pub(crate) enum PageStep {
    Fold,
    Skip,
    Invalid,
}

#[cfg_attr(verus_keep_ghost, verus_spec(page =>
    ensures
        page.is_some() == (0 <= after <= end),
        page.is_some() ==> page.unwrap().applied == after && page.unwrap().seen == after && page.unwrap().end == end
))]
pub(crate) fn replay_page(after: i64, end: i64) -> Option<ReplayPage> {
    if after < 0 || end < after {
        None
    } else {
        Some(ReplayPage {
            applied: after,
            seen: after,
            end,
        })
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        page.end == old(page).end,
        0 <= old(page).applied <= old(page).seen <= old(page).end ==>
            0 <= old(page).applied <= page.applied <= page.seen <= page.end,
        matches!(step, PageStep::Invalid) == !(old(page).seen < revision <= page.end),
        matches!(step, PageStep::Invalid) ==> page.seen == old(page).seen && page.applied == old(page).applied,
        !matches!(step, PageStep::Invalid) ==> page.seen == revision,
        matches!(step, PageStep::Fold) == (
            old(page).applied == old(page).seen && old(page).applied >= 0 &&
            revision as int == old(page).applied as int + 1 && revision <= page.end),
        matches!(step, PageStep::Fold) ==> page.applied == revision,
        matches!(step, PageStep::Skip) ==> page.applied == old(page).applied,
        old(page).applied < old(page).seen ==> page.applied < page.seen
))]
pub(crate) fn observe(page: &mut ReplayPage, revision: i64) -> PageStep {
    if revision <= page.seen || revision > page.end {
        return PageStep::Invalid;
    }
    let contiguous = page.applied == page.seen && next_revision(page.applied) == Some(revision);
    page.seen = revision;
    if contiguous {
        page.applied = revision;
        PageStep::Fold
    } else {
        PageStep::Skip
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(gap => ensures gap == (page.applied < page.seen)))]
pub(crate) fn has_gap(page: &ReplayPage) -> bool {
    page.applied < page.seen
}

pub(crate) enum DeliveryAction {
    CheckConfirmation,
    Append,
    InvalidRevision,
    Gap,
}

#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        matches!(action, DeliveryAction::InvalidRevision) == (head < 0 || revision <= 0),
        matches!(action, DeliveryAction::CheckConfirmation) == (0 < revision <= head),
        matches!(action, DeliveryAction::Append) == (head >= 0 && revision as int == head as int + 1),
        matches!(action, DeliveryAction::Gap) == (head >= 0 && revision as int > head as int + 1)
))]
pub(crate) fn delivery_action(head: i64, revision: i64) -> DeliveryAction {
    if head < 0 || revision <= 0 {
        DeliveryAction::InvalidRevision
    } else if revision <= head {
        DeliveryAction::CheckConfirmation
    } else if next_revision(head) == Some(revision) {
        DeliveryAction::Append
    } else {
        DeliveryAction::Gap
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(due =>
    ensures due == (count.is_some() && count.unwrap() > 0 &&
        revision as int >= snapshot as int + count.unwrap() as int)
))]
pub(crate) fn checkpoint_due(revision: i64, snapshot: i64, count: Option<usize>) -> bool {
    match count {
        Some(count) => count > 0 && revision as i128 - snapshot as i128 >= count as i128,
        None => false,
    }
}

/// The head can still be redelivered. Keep it until a receipt confirms it.
#[cfg_attr(verus_keep_ghost, verus_spec(limit =>
    ensures limit >= 0, revision > 0 ==> limit as int + 1 == revision,
            revision <= 0 ==> limit == 0
))]
fn before(revision: i64) -> i64 {
    if revision <= 0 {
        0
    } else {
        revision - 1
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(limit =>
    ensures
        limit >= 0,
        head <= 0 ==> limit == 0,
        head > 0 ==> limit < head,
        first.is_some() && first.unwrap() > 0 ==> limit < first.unwrap(),
        first.is_some() && first.unwrap() <= 0 ==> limit == 0,
        head > 0 && (first.is_none() || head <= first.unwrap()) ==> limit as int + 1 == head,
        first.is_some() && 0 < first.unwrap() < head ==> limit as int + 1 == first.unwrap()
))]
pub(crate) fn recovery_prune_limit(head: i64, first: Option<i64>) -> i64 {
    let limit = before(head);
    match first {
        Some(revision) => limit.min(before(revision)),
        None => limit,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(limit =>
    ensures
        limit >= 0,
        snapshot >= 0 ==> limit <= snapshot,
        snapshot <= 0 ==> limit == 0,
        receipt.is_some() && receipt.unwrap() >= 0 ==> limit <= receipt.unwrap(),
        receipt.is_some() && receipt.unwrap() <= 0 ==> limit == 0,
        0 < snapshot && receipt.is_none() ==> limit as int + 1 == snapshot,
        0 <= snapshot && receipt.is_some() && snapshot <= receipt.unwrap() ==> limit == snapshot,
        receipt.is_some() && 0 <= receipt.unwrap() <= snapshot ==> limit == receipt.unwrap()
))]
pub(crate) fn checkpoint_limit(snapshot: i64, receipt: Option<i64>) -> i64 {
    match receipt {
        Some(revision) => snapshot.min(revision).max(0),
        None => before(snapshot),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(limit =>
    ensures
        limit.is_some() == (capacity > 0 && confirmed > 0 && head >= capacity as int),
        limit.is_some() ==> 0 < limit.unwrap() <= confirmed,
        limit.is_some() ==> limit.unwrap() as int <= head as int - capacity as int + 1,
        limit.is_some() ==> limit.unwrap() == confirmed || limit.unwrap() as int == head as int - capacity as int + 1
))]
pub(crate) fn capacity_cleanup_limit(head: i64, capacity: u32, confirmed: i64) -> Option<i64> {
    if capacity == 0 || confirmed <= 0 || head < capacity as i64 {
        return None;
    }
    Some(confirmed.min(head - capacity as i64 + 1))
}

#[cfg_attr(verus_keep_ghost, verus_spec(done =>
    ensures done == (0 <= through <= confirmed)
))]
pub(crate) fn flush_complete(confirmed: i64, through: i64) -> bool {
    through >= 0 && confirmed >= through
}

/// Aggregate state at the last published revision.
#[derive(Default)]
pub struct Versioned<A> {
    pub revision: i64,
    pub state: A,
}

/// Only an affirmative append response may publish the staged fold.
#[cfg_attr(verus_keep_ghost, verus_spec(published =>
    ensures
        published == acknowledged,
        published ==> *current == staged,
        !published ==> *current == *old(current)
))]
pub(crate) fn publish_durable<A>(
    current: &mut Versioned<A>,
    staged: Versioned<A>,
    acknowledged: bool,
) -> bool {
    if acknowledged {
        *current = staged;
    }
    acknowledged
}

/// A rejection remains final only at the revision on which it was decided.
/// The caller handles a replay gap by restoring a new snapshot.
pub(crate) enum Refreshed {
    SameRevision,
    Advanced,
    Regressed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        matches!(result, Refreshed::SameRevision) == (after == before),
        matches!(result, Refreshed::Advanced) == (after > before),
        matches!(result, Refreshed::Regressed) == (after < before)
))]
pub(crate) fn refreshed(before: i64, after: i64) -> Refreshed {
    if after > before {
        Refreshed::Advanced
    } else if after == before {
        Refreshed::SameRevision
    } else {
        Refreshed::Regressed
    }
}

/// A user fold can mutate before failing, and a cancelled queue admission may
/// have reached the broker. Move state out of the handle before either action.
/// Only the caller's success path puts the staged state back.
#[cfg_attr(verus_keep_ghost, verus_spec(staged =>
    ensures
        current.is_none(),
        staged.is_some() == old(current).is_some(),
        staged.is_some() ==> staged.unwrap().state == old(current).unwrap().state,
        staged.is_some() ==> staged.unwrap().revision == next
))]
pub(crate) fn stage_local<A>(
    current: &mut Option<Versioned<A>>,
    next: i64,
) -> Option<Versioned<A>> {
    let mut staged = current.take()?;
    staged.revision = next;
    Some(staged)
}

/// A durable journal write or an exact redelivery match, tied to this delivery.
/// The runtime instantiates D with a borrow of the broker delivery.
pub(crate) struct ConfirmedDelivery<D>(D);

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) closed spec fn confirmed_item<D>(proof: ConfirmedDelivery<D>) -> D { proof.0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(confirmed =>
    ensures confirmed.is_some() == durable,
            confirmed.is_some() ==> confirmed_item(confirmed.unwrap()) == delivery
))]
pub(crate) fn confirm_delivery<D>(delivery: D, durable: bool) -> Option<ConfirmedDelivery<D>> {
    if durable {
        Some(ConfirmedDelivery(delivery))
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(item => ensures item == confirmed_item(*confirmed)))]
pub(crate) fn delivery_for_ack<'a, D>(confirmed: &ConfirmedDelivery<&'a D>) -> &'a D {
    confirmed.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures match outcome {
        Ok(()) => result == Result::<D, E>::Ok(confirmed_item(confirmed)),
        Err(e) => result == Result::<D, E>::Err(e),
    }
))]
pub(crate) fn finish_ack<D, E>(
    confirmed: ConfirmedDelivery<D>,
    outcome: Result<(), E>,
) -> Result<D, E> {
    outcome?;
    Ok(confirmed.0)
}

/// Revision of a snapshot returned by the state store or successfully saved.
/// A missing snapshot establishes coverage through zero.
pub(crate) struct DurableSnapshot(i64);

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) closed spec fn saved_at(snapshot: DurableSnapshot) -> i64 { snapshot.0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(snapshot =>
    ensures saved_at(snapshot) == if loaded.is_some() { loaded.unwrap() } else { 0 }
))]
pub(crate) fn loaded_snapshot(loaded: Option<i64>) -> DurableSnapshot {
    DurableSnapshot(loaded.unwrap_or(0))
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        match result {
            Ok(snapshot) => outcome.is_ok() && saved_at(snapshot) == revision,
            Err(e) => outcome == Result::<(), E>::Err(e),
        }
))]
pub(crate) fn saved_snapshot<E>(
    revision: i64,
    outcome: Result<(), E>,
) -> Result<DurableSnapshot, E> {
    outcome?;
    Ok(DurableSnapshot(revision))
}

#[cfg_attr(verus_keep_ghost, verus_spec(revision => ensures revision == saved_at(*snapshot)))]
pub(crate) fn saved_revision(snapshot: &DurableSnapshot) -> i64 {
    snapshot.0
}

/// A cleanup batch has both a pinned snapshot and a receipt-bounded endpoint.
/// Repeated capacity cleanup reuses this plan even if the stream advances.
pub(crate) struct Checkpoint {
    snapshot: DurableSnapshot,
    through: i64,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) closed spec fn checkpoint_saved(plan: Checkpoint) -> int { saved_at(plan.snapshot) as int }
    pub(crate) closed spec fn checkpoint_end(plan: Checkpoint) -> int { plan.through as int }
}

#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures
        checkpoint_saved(plan) == saved_at(snapshot),
        0 <= checkpoint_end(plan),
        !prune || saved_at(snapshot) <= 0 ==> checkpoint_end(plan) == 0,
        checkpoint_end(plan) > 0 ==> prune && checkpoint_end(plan) <= saved_at(snapshot),
        receipt.is_some() && checkpoint_end(plan) > 0 ==> checkpoint_end(plan) <= receipt.unwrap(),
        receipt.is_none() && checkpoint_end(plan) > 0 ==> checkpoint_end(plan) < saved_at(snapshot),
        prune && saved_at(snapshot) > 0 && receipt.is_none() ==> checkpoint_end(plan) + 1 == saved_at(snapshot),
        prune && receipt.is_some() && 0 < receipt.unwrap() <= saved_at(snapshot) ==> checkpoint_end(plan) == receipt.unwrap(),
        prune && receipt.is_some() && 0 < saved_at(snapshot) <= receipt.unwrap() ==> checkpoint_end(plan) == saved_at(snapshot)
))]
pub(crate) fn plan_cleanup(
    snapshot: DurableSnapshot,
    receipt: Option<i64>,
    prune: bool,
) -> Checkpoint {
    let through = if prune {
        checkpoint_limit(snapshot.0, receipt)
    } else {
        0
    };
    Checkpoint { snapshot, through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(saved => ensures saved as int == checkpoint_saved(*plan)))]
pub(crate) fn checkpoint_revision(plan: &Checkpoint) -> i64 {
    plan.snapshot.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(end => ensures end as int == checkpoint_end(*plan)))]
pub(crate) fn prune_through(plan: &Checkpoint) -> i64 {
    plan.through
}

/// Run a dependent operation only after the source confirms its result.
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    requires forall|value: T| first.awaited() && first@ == Ok::<T,E>(value)
        ==> #[trigger] then.requires((value,)),
    ensures first.awaited(),
            match first@ {
                Err(error) => result == Result::<U, E>::Err(error),
                Ok(value) => exists|next: N| #[trigger] then.ensures((value,), next)
                    && next.awaited() && next@ == result,
            }
))]
pub(crate) async fn after_confirmation<F, T, E, C, N, U>(first: F, then: C) -> Result<U, E>
where
    F: Future<Output = Result<T, E>>,
    C: FnOnce(T) -> N,
    N: Future<Output = Result<U, E>>,
{
    let value = first.await?;
    then(value).await
}
