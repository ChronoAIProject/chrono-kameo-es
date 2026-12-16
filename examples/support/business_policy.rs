//! Dispatch to the three order instances, and account for committed projections.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(
    not(verus_keep_ghost),
    derive(Debug, serde::Deserialize, serde::Serialize, PartialEq, Eq)
)]
pub(crate) enum Request {
    MemoryDemo,
    Ship(String),
    Project(String),
    Reconcile,
    Submit(String),
    Enqueue(String),
    Consume,
    ProjectNext,
    Get(String, i64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(arg =>
    ensures arg.is_some() == (args.len() == 3 && args[0]@ == "get"@),
            arg.is_some() ==> arg.unwrap()@ == args[2]@
))]
pub(crate) fn minimum_argument(args: &[String]) -> Option<&str> {
    match args {
        [command, _, revision] if command.as_str() == "get" => Some(revision.as_str()),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const USAGE: &str = "usage: order | order ship|project|submit|enqueue ID | order reconcile|consume|project-next | order get ID [MIN_REVISION]";

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        result.is_ok() == (args.len() == 0 ||
            (args.len() == 1 && (args[0]@ == "reconcile"@ || args[0]@ == "consume"@ ||
                args[0]@ == "project-next"@)) ||
            (args.len() == 2 && (args[0]@ == "ship"@ || args[0]@ == "project"@ ||
                args[0]@ == "submit"@ || args[0]@ == "enqueue"@ || args[0]@ == "get"@)) ||
            (args.len() == 3 && args[0]@ == "get"@ && minimum.is_some())),
        match result {
            Ok(Request::MemoryDemo) => args.len() == 0,
            Ok(Request::Reconcile) => args.len() == 1 && args[0]@ == "reconcile"@,
            Ok(Request::Consume) => args.len() == 1 && args[0]@ == "consume"@,
            Ok(Request::ProjectNext) => args.len() == 1 && args[0]@ == "project-next"@,
            Ok(Request::Ship(id)) => args.len() == 2 && args[0]@ == "ship"@ && id@ == args[1]@,
            Ok(Request::Project(id)) => args.len() == 2 && args[0]@ == "project"@ && id@ == args[1]@,
            Ok(Request::Submit(id)) => args.len() == 2 && args[0]@ == "submit"@ && id@ == args[1]@,
            Ok(Request::Enqueue(id)) => args.len() == 2 && args[0]@ == "enqueue"@ && id@ == args[1]@,
            Ok(Request::Get(id, rev)) => args[0]@ == "get"@ && id@ == args[1]@ &&
                ((args.len() == 2 && rev == 0) || (args.len() == 3 && minimum == Some(rev))),
            Err(message) => message@ == USAGE@,
        }
))]
pub(crate) fn parse_request(
    args: &[String],
    minimum: Option<i64>,
) -> Result<Request, &'static str> {
    match args {
        [] => Ok(Request::MemoryDemo),
        [command, id] if command.as_str() == "ship" => Ok(Request::Ship(id.clone())),
        [command, id] if command.as_str() == "project" => Ok(Request::Project(id.clone())),
        [command] if command.as_str() == "reconcile" => Ok(Request::Reconcile),
        [command, id] if command.as_str() == "submit" => Ok(Request::Submit(id.clone())),
        [command, id] if command.as_str() == "enqueue" => Ok(Request::Enqueue(id.clone())),
        [command] if command.as_str() == "consume" => Ok(Request::Consume),
        [command] if command.as_str() == "project-next" => Ok(Request::ProjectNext),
        [command, id] if command.as_str() == "get" => Ok(Request::Get(id.clone(), 0)),
        [command, id, _] if command.as_str() == "get" => {
            Ok(Request::Get(id.clone(), minimum.ok_or(USAGE)?))
        }
        _ => Err(USAGE),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures match request {
        Request::Ship(id) | Request::Project(id) | Request::Submit(id) |
        Request::Enqueue(id) | Request::Get(id, _) => key.is_some() && key.unwrap()@ == id@,
        Request::MemoryDemo | Request::Reconcile | Request::Consume | Request::ProjectNext => key.is_none(),
    }
))]
pub(crate) fn order_id(request: &Request) -> Option<&str> {
    match request {
        Request::Ship(id)
        | Request::Project(id)
        | Request::Submit(id)
        | Request::Enqueue(id)
        | Request::Get(id, _) => Some(id.as_str()),
        Request::MemoryDemo | Request::Reconcile | Request::Consume | Request::ProjectNext => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(jobs =>
    ensures forall|i: int| 0 <= i < 3 ==> #[trigger] jobs[i] == (
        if match request {
            Request::MemoryDemo => true,
            Request::Reconcile | Request::Consume | Request::ProjectNext => i == 0,
            Request::Ship(_) | Request::Project(_) | Request::Submit(_) |
            Request::Enqueue(_) | Request::Get(_, _) => i == digest as int % 3,
        } { Some(request) } else { None }
    )
))]
pub(crate) fn assignments(request: &Request, digest: u8) -> [Option<&Request>; 3] {
    let slot = match request {
        Request::MemoryDemo => return [Some(request); 3],
        Request::Reconcile | Request::Consume | Request::ProjectNext => 0,
        Request::Ship(_)
        | Request::Project(_)
        | Request::Submit(_)
        | Request::Enqueue(_)
        | Request::Get(_, _) => digest % 3,
    };
    let mut jobs = [None; 3];
    jobs[slot as usize] = Some(request);
    jobs
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key@ == "chrono:orders:v1:"@ + database@ + ":"@ + kind@
))]
pub(crate) fn stream_key(database: &str, kind: &str) -> String {
    #[cfg(verus_keep_ghost)]
    proof! { reveal_strlit(":"); }
    let mut key = "chrono:orders:v1:".to_owned();
    key.push_str(database);
    key.push(':');
    key.push_str(kind);
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(stream =>
    ensures stream@ == "order/"@ + id@
))]
pub(crate) fn order_stream(id: &str) -> String {
    let mut stream = "order/".to_owned();
    stream.push_str(id);
    stream
}

#[cfg_attr(
    not(verus_keep_ghost),
    derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)
)]
pub(crate) struct Notice {
    pub(crate) id: String,
    pub(crate) revision: i64,
}

pub(crate) enum Shipment {
    Committed(i64),
    Restored { shipped: bool, revision: i64 },
}

// A rejected retry needs the journal's confirmation before publishing another notice.
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        result.is_ok() ==> result.unwrap().id@ == id@ && result.unwrap().revision > 0,
        match shipment {
            Shipment::Committed(rev) => {
                &&& result.is_ok() == (rev > 0)
                &&& result.is_ok() ==> result.unwrap().revision == rev
            }
            Shipment::Restored { shipped, revision } => {
                &&& result.is_ok() == (shipped && revision > 0)
                &&& result.is_ok() ==> result.unwrap().revision == revision
                &&& !shipped ==> result == Result::<Notice, _>::Err("shipment not confirmed")
            }
        }
))]
pub(crate) fn shipment_notice(id: &str, shipment: Shipment) -> Result<Notice, &'static str> {
    let revision = match shipment {
        Shipment::Committed(revision)
        | Shipment::Restored {
            shipped: true,
            revision,
        } => revision,
        Shipment::Restored { shipped: false, .. } => return Err("shipment not confirmed"),
    };
    Ok(Notice {
        id: id.to_owned(),
        revision: require_projected_revision(revision)?,
    })
}

pub(crate) enum WriteMode {
    Memory,
    WriteBehind,
    Durable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures mode == (
        if setting.is_some() && setting.unwrap()@ == "memory"@ { Ok(WriteMode::Memory) }
        else if setting.is_some() && setting.unwrap()@ == "write_behind"@ { Ok(WriteMode::WriteBehind) }
        else if setting.is_none() || setting.unwrap()@ == "durable"@ { Ok(WriteMode::Durable) }
        else { Err("choose memory, write_behind or durable") }
    )
))]
pub(crate) fn write_mode(setting: Option<&str>) -> Result<WriteMode, &'static str> {
    let value = setting.unwrap_or("durable");
    if value == "memory" {
        Ok(WriteMode::Memory)
    } else if value == "write_behind" {
        Ok(WriteMode::WriteBehind)
    } else if value == "durable" {
        Ok(WriteMode::Durable)
    } else {
        Err("choose memory, write_behind or durable")
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures result.is_ok() == (revision > 0), result.is_ok() ==> result.unwrap() == revision
))]
pub(crate) fn require_projected_revision(revision: i64) -> Result<i64, &'static str> {
    if !has_projection(revision) {
        return Err("order has no committed events");
    }
    Ok(revision)
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok => ensures ok == (revision > 0)))]
pub(crate) fn has_projection(revision: i64) -> bool {
    revision > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures result.is_err() == (head < 0),
        result.is_ok() ==> result.unwrap() == (head > 0)
))]
pub(crate) fn check_order_head(head: i64) -> Result<bool, &'static str> {
    if head < 0 {
        return Err("negative order stream head");
    }
    Ok(has_projection(head))
}

pub(crate) enum ProjectionOutcome {
    Empty,
    Current,
    Repaired,
    Failed,
}

#[cfg_attr(
    not(verus_keep_ghost),
    derive(Clone, Copy, Debug, Default, PartialEq, Eq)
)]
pub(crate) struct BatchCounts {
    pub(crate) scanned: usize,
    pub(crate) current: usize,
    pub(crate) repaired: usize,
    pub(crate) failed: usize,
}

#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures
        next.is_some() == (counts.scanned < usize::MAX &&
            (outcome == ProjectionOutcome::Current ==> counts.current < usize::MAX) &&
            (outcome == ProjectionOutcome::Repaired ==> counts.repaired < usize::MAX) &&
            (outcome == ProjectionOutcome::Failed ==> counts.failed < usize::MAX)),
        next.is_some() ==> {
            &&& next.unwrap().scanned as int == counts.scanned as int + 1
            &&& next.unwrap().current as int == counts.current as int + if outcome == ProjectionOutcome::Current { 1int } else { 0int }
            &&& next.unwrap().repaired as int == counts.repaired as int + if outcome == ProjectionOutcome::Repaired { 1int } else { 0int }
            &&& next.unwrap().failed as int == counts.failed as int + if outcome == ProjectionOutcome::Failed { 1int } else { 0int }
        }
))]
pub(crate) fn count_projection(
    counts: BatchCounts,
    outcome: ProjectionOutcome,
) -> Option<BatchCounts> {
    let mut counts = counts;
    counts.scanned = counts.scanned.checked_add(1)?;
    match outcome {
        ProjectionOutcome::Empty => {}
        ProjectionOutcome::Current => counts.current = counts.current.checked_add(1)?,
        ProjectionOutcome::Repaired => counts.repaired = counts.repaired.checked_add(1)?,
        ProjectionOutcome::Failed => counts.failed = counts.failed.checked_add(1)?,
    }
    Some(counts)
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        result.is_some() == (total as int + counts.current as int + counts.repaired as int <= usize::MAX as int),
        result.is_some() ==> result.unwrap() as int == total as int + counts.current as int + counts.repaired as int
))]
pub(crate) fn reconciled_orders(total: usize, counts: &BatchCounts) -> Option<usize> {
    total
        .checked_add(counts.current)?
        .checked_add(counts.repaired)
}

#[cfg_attr(verus_keep_ghost, verus_spec(size =>
    ensures
        size <= limit, size as int <= remaining as int,
        size == limit || size as int == remaining as int
))]
pub(crate) fn recovery_limit(remaining: u64, limit: u32) -> u32 {
    if remaining < limit as u64 {
        remaining as u32
    } else {
        limit
    }
}
