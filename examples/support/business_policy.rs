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
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        result.is_ok() == (args.len() == 0 || (args.len() == 1 && args[0]@ == "reconcile"@)
            || (args.len() == 2 && (args[0]@ == "ship"@ || args[0]@ == "project"@))),
        match result {
            Ok(Request::MemoryDemo) => args.len() == 0,
            Ok(Request::Reconcile) => args.len() == 1 && args[0]@ == "reconcile"@,
            Ok(Request::Ship(id)) => args.len() == 2 && args[0]@ == "ship"@ && id@ == args[1]@,
            Ok(Request::Project(id)) => args.len() == 2 && args[0]@ == "project"@ && id@ == args[1]@,
            Err(message) => message@ == "usage: order | order ship|project ORDER_ID | order reconcile"@,
        }
))]
pub(crate) fn parse_request(args: &[String]) -> Result<Request, &'static str> {
    match args {
        [] => Ok(Request::MemoryDemo),
        [command, id] if command.as_str() == "ship" => Ok(Request::Ship(id.clone())),
        [command, id] if command.as_str() == "project" => Ok(Request::Project(id.clone())),
        [command] if command.as_str() == "reconcile" => Ok(Request::Reconcile),
        _ => Err("usage: order | order ship|project ORDER_ID | order reconcile"),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(jobs =>
    ensures forall|i: int| 0 <= i < 3 ==> #[trigger] jobs[i] == (
        if match request {
            Request::MemoryDemo => true,
            Request::Reconcile => i == 0,
            Request::Ship(_) | Request::Project(_) => i == digest as int % 3,
        } { Some(request) } else { None }
    )
))]
pub(crate) fn assignments(request: &Request, digest: u8) -> [Option<&Request>; 3] {
    let slot = match request {
        Request::MemoryDemo => return [Some(request); 3],
        Request::Reconcile => 0,
        Request::Ship(_) | Request::Project(_) => digest % 3,
    };
    let mut jobs = [None; 3];
    jobs[slot as usize] = Some(request);
    jobs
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
