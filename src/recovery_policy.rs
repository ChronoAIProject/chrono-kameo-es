//! Production storage and entity decision functions shared with the Verus check.

#[path = "command_policy.rs"]
pub(crate) mod command_policy;
#[path = "storage_policy.rs"]
pub(crate) mod storage_policy;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum EventProvider {
    Mongo,
    Redis,
}

#[cfg_attr(verus_keep_ghost, verus_spec(provider =>
    ensures
        (provider == Some(EventProvider::Mongo)) == (name.is_none() || name.unwrap()@ == "mongo"@),
        (provider == Some(EventProvider::Redis)) == (name.is_some() && name.unwrap()@ == "redis"@)
))]
pub(crate) fn event_provider(name: Option<&str>) -> Option<EventProvider> {
    let kind = name.unwrap_or("mongo");
    if kind == "mongo" {
        Some(EventProvider::Mongo)
    } else if kind == "redis" {
        Some(EventProvider::Redis)
    } else {
        None
    }
}

pub(crate) enum QueueProvider {
    Memory,
    Redis,
    Kafka,
}

#[cfg_attr(verus_keep_ghost, verus_spec(provider =>
    ensures
        (provider == Some(QueueProvider::Memory)) == (name.is_none() || name.unwrap()@ == "memory"@),
        (provider == Some(QueueProvider::Redis)) == (name.is_some() && name.unwrap()@ == "redis"@),
        (provider == Some(QueueProvider::Kafka)) == (name.is_some() && name.unwrap()@ == "kafka"@)
))]
pub(crate) fn queue_provider(name: Option<&str>) -> Option<QueueProvider> {
    let kind = name.unwrap_or("memory");
    if kind == "memory" {
        Some(QueueProvider::Memory)
    } else if kind == "redis" {
        Some(QueueProvider::Redis)
    } else if kind == "kafka" {
        Some(QueueProvider::Kafka)
    } else {
        None
    }
}

/// Built-in entity modes, after checking the complete set of provider selectors.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Clone, Copy, PartialEq, Eq))]
pub enum WriteMode {
    Memory,
    Durable,
    WriteBehind,
}

/// Which storage choices the caller actually exposes for one operation.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Clone, Copy, PartialEq, Eq))]
pub enum StorageScenario {
    /// Select an entity mode and its providers.
    Write,
    /// Read a journal without selecting a writer.
    Journal,
    /// Use a fixed path or a persisted binding, without overrides.
    Fixed,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn journal_allowed(event: Option<&str>, state: Option<&str>) -> bool {
        (event.is_none() || event.unwrap()@ == "mongo"@ || event.unwrap()@ == "redis"@)
            && (state.is_none() || state.unwrap()@ == "mongo"@)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        (result == Ok(None)) == (mode.is_none() && queue.is_none() && match scenario {
            StorageScenario::Fixed => event.is_none() && state.is_none(),
            StorageScenario::Journal => journal_allowed(event, state),
            StorageScenario::Write => false,
        }),
        (result == Ok(Some(WriteMode::Memory))) == (scenario == StorageScenario::Write &&
            mode.is_some() && mode.unwrap()@ == "memory"@ &&
            event.is_none() && state.is_none() && queue.is_none()),
        (result == Ok(Some(WriteMode::Durable))) == (scenario == StorageScenario::Write &&
            (mode.is_none() || mode.unwrap()@ == "durable"@) &&
            journal_allowed(event, state) && queue.is_none()),
        (result == Ok(Some(WriteMode::WriteBehind))) == (scenario == StorageScenario::Write &&
            mode.is_some() && mode.unwrap()@ == "write_behind"@ && journal_allowed(event, state) &&
            (queue.is_none() || queue.unwrap()@ == "memory"@ || queue.unwrap()@ == "redis"@
                || (kafka && queue.unwrap()@ == "kafka"@)))
))]
pub(crate) fn resolve_storage(
    scenario: StorageScenario,
    mode: Option<&str>,
    event: Option<&str>,
    state: Option<&str>,
    queue: Option<&str>,
    kafka: bool,
) -> Result<Option<WriteMode>, &'static str> {
    let selected = mode.unwrap_or("durable");
    match scenario {
        StorageScenario::Fixed => return match (mode, event, state, queue) {
            (None, None, None, None) => Ok(None),
            _ => Err("fixed storage takes no ORDER_WRITE_MODE, EVENT_STORE_PROVIDER, STATE_STORE_PROVIDER or WRITE_QUEUE_PROVIDER"),
        },
        StorageScenario::Write if selected == "memory" => return match (event, state, queue) {
            (None, None, None) => Ok(Some(WriteMode::Memory)),
            _ => Err("memory mode takes no EVENT_STORE_PROVIDER, STATE_STORE_PROVIDER or WRITE_QUEUE_PROVIDER"),
        },
        StorageScenario::Write | StorageScenario::Journal => {}
    }
    if !matches!(
        event_provider(event),
        Some(EventProvider::Mongo | EventProvider::Redis)
    ) {
        return Err("EVENT_STORE_PROVIDER must be mongo or redis");
    }
    if !matches!(event_provider(state), Some(EventProvider::Mongo)) {
        return Err("STATE_STORE_PROVIDER must be mongo");
    }
    if let StorageScenario::Journal = scenario {
        return match (mode, queue) {
            (None, None) => Ok(None),
            _ => Err("journal reads take no ORDER_WRITE_MODE or WRITE_QUEUE_PROVIDER"),
        };
    }
    if selected == "durable" {
        return match queue {
            None => Ok(Some(WriteMode::Durable)),
            Some(_) => Err("WRITE_QUEUE_PROVIDER requires ORDER_WRITE_MODE=write_behind"),
        };
    }
    if selected == "write_behind" {
        return match queue_provider(queue) {
            Some(QueueProvider::Memory | QueueProvider::Redis) => Ok(Some(WriteMode::WriteBehind)),
            Some(QueueProvider::Kafka) if kafka => Ok(Some(WriteMode::WriteBehind)),
            Some(QueueProvider::Kafka) => {
                Err("enable the kafka Cargo feature to use the Kafka queue")
            }
            None => Err("WRITE_QUEUE_PROVIDER must be memory, redis or kafka"),
        };
    }
    Err("ORDER_WRITE_MODE must be memory, durable or write_behind")
}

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

#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
pub(crate) struct Cursor<D> {
    pub(crate) offset: i64,
    pub(crate) pending: Option<D>,
    pub(crate) uncommitted_history_end: Option<i64>,
}

#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(position =>
    ensures
        position.is_some() ==> 0 <= low <= position.unwrap().offset <= high,
        position.is_some() ==> position.unwrap().pending.is_none(),
        position.is_some() ==> position.unwrap().uncommitted_history_end ==
            if committed.is_none() { Some(high) } else { None },
        committed.is_some() && position.is_some() ==> Some(position.unwrap().offset) == committed,
        position.is_some() == (0 <= low <= high && (
            (committed.is_some() && low <= committed.unwrap() <= high)
            || (committed.is_none() && low == 0))),
        committed.is_none() && position.is_some() ==> position.unwrap().offset == 0
))]
pub(crate) fn kafka_start<D>(low: i64, high: i64, committed: Option<i64>) -> Option<Cursor<D>> {
    if low < 0 || high < low {
        return None;
    }
    let (offset, uncommitted_history_end) = match committed {
        Some(offset) if low <= offset && offset <= high => (offset, None),
        None if low == 0 => (0, Some(high)),
        _ => return None,
    };
    Some(Cursor {
        offset,
        pending: None,
        uncommitted_history_end,
    })
}

/// Only walk the history that was retained when the missing group offset
/// was observed. Keep at least one delivery for journal confirmation before
/// opening the writer. A confirmed commit ends reconstruction.
#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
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

#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(advanced =>
    requires vstd::laws_eq::obeys_concrete_eq::<D>(),
    ensures
        advanced == (old(cursor).pending == Some(*delivery) &&
            old(cursor).uncommitted_history_end.is_some() && old(cursor).offset >= 0 &&
            old(cursor).offset as int + 1 < old(cursor).uncommitted_history_end.unwrap()),
        !advanced ==> *final(cursor) == *old(cursor),
        advanced ==> final(cursor).pending.is_none() &&
            final(cursor).offset as int == old(cursor).offset as int + 1 &&
            final(cursor).uncommitted_history_end == old(cursor).uncommitted_history_end
))]
pub(crate) fn skip_pruned<D: Eq>(cursor: &mut Cursor<D>, delivery: &D) -> bool {
    if !storage_policy::pending_matches(cursor.pending.as_ref(), delivery) {
        return false;
    }
    let Some(next) = next_history_offset(cursor.offset, cursor.uncommitted_history_end) else {
        return false;
    };
    cursor.offset = next;
    cursor.pending = None;
    true
}

#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        result == outcome,
        result.is_err() ==> *final(cursor) == *old(cursor),
        result.is_ok() ==> final(cursor).offset == next &&
            final(cursor).pending.is_none() && final(cursor).uncommitted_history_end.is_none()
))]
pub(crate) fn finish_commit<D, E>(
    cursor: &mut Cursor<D>,
    next: i64,
    outcome: Result<(), E>,
) -> Result<(), E> {
    outcome?;
    cursor.uncommitted_history_end = None;
    cursor.pending = None;
    cursor.offset = next;
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(after =>
    ensures
        after.is_some() == (revision > 0),
        after.is_some() ==> after.unwrap() >= 0 && after.unwrap() as int + 1 == revision
))]
pub(crate) fn confirmation_start(revision: i64) -> Option<i64> {
    if revision > 0 {
        Some(revision - 1)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(reload =>
    ensures reload == (snapshot < revision < head)
))]
pub(crate) fn refresh_history(revision: i64, snapshot: i64, head: i64) -> bool {
    snapshot < revision && revision < head
}

#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures
        next.is_some() == (transient && remaining_ns > delay_ms as int * 1_000_000),
        next.is_some() ==> next.unwrap() <= 1000,
        next.is_some() && delay_ms < 500 ==> next.unwrap() as int == delay_ms as int * 2,
        next.is_some() && delay_ms >= 500 ==> next.unwrap() == 1000
))]
pub(crate) fn kafka_retry(transient: bool, remaining_ns: u128, delay_ms: u64) -> Option<u64> {
    if !transient || remaining_ns <= delay_ms as u128 * 1_000_000 {
        return None;
    }
    Some(if delay_ms < 500 { delay_ms * 2 } else { 1000 })
}

// A retained but mismatched payload is rejected separately by the journal.
#[cfg_attr(verus_keep_ghost, verus_spec(covered =>
    ensures covered == (0 < revision <= snapshot && revision < head)
))]
pub(crate) fn covered_history(revision: i64, snapshot: i64, head: i64) -> bool {
    revision > 0 && revision <= snapshot && revision < head
}
