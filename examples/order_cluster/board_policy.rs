//! Decisions used by the cluster's order registry, score streams and public board.
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::StringSliceAdditionalSpecFns};

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn equal_prefix(left: &[u8], right: &[u8], end: int) -> bool {
        forall|j: int| 0 <= j < end ==> left[j] == right[j]
    }

    pub open spec fn lex_lt(left: &[u8], right: &[u8]) -> bool {
        (left.len() < right.len() && equal_prefix(left, right, left.len() as int)) ||
        exists|k: int| 0 <= k < left.len() && k < right.len() &&
            #[trigger] equal_prefix(left, right, k) && left[k] < right[k]
    }

    pub open spec fn valid_name_bytes(bytes: Seq<u8>) -> bool {
        bytes.len() > 0 && forall|i: int| 0 <= i < bytes.len() ==> name_byte(#[trigger] bytes[i])
    }

    pub open spec fn name_byte(c: u8) -> bool {
        48 <= c <= 57 || 65 <= c <= 90 || 97 <= c <= 122 || c == 46 || c == 95 || c == 45
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == valid_name_bytes(name@)
))]
pub(crate) fn valid_name(name: &[u8]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= name.len(),
                  forall|j: int| 0 <= j < i ==> name_byte(#[trigger] name[j]),
        decreases name.len() - i
    ))]
    while i < name.len() {
        let c = name[i];
        // ASCII digits, uppercase and lowercase letters, dot, underscore and hyphen.
        if !matches!(c, 48..=57 | 65..=90 | 97..=122 | 46 | 95 | 45) {
            return false;
        }
        i += 1;
    }
    !name.is_empty()
}

/// Binary collation for leaderboard ties.
#[cfg_attr(verus_keep_ghost, verus_spec(less => ensures less == lex_lt(left, right)))]
pub(crate) fn bytes_before(left: &[u8], right: &[u8]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= left.len(), i <= right.len(),
                  forall|j: int| 0 <= j < i ==> left[j] == right[j],
        decreases left.len() - i
    ))]
    while i < left.len() && i < right.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(equal_prefix(left, right, i as int));
                assert forall|k: int| i < k implies !#[trigger] equal_prefix(left, right, k) by {
                    assert(left[i as int] != right[i as int]);
                }
            }
            return left[i] < right[i];
        }
        i += 1;
    }
    left.len() < right.len()
}

#[cfg_attr(
    not(verus_keep_ghost),
    derive(Clone, Debug, serde::Deserialize, serde::Serialize)
)]
pub(crate) struct Contribution {
    pub(crate) player: String,
    pub(crate) points: i32,
}

#[cfg_attr(verus_keep_ghost, verus_spec(inserted =>
    ensures inserted == old(prior).is_none(),
            inserted ==> *prior == Some(value),
            !inserted ==> *prior == *old(prior)
))]
pub(crate) fn record(prior: &mut Option<Contribution>, value: Contribution) -> bool {
    if prior.is_some() {
        return false;
    }
    *prior = Some(value);
    true
}

pub(crate) enum Submission {
    Record,
    Duplicate,
    Conflict,
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures result == Submission::Record <==> prior.is_none(),
            result == Submission::Duplicate <==> (prior.is_some() &&
                prior.unwrap().player@ == submitted.player@ && prior.unwrap().points == submitted.points),
            result == Submission::Conflict <==> (prior.is_some() &&
                (prior.unwrap().player@ != submitted.player@ || prior.unwrap().points != submitted.points))
))]
pub(crate) fn submission(prior: Option<&Contribution>, submitted: &Contribution) -> Submission {
    match prior {
        None => Submission::Record,
        Some(old) if old.player == submitted.player && old.points == submitted.points => {
            Submission::Duplicate
        }
        Some(_) => Submission::Conflict,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok => ensures ok == (1 <= limit <= 100)))]
pub(crate) fn valid_limit(limit: u32) -> bool {
    (1..=100).contains(&limit)
}

/// Revision zero creates the board, positive revisions update by compare-and-set.
pub(crate) enum SettingsWrite {
    Create(i64),
    Update(i64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures
        plan.is_some() == (0 <= expected < i64::MAX),
        expected == 0 ==> plan == Some(SettingsWrite::Create(1)),
        0 < expected < i64::MAX ==> plan == Some(SettingsWrite::Update((expected + 1) as i64))
))]
pub(crate) fn settings_write(expected: i64) -> Option<SettingsWrite> {
    if expected < 0 {
        return None;
    }
    let next = expected.checked_add(1)?;
    if expected == 0 {
        Some(SettingsWrite::Create(next))
    } else {
        Some(SettingsWrite::Update(next))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures next.is_some() == (count < u64::MAX),
            next.is_some() ==> next.unwrap() as int == count as int + 1
))]
pub(crate) fn viewed(count: u64) -> Option<u64> {
    count.checked_add(1)
}

/// Check the on-wire ranking before publishing a row from the aggregation.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures ok == (prior_rows < limit as int && match previous {
        None => true,
        Some((prior_name, prior_total)) =>
            prior_total > total || (prior_total == total && lex_lt(prior_name, name))
    })
))]
pub(crate) fn ranked_row(
    limit: u32,
    prior_rows: usize,
    previous: Option<(&[u8], i64)>,
    name: &[u8],
    total: i64,
) -> bool {
    if prior_rows >= limit as usize {
        return false;
    }
    match previous {
        None => true,
        Some((prev, points)) => points > total || (points == total && bytes_before(prev, name)),
    }
}

pub(crate) enum Activation<T> {
    Reuse(T),
    AwaitRetirement(T),
    Spawn,
}

#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures match cached {
        None => action == Activation::<T>::Spawn,
        Some((actor, alive)) => if alive {
            action == Activation::Reuse(actor)
        } else {
            action == Activation::AwaitRetirement(actor)
        }
    }
))]
pub(crate) fn activation<T>(cached: Option<(T, bool)>) -> Activation<T> {
    match cached {
        Some((actor, true)) => Activation::Reuse(actor),
        Some((actor, false)) => Activation::AwaitRetirement(actor),
        None => Activation::Spawn,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(updated =>
    ensures updated == valid_name_bytes(name.spec_bytes()),
            updated ==> season.is_some() && season.unwrap()@ == name@,
            !updated ==> *season == *old(season)
))]
pub(crate) fn follow(season: &mut Option<String>, name: &str) -> bool {
    if !valid_name(name.as_bytes()) {
        return false;
    }
    *season = Some(name.to_owned());
    true
}

/// Resolve the season from this node's session before querying any shared board.
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures result.is_ok() == season.is_some(),
            result.is_ok() ==> result.unwrap()@ == season.unwrap()@
))]
pub(crate) fn followed_season(season: &Option<String>) -> Result<&str, &'static str> {
    match season {
        Some(name) => Ok(name.as_str()),
        None => Err("follow a season on this node first"),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures result.is_ok() == (valid_name_bytes(player@) && points > 0)
))]
pub(crate) fn validate_score(player: &[u8], points: i32) -> Result<(), &'static str> {
    if !valid_name(player) {
        return Err("invalid player");
    }
    if points <= 0 {
        return Err("points must be positive");
    }
    Ok(())
}

/// A SHA-256 digest read in big-endian order. The high word decides first.
pub(crate) type Rank = (u128, u128);

pub(crate) struct Owners<T> {
    pub(crate) best: Option<(T, Rank)>,
    #[cfg(verus_keep_ghost)]
    pub(crate) seen: Ghost<Seq<(T, Rank)>>,
    #[cfg(verus_keep_ghost)]
    pub(crate) index: Ghost<int>,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn weaker(a: Rank, b: Rank) -> bool {
        a.0 < b.0 || (a.0 == b.0 && a.1 <= b.1)
    }

    impl<T> Owners<T> {
        pub(crate) closed spec fn valid(&self) -> bool {
            match self.best {
                None => self.seen@.len() == 0,
                Some(best) => {
                    &&& forall|i: int| 0 <= i < self.seen@.len() ==> weaker(self.seen@[i].1, best.1)
                    &&& 0 <= self.index@ < self.seen@.len()
                    &&& self.seen@[self.index@] == best
                    &&& forall|j: int| self.index@ < j < self.seen@.len() ==> self.seen@[j].1 != best.1
                }
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(owners => ensures owners.valid(), owners.seen@.len() == 0))]
pub(crate) fn owners<T>() -> Owners<T> {
    Owners {
        best: None,
        #[cfg(verus_keep_ghost)]
        seen: verus_exec_expr!(Ghost(Seq::empty())),
        #[cfg(verus_keep_ghost)]
        index: verus_exec_expr!(Ghost(0int)),
    }
}

impl<T> Owners<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).valid(),
        ensures self.valid(), self.seen@ == old(self).seen@.push((member, rank))
    ))]
    pub(crate) fn consider(&mut self, member: T, rank: Rank) {
        #[cfg(verus_keep_ghost)]
        {
            self.seen = verus_exec_expr!(Ghost(self.seen@.push((member, rank))));
        }
        let replace = match self.best {
            None => true,
            Some((_, (high, low))) => high < rank.0 || (high == rank.0 && low <= rank.1),
        };
        if replace {
            self.best = Some((member, rank));
            #[cfg(verus_keep_ghost)]
            {
                self.index = verus_exec_expr!(Ghost(self.seen@.len() - 1));
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(chosen =>
        requires self.valid(),
        ensures chosen.is_none() == (self.seen@.len() == 0),
                chosen.is_some() ==> (exists|i: int| 0 <= i < self.seen@.len() &&
                    self.seen@[i].0 == chosen.unwrap() &&
                    (forall|j: int| 0 <= j < self.seen@.len() ==> weaker(self.seen@[j].1, self.seen@[i].1)) &&
                    (forall|j: int| i < j < self.seen@.len() ==> self.seen@[j].1 != self.seen@[i].1))
    ))]
    pub(crate) fn selected(self) -> Option<T> {
        #[cfg(verus_keep_ghost)]
        proof! {
            if self.best.is_some() {
                assert(self.seen@[self.index@] == self.best.unwrap());
            }
        }
        let (member, _) = self.best?;
        Some(member)
    }
}
