//! Decisions used by the cluster's order registry, score streams and public board.
use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq},
    laws_eq::obeys_concrete_eq,
    prelude::*,
    std_specs::{btree::btree_map_wf, iter::IteratorSpec},
    string::StringSliceAdditionalSpecFns,
};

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

    pub open spec fn bounded(value: &str) -> bool {
        value.spec_bytes().len() <= 128 && valid_name_bytes(value.spec_bytes())
    }

    pub open spec fn name_byte(c: u8) -> bool {
        48 <= c <= 57 || 65 <= c <= 90 || 97 <= c <= 122 || c == 46 || c == 95 || c == 45
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == valid_name_bytes(name@)
))]
pub(crate) fn valid_identifier(name: &[u8]) -> bool {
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

#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == valid_name_bytes(value.spec_bytes())
))]
pub(crate) fn valid_name(value: &str) -> bool {
    valid_identifier(value.as_bytes())
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures ok == (has_address && !local && !pending)
))]
pub(crate) fn admit_seed(has_address: bool, local: bool, pending: bool) -> bool {
    has_address && !local && !pending
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures ok == (replies.len() == 3 && (
        (replies[0]@ == first@ && replies[1]@ == retry@ && replies[2]@ == retry@) ||
        (replies[1]@ == first@ && replies[0]@ == retry@ && replies[2]@ == retry@) ||
        (replies[2]@ == first@ && replies[0]@ == retry@ && replies[1]@ == retry@)))
))]
pub(crate) fn one_commit(replies: &[&str], first: &str, retry: &str) -> bool {
    let [a, b, c] = replies else { return false };
    (*a == first && *b == retry && *c == retry)
        || (*b == first && *a == retry && *c == retry)
        || (*c == first && *a == retry && *b == retry)
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures ok == (reported@ == host@ && actor@ == expected_actor@ &&
        (route@ == "activate"@ || route@ == "lookup"@))
))]
pub(crate) fn same_destination(
    host: &str,
    expected_actor: &str,
    reported: &str,
    actor: &str,
    route: &str,
) -> bool {
    reported == host && actor == expected_actor && (route == "activate" || route == "lookup")
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures ok == ((left@ == "settings=2"@ && right@ == "error=settings version conflict"@)
        || (right@ == "settings=2"@ && left@ == "error=settings version conflict"@))
))]
pub(crate) fn one_update(left: &str, right: &str) -> bool {
    let conflict = "error=settings version conflict";
    (left == "settings=2" && right == conflict) || (right == "settings=2" && left == conflict)
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures ok == (reported@ == host@ && actor@ != stopped@ && result@ == "already shipped"@
        && (prior.is_none() || prior.unwrap()@ == actor@))
))]
pub(crate) fn recovered_shipment(
    host: &str,
    stopped: &str,
    prior: Option<&str>,
    reported: &str,
    actor: &str,
    result: &str,
) -> bool {
    if let Some(previous) = prior {
        if previous != actor {
            return false;
        }
    }
    reported == host && actor != stopped && result == "already shipped"
}

/// Redis bookmarks and card keys carry a bounded identifier for each component.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == (name.len() <= 128 && valid_name_bytes(name@))
))]
pub(crate) fn audience_id(name: &[u8]) -> bool {
    name.len() <= 128 && valid_identifier(name)
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key@ == prefix@ + database@ + ":"@ + id@
))]
fn scoped_key(prefix: &str, database: &str, id: &str) -> String {
    #[cfg(verus_keep_ghost)]
    proof! { reveal_strlit(":"); }
    let mut key = prefix.to_owned();
    key.push_str(database);
    key.push(':');
    key.push_str(id);
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key@ == "order/"@ + id@
))]
pub(crate) fn order_name(id: &str) -> String {
    let mut key = "order/".to_owned();
    key.push_str(id);
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key@ == "order-host/"@ + name@
))]
pub(crate) fn host_name(name: &str) -> String {
    let mut key = "order-host/".to_owned();
    key.push_str(name);
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key@ == "chrono-kameo-es:presence:"@ + season@
))]
pub(crate) fn presence_key(season: &str) -> String {
    let mut key = "chrono-kameo-es:presence:".to_owned();
    key.push_str(season);
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key.is_ok() == bounded(user),
            key.is_ok() ==> key.unwrap()@ == "chrono-kameo-es:bookmark:v1:"@ + database@ + ":"@ + user@
))]
pub(crate) fn bookmark_key(database: &str, user: &str) -> Result<String, &'static str> {
    if !audience_id(user.as_bytes()) {
        return Err("invalid bookmark account (1..=128 identifier bytes)");
    }
    Ok(scoped_key("chrono-kameo-es:bookmark:v1:", database, user))
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key.is_ok() == bounded(account),
            key.is_ok() ==> key.unwrap()@ == "chrono-kameo-es:pins:v1:"@ + database@ + ":"@ + account@
))]
pub(crate) fn watchlist_key(database: &str, account: &str) -> Result<String, &'static str> {
    if !audience_id(account.as_bytes()) {
        return Err("invalid watchlist account (1..=128 identifier bytes)");
    }
    Ok(scoped_key("chrono-kameo-es:pins:v1:", database, account))
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key.is_ok() == bounded(season),
            key.is_ok() ==> key.unwrap()@ == "chrono-kameo-es:venue:v1:"@ + database@ + ":"@ + season@
))]
pub(crate) fn venue_key(database: &str, season: &str) -> Result<String, &'static str> {
    if !audience_id(season.as_bytes()) {
        return Err("invalid venue season (1..=128 identifier bytes)");
    }
    Ok(scoped_key("chrono-kameo-es:venue:v1:", database, season))
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key@ == "chrono-kameo-es:card:v1:"@ + database@ + ":"@ + season@ + ":"@ + result@
))]
pub(crate) fn card_key(database: &str, season: &str, result: &str) -> String {
    #[cfg(verus_keep_ghost)]
    proof! { reveal_strlit(":"); }
    let mut key = scoped_key("chrono-kameo-es:card:v1:", database, season);
    key.push(':');
    key.push_str(result);
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures ok == (bounded(season) && bounded(result))
))]
pub(crate) fn audience_result(season: &str, result: &str) -> bool {
    audience_id(season.as_bytes()) && audience_id(result.as_bytes())
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key.is_ok() == valid_name_bytes(season.spec_bytes()),
            key.is_ok() ==> key.unwrap()@ == "chrono-kameo-es:live:broadcast:"@ + season@
))]
pub(crate) fn channel(season: &str) -> Result<String, &'static str> {
    if !valid_name(season) {
        return Err("invalid broadcast season");
    }
    let mut key = "chrono-kameo-es:live:broadcast:".to_owned();
    key.push_str(season);
    Ok(key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures result.is_ok() == bounded(message)
))]
pub(crate) fn validate_message(message: &str) -> Result<(), &'static str> {
    if !audience_id(message.as_bytes()) {
        return Err("broadcast message must be 1..=128 ASCII letters, digits, '.', '_' or '-'");
    }
    Ok(())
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

#[cfg_attr(verus_keep_ghost, verus_spec(reply =>
    ensures reply.is_ok() == old(prior).is_none(),
            reply.is_ok() ==> *final(prior) == Some(value),
            reply.is_err() ==> *final(prior) == *old(prior)
))]
pub(crate) fn record(
    prior: &mut Option<Contribution>,
    value: Contribution,
) -> Result<(), &'static str> {
    if prior.is_some() {
        return Err("result already recorded");
    }
    *prior = Some(value);
    Ok(())
}

/// A duplicate confirms the single immutable event even if its projection was lost.
#[cfg_attr(verus_keep_ghost, verus_spec(reply =>
    ensures match decision {
        Ok(rev) => reply == Result::<_, &'static str>::Ok(("recorded", rev)),
        Err(reason) => if reason@ == "duplicate"@ {
            reply == Result::<_, &'static str>::Ok(("duplicate", 1i64))
        } else {
            reply.is_err() && reply.unwrap_err() == reason
        }
    }
))]
pub(crate) fn score_projection(
    decision: Result<i64, &'static str>,
) -> Result<(&'static str, i64), &'static str> {
    match decision {
        Ok(revision) => Ok(("recorded", revision)),
        Err(reason) => {
            if reason == "duplicate" {
                Ok(("duplicate", 1))
            } else {
                Err(reason)
            }
        }
    }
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

#[cfg_attr(verus_keep_ghost, verus_spec(reply =>
    ensures reply.is_ok() == (1 <= limit <= 100)
))]
pub(crate) fn check_limit(limit: u32) -> Result<(), &'static str> {
    if valid_limit(limit) {
        Ok(())
    } else {
        Err("limit must be between 1 and 100")
    }
}

/// The BSON field names, comparison operands and update operator of the actual write.
#[derive(Copy, Clone)]
pub(crate) enum FilterValue<'a> {
    Season(&'a str),
    Revision(i64),
}

pub(crate) struct SettingsWrite<'a> {
    pub(crate) filter: [Option<(&'static str, FilterValue<'a>)>; 2],
    pub(crate) operator: &'static str,
    pub(crate) fields: [(&'static str, i64); 2],
    pub(crate) upsert: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures plan.is_ok() == (valid_name_bytes(season.spec_bytes()) && 1 <= places <= 100 &&
                              0 <= expected < i64::MAX),
        plan.is_ok() ==> ({
            let p = plan.unwrap();
            &&& p.filter[0] == Some(("_id", FilterValue::Season(season)))
            &&& p.upsert == (expected == 0)
            &&& p.filter[1].is_none() == p.upsert
            &&& !p.upsert ==> p.filter[1] == Some(("revision", FilterValue::Revision(expected)))
            &&& p.operator@ == (if p.upsert { "$setOnInsert"@ } else { "$set"@ })
            &&& p.fields[0].0@ == "places"@ && p.fields[0].1 == places as int
            &&& p.fields[1].0@ == "revision"@ && p.fields[1].1 as int == expected as int + 1
        })
))]
pub(crate) fn settings_write(
    season: &str,
    expected: i64,
    places: u32,
) -> Result<SettingsWrite<'_>, &'static str> {
    if !valid_name(season) || expected < 0 {
        return Err("invalid season or revision");
    }
    check_limit(places)?;
    let next = expected
        .checked_add(1)
        .ok_or("settings revision exhausted")?;
    let create = expected == 0;
    Ok(SettingsWrite {
        filter: [
            Some(("_id", FilterValue::Season(season))),
            if create {
                None
            } else {
                Some(("revision", FilterValue::Revision(expected)))
            },
        ],
        operator: if create { "$setOnInsert" } else { "$set" },
        fields: [("places", places as i64), ("revision", next)],
        upsert: create,
    })
}

impl SettingsWrite<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(revision =>
        ensures revision.is_some() == (if self.upsert { inserted } else { matched == 1 }),
                revision.is_some() ==> revision.unwrap() == self.fields[1].1
    ))]
    pub(crate) fn acknowledged(&self, inserted: bool, matched: u64) -> Option<i64> {
        let accepted = if self.upsert { inserted } else { matched == 1 };
        if accepted {
            Some(self.fields[1].1)
        } else {
            None
        }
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
            updated ==> final(season).is_some() && final(season).unwrap()@ == name@,
            !updated ==> *final(season) == *old(season)
))]
pub(crate) fn follow(season: &mut Option<String>, name: &str) -> bool {
    if !valid_name(name) {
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
    if !valid_identifier(player) {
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
        ensures final(self).valid(), final(self).seen@ == old(self).seen@.push((member, rank))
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

/// Search the same ordered membership used for rendezvous and cached-actor admission.
/// The key ordering and peer equality are provided by String and libp2p PeerId.
#[cfg_attr(verus_keep_ghost, verus_spec(found =>
    requires obeys_cmp::<K>(), obeys_concrete_eq::<P>(), btree_map_wf(members),
    ensures found == members@.values().contains(*peer)
))]
pub(crate) fn configured_peer<K: Ord, P: Eq>(members: &BTreeMap<K, P>, peer: &P) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(obeys_concrete_eq); }
    let mut peers = members.values();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(peers.remaining().unref().to_set() == members@.values());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant obeys_concrete_eq::<P>(),
            peers.remaining().unref().contains(*peer) == members@.values().contains(*peer),
        decreases peers.remaining().len()
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        let before: Ghost<Seq<&P>> = verus_exec_expr!(Ghost(peers.remaining()));
        let Some(next) = peers.next() else {
            return false;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(obeys_concrete_eq);
            assert(before@[0] == next);
            assert(peers.remaining() == before@.drop_first());
            let all = before@.unref();
            let rest = peers.remaining().unref();
            assert(all[0] == *next);
            if all.contains(*peer) {
                let i = choose|i: int| 0 <= i < all.len() && all[i] == *peer;
                if i > 0 {
                    assert(rest[i - 1] == all[i]);
                }
            } else if rest.contains(*peer) {
                let j = choose|j: int| 0 <= j < rest.len() && rest[j] == *peer;
                assert(all[j + 1] == rest[j]);
            }
        }
        if *next == *peer {
            return true;
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(added =>
    requires obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), obeys_concrete_eq::<P>(),
             btree_map_wf(old(members)),
    ensures added == (!old(members)@.contains_key(name) && !old(members)@.values().contains(peer)),
            btree_map_wf(final(members)),
            old(members)@.is_injective() ==> final(members)@.is_injective(),
            added ==> final(members)@ == old(members)@.insert(name, peer),
            !added ==> final(members)@ == old(members)@
))]
pub(crate) fn add_member<K: Ord, P: Eq>(members: &mut BTreeMap<K, P>, name: K, peer: P) -> bool {
    if members.contains_key(&name) || configured_peer(members, &peer) {
        return false;
    }
    members.insert(name, peer);
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(allowed =>
    requires obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(), obeys_concrete_eq::<P>(),
             btree_map_wf(members),
    ensures allowed == (members@.contains_key(*name) && members@[*name] == *peer)
))]
pub(crate) fn named_member<K: Ord, P: Eq>(members: &BTreeMap<K, P>, name: &K, peer: &P) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(obeys_concrete_eq); }
    match members.get(name) {
        Some(registered) => registered == peer,
        None => false,
    }
}
