//! MongoDB leaderboard keys and ordered aggregation stages.
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::StringSliceAdditionalSpecFns};

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn prefix(season: Seq<u8>) -> Seq<u8> {
        "leaderboard/".spec_bytes() + season
    }

    pub open spec fn identity(season: Seq<u8>, result: Seq<u8>) -> Seq<u8> {
        prefix(season).push(47u8) + result
    }

    // MongoDB simple collation compares the unsigned bytes in order.
    pub open spec fn compare(a: Seq<u8>, b: Seq<u8>) -> int
        decreases a.len(),
    {
        if a.len() == 0 { if b.len() == 0 { 0 } else { -1 } }
        else if b.len() == 0 || a[0] > b[0] { 1 }
        else if a[0] < b[0] { -1 }
        else { compare(a.drop_first(), b.drop_first()) }
    }

    pub open spec fn component(s: Seq<u8>) -> bool {
        forall|i: int| 0 <= i < s.len() ==> #[trigger] s[i] != 47u8
    }

    proof fn valid_component(name: Seq<u8>)
        requires super::board_policy::valid_name_bytes(name),
        ensures component(name),
    {
        assert forall|i: int| 0 <= i < name.len() implies #[trigger] name[i] != 47u8 by {
            assert(super::board_policy::name_byte(name[i]));
        }
    }

    proof fn common_prefix(p: Seq<u8>, a: Seq<u8>, b: Seq<u8>)
        ensures compare(p + a, p + b) == compare(a, b),
        decreases p.len(),
    {
        if p.len() > 0 {
            assert((p + a).drop_first() =~= p.drop_first() + a);
            assert((p + b).drop_first() =~= p.drop_first() + b);
            common_prefix(p.drop_first(), a, b);
        } else {
            assert(p + a =~= a);
            assert(p + b =~= b);
        }
    }

    proof fn season_range(wanted: Seq<u8>, actual: Seq<u8>, result: Seq<u8>)
        requires component(wanted), component(actual),
        ensures ({
            let key = actual.push(47u8) + result;
            (compare(key, wanted.push(47u8)) >= 0 && compare(key, wanted.push(48u8)) < 0)
                == (actual == wanted)
        }),
        decreases wanted.len(),
    {
        let key = actual.push(47u8) + result;
        reveal_with_fuel(compare, 3);
        if wanted.len() > 0 && actual.len() > 0 && wanted[0] == actual[0] {
            let w = wanted.drop_first();
            let a = actual.drop_first();
            assert forall|i: int| 0 <= i < w.len() implies #[trigger] w[i] != 47u8 by {
                assert(w[i] == wanted[i + 1]);
            }
            assert forall|i: int| 0 <= i < a.len() implies #[trigger] a[i] != 47u8 by {
                assert(a[i] == actual[i + 1]);
            }
            assert(key.drop_first() =~= a.push(47u8) + result);
            assert(wanted.push(47u8).drop_first() =~= w.push(47u8));
            assert(wanted.push(48u8).drop_first() =~= w.push(48u8));
            season_range(w, a, result);
            if w == a {
                assert(wanted =~= seq![wanted[0]] + w);
                assert(actual =~= seq![actual[0]] + a);
            }
        } else if wanted.len() == 0 {
            assert(wanted.push(47u8)[0] == 47u8 && wanted.push(48u8)[0] == 48u8);
            if actual.len() == 0 {
                assert(wanted =~= actual);
                assert(key[0] == 47u8);
                assert(key.drop_first() =~= result);
                assert(wanted.push(47u8).drop_first().len() == 0);
            } else if actual[0] == 48u8 {
                // The candidate begins with the exclusive upper bound.
                assert(key[0] == 48u8 && wanted.push(48u8).drop_first().len() == 0);
            } else {
                assert(key[0] == actual[0] && actual[0] != 47u8);
            }
        } else if actual.len() == 0 {
            assert(key[0] == 47u8 && wanted[0] != 47u8);
        } else {
            assert(key[0] == actual[0]);
        }
    }

    /// Distinct valid seasons have disjoint scans, even when one is a prefix
    /// of the other. Every result of the selected season is included.
    pub proof fn isolated(wanted: Seq<u8>, actual: Seq<u8>, result: Seq<u8>)
        requires super::board_policy::valid_name_bytes(wanted), super::board_policy::valid_name_bytes(actual),
        ensures ({
            let key = identity(actual, result);
            (compare(key, prefix(wanted).push(47u8)) >= 0 &&
             compare(key, prefix(wanted).push(48u8)) < 0) == (wanted == actual)
        }),
    {
        valid_component(wanted);
        valid_component(actual);
        let ns = "leaderboard/".spec_bytes();
        let tail = actual.push(47u8) + result;
        assert(identity(actual, result) =~= ns + tail);
        assert(prefix(wanted).push(47u8) =~= ns + wanted.push(47u8));
        assert(prefix(wanted).push(48u8) =~= ns + wanted.push(48u8));
        common_prefix(ns, tail, wanted.push(47u8));
        common_prefix(ns, tail, wanted.push(48u8));
        season_range(wanted, actual, result);
    }

    /// MongoDB's unique _id gives each (season, result) exactly one slot.
    pub proof fn distinct_ids(s: Seq<u8>, r: Seq<u8>, t: Seq<u8>, q: Seq<u8>)
        requires super::board_policy::valid_name_bytes(s), super::board_policy::valid_name_bytes(t),
        ensures (identity(s, r) == identity(t, q)) == (s == t && r == q),
    {
        if identity(s, r) == identity(t, q) {
            isolated(s, s, r);
            isolated(s, t, q);
            assert(s == t);
            let key = identity(s, r);
            let n = prefix(s).len() as int + 1;
            assert(key.subrange(n, key.len() as int) =~= r);
            assert(key.subrange(n, key.len() as int) =~= q);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(key =>
    ensures key@ == prefix(season@).push(separator) + suffix@
))]
fn key(season: &[u8], separator: u8, suffix: &[u8]) -> Vec<u8> {
    let mut key = Vec::new();
    key.extend_from_slice("leaderboard/".as_bytes());
    key.extend_from_slice(season);
    key.push(separator);
    key.extend_from_slice(suffix);
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(id => ensures id@ == identity(season@, result@)))]
pub(crate) fn stream_id(season: &[u8], result: &[u8]) -> Vec<u8> {
    key(season, 47u8, result)
}

pub(crate) struct SeasonRange {
    pub(crate) lower: Vec<u8>,
    pub(crate) upper: Vec<u8>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(range =>
    ensures range.lower@ == prefix(season@).push(47u8), range.upper@ == prefix(season@).push(48u8)
))]
pub(crate) fn season_bounds(season: &[u8]) -> SeasonRange {
    SeasonRange {
        lower: key(season, 47u8, &[]),
        upper: key(season, 48u8, &[]),
    }
}

pub(crate) enum Stage {
    Season(SeasonRange),
    Sum {
        player: &'static str,
        points: &'static str,
        total: &'static str,
    },
    Rank {
        primary: (&'static str, i32),
        secondary: (&'static str, i32),
    },
    Take(i64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures
        match plan[0] {
            Stage::Season(range) => range.lower@ == prefix(season@).push(47u8)
                && range.upper@ == prefix(season@).push(48u8),
            _ => false,
        },
        match plan[1] {
            Stage::Sum { player, points, total } => player@ == "$player"@ &&
                points@ == "$points"@ && total@ == "total"@,
            _ => false,
        },
        match plan[2] {
            Stage::Rank { primary, secondary } => primary.0@ == "total"@ && primary.1 == -1 &&
                secondary.0@ == "_id"@ && secondary.1 == 1,
            _ => false,
        },
        plan[3] == Stage::Take(limit as i64)
))]
pub(crate) fn ranking(season: &[u8], limit: u32) -> [Stage; 4] {
    [
        Stage::Season(season_bounds(season)),
        Stage::Sum {
            player: "$player",
            points: "$points",
            total: "total",
        },
        Stage::Rank {
            primary: ("total", -1),
            secondary: ("_id", 1),
        },
        Stage::Take(limit as i64),
    ]
}
