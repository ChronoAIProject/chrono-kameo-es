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

/// The shapes used by this query. Object fields are ordered, as required by
/// MongoDB's sort stage. The driver adapter only converts these BSON primitives.
pub(crate) enum Value {
    Text(&'static str),
    Key(Vec<u8>),
    Int(i32),
    Long(i64),
    One(&'static str, Box<Value>),
    Two(&'static str, Box<Value>, &'static str, Box<Value>),
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Value {
        pub(crate) open spec fn fields(self) -> Seq<(Seq<char>, Value)> {
            match self {
                Value::One(key, v) => seq![(key@, *v)],
                Value::Two(k, v, k2, v2) => seq![(k@, *v), (k2@, *v2)],
                _ => Seq::empty(),
            }
        }
    }
    pub(crate) open spec fn in_season(doc: Value, season: Seq<u8>) -> bool {
        let id = doc.fields();
        let bounds = id[0].1.fields();
        &&& id.len() == 1 && id[0].0 == "_id"@
        &&& bounds.len() == 2 && bounds[0].0 == "$gte"@ && bounds[1].0 == "$lt"@
        &&& match bounds[0].1 {
            Value::Key(bytes) => bytes@ == prefix(season).push(47u8),
            _ => false,
        }
        &&& match bounds[1].1 {
            Value::Key(bytes) => bytes@ == prefix(season).push(48u8),
            _ => false,
        }
    }
    pub(crate) open spec fn grouped(doc: Value) -> bool {
        let group = doc.fields();
        let sum = group[1].1.fields();
        let long = sum[0].1.fields();
        &&& group.len() == 2 && group[0] == ("_id"@, Value::Text("$player"))
        &&& group[1].0 == "total"@
        &&& sum.len() == 1 && sum[0].0 == "$sum"@
        &&& long == seq![("$toLong"@, Value::Text("$points"))]
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(doc => ensures in_season(doc, season@)))]
pub(crate) fn season_filter(season: &[u8]) -> Value {
    let range = season_bounds(season);
    let bounds = Value::Two(
        "$gte",
        Box::new(Value::Key(range.lower)),
        "$lt",
        Box::new(Value::Key(range.upper)),
    );
    Value::One("_id", Box::new(bounds))
}

#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures
        plan[0].fields().len() == 1 && plan[0].fields()[0].0 == "$match"@ &&
            in_season(plan[0].fields()[0].1, season@),
        plan[1].fields().len() == 1 && plan[1].fields()[0].0 == "$group"@ &&
            grouped(plan[1].fields()[0].1),
        plan[2].fields().len() == 1 && plan[2].fields()[0].0 == "$sort"@ &&
            plan[2].fields()[0].1.fields() == seq![("total"@, Value::Int(-1i32)), ("_id"@, Value::Int(1i32))],
        plan[3].fields() == seq![("$limit"@, Value::Long(limit as i64))]
))]
pub(crate) fn ranking(season: &[u8], limit: u32) -> [Value; 4] {
    let points = Value::One("$toLong", Box::new(Value::Text("$points")));
    let total = Value::One("$sum", Box::new(points));
    let group = Value::Two(
        "_id",
        Box::new(Value::Text("$player")),
        "total",
        Box::new(total),
    );
    let sort = Value::Two(
        "total",
        Box::new(Value::Int(-1)),
        "_id",
        Box::new(Value::Int(1)),
    );
    [
        Value::One("$match", Box::new(season_filter(season))),
        Value::One("$group", Box::new(group)),
        Value::One("$sort", Box::new(sort)),
        Value::One("$limit", Box::new(Value::Long(limit as i64))),
    ]
}
