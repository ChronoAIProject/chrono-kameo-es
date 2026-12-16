//! Steps of one atomic mutation on a Redis list owned by this protocol.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

macro_rules! watchlist_script {
    ($mode:ident $($arg:ident)*) => {
        watchlist_script!(@$mode $($arg)*;
            remove => "redis.call('LREM', KEYS[1], 1, ARGV[1])",
            prepend => "if ARGV[2] == 'pin' then redis.call('LPUSH', KEYS[1], ARGV[1]) end",
            trim => "if ARGV[2] == 'pin' then redis.call('LTRIM', KEYS[1], 0, 4) end",
            expire => "if ARGV[2] == 'pin' then redis.call('EXPIRE', KEYS[1], 86400) end",
            reply => "return redis.call('LRANGE', KEYS[1], 0, -1)",
        )
    };
    (@lua; $($step:ident => $lua:literal),+ $(,)?) => {
        concat!($($lua, "\n",)+)
    };
    (@execute $initial:ident $member:ident $pin:ident $now:ident; $($step:ident => $lua:literal),+ $(,)?) => {{
        let state = $initial;
        $(let state = $step(state, $member, $pin, $now);)+
        state
    }};
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const EDIT_SCRIPT: &str = watchlist_script!(lua);

#[cfg(verus_keep_ghost)]
verus! {
    spec fn execute(initial: List, member: Member, pin: bool, now: int) -> List {
        watchlist_script!(execute initial member pin now)
    }

    type Member = Seq<u8>;
    struct List {
        rows: Seq<Member>,
        deadline: Option<int>,
        result: Seq<Member>,
    }

    spec fn remove(s: List, m: Member, _pin: bool, _now: int) -> List {
        let rows = s.rows.remove_value(m);
        List { rows, deadline: if rows.len() == 0 { None } else { s.deadline }, ..s }
    }
    spec fn prepend(s: List, m: Member, pin: bool, _now: int) -> List {
        if pin { List { rows: seq![m] + s.rows, ..s } } else { s }
    }
    spec fn trim(s: List, _m: Member, pin: bool, _now: int) -> List {
        if pin && s.rows.len() > 5 { List { rows: s.rows.take(5), ..s } } else { s }
    }
    spec fn expire(s: List, _m: Member, pin: bool, now: int) -> List {
        if pin { List { deadline: Some(now + 86400), ..s } } else { s }
    }
    spec fn reply(s: List, _m: Member, _pin: bool, _now: int) -> List {
        List { result: s.rows, ..s }
    }

    /// Redis executes this EVAL atomically. LREM preserves survivor order and
    /// deleting the final member removes the list key and its expiry.
    proof fn watchlist_contract(old: List, m: Member, pin: bool, now: int)
        requires old.rows.no_duplicates(), old.rows.len() <= 5,
        ensures ({
            let out = execute(old, m, pin, now);
            let rest = old.rows.remove_value(m);
            &&& out.result == out.rows
            &&& out.rows.len() <= 5 && out.rows.no_duplicates()
            &&& if pin {
                &&& out.rows == seq![m] + rest.take(if rest.len() > 4 { 4 } else { rest.len() as int })
                &&& out.deadline == Some(now + 86400)
            } else {
                &&& out.rows == rest && !out.rows.contains(m)
                &&& out.deadline == if rest.len() == 0 { None } else { old.deadline }
            }
        })
    {
        let rows = old.rows;
        let rest = rows.remove_value(m);
        rows.index_of_first_ensures(m);
        if let Some(at) = rows.index_of_first(m) {
            rows.remove_ensures(at);
            assert(rows[at] == m);
            assert forall|i:int| 0 <= i < rest.len() implies #[trigger] rest[i] != m by {
                let src = if i < at { i } else { i + 1 };
                assert(rest[i] == rows[src]);
                assert(rows[src] != rows[at]);
            }
            assert forall|i:int,j:int| 0 <= i < rest.len() && 0 <= j < rest.len() && i != j
                implies rest[i] != rest[j] by {
                let a = if i < at { i } else { i + 1 };
                let b = if j < at { j } else { j + 1 };
                assert(rest[i] == rows[a] && rest[j] == rows[b]);
                assert(rows[a] != rows[b]);
            }
        }
        assert(rest.no_duplicates());
        assert(!rest.contains(m));
        if pin {
            let out = execute(old, m, true, now).rows;
            let n = if rest.len() > 4 { 4 } else { rest.len() as int };
            assert(out == seq![m] + rest.take(n));
            assert forall|i:int,j:int| 0 <= i < out.len() && 0 <= j < out.len() && i != j
                implies out[i] != out[j] by {
                if i == 0 { assert(rest[j-1] != m); }
                else if j == 0 { assert(rest[i-1] != m); }
                else { assert(rest[i-1] != rest[j-1]); }
            }
        }
    }
}
