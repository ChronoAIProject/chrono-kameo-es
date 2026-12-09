//! Atomic per-season Redis presence. Each command is paired with its primitive
//! sorted-set semantics. The same expansion orders the Lua and the Verus steps.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

macro_rules! lease_script {
    ($($step:ident => $lua:literal),+ $(,)?) => {
        #[cfg_attr(verus_keep_ghost, verus_verify)]
        pub(crate) fn presence_script() -> &'static str {
            concat!(
                "local clock = redis.call('TIME')\n",
                "local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)\n",
                $($lua, "\n",)+
            )
        }

        #[cfg(verus_keep_ghost)]
        verus! {
            spec fn execute(initial: Presence, now: int, heartbeat: Option<(Session, int)>) -> Presence {
                let state = initial;
                $(let state = $step(state, now, heartbeat);)+
                state
            }
        }
    };
}

lease_script!(
    prune => "redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)",
    renew => "if ARGV[1] then redis.call('ZADD', KEYS[1], now + tonumber(ARGV[2]), ARGV[1]) end",
    expire => "if ARGV[1] then\n    local latest = redis.call('ZRANGE', KEYS[1], -1, -1, 'WITHSCORES')\n    redis.call('PEXPIREAT', KEYS[1], latest[2])\nend",
    count => "return redis.call('ZCARD', KEYS[1])",
);

#[cfg(verus_keep_ghost)]
verus! {
    // One map models one season's binary session members and millisecond scores.
    type Session = Seq<u8>;
    type Leases = Map<Session, int>;

    struct Presence {
        leases: Leases,
        key_expiry: Option<int>,
        reply: Option<nat>,
    }

    spec fn active(leases: Leases, now: int) -> Leases {
        leases.filter_keys(|k: Session| leases[k] > now)
    }

    spec fn prune(s: Presence, now: int, _beat: Option<(Session, int)>) -> Presence {
        let kept = active(s.leases, now);
        // Redis deletes an empty sorted-set key, including its expiry.
        Presence { leases: kept, key_expiry: if kept.dom().is_empty() { None } else { s.key_expiry }, ..s }
    }

    spec fn renew(s: Presence, now: int, beat: Option<(Session, int)>) -> Presence {
        match beat {
            None => s,
            Some((key, ttl)) => Presence { leases: s.leases.insert(key, now + ttl), ..s },
        }
    }

    spec fn latest(leases: Leases) -> int {
        leases.values().find_unique_maximal(|a: int, b: int| a <= b)
    }

    spec fn expire(s: Presence, _now: int, beat: Option<(Session, int)>) -> Presence {
        if beat.is_some() {
            Presence { key_expiry: Some(latest(s.leases)), ..s }
        } else {
            s
        }
    }

    spec fn count(s: Presence, _now: int, _beat: Option<(Session, int)>) -> Presence {
        Presence { reply: Some(s.leases.dom().len()), ..s }
    }

    spec fn expires_at_last(s: Presence) -> bool {
        match s.key_expiry {
            None => s.leases.dom().is_empty(),
            Some(t) => s.leases.contains_value(t) &&
                forall|k: Session| #[trigger] s.leases.dom().contains(k) ==> s.leases[k] <= t,
        }
    }

    /// Atomic EVAL observes one server timestamp. Real Redis supplies exact
    /// integer millisecond scores (now + ttl <= 2^53), unique binary members,
    /// and removal of an empty key. This protocol owns its season keys.
    proof fn presence_contract(old: Presence, now: int, beat: Option<(Session, int)>)
        requires old.leases.dom().finite(), expires_at_last(old),
                 beat.is_some() ==> 1 <= beat.unwrap().1 <= 60_000,
        ensures ({
            let out = execute(old, now, beat);
            let alive = active(old.leases, now);
            &&& out.leases.dom().finite()
            &&& expires_at_last(out)
            &&& forall|k: Session| #[trigger] out.leases.dom().contains(k) ==> out.leases[k] > now
            &&& out.reply == Some(out.leases.dom().len())
            &&& match beat {
                None => out.leases == alive,
                Some((key, ttl)) => {
                    &&& out.leases == alive.insert(key, now + ttl)
                    &&& out.reply == Some(alive.dom().len() + if alive.dom().contains(key) { 0nat } else { 1nat })
                }
            }
        })
    {
        let out = execute(old, now, beat);
        let alive = active(old.leases, now);
        assert(alive.dom().subset_of(old.leases.dom()));
        vstd::set_lib::lemma_set_subset_finite(old.leases.dom(), alive.dom());
        if let Some((key, ttl)) = beat {
            assert(out.leases.dom() =~= alive.dom().insert(key));
            let scores = out.leases.values();
            out.leases.lemma_values_len();
            assert(out.leases.dom().contains(key));
            assert(out.leases[key] == now + ttl);
            assert(out.leases.contains_value(now + ttl));
            assert(scores.contains(now + ttl));
            assert(scores.len() > 0);
            let order = |a: int, b: int| a <= b;
            scores.find_unique_maximal_ensures(order);
            scores.lemma_maximal_equivalent_greatest(order, latest(out.leases));
            assert forall|k: Session| #[trigger] out.leases.dom().contains(k)
                implies out.leases[k] <= latest(out.leases) by {
                assert(out.leases.contains_value(out.leases[k]));
                assert(scores.contains(out.leases[k]));
                assert(order(out.leases[k], latest(out.leases)));
            }
        } else if !alive.dom().is_empty() {
            let k = alive.dom().choose();
            assert(alive.dom().contains(k));
            let t = old.key_expiry.unwrap();
            assert(old.leases[k] <= t);
            let last = choose|j: Session| #[trigger] old.leases.dom().contains(j) && old.leases[j] == t;
            assert(alive.dom().contains(last));
            assert(alive.contains_value(t));
        }
    }
}
