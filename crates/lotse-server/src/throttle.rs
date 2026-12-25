//! Throttling (ADR 0148): byte rates measured on each node, in a sliding
//! window of one-second samples as Kafka measures its quotas, so a short
//! burst passes and a steady overshoot is slowed.

use std::collections::{BTreeMap, VecDeque};

use lotse_auth::roles::Subject;

use crate::auth::Principal;
use crate::metadata::{MetadataState, Rate};

/// How many samples a window holds.
pub(crate) const SAMPLES: usize = 11;

/// How long one sample covers, in milliseconds.
pub(crate) const SAMPLE_MS: u64 = 1_000;

/// The longest a node asks a client to wait, in milliseconds.
pub(crate) const MAX_THROTTLE_MS: u32 = 10_000;

/// Bytes counted over the last [`SAMPLES`] samples.
#[derive(Debug, Clone, Default)]
pub(crate) struct Meter {
    /// Each sample's start and the bytes counted in it, oldest first.
    samples: VecDeque<(u64, u64)>,
}

impl Meter {
    /// Counts `bytes` at `now_ms`.
    pub(crate) fn record(&mut self, now_ms: u64, bytes: u64) {
        self.expire(now_ms);
        let start = now_ms - now_ms % SAMPLE_MS;
        match self.samples.back_mut() {
            Some((s, b)) if *s == start => *b = b.saturating_add(bytes),
            _ => {
                if self.samples.len() == SAMPLES {
                    self.samples.pop_front();
                }
                self.samples.push_back((start, bytes));
            }
        }
    }

    /// Bytes per second over the window at `now_ms`.
    pub(crate) fn rate(&self, now_ms: u64) -> u64 {
        let (bytes, window) = self.measure(now_ms);
        u64::try_from(u128::from(bytes) * 1_000 / u128::from(window)).unwrap_or(u64::MAX)
    }

    /// How long a client must wait for the rate to fall back to `limit`
    /// bytes per second, in milliseconds: Kafka's `(O - T) / T × W`, with
    /// `O` the measured rate, `T` the limit and `W` the window measured.
    /// A limit of 0 is no limit.
    pub(crate) fn delay_ms(&self, now_ms: u64, limit: u64) -> u32 {
        if limit == 0 {
            return 0;
        }
        let (_, window) = self.measure(now_ms);
        let rate = self.rate(now_ms);
        if rate <= limit {
            return 0;
        }
        let delay = u128::from(rate - limit) * u128::from(window) / u128::from(limit);
        u32::try_from(delay).unwrap_or(u32::MAX).min(MAX_THROTTLE_MS)
    }

    /// Whether nothing was counted within the window: the meter can go.
    pub(crate) fn idle(&self, now_ms: u64) -> bool {
        self.bytes(now_ms) == 0
    }

    /// The bytes counted within the window.
    pub(crate) fn bytes(&self, now_ms: u64) -> u64 {
        self.measure(now_ms).0
    }

    /// Bytes within the window and the window's length in milliseconds,
    /// from its oldest live sample to `now_ms`, at least one sample long.
    fn measure(&self, now_ms: u64) -> (u64, u64) {
        let live = self.samples.iter().filter(|(s, _)| live(*s, now_ms));
        let oldest = live.clone().map(|(s, _)| *s).next();
        let bytes = live.fold(0u64, |sum, (_, b)| sum.saturating_add(*b));
        let window = oldest.map_or(SAMPLE_MS, |s| now_ms.saturating_sub(s).max(SAMPLE_MS));
        (bytes, window)
    }

    fn expire(&mut self, now_ms: u64) {
        while self.samples.front().is_some_and(|(s, _)| !live(*s, now_ms)) {
            self.samples.pop_front();
        }
    }
}

/// Which way bytes go.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Dir {
    /// Produced and published.
    In,
    /// Fetched and delivered.
    Out,
}

impl Dir {
    /// `in` or `out`, as metrics name it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Dir::In => "in",
            Dir::Out => "out",
        }
    }
}

/// How a subject is named on `/metrics`.
pub(crate) fn subject_label(subject: Option<&Subject>) -> String {
    match subject {
        None => String::new(),
        Some(Subject::User(n)) => format!("user:{n}"),
        Some(Subject::Group(n)) => format!("group:{n}"),
    }
}

/// Connections a node refused (ADR 0148), for `/metrics`.
#[derive(Debug, Default)]
pub(crate) struct Refusals {
    principal: std::sync::atomic::AtomicU64,
    address: std::sync::atomic::AtomicU64,
}

impl Refusals {
    /// None yet, usable in a `static`.
    pub(crate) const fn new() -> Refusals {
        Refusals { principal: std::sync::atomic::AtomicU64::new(0), address: std::sync::atomic::AtomicU64::new(0) }
    }

    /// Counts a sign-in refused for its principal's connection limit.
    pub(crate) fn principal(&self) {
        self.principal.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Counts a connection closed for its address's rate.
    pub(crate) fn address(&self) {
        self.address.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Both counts.
    pub(crate) fn get(&self) -> (u64, u64) {
        let o = std::sync::atomic::Ordering::Relaxed;
        (self.principal.load(o), self.address.load(o))
    }
}

/// The limits of the metadata state a node applies (ADR 0148), as of its
/// applied view.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Limits {
    rates: BTreeMap<(String, Option<Subject>), Rate>,
    connections: BTreeMap<Option<Subject>, u32>,
}

impl Limits {
    /// No limits.
    pub(crate) const NONE: Limits = Limits { rates: BTreeMap::new(), connections: BTreeMap::new() };

    /// The limits `state` holds.
    pub(crate) fn of(state: &MetadataState) -> Limits {
        Limits { rates: state.rates.clone(), connections: state.connection_limits.clone() }
    }

    /// The tenant's own rate in `dir`, bytes per second.
    pub(crate) fn tenant_rate(&self, tenant: &str, dir: Dir) -> Option<u64> {
        self.rates.get(&(tenant.to_string(), None)).and_then(|r| pick(r, dir))
    }

    /// The rate of `principal`'s traffic in `tenant` in `dir`: the user's
    /// own, else the most generous of their IdP groups'. Anonymous sessions
    /// and nodes have none.
    pub(crate) fn user_rate(&self, tenant: &str, principal: &Principal, dir: Dir) -> Option<u64> {
        let Principal::User { name, groups } = principal else { return None };
        let of = |s: Subject| self.rates.get(&(tenant.to_string(), Some(s))).and_then(|r| pick(r, dir));
        of(Subject::User(name.clone())).or_else(|| groups.iter().filter_map(|g| of(Subject::Group(g.clone()))).max())
    }

    /// The most bytes `principal` may move in `tenant` in `dir` within one
    /// window without going over a rate, if nothing was counted before:
    /// Kafka's `maxValueInQuotaWindow`. `None` without a rate.
    pub(crate) fn window_bytes(&self, tenant: &str, principal: &Principal, dir: Dir) -> Option<u64> {
        let rates = [self.tenant_rate(tenant, dir), self.user_rate(tenant, principal, dir)];
        let rate = rates.into_iter().flatten().filter(|r| *r > 0).min()?;
        Some(rate.saturating_mul(SAMPLES as u64 - 1).saturating_mul(SAMPLE_MS) / 1_000)
    }

    /// How many connections `principal` may hold open on a node: the
    /// user's own limit, else the most generous of their IdP groups', else
    /// the default. Anonymous sessions and nodes have none.
    // Used from the sign-in check (plan Task 8) on.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn connection_limit(&self, principal: &Principal) -> Option<u32> {
        let Principal::User { name, groups } = principal else { return None };
        let of = |s: Subject| self.connections.get(&Some(s)).copied();
        of(Subject::User(name.clone()))
            .or_else(|| groups.iter().filter_map(|g| of(Subject::Group(g.clone()))).max())
            .or_else(|| self.connections.get(&None).copied())
    }
}

/// A bucket: a tenant's traffic, or one user's in it, one way.
type Bucket = (String, Option<String>, Dir);

/// The meters of a node's limited buckets (ADR 0148). Only buckets with a
/// limit are metered; one untouched for a whole window goes.
#[derive(Debug, Default)]
pub(crate) struct Throttles {
    meters: BTreeMap<Bucket, Meter>,
    /// Throttle time asked of clients, ms, per tenant charged and
    /// direction, for `/metrics`.
    given: BTreeMap<(String, Dir), u64>,
}

impl Throttles {
    /// Counts what `principal` moved in `dir`, `(tenant, bytes)` each, and
    /// how long the connection must wait: the largest delay of the buckets
    /// touched, 0 if none is over its limit. Nodes are never counted.
    pub(crate) fn charge(
        &mut self,
        now_ms: u64,
        limits: &Limits,
        principal: &Principal,
        charges: &[(String, u64)],
        dir: Dir,
    ) -> u32 {
        if matches!(principal, Principal::Node(_)) {
            return 0;
        }
        let mut delay = 0;
        for (tenant, bytes) in charges {
            let user = match principal {
                Principal::User { name, .. } => limits.user_rate(tenant, principal, dir).map(|r| (name.clone(), r)),
                _ => None,
            };
            let buckets = [limits.tenant_rate(tenant, dir).map(|r| (None, r)), user.map(|(n, r)| (Some(n), r))];
            for (who, limit) in buckets.into_iter().flatten() {
                let meter = self.meters.entry((tenant.clone(), who, dir)).or_default();
                meter.record(now_ms, *bytes);
                delay = delay.max(meter.delay_ms(now_ms, limit));
            }
        }
        self.meters.retain(|_, m| !m.idle(now_ms));
        if delay > 0 {
            for (tenant, _) in charges {
                *self.given.entry((tenant.clone(), dir)).or_default() += u64::from(delay);
            }
        }
        delay
    }

    /// What `/metrics` shows: each metered bucket's rate at `now_ms`, and
    /// the throttle time given out so far.
    pub(crate) fn observe(&self, now_ms: u64) -> (Vec<crate::ops::RateGauge>, Vec<crate::ops::ThrottleCount>) {
        let rates = self
            .meters
            .iter()
            .map(|((tenant, user, dir), m)| crate::ops::RateGauge {
                tenant: tenant.clone(),
                user: user.clone().unwrap_or_default(),
                direction: dir.name(),
                bps: m.rate(now_ms),
            })
            .collect();
        let given = self
            .given
            .iter()
            .map(|((tenant, dir), ms)| crate::ops::ThrottleCount {
                tenant: tenant.clone(),
                direction: dir.name(),
                ms: *ms,
            })
            .collect();
        (rates, given)
    }

    /// The bytes a bucket counted within its window.
    #[cfg(test)]
    pub(crate) fn counted(&self, now_ms: u64, tenant: &str, user: Option<&str>, dir: Dir) -> u64 {
        let key = (tenant.to_string(), user.map(str::to_string), dir);
        self.meters.get(&key).map_or(0, |m| m.bytes(now_ms))
    }
}

/// New connections per second from one address (ADR 0148): a connection
/// over the rate waits for the next second, as many from one host at a
/// time as the rate; the rest close at once, so a storm does not hold
/// sockets open.
#[derive(Debug)]
pub(crate) struct AddressRate {
    per_s: u32,
    /// The second counted and how many connections each host made in it.
    second: u64,
    counts: BTreeMap<String, u32>,
    /// How many connections of each host wait for their turn.
    waiting: BTreeMap<String, u32>,
}

impl AddressRate {
    /// At most `per_s` new connections per second from one host; 0 is no
    /// limit.
    pub(crate) fn new(per_s: u32) -> AddressRate {
        AddressRate { per_s, second: 0, counts: BTreeMap::new(), waiting: BTreeMap::new() }
    }

    /// How long a connection from `peer` (`host:port`) that came at
    /// `now_ms` must wait before it is served: 0 once it is counted.
    pub(crate) fn wait_ms(&mut self, peer: &str, now_ms: u64) -> u64 {
        if self.per_s == 0 {
            return 0;
        }
        let second = now_ms / 1_000;
        if second != self.second {
            self.second = second;
            self.counts.clear();
        }
        let count = self.counts.entry(host(peer).to_string()).or_default();
        if *count < self.per_s {
            *count += 1;
            return 0;
        }
        (second + 1) * 1_000 - now_ms
    }

    /// Whether a connection from `peer` that must wait may: no more of a
    /// host's connections wait at a time than its rate admits in a
    /// second. One that may is counted until [`AddressRate::done_waiting`].
    pub(crate) fn may_wait(&mut self, peer: &str) -> bool {
        let n = self.waiting.entry(host(peer).to_string()).or_default();
        if *n >= self.per_s {
            return false;
        }
        *n += 1;
        true
    }

    /// A connection from `peer` that waited is served or closed.
    pub(crate) fn done_waiting(&mut self, peer: &str) {
        let h = host(peer);
        if let Some(n) = self.waiting.get_mut(h) {
            *n -= 1;
            if *n == 0 {
                self.waiting.remove(h);
            }
        }
    }

    /// How many hosts are counted now.
    #[cfg(test)]
    pub(crate) fn tracked(&self) -> usize {
        self.counts.len()
    }
}

/// The host of `host:port`, `[v6]:port` included.
pub(crate) fn host(peer: &str) -> &str {
    peer.rsplit_once(':').map_or(peer, |(h, _)| h)
}

/// Milliseconds since the runtime's start, for the meters.
pub(crate) fn millis(now: lotse_rt::Instant) -> u64 {
    now.as_nanos() / 1_000_000
}

fn pick(rate: &Rate, dir: Dir) -> Option<u64> {
    match dir {
        Dir::In => rate.in_bps,
        Dir::Out => rate.out_bps,
    }
}

/// Whether a sample that starts at `start` is still in the window at
/// `now_ms`.
fn live(start: u64, now_ms: u64) -> bool {
    start + SAMPLES as u64 * SAMPLE_MS > now_ms
}

#[cfg(test)]
mod tests;
