//! Holding a throttled connection's data requests (ADR 0148). An answer
//! over a byte rate carries `throttle_ms` and pauses its connection that
//! way: until the pause ends, the connection's produces and publishes (in)
//! or fetches (out) wait here, in order, while everything else is served at
//! once, so acks keep queues draining. A client that ignores `throttle_ms`
//! fills the hold, and its connection is not read until one is served.

use std::collections::VecDeque;

use lotse_proto::Request;
use lotse_rt::Instant;

pub(crate) use crate::throttle::Dir;

/// The most requests a connection may have held; then it is not read.
pub(crate) const MAX_HELD: usize = 64;

/// The direction a request's bytes go, if it is one that may be held.
pub(crate) fn direction(request: &Request) -> Option<Dir> {
    match request {
        Request::Produce(_) | Request::Publish(_) => Some(Dir::In),
        Request::Fetch(_) => Some(Dir::Out),
        _ => None,
    }
}

/// When a connection's pause in each direction ends.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Pauses {
    /// In, then out.
    pub(crate) until: [Option<Instant>; 2],
}

impl Pauses {
    /// Pauses `dir` until `until`, or keeps a later end.
    pub(crate) fn pause(&mut self, dir: Dir, until: Instant) {
        let slot = &mut self.until[index(dir)];
        *slot = Some(slot.map_or(until, |t| t.max(until)));
    }

    /// Whether `dir` is paused at `now`.
    pub(crate) fn paused(&self, dir: Dir, now: Instant) -> bool {
        self.until[index(dir)].is_some_and(|t| now < t)
    }
}

/// The requests a connection holds, in arrival order.
#[derive(Debug)]
pub(crate) struct Hold<T> {
    held: VecDeque<(Dir, T)>,
}

impl<T> Default for Hold<T> {
    fn default() -> Self {
        Hold { held: VecDeque::new() }
    }
}

impl<T> Hold<T> {
    /// A request that arrived at `now`: returned to be served at once, or
    /// held while its direction is paused or has requests held before it.
    pub(crate) fn offer(&mut self, dir: Option<Dir>, item: T, pauses: Pauses, now: Instant) -> Option<T> {
        let Some(dir) = dir else { return Some(item) };
        if pauses.paused(dir, now) || self.held.iter().any(|(d, _)| *d == dir) {
            self.held.push_back((dir, item));
            return None;
        }
        Some(item)
    }

    /// A request that a pause does not hold, but that must not overtake a
    /// request held in `dir`: returned to be served at once, or held behind
    /// that one.
    pub(crate) fn follow(&mut self, dir: Dir, item: T) -> Option<T> {
        if self.held.iter().any(|(d, _)| *d == dir) {
            self.held.push_back((dir, item));
            return None;
        }
        Some(item)
    }

    /// The held requests to serve at `now`, in order: each direction's
    /// first ones up to one still paused.
    pub(crate) fn due(&mut self, pauses: Pauses, now: Instant) -> Vec<T> {
        let mut out = Vec::new();
        let mut kept = VecDeque::new();
        let mut blocked = [false; 2];
        for (dir, item) in self.held.drain(..) {
            let i = index(dir);
            blocked[i] |= pauses.paused(dir, now);
            if blocked[i] {
                kept.push_back((dir, item));
            } else {
                out.push(item);
            }
        }
        self.held = kept;
        out
    }

    /// When a held request may next be served: the earliest end of a
    /// pause with requests held behind it.
    pub(crate) fn wake(&self, pauses: Pauses) -> Option<Instant> {
        [Dir::In, Dir::Out]
            .into_iter()
            .filter(|d| self.held.iter().any(|(h, _)| h == d))
            .filter_map(|d| pauses.until[index(d)])
            .min()
    }

    /// Whether the connection should not be read until one is served.
    pub(crate) fn full(&self) -> bool {
        self.held.len() >= MAX_HELD
    }
}

fn index(dir: Dir) -> usize {
    match dir {
        Dir::In => 0,
        Dir::Out => 1,
    }
}

#[cfg(test)]
mod tests;
