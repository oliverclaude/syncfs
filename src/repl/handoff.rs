//! The replication side of lock handoff (see `crate::lock::handoff`): a new
//! lock holder first applies what the previous holders released.

use std::time::{Duration, Instant};

use super::core::Repl;
use crate::config::NodeId;
use crate::lock::manager::Applied;

impl Repl {
    /// Whether a create, link or rename may go ahead under a lock whose
    /// handoff went ahead without `missing` (origin, journal head): only
    /// once a gap covering each of them began at least
    /// `handoff_gap_timeout` ago. The first time a gap is met it begins
    /// now. Given up on (X, h), later gaps of X up to h go ahead at once
    /// (issue #54). In memory: a restart starts the gaps again.
    pub(crate) fn gap_allows(&self, missing: &[(NodeId, u64)]) -> bool {
        let now = Instant::now();
        let timeout = self.handoff_gap_timeout;
        let mut gaps = self.gaps.lock().unwrap_or_else(|e| e.into_inner());
        let mut allowed = true;
        for &(o, h) in missing {
            let given_up = gaps
                .range((o, h)..=(o, u64::MAX))
                .any(|(_, since)| now.duration_since(*since) >= timeout);
            if !given_up {
                gaps.entry((o, h)).or_insert(now);
                allowed = false;
            }
        }
        allowed
    }

    /// This node's journal head, sent with its lock releases.
    pub(crate) fn journal_head(&self) -> u64 {
        self.state().journal.last()
    }

    /// Waits until this node has applied each `(origin, head)` of `after`,
    /// at most `freshness_timeout`, and only while someone that can provide
    /// the entries is connected: the origin, or a data peer that has
    /// applied them. `TimedOut` if they were reachable but did not arrive
    /// in time (the caller refuses the operation); `Without` the missing
    /// origins when nobody connected has them (the holder is gone; the lock
    /// goes ahead without them, as the freshness check's fallback does).
    pub(crate) fn wait_applied(&self, after: &[(NodeId, u64)]) -> Applied {
        let deadline = Instant::now() + self.freshness_timeout.get();
        let mut waited = false;
        let mut st = self.state();
        loop {
            let missing: Vec<(NodeId, u64)> = after
                .iter()
                .copied()
                .filter(|(o, h)| st.applied.get(o).copied().unwrap_or(0) < *h)
                .collect();
            if missing.is_empty() {
                return Applied::All;
            }
            drop(st);
            let peers = self.data_peers_up();
            st = self.state();
            let available = missing.iter().any(|&(o, h)| {
                self.net.session_of(o) != 0 || peers.iter().any(|&p| st.relay.position(p, o) >= h)
            });
            let now = Instant::now();
            if available && now >= deadline && !self.stopping() {
                drop(st);
                log::warn!(
                    "lock handoff: the entries {missing:?} (origin, journal head) of the \
                     previous holders were not applied within freshness_timeout; refusing \
                     the operation (EBUSY)"
                );
                return Applied::TimedOut;
            }
            if !available || self.stopping() {
                st.counters.handoff_gaps += 1;
                drop(st);
                log::warn!(
                    "lock handoff: continuing without the entries {missing:?} (origin, journal \
                     head) of the previous holders (nobody connected has them)"
                );
                return Applied::Without(missing);
            }
            if !waited {
                waited = true;
                st.counters.handoff_waits += 1;
            }
            st = self
                .cv
                .wait_timeout(st, (deadline - now).min(Duration::from_millis(50)))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}
