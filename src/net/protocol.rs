//! Which protocol version the cluster speaks, and when it moves to a newer
//! one (issue #33).
//!
//! Every node supports a range of versions and advertises it, with the
//! version it currently speaks. The cluster moves to a newer version
//! automatically, but only once every node in the configured cluster
//! (voters included, and nodes that are down, from what they advertised
//! last) supports it. The first node to see that persists the new target
//! and announces it. A `max_protocol` setting caps what a node advertises,
//! which holds the upgrade for the whole cluster. The target never moves
//! down.
//!
//! [`Agreement`] is the rule and does no I/O; [`persisted`] keeps the
//! target and what peers advertised in the store's `Meta` table.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use super::wire::PROTOCOL_VERSION;
use crate::config::NodeId;

/// The version a node speaks before the cluster has agreed on anything
/// newer (a fresh store, or one written before #33).
pub const BASELINE: u16 = 7;
/// Oldest version this build can speak.
pub const MIN_SUPPORTED: u16 = BASELINE;
/// Newest version this build can speak.
pub const MAX_SUPPORTED: u16 = PROTOCOL_VERSION;

/// What a node advertises: the versions it can speak (`min..=max`) and the
/// one it speaks now.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Range {
    pub min: u16,
    pub max: u16,
    pub active: u16,
}

impl Range {
    /// This build's range, with `max` lowered to `cap` (the `max_protocol`
    /// setting) if that is lower.
    pub fn own(cap: Option<u16>, active: u16) -> Range {
        Range {
            min: MIN_SUPPORTED,
            max: cap.map_or(MAX_SUPPORTED, |c| c.min(MAX_SUPPORTED)),
            active,
        }
    }

    pub fn supports(&self, v: u16) -> bool {
        (self.min..=self.max).contains(&v)
    }
}

/// This node's view of what every configured node supports, and the
/// agreed target.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Agreement {
    me: NodeId,
    /// Every configured node, this one included.
    members: Vec<NodeId>,
    own: Range,
    target: u16,
    /// What each other member advertised last.
    heard: BTreeMap<NodeId, Range>,
    changed_target: bool,
    changed_heard: Vec<NodeId>,
}

impl Agreement {
    pub fn new(me: NodeId, members: &[NodeId], own: Range, target: u16) -> Agreement {
        let mut members = members.to_vec();
        members.push(me);
        members.sort_unstable();
        members.dedup();
        Agreement {
            me,
            members,
            own,
            target,
            heard: BTreeMap::new(),
            changed_target: false,
            changed_heard: Vec::new(),
        }
    }

    /// Restores what a peer advertised before a restart (no change to
    /// persist).
    pub fn restore(&mut self, peer: NodeId, r: Range) {
        if peer != self.me && self.members.contains(&peer) {
            self.heard.insert(peer, r);
        }
    }

    pub fn own(&self) -> Range {
        self.own
    }

    pub fn target(&self) -> u16 {
        self.target
    }

    pub fn heard(&self) -> &BTreeMap<NodeId, Range> {
        &self.heard
    }

    /// Records what `peer` advertised. Ignores this node and nodes that are
    /// not configured members. Returns whether anything changed.
    pub fn hear(&mut self, peer: NodeId, r: Range) -> bool {
        if peer == self.me || !self.members.contains(&peer) {
            return false;
        }
        if self.heard.insert(peer, r) == Some(r) {
            return false;
        }
        self.changed_heard.push(peer);
        true
    }

    /// The newest version every configured node supports, if every one of
    /// them has advertised and it is newer than the target.
    pub fn full_support(&self) -> Option<u16> {
        let mut lo = u16::MIN;
        let mut hi = u16::MAX;
        for m in &self.members {
            let r = if *m == self.me {
                self.own
            } else {
                *self.heard.get(m)?
            };
            lo = lo.max(r.min);
            hi = hi.min(r.max);
        }
        (lo <= hi && hi > self.target).then_some(hi)
    }

    /// Moves the target up to `v`. Never moves it down, and never past what
    /// this node supports. Returns whether it moved.
    pub fn raise(&mut self, v: u16) -> bool {
        if v <= self.target || !self.own.supports(v) {
            return false;
        }
        self.target = v;
        self.own.active = v;
        self.changed_target = true;
        true
    }

    /// Marks the target for persisting again (a flush that should have
    /// written it failed).
    pub fn repersist_target(&mut self) {
        self.changed_target = true;
    }

    /// The target if it changed, and the peers whose advertisement changed,
    /// since the last call.
    pub fn take_changed(&mut self) -> (Option<u16>, Vec<(NodeId, Range)>) {
        let target = std::mem::take(&mut self.changed_target).then_some(self.target);
        let mut peers = std::mem::take(&mut self.changed_heard);
        peers.sort_unstable();
        peers.dedup();
        let heard = peers
            .into_iter()
            .filter_map(|p| self.heard.get(&p).map(|r| (p, *r)))
            .collect();
        (target, heard)
    }
}

/// `Meta` key of the agreed target version.
pub const TARGET_KEY: &[u8] = b"protocol.target";
/// `Meta` key prefix of what each peer advertised last (`protocol.heard.<id>`).
const HEARD_PREFIX: &str = "protocol.heard.";

fn heard_key(peer: NodeId) -> Vec<u8> {
    format!("{HEARD_PREFIX}{peer}").into_bytes()
}

/// Why a node refuses to start (F-E): the cluster's persisted protocol
/// target is one this node cannot speak.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum StartupError {
    #[error(
        "the cluster's protocol target is {target}, but this build speaks only protocol \
         {min}..={max}; running an older binary after the cluster has switched is not \
         supported: run a build that speaks protocol {target}"
    )]
    TooOld { target: u16, min: u16, max: u16 },
    #[error(
        "the cluster's protocol target is {target}, but max_protocol caps this node at \
         {cap}; raise max_protocol to at least {target} or remove it"
    )]
    Capped { target: u16, cap: u16 },
}

/// Refuses to start a node whose persisted target is past what it speaks:
/// joining would only be turned away by every peer (F-E).
pub fn check_startup(a: &Agreement) -> Result<(), StartupError> {
    check(a.target(), a.own(), MAX_SUPPORTED)
}

fn check(target: u16, own: Range, build_max: u16) -> Result<(), StartupError> {
    if own.supports(target) {
        Ok(())
    } else if target > build_max {
        Err(StartupError::TooOld {
            target,
            min: own.min,
            max: build_max,
        })
    } else {
        Err(StartupError::Capped {
            target,
            cap: own.max,
        })
    }
}

/// Loads the agreement from the store (target [`BASELINE`] and nothing
/// heard when the keys are absent) and registers it with `flusher`, which
/// then persists the target and advertisements as they change.
pub fn persisted(
    flusher: &crate::repl::store::Flusher,
    me: NodeId,
    members: &[NodeId],
    cap: Option<u16>,
) -> std::io::Result<Arc<Mutex<Agreement>>> {
    use crate::repl::store::{decode, encode, Table};
    let mut target = BASELINE;
    let mut heard = Vec::new();
    for (k, v) in flusher.store().load(Table::Meta)? {
        if k == TARGET_KEY {
            target = decode(&v)?;
        } else if let Some(id) = std::str::from_utf8(&k)
            .ok()
            .and_then(|k| k.strip_prefix(HEARD_PREFIX))
            .and_then(|id| id.parse::<NodeId>().ok())
        {
            heard.push((id, decode::<Range>(&v)?));
        }
    }
    let mut a = Agreement::new(me, members, Range::own(cap, target), target);
    for (id, r) in heard {
        a.restore(id, r);
    }
    let a = Arc::new(Mutex::new(a));
    let weak = Arc::downgrade(&a);
    flusher.add_source(Box::new(move || {
        let Some(a) = weak.upgrade() else {
            return Default::default();
        };
        let (target, heard) = a.lock().unwrap_or_else(|e| e.into_inner()).take_changed();
        target
            .map(|t| (Table::Meta, TARGET_KEY.to_vec(), Some(encode(&t))))
            .into_iter()
            .chain(
                heard
                    .into_iter()
                    .map(|(p, r)| (Table::Meta, heard_key(p), Some(encode(&r)))),
            )
            .collect::<Vec<_>>()
            .into()
    }));
    Ok(a)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(min: u16, max: u16) -> Range {
        Range {
            min,
            max,
            active: min,
        }
    }

    fn three(own: Range) -> Agreement {
        Agreement::new(1, &[1, 2, 3], own, 7)
    }

    #[test]
    fn own_range_is_capped() {
        assert_eq!(Range::own(None, 7).max, MAX_SUPPORTED);
        assert_eq!(Range::own(Some(7), 7).max, 7.min(MAX_SUPPORTED));
        assert_eq!(Range::own(Some(u16::MAX), 7).max, MAX_SUPPORTED);
        assert_eq!(Range::own(None, 7).min, MIN_SUPPORTED);
    }

    #[test]
    fn no_upgrade_until_every_member_has_advertised() {
        let mut a = three(r(7, 8));
        assert_eq!(a.full_support(), None, "nobody else heard yet");
        assert!(a.hear(2, r(7, 8)));
        assert_eq!(
            a.full_support(),
            None,
            "node 3 (maybe a down voter) not heard"
        );
        assert!(a.hear(3, r(7, 8)));
        assert_eq!(a.full_support(), Some(8));
    }

    #[test]
    fn the_least_capable_member_decides() {
        let mut a = three(r(7, 9));
        a.hear(2, r(7, 9));
        a.hear(3, r(7, 8));
        assert_eq!(a.full_support(), Some(8));
        a.hear(3, r(7, 7));
        assert_eq!(a.full_support(), None, "node 3 only speaks 7: stay");
    }

    #[test]
    fn a_cap_on_this_node_holds_the_cluster() {
        let mut a = three(Range {
            min: 7,
            max: 7,
            active: 7,
        });
        a.hear(2, r(7, 8));
        a.hear(3, r(7, 8));
        assert_eq!(a.full_support(), None);
        assert!(!a.raise(8), "cannot raise past what this node supports");
        assert_eq!(a.target(), 7);
    }

    #[test]
    fn non_members_and_self_are_ignored() {
        let mut a = three(r(7, 8));
        assert!(!a.hear(1, r(7, 7)), "self");
        assert!(!a.hear(9, r(7, 7)), "not configured");
        assert!(a.heard().is_empty());
    }

    #[test]
    fn disjoint_ranges_agree_on_nothing() {
        let mut a = three(r(7, 8));
        a.hear(2, r(9, 9));
        a.hear(3, r(7, 9));
        assert_eq!(a.full_support(), None);
    }

    #[test]
    fn the_target_only_moves_up() {
        let mut a = three(r(7, 9));
        assert!(a.raise(9));
        assert_eq!((a.target(), a.own().active), (9, 9));
        assert!(!a.raise(8), "one-way");
        assert!(!a.raise(9), "unchanged");
        a.hear(2, r(7, 9));
        a.hear(3, r(7, 9));
        assert_eq!(a.full_support(), None, "already there");
    }

    #[test]
    fn changes_are_reported_once() {
        let mut a = three(r(7, 8));
        a.hear(2, r(7, 8));
        assert!(!a.hear(2, r(7, 8)), "same advertisement");
        a.raise(8);
        assert_eq!(a.take_changed(), (Some(8), vec![(2, r(7, 8))]));
        assert_eq!(a.take_changed(), (None, vec![]));
        a.restore(3, r(7, 8));
        assert_eq!(a.take_changed(), (None, vec![]), "restore is not a change");
        assert_eq!(a.full_support(), None);
    }

    fn open(dir: &std::path::Path) -> Arc<crate::repl::store::Flusher> {
        let store = crate::repl::store::Store::open(dir).unwrap();
        crate::repl::store::Flusher::new(Arc::new(store))
    }

    #[test]
    fn a_fresh_store_starts_at_the_baseline() {
        let dir = tempfile::tempdir().unwrap();
        let f = open(dir.path());
        let a = persisted(&f, 1, &[1, 2, 3], None).unwrap();
        let a = a.lock().unwrap();
        assert_eq!(a.target(), BASELINE);
        assert_eq!(a.own().active, BASELINE);
        assert!(a.heard().is_empty());
    }

    #[test]
    fn target_and_advertisements_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        {
            let f = open(dir.path());
            let a = persisted(&f, 1, &[1, 2, 3], None).unwrap();
            {
                let mut a = a.lock().unwrap();
                a.hear(2, r(7, 9));
                a.hear(3, r(7, 8));
                a.own = Range {
                    min: 7,
                    max: 9,
                    active: 7,
                };
                assert!(a.raise(8));
            }
            f.flush_now().unwrap();
        }
        let f = open(dir.path());
        let a = persisted(&f, 1, &[1, 2, 3], None).unwrap();
        let mut a = a.lock().unwrap();
        assert_eq!(a.target(), 8);
        assert_eq!(a.own().active, 8);
        assert_eq!(a.heard().get(&2), Some(&r(7, 9)));
        assert_eq!(a.heard().get(&3), Some(&r(7, 8)));
        assert_eq!(a.take_changed(), (None, vec![]), "loading is not a change");
    }

    #[test]
    fn a_member_dropped_from_the_config_is_not_restored() {
        let dir = tempfile::tempdir().unwrap();
        {
            let f = open(dir.path());
            let a = persisted(&f, 1, &[1, 2, 3], None).unwrap();
            a.lock().unwrap().hear(3, r(7, 7));
            f.flush_now().unwrap();
        }
        let f = open(dir.path());
        let a = persisted(&f, 1, &[1, 2], None).unwrap();
        assert!(a.lock().unwrap().heard().is_empty());
    }

    #[test]
    fn a_single_node_cluster_follows_its_own_range() {
        let a = Agreement::new(1, &[], r(7, 8), 7);
        assert_eq!(a.full_support(), Some(8));
    }

    #[test]
    fn a_node_starts_when_it_speaks_the_target() {
        let a = Agreement::new(1, &[1, 2], Range::own(None, BASELINE), BASELINE);
        assert_eq!(check_startup(&a), Ok(()));
    }

    #[test]
    fn a_node_refuses_to_start_past_what_its_build_speaks() {
        let target = MAX_SUPPORTED + 1;
        let a = Agreement::new(1, &[1, 2], Range::own(None, target), target);
        let e = check_startup(&a).unwrap_err();
        assert_eq!(
            e,
            StartupError::TooOld {
                target,
                min: MIN_SUPPORTED,
                max: MAX_SUPPORTED
            }
        );
        assert!(
            e.to_string().contains(&format!("target is {target}")),
            "{e}"
        );
    }

    #[test]
    fn a_node_refuses_to_start_when_capped_below_the_target() {
        // Pretend this build speaks 7..=8, capped at 7, and the cluster is at 8.
        let own = Range {
            min: 7,
            max: 7,
            active: 8,
        };
        assert_eq!(
            check(8, own, 8),
            Err(StartupError::Capped { target: 8, cap: 7 })
        );
    }
}
