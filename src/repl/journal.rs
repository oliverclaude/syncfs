//! This node's metadata journal: an ordered, persisted list of the changes
//! it made, sent to every data peer in order. Each entry records the
//! journal positions of other origins this node had applied when it made
//! it (`deps`), so receivers apply causally related changes in order.
//!
//! Entries are sent only once durable (after the flush that stored them),
//! so a crash never makes a node reuse a sequence number its peers saw.
//! An entry is dropped once every data peer has acknowledged it.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::config::NodeId;
use crate::net::wire::Entry;

use super::store::{decode, encode, Op, Table};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub deps: Vec<(NodeId, u64)>,
    pub entry: Entry,
}

impl Record {
    /// Decodes a stored record. Entries gained last fields over time (the
    /// entry is the record's last field): a `Remove` stored before it had
    /// `last_link` lacks the trailing byte and decodes as not known to be
    /// the last link, so peers remove only its path, as before. In issue
    /// #54 `Attr` gained `xattrs` and `Xattr` gained `version` and
    /// `mode_owner`; a record without them decodes with `None`, applied
    /// as before.
    pub fn decode(v: &[u8]) -> std::io::Result<Record> {
        Self::decode_old(v).map(|(r, _)| r)
    }

    /// [`Record::decode`], and whether the record was in an older layout
    /// (to be written again in the current one).
    pub fn decode_old(v: &[u8]) -> std::io::Result<(Record, bool)> {
        match decode::<Record>(v) {
            Ok(r) => Ok((r, false)),
            Err(e) => {
                // Each missing trailing field is a `None`: one 0 byte.
                for missing in 1..=2 {
                    let mut old = v.to_vec();
                    old.resize(v.len() + missing, 0);
                    let Ok(r) = decode::<Record>(&old) else {
                        continue;
                    };
                    let migrated = match &r.entry {
                        Entry::Remove { last_link, .. } => missing == 1 && !last_link,
                        Entry::Attr { xattrs, .. } => missing == 1 && xattrs.is_none(),
                        Entry::Rename { replaced, .. } => missing == 1 && replaced.is_none(),
                        Entry::Xattr {
                            version,
                            mode_owner,
                            ..
                        } => mode_owner.is_none() && (missing == 2) == version.is_none(),
                        _ => false,
                    };
                    if migrated {
                        return Ok((r, true));
                    }
                }
                Err(e)
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Journal {
    /// Next sequence number to assign.
    next: u64,
    entries: BTreeMap<u64, Record>,
    /// Highest sequence number known durable.
    durable: u64,
    /// Highest assigned when the last flush was prepared.
    staged: u64,
    /// Per data peer: highest acknowledged.
    acked: BTreeMap<NodeId, u64>,
    new: BTreeSet<u64>,
    dropped: BTreeSet<u64>,
    acks_changed: bool,
}

const NEXT_KEY: &[u8] = b"journal.next";

fn ack_key(peer: NodeId) -> Vec<u8> {
    format!("acked.{peer}").into_bytes()
}

impl Journal {
    pub fn load(
        peers: impl IntoIterator<Item = NodeId>,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        meta_next: Option<Vec<u8>>,
        positions: &[(Vec<u8>, Vec<u8>)],
    ) -> std::io::Result<Journal> {
        let mut j = Journal::default();
        for (k, v) in entries {
            let Ok(seq) = <[u8; 8]>::try_from(k.as_slice()) else {
                continue;
            };
            let seq = u64::from_be_bytes(seq);
            let (r, old) = Record::decode_old(&v)?;
            if old {
                // Written again in the current layout on the next flush.
                j.new.insert(seq);
            }
            j.entries.insert(seq, r);
        }
        let stored_next: u64 = meta_next.map(|b| decode(&b)).transpose()?.unwrap_or(1);
        let last = j.entries.keys().next_back().copied().unwrap_or(0);
        j.next = stored_next.max(last + 1).max(1);
        j.durable = j.next - 1;
        j.staged = j.durable;
        for p in peers {
            let acked = positions
                .iter()
                .find(|(k, _)| *k == ack_key(p))
                .map(|(_, v)| decode::<u64>(v))
                .transpose()?
                .unwrap_or(0);
            j.acked.insert(p, acked);
        }
        Ok(j)
    }

    pub fn append(&mut self, deps: Vec<(NodeId, u64)>, entry: Entry) -> u64 {
        let seq = self.next.max(1);
        self.next = seq + 1;
        self.entries.insert(seq, Record { deps, entry });
        self.new.insert(seq);
        seq
    }

    /// Durable entries after `after`, at most `max`.
    pub fn sendable(&self, after: u64, max: usize) -> Vec<(u64, Record)> {
        if after >= self.durable {
            return Vec::new();
        }
        self.entries
            .range(after + 1..=self.durable)
            .take(max)
            .map(|(s, r)| (*s, r.clone()))
            .collect()
    }

    /// Every kept entry, in order.
    pub fn entries(&self) -> impl Iterator<Item = (u64, &Record)> + '_ {
        self.entries.iter().map(|(s, r)| (*s, r))
    }

    pub fn durable(&self) -> u64 {
        self.durable
    }

    pub fn last(&self) -> u64 {
        self.next.saturating_sub(1)
    }

    pub fn acked(&self, peer: NodeId) -> u64 {
        self.acked.get(&peer).copied().unwrap_or(0)
    }

    /// Peers this journal is replicated to.
    pub fn peers(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.acked.keys().copied()
    }

    /// Starts replicating to `peer` (a node that now stores data), from
    /// what is still kept.
    pub fn add_peer(&mut self, peer: NodeId) {
        if let std::collections::btree_map::Entry::Vacant(e) = self.acked.entry(peer) {
            e.insert(0);
            self.acks_changed = true;
        }
    }

    pub fn drop_peer(&mut self, peer: NodeId) {
        if self.acked.remove(&peer).is_some() {
            self.acks_changed = true;
            self.trim();
        }
    }

    pub fn ack(&mut self, peer: NodeId, seq: u64) {
        let Some(a) = self.acked.get_mut(&peer) else {
            return;
        };
        let seq = seq.min(self.durable);
        if seq > *a {
            *a = seq;
            self.acks_changed = true;
            self.trim();
        }
    }

    fn trim(&mut self) {
        let low = self.acked.values().copied().min().unwrap_or(self.durable);
        let gone: Vec<u64> = self.entries.range(..=low).map(|(s, _)| *s).collect();
        for s in gone {
            self.entries.remove(&s);
            if !self.new.remove(&s) {
                self.dropped.insert(s);
            }
        }
    }

    /// Entries kept (not yet acknowledged by every peer).
    pub fn queued(&self) -> usize {
        self.entries.len()
    }

    /// Unacknowledged entries per peer.
    pub fn lag(&self) -> BTreeMap<NodeId, u64> {
        self.acked
            .iter()
            .map(|(p, a)| (*p, self.durable.saturating_sub(*a)))
            .collect()
    }

    /// Store operations for the next flush. Call [`committed`]
    /// (Self::committed) with the returned position once they are durable.
    pub fn take_changed(&mut self) -> (Vec<Op>, u64) {
        let mut ops = Vec::new();
        for s in std::mem::take(&mut self.new) {
            if let Some(r) = self.entries.get(&s) {
                ops.push((Table::Journal, s.to_be_bytes().to_vec(), Some(encode(r))));
            }
        }
        for s in std::mem::take(&mut self.dropped) {
            ops.push((Table::Journal, s.to_be_bytes().to_vec(), None));
        }
        if std::mem::take(&mut self.acks_changed) {
            for (p, a) in &self.acked {
                ops.push((Table::Positions, ack_key(*p), Some(encode(a))));
            }
        }
        let upto = self.last();
        if upto > self.staged {
            ops.push((Table::Meta, NEXT_KEY.to_vec(), Some(encode(&self.next))));
            self.staged = upto;
        }
        (ops, upto)
    }

    /// Everything up to `upto` is durable.
    pub fn committed(&mut self, upto: u64) {
        self.durable = self.durable.max(upto);
    }

    /// Drop every entry that has not been flushed yet, and reuse those
    /// sequence numbers. Peers never saw them. Returns the number of
    /// entries retracted.
    pub fn retract_undurable(&mut self) -> usize {
        let mut n = 0;
        while self.last() > self.durable {
            let last = self.last();
            self.new.remove(&last);
            self.entries.remove(&last);
            self.next = last;
            n += 1;
        }
        if self.staged > self.durable {
            self.staged = self.durable;
        }
        n
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::wire::FileId;

    fn e(n: u8) -> Entry {
        Entry::Remove {
            id: Some(FileId([n; 16])),
            path: vec![n],
            dir: false,
            version: None,
            lineage: Vec::new(),
            last_link: false,
        }
    }

    fn rows(ops: &[Op], t: Table) -> Vec<(Vec<u8>, Vec<u8>)> {
        ops.iter()
            .filter(|(x, _, v)| *x == t && v.is_some())
            .map(|(_, k, v)| (k.clone(), v.clone().unwrap()))
            .collect()
    }

    #[test]
    fn only_durable_entries_are_sent_and_acks_trim() {
        let mut j = Journal::load([2, 3], vec![], None, &[]).unwrap();
        assert_eq!(j.append(vec![], e(1)), 1);
        assert_eq!(j.append(vec![(2, 5)], e(2)), 2);
        assert!(j.sendable(0, 10).is_empty());
        let (ops, upto) = j.take_changed();
        assert_eq!(upto, 2);
        j.committed(upto);
        assert_eq!(j.sendable(0, 10).len(), 2);
        assert_eq!(j.sendable(1, 10)[0].1.deps, [(2, 5)]);
        j.ack(2, 2);
        assert_eq!(j.queued(), 2, "node 3 has not acknowledged");
        j.ack(3, 1);
        assert_eq!(j.queued(), 1);
        assert_eq!(j.lag()[&3], 1);
        let (more, _) = j.take_changed();
        // Reload: sequence numbers continue, the unacknowledged entry stays.
        let mut all = ops.clone();
        all.extend(more);
        let journal: Vec<_> = rows(&all, Table::Journal)
            .into_iter()
            .filter(|(k, _)| {
                all.iter()
                    .all(|(t, k2, v)| !(*t == Table::Journal && k2 == k && v.is_none()))
            })
            .collect();
        let next = rows(&all, Table::Meta).pop().map(|(_, v)| v);
        let back = Journal::load([2, 3], journal, next, &rows(&all, Table::Positions)).unwrap();
        assert_eq!(back.last(), 2);
        assert_eq!(back.acked(3), 1);
        assert_eq!(back.sendable(1, 10).len(), 1);
    }

    #[test]
    fn retract_undurable_reuses_the_seq_until_flush() {
        let mut j = Journal::default();
        let s = j.append(vec![], e(1));
        assert_eq!(s, 1);
        let t = j.append(vec![], e(2));
        assert_eq!(t, 2);
        assert_eq!(j.retract_undurable(), 2);
        assert_eq!(j.last(), 0);
        let s = j.append(vec![], e(3));
        assert_eq!(s, 1);
        let (_, upto) = j.take_changed();
        j.committed(upto);
        assert_eq!(j.retract_undurable(), 0);
        assert_eq!(j.last(), 1);
    }

    /// A Remove stored before `last_link` existed still loads (as not the
    /// last link); other damage is still an error.
    #[test]
    fn records_stored_before_last_link_still_decode() {
        #[derive(Serialize)]
        enum OldEntry {
            _Create,
            _Link,
            Remove {
                id: Option<FileId>,
                path: Vec<u8>,
                dir: bool,
                version: Option<crate::net::wire::Version>,
                lineage: Vec<crate::net::wire::Version>,
            },
        }
        #[derive(Serialize)]
        struct OldRecord {
            deps: Vec<(NodeId, u64)>,
            entry: OldEntry,
        }
        let old = encode(&OldRecord {
            deps: vec![(2, 7)],
            entry: OldEntry::Remove {
                id: Some(FileId([9; 16])),
                path: b"a/f".to_vec(),
                dir: false,
                version: None,
                lineage: Vec::new(),
            },
        });
        assert!(
            decode::<Record>(&old).is_err(),
            "the new layout has one more byte"
        );
        let r = Record::decode(&old).unwrap();
        assert_eq!(r.deps, vec![(2, 7)]);
        assert_eq!(
            r.entry,
            Entry::Remove {
                id: Some(FileId([9; 16])),
                path: b"a/f".to_vec(),
                dir: false,
                version: None,
                lineage: Vec::new(),
                last_link: false,
            }
        );
        let new = Record {
            deps: vec![],
            entry: Entry::Remove {
                id: None,
                path: b"x".to_vec(),
                dir: false,
                version: None,
                lineage: Vec::new(),
                last_link: true,
            },
        };
        assert_eq!(Record::decode(&encode(&new)).unwrap(), new);
        assert!(Record::decode(&old[..old.len() - 3]).is_err());
    }

    /// Issue #54: a journal written before `Xattr` had a version is read
    /// (no version) and written again in the current layout.
    #[test]
    fn an_old_xattr_record_is_read_and_migrated() {
        #[derive(Serialize)]
        enum OldEntry {
            _Create,
            _Link,
            _Remove,
            _Rename,
            _Attr,
            Xattr {
                id: FileId,
                path: Vec<u8>,
                name: Vec<u8>,
                value: Option<Vec<u8>>,
            },
        }
        #[derive(Serialize)]
        struct OldRecord {
            deps: Vec<(NodeId, u64)>,
            entry: OldEntry,
        }
        let old = encode(&OldRecord {
            deps: vec![(2, 7)],
            entry: OldEntry::Xattr {
                id: FileId([9; 16]),
                path: b"f".to_vec(),
                name: b"user.k".to_vec(),
                value: Some(b"v".to_vec()),
            },
        });
        let want = Record {
            deps: vec![(2, 7)],
            entry: Entry::Xattr {
                id: FileId([9; 16]),
                path: b"f".to_vec(),
                name: b"user.k".to_vec(),
                value: Some(b"v".to_vec()),
                version: None,
                mode_owner: None,
            },
        };
        let mut j =
            Journal::load([2], vec![(5u64.to_be_bytes().to_vec(), old)], None, &[]).unwrap();
        assert_eq!(
            j.entries().find(|(s, _)| *s == 5).map(|(_, r)| r),
            Some(&want)
        );
        let (ops, _) = j.take_changed();
        let rewritten = ops
            .iter()
            .find(|(t, k, _)| *t == Table::Journal && k.as_slice() == 5u64.to_be_bytes())
            .and_then(|(_, _, v)| v.clone())
            .expect("the old record is written again");
        assert_eq!(decode::<Record>(&rewritten).unwrap(), want);
    }

    /// Issue #54: an `Attr` stored before it had `xattrs` is read (none)
    /// and written again in the current layout.
    #[test]
    fn an_old_attr_record_is_read_and_migrated() {
        use crate::net::wire::{Attrs, Version};
        #[derive(Serialize)]
        enum OldEntry {
            _Create,
            _Link,
            _Remove,
            _Rename,
            Attr {
                id: FileId,
                path: Vec<u8>,
                version: Version,
                attrs: Attrs,
                lineage: Vec<Version>,
            },
        }
        #[derive(Serialize)]
        struct OldRecord {
            deps: Vec<(NodeId, u64)>,
            entry: OldEntry,
        }
        let version = Version {
            seq: 3,
            node: 2,
            disk: 5,
        };
        let attrs = Attrs {
            mode: 0o750,
            uid: 1,
            gid: 2,
            mtime: (3, 4),
            atime: (5, 6),
        };
        let old = encode(&OldRecord {
            deps: vec![(2, 7)],
            entry: OldEntry::Attr {
                id: FileId([9; 16]),
                path: b"d".to_vec(),
                version,
                attrs,
                lineage: vec![version],
            },
        });
        let want = Record {
            deps: vec![(2, 7)],
            entry: Entry::Attr {
                id: FileId([9; 16]),
                path: b"d".to_vec(),
                version,
                attrs,
                lineage: vec![version],
                xattrs: None,
            },
        };
        let mut j =
            Journal::load([2], vec![(5u64.to_be_bytes().to_vec(), old)], None, &[]).unwrap();
        assert_eq!(
            j.entries().find(|(s, _)| *s == 5).map(|(_, r)| r),
            Some(&want)
        );
        let (ops, _) = j.take_changed();
        let rewritten = ops
            .iter()
            .find(|(t, k, _)| *t == Table::Journal && k.as_slice() == 5u64.to_be_bytes())
            .and_then(|(_, _, v)| v.clone())
            .expect("the old record is written again");
        assert_eq!(decode::<Record>(&rewritten).unwrap(), want);
    }
}
