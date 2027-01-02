//! Winner takes the path (issue #2). Two FileIds that met at one path
//! leave the loser at `path.syncfs-conflict-<fileid-hex>`, but nodes can
//! disagree about which one lost (a Sideline is skipped where the loser
//! still sits at the live path) or keep the sidecar after the live path
//! became free. While caught up, a background pass compares every live
//! path with the FileId conflict copies of it and moves the newest
//! Version (seq, then node, then disk) to the live path, the other file
//! to its own FileId conflict name. Every node does the same locally;
//! nothing is journaled.
//!
//! A pair is left alone (and logged) while either file is locked here,
//! in a session or being written by replication, while either version is
//! unknown, and when both versions are equal; the next pass looks again.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Weak;
use std::time::Duration;

use crate::net::wire::{FileId, NodeKind, Version};

use super::backing::kind_of;
use super::conflict::fileid_conflict_name;
use super::core::Repl;

/// How long the loop waits between passes while something is left to
/// retry, and at most for a wakeup otherwise.
const PASS_EVERY: Duration = Duration::from_millis(500);
/// How long it waits before looking again at pairs left alone only for
/// an unknown or equal version (a Data entry, which does not wake the
/// loop, can make a version known).
const VERSIONS_EVERY: Duration = Duration::from_secs(10);

/// What one pass did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Pass {
    /// Files moved.
    pub moved: usize,
    /// Pairs left for the next pass: locked, busy, or a move failed.
    pub deferred: usize,
    /// Pairs left alone for an unknown or equal version.
    pub waiting: usize,
}

/// The live path `p` is a FileId conflict copy of, if `p` is the FileId
/// conflict name of `id`.
fn live_of(p: &[u8], id: FileId) -> Option<&[u8]> {
    let suffix = fileid_conflict_name(b"", id);
    (p.len() > suffix.len() && p.ends_with(&suffix)).then(|| &p[..p.len() - suffix.len()])
}

enum Outcome {
    /// Already right (or the pair is gone).
    Done,
    Moved(usize),
    /// Left for the next pass, for this reason.
    Deferred(&'static str),
    /// Left alone for an unknown or equal version, for this reason.
    Waiting(&'static str),
}

/// A version and the nodes listed as holding it.
type Holding = (Version, Vec<crate::config::NodeId>);

/// No-replace renames: never overwrite a file that appeared meanwhile.
const NOREPLACE: u32 = libc::RENAME_NOREPLACE;

impl Repl {
    /// One pass over the FileId conflict copies (see the module docs).
    /// `logged`: what was logged already, so a pair that stays deferred
    /// is logged once.
    pub(crate) fn place_winners(&self, logged: &mut HashSet<(Vec<u8>, &'static str)>) -> Pass {
        self.rename_old_kept_copies();
        self.drop_kept_copies_live_elsewhere();
        self.drop_kept_copies_the_deleter_saw();
        self.restore_kept_copies_live_on_a_peer();
        let pairs: Vec<(Vec<u8>, FileId, Vec<u8>)> = {
            let st = self.state();
            st.index
                .files()
                .flat_map(|(id, rec)| {
                    rec.paths.iter().filter_map(move |p| {
                        live_of(p, *id).map(|live| (p.clone(), *id, live.to_vec()))
                    })
                })
                .collect()
        };
        let mut pass = Pass::default();
        for (sidecar, id, live) in pairs {
            if self.stopping() {
                break;
            }
            let outcome = self.place_one(&sidecar, id, &live);
            match outcome {
                Outcome::Done => {
                    logged.retain(|(p, _)| *p != sidecar);
                }
                Outcome::Moved(n) => {
                    pass.moved += n;
                    logged.retain(|(p, _)| *p != sidecar);
                }
                Outcome::Deferred(why) | Outcome::Waiting(why) => {
                    if matches!(outcome, Outcome::Waiting(_)) {
                        pass.waiting += 1;
                    } else {
                        pass.deferred += 1;
                    }
                    if logged.insert((sidecar.clone(), why)) {
                        log::info!(
                            "replication: leaving {} ({id}) and {} as they are for now: {why}",
                            String::from_utf8_lossy(&sidecar),
                            String::from_utf8_lossy(&live),
                        );
                    }
                }
            }
        }
        if pass.moved > 0 {
            let _ = self.flusher.flush_now();
            self.cv.notify_all();
        }
        pass
    }

    /// Removes an empty leftover directory that an earlier Preserve made
    /// at a conflict name, when the original path holds a directory.
    pub(crate) fn clean_empty_conflict_dir(&self, sidecar: &[u8], x: FileId, live: &[u8]) -> bool {
        if !self.preserve_enabled() {
            return false;
        }
        let Some(_held) = self.try_hold_both(x, None) else {
            return false;
        };
        let mut st = self.state();
        let Some(rec) = st.index.rec(&x) else {
            return false;
        };
        if rec.paths.len() != 1
            || rec.paths[0].as_slice() != sidecar
            || rec.version.is_some_and(|v| v.seq > 0)
            || st.inflight.is_some()
            || st.locked_here.contains_key(&x)
            || st.sessions.contains_key(&x)
        {
            // Versioned empty conflict directories keep losing attribute
            // changes (issue #54).
            return false;
        }
        let mut prefix = sidecar.to_vec();
        prefix.push(b'/');
        if st
            .redirects
            .values()
            .any(|(id, p)| *id == x || p.as_slice() == sidecar)
            || st.index.paths().any(|p| p.starts_with(&prefix))
        {
            return false;
        }
        let is_dir = |p: &[u8]| {
            self.backing
                .stat(p)
                .is_ok_and(|s| super::backing::kind_of(&s) == NodeKind::Dir)
        };
        if !is_dir(sidecar) || !is_dir(live) {
            return false;
        }
        // Removed from the disk only if empty.
        if self.backing.remove(sidecar, true).is_err() {
            return false;
        }
        st.index.remove_path(sidecar);
        st.dirty.forget(x);
        drop(st);
        self.invalidate_entry(sidecar);
        self.cv.notify_all();
        log::info!(
            "replication: removed empty leftover conflict directory {}",
            String::from_utf8_lossy(sidecar)
        );
        true
    }

    fn place_one(&self, sidecar: &[u8], x: FileId, live: &[u8]) -> Outcome {
        if self.clean_empty_conflict_dir(sidecar, x, live) {
            return Outcome::Moved(1);
        }
        let occupant = self.state().index.get(live);
        if occupant == Some(x) {
            return Outcome::Done;
        }
        let Some(_held) = self.try_hold_both(x, occupant) else {
            return Outcome::Deferred("replication is writing one of the files");
        };
        let regular = |p: &[u8]| {
            self.backing
                .stat(p)
                .is_ok_and(|s| kind_of(&s) == NodeKind::File)
        };
        let mut st = self.state();
        // Again under the lock: anything may have changed.
        if st.index.get(sidecar) != Some(x) || st.index.rec(&x).is_none_or(|r| r.paths.len() != 1) {
            return Outcome::Done;
        }
        let y = st.index.get(live);
        if y != occupant {
            return Outcome::Deferred("the live path changed meanwhile");
        }
        if st.inflight.is_some() {
            return Outcome::Deferred("a local namespace change is in flight");
        }
        let busy = |id: &FileId| st.locked_here.contains_key(id) || st.sessions.contains_key(id);
        if busy(&x) || y.as_ref().is_some_and(busy) {
            return Outcome::Deferred("one of the files is locked or in a session here");
        }
        if st.index.kept_after(&x).is_some() {
            // Kept across a deletion: the deleted name stays free (#136).
            return Outcome::Done;
        }
        let known = |id: &FileId| st.index.version(id).filter(|v| v.seq > 0);
        let Some(vx) = known(&x) else {
            return Outcome::Waiting("the conflict copy's version is unknown");
        };
        if !regular(sidecar) {
            return Outcome::Deferred("the conflict copy is not a regular file here");
        }
        let Some(y) = y else {
            // The live path is free: the copy is the newest file there.
            if self.backing.exists(live) {
                return Outcome::Deferred("the live path exists but is not indexed");
            }
            let moved = self.backing.stat(sidecar).ok();
            if let Err(e) = self.backing.rename(sidecar, live, NOREPLACE) {
                log::debug!(
                    "replication: cannot move {} back to {}: {e}",
                    String::from_utf8_lossy(sidecar),
                    String::from_utf8_lossy(live)
                );
                return Outcome::Deferred("moving it back failed");
            }
            st.index.rename(sidecar, live);
            drop(st);
            self.after_move(sidecar, moved.as_ref(), live);
            log::info!(
                "replication: {} ({x}, version {}) takes the free path {}",
                String::from_utf8_lossy(sidecar),
                fmt(vx),
                String::from_utf8_lossy(live)
            );
            return Outcome::Moved(1);
        };
        if st.index.rec(&y).is_none_or(|r| r.paths.len() != 1) || !regular(live) {
            return Outcome::Deferred("the live file has other links or is not a regular file");
        }
        let Some(vy) = known(&y) else {
            return Outcome::Waiting("the live file's version is unknown");
        };
        if vx == vy {
            return Outcome::Waiting("both files have the same version");
        }
        if vx < vy {
            return Outcome::Done; // the newest is at the live path already
        }
        // The copy is newer: the live file goes to its own conflict name
        // first, then the copy takes the live path (a crash in between
        // leaves the live path free, which the next pass handles).
        let loser_to = fileid_conflict_name(live, y);
        if st.index.get(&loser_to).is_some() || self.backing.exists(&loser_to) {
            return Outcome::Deferred("the live file's conflict name is taken");
        }
        let (moved_y, moved_x) = (
            self.backing.stat(live).ok(),
            self.backing.stat(sidecar).ok(),
        );
        if let Err(e) = self.backing.rename(live, &loser_to, NOREPLACE) {
            log::debug!(
                "replication: cannot move {} aside to {}: {e}",
                String::from_utf8_lossy(live),
                String::from_utf8_lossy(&loser_to)
            );
            return Outcome::Deferred("moving the live file aside failed");
        }
        st.index.rename(live, &loser_to);
        let back = self.backing.rename(sidecar, live, NOREPLACE);
        if back.is_ok() {
            st.index.rename(sidecar, live);
        }
        drop(st);
        self.after_move(live, moved_y.as_ref(), &loser_to);
        if let Err(e) = back {
            log::warn!(
                "replication: cannot move {} to {}: {e}",
                String::from_utf8_lossy(sidecar),
                String::from_utf8_lossy(live)
            );
            return Outcome::Moved(1);
        }
        self.after_move(sidecar, moved_x.as_ref(), live);
        log::info!(
            "replication: {} ({x}, version {}) is newer than {y} (version {}): it takes {}, \
             and {y} is kept as {}",
            String::from_utf8_lossy(sidecar),
            fmt(vx),
            fmt(vy),
            String::from_utf8_lossy(live),
            String::from_utf8_lossy(&loser_to)
        );
        Outcome::Moved(2)
    }

    /// Whether `p` is a name a kept copy can have: in .syncfs-conflicts,
    /// a FileId conflict name, or the old root-level kept name.
    fn is_kept_name(p: &[u8], id: FileId) -> bool {
        let suffix = crate::repl::conflict::fileid_conflict_name(b"", id);
        p.starts_with(b".syncfs-conflicts/")
            || p == crate::repl::apply::preserve::root_kept_name(id)
            || (p.len() > suffix.len() && p.ends_with(&suffix))
    }

    fn same_bytes(&self, a: &[u8], b: &[u8]) -> bool {
        use std::io::Read as _;
        let read = |p: &[u8]| -> std::io::Result<Vec<u8>> {
            let mut v = Vec::new();
            self.backing.open_read(p)?.read_to_end(&mut v)?;
            Ok(v)
        };
        matches!((read(a), read(b)), (Ok(x), Ok(y)) if x == y)
    }

    /// Issue #149 case 1 (chosen by Claude). A file kept across a deletion
    /// can also be live under another name here, as the same inode (a hard
    /// link) or as a second copy with the same bytes. If the kept copy's
    /// content is exactly the live file's, the kept name is dropped: the
    /// content stays at the live path. A kept copy whose content differs
    /// stays. Local only; nothing is journaled.
    pub(crate) fn drop_kept_copies_live_elsewhere(&self) {
        if !self.preserve_enabled() {
            return;
        }
        let candidates: Vec<(FileId, Vec<Vec<u8>>)> = {
            let st = self.state();
            st.index
                .files()
                .filter(|(id, _)| st.index.kept_after(id).is_some())
                .filter(|(_, r)| r.paths.len() > 1)
                .map(|(id, r)| (*id, r.paths.clone()))
                .collect()
        };
        for (id, paths) in candidates {
            let kept: Vec<&Vec<u8>> = paths.iter().filter(|p| Self::is_kept_name(p, id)).collect();
            let live: Vec<&Vec<u8>> = paths
                .iter()
                .filter(|p| !Self::is_kept_name(p, id))
                .collect();
            if kept.is_empty() || live.is_empty() {
                continue;
            }
            let Some(_held) = self.try_hold_both(id, None) else {
                continue;
            };
            {
                let st = self.state();
                if st.index.rec(&id).is_none_or(|r| r.paths != paths)
                    || st.locked_here.contains_key(&id)
                    || st.sessions.contains_key(&id)
                    || st.inflight.is_some()
                {
                    continue;
                }
            }
            let regular = |p: &[u8]| {
                self.backing
                    .stat(p)
                    .is_ok_and(|s| kind_of(&s) == NodeKind::File)
            };
            let Some(live) = live.iter().find(|p| regular(p)) else {
                continue;
            };
            for k in kept {
                if !regular(k) || !self.same_bytes(k, live) {
                    continue;
                }
                if self.backing.remove(k, false).is_err() {
                    continue;
                }
                let mut st = self.state();
                if st.index.get(k) == Some(id) {
                    st.index.remove_path(k);
                }
                drop(st);
                self.invalidate_entry(k);
                log::info!(
                    "replication: dropped kept copy {}: {id} is live at {} with the same content",
                    String::from_utf8_lossy(k),
                    String::from_utf8_lossy(live)
                );
            }
        }
    }

    /// Issue #149 case 2, option A (chosen by Claude). A kept copy that is
    /// the file's only name here stays while other nodes deleted the file.
    /// When every connected data peer has removed the file, and one of
    /// those deletions covers the kept content's version (its version or
    /// its history includes it), the deleter had seen that content: drop
    /// the kept copy. Content newer than the deletion, or outside its
    /// history, stays. No protocol change: this uses the hash request.
    pub(crate) fn drop_kept_copies_the_deleter_saw(&self) {
        if !self.preserve_enabled() || self.rebuilding.load(Ordering::SeqCst) {
            return;
        }
        let candidates: Vec<(FileId, Vec<u8>, Option<Version>)> = {
            let st = self.state();
            st.index
                .files()
                .filter(|(id, r)| {
                    r.paths.len() == 1
                        && Self::is_kept_name(&r.paths[0], **id)
                        && st.index.kept_after(id).is_some()
                })
                .map(|(id, r)| (*id, r.paths[0].clone(), r.version))
                .collect()
        };
        if candidates.is_empty() {
            return;
        }
        let peers = self.data_peers_up();
        if peers.is_empty() {
            return;
        }
        for (id, path, version) in candidates {
            let mut deletions = Vec::new();
            let mut all_removed = true;
            for &p in &peers {
                match self.remote_hashes(p, id) {
                    Ok(remote) if remote.removed => deletions.push(crate::repl::files::Deletion {
                        version: remote.version,
                        lineage: remote.lineage,
                        seen: None,
                    }),
                    _ => {
                        all_removed = false;
                        break;
                    }
                }
            }
            if !all_removed {
                continue;
            }
            let stamp = self.state().index.rec(&id).and_then(|r| r.stamp);
            let covered = deletions
                .iter()
                .any(|d| !self.should_restore(id, d, version, stamp));
            if !covered {
                continue;
            }
            let Some(_held) = self.try_hold_both(id, None) else {
                continue;
            };
            {
                let st = self.state();
                if st
                    .index
                    .rec(&id)
                    .is_none_or(|r| r.paths != vec![path.clone()])
                    || st.locked_here.contains_key(&id)
                    || st.sessions.contains_key(&id)
                {
                    continue;
                }
            }
            if self.backing.remove(&path, false).is_err() && self.backing.exists(&path) {
                continue;
            }
            let mut st = self.state();
            st.index.remove_path(&path);
            st.dirty.forget(id);
            drop(st);
            self.invalidate_entry(&path);
            self.cv.notify_all();
            log::info!(
                "replication: dropped kept copy {}: every connected node deleted {id}, and the deletion covered its content",
                String::from_utf8_lossy(&path)
            );
        }
    }

    /// Issue #155 option 1 (chosen by Claude). This node has a file only
    /// as a kept copy in .syncfs-conflicts, while a connected peer has the
    /// same file live at a path, with exactly the same bytes. The kept
    /// copy is renamed to that live path and the kept marker is cleared.
    /// Nothing is transferred and no message is added: the peer's tree
    /// listing gives the path, and the hash request compares the bytes.
    /// If something else occupies the live path here, the copy stays and
    /// this is logged.
    ///
    /// No ping-pong: afterwards the file is at a live path here, so it is
    /// no longer a candidate, and the #149 case 1 drop needs a kept name
    /// beside a live name of the same file, which is gone. Placement's
    /// kept_after rule only holds back conflict copies, and a live path is
    /// not one.
    pub(crate) fn restore_kept_copies_live_on_a_peer(&self) {
        if !self.preserve_enabled() || self.rebuilding.load(Ordering::SeqCst) {
            return;
        }
        let candidates: Vec<(FileId, Vec<u8>)> = {
            let st = self.state();
            st.index
                .files()
                .filter(|(id, r)| {
                    r.paths.len() == 1
                        && r.paths[0].starts_with(b".syncfs-conflicts/")
                        && st.index.kept_after(id).is_some()
                })
                .map(|(id, r)| (*id, r.paths[0].clone()))
                .collect()
        };
        if candidates.is_empty() {
            return;
        }
        let peers: Vec<crate::config::NodeId> = self
            .peers
            .iter()
            .copied()
            .filter(|&p| p != self.me && self.net.session_of(p) != 0)
            .collect();
        if peers.is_empty() {
            return;
        }
        let mut trees: Vec<(crate::config::NodeId, Vec<crate::net::wire::TreeNode>)> = Vec::new();
        for &p in &peers {
            if let Ok(Some((_, nodes))) = self.fetch_tree(p) {
                trees.push((p, nodes));
            }
        }
        for (id, kept) in candidates {
            let mut target: Option<(crate::config::NodeId, Vec<u8>)> = None;
            'peers: for (p, nodes) in &trees {
                for n in nodes {
                    if n.id == id
                        && n.kind == NodeKind::File
                        && !Self::is_kept_name(&n.path, id)
                        && !n.path.starts_with(b".syncfs/")
                    {
                        target = Some((*p, n.path.clone()));
                        break 'peers;
                    }
                }
            }
            let Some((peer, live)) = target else {
                continue;
            };
            // Exactly the same bytes: same size, and every block hash.
            let same = match (self.remote_hashes(peer, id), self.backing.stat(&kept)) {
                (Ok(remote), Ok(local))
                    if !remote.removed && remote.size == local.st_size as u64 =>
                {
                    self.whole_file_matches(peer, id, &kept).unwrap_or(false)
                }
                _ => false,
            };
            if !same {
                continue;
            }
            let Some(_held) = self.try_hold_both(id, self.state().index.get(&live)) else {
                continue;
            };
            {
                let st = self.state();
                if st
                    .index
                    .rec(&id)
                    .is_none_or(|r| r.paths != vec![kept.clone()])
                    || st.locked_here.contains_key(&id)
                    || st.sessions.contains_key(&id)
                    || st.inflight.is_some()
                {
                    continue;
                }
                if st.index.get(&live).is_some() {
                    drop(st);
                    log::info!(
                        "replication: kept copy {} stays: {} is taken here",
                        String::from_utf8_lossy(&kept),
                        String::from_utf8_lossy(&live)
                    );
                    continue;
                }
            }
            if let Some(i) = live.iter().rposition(|b| *b == b'/') {
                let parent = &live[..i];
                let parent_is_dir = self
                    .backing
                    .stat(parent)
                    .is_ok_and(|s| kind_of(&s) == NodeKind::Dir);
                if !parent_is_dir {
                    log::info!(
                        "replication: kept copy {} stays: the directory of {} is not here",
                        String::from_utf8_lossy(&kept),
                        String::from_utf8_lossy(&live)
                    );
                    continue;
                }
            }
            if self.backing.exists(&live) {
                log::info!(
                    "replication: kept copy {} stays: {} exists here but is not indexed",
                    String::from_utf8_lossy(&kept),
                    String::from_utf8_lossy(&live)
                );
                continue;
            }
            if let Err(e) = self.backing.rename(&kept, &live, NOREPLACE) {
                log::info!(
                    "replication: kept copy {} stays: cannot move it to {}: {e}",
                    String::from_utf8_lossy(&kept),
                    String::from_utf8_lossy(&live)
                );
                continue;
            }
            let mut st = self.state();
            st.index.rename(&kept, &live);
            st.index.clear_kept_after(id);
            drop(st);
            self.invalidate_entry(&kept);
            self.invalidate_entry(&live);
            self.cv.notify_all();
            log::info!(
                "replication: moved kept copy {} to {}: node {peer} has {id} live there with the same content",
                String::from_utf8_lossy(&kept),
                String::from_utf8_lossy(&live)
            );
        }
    }

    /// Tells every voter that this node no longer holds the files it has
    /// no record of (not even a tombstone) but is still listed as holding
    /// in its own versions table (issue #2, 0x5 r3): a `VersionHolders`
    /// without this node, per listed version, which also clears the local
    /// table. Never for a version this node is the only holder of.
    /// Returns how many announcements were sent.
    pub(crate) fn drop_holdings_without_record(&self) -> usize {
        if self.rebuilding.load(Ordering::SeqCst) {
            return 0;
        }
        let me = self.me;
        let listed: Vec<(FileId, Vec<Holding>)> = {
            let table = self.locks.versions();
            let t = super::core::lock(&table);
            t.files()
                .filter_map(|(f, i)| {
                    let mut out = Vec::new();
                    if let Some(l) = i.latest.filter(|_| i.holders.contains(&me)) {
                        out.push((l, i.holders.clone()));
                    }
                    if let Some(c) = i.committed.filter(|_| i.committed_holders.contains(&me)) {
                        if out.iter().all(|(v, _)| *v != c) {
                            out.push((c, i.committed_holders.clone()));
                        }
                    }
                    (!out.is_empty()).then_some((*f, out))
                })
                .collect()
        };
        let gone: Vec<_> = {
            let mut st = self.state();
            let st = &mut *st;
            listed
                .into_iter()
                .filter(|(f, _)| !st.index.has_record(f))
                .inspect(|(f, _)| {
                    for ((id, _), h) in st.holders.iter_mut() {
                        if id == f {
                            h.remove(&me);
                        }
                    }
                })
                .collect()
        };
        let mut sent = 0;
        for (file, versions) in gone {
            for (version, holders) in versions {
                let rest: Vec<_> = holders.into_iter().filter(|h| *h != me).collect();
                if rest.is_empty() {
                    continue; // the last holder stays
                }
                log::info!(
                    "replication: no record of {file} here; no longer a holder of version {}",
                    fmt(version)
                );
                self.announce_holders(file, version, rest);
                sent += 1;
            }
        }
        sent
    }

    fn after_move(&self, from: &[u8], moved: Option<&rustix::fs::Stat>, to: &[u8]) {
        self.note_moved(from, moved);
        self.invalidate_entry(from);
        self.invalidate_entry(to);
    }
}

fn fmt(v: Version) -> String {
    format!("seq {} node {} disk {}", v.seq, v.node, v.disk)
}

/// Runs [`Repl::drop_holdings_without_record`] and
/// [`Repl::place_winners`] while the node is caught up: at the start,
/// whenever a peer's namespace entry was applied, and again after a pass
/// that left something for later (and after records were dropped).
pub(crate) fn placement_loop(weak: Weak<Repl>) {
    let mut seen = u64::MAX;
    let mut retry = false;
    let mut logged = HashSet::new();
    loop {
        let Some(r) = weak.upgrade() else { return };
        if r.stopping() {
            return;
        }
        let gen = r.placement_gen.load(Ordering::SeqCst);
        if gen == seen && !retry {
            let st = r.state();
            if r.stopping() {
                return;
            }
            if r.placement_gen.load(Ordering::SeqCst) == seen {
                // wait_timeout, not wait: shutdown notifies without
                // holding `st`.
                drop(r.cv.wait_timeout(st, PASS_EVERY));
            }
            continue;
        }
        if r.rebuilding.load(Ordering::SeqCst) || !r.caught_up() {
            // Not caught up: the copies may still move; look later.
            drop(r);
            std::thread::sleep(PASS_EVERY);
            continue;
        }
        seen = gen;
        r.drop_holdings_without_record();
        let pass = r.place_winners(&mut logged);
        drop(r);
        if pass.deferred > 0 {
            retry = true;
            std::thread::sleep(PASS_EVERY);
        } else if pass.waiting > 0 {
            retry = true;
            // Sleep in steps so a namespace wakeup or shutdown is seen.
            let until = std::time::Instant::now() + VERSIONS_EVERY;
            while std::time::Instant::now() < until {
                let Some(r) = weak.upgrade() else { return };
                if r.stopping() || r.placement_gen.load(Ordering::SeqCst) != seen {
                    break;
                }
                drop(r);
                std::thread::sleep(PASS_EVERY);
            }
        } else {
            retry = false;
        }
    }
}

impl Repl {
    /// Old kept copies sit at path.syncfs-conflict-fileid. Their
    /// name depends on the path this node knew, so nodes can disagree
    /// (issue #146). Move each one kept across a deletion (kept_after)
    /// to syncfs-conflict-fileid at the root, once. Every node does
    /// the same locally; nothing is journaled.
    fn rename_old_kept_copies(&self) {
        let jobs: Vec<(FileId, Vec<u8>)> = {
            let st = self.state();
            st.index
                .files()
                .filter_map(|(id, rec)| {
                    st.index.kept_after(id)?;
                    let suffix = fileid_conflict_name(b"", *id);
                    let root = crate::repl::apply::preserve::root_kept_name(*id);
                    rec.paths.iter().find_map(|p| {
                        let old_style = p.len() > suffix.len() && p.ends_with(&suffix);
                        (old_style || *p == root).then(|| (*id, p.clone()))
                    })
                })
                .collect()
        };
        for (id, from) in jobs {
            let to = crate::repl::apply::preserve::kept_conflict_name(b"", id);
            let Some(_g) = self.try_hold_both(id, None) else {
                continue;
            };
            {
                let st = self.state();
                if st.locked_here.contains_key(&id) || st.sessions.contains_key(&id) {
                    continue;
                }
            }
            if let Err(e) = self.ensure_kept_dir() {
                log::debug!("replication: cannot make the kept-copy folder: {e}");
                return;
            }
            {
                let st = self.state();
                if st.index.get(&to).is_some_and(|k| k != id) {
                    continue;
                }
            }
            if self.backing.exists(&to) && self.state().index.get(&to) != Some(id) {
                continue;
            }
            match self.backing.rename(&from, &to, libc::RENAME_NOREPLACE) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => {
                    log::debug!(
                        "replication: cannot rename kept copy {} to {}: {e}",
                        String::from_utf8_lossy(&from),
                        String::from_utf8_lossy(&to)
                    );
                    continue;
                }
            }
            self.note_moved(&from, None);
            self.invalidate_entry(&from);
            self.invalidate_entry(&to);
            let mut st = self.state();
            st.index.insert(&to, id);
            if st.index.get(&from) == Some(id) {
                st.index.remove_path(&from);
            }
            log::info!(
                "replication: renamed kept copy {} to {}",
                String::from_utf8_lossy(&from),
                String::from_utf8_lossy(&to)
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_path_of_a_fileid_conflict_copy() {
        let id = FileId([0xab; 16]);
        let other = FileId([0xcd; 16]);
        let side = fileid_conflict_name(b"a/f3", id);
        assert_eq!(live_of(&side, id), Some(&b"a/f3"[..]));
        assert_eq!(live_of(&side, other), None);
        assert_eq!(live_of(b"a/f3", id), None);
        assert_eq!(live_of(&fileid_conflict_name(b"", id), id), None);
    }
}
