//! Reconciling the namespace after an unclean stop. Namespace changes made
//! in the crash window (up to one store flush before the stop) may be on
//! the disk without their journal entry. Before local changes are taken
//! (see `rejoin`), the node lists the tree of a data peer at a moment when
//! both have applied exactly the same entries (and the peer has every
//! entry of this node's journal), and compares:
//!
//! - a path on both sides whose version, size, or block hashes differ is
//!   restored from the peer (an empty or stale file must not count as
//!   caught up);
//! - a path only here is a change of this node's that was not recorded:
//!   it is sent as a new file (`Create`, and its data), unless the FileId
//!   already lives at a different path on the peer: then this node moves
//!   the file back to the peer's journaled name (`Rename`) and does not
//!   keep both names (issue #2);
//! - a path only there was removed or renamed away here without a record:
//!   it is restored from the peer, unless that FileId was already moved
//!   back as above.
//!
//! If that moment does not come before the rejoin gate opens (no peer, or
//! constant changes), the comparison is skipped with a warning.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::sync::atomic::Ordering;
use std::sync::Weak;
use std::time::Duration;

use crate::config::NodeId;
use crate::net::wire::{Entry, FileId, NodeKind, TreeNode, Version};

use super::backing::{attrs_of, kind_of};
use super::core::{lock, Repl};
use super::fresh::Copy;

impl Repl {
    /// Whether this node and `source` (whose listing had `positions`)
    /// had applied the same entries.
    fn same_positions(&self, positions: &[(NodeId, u64)]) -> bool {
        let pos: BTreeMap<NodeId, u64> = positions.iter().copied().collect();
        let st = self.state();
        if pos.get(&self.me).copied().unwrap_or(0) < st.journal.durable()
            || st.journal.durable() < st.journal.last()
        {
            return false;
        }
        self.peers
            .iter()
            .all(|o| st.applied.get(o).copied().unwrap_or(0) == pos.get(o).copied().unwrap_or(0))
    }

    /// Compares the local tree with `source`'s `nodes` (see the module
    /// docs). Returns (paths sent, paths restored).
    fn reconcile_with(&self, source: NodeId, nodes: Vec<TreeNode>) -> io::Result<(u64, u64)> {
        let theirs: BTreeMap<Vec<u8>, TreeNode> =
            nodes.into_iter().map(|n| (n.path.clone(), n)).collect();
        let mine = self.backing.list()?;
        let mut theirs_by_id: HashMap<FileId, Vec<Vec<u8>>> = HashMap::new();
        for n in theirs.values() {
            theirs_by_id.entry(n.id).or_default().push(n.path.clone());
        }
        // Same FileId at A here and B on the peer: move back to the
        // peer's journaled name. Only the unambiguous case (one name
        // here, one there, dest free). Hard links, several names, or a
        // dest occupied locally are left on the path-only path; those
        // rules were not chosen.
        let mut reverted = HashSet::new();
        let plans = {
            let st = self.state();
            let mut plans = Vec::new();
            let mut seen = HashSet::new();
            for p in &mine {
                let Some(id) = st.index.get(p) else {
                    continue;
                };
                if !seen.insert(id) {
                    continue;
                }
                let Some(rec) = st.index.rec(&id) else {
                    continue;
                };
                if rec.paths.len() != 1 {
                    continue;
                }
                let from = rec.paths[0].clone();
                let Some(peer_paths) = theirs_by_id.get(&id) else {
                    continue;
                };
                if peer_paths.len() != 1 {
                    continue;
                }
                let to = peer_paths[0].clone();
                if from == to {
                    continue;
                }
                if st.index.get(&to).is_some() || self.backing.exists(&to) {
                    continue;
                }
                plans.push((id, from, to));
            }
            plans
        };
        let mut restored = 0;
        for (id, from, to) in plans {
            self.revert_to_journaled_name(id, &from, &to)?;
            reverted.insert(from);
            reverted.insert(to);
            restored += 1;
        }
        let mut sent = 0;
        let mut by_inode: HashMap<(u64, u64), (FileId, Vec<u8>)> = HashMap::new();
        for p in &mine {
            if theirs.contains_key(p) || reverted.contains(p) {
                continue;
            }
            if !self.backing.exists(p) {
                continue;
            }
            self.publish(p, &mut by_inode)?;
            sent += 1;
        }
        for (p, n) in &theirs {
            if self.backing.exists(p) {
                if reverted.contains(p) {
                    continue;
                }
                if self.repair_content(source, n)? {
                    restored += 1;
                }
                continue;
            }
            match self.restore(source, n) {
                Ok(()) => restored += 1,
                Err(e) => log::warn!(
                    "reconcile: restoring {} from node {source}: {e}",
                    String::from_utf8_lossy(p)
                ),
            }
        }
        self.flusher.flush_now()?;
        self.cv.notify_all();
        Ok((sent, restored))
    }

    /// The FileId is at `from` here and at `to` on the peer. Move it back
    /// to the peer's journaled name and record a Rename (issue #2).
    fn revert_to_journaled_name(&self, id: FileId, from: &[u8], to: &[u8]) -> io::Result<()> {
        log::warn!(
            "reconcile: {} was moved to {} without a record; moving it back to the peer's              journaled name",
            String::from_utf8_lossy(from),
            String::from_utf8_lossy(to),
        );
        let moved = self.backing.stat(from).ok();
        self.backing.rename(from, to, 0)?;
        self.invalidate_entry(from);
        self.invalidate_entry(to);
        self.note_moved(from, moved.as_ref());
        let mut st = self.state();
        st.index.rename(from, to);
        self.append(
            &mut st,
            Entry::Rename {
                id: Some(id),
                from: from.to_vec(),
                to: to.to_vec(),
                flags: 0,
                replaced: self.replaced_nothing(),
            },
        );
        Ok(())
    }

    /// Sends the local `path` (not known to peers) as a new file.
    fn publish(
        &self,
        path: &[u8],
        by_inode: &mut HashMap<(u64, u64), (FileId, Vec<u8>)>,
    ) -> io::Result<()> {
        let stat = self.backing.stat(path)?;
        let kind = kind_of(&stat);
        let attrs = attrs_of(&stat);
        log::warn!(
            "reconcile: {} was not recorded before the unclean stop; sending it",
            String::from_utf8_lossy(path)
        );
        let mut st = self.state();
        if kind == NodeKind::File && stat.st_nlink > 1 {
            if let Some((id, existing)) = by_inode.get(&(stat.st_dev, stat.st_ino)) {
                let id = *id;
                st.index.insert(path, id);
                let entry = Entry::Link {
                    id,
                    existing: existing.clone(),
                    path: path.to_vec(),
                };
                self.append(&mut st, entry);
                return Ok(());
            }
        }
        let id = FileId::random();
        by_inode.insert((stat.st_dev, stat.st_ino), (id, path.to_vec()));
        let target = if kind == NodeKind::Symlink {
            drop(st);
            let t = self.backing.readlink(path)?;
            st = self.state();
            t
        } else {
            Vec::new()
        };
        st.index.insert(path, id);
        self.append(
            &mut st,
            Entry::Create {
                id,
                path: path.to_vec(),
                kind,
                attrs,
                rdev: stat.st_rdev,
                target,
            },
        );
        if kind == NodeKind::File && stat.st_size > 0 {
            let version = Version {
                seq: 1,
                node: self.me,
                disk: self.disk,
            };
            st.index.set_version(id, version);
            let blocks = (stat.st_size as u64).div_ceil(self.block_size);
            st.dirty.mark_all(id, version, blocks);
            let seq = self.append(
                &mut st,
                Entry::Data {
                    id,
                    path: path.to_vec(),
                    version,
                    size: stat.st_size as u64,
                    attrs,
                    lineage: Vec::new(),
                },
            );
            st.awaiting.insert(seq, (id, version));
            st.holders.entry((id, version)).or_default().insert(self.me);
        }
        Ok(())
    }

    /// Makes `n` (only on `source`) here again.
    fn restore(&self, source: NodeId, n: &TreeNode) -> io::Result<()> {
        log::warn!(
            "reconcile: {} is on node {source} but not here (a change not recorded before the \
             unclean stop); restoring it",
            String::from_utf8_lossy(&n.path)
        );
        let other = self
            .state()
            .index
            .rec(&n.id)
            .and_then(|r| r.paths.iter().find(|p| self.backing.exists(p)).cloned());
        if let (NodeKind::File, Some(existing)) = (n.kind, other) {
            self.backing.link(&existing, &n.path)?;
            self.state().index.insert(&n.path, n.id);
            return Ok(());
        }
        self.backing
            .create(&n.path, n.kind, &n.meta.attrs, n.rdev, &n.target)?;
        {
            let mut st = self.state();
            st.index.insert(&n.path, n.id);
            if n.kind == NodeKind::File {
                st.index.forget_version(n.id);
            }
        }
        if n.kind == NodeKind::File {
            let _g = self.hold(n.id);
            self.copy_from(n.id, source, Copy::Rebuild)?;
        }
        Ok(())
    }

    /// Same path on both sides after an unclean stop, but the version,
    /// size, or bytes differ. A path-only comparison would leave an empty
    /// or stale file in place and the node would still report itself in
    /// sync (issue #2).
    fn repair_content(&self, source: NodeId, n: &TreeNode) -> io::Result<bool> {
        if n.kind != NodeKind::File {
            return Ok(false);
        }
        let stat = self.backing.stat(&n.path)?;
        let size = stat.st_size as u64;
        let local = self.state().index.version(&n.id);
        let peer_newer = match (local, n.version) {
            (None, Some(_)) => true,
            (Some(l), Some(p)) => p > l,
            _ => false,
        };
        let version_matches = local == n.version;
        let same_version_wrong_size = version_matches && size != n.meta.size;
        let same_version_wrong_hash = version_matches
            && size == n.meta.size
            && self.content_differs(n.id, &n.path, source)?;
        if !peer_newer && !same_version_wrong_size && !same_version_wrong_hash {
            return Ok(false);
        }
        log::warn!(
            "reconcile: {} differs from node {source} (local {size} bytes, {local:?};              peer {} bytes, {:?}); restoring",
            String::from_utf8_lossy(&n.path),
            n.meta.size,
            n.version
        );
        let _g = self.hold(n.id);
        // Equal versions still need a byte compare: Rebuild would keep the
        // local copy. Relayed copies when the peer is not strictly older.
        let how = if peer_newer {
            Copy::Rebuild
        } else {
            Copy::Relayed
        };
        self.copy_from(n.id, source, how)?;
        Ok(true)
    }
}

/// Runs the comparison once the node has caught up (see the module docs).
pub(crate) fn reconcile_loop(weak: Weak<Repl>) {
    let mut warned = false;
    loop {
        let Some(r) = weak.upgrade() else { return };
        if r.stopping() {
            return;
        }
        if r.caught_up() {
            let _g = lock(&r.reconcile_lock);
            if r.rejoined.load(Ordering::Acquire) {
                break;
            }
            for p in r.data_peers_up() {
                let tree = match r.fetch_tree(p) {
                    Ok(Some(t)) => t,
                    Ok(None) => continue,
                    Err(e) => {
                        log::debug!("reconcile: listing the tree of node {p}: {e}");
                        continue;
                    }
                };
                let (positions, nodes) = tree;
                if !r.same_positions(&positions) {
                    continue;
                }
                match r.reconcile_with(p, nodes) {
                    Ok((sent, restored)) => {
                        log::info!(
                            "reconcile: compared with node {p}: {sent} path(s) sent, {restored} \
                             restored"
                        );
                        let mut st = r.state();
                        st.counters.reconcile_sent += sent;
                        st.counters.reconcile_restored += restored;
                        drop(st);
                        r.reconciled.store(true, Ordering::Release);
                        r.cv.notify_all();
                        return;
                    }
                    // A partial pass is not a comparison: try again (it
                    // is idempotent) until the rejoin deadline.
                    Err(e) if !warned => {
                        warned = true;
                        log::warn!("reconcile: comparing with node {p}: {e}; retrying");
                    }
                    Err(e) => log::debug!("reconcile: comparing with node {p}: {e}; retrying"),
                }
            }
        } else if r.rejoined.load(Ordering::Acquire) {
            break;
        }
        drop(r);
        std::thread::sleep(Duration::from_millis(200));
    }
    log::warn!(
        "reconcile: the namespace was not compared with a peer after the unclean stop; changes \
         of its last moments may be missing on peers"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::config::{resolve, Config, Environment, Mode, PartialConfig, Peer};
    use crate::lock::{LockManager, Settings};
    use crate::net::wire::{Attrs, FileMeta, NodeKind};
    use crate::net::Network;
    use crate::repl::store::{Flusher, Store};

    fn cfg(port: u16, state: &std::path::Path) -> Config {
        let p = PartialConfig {
            node_id: Some(1),
            mode: Some(Mode::Daemon),
            cluster_name: Some("test".into()),
            listen: Some(format!("127.0.0.1:{port}").parse().unwrap()),
            peers: Some(vec![Peer {
                id: 1,
                address: format!("127.0.0.1:{port}"),
            }]),
            state_dir: Some(state.to_path_buf()),
            heartbeat_interval: Some("100ms".parse().unwrap()),
            lock_lease_timeout: Some("1s".parse().unwrap()),
            lock_wait: Some("1s".parse().unwrap()),
            ..Default::default()
        };
        let env = Environment {
            is_root: false,
            home: Some("/tmp".into()),
            xdg_state_home: None,
            cwd: "/".into(),
        };
        resolve(p, &env).unwrap().config
    }

    struct Harness {
        repl: Arc<Repl>,
        backing: tempfile::TempDir,
        _state: tempfile::TempDir,
        net: Network,
        locks: LockManager,
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            self.repl.shutdown();
            self.locks.shutdown();
            self.net.shutdown();
        }
    }

    fn start() -> Harness {
        let state = tempfile::tempdir().unwrap();
        let backing = tempfile::tempdir().unwrap();
        // Single node: its only peer is itself, so the network never
        // binds a listen port (#97). The config still needs a valid one.
        let port = 1;
        let cfg = cfg(port, state.path());
        let store = Store::open(state.path()).unwrap();
        let flusher = Flusher::new(Arc::new(store));
        let net = Network::start(&cfg).unwrap();
        let locks = LockManager::start(Settings::from_config(&cfg), net.clone());
        let repl = Repl::start(
            &cfg,
            backing.path(),
            1,
            Arc::clone(&flusher),
            net.clone(),
            locks.clone(),
            None,
        )
        .unwrap();
        Harness {
            repl,
            backing,
            _state: state,
            net,
            locks,
        }
    }

    fn peer_file(path: &[u8], id: FileId, size: u64, version: Option<Version>) -> TreeNode {
        TreeNode {
            path: path.to_vec(),
            id,
            kind: NodeKind::File,
            meta: FileMeta {
                size,
                attrs: Attrs::default(),
            },
            rdev: 0,
            target: Vec::new(),
            version,
            lineage: Vec::new(),
        }
    }

    fn journaled_rename(h: &Harness, id: FileId, from: &[u8], to: &[u8]) -> bool {
        h.repl.state().journal.entries().any(|(_, rec)| {
            matches!(
                &rec.entry,
                Entry::Rename {
                    id: Some(fid),
                    from: f,
                    to: t,
                    ..
                } if *fid == id && f == from && t == to
            )
        })
    }

    fn journaled_create(h: &Harness, path: &[u8]) -> Option<FileId> {
        h.repl
            .state()
            .journal
            .entries()
            .find_map(|(_, rec)| match &rec.entry {
                Entry::Create { id, path: p, .. } if p == path => Some(*id),
                _ => None,
            })
    }

    /// An unrecorded local rename leaves the FileId at a new path here and
    /// at the last journaled path on the peer. Reconcile must move it back
    /// to the peer's name, not publish a new FileId or keep both names
    /// (RC2 option 2, chosen by Claude; issue #2).
    #[test]
    fn reconcile_moves_a_fileid_back_to_the_peers_journaled_name() {
        let h = start();
        let x = FileId([0x71; 16]);
        std::fs::write(h.backing.path().join("g"), b"hello\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"g", x);
            st.index.take_version(
                x,
                Version {
                    seq: 1,
                    node: 1,
                    disk: 1,
                },
                &[],
            );
        }
        let (sent, restored) = h
            .repl
            .reconcile_with(2, vec![peer_file(b"f", x, 6, None)])
            .unwrap();
        assert!(
            h.backing.path().join("f").exists(),
            "file must end at the peer's journaled name"
        );
        assert!(
            !h.backing.path().join("g").exists(),
            "must not keep the unrecorded local name"
        );
        assert_eq!(
            std::fs::read(h.backing.path().join("f")).unwrap(),
            b"hello\n"
        );
        assert_eq!(h.repl.state().index.get(b"f"), Some(x));
        assert_eq!(h.repl.state().index.get(b"g"), None);
        assert!(
            journaled_rename(&h, x, b"g", b"f"),
            "the move back must be journaled as Rename, not a new Create"
        );
        assert!(
            journaled_create(&h, b"g").is_none(),
            "must not publish a new FileId for the local-only path"
        );
        assert_eq!(sent, 0, "nothing published as a new file");
        assert!(restored >= 1);
    }
}
