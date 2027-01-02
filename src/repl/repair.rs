//! Live repair of stale records (issue #2, 0x4 r1, 0x2 r3): an index
//! record with no tombstone whose backing file is missing at every path,
//! while a connected VersionInfo holder has a committed version that is
//! newer than, or the same as, the record's.
//!
//! A background loop, like the placement loop, looks for such records at
//! the start and then at most every [`PASS_EVERY`], waiting on the
//! condition variable in between (no busy rescan). It fetches the file
//! through [`Repl::copy_from`] from a connected holder of the committed
//! version (never this node) when that committed version is newer than
//! the local record's version (seq, then node, then disk), or equal to it:
//! the file is missing at every path here, so there are no local bytes to
//! overwrite (a record whose file exists is not a candidate, so a copy of
//! the same version with different bytes is left alone). Older or unknown
//! versions are left alone and logged once. A record is skipped while its
//! file is locked here, in a session, or being written by replication,
//! and while something is at its path.

use std::collections::HashSet;
use std::io;
use std::sync::atomic::Ordering;
use std::sync::Weak;
use std::time::{Duration, Instant};

use crate::config::NodeId;
use crate::net::wire::{FileId, Version};

use super::core::{lock, Repl};
use super::fresh::Copy;

/// Longest wait between passes, and the wait for a wakeup.
const PASS_EVERY: Duration = Duration::from_millis(500);

/// What one pass did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct RepairPass {
    /// Files fetched from a holder.
    pub fetched: usize,
    /// Records left alone: the committed version is older or unknown, or
    /// the local version is unknown.
    pub left: usize,
    /// Records skipped for now: locked, in a session, written by
    /// replication, something at the path, or no connected holder.
    pub skipped: usize,
}

fn fmt(v: Version) -> String {
    format!("seq {} node {} disk {}", v.seq, v.node, v.disk)
}

fn show(p: &[u8]) -> String {
    String::from_utf8_lossy(p).into_owned()
}

/// A version that says something: recorded and not seq 0.
fn known(v: Option<Version>) -> Option<Version> {
    v.filter(|v| v.seq > 0)
}

impl Repl {
    /// One pass over the index records whose backing file is missing.
    /// `logged`: what was logged already, so a record that stays left
    /// alone or skipped is logged once.
    pub(crate) fn repair_missing(
        &self,
        logged: &mut HashSet<(FileId, &'static str)>,
    ) -> RepairPass {
        let candidates: Vec<(FileId, Vec<u8>)> = {
            let st = self.state();
            st.index
                .files()
                .filter(|(_, r)| r.removed_at.is_none())
                .filter(|(_, r)| r.paths.iter().all(|p| !self.backing.exists(p)))
                .filter_map(|(id, r)| r.paths.first().map(|p| (*id, p.clone())))
                .collect()
        };
        let mut pass = RepairPass::default();
        for (id, path) in candidates {
            if self.stopping() {
                break;
            }
            match self.repair_one(id, &path, logged) {
                Done::Fetched => pass.fetched += 1,
                Done::Left => pass.left += 1,
                Done::Skipped => pass.skipped += 1,
                Done::Gone => {}
            }
        }
        // Forget log marks of records that are no longer candidates.
        logged.retain(|(id, _)| {
            let st = self.state();
            st.index
                .path_of(id)
                .is_some_and(|p| !self.backing.exists(p))
        });
        pass
    }

    fn repair_one(
        &self,
        id: FileId,
        path: &[u8],
        logged: &mut HashSet<(FileId, &'static str)>,
    ) -> Done {
        // Being written by replication: skip.
        let Some(_held) = self.try_hold_both(id, None) else {
            self.log_once(
                logged,
                id,
                "replication is writing it",
                format!(
                    "replication: not repairing {id} at {}: replication is writing it",
                    show(path)
                ),
            );
            return Done::Skipped;
        };
        let local = {
            let st = self.state();
            let Some(rec) = st.index.rec(&id) else {
                return Done::Gone;
            };
            if rec.removed_at.is_some() || rec.paths.first().map(Vec::as_slice) != Some(path) {
                return Done::Gone;
            }
            if st.locked_here.contains_key(&id) || st.sessions.contains_key(&id) {
                drop(st);
                self.log_once(
                    logged,
                    id,
                    "locked or in a session here",
                    format!(
                        "replication: not repairing {id} at {}: locked or in a session here",
                        show(path)
                    ),
                );
                return Done::Skipped;
            }
            if st.inflight.is_some() {
                return Done::Skipped;
            }
            rec.version
        };
        // Busy path: the file came back, or something else is there.
        if self.backing.exists(path) {
            return Done::Gone;
        }
        let indexed = self.state().index.get(path);
        if indexed != Some(id) {
            self.log_once(
                logged,
                id,
                "another file is indexed at the path",
                format!(
                    "replication: not repairing {id}: {} is another file here",
                    show(path)
                ),
            );
            return Done::Skipped;
        }
        let table = self.locks.versions();
        let info = lock(&table).get(&id).cloned();
        let committed = known(info.as_ref().and_then(|i| i.committed));
        let local = known(local);
        let (Some(committed), Some(local_v)) = (committed, local) else {
            let why = if committed.is_none() {
                "the committed version is unknown"
            } else {
                "the local record's version is unknown"
            };
            self.log_once(
                logged,
                id,
                why,
                format!(
                    "replication: not repairing {id} at {}: its file is missing and {why}",
                    show(path)
                ),
            );
            return Done::Left;
        };
        if committed < local_v {
            self.log_once(
                logged,
                id,
                "the committed version is older",
                format!(
                    "replication: not repairing {id} at {}: its file is missing, but the committed \
                     version ({}) is older than the local record's ({})",
                    show(path),
                    fmt(committed),
                    fmt(local_v)
                ),
            );
            return Done::Left;
        }
        let up: Vec<NodeId> = self
            .peers
            .iter()
            .copied()
            .filter(|&p| self.net.session_of(p) != 0)
            .collect();
        let sources: Vec<NodeId> = info
            .as_ref()
            .map(|i| i.committed_holders.clone())
            .unwrap_or_default()
            .into_iter()
            .filter(|h| *h != self.me && up.contains(h))
            .collect();
        if sources.is_empty() {
            self.log_once(
                logged,
                id,
                "no connected holder",
                format!(
                    "replication: not repairing {id} at {} yet: no connected holder of committed \
                     version ({})",
                    show(path),
                    fmt(committed)
                ),
            );
            return Done::Skipped;
        }
        // Busy path again, just before writing: something may have
        // appeared at the path meanwhile, and `copy_from` would write
        // into it.
        if self.backing.exists(path) || self.state().index.get(path) != Some(id) {
            return Done::Gone;
        }
        let mut last: Option<io::Error> = None;
        for source in sources {
            match self.copy_from(id, source, Copy::Missing) {
                Ok(v) if v.is_some_and(|v| v >= local_v) && self.backing.exists(path) => {
                    let how = if committed > local_v {
                        "newer than"
                    } else {
                        "the same as"
                    };
                    log::info!(
                        "replication: repaired {id} at {} from node {source}: committed version \
                         ({}) is {how} the local record's ({}) and its file was missing; now {}",
                        show(path),
                        fmt(committed),
                        fmt(local_v),
                        v.map(fmt).unwrap_or_default()
                    );
                    return Done::Fetched;
                }
                Ok(v) => log::debug!(
                    "replication: node {source} has {:?} of {id}, older than the local \
                     record's ({})",
                    v,
                    fmt(local_v)
                ),
                Err(e) if super::fresh::is_removed(&e) => {
                    // The holder removed the file at a newer version;
                    // `copy_from` applied the removal here.
                    log::info!(
                        "replication: not repairing {id} at {}: node {source} removed it at a                          newer version",
                        show(path)
                    );
                    return Done::Left;
                }
                Err(e) => last = Some(e),
            }
        }
        if let Some(e) = last {
            log::debug!("replication: repairing {id} at {}: {e}", show(path));
        }
        Done::Skipped
    }

    fn log_once(
        &self,
        logged: &mut HashSet<(FileId, &'static str)>,
        id: FileId,
        why: &'static str,
        msg: String,
    ) {
        if logged.insert((id, why)) {
            log::info!("{msg}");
        }
    }
}

enum Done {
    Fetched,
    Left,
    Skipped,
    /// No longer a candidate (record gone, tombstone, moved, file back).
    Gone,
}

/// Runs [`Repl::repair_missing`] while the node is caught up: at the
/// start, and then at most every [`PASS_EVERY`]. Waits on the condition
/// variable (with a timeout, so shutdown is seen), no busy rescan.
pub(crate) fn repair_loop(weak: Weak<Repl>) {
    let mut logged = std::collections::HashSet::new();
    let mut last: Option<Instant> = None;
    loop {
        let Some(r) = weak.upgrade() else { return };
        if r.stopping() {
            return;
        }
        if let Some(t) = last {
            let since = t.elapsed();
            if since < PASS_EVERY {
                let st = r.state();
                if r.stopping() {
                    return;
                }
                // wait_timeout, not wait: shutdown notifies without
                // holding `st`.
                drop(r.cv.wait_timeout(st, PASS_EVERY - since));
                continue;
            }
        }
        if r.rebuilding.load(Ordering::SeqCst) || !r.caught_up() {
            // Not caught up yet: look later. Waiting on the condition
            // variable so shutdown is seen.
            let st = r.state();
            if r.stopping() {
                return;
            }
            drop(r.cv.wait_timeout(st, PASS_EVERY));
            continue;
        }
        last = Some(Instant::now());
        r.repair_missing(&mut logged);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use crate::config::{resolve, Config, Environment, Mode, PartialConfig, Peer};
    use crate::lock::{LockManager, Settings};
    use crate::net::wire::{FileId, Version, VersionInfo};
    use crate::net::Network;
    use crate::repl::core::{lock, Repl};
    use crate::repl::store::{Flusher, Store};

    use super::RepairPass;

    struct Node {
        repl: Arc<Repl>,
        backing: tempfile::TempDir,
        _state: tempfile::TempDir,
        net: Network,
        locks: LockManager,
    }
    impl Drop for Node {
        fn drop(&mut self) {
            self.repl.shutdown();
            self.locks.shutdown();
            self.net.shutdown();
        }
    }
    /// A listener kept bound until its node listens on it (#97).
    fn listener() -> std::net::TcpListener {
        crate::net::membership::test_listener()
    }
    fn cfg(me: u16, ports: &[u16], state: &std::path::Path) -> Config {
        let p = PartialConfig {
            node_id: Some(me),
            mode: Some(Mode::Daemon),
            cluster_name: Some("test".into()),
            listen: Some(
                format!("127.0.0.1:{}", ports[me as usize - 1])
                    .parse()
                    .unwrap(),
            ),
            peers: Some(
                (1..=ports.len() as u16)
                    .map(|id| Peer {
                        id,
                        address: format!("127.0.0.1:{}", ports[id as usize - 1]),
                    })
                    .collect(),
            ),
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
    fn start(me: u16, ports: &[u16], listener: std::net::TcpListener) -> Node {
        let state = tempfile::tempdir().unwrap();
        let backing = tempfile::tempdir().unwrap();
        let cfg = cfg(me, ports, state.path());
        let store = Store::open(state.path()).unwrap();
        let flusher = Flusher::new(Arc::new(store));
        let net = crate::net::membership::start_on(&cfg, listener);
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
        Node {
            repl,
            backing,
            _state: state,
            net,
            locks,
        }
    }

    fn v(seq: u64, node: u16) -> Version {
        Version {
            seq,
            node,
            disk: node as u64,
        }
    }

    /// Two connected nodes: node 1 is n3 of 0x4 r1.
    fn two() -> (Node, Node) {
        let (la, lb) = (listener(), listener());
        let ports = [
            crate::net::membership::test_port(&la),
            crate::net::membership::test_port(&lb),
        ];
        let a = start(1, &ports, la);
        let b = start(2, &ports, lb);
        let t = Instant::now();
        while a.repl.net.session_of(2) == 0 || b.repl.net.session_of(1) == 0 {
            assert!(t.elapsed() < Duration::from_secs(20), "not connected");
            std::thread::sleep(Duration::from_millis(20));
        }
        (a, b)
    }

    /// Node 1: FileId recorded at c/f1, `local` version, no file at c/f1.
    /// Node 2: the file at c/f1 with `holder` version.
    fn shape(a: &Node, b: &Node, id: FileId, local: Version, holder: Version) {
        std::fs::create_dir(a.backing.path().join("c")).unwrap();
        {
            let mut st = a.repl.state();
            st.index.insert(b"c/f1", id);
            st.index.take_version(id, local, &[]);
        }
        std::fs::create_dir(b.backing.path().join("c")).unwrap();
        std::fs::write(b.backing.path().join("c/f1"), b"holder bytes\n").unwrap();
        {
            let mut st = b.repl.state();
            st.index.insert(b"c/f1", id);
            st.index.take_version(id, holder, &[]);
        }
    }

    /// Sets the committed version in node 1's versions table, held by
    /// nodes 1 and 2.
    fn committed(a: &Node, id: FileId, version: Version) {
        let t = a.repl.locks.versions();
        lock(&t).on_holders(id, version, &[1, 2]);
        let i: VersionInfo = lock(&t).get(&id).cloned().unwrap();
        assert_eq!(i.committed, Some(version));
    }

    fn a_file(a: &Node) -> Option<Vec<u8>> {
        std::fs::read(a.backing.path().join("c/f1")).ok()
    }

    /// Waits for the background repair to leave the holder's bytes at the
    /// path. The file is created before its bytes are written, so waiting
    /// for it to exist is not enough.
    fn wait_for_holder_bytes(a: &Node) {
        let t = Instant::now();
        while a_file(a).as_deref() != Some(&b"holder bytes\n"[..]) {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "the background repair did not fetch the file: {:?}",
                a_file(a)
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// 0x4 r1 shape: local record seq 1 node 3 at the missing c/f1,
    /// committed seq 4 node 2 held by node 2: fetched.
    #[test]
    fn repair_fetches_a_stale_record_when_the_committed_version_is_newer() {
        let (a, b) = two();
        let id = FileId([0x61; 16]);
        shape(&a, &b, id, v(1, 3), v(4, 2));
        committed(&a, id, v(4, 2));
        let pass = a.repl.repair_missing(&mut Default::default());
        assert_eq!(pass.fetched, 1, "{pass:?}");
        assert_eq!(a_file(&a).as_deref(), Some(&b"holder bytes\n"[..]));
        assert_eq!(a.repl.state().index.version(&id), Some(v(4, 2)));
    }

    /// 0x2 r3 shape: local record seq 8 node 1 at the missing f-path,
    /// committed seq 8 node 1 (equal) held by node 2, which has the bytes:
    /// fetched (this node has no bytes to overwrite).
    #[test]
    fn repair_fetches_an_equal_committed_version_when_the_file_is_missing() {
        let (a, b) = two();
        let id = FileId([0x62; 16]);
        shape(&a, &b, id, v(8, 1), v(8, 1));
        committed(&a, id, v(8, 1));
        let pass = a.repl.repair_missing(&mut Default::default());
        assert_eq!(pass.fetched, 1, "{pass:?}");
        assert_eq!(a_file(&a).as_deref(), Some(&b"holder bytes\n"[..]));
        assert_eq!(a.repl.state().index.version(&id), Some(v(8, 1)));
    }

    /// Equal committed version, but no connected holder has the bytes
    /// (node 2 answers that it does not have the file): left, nothing
    /// invented.
    #[test]
    fn repair_leaves_an_equal_version_when_no_holder_has_the_bytes() {
        let (a, b) = two();
        let id = FileId([0x68; 16]);
        shape(&a, &b, id, v(8, 1), v(8, 1));
        std::fs::remove_file(b.backing.path().join("c/f1")).unwrap();
        b.repl.state().index.remove_path(b"c/f1");
        committed(&a, id, v(8, 1));
        let pass = a.repl.repair_missing(&mut Default::default());
        assert_eq!((pass.fetched, pass.skipped), (0, 1), "{pass:?}");
        assert_eq!(a_file(&a), None);
    }

    /// Equal committed version, and this node is the only listed holder:
    /// never fetched from itself.
    #[test]
    fn repair_never_fetches_an_equal_version_from_this_node() {
        let (a, b) = two();
        let id = FileId([0x69; 16]);
        shape(&a, &b, id, v(8, 1), v(8, 1));
        committed(&a, id, v(8, 1));
        crate::repl::core::lock(&a.repl.locks.versions()).drop_holder(id, v(8, 1), 2);
        assert_eq!(
            crate::repl::core::lock(&a.repl.locks.versions())
                .get(&id)
                .unwrap()
                .committed_holders,
            [1]
        );
        let pass = a.repl.repair_missing(&mut Default::default());
        assert_eq!((pass.fetched, pass.skipped), (0, 1), "{pass:?}");
        assert_eq!(a_file(&a), None);
    }

    /// Equal committed version where this node DOES have bytes (same
    /// version, different bytes: RC3): not a candidate, nothing is
    /// overwritten.
    #[test]
    fn repair_leaves_an_equal_version_with_different_bytes_alone() {
        let (a, b) = two();
        let id = FileId([0x6a; 16]);
        shape(&a, &b, id, v(8, 1), v(8, 1));
        committed(&a, id, v(8, 1));
        std::fs::write(a.backing.path().join("c/f1"), b"local bytes\n").unwrap();
        let pass = a.repl.repair_missing(&mut Default::default());
        assert_eq!(pass, RepairPass::default());
        assert_eq!(a_file(&a).as_deref(), Some(&b"local bytes\n"[..]));
        assert_eq!(
            std::fs::read(b.backing.path().join("c/f1")).unwrap(),
            b"holder bytes\n"
        );
    }

    /// Equal committed version, locked here: skipped.
    #[test]
    fn repair_skips_an_equal_version_locked_here() {
        let (a, b) = two();
        let id = FileId([0x6b; 16]);
        shape(&a, &b, id, v(8, 1), v(8, 1));
        committed(&a, id, v(8, 1));
        a.repl.session_opened(id);
        let pass = a.repl.repair_missing(&mut Default::default());
        assert_eq!((pass.fetched, pass.skipped), (0, 1), "{pass:?}");
        assert_eq!(a_file(&a), None);
    }

    /// Older committed version: left alone.
    #[test]
    fn repair_leaves_an_older_committed_version_alone() {
        let (a, b) = two();
        let id = FileId([0x63; 16]);
        shape(&a, &b, id, v(4, 2), v(1, 3));
        committed(&a, id, v(1, 3));
        let pass = a.repl.repair_missing(&mut Default::default());
        assert_eq!((pass.fetched, pass.left), (0, 1), "{pass:?}");
        assert_eq!(a_file(&a), None);
    }

    /// Unknown committed version: left alone.
    #[test]
    fn repair_leaves_an_unknown_committed_version_alone() {
        let (a, b) = two();
        let id = FileId([0x64; 16]);
        shape(&a, &b, id, v(1, 3), v(4, 2));
        let pass = a.repl.repair_missing(&mut Default::default());
        assert_eq!((pass.fetched, pass.left), (0, 1), "{pass:?}");
        assert_eq!(a_file(&a), None);
    }

    /// Locked here: skipped even though the committed version is newer.
    #[test]
    fn repair_skips_a_file_locked_here() {
        let (a, b) = two();
        let id = FileId([0x65; 16]);
        shape(&a, &b, id, v(1, 3), v(4, 2));
        committed(&a, id, v(4, 2));
        a.repl.session_opened(id);
        let pass = a.repl.repair_missing(&mut Default::default());
        assert_eq!((pass.fetched, pass.skipped), (0, 1), "{pass:?}");
        assert_eq!(a_file(&a), None);
    }

    /// Guard: an unindexed file is at the record's path, so the path is
    /// not missing: no candidate, nothing fetched or overwritten.
    #[test]
    fn repair_leaves_a_busy_path_untouched() {
        let (a, b) = two();
        let id = FileId([0x66; 16]);
        shape(&a, &b, id, v(1, 3), v(4, 2));
        committed(&a, id, v(4, 2));
        std::fs::write(a.backing.path().join("c/f1"), b"other\n").unwrap();
        let pass = a.repl.repair_missing(&mut Default::default());
        assert_eq!(pass, RepairPass::default());
        assert_eq!(a_file(&a).as_deref(), Some(&b"other\n"[..]));
    }

    /// The background loop repairs the 0x4 r1 shape without a direct call.
    #[test]
    fn repair_loop_fetches_a_stale_record_in_the_background() {
        let (a, b) = two();
        let id = FileId([0x67; 16]);
        shape(&a, &b, id, v(1, 3), v(4, 2));
        committed(&a, id, v(4, 2));
        wait_for_holder_bytes(&a);
    }

    /// The background loop repairs the 0x2 r3 shape (equal version).
    #[test]
    fn repair_loop_fetches_an_equal_version_in_the_background() {
        let (a, b) = two();
        let id = FileId([0x6c; 16]);
        shape(&a, &b, id, v(8, 1), v(8, 1));
        committed(&a, id, v(8, 1));
        wait_for_holder_bytes(&a);
    }
    /// Issue #131: the deleter removed the file knowing that version 7 was
    /// the newest, without having fetched it. Its deletion lineage then
    /// misses the versions before 7. No node has the old content.
    #[test]
    fn p131_missing_content_of_a_deleted_file_does_not_retry_forever() {
        use crate::net::wire::{Attrs, Entry, NodeKind, PreservedContent, PreservedFile};
        let mut failures = Vec::new();
        for preserve in [false, true] {
            let (a, b) = two();
            a.net.set_protocol_for_test(9);
            b.net.set_protocol_for_test(9);
            let id = FileId([0x71; 16]);
            let vv = |seq| v(seq, 2);
            for n in [&a, &b] {
                std::fs::write(n.backing.path().join("f"), b"version 1").unwrap();
                let mut st = n.repl.state();
                st.index.insert(b"f", id);
                st.index.take_version(id, vv(1), &[]);
            }
            b.repl.begin_remove(id, vv(8), Some(vv(7))).unwrap();
            b.repl.prepare_remove(b"f".to_vec(), false).unwrap();
            std::fs::remove_file(b.backing.path().join("f")).unwrap();
            let remove = b
                .repl
                .state()
                .journal
                .entries()
                .map(|(_, r)| r.entry.clone())
                .find(|e| matches!(e, Entry::Remove { .. }))
                .expect("remove journaled");
            assert!(a.repl.apply_with_deps(2, 2, &[], &remove).is_ok());
            assert!(!a.backing.path().join("f").exists());
            let deletion = a.repl.state().index.deletion(&id).unwrap();
            assert_eq!(deletion.lineage, vec![vv(1), vv(7)]);

            let entry = if preserve {
                Entry::Preserve(Box::new(PreservedFile {
                    id,
                    path: b"f".to_vec(),
                    version: Some(vv(2)),
                    lineage: vec![vv(1)],
                    changed: None,
                    kind: NodeKind::File,
                    attrs: Attrs {
                        mode: 0o644,
                        ..Attrs::default()
                    },
                    rdev: 0,
                    xattrs: Vec::new(),
                    content: PreservedContent::Fetch { node: 2 },
                }))
            } else {
                Entry::Data {
                    id,
                    path: b"f".to_vec(),
                    version: vv(2),
                    size: 9,
                    attrs: Attrs::default(),
                    lineage: vec![vv(1)],
                }
            };
            let r = a.repl.apply(2, 2, &entry);
            if let Err(e) = r {
                let why = match e {
                    crate::repl::net::ApplyError::Retry(e) => format!("retry: {e}"),
                    crate::repl::net::ApplyError::Skip(e) => format!("skip: {e}"),
                };
                failures.push(format!("preserve={preserve}: {why}"));
            }
            assert_eq!(
                std::fs::read_dir(a.backing.path())
                    .unwrap()
                    .filter(|e| {
                        let n = e.as_ref().unwrap().file_name();
                        n != ".syncfs" && n != ".syncfs-conflicts"
                    })
                    .count(),
                0
            );
        }
        assert!(
            failures.is_empty(),
            "issue #131: entries for a deleted file no node has must end: {failures:?}"
        );
    }
    /// Issue #131/#137: inline content is available, but the deleter had
    /// seen an intermediate version through a later one. The missing
    /// ancestry comes from a later queued entry or from a peer.
    #[test]
    fn p137_missing_deletion_history_is_filled_in_before_restoring() {
        use crate::net::wire::{Attrs, Entry, NodeKind, PreservedContent, PreservedFile};
        let mut restored = Vec::new();
        for from_peer in [false, true] {
            let (a, b) = two();
            a.net.set_protocol_for_test(9);
            b.net.set_protocol_for_test(9);
            let id = FileId([0x72; 16]);
            let vv = |seq| v(seq, 2);
            let history = vec![vv(1), vv(2), vv(3), vv(4), vv(5), vv(6)];
            for n in [&a, &b] {
                std::fs::write(n.backing.path().join("f"), b"old").unwrap();
                let mut st = n.repl.state();
                st.index.insert(b"f", id);
                if from_peer && n.repl.me == 2 {
                    st.index.take_version(id, vv(7), &history);
                } else {
                    st.index.take_version(id, vv(1), &[]);
                }
            }
            // The deleter had a stale copy, as in 0x5 r3.
            {
                let mut st = a.repl.state();
                st.index.bury(id, vv(8));
                st.index.record_deletion(
                    id,
                    crate::repl::files::Deletion {
                        version: Some(vv(8)),
                        lineage: vec![vv(1), vv(7)],
                        seen: None,
                    },
                );
            }
            std::fs::remove_file(a.backing.path().join("f")).unwrap();
            if !from_peer {
                // Let the peer also know only the stale deletion history.
                let mut st = b.repl.state();
                st.index.take_version(id, vv(1), &[]);
                st.index.forget_version(id);
                st.index.take_version(id, vv(1), &[]);
                drop(st);
                crate::repl::core::lock(&a.repl.inbox)
                    .entry(2)
                    .or_default()
                    .insert(
                        2,
                        1000,
                        crate::repl::relay::Queued {
                            deps: Vec::new(),
                            via: 2,
                            entry: Entry::Data {
                                id,
                                path: b"f".to_vec(),
                                version: vv(7),
                                size: 3,
                                attrs: Attrs::default(),
                                lineage: history.clone(),
                            },
                        },
                    );
            }
            let entry = Entry::Preserve(Box::new(PreservedFile {
                id,
                path: b"f".to_vec(),
                version: Some(vv(2)),
                lineage: vec![vv(1)],
                changed: None,
                kind: NodeKind::File,
                attrs: Attrs {
                    mode: 0o644,
                    ..Attrs::default()
                },
                rdev: 0,
                xattrs: Vec::new(),
                content: PreservedContent::Inline(b"version 2".to_vec()),
            }));
            assert!(a.repl.apply(2, 2, &entry).is_ok());
            if a.repl.state().index.rec(&id).is_some() {
                restored.push(if from_peer { "peer" } else { "queued" });
            }
        }
        assert!(
            restored.is_empty(),
            "restored content whose history shows the deletion saw it: {restored:?}"
        );
    }

    fn names155(root: &std::path::Path) -> Vec<String> {
        let mut out = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(d) = stack.pop() {
            for e in std::fs::read_dir(&d).unwrap().flatten() {
                let p = e.path();
                let rel = p.strip_prefix(root).unwrap().display().to_string();
                if rel == ".syncfs" {
                    continue;
                }
                if p.is_dir() {
                    stack.push(p);
                } else {
                    out.push(rel);
                }
            }
        }
        out.sort();
        out
    }

    fn kept155(n: &Node, id: FileId, body: &[u8]) -> Vec<u8> {
        let kept = b".syncfs-conflicts/".to_vec();
        std::fs::create_dir_all(n.backing.path().join(".syncfs-conflicts")).unwrap();
        let mut name = kept;
        name.extend_from_slice(
            &id.0
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
                .into_bytes(),
        );
        std::fs::write(
            n.backing
                .path()
                .join(String::from_utf8_lossy(&name).as_ref()),
            body,
        )
        .unwrap();
        let mut st = n.repl.state();
        st.index.insert(&name, id);
        st.index.take_version(id, v(18, 3), &[]);
        st.index.mark_kept_after(
            id,
            crate::repl::files::Deletion {
                version: Some(v(18, 3)),
                lineage: vec![],
                seen: None,
            },
        );
        name
    }

    /// Issue #155 (partition,kill 0x4 shape). Node 1 has the file live at
    /// b/f0. Node 2 has the same file, same bytes, only as its kept copy.
    /// Node 2 renames the kept copy to b/f0 and clears the kept marker.
    #[test]
    fn p155_kept_copy_moves_to_the_live_path_a_peer_has_with_the_same_bytes() {
        let (a, b) = two();
        a.net.set_protocol_for_test(9);
        b.net.set_protocol_for_test(9);
        let id = FileId([0x6b; 16]);
        std::fs::create_dir(a.backing.path().join("b")).unwrap();
        std::fs::write(a.backing.path().join("b/f0"), b"same content").unwrap();
        {
            let mut st = a.repl.state();
            st.index.insert(b"b/f0", id);
            st.index.take_version(id, v(18, 3), &[]);
        }
        kept155(&b, id, b"same content");
        std::fs::create_dir(b.backing.path().join("b")).unwrap();
        let mut logged = std::collections::HashSet::new();
        b.repl.place_winners(&mut logged);
        let names = names155(b.backing.path());
        eprintln!("p155 node 2 names {names:?}");
        assert!(
            b.backing.path().join("b/f0").exists(),
            "issue #155: kept copy not moved to the live path: {names:?}"
        );
        assert_eq!(
            std::fs::read(b.backing.path().join("b/f0")).unwrap(),
            b"same content"
        );
        assert_eq!(b.repl.state().index.get(b"b/f0"), Some(id));
        assert!(
            b.repl.state().index.kept_after(&id).is_none(),
            "issue #155: kept marker not cleared"
        );
        // Running again changes nothing: no ping-pong.
        b.repl.place_winners(&mut logged);
        a.repl.place_winners(&mut logged);
        assert!(b.backing.path().join("b/f0").exists());
        assert!(a.backing.path().join("b/f0").exists());
    }

    /// Issue #155: if another file occupies the live path here, the kept
    /// copy stays.
    #[test]
    fn p155_kept_copy_stays_when_the_live_path_is_taken_here() {
        let (a, b) = two();
        a.net.set_protocol_for_test(9);
        b.net.set_protocol_for_test(9);
        let id = FileId([0x6b; 16]);
        let other = FileId([0x6c; 16]);
        std::fs::create_dir(a.backing.path().join("b")).unwrap();
        std::fs::write(a.backing.path().join("b/f0"), b"same content").unwrap();
        {
            let mut st = a.repl.state();
            st.index.insert(b"b/f0", id);
            st.index.take_version(id, v(18, 3), &[]);
        }
        let kept = kept155(&b, id, b"same content");
        std::fs::create_dir(b.backing.path().join("b")).unwrap();
        std::fs::write(b.backing.path().join("b/f0"), b"other file").unwrap();
        b.repl.state().index.insert(b"b/f0", other);
        b.repl.place_winners(&mut std::collections::HashSet::new());
        assert!(
            b.backing
                .path()
                .join(String::from_utf8_lossy(&kept).as_ref())
                .exists(),
            "issue #155: kept copy moved onto an occupied path"
        );
        assert_eq!(
            std::fs::read(b.backing.path().join("b/f0")).unwrap(),
            b"other file"
        );
    }

    /// Issue #155: a peer's live copy with different bytes does not move
    /// the kept copy.
    #[test]
    fn p155_kept_copy_stays_when_the_peers_live_file_differs() {
        let (a, b) = two();
        a.net.set_protocol_for_test(9);
        b.net.set_protocol_for_test(9);
        let id = FileId([0x6b; 16]);
        std::fs::create_dir(a.backing.path().join("b")).unwrap();
        std::fs::write(a.backing.path().join("b/f0"), b"different content").unwrap();
        {
            let mut st = a.repl.state();
            st.index.insert(b"b/f0", id);
            st.index.take_version(id, v(18, 3), &[]);
        }
        let kept = kept155(&b, id, b"same content");
        b.repl.place_winners(&mut std::collections::HashSet::new());
        assert!(
            b.backing
                .path()
                .join(String::from_utf8_lossy(&kept).as_ref())
                .exists(),
            "issue #155: kept copy moved although the peer's file differs"
        );
        assert!(!b.backing.path().join("b/f0").exists());
    }
}
