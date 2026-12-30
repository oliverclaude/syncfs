//! Wiring locks into the write path.
//!
//! * Opening a file for writing takes the write lock on its path and keeps
//!   it until the handle is released.
//! * Data and attribute changes on a file opened for writing check that its
//!   lock is still valid (re-acquiring it if the lease lapsed); otherwise
//!   they take the lock for just that operation.
//! * Namespace changes (create, link, unlink, rmdir, rename) lock the
//!   affected paths for the duration of the operation. Because a key covers
//!   everything below it, renaming or removing a directory waits for every
//!   lock under it.
//! * After a local rename, write locks on paths that moved are re-taken
//!   under the new path.
//!
//! * Locks on regular files take part in versioning: a new lock session
//!   first brings the local copy up to the newest version
//!   ([`Repl::ensure_fresh`], which may wait up to `freshness_timeout`),
//!   and its first change enters the file into the durable window and
//!   marks the session's version written.
//! * Every change that went through is then recorded for replication
//!   ([`Repl::record`]) while the lock is still held: lock, quorum, local
//!   write, mark dirty. When the session's last reference goes, its
//!   changes become a journal entry ([`Repl::end_session`]).
//!
//! No quorum: `EROFS`. Locked by another node for longer than `lock_wait`:
//! `EBUSY`.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::io;
use std::sync::{Arc, Mutex};

use fuser::Errno;

use crate::fs::{Mutation, NodeRef, OpGuard, WriteHooks};
use crate::repl::core::Repl;
use crate::repl::fresh::{Fresh, NotFresh};

use super::key::Key;
use super::manager::{FileCtx, LockManager};

pub struct ClusterHooks {
    locks: LockManager,
    repl: Arc<Repl>,
    /// Write locks per inode: one key per open writable handle.
    by_ino: Mutex<HashMap<u64, Vec<Key>>>,
}

/// The node's key, or None if it was deleted (an unlinked file is no
/// longer shared, so it needs no lock).
fn key_of(node: NodeRef<'_>) -> Result<Option<Key>, Errno> {
    match node.path() {
        Ok(p) => Ok(Some(Key::from_path(&p))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        // The kernel cannot name paths longer than PATH_MAX (with the
        // backing directory prefix). Lock the root instead: it covers the
        // file, at the cost of excluding every other node meanwhile.
        Err(e) if e.raw_os_error() == Some(libc::ENAMETOOLONG) => {
            log::debug!(
                "locks: inode {} has a path too long to name; locking /",
                node.ino()
            );
            Ok(Some(Key::new(b"")))
        }
        Err(e) => {
            log::warn!("locks: cannot resolve inode {}: {e}", node.ino());
            Err(Errno::EIO)
        }
    }
}

fn child(parent: NodeRef<'_>, name: &OsStr) -> Result<Option<Key>, Errno> {
    Ok(key_of(parent)?.map(|p| p.child(name)))
}

/// `(st_dev, st_ino)` of `name` in `parent`, or `None` if it is not there.
fn file_identity(parent: NodeRef<'_>, name: &OsStr) -> Option<(u64, u64)> {
    parent
        .stat_child(name)
        .ok()
        .map(|st| (st.st_dev, st.st_ino))
}

impl ClusterHooks {
    pub fn new(locks: LockManager, repl: Arc<Repl>) -> ClusterHooks {
        ClusterHooks {
            locks,
            repl,
            by_ino: Mutex::new(HashMap::new()),
        }
    }

    fn by_ino(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Vec<Key>>> {
        self.by_ino.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Locks `keys` until the returned guard drops.
    fn op_lock(&self, keys: Vec<Option<Key>>) -> Result<OpGuard, Errno> {
        self.op_lock_with(keys, false, false)
    }

    /// `fail_on_held`: EBUSY at once if another node holds a conflicting
    /// lock, instead of waiting up to `lock_wait`.
    ///
    /// `refuse_gap`: EBUSY if a key's handoff went ahead without the
    /// previous holders' entries. Creates, links and renames pass it: a
    /// peer's missing create or rename at the path would later replace or
    /// move the new name's file with no conflict copy (issue #42). Every
    /// acquisition checks again, so this lasts until the entries arrive.
    fn op_lock_with(
        &self,
        keys: Vec<Option<Key>>,
        fail_on_held: bool,
        refuse_gap: bool,
    ) -> Result<OpGuard, Errno> {
        // A fixed order, so two renames in opposite directions don't wait
        // for each other.
        let mut keys: Vec<Key> = keys.into_iter().flatten().collect();
        keys.sort();
        keys.dedup();
        let mut taken: Vec<Key> = Vec::new();
        for key in keys {
            let res = self.locks.acquire_file(&key, None, fail_on_held);
            let gap = match res {
                Ok(a) if refuse_gap && !a.handoff_gap.is_empty() => {
                    if self.repl.gap_allows(&a.handoff_gap) {
                        self.locks.count_gap_continued();
                        log::warn!(
                            "lock handoff: {key}: going ahead without the entries {:?} \
                             (origin, journal head) after handoff_gap_timeout; late \
                             changes of those nodes become conflict copies",
                            a.handoff_gap
                        );
                        false
                    } else {
                        true
                    }
                }
                Ok(_) => false,
                Err(e) => {
                    for k in &taken {
                        release(&self.locks, &self.repl, k);
                    }
                    log::debug!("locks: {key}: {e}");
                    return Err(e.errno());
                }
            };
            taken.push(key);
            if gap {
                log::warn!(
                    "lock handoff: refusing a create or rename under {} (EBUSY): it went ahead \
                     without the previous holders' entries",
                    taken.last().unwrap()
                );
                self.locks.count_gap_refused();
                for k in &taken {
                    release(&self.locks, &self.repl, k);
                }
                return Err(Errno::EBUSY);
            }
        }
        Ok(self.guard(taken))
    }

    fn guard(&self, taken: Vec<Key>) -> OpGuard {
        if taken.is_empty() {
            return OpGuard::none();
        }
        let (locks, repl) = (self.locks.clone(), Arc::clone(&self.repl));
        OpGuard::new(move || {
            for k in &taken {
                release(&locks, &repl, k);
            }
        })
    }

    /// The replication id of `node` if it is a regular file.
    fn file_of(&self, node: NodeRef<'_>) -> Option<crate::net::wire::FileId> {
        let st = node.stat().ok()?;
        if rustix::fs::FileType::from_raw_mode(st.st_mode) != rustix::fs::FileType::RegularFile {
            return None;
        }
        let path = node.path().ok()?;
        Some(self.repl.id_for(&crate::repl::core::path_bytes(&path)))
    }

    /// Takes the write lock on `node` and records it for the handle.
    /// `created`: the create's own open, which may join its reserved hold
    /// even if the lease lapsed (issue #69); a normal write open may not.
    fn open_for_writing(&self, node: NodeRef<'_>, created: bool) -> Result<(), Errno> {
        let Some(key) = key_of(node)? else {
            // The inode has no name any more: removed (by a peer's entry,
            // after the kernel looked it up). Opening it would write to a
            // file nobody else sees.
            return Err(Errno::ENOENT);
        };
        self.acquire_content(&key, node, created)?;
        self.by_ino().entry(node.ino()).or_default().push(key);
        Ok(())
    }

    /// Takes a reference to the lock on `key` for `node`'s content; a new
    /// session first makes the local copy fresh.
    /// `created`: this is the create's own open (`open_created`), the only
    /// one that may join a reserved hold whose lease lapsed (issue #69).
    fn acquire_content(&self, key: &Key, node: NodeRef<'_>, created: bool) -> Result<(), Errno> {
        let file = self.file_of(node);
        let ctx = file.map(|f| FileCtx {
            file: f,
            local: self.repl.local_version(&f),
        });
        let acquired = if created {
            self.locks.acquire_created(key, ctx)
        } else {
            self.locks.acquire_file(key, ctx, false)
        }
        .map_err(|e| {
            log::debug!("locks: {key}: {e}");
            e.errno()
        })?;
        let (true, Some(f)) = (acquired.new_session, file) else {
            return Ok(());
        };
        // The kernel looked the inode up before the lock was held: the
        // previous holder's changes, applied by the handoff, may have
        // removed it or put another file at the path. ESTALE makes the
        // kernel look the path up again and retry once.
        // Also when the file itself was moved away from the path.
        let moved = !matches!(key_of(node), Ok(Some(k)) if &k == key);
        if moved || self.file_of(node) != file {
            log::debug!("locks: {key}: another file is there after the handoff (ESTALE)");
            self.repl.session_opened(f);
            release(&self.locks, &self.repl, key);
            self.locks.ready(key);
            return Err(Errno::ESTALE);
        }
        self.repl.session_opened(f);
        match self.repl.ensure_fresh(f, &acquired.known) {
            Ok(Fresh::Current) => {}
            Ok(Fresh::Fallback { origin }) => super::audit::fallback(self.repl.me, key, &[origin]),
            Err(e) => {
                release(&self.locks, &self.repl, key);
                self.locks.ready(key);
                return Err(match e {
                    NotFresh::Stale => Errno::EBUSY,
                    NotFresh::Removed => Errno::ENOENT,
                });
            }
        }
        self.repl.wait_invalidated();
        // Re-check the lease after waiting for freshness/invalidation (#139).
        // Skip for `created` (#69): `open_created` may join a lapsed reserved
        // hold so the FUSE create finishes cleanly; any write still fails in
        // `ensure()`.
        if !created {
            if let Err(e) = self.locks.check_valid(key) {
                log::debug!("locks: {key}: lease lapsed during session setup: {e}");
                if self.locks.is_held(key) {
                    release(&self.locks, &self.repl, key);
                }
                self.locks.ready(key);
                return Err(e.errno());
            }
        }
        self.locks.ready(key);
        Ok(())
    }

    /// The lock on `key` covers a change to its file: the session's
    /// version is written.
    fn begin(&self, key: &Key) -> Result<(), Errno> {
        if let Some((file, version)) = self.locks.session(key) {
            self.repl.begin_change(file, version).map_err(|e| {
                log::error!("replication: cannot record {file} as changing: {e}");
                Errno::EIO
            })?;
            self.locks.mark_written(key);
        }
        Ok(())
    }

    fn content_change(&self, node: NodeRef<'_>) -> Result<OpGuard, Errno> {
        let held = self.by_ino().get(&node.ino()).cloned();
        match held {
            Some(keys) if !keys.is_empty() => {
                for key in &keys {
                    self.locks.ensure(key).map_err(|e| {
                        log::debug!("locks: {key}: {e}");
                        e.errno()
                    })?;
                }
                self.begin(&keys[0])?;
                Ok(OpGuard::none())
            }
            _ => {
                let Some(key) = key_of(node)? else {
                    return Ok(OpGuard::none());
                };
                self.acquire_content(&key, node, false)?;
                let guard = self.guard(vec![key.clone()]);
                self.begin(&key)?;
                Ok(guard)
            }
        }
    }

    /// Removing the last link of a regular file is a versioned change (it
    /// leaves a tombstone): its lock is a session like a write's.
    fn remove_session(&self, parent: NodeRef<'_>, name: &OsStr) -> Result<Option<OpGuard>, Errno> {
        let Some(key) = child(parent, name)? else {
            return Ok(None);
        };
        let Ok(st) = parent.stat_child(name) else {
            return Ok(None);
        };
        if rustix::fs::FileType::from_raw_mode(st.st_mode) != rustix::fs::FileType::RegularFile
            || st.st_nlink != 1
        {
            return Ok(None);
        }
        let Ok(dir) = parent.path() else {
            return Ok(None);
        };
        let file = self
            .repl
            .id_for(&crate::repl::core::path_bytes(&dir.join(name)));
        let ctx = FileCtx {
            file,
            local: self.repl.local_version(&file),
        };
        let acquired = self
            .locks
            .acquire_file(&key, Some(ctx), false)
            .map_err(|e| {
                log::debug!("locks: {key}: {e}");
                e.errno()
            })?;
        if !acquired.new_session {
            // Another reference's session (fresh already) does the remove.
            let bound = self.locks.session(&key).map(|(f, _)| f);
            let guard = self.removal_guard(key.clone(), bound);
            self.begin(&key)?;
            return Ok(Some(guard));
        }
        self.repl.session_opened(file);
        // The kernel looked the name up before the lock was held: the
        // handoff may have put another file there (see acquire_content).
        let now = self
            .repl
            .id_for(&crate::repl::core::path_bytes(&dir.join(name)));
        if now != file {
            log::debug!("locks: {key}: another file is there after the handoff (ESTALE)");
            release(&self.locks, &self.repl, &key);
            self.locks.ready(&key);
            return Err(Errno::ESTALE);
        }
        // The tombstone descends from the newest version the lock knows
        // of, without fetching its content.
        let local = self.repl.local_version(&file);
        let superseded = crate::repl::version::target(&acquired.known)
            .newest
            .filter(|n| local.is_none_or(|l| *n > l));
        let Some((_, version)) = self.locks.session(&key) else {
            self.locks.ready(&key);
            return Ok(Some(self.guard(vec![key.clone()])));
        };
        let begun = self.repl.begin_remove(file, version, superseded);
        self.locks.ready(&key);
        if let Err(e) = begun {
            log::error!("replication: cannot record {file} as changing: {e}");
            release(&self.locks, &self.repl, &key);
            return Err(Errno::EIO);
        }
        let (locks, repl) = (self.locks.clone(), Arc::clone(&self.repl));
        Ok(Some(OpGuard::new(move || {
            // Recorded (the remove ended the session): the version exists.
            if !repl.in_session(&file) {
                locks.mark_written(&key);
            }
            unbind_if_removed(&locks, &repl, &key, Some(file));
            release(&locks, &repl, &key);
        })))
    }

    /// Releases `key` after a remove joined the session on `file`.
    fn removal_guard(&self, key: Key, file: Option<crate::net::wire::FileId>) -> OpGuard {
        let (locks, repl) = (self.locks.clone(), Arc::clone(&self.repl));
        OpGuard::new(move || {
            unbind_if_removed(&locks, &repl, &key, file);
            release(&locks, &repl, &key);
        })
    }

    fn rekey_if_rename(&self, op: &Mutation<'_>) {
        if let Mutation::Rename {
            parent,
            name,
            new_parent,
            new_name,
            ..
        } = *op
        {
            // The parents still exist: we hold locks under them.
            if let (Ok(Some(from)), Ok(Some(to))) =
                (child(parent, name), child(new_parent, new_name))
            {
                // A file renamed over one open under the target's lock
                // dropped its record: unbind the lock from it first, so the
                // next file there (or the moved file's session, below)
                // starts its own session (#29). Namespace ops call this from
                // confirm() after the syscall succeeds, not from prepare(),
                // so a failed rename does not unbind a dest that is still there.
                let displaced = self.locks.session(&to).map(|(f, _)| f);
                unbind_if_removed(&self.locks, &self.repl, &to, displaced);
                self.rekey(&from, &to);
            }
        }
    }

    /// Moves write locks under `from` to the same place under `to`.
    fn rekey(&self, from: &Key, to: &Key) {
        let mut by_ino = self.by_ino();
        for keys in by_ino.values_mut() {
            for key in keys.iter_mut() {
                let Some(new) = key.rebase(from, to) else {
                    continue;
                };
                match self.locks.acquire(&new) {
                    Ok(()) => {
                        // The session continues under the new key.
                        self.locks.move_session(key, &new);
                        release(&self.locks, &self.repl, key);
                        *key = new;
                    }
                    Err(e) => log::warn!(
                        "locks: {key} was renamed to {new} but locking the new path failed ({e}); \
                         writes will fail until it is reopened"
                    ),
                }
            }
        }
    }
}

/// The protocol from which xattr changes are taken (issue #54).
const XATTR_SINCE: u16 = 8;

impl WriteHooks for ClusterHooks {
    fn before(&self, op: &Mutation<'_>) -> Result<OpGuard, Errno> {
        if self.repl.is_rebuilding() {
            return Err(Errno::EROFS);
        }
        self.repl.rejoin_gate().map_err(|_| Errno::EBUSY)?;
        if matches!(op, Mutation::Xattr { .. }) && self.repl.net.protocol_target() < XATTR_SINCE {
            // Issue #54: an xattr change carries a version, which protocol
            // 7 has no room for; refused until the whole cluster is on 8.
            log::debug!("locks: xattr change refused: the cluster is not on protocol 8 yet");
            return Err(Errno::EOPNOTSUPP);
        }
        match *op {
            Mutation::Write { node, .. }
            | Mutation::Allocate { node, .. }
            | Mutation::SetAttr { node, .. }
            | Mutation::Xattr { node, .. } => self.content_change(node),
            Mutation::Remove {
                parent,
                name,
                is_dir: false,
            } => match self.remove_session(parent, name)? {
                Some(guard) => Ok(guard),
                None => self.op_lock(vec![child(parent, name)?]),
            },
            Mutation::Remove { parent, name, .. } => self.op_lock(vec![child(parent, name)?]),
            Mutation::Create { parent, name, .. } => {
                self.op_lock_with(vec![child(parent, name)?], false, true)
            }
            Mutation::Link {
                new_parent,
                new_name,
                ..
            } => self.op_lock_with(vec![child(new_parent, new_name)?], false, true),
            Mutation::Rename {
                parent,
                name,
                new_parent,
                new_name,
                flags,
            } => {
                // The kernel already looked the names up. If the handoff
                // puts a different file there, renameat would move that
                // file while the kernel moves its cached dentry for the
                // old one. ESTALE makes it look the names up again.
                let source = file_identity(parent, name);
                let exchange = (flags & libc::RENAME_EXCHANGE) != 0;
                let target = exchange.then(|| file_identity(new_parent, new_name));
                let guard = self.op_lock_with(
                    vec![child(parent, name)?, child(new_parent, new_name)?],
                    true,
                    true,
                )?;
                let changed = file_identity(parent, name) != source
                    || target.is_some_and(|id| file_identity(new_parent, new_name) != id);
                if changed {
                    drop(guard);
                    log::debug!("locks: rename source changed during the lock wait (ESTALE)");
                    return Err(Errno::ESTALE);
                }
                Ok(guard)
            }
        }
    }

    fn failed(&self, op: &Mutation<'_>) {
        // A data change may have been partly applied: record it anyway.
        if matches!(
            op,
            Mutation::Write { .. } | Mutation::Allocate { .. } | Mutation::SetAttr { .. }
        ) {
            self.repl.record(op);
        }
    }

    fn after(&self, op: &Mutation<'_>) {
        self.repl.record(op);
        self.rekey_if_rename(op);
    }

    fn prepare(&self, op: &Mutation<'_>) -> Result<OpGuard, Errno> {
        if matches!(
            op,
            Mutation::Create { .. } | Mutation::Rename { .. } | Mutation::Remove { .. }
        ) {
            return self
                .repl
                .prepare(op)
                .map(crate::repl::prepare::NamespaceTurn::into_op_guard)
                .map_err(|e| {
                    log::error!("replication: cannot journal {op:?} before the change: {e}");
                    Errno::EIO
                });
        }
        Ok(OpGuard::none())
    }

    fn before_create_syscall(&self, op: &Mutation<'_>) -> Result<(), Errno> {
        self.repl.note_create_occupied(op).map_err(|e| {
            log::error!("replication: cannot record whether the create path is taken: {e}");
            Errno::EIO
        })
    }

    fn confirm(&self, op: &Mutation<'_>) -> Result<(), Errno> {
        if matches!(
            op,
            Mutation::Create { .. } | Mutation::Rename { .. } | Mutation::Remove { .. }
        ) {
            self.repl.confirm(op).map_err(|e| {
                log::warn!("replication: cannot confirm {op:?}: {e}");
                Errno::EIO
            })?;
        }
        self.rekey_if_rename(op);
        Ok(())
    }

    fn abort(&self, op: &Mutation<'_>) {
        if matches!(
            op,
            Mutation::Create { .. } | Mutation::Rename { .. } | Mutation::Remove { .. }
        ) {
            self.repl.abort(op);
        }
    }

    fn open_write(&self, node: NodeRef<'_>) -> Result<(), Errno> {
        if self.repl.is_rebuilding() {
            return Err(Errno::EROFS);
        }
        self.repl.rejoin_gate().map_err(|_| Errno::EBUSY)?;
        self.open_for_writing(node, false)
    }

    fn reserve_create(&self, parent: NodeRef<'_>, name: &OsStr) -> Result<OpGuard, Errno> {
        if self.repl.is_rebuilding() {
            return Err(Errno::EROFS);
        }
        self.repl.rejoin_gate().map_err(|_| Errno::EBUSY)?;
        // The create's own lock (taken next, in `before`) and the write
        // lock (`open_created`) then join this hold instead of asking the
        // voters again, so neither can fail for want of a quorum after
        // the create is journaled. The handoff-gap check (#42) is made
        // here, while the lock is new.
        let key = child(parent, name)?;
        let guard = self.op_lock_with(vec![key.clone()], false, true)?;
        let Some(key) = key else {
            return Ok(guard);
        };
        self.locks.mark_reserved(&key);
        // Dropping the guard ends the reservation and releases the
        // reference, on every path out of the create.
        let inner = std::cell::Cell::new(Some(guard));
        let locks = self.locks.clone();
        Ok(OpGuard::new(move || {
            locks.unreserve(&key);
            drop(inner.take());
        }))
    }

    /// The lock checks of `open_write`, without the rebuild and rejoin
    /// checks, which a create made before it journaled anything
    /// (`reserve_create`).
    fn open_created(&self, node: NodeRef<'_>) -> Result<(), Errno> {
        self.open_for_writing(node, true)
    }

    fn open_read(&self, node: NodeRef<'_>) -> Result<(), Errno> {
        if !self.repl.is_rebuilding() {
            return Ok(());
        }
        // Rebuilding: a file not copied yet is copied first.
        let Some(file) = self.file_of(node) else {
            return Ok(());
        };
        if self.repl.fetch_missing(file, None) {
            Ok(())
        } else {
            log::warn!("rebuild: no peer could provide {file} yet");
            Err(Errno::EIO)
        }
    }

    fn release_write(&self, node: NodeRef<'_>) {
        let key = {
            let mut by_ino = self.by_ino();
            let Some(keys) = by_ino.get_mut(&node.ino()) else {
                return;
            };
            let key = keys.pop();
            if keys.is_empty() {
                by_ino.remove(&node.ino());
            }
            key
        };
        if let Some(key) = key {
            release(&self.locks, &self.repl, &key);
        }
    }
}

/// A remove or a rename over it took `file` (the session's file on `key`)
/// away while other references keep the lock: a file created at the path
/// next must start its own session, not write into the removed file's
/// (#27, #29).
fn unbind_if_removed(
    locks: &LockManager,
    repl: &Repl,
    key: &Key,
    file: Option<crate::net::wire::FileId>,
) {
    let Some(file) = file else {
        return;
    };
    if !repl.has_path(&file) && locks.unbind_removed(key, file) {
        log::debug!("locks: {key}: {file} was removed under the held lock; unbound");
        // The last FUSE release will not name the file again, so close the
        // write session here. end_session journals nothing for a removed
        // file; session_closed clears locked_here so peer applies are not
        // blocked for the rest of the hold.
        repl.end_session(file);
        repl.session_closed(file);
    }
}

/// Drops a reference to `key`; the last one ends the session (its
/// changes go into the journal) before the lock is released.
fn release(locks: &LockManager, repl: &Repl, key: &Key) {
    // Atomic with dropping the reference: another local reference cannot
    // join the session between the check and its end (it would keep
    // writing in a session already sent, and its own release would end
    // the session count of a later one).
    let Some(file) = locks.release_ref(key) else {
        return;
    };
    if let Some(file) = file {
        repl.end_session(file);
    }
    locks.finish_release(key);
    if let Some(file) = file {
        repl.session_closed(file);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use crate::config::{resolve, Config, Environment, Mode, PartialConfig, Peer};
    use crate::lock::manager::LockError;
    use crate::lock::{LockManager, Settings};
    use crate::net::wire::{Entry, FileId, Version};
    use crate::net::Network;
    use crate::repl::core::Repl;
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
        _backing: tempfile::TempDir,
        _state: tempfile::TempDir,
        _net: Network,
        locks: LockManager,
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            self.repl.shutdown();
            self.locks.shutdown();
            self._net.shutdown();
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
            _backing: backing,
            _state: state,
            _net: net,
            locks,
        }
    }

    fn acquire_file(locks: &LockManager, key: &Key, file: FileId) -> crate::lock::Acquired {
        let deadline = Instant::now() + Duration::from_secs(5);
        let ctx = FileCtx {
            file,
            local: Some(Version {
                seq: 1,
                node: 1,
                disk: 1,
            }),
        };
        loop {
            match locks.acquire_file(key, Some(ctx), false) {
                Ok(a) => return a,
                Err(LockError::NoQuorum | LockError::Busy(_)) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("acquire failed: {e}"),
            }
        }
    }

    /// #27/#29 leave the last FUSE reference holding the lock after the
    /// file is gone. Closing the session then must not wait for a later
    /// `settle_dropped` flush (a remove can stay unflushed), and must not
    /// journal Data/Attr for the removed file.
    #[test]
    fn unbind_after_removal_ends_the_session_without_a_settle_flush() {
        let h = start();
        let id = FileId([0x27; 16]);
        let key = Key::new(b"f");
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", id);
            st.index.take_version(
                id,
                Version {
                    seq: 1,
                    node: 1,
                    disk: 1,
                },
                &[],
            );
        }

        let first = acquire_file(&h.locks, &key, id);
        assert!(first.new_session, "first acquire starts a session");
        h.locks.ready(&key);
        let version = first.version.expect("file session has a version");
        h.repl.begin_change(id, version).unwrap();
        h.repl.session_opened(id);

        // A second reference keeps the lock after unbind (as #27/#29 do).
        let second = acquire_file(&h.locks, &key, id);
        assert!(!second.new_session, "second acquire joins the same session");

        {
            let st = h.repl.state();
            assert!(st.sessions.contains_key(&id), "session is open");
            assert!(st.locked_here.contains_key(&id), "lock is held here");
        }

        // Take the FileId out of the index without flushing a Remove or
        // running settle_dropped, so the only closer is unbind_if_removed.
        h.repl.state().index.remove_path(b"f");
        assert!(!h.repl.has_path(&id));

        unbind_if_removed(&h.locks, &h.repl, &key, Some(id));

        {
            let st = h.repl.state();
            assert!(
                !st.sessions.contains_key(&id),
                "unbind must end the session without waiting for a flush"
            );
            assert!(
                !st.locked_here.contains_key(&id),
                "unbind must clear locked_here"
            );
            assert_eq!(
                st.counters.entries_made, 0,
                "nothing is journaled for a removed file"
            );
            assert!(
                !st.journal.entries().any(|(_, rec)| {
                    matches!(&rec.entry, Entry::Data { .. } | Entry::Attr { .. })
                }),
                "no Data/Attr may be journaled for a removed file"
            );
        }
    }

    /// Issue #69, narrowed: while a create for writing holds its reserved
    /// lock, with the lease lapsed and the voters gone, a normal write open
    /// (`open_write`) and a change to the file while it is not open
    /// (`content_change`) must not join the lapsed hold: they ask the
    /// voters and fail with EROFS. Only the create's own open
    /// (`open_created`) may join it.
    ///
    /// A unit test, not a cluster test: while the create is held, the
    /// kernel makes another open or change of the same new name wait for
    /// the create to finish, so a cluster test would deadlock.
    #[test]
    fn other_opens_and_changes_do_not_join_the_lapsed_reserved_hold() {
        use std::os::fd::AsFd;
        use std::os::unix::ffi::OsStrExt;

        use crate::fs::hooks::WriteHooks;
        use crate::fs::inode::Inode;
        use fuser::FileType;

        // Kept bound until each node listens on it (#97).
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| crate::net::membership::test_listener())
            .collect();
        let ports: Vec<u16> = listeners
            .iter()
            .map(crate::net::membership::test_port)
            .collect();
        let peers = |port_of: &[u16]| -> Vec<Peer> {
            port_of
                .iter()
                .enumerate()
                .map(|(i, &port)| Peer {
                    id: i as u16 + 1,
                    address: format!("127.0.0.1:{port}"),
                })
                .collect()
        };
        let state: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let cfgs: Vec<Config> = (0..3)
            .map(|i| {
                let p = PartialConfig {
                    node_id: Some(i as u16 + 1),
                    mode: Some(Mode::Daemon),
                    listen: Some(format!("127.0.0.1:{}", ports[i]).parse().unwrap()),
                    peers: Some(peers(&ports)),
                    state_dir: Some(state[i].path().to_path_buf()),
                    heartbeat_interval: Some("100ms".parse().unwrap()),
                    lock_lease_timeout: Some("1s".parse().unwrap()),
                    lock_wait: Some("2s".parse().unwrap()),
                    ..Default::default()
                };
                resolve(
                    p,
                    &Environment {
                        is_root: false,
                        home: Some("/tmp".into()),
                        xdg_state_home: None,
                        cwd: "/".into(),
                    },
                )
                .unwrap()
                .config
            })
            .collect();
        let nets: Vec<Network> = cfgs
            .iter()
            .zip(listeners)
            .map(|(c, l)| crate::net::membership::start_on(c, l))
            .collect();
        let managers: Vec<LockManager> = cfgs
            .iter()
            .zip(&nets)
            .map(|(c, n)| LockManager::start(Settings::from_config(c), n.clone()))
            .collect();
        for n in &nets {
            assert!(n.wait_until(Duration::from_secs(10), |s| s.reachable == 3));
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while managers
            .iter()
            .any(|m| m.provider().render()["grants_after_ms"] != 0)
        {
            assert!(Instant::now() < deadline, "grace not over");
            std::thread::sleep(Duration::from_millis(50));
        }

        let backing = tempfile::tempdir().unwrap();
        let store = Store::open(state[0].path()).unwrap();
        let flusher = Flusher::new(Arc::new(store));
        let repl = Repl::start(
            &cfgs[0],
            backing.path(),
            1,
            Arc::clone(&flusher),
            nets[0].clone(),
            managers[0].clone(),
            None,
        )
        .unwrap();
        let hooks = ClusterHooks::new(managers[0].clone(), Arc::clone(&repl));

        // The file the create has just journaled.
        std::fs::write(backing.path().join("n69b"), b"").unwrap();
        let open_dir = |p: &std::path::Path| {
            rustix::fs::open(
                p,
                rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::DIRECTORY,
                rustix::fs::Mode::empty(),
            )
            .unwrap()
        };
        let parent = Inode {
            ino: 1,
            fd: open_dir(backing.path()),
            kind: FileType::Directory,
            key: Default::default(),
        };
        let file = std::fs::File::open(backing.path().join("n69b")).unwrap();
        let node = Inode {
            ino: 2,
            fd: file.as_fd().try_clone_to_owned().unwrap(),
            kind: FileType::RegularFile,
            key: Default::default(),
        };
        let root = backing.path();
        let pref = || crate::fs::hooks::NodeRef::new(&parent, root);
        let nref = || crate::fs::hooks::NodeRef::new(&node, root);

        // The create reserves the lock, then is journaled.
        let reserved = hooks
            .reserve_create(pref(), std::ffi::OsStr::from_bytes(b"n69b"))
            .unwrap();

        // The voters go away and the 1 s lease lapses.
        managers[1].shutdown();
        nets[1].shutdown();
        managers[2].shutdown();
        nets[2].shutdown();
        std::thread::sleep(Duration::from_millis(1500));

        let change = hooks.content_change(nref()).map(|_| ());
        let other = hooks.open_write(nref());
        let own = hooks.open_created(nref());
        eprintln!("open_write {other:?}, content_change {change:?}, open_created {own:?}");
        drop(reserved);
        repl.shutdown();
        managers[0].shutdown();
        nets[0].shutdown();

        assert_eq!(
            other,
            Err(Errno::EROFS),
            "a separate write open must not join the lapsed reserved hold"
        );
        assert_eq!(
            change,
            Err(Errno::EROFS),
            "a change to the file while it is not open must not join the lapsed reserved hold"
        );
        assert_eq!(own, Ok(()), "the create's own open joins it");
    }

    /// #28: the creator (node 3) crashed before its release, so the voters
    /// do not know its version. This session announced its version before
    /// the creator's write was applied here; after the handoff the local
    /// copy has it. The session must write a newer version.
    #[test]
    fn session_version_is_bumped_above_a_newer_local_copy_after_handoff() {
        let h = start();
        let id = FileId([0x28; 16]);
        let key = Key::new(b"f");
        let creator = Version {
            seq: 1,
            node: 3,
            disk: 30,
        };
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", id);
            st.index.take_version(id, creator, &[]);
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        // local: None stands for the version the caller sampled before the
        // creator's write arrived.
        let a = loop {
            match h.locks.acquire_file(
                &key,
                Some(FileCtx {
                    file: id,
                    local: None,
                }),
                false,
            ) {
                Ok(a) => break a,
                Err(LockError::NoQuorum | LockError::Busy(_)) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("acquire failed: {e}"),
            }
        };
        let version = a.version.expect("file session has a version");
        assert!(
            version > creator,
            "session version {version:?} must be above the local copy {creator:?}"
        );
        assert_eq!(h.locks.session(&key), Some((id, version)));
        h.locks.ready(&key);
        h.locks.mark_written(&key);
        h.locks.release(&key);
        let versions = h.locks.versions();
        let recorded = versions.lock().unwrap().get(&id).cloned().unwrap();
        assert_eq!(recorded.latest, Some(version));
        assert!(!recorded.pending);
    }

    /// Issue #139: when a lease lapses (e.g. while `ensure_fresh` waits or
    /// between `open` and `write`), `drop_held` removes the key from
    /// `st.held`. A subsequent `content_change` calls `locks.ensure(key)`,
    /// which re-acquires with `refs == 0`, immediately drops it, and returns
    /// `Ok`, leaving FUSE to write locally with no lock and no session.
    #[test]
    fn issue_139_ensure_after_lease_lapse_must_not_succeed_without_session() {
        use crate::fs::hooks::WriteHooks;
        use crate::fs::inode::Inode;
        use fuser::FileType;
        use std::os::fd::AsFd;

        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| crate::net::membership::test_listener())
            .collect();
        let ports: Vec<u16> = listeners
            .iter()
            .map(crate::net::membership::test_port)
            .collect();
        let peers: Vec<Peer> = ports
            .iter()
            .enumerate()
            .map(|(i, &port)| Peer {
                id: i as u16 + 1,
                address: format!("127.0.0.1:{port}"),
            })
            .collect();
        let states: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let cfgs: Vec<Config> = (0..3)
            .map(|i| {
                let p = PartialConfig {
                    node_id: Some(i as u16 + 1),
                    mode: Some(Mode::Daemon),
                    cluster_name: Some("test".into()),
                    listen: Some(format!("127.0.0.1:{}", ports[i]).parse().unwrap()),
                    peers: Some(peers.clone()),
                    state_dir: Some(states[i].path().to_path_buf()),
                    heartbeat_interval: Some("100ms".parse().unwrap()),
                    lock_lease_timeout: Some("1s".parse().unwrap()),
                    lock_wait: Some("2s".parse().unwrap()),
                    ..Default::default()
                };
                resolve(
                    p,
                    &Environment {
                        is_root: false,
                        home: Some("/tmp".into()),
                        xdg_state_home: None,
                        cwd: "/".into(),
                    },
                )
                .unwrap()
                .config
            })
            .collect();
        let nets: Vec<Network> = cfgs
            .iter()
            .zip(listeners)
            .map(|(c, l)| crate::net::membership::start_on(c, l))
            .collect();
        let managers: Vec<LockManager> = cfgs
            .iter()
            .zip(&nets)
            .map(|(c, n)| LockManager::start(Settings::from_config(c), n.clone()))
            .collect();
        for n in &nets {
            assert!(n.wait_until(Duration::from_secs(10), |s| s.reachable == 3));
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while managers
            .iter()
            .any(|m| m.provider().render()["grants_after_ms"] != 0)
        {
            assert!(Instant::now() < deadline, "grace not over");
            std::thread::sleep(Duration::from_millis(50));
        }

        let backing = tempfile::tempdir().unwrap();
        let store = Store::open(states[0].path()).unwrap();
        let flusher = Flusher::new(Arc::new(store));
        let repl = Repl::start(
            &cfgs[0],
            backing.path(),
            1,
            flusher,
            nets[0].clone(),
            managers[0].clone(),
            None,
        )
        .unwrap();
        let hooks = ClusterHooks::new(managers[0].clone(), Arc::clone(&repl));

        std::fs::write(backing.path().join("f"), b"init").unwrap();
        let file = std::fs::File::open(backing.path().join("f")).unwrap();
        let node = Inode {
            ino: 2,
            fd: file.as_fd().try_clone_to_owned().unwrap(),
            kind: FileType::RegularFile,
            key: Default::default(),
        };
        let nref = || crate::fs::hooks::NodeRef::new(&node, backing.path());
        let id = repl.id_for(b"f");
        let key = Key::new(b"f");

        hooks.open_write(nref()).unwrap();
        assert!(managers[0].is_valid(&key));

        // Stop nodes 2 and 3 so node 1's 1s lease lapses and drop_held removes /f.
        managers[1].shutdown();
        nets[1].shutdown();
        managers[2].shutdown();
        nets[2].shutdown();
        std::thread::sleep(Duration::from_millis(1500));
        assert!(!managers[0].is_valid(&key), "lease should have lapsed");

        // Bring node 2 back so node 1 regains quorum before the write arrives.
        let net2_back = Network::start(&cfgs[1]).unwrap();
        let mgr2_back = LockManager::start(Settings::from_config(&cfgs[1]), net2_back.clone());
        assert!(nets[0].wait_until(Duration::from_secs(10), |s| s.reachable >= 2));
        let deadline = Instant::now() + Duration::from_secs(10);
        while mgr2_back.provider().render()["grants_after_ms"] != 0 {
            assert!(Instant::now() < deadline, "restarted voter grace not over");
            std::thread::sleep(Duration::from_millis(50));
        }

        // Now a write hits the open fd. It must either fail or leave a valid
        // lock AND an active replication session.
        let change = hooks.content_change(nref());
        let held_after = managers[0].is_valid(&key);
        let session_after = managers[0].session(&key);
        let repl_in_session = repl.in_session(&id);

        let change_ok = change.is_ok();
        drop(change);
        repl.shutdown();
        managers[0].shutdown();
        nets[0].shutdown();
        mgr2_back.shutdown();
        net2_back.shutdown();

        if change_ok {
            assert!(
                held_after && session_after.is_some() && repl_in_session,
                "issue #139: content_change returned Ok after lease lapse without holding a lock                  or replication session (held={held_after}, session={session_after:?},                  repl_in_session={repl_in_session})"
            );
        }
    }

    /// Issue #142: `reserve_create` sends `LockConfirm(version: None)`, and
    /// `open_created` upgrades `h.file`/`h.version` locally without
    /// announcing to voters. If the creator is partitioned before
    /// `LockRelease` reaches the quorum and the lease expires, the next
    /// locker on the surviving quorum gets `known = []` and starts at v1.
    #[test]
    fn issue_142_created_file_version_must_be_known_to_quorum_if_release_is_lost() {
        use crate::fs::hooks::WriteHooks;
        use crate::fs::inode::Inode;
        use fuser::FileType;
        use std::os::fd::AsFd;
        use std::os::unix::ffi::OsStrExt;

        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| crate::net::membership::test_listener())
            .collect();
        let ports: Vec<u16> = listeners
            .iter()
            .map(crate::net::membership::test_port)
            .collect();
        let peers: Vec<Peer> = ports
            .iter()
            .enumerate()
            .map(|(i, &port)| Peer {
                id: i as u16 + 1,
                address: format!("127.0.0.1:{port}"),
            })
            .collect();
        let states: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let cfgs: Vec<Config> = (0..3)
            .map(|i| {
                let p = PartialConfig {
                    node_id: Some(i as u16 + 1),
                    mode: Some(Mode::Daemon),
                    cluster_name: Some("test".into()),
                    listen: Some(format!("127.0.0.1:{}", ports[i]).parse().unwrap()),
                    peers: Some(peers.clone()),
                    state_dir: Some(states[i].path().to_path_buf()),
                    heartbeat_interval: Some("100ms".parse().unwrap()),
                    lock_lease_timeout: Some("1s".parse().unwrap()),
                    lock_wait: Some("2s".parse().unwrap()),
                    ..Default::default()
                };
                resolve(
                    p,
                    &Environment {
                        is_root: false,
                        home: Some("/tmp".into()),
                        xdg_state_home: None,
                        cwd: "/".into(),
                    },
                )
                .unwrap()
                .config
            })
            .collect();
        let nets: Vec<Network> = cfgs
            .iter()
            .zip(listeners)
            .map(|(c, l)| crate::net::membership::start_on(c, l))
            .collect();
        let managers: Vec<LockManager> = cfgs
            .iter()
            .zip(&nets)
            .map(|(c, n)| LockManager::start(Settings::from_config(c), n.clone()))
            .collect();
        for n in &nets {
            assert!(n.wait_until(Duration::from_secs(10), |s| s.reachable == 3));
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while managers
            .iter()
            .any(|m| m.provider().render()["grants_after_ms"] != 0)
        {
            assert!(Instant::now() < deadline, "grace not over");
            std::thread::sleep(Duration::from_millis(50));
        }

        let backing = tempfile::tempdir().unwrap();
        let store = Store::open(states[0].path()).unwrap();
        let flusher = Flusher::new(Arc::new(store));
        let repl = Repl::start(
            &cfgs[0],
            backing.path(),
            1,
            flusher,
            nets[0].clone(),
            managers[0].clone(),
            None,
        )
        .unwrap();
        let hooks = ClusterHooks::new(managers[0].clone(), Arc::clone(&repl));

        std::fs::write(backing.path().join("f3"), b"").unwrap();
        let open_dir = |p: &std::path::Path| {
            rustix::fs::open(
                p,
                rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::DIRECTORY,
                rustix::fs::Mode::empty(),
            )
            .unwrap()
        };
        let parent = Inode {
            ino: 1,
            fd: open_dir(backing.path()),
            kind: FileType::Directory,
            key: Default::default(),
        };
        let file = std::fs::File::open(backing.path().join("f3")).unwrap();
        let node = Inode {
            ino: 2,
            fd: file.as_fd().try_clone_to_owned().unwrap(),
            kind: FileType::RegularFile,
            key: Default::default(),
        };
        let pref = || crate::fs::hooks::NodeRef::new(&parent, backing.path());
        let nref = || crate::fs::hooks::NodeRef::new(&node, backing.path());
        let id = repl.id_for(b"f3");
        let key = Key::new(b"f3");

        // Node 1 creates f3 via reserve_create -> open_created -> write (v1).
        let reserved = hooks
            .reserve_create(pref(), std::ffi::OsStr::from_bytes(b"f3"))
            .unwrap();
        hooks.open_created(nref()).unwrap();
        let _g = hooks.content_change(nref()).unwrap();
        drop(reserved);

        // Cut node 1 off before LockRelease reaches {n2, n3}, then let the 1s lease expire.
        nets[0].shutdown();
        std::thread::sleep(Duration::from_millis(1500));

        // Node 2 acquires /f3 on the surviving quorum {n2, n3}.
        let acquired = managers[1]
            .acquire_file(
                &key,
                Some(FileCtx {
                    file: id,
                    local: None,
                }),
                false,
            )
            .unwrap();

        repl.shutdown();
        managers[0].shutdown();
        managers[1].shutdown();
        nets[1].shutdown();
        managers[2].shutdown();
        nets[2].shutdown();

        assert!(
            !acquired.known.is_empty() && acquired.version.is_some_and(|v| v.seq >= 2),
            "issue #142: surviving quorum did not know node 1's created file version v1              (known={:?}, next_version={:?})",
            acquired.known,
            acquired.version
        );
    }
}
