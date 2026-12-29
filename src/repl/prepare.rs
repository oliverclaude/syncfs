//! Journal a local namespace change durably before the backing syscall,
//! and recover if a crash or a failed syscall leaves the journal ahead
//! of the tree (issue #2).
//!
//! Create, rename and unlink append first, `flush_now`, then issue the
//! syscall. A per-node namespace turn is held from that prepare until
//! confirm or abort, and a Drop guard releases it if the syscall panics
//! or returns early. A failed syscall gets a compensating journal entry and an
//! index revert; sequence numbers are never reused once durable. On
//! unclean start, an inflight op is redone if any peer has acknowledged
//! it, and compensated otherwise (or if redo fails). A syscall that
//! already completed (crash after success, marker still set) is left
//! alone. A peer may have applied an unacked entry, so this can still
//! undo or complete in the opposite case (the stale-ack caveat).

use std::io;

use fuser::FileType;
use serde::{Deserialize, Serialize};

use crate::net::wire::{Attrs, Entry, FileId, NodeKind, Version};

use super::backing::attrs_of;
use super::core::Repl;
use super::store::{decode, Table};

pub const INFLIGHT_KEY: &[u8] = b"inflight";

/// Held from a successful [`Repl::journal_create`],
/// [`journal_rename`](Repl::journal_rename) or
/// [`journal_remove`](Repl::journal_remove) until after confirm or abort.
/// Drop gives the per-node namespace turn back, including on panic.
pub struct NamespaceTurn {
    repl: Option<std::sync::Arc<Repl>>,
}

impl Drop for NamespaceTurn {
    fn drop(&mut self) {
        if let Some(repl) = self.repl.take() {
            repl.give_namespace_turn();
        }
    }
}

impl NamespaceTurn {
    /// Move the release into a [`crate::fs::OpGuard`] so `mutate` can hold
    /// it across the backing syscall. This value is left disarmed.
    pub fn into_op_guard(mut self) -> crate::fs::OpGuard {
        let Some(repl) = self.repl.take() else {
            return crate::fs::OpGuard::none();
        };
        crate::fs::OpGuard::new(move || repl.give_namespace_turn())
    }
}

/// A displaced dest kept so a compensating undelete can restore it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Displaced {
    pub id: FileId,
    pub path: Vec<u8>,
    pub version: Option<Version>,
    pub lineage: Vec<Version>,
    pub kind: NodeKind,
    pub attrs: Attrs,
    pub rdev: u64,
    pub target: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum InflightOp {
    Create {
        id: FileId,
        path: Vec<u8>,
        kind: NodeKind,
        attrs: Attrs,
        rdev: u64,
        target: Vec<u8>,
        displaced: Option<Displaced>,
        /// Whether the path was already taken on disk just before the
        /// create syscall (issue #77). Every create is exclusive
        /// (O_CREAT|O_EXCL, mkdir, mknod, symlink), so if the path was
        /// taken, the syscall cannot have made the file, and recovery
        /// must not take the create as done because something is at the
        /// path. Markers written before this field lack it and decode as
        /// false (see Repl::load_inflight).
        occupied: bool,
    },
    Rename {
        id: Option<FileId>,
        from: Vec<u8>,
        to: Vec<u8>,
        flags: u32,
        displaced: Option<Displaced>,
    },
    Remove {
        id: Option<FileId>,
        path: Vec<u8>,
        dir: bool,
        version: Option<Version>,
        lineage: Vec<Version>,
        kind: NodeKind,
        attrs: Attrs,
        rdev: u64,
        target: Vec<u8>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Inflight {
    pub seq: u64,
    pub op: InflightOp,
}

pub fn node_kind(kind: FileType) -> NodeKind {
    match kind {
        FileType::Directory => NodeKind::Dir,
        FileType::Symlink => NodeKind::Symlink,
        FileType::NamedPipe => NodeKind::Fifo,
        FileType::Socket => NodeKind::Socket,
        FileType::CharDevice => NodeKind::CharDevice,
        FileType::BlockDevice => NodeKind::BlockDevice,
        _ => NodeKind::File,
    }
}

pub fn intended_attrs(mode: u32, uid: u32, gid: u32) -> Attrs {
    Attrs {
        mode,
        uid,
        gid,
        mtime: (0, 0),
        atime: (0, 0),
    }
}

impl Repl {
    pub fn load_inflight(store: &super::store::Store) -> io::Result<Option<Inflight>> {
        match store.get(Table::Meta, INFLIGHT_KEY)? {
            Some(v) => Ok(Some(decode_inflight(&v)?)),
            None => Ok(None),
        }
    }

    /// Durable journal + index for a create, rename or unlink, before the
    /// backing syscall.
    pub fn prepare(&self, op: &crate::fs::Mutation<'_>) -> io::Result<NamespaceTurn> {
        use super::core::{join, path_bytes};
        use crate::fs::Mutation;
        match *op {
            Mutation::Create {
                parent,
                name,
                kind,
                mode,
                uid,
                gid,
                rdev,
                target,
            } => {
                let path = join(&path_bytes(&parent.path()?), name);
                self.journal_create(
                    path,
                    node_kind(kind),
                    intended_attrs(mode, uid, gid),
                    rdev,
                    target,
                )
            }
            Mutation::Rename {
                parent,
                name,
                new_parent,
                new_name,
                flags,
            } => {
                let from = join(&path_bytes(&parent.path()?), name);
                let to = join(&path_bytes(&new_parent.path()?), new_name);
                self.journal_rename(from, to, flags)
            }
            Mutation::Remove {
                parent,
                name,
                is_dir,
            } => {
                let path = join(&path_bytes(&parent.path()?), name);
                self.journal_remove(path, is_dir)
            }
            _ => Ok(NamespaceTurn { repl: None }),
        }
    }

    /// After the syscall of a namespace change [`prepare`](Self::prepare)
    /// journaled. The caller's [`NamespaceTurn`] (or `OpGuard`) still
    /// releases the turn, even if this returns an error (the inflight
    /// marker is then left for the next change to recover).
    pub fn confirm(&self, op: &crate::fs::Mutation<'_>) -> io::Result<()> {
        use super::core::{join, path_bytes};
        use crate::fs::Mutation;
        let created = match *op {
            Mutation::Create { parent, name, .. } => {
                let p = parent.path()?;
                Some(join(&path_bytes(&p), name))
            }
            _ => None,
        };
        self.end_namespace(created.as_deref())
    }

    pub fn abort(&self, op: &crate::fs::Mutation<'_>) {
        if let Err(e) = self.abort_namespace() {
            log::warn!("replication: cannot compensate a failed namespace change ({op:?}): {e}");
            self.state().counters.unrecorded_changes += 1;
        }
    }

    /// One local namespace change at a time, from its prepare until its
    /// confirm or abort. Without this, a change on another path (its own
    /// path locks do not overlap) took the first change's live inflight
    /// for a crash leftover between its journal flush and its syscall,
    /// and compensated it: the index reverted while the syscall still
    /// happened (issue #2, dc086b5 0x4 r1).
    fn take_namespace_turn(&self) -> NamespaceTurn {
        let mut busy = super::core::lock(&self.namespace_turn);
        while *busy {
            busy = self
                .namespace_turn_cv
                .wait(busy)
                .unwrap_or_else(|e| e.into_inner());
        }
        *busy = true;
        drop(busy);
        let repl = self
            .this
            .get()
            .and_then(std::sync::Weak::upgrade)
            .expect("Repl::start puts this node in an Arc");
        NamespaceTurn { repl: Some(repl) }
    }

    fn give_namespace_turn(&self) {
        *super::core::lock(&self.namespace_turn) = false;
        self.namespace_turn_cv.notify_one();
    }

    /// Takes the namespace turn and journals a create. The returned
    /// guard gives the turn back on drop, including if journaling fails
    /// (no confirm or abort follows) or if the syscall panics.
    pub(crate) fn journal_create(
        &self,
        path: Vec<u8>,
        kind: NodeKind,
        attrs: Attrs,
        rdev: u64,
        target: &[u8],
    ) -> io::Result<NamespaceTurn> {
        let turn = self.take_namespace_turn();
        self.prepare_create(path, kind, attrs, rdev, target)?;
        Ok(turn)
    }

    /// As [`journal_create`](Self::journal_create), for a rename.
    pub(crate) fn journal_rename(
        &self,
        from: Vec<u8>,
        to: Vec<u8>,
        flags: u32,
    ) -> io::Result<NamespaceTurn> {
        let turn = self.take_namespace_turn();
        self.prepare_rename(from, to, flags)?;
        Ok(turn)
    }

    /// As [`journal_create`](Self::journal_create), for an unlink or rmdir.
    pub(crate) fn journal_remove(&self, path: Vec<u8>, dir: bool) -> io::Result<NamespaceTurn> {
        let turn = self.take_namespace_turn();
        self.prepare_remove(path, dir)?;
        Ok(turn)
    }

    /// The journaled change's syscall succeeded (`created`: the path of a
    /// create, for its Attr): clear the inflight marker. The caller's
    /// [`NamespaceTurn`] still releases the turn.
    pub(crate) fn end_namespace(&self, created: Option<&[u8]>) -> io::Result<()> {
        match created {
            Some(p) => self.confirm_create(p).and_then(|()| self.clear_inflight()),
            None => self.clear_inflight(),
        }
    }

    /// The journaled change's syscall failed: compensate. The caller's
    /// [`NamespaceTurn`] still releases the turn.
    pub(crate) fn abort_namespace(&self) -> io::Result<()> {
        self.compensate_inflight()
    }

    pub fn prepare_create(
        &self,
        path: Vec<u8>,
        kind: NodeKind,
        attrs: Attrs,
        rdev: u64,
        target: &[u8],
    ) -> io::Result<()> {
        self.finish_leftover_inflight()?;
        let id = FileId::random();
        let mut st = self.state();
        let displaced = snapshot_displaced(&self.backing, &st, &path);
        if displaced.is_some() {
            self.displace_last_link(&mut st, &path);
        }
        let occupied = self.backing.exists(&path);
        if kind == NodeKind::Dir {
            super::core::note_dir_present(&mut st, &path);
        }
        st.index.insert(&path, id);
        let seq = self.append(
            &mut st,
            Entry::Create {
                id,
                path: path.clone(),
                kind,
                attrs,
                rdev,
                target: target.to_vec(),
            },
        );
        st.inflight = Some(Inflight {
            seq,
            op: InflightOp::Create {
                id,
                path,
                kind,
                attrs,
                rdev,
                target: target.to_vec(),
                displaced,
                // Refreshed just before the syscall
                // (note_create_occupied). Set here too, so a crash
                // between this flush and that check is covered as well.
                occupied,
            },
        });
        st.inflight_changed = true;
        drop(st);
        self.flush_or_retract()
    }

    /// Just before the create syscall: record durably in the inflight
    /// marker whether the path is already taken on disk (issue #77). A
    /// peer's create can be applied after prepare_create, so this is
    /// checked here, as late as possible before the syscall. Written
    /// durably only when it differs from what prepare_create recorded,
    /// so the usual create (path free both times) writes nothing extra.
    pub fn note_create_occupied(&self, op: &crate::fs::Mutation<'_>) -> io::Result<()> {
        use super::core::{join, path_bytes};
        let crate::fs::Mutation::Create { parent, name, .. } = *op else {
            return Ok(());
        };
        let path = join(&path_bytes(&parent.path()?), name);
        let taken = self.backing.exists(&path);
        {
            let mut st = self.state();
            match st.inflight.as_mut().map(|i| &mut i.op) {
                Some(InflightOp::Create {
                    path: p, occupied, ..
                }) if *p == path => {
                    if *occupied == taken {
                        return Ok(());
                    }
                    *occupied = taken;
                    st.inflight_changed = true;
                }
                _ => return Ok(()),
            }
        }
        self.flusher.flush_now()
    }

    pub fn prepare_rename(&self, from: Vec<u8>, to: Vec<u8>, flags: u32) -> io::Result<()> {
        self.finish_leftover_inflight()?;
        let mut st = self.state();
        let exchange = flags & libc::RENAME_EXCHANGE != 0;
        // A file no node touched gets its adopted id here, so the entry
        // names it and the new path is indexed (stamped): a peer's late
        // create there is then seen as a collision (issue #54).
        let id = st
            .index
            .get(&from)
            .or_else(|| self.backing.exists(&from).then(|| st.index.id_at(&from)));
        if exchange && self.backing.exists(&to) {
            st.index.id_at(&to);
        }
        let displaced = if exchange {
            None
        } else {
            let dest = st.index.get(&to);
            if dest.filter(|r| Some(*r) != id).is_some() {
                snapshot_displaced(&self.backing, &st, &to)
            } else {
                None
            }
        };
        let replaced = (self.preserve_enabled() && !exchange).then(|| {
            let dest = st
                .index
                .get(&to)
                .or_else(|| self.backing.exists(&to).then(|| FileId::adopted(&to)));
            match dest {
                Some(d) => crate::net::wire::Replaced::File(d),
                None => crate::net::wire::Replaced::Nothing,
            }
        });
        if exchange {
            st.index.exchange(&from, &to);
        } else {
            if displaced.is_some() {
                self.displace_last_link(&mut st, &to);
            }
            st.index.rename(&from, &to);
            if let Some(r) = st.index.get(&to).or(id) {
                let _ = r;
            }
            if let Some(d) = displaced.as_ref() {
                if st.index.rec(&d.id).is_none() {
                    st.dirty.forget(d.id);
                    st.sessions.remove(&d.id);
                }
            }
        }
        // Issue #105: remember where a renamed directory went.
        if !exchange
            && self
                .backing
                .stat(&from)
                .is_ok_and(|s| super::backing::kind_of(&s) == NodeKind::Dir)
        {
            super::core::note_dir_renamed(&mut st, &from, &to);
        }
        let seq = self.append(
            &mut st,
            Entry::Rename {
                id,
                from: from.clone(),
                to: to.clone(),
                flags,
                replaced,
            },
        );
        st.inflight = Some(Inflight {
            seq,
            op: InflightOp::Rename {
                id,
                from,
                to,
                flags,
                displaced,
            },
        });
        st.inflight_changed = true;
        drop(st);
        self.flush_or_retract()
    }

    pub fn prepare_remove(&self, path: Vec<u8>, dir: bool) -> io::Result<()> {
        self.finish_leftover_inflight()?;
        let snap = {
            let st = self.state();
            snapshot_displaced(&self.backing, &st, &path)
        };
        let mut st = self.state();
        let buried = st.index.get(&path).and_then(|id| {
            let last = st.index.rec(&id).is_some_and(|r| r.paths.len() == 1);
            let x = st.sessions.get(&id)?;
            (last && !dir).then_some((id, x.version, x.superseded))
        });
        let (id, version, lineage, seq) = if let Some((id, version, superseded)) = buried {
            st.index.bury(id, version);
            if let Some(v) = superseded.filter(|v| *v < version) {
                st.index.note_lineage(id, v);
            }
            st.dirty.forget(id);
            st.sessions.remove(&id);
            st.window_drop.insert(id);
            let lineage = st.index.lineage(&id);
            let seq = self.append(
                &mut st,
                Entry::Remove {
                    id: Some(id),
                    path: path.clone(),
                    dir: false,
                    version: Some(version),
                    lineage: lineage.clone(),
                    last_link: true,
                },
            );
            st.awaiting.insert(seq, (id, version));
            st.holders.entry((id, version)).or_default().insert(self.me);
            (Some(id), Some(version), lineage, seq)
        } else {
            let id = st.index.remove_path(&path);
            if dir {
                // Issue #56: remember the removed directory for a child
                // made inside it during a handoff gap.
                let did = id.unwrap_or_else(|| FileId::adopted(&path));
                st.removed_dirs.insert(path.clone(), did);
                st.removed_dirs_changed = true;
            }
            let last_link = !dir && id.is_some_and(|id| st.index.rec(&id).is_none());
            if let Some(id) = id {
                if st.index.rec(&id).is_none() {
                    st.dirty.forget(id);
                    st.sessions.remove(&id);
                }
            }
            let seq = self.append(
                &mut st,
                Entry::Remove {
                    id,
                    path: path.clone(),
                    dir,
                    version: None,
                    lineage: Vec::new(),
                    last_link,
                },
            );
            (id, None, Vec::new(), seq)
        };
        let (kind, attrs, rdev, target) = snap
            .as_ref()
            .map(|s| (s.kind, s.attrs, s.rdev, s.target.clone()))
            .unwrap_or((
                if dir { NodeKind::Dir } else { NodeKind::File },
                Attrs::default(),
                0,
                Vec::new(),
            ));
        st.inflight = Some(Inflight {
            seq,
            op: InflightOp::Remove {
                id,
                path,
                dir,
                version,
                lineage,
                kind,
                attrs,
                rdev,
                target,
            },
        });
        st.inflight_changed = true;
        drop(st);
        self.flush_or_retract()
    }

    fn confirm_create(&self, path: &[u8]) -> io::Result<()> {
        let stat = self.backing.stat(path)?;
        let mut st = self.state();
        let Some(id) = st.index.get(path) else {
            return Ok(());
        };
        let version = st.index.version(&id).unwrap_or(Version {
            seq: 0,
            node: self.me,
            disk: self.disk,
        });
        let lineage = st.index.lineage(&id);
        self.append(
            &mut st,
            Entry::Attr {
                id,
                path: path.to_vec(),
                version,
                attrs: attrs_of(&stat),
                lineage,
                xattrs: None,
            },
        );
        drop(st);
        Ok(())
    }

    pub(crate) fn clear_inflight(&self) -> io::Result<()> {
        let mut st = self.state();
        if st.inflight.is_none() {
            return Ok(());
        }
        st.inflight = None;
        st.inflight_changed = true;
        drop(st);
        self.flusher.flush_now()
    }

    fn flush_or_retract(&self) -> io::Result<()> {
        self.cv.notify_all();
        match self.flusher.flush_now() {
            Ok(()) => Ok(()),
            Err(e) => {
                self.revert_undurable();
                Err(e)
            }
        }
    }

    fn revert_undurable(&self) {
        let mut st = self.state();
        if let Some(inflight) = st.inflight.take() {
            st.inflight_changed = true;
            revert_index(&mut st, &inflight.op);
        }
        st.journal.retract_undurable();
    }

    fn finish_leftover_inflight(&self) -> io::Result<()> {
        if self.state().inflight.is_some() {
            self.recover_inflight()?;
        }
        Ok(())
    }

    /// Redo or compensate a durable inflight namespace change left by a
    /// crash between the journal flush and the syscall (or after a
    /// successful syscall, before the marker was cleared).
    pub fn recover_inflight(&self) -> io::Result<()> {
        let Some(inflight) = self.state().inflight.clone() else {
            return Ok(());
        };
        // The path was taken just before the create syscall, so the
        // exclusive create cannot have made the file: whatever is at the
        // path is someone else's. Undo the create, as the live path does
        // after EEXIST (issue #77).
        if create_found_path_taken(&inflight.op) {
            return self.compensate_inflight();
        }
        if backing_matches(&self.backing, &inflight.op) {
            self.confirm_if_create(&inflight.op)?;
            return self.clear_inflight();
        }
        let acked = self.any_peer_acked(inflight.seq);
        if acked {
            if let Err(e) = self.redo_syscall(&inflight.op) {
                log::warn!(
                    "replication: redo of inflight journal seq {} failed ({e}); compensating",
                    inflight.seq
                );
                self.compensate_inflight()?;
            } else {
                self.confirm_if_create(&inflight.op)?;
                self.clear_inflight()?;
            }
        } else {
            self.compensate_inflight()?;
        }
        Ok(())
    }

    fn any_peer_acked(&self, seq: u64) -> bool {
        let st = self.state();
        let acked = st.journal.peers().any(|p| st.journal.acked(p) >= seq);
        acked
    }

    pub(crate) fn confirm_if_create(&self, op: &InflightOp) -> io::Result<()> {
        if let InflightOp::Create { path, .. } = op {
            self.confirm_create(path)?;
        }
        Ok(())
    }

    fn redo_syscall(&self, op: &InflightOp) -> io::Result<()> {
        match op {
            InflightOp::Create {
                path,
                kind,
                attrs,
                rdev,
                target,
                occupied,
                ..
            } => {
                // Taken before the syscall: the create cannot have
                // succeeded, and the file there is not ours (issue #77).
                if *occupied {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "the path was taken before the create",
                    ));
                }
                if !self.backing.exists(path) {
                    self.backing
                        .create_intended(path, *kind, attrs, *rdev, target)?;
                }
            }
            InflightOp::Rename {
                from, to, flags, ..
            } => {
                if self.backing.exists(from) {
                    self.backing.rename(from, to, *flags)?;
                } else if !self.backing.exists(to) {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "rename source and dest are both missing",
                    ));
                }
            }
            InflightOp::Remove { path, dir, .. } => {
                if self.backing.exists(path) {
                    self.backing.remove(path, *dir)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn compensate_inflight(&self) -> io::Result<()> {
        let Some(inflight) = self.state().inflight.clone() else {
            return Ok(());
        };
        {
            let mut st = self.state();
            revert_index(&mut st, &inflight.op);
            match &inflight.op {
                InflightOp::Create { id, path, kind, .. } => {
                    let dir = *kind == NodeKind::Dir;
                    self.append(
                        &mut st,
                        Entry::Remove {
                            id: Some(*id),
                            path: path.clone(),
                            dir,
                            version: None,
                            lineage: Vec::new(),
                            // The create's file has no other link.
                            last_link: !dir,
                        },
                    );
                    if let Some(d) = displaced_of(&inflight.op) {
                        self.undelete(&mut st, d)?;
                    }
                }
                InflightOp::Rename { id, from, to, .. } => {
                    self.append(
                        &mut st,
                        Entry::Rename {
                            id: *id,
                            from: to.clone(),
                            to: from.clone(),
                            flags: 0,
                            replaced: self.replaced_nothing(),
                        },
                    );
                    if let Some(d) = displaced_of(&inflight.op) {
                        self.undelete(&mut st, d)?;
                    }
                }
                InflightOp::Remove { .. } => {
                    if let Some(d) = snapshot_as_displaced(&inflight.op) {
                        self.undelete(&mut st, &d)?;
                    }
                }
            }
            st.inflight = None;
            st.inflight_changed = true;
            drop(st);
        }
        self.cv.notify_all();
        self.flusher.flush_now()
    }

    fn undelete(&self, st: &mut super::core::State, d: &Displaced) -> io::Result<()> {
        st.index.insert(&d.path, d.id);
        if let Some(v) = d.version {
            st.index.set_version(d.id, v);
        }
        self.append(
            st,
            Entry::Create {
                id: d.id,
                path: d.path.clone(),
                kind: d.kind,
                attrs: d.attrs,
                rdev: d.rdev,
                target: d.target.clone(),
            },
        );
        if d.kind != NodeKind::File && d.kind != NodeKind::Dir {
            return Ok(());
        }
        if d.kind == NodeKind::Dir {
            return Ok(());
        }
        let size = self
            .backing
            .stat(&d.path)
            .map(|s| s.st_size as u64)
            .unwrap_or(0);
        if size == 0 {
            return Ok(());
        }
        let version = d.version.filter(|v| v.seq > 0).unwrap_or(Version {
            seq: 1,
            node: self.me,
            disk: self.disk,
        });
        if d.version.is_none() {
            st.index.set_version(d.id, version);
        }
        let blocks = size.div_ceil(self.block_size);
        st.dirty.mark_all(d.id, version, blocks);
        let seq = self.append(
            st,
            Entry::Data {
                id: d.id,
                path: d.path.clone(),
                version,
                size,
                attrs: d.attrs,
                lineage: d.lineage.clone(),
            },
        );
        st.awaiting.insert(seq, (d.id, version));
        st.holders
            .entry((d.id, version))
            .or_default()
            .insert(self.me);
        Ok(())
    }
}

fn displaced_of(op: &InflightOp) -> Option<&Displaced> {
    match op {
        InflightOp::Create { displaced, .. } | InflightOp::Rename { displaced, .. } => {
            displaced.as_ref()
        }
        InflightOp::Remove { .. } => None,
    }
}

fn snapshot_as_displaced(op: &InflightOp) -> Option<Displaced> {
    match op {
        InflightOp::Remove {
            id: Some(id),
            path,
            version,
            lineage,
            kind,
            attrs,
            rdev,
            target,
            ..
        } => Some(Displaced {
            id: *id,
            path: path.clone(),
            version: *version,
            lineage: lineage.clone(),
            kind: *kind,
            attrs: *attrs,
            rdev: *rdev,
            target: target.clone(),
        }),
        _ => None,
    }
}

fn snapshot_displaced(
    backing: &super::backing::Backing,
    st: &super::core::State,
    path: &[u8],
) -> Option<Displaced> {
    let id = st.index.get(path)?;
    let rec = st.index.rec(&id)?;
    let version = rec
        .version
        .or_else(|| st.sessions.get(&id).map(|s| s.version));
    let lineage = st.index.lineage(&id);
    let stat = backing.stat(path).ok()?;
    let kind = super::backing::kind_of(&stat);
    let target = if kind == NodeKind::Symlink {
        // Best-effort; empty if it cannot be read.
        backing.readlink(path).unwrap_or_default()
    } else {
        Vec::new()
    };
    Some(Displaced {
        id,
        path: path.to_vec(),
        version,
        lineage,
        kind,
        attrs: attrs_of(&stat),
        rdev: stat.st_rdev,
        target,
    })
}

fn revert_index(st: &mut super::core::State, op: &InflightOp) {
    match op {
        InflightOp::Create {
            id,
            path,
            displaced,
            ..
        } => {
            if st.index.get(path) == Some(*id) {
                st.index.remove_path(path);
            }
            if let Some(d) = displaced {
                st.index.insert(&d.path, d.id);
                if let Some(v) = d.version {
                    st.index.set_version(d.id, v);
                }
            }
        }
        InflightOp::Rename {
            from,
            to,
            flags,
            displaced,
            id,
            ..
        } => {
            if *flags & libc::RENAME_EXCHANGE != 0 {
                st.index.exchange(to, from);
            } else {
                st.index.rename(to, from);
                if let Some(d) = displaced {
                    st.index.insert(&d.path, d.id);
                    if let Some(v) = d.version {
                        st.index.set_version(d.id, v);
                    }
                } else if let Some(id) = id {
                    let _ = id;
                }
            }
        }
        InflightOp::Remove {
            id: Some(id),
            path,
            version,
            ..
        } => {
            st.index.insert(path, *id);
            if let Some(v) = version {
                st.index.set_version(*id, *v);
            }
        }
        InflightOp::Remove { id: None, .. } => {}
    }
}

/// Whether op is a create whose path was already taken on disk just
/// before its syscall (issue #77).
fn create_found_path_taken(op: &InflightOp) -> bool {
    matches!(op, InflightOp::Create { occupied: true, .. })
}

/// Decodes the stored inflight marker. A create marker written before
/// occupied was added (issue #77) lacks that trailing field (one
/// byte); it decodes as not occupied, as recovery treated it then.
fn decode_inflight(v: &[u8]) -> io::Result<Inflight> {
    match decode::<Inflight>(v) {
        Ok(i) => Ok(i),
        Err(e) => {
            let mut old = v.to_vec();
            old.push(0);
            match decode::<Inflight>(&old) {
                Ok(i)
                    if matches!(
                        i.op,
                        InflightOp::Create {
                            occupied: false,
                            ..
                        }
                    ) =>
                {
                    Ok(i)
                }
                _ => Err(e),
            }
        }
    }
}

fn backing_matches(backing: &super::backing::Backing, op: &InflightOp) -> bool {
    match op {
        InflightOp::Create { path, .. } => backing.exists(path),
        InflightOp::Rename {
            from, to, flags, ..
        } => {
            if *flags & libc::RENAME_EXCHANGE != 0 {
                backing.exists(to) && backing.exists(from)
            } else {
                backing.exists(to) && !backing.exists(from)
            }
        }
        InflightOp::Remove { path, .. } => !backing.exists(path),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::config::{resolve, Config, Environment, Mode, PartialConfig, Peer};
    use crate::lock::{LockManager, Settings};
    use crate::net::Network;
    use crate::repl::store::{Flusher, Store};

    fn cfg(port: u16, state: &std::path::Path) -> Config {
        let p = PartialConfig {
            node_id: Some(1),
            mode: Some(Mode::Daemon),
            cluster_name: Some("test".into()),
            listen: Some(format!("127.0.0.1:{port}").parse().unwrap()),
            peers: Some(vec![
                Peer {
                    id: 1,
                    address: format!("127.0.0.1:{port}"),
                },
                Peer {
                    id: 2,
                    address: "127.0.0.1:1".into(),
                },
            ]),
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

    pub(crate) struct Harness {
        repl: Option<Arc<Repl>>,
        backing: Option<tempfile::TempDir>,
        state: Option<tempfile::TempDir>,
        net: Option<Network>,
        locks: Option<LockManager>,
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            self.stop_services();
        }
    }

    impl Harness {
        pub(crate) fn repl(&self) -> &Repl {
            self.repl.as_ref().unwrap()
        }

        pub(crate) fn backing_path(&self) -> &std::path::Path {
            self.backing.as_ref().unwrap().path()
        }

        fn stop_services(&mut self) {
            if let Some(r) = self.repl.take() {
                r.shutdown();
            }
            if let Some(l) = self.locks.take() {
                l.shutdown();
            }
            if let Some(n) = self.net.take() {
                n.shutdown();
            }
        }

        fn restart(mut self) -> Harness {
            self.stop_services();
            let backing = self.backing.take().unwrap();
            let state = self.state.take().unwrap();
            start_at(state, backing)
        }
    }

    pub(crate) fn start() -> Harness {
        start_at(tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap())
    }

    fn start_at(state: tempfile::TempDir, backing: tempfile::TempDir) -> Harness {
        // Kept bound until the node listens on it (#97).
        let sock = crate::net::membership::test_listener();
        let port = crate::net::membership::test_port(&sock);
        let cfg = cfg(port, state.path());
        let store = Store::open(state.path()).unwrap();
        let flusher = Flusher::new(Arc::new(store));
        let net = crate::net::membership::start_on(&cfg, sock);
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
            repl: Some(repl),
            backing: Some(backing),
            state: Some(state),
            net: Some(net),
            locks: Some(locks),
        }
    }

    pub(crate) fn attrs_of_test() -> Attrs {
        attrs()
    }

    fn attrs() -> Attrs {
        intended_attrs(
            0o644,
            rustix::process::geteuid().as_raw(),
            rustix::process::getegid().as_raw(),
        )
    }

    fn journal_entries(h: &Harness) -> Vec<Entry> {
        h.repl()
            .state()
            .journal
            .entries()
            .map(|(_, r)| r.entry.clone())
            .collect()
    }

    fn inflight_seq(h: &Harness) -> u64 {
        h.repl().state().inflight.as_ref().unwrap().seq
    }

    fn ack_peer(h: &Harness, seq: u64) {
        {
            let mut st = h.repl().state();
            st.journal.ack(2, seq);
        }
        h.repl().flusher.flush_now().unwrap();
    }

    fn create_and_confirm(h: &Harness, path: &[u8], contents: &[u8]) {
        h.repl()
            .prepare_create(path.to_vec(), NodeKind::File, attrs(), 0, b"")
            .unwrap();
        let file = h.backing_path().join(std::str::from_utf8(path).unwrap());
        if let Some(parent) = file.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&file, contents).unwrap();
        let op = h.repl().state().inflight.as_ref().unwrap().op.clone();
        h.repl().confirm_if_create(&op).unwrap();
        h.repl().clear_inflight().unwrap();
    }

    #[test]
    fn create_is_journaled_durably_before_the_backing_file_exists() {
        let h = start();
        h.repl()
            .prepare_create(b"f".to_vec(), NodeKind::File, attrs(), 0, b"")
            .unwrap();
        assert!(!h.repl().backing.exists(b"f"));
        assert!(!h.backing_path().join("f").exists());
        let entries = journal_entries(&h);
        assert!(
            entries
                .iter()
                .any(|e| matches!(e, Entry::Create { path, .. } if path == b"f")),
            "missing durable Create: {entries:?}"
        );
        assert!(h.repl().state().inflight.is_some());
        assert!(h.repl().state().journal.durable() >= 1);
    }

    #[test]
    fn successful_create_appends_attr_from_the_real_stat() {
        let h = start();
        create_and_confirm(&h, b"f", b"");
        let entries = journal_entries(&h);
        let attr = entries.iter().find_map(|e| match e {
            Entry::Attr { path, attrs, .. } if path == b"f" => Some(attrs),
            _ => None,
        });
        let attr = attr.unwrap_or_else(|| panic!("missing Attr after create: {entries:?}"));
        assert_ne!(attr.mtime, (0, 0), "origin times should come from stat");
        assert!(h.repl().state().inflight.is_none());
    }

    #[test]
    fn syscall_failure_after_create_journals_a_compensate() {
        let h = start();
        h.repl()
            .prepare_create(b"f".to_vec(), NodeKind::File, attrs(), 0, b"")
            .unwrap();
        let seq = inflight_seq(&h);
        h.repl().compensate_inflight().unwrap();
        assert!(h.repl().state().index.get(b"f").is_none());
        let entries = journal_entries(&h);
        assert!(
            entries
                .iter()
                .any(|e| matches!(e, Entry::Remove { path, .. } if path == b"f")),
            "missing compensating Remove: {entries:?}"
        );
        assert!(h.repl().state().inflight.is_none());
        // The Create's sequence number was not reused.
        assert!(h.repl().state().journal.last() > seq);
    }

    #[test]
    fn syscall_failure_after_rename_journals_the_inverse() {
        let h = start();
        create_and_confirm(&h, b"a", b"x");
        let id = h.repl().state().index.get(b"a").unwrap();
        h.repl()
            .prepare_rename(b"a".to_vec(), b"b".to_vec(), 0)
            .unwrap();
        assert_eq!(h.repl().state().index.get(b"b"), Some(id));
        assert!(!h.backing_path().join("b").exists());
        h.repl().compensate_inflight().unwrap();
        assert_eq!(h.repl().state().index.get(b"a"), Some(id));
        assert!(h.repl().state().index.get(b"b").is_none());
        let entries = journal_entries(&h);
        assert!(
            entries.iter().any(|e| matches!(
                e,
                Entry::Rename { from, to, .. } if from == b"b" && to == b"a"
            )),
            "missing inverse Rename: {entries:?}"
        );
    }

    #[test]
    fn syscall_failure_after_unlink_journals_an_undelete() {
        let h = start();
        create_and_confirm(&h, b"f", b"hello");
        let id = h.repl().state().index.get(b"f").unwrap();
        h.repl().prepare_remove(b"f".to_vec(), false).unwrap();
        assert!(h.repl().state().index.get(b"f").is_none());
        h.repl().compensate_inflight().unwrap();
        assert_eq!(h.repl().state().index.get(b"f"), Some(id));
        let entries = journal_entries(&h);
        assert!(
            entries.iter().any(
                |e| matches!(e, Entry::Create { path, id: i, .. } if path == b"f" && *i == id)
            ),
            "missing undelete Create: {entries:?}"
        );
        assert!(
            entries
                .iter()
                .any(|e| matches!(e, Entry::Data { path, id: i, .. } if path == b"f" && *i == id)),
            "missing undelete Data: {entries:?}"
        );
    }

    #[test]
    fn recover_compensates_when_no_peer_acked() {
        let h = start();
        h.repl()
            .prepare_create(b"f".to_vec(), NodeKind::File, attrs(), 0, b"")
            .unwrap();
        let seq = inflight_seq(&h);
        let h = h.restart();
        assert!(h.repl().state().inflight.is_none());
        assert!(h.repl().state().index.get(b"f").is_none());
        assert!(!h.backing_path().join("f").exists());
        let entries = journal_entries(&h);
        assert!(
            entries
                .iter()
                .any(|e| matches!(e, Entry::Remove { path, .. } if path == b"f")),
            "expected compensate on restart with no ack: {entries:?}"
        );
        assert!(h.repl().state().journal.last() > seq);
    }

    #[test]
    fn recover_redos_when_a_peer_acked() {
        let h = start();
        h.repl()
            .prepare_create(b"f".to_vec(), NodeKind::File, attrs(), 0, b"")
            .unwrap();
        let seq = inflight_seq(&h);
        ack_peer(&h, seq);
        let h = h.restart();
        assert!(h.repl().state().inflight.is_none());
        assert!(h.repl().state().index.get(b"f").is_some());
        assert!(h.backing_path().join("f").exists());
        let entries = journal_entries(&h);
        assert!(
            !entries
                .iter()
                .any(|e| matches!(e, Entry::Remove { path, .. } if path == b"f")),
            "redo should not compensate: {entries:?}"
        );
        assert!(
            entries
                .iter()
                .any(|e| matches!(e, Entry::Attr { path, .. } if path == b"f")),
            "redo should append Attr: {entries:?}"
        );
    }

    #[test]
    fn recover_compensates_if_redo_fails() {
        let h = start();
        h.repl()
            .prepare_create(b"missing/f".to_vec(), NodeKind::File, attrs(), 0, b"")
            .unwrap();
        let seq = inflight_seq(&h);
        ack_peer(&h, seq);
        let h = h.restart();
        assert!(h.repl().state().inflight.is_none());
        assert!(h.repl().state().index.get(b"missing/f").is_none());
        let entries = journal_entries(&h);
        assert!(
            entries
                .iter()
                .any(|e| matches!(e, Entry::Remove { path, .. } if path == b"missing/f")),
            "redo failure should compensate: {entries:?}"
        );
    }

    #[test]
    fn recover_is_idempotent_if_the_syscall_already_completed() {
        let h = start();
        create_and_confirm(&h, b"a", b"x");
        let id = h.repl().state().index.get(b"a").unwrap();
        h.repl()
            .prepare_rename(b"a".to_vec(), b"b".to_vec(), 0)
            .unwrap();
        h.repl().backing.rename(b"a", b"b", 0).unwrap();
        let h = h.restart();
        assert!(h.repl().state().inflight.is_none());
        assert_eq!(h.repl().state().index.get(b"b"), Some(id));
        assert!(h.backing_path().join("b").exists());
        assert!(!h.backing_path().join("a").exists());
        let entries = journal_entries(&h);
        assert!(
            !entries.iter().any(|e| matches!(
                e,
                Entry::Rename { from, to, .. } if from == b"b" && to == b"a"
            )),
            "already-done rename must not be compensated: {entries:?}"
        );
    }
    /// Unlinking one of two hard links journals a Remove that is not the
    /// last link; unlinking the other then is.
    #[test]
    fn remove_says_whether_it_was_the_last_link() {
        let h = start();
        create_and_confirm(&h, b"f", b"hello");
        let id = h.repl().state().index.get(b"f").unwrap();
        std::fs::hard_link(h.backing_path().join("f"), h.backing_path().join("g")).unwrap();
        h.repl().state().index.insert(b"g", id);
        h.repl().prepare_remove(b"f".to_vec(), false).unwrap();
        h.repl().clear_inflight().unwrap();
        h.repl().prepare_remove(b"g".to_vec(), false).unwrap();
        h.repl().clear_inflight().unwrap();
        let flags: Vec<(Vec<u8>, bool)> = journal_entries(&h)
            .into_iter()
            .filter_map(|e| match e {
                Entry::Remove {
                    path, last_link, ..
                } => Some((path, last_link)),
                _ => None,
            })
            .collect();
        assert_eq!(flags, vec![(b"f".to_vec(), false), (b"g".to_vec(), true)]);
    }

    /// Two namespace changes on different paths overlap on one node. The
    /// second one's prepare must not take the first one's live inflight
    /// for a crash leftover and compensate it (issue #2, dc086b5 0x4 r1: a
    /// concurrent Unlink reverted n3's Rename b/f1 -> c/f0 in the index
    /// only, so b/f1's FileId stayed at a missing path and the displaced
    /// FileId sat on the renamed bytes).
    #[test]
    fn a_concurrent_namespace_change_waits_for_a_live_rename() {
        let h = start();
        create_and_confirm(&h, b"a", b"moving");
        create_and_confirm(&h, b"b", b"displaced");
        create_and_confirm(&h, b"f", b"other");
        let id = h.repl().state().index.get(b"a").unwrap();
        let displaced = h.repl().state().index.get(b"b").unwrap();
        let turn = h
            .repl()
            .journal_rename(b"a".to_vec(), b"b".to_vec(), 0)
            .unwrap();
        let repl = Arc::clone(h.repl.as_ref().unwrap());
        let other = std::thread::spawn(move || {
            let turn = repl.journal_remove(b"f".to_vec(), false).unwrap();
            repl.backing.remove(b"f", false).unwrap();
            repl.end_namespace(None).unwrap();
            drop(turn);
        });
        // The rename's syscall runs after the other change had time to
        // prepare (it must wait instead).
        std::thread::sleep(std::time::Duration::from_millis(300));
        h.repl().backing.rename(b"a", b"b", 0).unwrap();
        h.repl().end_namespace(None).unwrap();
        drop(turn);
        other.join().unwrap();
        let st = h.repl().state();
        assert_eq!(st.index.get(b"b"), Some(id), "renamed FileId must name b");
        assert_eq!(st.index.get(b"a"), None, "a must be gone from the index");
        assert!(st.index.get(b"f").is_none());
        assert!(
            st.index.rec(&displaced).is_none(),
            "displaced FileId must not come back"
        );
        assert!(st.inflight.is_none());
        drop(st);
        let entries = journal_entries(&h);
        assert!(
            !entries.iter().any(|e| matches!(
                e,
                Entry::Rename { from, to, .. } if from == b"b" && to == b"a"
            )),
            "a live rename must not be compensated: {entries:?}"
        );
        assert!(
            entries
                .iter()
                .any(|e| matches!(e, Entry::Remove { path, .. } if path == b"f")),
            "the other change is still journaled: {entries:?}"
        );
    }

    /// A panic between prepare and confirm must release the namespace
    /// turn: the next change on this node must not wait forever
    /// (issue #2, chosen after a1ddddd).
    #[test]
    fn a_panic_between_prepare_and_confirm_does_not_block_the_next_change() {
        let h = start();
        create_and_confirm(&h, b"a", b"x");
        create_and_confirm(&h, b"f", b"y");
        let repl = Arc::clone(h.repl.as_ref().unwrap());
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _turn = repl
                .journal_rename(b"a".to_vec(), b"b".to_vec(), 0)
                .unwrap();
            panic!("between prepare and confirm");
        }));
        assert!(panicked.is_err());
        let (tx, rx) = std::sync::mpsc::channel();
        let repl = Arc::clone(h.repl.as_ref().unwrap());
        std::thread::spawn(move || {
            let turn = repl.journal_remove(b"f".to_vec(), false).unwrap();
            repl.backing.remove(b"f", false).unwrap();
            repl.end_namespace(None).unwrap();
            drop(turn);
            let _ = tx.send(());
        });
        assert!(
            rx.recv_timeout(std::time::Duration::from_secs(2)).is_ok(),
            "namespace turn was not released after a panic between prepare and confirm"
        );
    }

    /// A failed syscall's abort hands the turn on: the next change does not
    /// wait forever.
    #[test]
    fn abort_hands_the_namespace_turn_on() {
        let h = start();
        create_and_confirm(&h, b"a", b"x");
        create_and_confirm(&h, b"f", b"y");
        let turn = h
            .repl()
            .journal_rename(b"a".to_vec(), b"b".to_vec(), 0)
            .unwrap();
        h.repl().abort_namespace().unwrap();
        drop(turn);
        let turn = h.repl().journal_remove(b"f".to_vec(), false).unwrap();
        h.repl().backing.remove(b"f", false).unwrap();
        h.repl().end_namespace(None).unwrap();
        drop(turn);
        assert!(h.repl().state().index.get(b"a").is_some());
        assert!(h.repl().state().index.get(b"f").is_none());
        assert!(h.repl().state().inflight.is_none());
    }

    /// Crash recovery after a create that fails with EEXIST (issue #77).
    ///
    /// A local create is journaled, and its new FileId indexed at the
    /// path, before its syscall. If another file is at the path on disk
    /// (the kernel looked the name up as missing, then a peer's create
    /// was applied), the exclusive create fails with EEXIST and the live
    /// path undoes the create. If the node crashes after the failed
    /// syscall and before that undo, recovery sees the other file at the
    /// path. It must undo the create, as the live path would: the path
    /// keeps the FileId it had, and the failed create's FileId goes.
    ///
    /// The crash is a restart of the harness with the inflight marker
    /// still stored, which is the state SIGKILL leaves.
    #[test]
    fn recovery_undoes_a_create_that_failed_because_the_path_was_taken() {
        let h = start();
        // The file a peer created at "f", applied here before our create.
        create_and_confirm(&h, b"f", b"old\n");
        let old = h.repl().state().index.get(b"f").unwrap();

        h.repl()
            .prepare_create(b"f".to_vec(), NodeKind::File, attrs(), 0, b"")
            .unwrap();
        let new = h.repl().state().index.get(b"f").unwrap();
        assert_ne!(new, old);
        let err = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(h.backing_path().join("f"))
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        // Crash here, before abort compensates.

        let h = h.restart();
        let st = h.repl().state();
        assert!(st.inflight.is_none(), "recovery left the marker");
        let at = st.index.get(b"f");
        assert_ne!(
            at,
            Some(new),
            "#77: recovery took the failed create as done: the path names the failed create's FileId"
        );
        assert_eq!(
            at,
            Some(old),
            "#77: the file that was at the path lost its FileId"
        );
        drop(st);
        assert_eq!(std::fs::read(h.backing_path().join("f")).unwrap(), b"old\n");
    }

    /// As above, when the file at the path is not indexed (issue #77):
    /// recovery must still not take the failed create as done.
    #[test]
    fn recovery_undoes_a_failed_create_at_a_path_with_an_unindexed_file() {
        let h = start();
        std::fs::write(h.backing_path().join("f"), b"old\n").unwrap();
        assert!(h.repl().state().index.get(b"f").is_none());

        h.repl()
            .prepare_create(b"f".to_vec(), NodeKind::File, attrs(), 0, b"")
            .unwrap();
        let new = h.repl().state().index.get(b"f").unwrap();
        let err = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(h.backing_path().join("f"))
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        // Crash here, before abort compensates.

        let h = h.restart();
        let st = h.repl().state();
        assert!(st.inflight.is_none(), "recovery left the marker");
        let at = st.index.get(b"f");
        drop(st);
        assert_ne!(
            at,
            Some(new),
            "#77: recovery took the failed create as done: the path names the failed create's FileId"
        );
        assert_eq!(std::fs::read(h.backing_path().join("f")).unwrap(), b"old\n");
    }

    /// A create marker stored before the occupied field existed
    /// (issue #77) still loads, as not occupied.
    #[test]
    fn a_create_marker_without_the_occupied_field_still_loads() {
        let h = start();
        h.repl()
            .prepare_create(b"f".to_vec(), NodeKind::File, attrs(), 0, b"")
            .unwrap();
        let marker = h.repl().state().inflight.clone().unwrap();
        let bytes = crate::repl::store::encode(&marker);
        // The old layout is the new one without the trailing bool.
        let old = &bytes[..bytes.len() - 1];
        let loaded = decode_inflight(old).expect("old marker decodes");
        assert_eq!(loaded.seq, marker.seq);
        assert!(matches!(
            loaded.op,
            InflightOp::Create {
                occupied: false,
                ..
            }
        ));
        let loaded = decode_inflight(&bytes).expect("new marker decodes");
        assert!(matches!(
            loaded.op,
            InflightOp::Create {
                occupied: false,
                ..
            }
        ));
    }
}
