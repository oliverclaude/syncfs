//! Applying a peer's journal entries to the backing directory.

use std::io;

use crate::config::NodeId;
use crate::net::wire::{Entry, FileId, Message, PullMode, Version};

use super::core::Repl;
use super::net::ApplyError;

#[path = "preserve.rs"]
pub(crate) mod preserve;

/// What a late change to a directory carries (issue #54).
enum LateDir<'a> {
    /// An attribute change: its attributes and extended attributes.
    Attrs(
        &'a crate::net::wire::Attrs,
        &'a Option<Vec<(Vec<u8>, Vec<u8>)>>,
    ),
    /// An xattr change: the xattr and the directory's mode and owner.
    Xattr(
        &'a [u8],
        &'a Option<Vec<u8>>,
        &'a Option<crate::net::wire::ModeOwner>,
    ),
}

/// What an empty conflict directory keeps (issue #54).
enum Kept {
    Full(crate::net::wire::Attrs, Vec<(Vec<u8>, Vec<u8>)>),
    Xattr(crate::net::wire::ModeOwner, Vec<u8>, Option<Vec<u8>>),
}

fn skip(e: io::Error) -> ApplyError {
    ApplyError::Skip(e)
}

/// Ok(false): nothing to do (already there, or superseded).
type Applied = Result<bool, ApplyError>;

thread_local! {
    /// The `deps` of the entry this thread is applying (issue #54).
    static DEPS: std::cell::RefCell<Option<Vec<(NodeId, u64)>>> =
        const { std::cell::RefCell::new(None) };
}

/// The file an entry changes, if it names one.
pub(crate) fn entry_file(e: &Entry) -> Option<FileId> {
    match e {
        Entry::Create { id, .. }
        | Entry::Link { id, .. }
        | Entry::Attr { id, .. }
        | Entry::Xattr { id, .. }
        | Entry::Data { id, .. }
        | Entry::Sideline { id, .. } => Some(*id),
        Entry::Preserve(kept) => Some(kept.id),
        Entry::Remove { id, .. } | Entry::Rename { id, .. } => *id,
    }
}

/// The id of the empty directory that keeps directory `id`'s attributes
/// at `version` after a late attribute change lost (issue #54): the same
/// on every node.
fn conflict_dir_id(id: FileId, version: Version) -> FileId {
    let mut h = blake3::Hasher::new();
    h.update(b"syncfs directory attribute conflict\0");
    h.update(&id.0);
    h.update(&version.seq.to_le_bytes());
    h.update(&version.node.to_le_bytes());
    h.update(&version.disk.to_le_bytes());
    let mut out = [0; 16];
    out.copy_from_slice(&h.finalize().as_bytes()[..16]);
    FileId(out)
}

impl Repl {
    /// Where `id` lives locally: `hint` if it still names `id` (a file
    /// with several hard links has several names, issue #58), else its
    /// indexed path, or `hint` if that path is not taken by another file.
    /// The other file of a create conflict at `from`, when exactly one
    /// other file sits at a conflict copy of `from`
    /// (`from.syncfs-conflict-<fileid>`). `None` when there is none or
    /// more than one, so the caller cannot tell who won (issue #103).
    fn other_file_at_conflict_of(&self, from: &[u8], id: FileId) -> Option<FileId> {
        let mut prefix = from.to_vec();
        prefix.extend_from_slice(b".syncfs-conflict-");
        let st = self.state();
        let mut found = None;
        for path in st.index.paths() {
            let Some(hex) = path.strip_prefix(prefix.as_slice()) else {
                continue;
            };
            if hex.len() != 32 || !hex.iter().all(|b| b.is_ascii_hexdigit()) {
                continue;
            }
            let Some(other) = st.index.get(path) else {
                continue;
            };
            if other == id {
                continue;
            }
            if found.is_some_and(|f| f != other) {
                return None;
            }
            found = Some(other);
        }
        found
    }

    fn local_path(&self, id: Option<FileId>, hint: &[u8]) -> Option<Vec<u8>> {
        let st = self.state();
        if let Some(i) = id {
            if st.index.get(hint) == Some(i) {
                return Some(hint.to_vec());
            }
        }
        if let Some(p) = id.and_then(|i| st.index.path_of(&i)) {
            return Some(p.to_vec());
        }
        match (st.index.get(hint), id) {
            (Some(other), Some(id)) if other != id => None,
            _ => Some(hint.to_vec()),
        }
    }

    /// Whether the local copy of `id` is newer than `version`: the entry
    /// is superseded. (Equal versions still apply: a session sends interim
    /// entries with its version.)
    fn superseded(&self, id: &FileId, version: Version) -> bool {
        self.state().index.version(id).is_some_and(|l| l > version)
    }

    /// Gives a file this node never touched (no index record yet) the
    /// entry's id at `path`.
    fn bind(&self, id: FileId, path: &[u8]) {
        let mut st = self.state();
        if st.index.path_of(&id).is_none() {
            // insert may drop another FileId's last link at `path`.
            self.displace_last_link(&mut st, path);
            st.index.insert(path, id);
        }
    }

    /// The local copy at `path` is now `version` of `id`, a copy of the
    /// origin's, which went through `lineage`.
    fn record_version(&self, id: FileId, path: &[u8], version: Version, lineage: &[Version]) {
        self.bind(id, path);
        self.state().index.take_version(id, version, lineage);
    }

    /// Whether the local copy of `id` is a base `version`'s changed blocks
    /// apply to (see [`same_base`](super::files::same_base)).
    fn has_base(&self, id: &FileId, version: Version, lineage: &[Version]) -> bool {
        // A file a rebuild has not copied yet has no base.
        !self.rebuild_missing(id)
            && super::files::same_base(self.state().index.version(id), version, lineage)
    }

    /// Makes the local copy of `id` (bound at its path) a whole copy of
    /// `source`'s, which must be at least `version` (keeping a diverged
    /// local change aside first).
    fn copy_whole(
        &self,
        source: NodeId,
        id: FileId,
        version: Version,
        source_is_origin: bool,
    ) -> Applied {
        match self.copy_from(id, source, super::fresh::Copy::Relayed) {
            Ok(Some(v)) if v >= version => Ok(true),
            // Gone there, rebuilding, or still on an older copy: another
            // data peer may have the bytes (issue #2).
            Ok(_) => self.fetch_elsewhere(source, id, version, false),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                // Transient (rebuilding / not available yet).
                self.fetch_elsewhere(source, id, version, false)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.fetch_elsewhere(source, id, version, source_is_origin)
            }
            Err(e) => Err(ApplyError::Retry(e)),
        }
    }

    /// The origin removed the last link of `id` (at `path` there): every
    /// path of `id` here goes, FileId conflict copies included (issue #2,
    /// 0x5 r3), and `path` itself if no file here is indexed there. A
    /// file of another FileId at `path` stays. The caller holds `id`.
    fn remove_every_link(&self, id: FileId, path: &[u8]) -> Applied {
        let (mut paths, known) = {
            let st = self.state();
            let paths = st
                .index
                .rec(&id)
                .map(|r| r.paths.clone())
                .unwrap_or_default();
            (paths, st.index.get(path))
        };
        if known.is_none() && !paths.iter().any(|p| p == path) {
            paths.push(path.to_vec());
        }
        let mut removed = false;
        for p in &paths {
            match self.backing.remove(p, false) {
                Ok(()) => removed = true,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(skip(e)),
            }
            self.invalidate_entry(p);
            if p.as_slice() != path {
                log::info!(
                    "replication: {id} was removed at {}; removing its link {} too",
                    String::from_utf8_lossy(path),
                    String::from_utf8_lossy(p)
                );
            }
        }
        let mut st = self.state();
        for p in &paths {
            if st.index.get(p) == Some(id) {
                st.index.remove_path(p);
                removed = true;
            }
        }
        if st.index.rec(&id).is_none() {
            st.dirty.forget(id);
        }
        drop(st);
        self.cv.notify_all();
        Ok(removed)
    }

    fn discard(&self, origin: NodeId, file: FileId, version: Version) {
        // Fire and forget: the answer has no listener.
        self.net.send(
            origin,
            Message::BlockPull {
                req: 0,
                file,
                mode: PullMode::Discard(version),
            },
        );
    }

    /// [`Repl::apply`] of `origin`'s entry whose writer had applied
    /// `deps` (origin, seq) when it made it: a collision with a local file
    /// whose last change those deps lack is resolved as a conflict
    /// (issue #54; see [`Repl::unseen`]).
    pub(crate) fn apply_with_deps(
        &self,
        origin: NodeId,
        via: NodeId,
        deps: &[(NodeId, u64)],
        entry: &Entry,
    ) -> Applied {
        // The origin's own earlier entries are always seen.
        let mut seen: Vec<(NodeId, u64)> =
            deps.iter().filter(|(n, _)| *n != origin).copied().collect();
        seen.push((origin, u64::MAX));
        DEPS.with(|d| *d.borrow_mut() = Some(seen));
        let r = self.apply(origin, via, entry);
        DEPS.with(|d| *d.borrow_mut() = None);
        r
    }

    /// Whether `origin`'s entry being applied (see
    /// [`Repl::apply_with_deps`]) was made without the change that last
    /// touched the local file `local`: its writer had not applied that
    /// change's entry (a handoff gap, issue #54). False without deps (or
    /// without a stamp): treated as seen, the behaviour before #54.
    pub(crate) fn unseen(&self, _origin: NodeId, local: FileId) -> bool {
        self.unseen_create(local)
    }

    /// [`Repl::unseen`] without the origin (the caller does not have it
    /// at hand; the deps already count the origin's own entries as seen).
    pub(crate) fn unseen_create(&self, local: FileId) -> bool {
        let Some((o, q)) = self.state().index.stamp(&local) else {
            return false;
        };
        DEPS.with(|d| {
            d.borrow()
                .as_ref()
                .is_some_and(|deps| deps.iter().find(|(n, _)| *n == o).map_or(0, |(_, s)| *s) < q)
        })
    }

    /// Whether something under directory `path` here was changed by an
    /// entry that `origin`'s entry being applied was made without (a
    /// child made during a handoff gap, issue #56).
    fn unseen_child(&self, origin: NodeId, path: &[u8]) -> bool {
        let under: Vec<FileId> = {
            let st = self.state();
            st.index
                .paths()
                .filter(|p| p.len() > path.len() && p.starts_with(path) && p[path.len()] == b'/')
                .filter_map(|p| st.index.get(p))
                .collect()
        };
        under.into_iter().any(|k| self.unseen(origin, k))
    }

    /// Where directory `dir` went if it was renamed away here (issue
    /// #105), following a chain of renames (d to e to g). `None` if it
    /// was not renamed away, or it is there again.
    fn renamed_away_to(&self, dir: &[u8]) -> Option<Vec<u8>> {
        if self.backing.exists(dir) {
            return None;
        }
        let st = self.state();
        let mut cur = st.renamed_dirs.get(dir)?.clone();
        for _ in 0..st.renamed_dirs.len() {
            if self.backing.exists(&cur) {
                return Some(cur);
            }
            cur = st.renamed_dirs.get(&cur)?.clone();
        }
        None
    }

    /// `path` with its parent directory, if that was renamed away here
    /// (issue #105), replaced by the directory's new path.
    fn under_renamed_parent(&self, path: &[u8]) -> Option<Vec<u8>> {
        let i = path.iter().rposition(|b| *b == b'/')?;
        let new_parent = self.renamed_away_to(&path[..i])?;
        let mut n = new_parent;
        n.extend_from_slice(&path[i..]);
        Some(n)
    }

    /// If `path`'s parent directory was removed here (issue #56), makes it
    /// again with the id it had. `Ok(false)`: the parent was not removed
    /// here, or `path` has no parent.
    fn restore_removed_parent(&self, path: &[u8]) -> Result<bool, ApplyError> {
        let Some(i) = path.iter().rposition(|b| *b == b'/') else {
            return Ok(false);
        };
        let parent = &path[..i];
        let Some(id) = self.state().removed_dirs.get(parent).copied() else {
            return Ok(false);
        };
        if self.backing.exists(parent) {
            return Ok(false);
        }
        let attrs = crate::net::wire::Attrs {
            mode: 0o755,
            uid: 0,
            gid: 0,
            mtime: (0, 0),
            atime: (0, 0),
        };
        self.backing
            .create(parent, crate::net::wire::NodeKind::Dir, &attrs, 0, &[])
            .map_err(skip)?;
        {
            let mut st = self.state();
            st.index.insert(parent, id);
            st.removed_dirs.remove(parent);
            st.removed_dirs_changed = true;
        }
        self.invalidate_entry(parent);
        log::warn!(
            "replication: {} was removed here before a child made inside it during a handoff gap arrived; making the directory again",
            String::from_utf8_lossy(parent)
        );
        Ok(true)
    }

    /// Protocol 9: a versioned removal of a versioned file is decided by
    /// content history. A path that holds another file keeps the previous
    /// behaviour (issue #141 is separate).
    fn content_decides_remove(
        &self,
        id: Option<FileId>,
        path: &[u8],
        dir: bool,
        version: Option<Version>,
        last_link: bool,
    ) -> bool {
        let Some(id) = id else { return false };
        if dir || version.is_none_or(|v| v.seq == 0) {
            return false;
        }
        let st = self.state();
        if st.index.get(path).is_some_and(|k| k != id) {
            return false;
        }
        st.index.rec(&id).is_some_and(|r| {
            r.version.is_some_and(|v| v.seq > 0) && (last_link || r.paths.len() <= 1)
        })
    }

    /// Whether the file at `path` here had a change `origin`'s entry
    /// being applied was made without (see [`Repl::unseen`]).
    fn late_at(&self, origin: NodeId, path: &[u8]) -> bool {
        let here = self.state().index.get(path);
        here.is_some_and(|k| self.unseen(origin, k))
    }

    /// `origin`'s entry with its paths under a redirected directory (see
    /// [`State::redirects`](super::core::State::redirects)) moved to the
    /// directory's conflict name here; `None` if nothing moves. A rename
    /// of the directory itself away from its old path ends the redirect.
    fn redirected(&self, origin: NodeId, entry: &Entry) -> Option<Entry> {
        let mut st = self.state();
        if !st.redirects.keys().any(|(o, _)| *o == origin) {
            return None;
        }
        let file = entry_file(entry);
        let mut ended = None;
        let mut moved = false;
        let mut e = entry.clone();
        {
            let mut fix = |p: &mut Vec<u8>, own: bool| {
                for ((o, old), (dir, here)) in st.redirects.iter() {
                    if *o != origin {
                        continue;
                    }
                    let under = p.len() > old.len() && p.starts_with(old) && p[old.len()] == b'/';
                    let itself = p == old && file == Some(*dir);
                    if itself && own {
                        ended = Some((*o, old.clone()));
                    }
                    if under || itself {
                        let mut n = here.clone();
                        n.extend_from_slice(&p[old.len()..]);
                        *p = n;
                        moved = true;
                        return;
                    }
                }
            };
            match &mut e {
                Entry::Rename { from, to, .. } | Entry::Sideline { from, to, .. } => {
                    fix(from, true);
                    fix(to, false);
                }
                Entry::Link { existing, path, .. } => {
                    fix(existing, false);
                    fix(path, false);
                }
                Entry::Preserve(kept) => fix(&mut kept.path, false),
                Entry::Create { path, .. }
                | Entry::Remove { path, .. }
                | Entry::Attr { path, .. }
                | Entry::Xattr { path, .. }
                | Entry::Data { path, .. } => fix(path, false),
            }
        }
        if let Some(k) = ended {
            st.redirects.remove(&k);
            st.redirects_changed = true;
        }
        moved.then_some(e)
    }

    /// From now on, `origin`'s entries under `old` (directory `dir`
    /// there) apply under `here` (issue #54).
    pub(crate) fn redirect(&self, origin: NodeId, dir: FileId, old: &[u8], here: &[u8]) {
        let mut st = self.state();
        st.redirects
            .insert((origin, old.to_vec()), (dir, here.to_vec()));
        st.redirects_changed = true;
    }

    /// Makes the empty conflict directory that keeps what lost a late
    /// change to directory `id` (issue #54), at a name the same on every
    /// node.
    fn conflict_dir(
        &self,
        p: &[u8],
        id: FileId,
        loser: Version,
        kept: &Kept,
    ) -> Result<Vec<u8>, ApplyError> {
        use crate::net::wire::NodeKind;
        let copy = conflict_dir_id(id, loser);
        let name = super::conflict::fileid_conflict_name(p, copy);
        if !self.backing.exists(&name) {
            let retry = ApplyError::Retry;
            match kept {
                Kept::Full(attrs, xattrs) => {
                    self.backing
                        .create(&name, NodeKind::Dir, attrs, 0, &[])
                        .map_err(retry)?;
                    self.backing.set_attrs(&name, attrs).map_err(retry)?;
                    self.backing.replace_xattrs(&name, xattrs).map_err(retry)?;
                }
                Kept::Xattr(mo, xname, value) => {
                    // No times are kept: the change carried none.
                    let attrs = crate::net::wire::Attrs {
                        mode: mo.mode,
                        uid: mo.uid,
                        gid: mo.gid,
                        mtime: (0, 0),
                        atime: (0, 0),
                    };
                    self.backing
                        .create(&name, NodeKind::Dir, &attrs, 0, &[])
                        .map_err(retry)?;
                    self.backing.set_mode_owner(&name, mo).map_err(retry)?;
                    self.backing
                        .set_xattr(&name, xname, value.as_deref())
                        .map_err(retry)?;
                }
            }
        }
        {
            let mut st = self.state();
            st.index.insert(&name, copy);
            st.index.set_version(copy, loser);
        }
        self.invalidate_entry(&name);
        Ok(name)
    }

    /// Records what last changed directory `id`'s attributes or extended
    /// attributes here (issue #54), so a conflict directory made when it
    /// loses carries what the peers' copy of it carries.
    fn note_dir_change(&self, id: FileId, change: super::core::DirChange) {
        let mut st = self.state();
        if st.dir_changes.get(&id) != Some(&change) {
            st.dir_changes.insert(id, change);
            st.dir_changes_changed = true;
        }
    }

    /// A late change (issue #54) to the directory `id`: the writer had
    /// not seen the directory's last change here. The newer version (W1)
    /// keeps the directory; the other change goes to an empty directory
    /// at a conflict name, made the same way on every node: an attribute
    /// change keeps its attributes and extended attributes, an xattr
    /// change its xattr with the directory's mode and owner. `None`: not
    /// such a case; `Some(true)`: the incoming change won and is to be
    /// applied; `Some(false)`: it lost (its copy is made).
    fn late_dir_change(
        &self,
        origin: NodeId,
        id: FileId,
        hint: &[u8],
        version: Version,
        incoming: LateDir<'_>,
    ) -> Result<Option<bool>, ApplyError> {
        use super::core::DirChange;
        use crate::net::wire::{ModeOwner, NodeKind};
        if version.seq == 0 || !self.unseen(origin, id) {
            return Ok(None);
        }
        let Some(p) = self.local_path(Some(id), hint) else {
            return Ok(None);
        };
        let Ok(st) = self.backing.stat(&p) else {
            return Ok(None);
        };
        if super::backing::kind_of(&st) != NodeKind::Dir {
            return Ok(None);
        }
        let Some(local) = self.state().index.version(&id).filter(|v| v.seq > 0) else {
            return Ok(None);
        };
        if local == version {
            return Ok(None);
        }
        let won = version > local;
        let here = ModeOwner {
            mode: st.st_mode & 0o7777,
            uid: st.st_uid,
            gid: st.st_gid,
        };
        let (loser, kept) = if won {
            let last = self.state().dir_changes.get(&id).cloned();
            let kept = match last {
                Some(DirChange::Xattr(n, v)) => Kept::Xattr(here, n, v),
                _ => Kept::Full(
                    super::backing::attrs_of(&st),
                    self.backing.xattrs(&p).unwrap_or_default(),
                ),
            };
            (local, kept)
        } else {
            let kept = match incoming {
                LateDir::Attrs(a, x) => Kept::Full(*a, x.clone().unwrap_or_default()),
                LateDir::Xattr(n, v, mo) => Kept::Xattr(mo.unwrap_or(here), n.to_vec(), v.clone()),
            };
            (version, kept)
        };
        let name = self.conflict_dir(&p, id, loser, &kept)?;
        log::warn!(
            "replication: change of directory {} from node {origin} meets one here it was made \
             without; the older is kept as {}",
            String::from_utf8_lossy(&p),
            String::from_utf8_lossy(&name)
        );
        Ok(Some(won))
    }

    /// Applies `origin`'s `entry`, which came from `via` (the origin, or a
    /// node forwarding it: then data comes from `via` too).
    pub(crate) fn apply(&self, origin: NodeId, via: NodeId, entry: &Entry) -> Applied {
        if let Some(e) = self.redirected(origin, entry) {
            return self.apply_here(origin, via, &e);
        }
        // Issue #105: a child made under a directory that was renamed
        // away here (during a handoff gap) applies under its new name.
        let moved = match entry {
            Entry::Create { path, .. } => self.under_renamed_parent(path).map(|p| {
                let mut e = entry.clone();
                if let Entry::Create { path, .. } = &mut e {
                    *path = p;
                }
                e
            }),
            Entry::Preserve(kept) => self.under_renamed_parent(&kept.path).map(|p| {
                let mut kept = kept.clone();
                kept.path = p;
                Entry::Preserve(kept)
            }),
            Entry::Rename { to, .. } => self.under_renamed_parent(to).map(|p| {
                let mut e = entry.clone();
                if let Entry::Rename { to, .. } = &mut e {
                    *to = p;
                }
                e
            }),
            _ => None,
        };
        if let Some(e) = moved {
            log::warn!(
                "replication: entry from node {origin} names a child of a directory renamed away here; applying it under the new name"
            );
            return self.apply_here(origin, via, &e);
        }
        self.apply_here(origin, via, entry)
    }

    fn apply_here(&self, origin: NodeId, via: NodeId, entry: &Entry) -> Applied {
        let removing = self.before_remote_remove(entry);
        let r = self.apply_entry(origin, via, entry);
        if let Some(removing) = removing {
            self.after_remote_remove(removing, &r);
        }
        r
    }

    fn apply_entry(&self, origin: NodeId, via: NodeId, entry: &Entry) -> Applied {
        if let Some((id, _)) = super::core::versioned(entry) {
            if self.state().locked_here.contains_key(&id) {
                // This node's session on the file started after the entry's
                // ended (the lock is exclusive): apply it after.
                return Err(ApplyError::Retry(io::Error::other(
                    "the file is locked here; waiting for the session to end",
                )));
            }
        }
        match entry {
            Entry::Create {
                id,
                path,
                kind,
                attrs,
                rdev,
                target,
            } => {
                if let Ok(st) = self.backing.stat(path) {
                    let known = self.state().index.get(path);
                    if known == Some(*id) {
                        return Ok(false);
                    }
                    if super::backing::kind_of(&st) == *kind && known.is_none() {
                        // Created here too, before the index knew it.
                        self.state().index.insert(path, *id);
                        return Ok(false);
                    }
                    // Issue #54: a late create (its writer had not seen the
                    // local file's last change) of any kind keeps both too.
                    let late = known.is_some_and(|k| self.unseen(origin, k));
                    if *kind == crate::net::wire::NodeKind::File || late {
                        // Two FileIds at one path: pick a winner, keep the
                        // loser as a conflict copy. Never Skip (that still
                        // advances applied; issue #2).
                        let r =
                            self.apply_create_at_taken_path(*id, path, *kind, attrs, *rdev, target);
                        let name = super::conflict::fileid_conflict_name(path, *id);
                        if *kind == crate::net::wire::NodeKind::Dir
                            && self.state().index.get(&name) == Some(*id)
                        {
                            // The incoming directory lost: the origin's later
                            // entries under `path` mean it (issue #54).
                            self.redirect(origin, *id, path, &name);
                        }
                        return r;
                    }
                    // Directories (and other non-files): Skip so applied
                    // advances; Retry would stall the rest of the journal
                    // (issue #2).
                    return Err(skip(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "another file has this path here",
                    )));
                }
                // Issue #56: the parent directory was removed here, and
                // this child was made inside it during a handoff gap:
                // make the directory again, then the child.
                if let Err(e) = self.backing.create(path, *kind, attrs, *rdev, target) {
                    if e.kind() != io::ErrorKind::NotFound || !self.restore_removed_parent(path)? {
                        return Err(skip(e));
                    }
                    self.backing
                        .create(path, *kind, attrs, *rdev, target)
                        .map_err(skip)?;
                }
                {
                    let mut st = self.state();
                    if *kind == crate::net::wire::NodeKind::Dir {
                        super::core::note_dir_present(&mut st, path);
                    }
                    self.displace_last_link(&mut st, path);
                    st.index.insert(path, *id);
                }
                self.cv.notify_all();
                Ok(true)
            }
            Entry::Link { id, existing, path } => {
                let Some(src) = self.local_path(Some(*id), existing) else {
                    return Err(skip(io::Error::from(io::ErrorKind::NotFound)));
                };
                let here = self.state().index.get(path);
                if here == Some(*id) {
                    return Ok(false);
                }
                let mut path = path.as_slice();
                let lost_to;
                if let Some(k) = here.filter(|k| self.unseen(origin, *k)) {
                    // Issue #54: a late link onto another file: keep both.
                    if self.incoming_wins(*id, k) {
                        self.sideline_as_conflict(k, path)
                            .map_err(ApplyError::Retry)?;
                    } else {
                        lost_to = super::conflict::fileid_conflict_name(path, *id);
                        path = &lost_to;
                    }
                }
                self.backing.link(&src, path).map_err(skip)?;
                {
                    let mut st = self.state();
                    self.displace_last_link(&mut st, path);
                    st.index.insert(path, *id);
                }
                self.cv.notify_all();
                Ok(true)
            }
            Entry::Remove {
                path, dir: true, ..
            } if self.unseen_child(origin, path) => {
                // Issue #56: the directory here gained a child the remover
                // had not seen (made during a handoff gap): it stays, with
                // the child.
                log::warn!(
                    "replication: remove of directory {} from node {origin} was made without a child made here; keeping the directory",
                    String::from_utf8_lossy(path)
                );
                let kept = self.state().index.get(path);
                if let Some(kept) = kept {
                    self.announce_preserved(kept);
                }
                Ok(false)
            }
            Entry::Remove {
                id,
                path,
                dir,
                version,
                lineage,
                last_link,
            } if !(self.preserve_enabled()
                && self.content_decides_remove(*id, path, *dir, *version, *last_link))
                && self.late_at(origin, path) =>
            {
                // Issue #54: the file here was changed after what the
                // remover saw (a handoff gap): the newer change stays.
                log::warn!(
                    "replication: remove of {} from node {origin} was made without the \
                     change here; keeping the file",
                    String::from_utf8_lossy(path)
                );
                let kept = self.state().index.get(path);
                if let Some(kept) = kept {
                    let mismatch = id.is_some_and(|named| named != kept);
                    let is_dir = self.backing.stat(path).is_ok_and(|s| {
                        super::backing::kind_of(&s) == crate::net::wire::NodeKind::Dir
                    });
                    let links = self.state().index.rec(&kept).map_or(0, |r| r.paths.len());
                    if self.preserve_enabled()
                        && !*dir
                        && !is_dir
                        && !mismatch
                        && (*last_link || links <= 1)
                    {
                        let _g = self.hold(kept);
                        let d = super::files::Deletion {
                            version: *version,
                            lineage: lineage.clone(),
                            seen: DEPS.with(|d| d.borrow().clone()),
                        };
                        let previously = self.state().index.kept_after(&kept);
                        self.keep_or_mark(kept, path, d.clone())
                            .map_err(ApplyError::Retry)?;
                        drop(_g);
                        if previously.is_none()
                            || previously.as_ref().map(|p| p.version) != Some(d.version)
                        {
                            self.announce_preserved(kept);
                        }
                    } else {
                        self.announce_preserved(kept);
                    }
                }
                Ok(false)
            }
            Entry::Remove {
                id: Some(id),
                path,
                dir: false,
                version: Some(version),
                lineage,
                last_link,
            } => {
                let _g = self.hold(*id);
                if self.preserve_enabled()
                    && self.content_decides_remove(
                        Some(*id),
                        path,
                        false,
                        Some(*version),
                        *last_link,
                    )
                {
                    let (lv, stamp) = {
                        let st = self.state();
                        let rec = st.index.rec(id).expect("content rule has a live file");
                        (rec.version, rec.stamp)
                    };
                    let d = super::files::Deletion {
                        version: Some(*version),
                        lineage: lineage.clone(),
                        seen: DEPS.with(|d| d.borrow().clone()),
                    };
                    if self.should_restore(*id, &d, lv, stamp) {
                        log::warn!(
                            "replication: remove of {} from node {origin} was made without the change here; keeping the file",
                            String::from_utf8_lossy(path)
                        );
                        let previously = self.state().index.kept_after(id);
                        match self.keep_across_delete(*id, path, d.clone()) {
                            Ok(()) => {}
                            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                                // Keep the content rather than lose it.
                                log::warn!("replication: {e}");
                                self.state().index.mark_kept_after(*id, d.clone());
                            }
                            Err(e) => return Err(ApplyError::Retry(e)),
                        }
                        drop(_g);
                        if previously.as_ref().map(|p| p.version) != Some(d.version) {
                            self.announce_preserved(*id);
                        }
                        return Ok(false);
                    }
                }
                if self.superseded(id, *version) || self.state().index.tombstone(id).is_some() {
                    // Written again here since (or removed already).
                    drop(_g);
                    if self.superseded(id, *version) && self.state().index.rec(id).is_some() {
                        self.announce_preserved(*id);
                    }
                    return Ok(false);
                }
                let decided_by_content = self.preserve_enabled()
                    && self.content_decides_remove(
                        Some(*id),
                        path,
                        false,
                        Some(*version),
                        *last_link,
                    );
                let here = self.state().index.get(path);
                match here {
                    Some(k) if k != *id => {}
                    _ => self.bind(*id, path),
                }
                self.remove_applied(*id, *version, lineage, decided_by_content)
                    .map_err(skip)?;
                Ok(true)
            }
            Entry::Remove {
                id: Some(id),
                path,
                dir: false,
                last_link: true,
                ..
            } => {
                let _g = self.hold(*id);
                self.remove_every_link(*id, path)
            }
            Entry::Remove { id, path, dir, .. } => {
                let known = self.state().index.get(path);
                if let (Some(id), Some(k)) = (id, known) {
                    if *id != k {
                        // The path names another file here now.
                        return Ok(false);
                    }
                }
                let known_id = known;
                let res = self.backing.remove(path, *dir);
                self.invalidate_entry(path);
                let mut st = self.state();
                match res {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(skip(e)),
                }
                if *dir {
                    // Issue #56: remember the removed directory for a child
                    // made inside it during a handoff gap.
                    let did = id.or(known_id).unwrap_or_else(|| FileId::adopted(path));
                    st.removed_dirs.insert(path.clone(), did);
                    st.removed_dirs_changed = true;
                }
                if let Some(gone) = st.index.remove_path(path) {
                    if st.index.rec(&gone).is_none() {
                        st.dirty.forget(gone);
                    }
                }
                Ok(true)
            }
            Entry::Sideline { id, from, to } => {
                // Incoming-loser B4 move. Distinct from Rename (local
                // loser). Skip, do not Retry, when the FileId is not
                // here (its Create may still be in another origin's
                // journal) or when it won the live path `from`.
                let Some(src) = self.local_path(Some(*id), from) else {
                    return Ok(false);
                };
                if src.as_slice() == to.as_slice() {
                    return Ok(false);
                }
                if src.as_slice() == from.as_slice() {
                    let multi = self
                        .state()
                        .index
                        .rec(id)
                        .is_some_and(|r| r.paths.len() > 1);
                    if !multi {
                        // Won here: `from` is the file's only name.
                        return Ok(false);
                    }
                    // Issue #103 (chosen by Claude): with other links,
                    // decide by the same version and FileId comparison
                    // the create conflict uses. If this file won, leave
                    // `from`. If it lost, move `from` to `to`.
                    // If the other file cannot be identified (no
                    // conflict copy of `from`, or more than one other
                    // file), keep the #58 option 2 move, which #101
                    // relies on: move `from` to `to`.
                    if let Some(other) = self.other_file_at_conflict_of(from, *id) {
                        if self.incoming_wins(*id, other) {
                            return Ok(false);
                        }
                    }
                }
                if self.state().index.get(to).is_some_and(|d| d != *id) {
                    return Ok(false);
                }
                let moved = self.backing.stat(&src).ok();
                self.backing.rename(&src, to, 0).map_err(skip)?;
                self.note_moved(&src, moved.as_ref());
                self.invalidate_entry(&src);
                self.invalidate_entry(to);
                let mut st = self.state();
                st.index.rename(&src, to);
                self.cv.notify_all();
                Ok(true)
            }
            Entry::Rename {
                id,
                from,
                to,
                flags,
                replaced: target,
            } => {
                // Follow the FileId: a B4 sideline may have already moved
                // it off `from` (issue #2).
                let Some(src) = self.local_path(*id, from) else {
                    return Ok(false);
                };
                if src.as_slice() == to.as_slice() {
                    return Ok(false);
                }
                let known = *id;
                let dest_id = (*flags & libc::RENAME_EXCHANGE == 0)
                    .then(|| self.state().index.get(to))
                    .flatten();
                // Issue #43: a protocol 9 rename overwrites only the file
                // its origin replaced.
                let strict = target.filter(|_| self.preserve_enabled());
                let mut lost_to: Option<Vec<u8>> = None;
                let mut announce_after: Option<FileId> = None;
                if strict.is_none() {
                    // Completing a diverted Create: dest is a different live
                    // FileId and the source already sits at a conflict-copy
                    // path, so B4-sideline dest instead of burying it.
                    // Normal rename-over still A1-buries after the syscall.
                    if let Some(dest_id) = dest_id {
                        if known != Some(dest_id) && super::conflict::is_conflict_copy_path(&src) {
                            // `dest_id` is a copy: the state lock must not be
                            // held across sideline (it takes the same lock).
                            self.sideline_as_conflict(dest_id, to)
                                .map_err(ApplyError::Retry)?;
                        }
                    }
                }
                // A file no node touched is not indexed, though it has a
                // FileId (adopted from its path). If this node never saw
                // it, record it at `src` before moving it, or the index
                // would not follow it to `to` and a later remove of `to`
                // here would name another FileId (issue #48). As for Attr
                // and Remove: bind only when the id has no record.
                if let Some(id) = known {
                    let st = self.state();
                    let unindexed = st.index.get(&src).is_none() && !st.index.has_record(&id);
                    drop(st);
                    if unindexed && self.backing.exists(&src) {
                        self.bind(id, &src);
                    }
                }
                // Issue #54: `to` holds another file whose last change the
                // rename's writer had not applied (a handoff gap): it was
                // not replacing that file. The newer of the two stays at
                // `to`, the other goes to its conflict name.
                if let Some(want) = strict.filter(|_| *flags & libc::RENAME_EXCHANGE == 0) {
                    let id = known.unwrap_or_else(|| FileId::adopted(&src));
                    let dest =
                        dest_id.or_else(|| self.backing.exists(to).then(|| FileId::adopted(to)));
                    if let Some(dest_id) = dest.filter(|d| *d != id) {
                        let expected = want == crate::net::wire::Replaced::File(dest_id);
                        let late = expected && self.unseen(origin, dest_id);
                        if !expected || late {
                            let keep_dest = !expected || self.incoming_wins(id, dest_id);
                            let aside = if keep_dest {
                                self.set_aside_local(dest_id, to)
                            } else {
                                Err(io::Error::other("incoming file loses"))
                            };
                            match aside {
                                Ok(_) => self.announce_preserved(dest_id),
                                Err(e) if keep_dest && e.kind() != io::ErrorKind::AlreadyExists => {
                                    return Err(ApplyError::Retry(e));
                                }
                                Err(_) => {
                                    let name = super::conflict::fileid_conflict_name(to, id);
                                    if self.backing.exists(&name)
                                        || self.state().index.get(&name).is_some()
                                    {
                                        return Err(skip(io::Error::new(
                                            io::ErrorKind::AlreadyExists,
                                            "no free conflict name for a rename conflict",
                                        )));
                                    }
                                    if self.backing.stat(&src).is_ok_and(|st| {
                                        super::backing::kind_of(&st)
                                            == crate::net::wire::NodeKind::Dir
                                    }) {
                                        self.redirect(origin, id, to, &name);
                                    }
                                    if self.state().index.get(&src).is_none() {
                                        self.state().index.insert(&src, id);
                                    }
                                    lost_to = Some(name);
                                    announce_after = Some(id);
                                }
                            }
                            log::warn!(
                                "replication: rename of {id} from node {origin} onto {} meets a file it did not replace or had not seen; keeping both",
                                String::from_utf8_lossy(to)
                            );
                        }
                    }
                } else {
                    if let Some(dest_id) = dest_id {
                        // A file no node touched has no id in the entry: it
                        // is the one adopted from its path.
                        let id = known.unwrap_or_else(|| self.id_for(&src));
                        if dest_id != id && self.unseen(origin, dest_id) {
                            if known.is_none() && self.state().index.get(&src).is_none() {
                                self.bind(id, &src);
                            }
                            if self.incoming_wins(id, dest_id) {
                                self.sideline_as_conflict(dest_id, to)
                                    .map_err(ApplyError::Retry)?;
                            } else {
                                let name = super::conflict::fileid_conflict_name(to, id);
                                if self.backing.stat(&src).is_ok_and(|st| {
                                    super::backing::kind_of(&st) == crate::net::wire::NodeKind::Dir
                                }) {
                                    self.redirect(origin, id, to, &name);
                                }
                                lost_to = Some(name);
                            }
                            log::warn!(
                                "replication: rename of {id} from node {origin} onto {} meets a \
                                 file it was made without; keeping both",
                                String::from_utf8_lossy(to)
                            );
                        }
                    }
                }
                let to = lost_to.as_ref().unwrap_or(to);
                let (moved, replaced) = (self.backing.stat(&src).ok(), self.backing.stat(to).ok());
                let moved_dir = moved
                    .as_ref()
                    .is_some_and(|s| super::backing::kind_of(s) == crate::net::wire::NodeKind::Dir);
                let mut renamed = self.backing.rename(&src, to, *flags);
                // Issue #106: the destination's parent directory was
                // removed here, and this rename into it was made during a
                // handoff gap: make the directory again, then rename.
                if let Err(e) = &renamed {
                    if e.kind() == io::ErrorKind::NotFound
                        && self.backing.exists(&src)
                        && self.restore_removed_parent(to)?
                    {
                        renamed = self.backing.rename(&src, to, *flags);
                    }
                }
                if let Err(e) = renamed {
                    // The FileId is indexed here but its file is missing
                    // (a stale record): the move cannot happen, but the
                    // record can still be moved to `to`, so a later Data
                    // for it copies there. Only if `to` is free (issue #2,
                    // 0x4 r1).
                    let stale = known.filter(|id| {
                        let st = self.state();
                        st.index.has_record(id) && st.index.tombstone(id).is_none()
                    });
                    if let (true, Some(id)) = (
                        e.kind() == io::ErrorKind::NotFound
                            && *flags & libc::RENAME_EXCHANGE == 0
                            && !self.backing.exists(&src),
                        stale,
                    ) {
                        let indexed = self.state().index.get(to);
                        let taken = indexed.is_some_and(|k| k != id)
                            || (indexed.is_none() && self.backing.exists(to));
                        if taken {
                            log::info!(
                                "replication: not moving the record of {id}: {} is another file here",
                                String::from_utf8_lossy(to)
                            );
                        } else {
                            self.state().index.rename(&src, to);
                            log::info!(
                                "replication: {} of {id} is missing here; its record now names {}",
                                String::from_utf8_lossy(&src),
                                String::from_utf8_lossy(to)
                            );
                            self.cv.notify_all();
                            return Ok(true);
                        }
                    }
                    return Err(skip(e));
                }
                // The kernel may still reach both files under their old
                // names; every open, unlink or rename there gets ESTALE until
                // inval_entry finishes (#8).
                self.note_moved(&src, moved.as_ref());
                self.note_moved(to, replaced.as_ref());
                self.invalidate_entry(&src);
                self.invalidate_entry(to);
                let mut st = self.state();
                // Issue #105: remember where a renamed directory went.
                if moved_dir && *flags & libc::RENAME_EXCHANGE == 0 {
                    super::core::note_dir_renamed(&mut st, &src, to);
                }
                if *flags & libc::RENAME_EXCHANGE != 0 {
                    st.index.exchange(&src, to);
                } else {
                    // After backing.rename succeeded: dest's last link is
                    // already overwritten on disk. Journal a Remove so a
                    // peer with an earlier Data for that FileId can skip
                    // instead of stalling (issue #2). RENAME_EXCHANGE
                    // keeps both files. displace holds only `&mut State`
                    // (no re-lock). No-op if dest was just sidelined.
                    self.displace_last_link(&mut st, to);
                    let replaced = st.index.get(to);
                    st.index.rename(&src, to);
                    if let Some(r) = replaced.filter(|r| Some(*r) != known) {
                        if st.index.rec(&r).is_none() {
                            st.dirty.forget(r);
                        }
                    }
                }
                drop(st);
                self.cv.notify_all();
                if let Some(kept) = announce_after {
                    self.announce_preserved(kept);
                }
                Ok(true)
            }
            Entry::Attr {
                id,
                path,
                version,
                attrs,
                lineage,
                xattrs,
            } => {
                let _g = self.hold(*id);
                if let Some(won) = self.late_dir_change(
                    origin,
                    *id,
                    path,
                    *version,
                    LateDir::Attrs(attrs, xattrs),
                )? {
                    if !won {
                        return Ok(true);
                    }
                    let Some(p) = self.local_path(Some(*id), path) else {
                        return Ok(false);
                    };
                    self.backing.set_attrs(&p, attrs).map_err(skip)?;
                    if let Some(x) = xattrs {
                        self.backing.replace_xattrs(&p, x).map_err(skip)?;
                    }
                    self.state().index.set_version(*id, *version);
                    self.note_dir_change(*id, super::core::DirChange::Attrs);
                    self.invalidate(&p);
                    return Ok(true);
                }
                if self.superseded(id, *version) {
                    return Ok(false);
                }
                let Some(p) = self.local_path(Some(*id), path) else {
                    return Ok(false);
                };
                if version.seq > 0 && !self.has_base(id, *version, lineage) {
                    // The local content is not what the version changed
                    // the attributes of.
                    self.bind(*id, &p);
                    return self.copy_whole(via, *id, *version, via == origin);
                }
                self.backing.set_attrs(&p, attrs).map_err(skip)?;
                if let Some(x) = xattrs {
                    self.backing.replace_xattrs(&p, x).map_err(skip)?;
                    self.note_dir_change(*id, super::core::DirChange::Attrs);
                }
                if version.seq > 0 {
                    self.record_version(*id, &p, *version, lineage);
                }
                self.invalidate(&p);
                Ok(true)
            }
            Entry::Xattr {
                id,
                path,
                name,
                value,
                version,
                mode_owner,
            } => {
                let Some(p) = self.local_path(Some(*id), path) else {
                    return Ok(false);
                };
                if version.is_none() {
                    // Issue #59: an xattr entry with no version comes from a
                    // protocol-7 old build, or from an old journal record
                    // reread after an upgrade. It is not applied (chosen by
                    // Claude, B). The entry is still marked applied and
                    // acknowledged by the caller.
                    log::warn!(
                        "replication: xattr change of {} ({}) from node {origin} carries no version (made on a protocol-7 node); not applied",
                        String::from_utf8_lossy(&p),
                        String::from_utf8_lossy(name)
                    );
                    return Ok(false);
                }
                let kind = self
                    .backing
                    .stat(&p)
                    .ok()
                    .map(|st| super::backing::kind_of(&st));
                let file = kind == Some(crate::net::wire::NodeKind::File);
                if let Some(v) = version.filter(|_| kind == Some(crate::net::wire::NodeKind::Dir)) {
                    let late = self.late_dir_change(
                        origin,
                        *id,
                        path,
                        v,
                        LateDir::Xattr(name, value, mode_owner),
                    )?;
                    if late == Some(false) {
                        return Ok(true);
                    }
                    if late.is_none() && self.superseded(id, v) {
                        return Ok(false);
                    }
                    self.state().index.set_version(*id, v);
                    self.note_dir_change(
                        *id,
                        super::core::DirChange::Xattr(name.clone(), value.clone()),
                    );
                    if let Some(mo) = mode_owner {
                        self.backing.set_mode_owner(&p, mo).map_err(skip)?;
                        self.invalidate(&p);
                    }
                }
                if let Some(v) = version.filter(|_| file) {
                    if self.unseen(origin, *id) && self.superseded(id, v) {
                        // Issue #54: a late xattr change of a version the
                        // file here has passed without it. Its version
                        // keeps it (with the rest of that version) as a
                        // conflict copy where it was made; it does not
                        // land on the newer file.
                        log::warn!(
                            "replication: xattr change of {} from node {origin} belongs to a \
                             version the file here was written without; not applied",
                            String::from_utf8_lossy(&p)
                        );
                        return Ok(false);
                    }
                }
                self.backing
                    .set_xattr(&p, name, value.as_deref())
                    .map_err(skip)?;
                Ok(true)
            }
            Entry::Data {
                id,
                path,
                version,
                attrs,
                lineage,
                ..
            } if via == origin => self.apply_data(origin, *id, path, *version, attrs, lineage),
            Entry::Data {
                id, path, version, ..
            } => self.apply_data_via(via, *id, path, *version),
            Entry::Preserve(_) => self.apply_preserve(origin, via, entry),
        }
    }

    /// A forwarded `Data` entry: the origin's dirty marks are out of reach,
    /// so the content comes from the relay by hash comparison (the relay
    /// applied the entry, so its copy is at least that version). The
    /// origin drops its marks when this node acknowledges the session's
    /// final entry.
    fn apply_data_via(&self, via: NodeId, id: FileId, hint: &[u8], version: Version) -> Applied {
        let _g = self.hold(id);
        if let Some(r) = self.data_for_deleted(via, id, hint, version, None, &[]) {
            return r;
        }
        if self.superseded(&id, version) {
            return Ok(false);
        }
        let Some(path) = self.local_path(Some(id), hint) else {
            return Ok(false);
        };
        self.bind(id, &path);
        self.copy_whole(via, id, version, false)
    }

    fn apply_data(
        &self,
        origin: NodeId,
        id: FileId,
        hint: &[u8],
        version: Version,
        attrs: &crate::net::wire::Attrs,
        lineage: &[Version],
    ) -> Applied {
        let _g = self.hold(id);
        if let Some(r) = self.data_for_deleted(origin, id, hint, version, Some(attrs), lineage) {
            return r;
        }
        if self.superseded(&id, version) {
            self.discard(origin, id, version);
            return Ok(false);
        }
        let Some(path) = self.local_path(Some(id), hint) else {
            // `hint` is another FileId's here.
            if !self.state().index.has_record(&id) {
                log::info!(
                    "replication: not copying {id} from node {origin}: {} is another file here",
                    String::from_utf8_lossy(hint)
                );
            }
            self.discard(origin, id, version);
            return Ok(false);
        };
        let session_final = self.session_data_is_final(origin, id, version);
        // A FileId this node has no record of (not even a tombstone) has no
        // base, whatever `same_base` says for a missing local version: its
        // dirty blocks cannot be applied to a file that is not here. If its
        // path is free, bind it and copy the whole file. The same holds for
        // a record without a version whose file is missing (a copy that
        // failed after binding), so a retry does not fall back to the dirty
        // pull and skip. If another file is at the path, keep the current
        // behaviour and log (issue #2, 0x5 r3 and 0x6 r1 root f0).
        let unknown_here = {
            let st = self.state();
            st.index.tombstone(&id).is_none()
                && (!st.index.has_record(&id) || st.index.version(&id).is_none_or(|v| v.seq == 0))
        };
        if unknown_here {
            let indexed = self.state().index.get(&path);
            // An unindexed file at the path (a change not recorded here)
            // is another file too.
            let taken = indexed.is_some_and(|k| k != id)
                || (indexed.is_none() && self.backing.exists(&path));
            if taken {
                log::info!(
                    "replication: not copying {id} from node {origin}: {} is another file here",
                    String::from_utf8_lossy(&path)
                );
            } else if !self.backing.exists(&path) {
                self.bind(id, &path);
                let r = self.copy_whole(origin, id, version, true);
                if session_final {
                    self.discard(origin, id, version);
                }
                return r;
            }
        }
        // A record without a tombstone whose file is missing at its
        // indexed path (`path_of`) has no base either, even with a version:
        // the dirty pull would open that missing file and skip. The entry's
        // path (`hint`) is where the origin has it now. If `hint` is free
        // (or already this FileId's), move the record there and copy the
        // whole file; otherwise keep the current behaviour and log (issue
        // #2, 0x4 r1: n3's record at the missing c/f1, Data path f3).
        let stale_record = !unknown_here && {
            let st = self.state();
            st.index.tombstone(&id).is_none()
                && st.index.has_record(&id)
                && st
                    .index
                    .path_of(&id)
                    .is_some_and(|p| !self.backing.exists(p))
        };
        if stale_record {
            let indexed = self.state().index.get(hint);
            let taken = indexed.is_some_and(|k| k != id)
                || (indexed.is_none() && self.backing.exists(hint));
            if taken {
                log::info!(
                    "replication: not copying {id} from node {origin}: {} is another file here",
                    String::from_utf8_lossy(hint)
                );
            } else {
                if path.as_slice() != hint {
                    self.state().index.rename(&path, hint);
                }
                let r = self.copy_whole(origin, id, version, true);
                if session_final {
                    self.discard(origin, id, version);
                }
                return r;
            }
        }
        if !self.has_base(&id, version, lineage) {
            self.bind(id, &path);
            let r = self.copy_whole(origin, id, version, true);
            if session_final {
                // copy_whole uses range pulls, which do not take dirty
                // marks; tell the origin to drop them.
                self.discard(origin, id, version);
            }
            return r;
        }
        if !self.backing.exists(&path) && self.state().index.tombstone(&id).is_some() {
            // Removed here and written again at the origin.
            self.bind(id, &path);
            self.backing
                .create(&path, crate::net::wire::NodeKind::File, attrs, 0, &[])
                .map_err(skip)?;
        }
        let out = match self.backing.open_write(&path) {
            Ok(f) => f,
            Err(e) => {
                self.discard(origin, id, version);
                return Err(skip(e));
            }
        };
        let mut restart = true;
        let size = loop {
            let pulled = self
                .pull(origin, id, PullMode::Dirty { restart }, &out)
                .map_err(ApplyError::Retry)?;
            restart = false;
            if !pulled.found {
                // Not at this source. Another data peer may still have
                // the bytes. Skip only if the origin said the FileId is
                // definitively gone and nobody else has it.
                self.bind(id, &path);
                return self.fetch_elsewhere(origin, id, version, pulled.gone);
            }
            if !pulled.more {
                break pulled.size;
            }
        };
        out.set_len(size).map_err(ApplyError::Retry)?;
        out.sync_all().map_err(ApplyError::Retry)?;
        drop(out);
        self.backing.set_attrs(&path, attrs).map_err(skip)?;
        if session_final {
            // Dirty pull only fetched blocks the origin rewrote. A stale
            // or torn prefix would be recorded as this version unless the
            // whole file is checked (issue #2).
            match self.whole_file_matches(origin, id, &path) {
                Ok(true) => {}
                Ok(false) => {
                    let r = self.copy_whole(origin, id, version, true);
                    self.discard(origin, id, version);
                    return r;
                }
                Err(_) => {
                    // The origin went away after the dirty pull (the
                    // hash RPC fails). Retrying would stall this entry
                    // while the bytes already sit on disk, and peers
                    // that have not seen the Data yet never get it
                    // (`changes_are_forwarded_when_the_origin_is_down`).
                    // Copy from a peer that already has this version;
                    // otherwise keep the dirty-pulled copy.
                    if let Some(r) = self.copy_from_a_peer_with(origin, id, version) {
                        self.discard(origin, id, version);
                        return r;
                    }
                }
            }
        }
        // Invalidate the kernel page cache before recording the new version so
        // wait_invalidated() sees this invalidation once local_version matches (#126).
        self.invalidate(&path);
        self.record_version(id, &path, version, lineage);
        Ok(true)
    }

    /// If a connected data peer other than `skip` already holds at least
    /// `version` of `id`, copy from there. `None` if no such peer is
    /// reachable (the caller keeps its local copy).
    fn copy_from_a_peer_with(&self, skip: NodeId, id: FileId, version: Version) -> Option<Applied> {
        for p in self.data_peers_up() {
            if p == skip {
                continue;
            }
            match self.remote_hashes(p, id) {
                Ok(remote) if remote.version.is_some_and(|v| v >= version) => {
                    return Some(self.copy_whole(p, id, version, false));
                }
                Ok(_) => continue,
                Err(e)
                    if e.kind() == io::ErrorKind::NotFound
                        || e.kind() == io::ErrorKind::WouldBlock =>
                {
                    continue;
                }
                Err(e) => return Some(Err(ApplyError::Retry(e))),
            }
        }
        None
    }

    /// Whether the local bytes at `path` already match `source`'s whole
    /// file for `id` (every block hash, and no extra trailing blocks).
    pub(crate) fn whole_file_matches(
        &self,
        source: NodeId,
        id: FileId,
        path: &[u8],
    ) -> io::Result<bool> {
        let remote = self.remote_hashes(source, id)?;
        if remote.removed {
            return Ok(false);
        }
        let (diff, _) = self.differing(path, &remote)?;
        Ok(diff.is_empty())
    }

    /// The origin (or relay) of this data has no bytes for `id`. Try every
    /// other connected data peer. If none have at least `version`, skip
    /// when a later Remove or newer Data for `id` is already queued, or
    /// when `origin_gone` (the journal origin answered that this FileId
    /// is definitively gone). Otherwise retry, so a transient miss does
    /// not mark the entry applied (issue #2).
    fn fetch_elsewhere(
        &self,
        skip: NodeId,
        id: FileId,
        version: Version,
        origin_gone: bool,
    ) -> Applied {
        for p in self.data_peers_up() {
            if p == skip {
                continue;
            }
            match self.copy_from(id, p, super::fresh::Copy::Relayed) {
                Ok(Some(v)) if v >= version => {
                    log::info!(
                        "replication: {id} version {version:?} was gone at node {skip};                          fetched from node {p}"
                    );
                    return Ok(true);
                }
                Ok(_) => continue,
                Err(e)
                    if e.kind() == io::ErrorKind::NotFound
                        || e.kind() == io::ErrorKind::WouldBlock =>
                {
                    continue;
                }
                Err(e) => return Err(ApplyError::Retry(e)),
            }
        }
        if self.later_replace_known(id, version) {
            return Ok(false);
        }
        if origin_gone {
            log::info!(
                "replication: skipping Data for {id} version {version:?}: the origin                  has no record of it and no connected node has the bytes"
            );
            return Ok(false);
        }
        Err(ApplyError::Retry(io::Error::other(format!(
            "no connected node has version {version:?} of {id}"
        ))))
    }

    /// Whether this Data is the last one we have seen for `id` at
    /// `version` from `origin`. A later same-version Data still queued
    /// means this entry is interim; the dirty-block path applies. The
    /// current entry has already been popped from the inbox.
    fn session_data_is_final(&self, origin: NodeId, id: FileId, version: Version) -> bool {
        let inbox = super::core::lock(&self.inbox);
        !inbox.get(&origin).is_some_and(|ib| {
            ib.queue.values().any(|q| {
                matches!(
                    &q.entry,
                    Entry::Data {
                        id: fid,
                        version: v,
                        ..
                    } if *fid == id && *v == version
                )
            })
        })
    }

    /// A later Remove or a newer Data for `id` is already in the inbox.
    /// The current entry has been popped; anything still queued comes
    /// after it, or is from another origin.
    fn later_replace_known(&self, id: FileId, version: Version) -> bool {
        let inbox = super::core::lock(&self.inbox);
        inbox.values().any(|ib| {
            ib.queue.values().any(|q| match &q.entry {
                Entry::Remove { id: Some(fid), .. } if *fid == id => true,
                Entry::Data {
                    id: fid,
                    version: v,
                    ..
                } if *fid == id && *v > version => true,
                _ => false,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::config::{resolve, Config, Environment, Mode, PartialConfig, Peer};
    use crate::lock::{LockManager, Settings};
    use crate::net::wire::{Attrs, NodeKind};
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

    fn ver(seq: u64) -> Version {
        Version {
            seq,
            node: 1,
            disk: 1,
        }
    }

    /// Applying a peer's Rename over a last link must bury that FileId
    /// and journal a local Remove; otherwise a later Data for it stalls
    /// (issue #2).
    #[test]
    fn apply_rename_over_journals_a_remove_for_the_displaced_file() {
        let h = start();
        let x = FileId([0x11; 16]);
        let y = FileId([0x22; 16]);
        std::fs::write(h.backing.path().join("f"), b"old\n").unwrap();
        std::fs::write(h.backing.path().join("g"), b"new\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", x);
            st.index.take_version(x, ver(1), &[]);
            st.index.insert(b"g", y);
        }
        assert!(
            matches!(
                h.repl.apply(
                    2,
                    2,
                    &Entry::Rename {
                        id: Some(y),
                        from: b"g".to_vec(),
                        to: b"f".to_vec(),
                        flags: 0,
                        replaced: None,
                    },
                ),
                Ok(true)
            ),
            "rename should apply"
        );
        assert_eq!(std::fs::read(h.backing.path().join("f")).unwrap(), b"new\n");
        assert!(!h.backing.path().join("g").exists());
        let st = h.repl.state();
        assert_eq!(st.index.get(b"f"), Some(y));
        assert!(
            st.index.tombstone(&x).is_some(),
            "the displaced FileId must be buried, not dropped"
        );
        assert!(
            st.journal.entries().any(|(_, rec)| {
                matches!(
                    &rec.entry,
                    Entry::Remove { id: Some(id), .. } if *id == x
                )
            }),
            "apply must journal a Remove for the displaced last link"
        );
    }

    /// A versioned Remove is skipped once the FileId is already a
    /// tombstone, so Removes journaled by several nodes for the same
    /// last-link drop stay idempotent (issue #2).
    #[test]
    fn apply_of_duplicate_removes_is_idempotent() {
        let h = start();
        let x = FileId([0x33; 16]);
        let v = ver(2);
        {
            let mut st = h.repl.state();
            st.index.bury(x, v);
        }
        let rem = Entry::Remove {
            id: Some(x),
            path: b"f".to_vec(),
            dir: false,
            version: Some(v),
            lineage: Vec::new(),
            last_link: true,
        };
        assert!(
            matches!(h.repl.apply(2, 2, &rem), Ok(false)),
            "first remove"
        );
        assert!(
            matches!(h.repl.apply(3, 3, &rem), Ok(false)),
            "duplicate remove"
        );
        assert_eq!(h.repl.state().index.tombstone(&x), Some(v));
    }

    fn ver_at(seq: u64, node: u16, disk: u64) -> Version {
        Version { seq, node, disk }
    }

    fn queue_data(h: &Harness, origin: u16, seq: u64, id: FileId, version: Version) {
        use crate::repl::relay::Queued;
        let mut inbox = crate::repl::core::lock(&h.repl.inbox);
        inbox.entry(origin).or_default().insert(
            origin,
            seq,
            Queued {
                deps: Vec::new(),
                entry: Entry::Data {
                    id,
                    path: b"f".to_vec(),
                    version,
                    size: 4,
                    attrs: Attrs::default(),
                    lineage: Vec::new(),
                },
                via: origin,
            },
        );
    }

    fn create_y(y: FileId) -> Entry {
        Entry::Create {
            id: y,
            path: b"f".to_vec(),
            kind: NodeKind::File,
            attrs: Attrs::default(),
            rdev: 0,
            target: Vec::new(),
        }
    }

    /// Kept across a deletion: named from the FileId only (#146 B).
    fn kept_name(id: FileId) -> Vec<u8> {
        super::preserve::kept_conflict_name(b"", id)
    }

    fn conflict(path: &[u8], id: FileId) -> Vec<u8> {
        super::super::conflict::fileid_conflict_name(path, id)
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

    fn journaled_sideline(h: &Harness, id: FileId, from: &[u8], to: &[u8]) -> bool {
        h.repl.state().journal.entries().any(|(_, rec)| {
            matches!(
                &rec.entry,
                Entry::Sideline {
                    id: fid,
                    from: f,
                    to: t,
                } if *fid == id && f == from && t == to
            )
        })
    }

    /// A Create at a path another FileId already has must not Retry just
    /// because the incoming file has no version: an unversioned file
    /// loses to a real Version and is kept under the FileId conflict
    /// name (issue #2).
    #[test]
    fn apply_create_at_a_taken_path_places_an_unversioned_incoming_file_as_a_conflict_copy() {
        let h = start();
        let x = FileId([0x41; 16]);
        let y = FileId([0x42; 16]);
        std::fs::write(h.backing.path().join("f"), b"local\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", x);
            st.index.take_version(x, ver_at(1, 1, 1), &[]);
        }
        assert!(
            matches!(h.repl.apply(2, 2, &create_y(y)), Ok(true)),
            "unversioned incoming must not Retry; it loses to a real Version"
        );
        let name = conflict(b"f", y);
        assert_eq!(h.repl.state().index.get(b"f"), Some(x));
        assert_eq!(h.repl.state().index.get(&name), Some(y));
        assert!(h
            .backing
            .path()
            .join(String::from_utf8_lossy(&name).as_ref())
            .exists());
        assert_eq!(
            std::fs::read(h.backing.path().join("f")).unwrap(),
            b"local\n"
        );
        assert!(
            journaled_sideline(&h, y, b"f", &name),
            "unversioned incoming loser must journal a Sideline"
        );
        assert!(!journaled_rename(&h, y, b"f", &name));
    }

    /// Two FileIds at one path: the greater Version wins the path, and
    /// the loser is kept under a FileId conflict name, same FileId, with
    /// a journaled Rename so peers apply the same path (issue #2).
    #[test]
    fn apply_create_at_a_taken_path_keeps_the_loser_as_a_conflict_copy() {
        let h = start();
        let x = FileId([0x51; 16]);
        let y = FileId([0x52; 16]);
        std::fs::write(h.backing.path().join("f"), b"older\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", x);
            st.index.take_version(x, ver_at(1, 1, 1), &[]);
        }
        queue_data(&h, 2, 2, y, ver_at(2, 2, 2));
        assert!(
            matches!(h.repl.apply(2, 2, &create_y(y)), Ok(true)),
            "incoming greater Version must take the path, not skip"
        );
        let name = conflict(b"f", x);
        let conflict_path = h
            .backing
            .path()
            .join(String::from_utf8_lossy(&name).as_ref());
        assert_eq!(std::fs::read(&conflict_path).unwrap(), b"older\n");
        assert_eq!(h.repl.state().index.get(b"f"), Some(y));
        assert_eq!(h.repl.state().index.get(&name), Some(x));
        assert!(
            journaled_rename(&h, x, b"f", &name),
            "sideline must journal a Rename to the FileId conflict name"
        );
        // Idempotent: a second apply must not Skip or invent another copy.
        assert!(matches!(
            h.repl.apply(2, 2, &create_y(y)),
            Ok(true) | Ok(false)
        ));
        let st = h.repl.state();
        assert_eq!(st.index.get(b"f"), Some(y));
        assert_eq!(st.index.get(&name), Some(x));
        assert!(!h.backing.path().join("f.syncfs-conflict-1-1-1").exists());
        assert!(!h.backing.path().join("f.syncfs-conflict-0-0-0").exists());
    }

    /// The greater Version at the path stays there; the incoming FileId
    /// is created at the FileId conflict name so later Data can find it
    /// (issue #2).
    #[test]
    fn apply_create_at_a_taken_path_sidelines_a_lesser_incoming_file() {
        let h = start();
        let x = FileId([0x61; 16]);
        let y = FileId([0x62; 16]);
        std::fs::write(h.backing.path().join("f"), b"newer\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", x);
            st.index.take_version(x, ver_at(2, 1, 1), &[]);
        }
        queue_data(&h, 2, 2, y, ver_at(1, 2, 2));
        assert!(
            matches!(h.repl.apply(2, 2, &create_y(y)), Ok(true)),
            "local greater Version keeps the path; incoming becomes a conflict copy"
        );
        let name = conflict(b"f", y);
        assert_eq!(
            std::fs::read(h.backing.path().join("f")).unwrap(),
            b"newer\n"
        );
        assert!(h
            .backing
            .path()
            .join(String::from_utf8_lossy(&name).as_ref())
            .exists());
        {
            let st = h.repl.state();
            assert_eq!(st.index.get(b"f"), Some(x));
            assert_eq!(st.index.get(&name), Some(y));
        }
        assert!(
            journaled_sideline(&h, y, b"f", &name),
            "incoming loser must journal a Sideline to the FileId conflict name"
        );
        assert!(
            !journaled_rename(&h, y, b"f", &name),
            "incoming loser must not use Rename (that path is for a local loser)"
        );
        assert!(!h.backing.path().join("f.syncfs-conflict-2-1-2").exists());
    }

    /// An unversioned local file loses to a real incoming Version and is
    /// kept at the FileId conflict name, not …-0-0-0 (issue #2).
    #[test]
    fn apply_create_at_a_taken_path_sidelines_an_unversioned_local_file_by_fileid() {
        let h = start();
        let x = FileId([0x81; 16]);
        let y = FileId([0x82; 16]);
        std::fs::write(h.backing.path().join("f"), b"").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", x);
        }
        queue_data(&h, 2, 2, y, ver_at(1, 2, 2));
        assert!(
            matches!(h.repl.apply(2, 2, &create_y(y)), Ok(true)),
            "unversioned local loses to a real Version"
        );
        let name = conflict(b"f", x);
        assert_eq!(h.repl.state().index.get(b"f"), Some(y));
        assert_eq!(h.repl.state().index.get(&name), Some(x));
        assert!(journaled_rename(&h, x, b"f", &name));
        assert!(!h.backing.path().join("f.syncfs-conflict-0-0-0").exists());
    }

    /// When neither file has a version, the greater FileId wins the path
    /// (issue #2).
    #[test]
    fn apply_create_at_a_taken_path_breaks_an_unversioned_tie_by_fileid() {
        let h = start();
        let x = FileId([0x91; 16]);
        let y = FileId([0x92; 16]);
        std::fs::write(h.backing.path().join("f"), b"x\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", x);
        }
        assert!(
            matches!(h.repl.apply(2, 2, &create_y(y)), Ok(true)),
            "greater FileId wins when both are unversioned"
        );
        let name = conflict(b"f", x);
        assert_eq!(h.repl.state().index.get(b"f"), Some(y));
        assert_eq!(h.repl.state().index.get(&name), Some(x));
        assert!(journaled_rename(&h, x, b"f", &name));
    }

    /// A peer applying the journaled sideline Rename must move the same
    /// FileId to the FileId conflict name (issue #2). The winner `y` holds
    /// the live path `f` here, as it does once its Create has arrived: with
    /// `f` free, the placement loop (woken by the apply) would move the
    /// loser straight back to it, which made this test flaky (issue #45).
    /// The loser is still indexed at its own path, so the apply follows
    /// its FileId to the conflict name.
    #[test]
    fn apply_of_a_sideline_rename_moves_the_loser_to_the_fileid_name() {
        let h = start();
        let (x, y) = (FileId([0xa1; 16]), FileId([0xa2; 16]));
        std::fs::write(h.backing.path().join("f"), b"winner\n").unwrap();
        std::fs::write(h.backing.path().join("loser"), b"loser\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", y);
            st.index.take_version(y, ver_at(1, 3, 3), &[]);
            st.index.insert(b"loser", x);
            st.index.take_version(x, ver_at(1, 1, 1), &[]);
        }
        let name = conflict(b"f", x);
        assert!(matches!(
            h.repl.apply(
                2,
                2,
                &Entry::Rename {
                    id: Some(x),
                    from: b"f".to_vec(),
                    to: name.clone(),
                    flags: 0,
                    replaced: None,
                },
            ),
            Ok(true)
        ));
        assert_eq!(
            std::fs::read(
                h.backing
                    .path()
                    .join(String::from_utf8_lossy(&name).as_ref())
            )
            .unwrap(),
            b"loser\n"
        );
        assert!(!h.backing.path().join("loser").exists());
        assert_eq!(
            std::fs::read(h.backing.path().join("f")).unwrap(),
            b"winner\n"
        );
        let st = h.repl.state();
        assert_eq!(st.index.get(b"loser"), None);
        assert_eq!(st.index.get(b"f"), Some(y));
        assert_eq!(st.index.get(&name), Some(x));
    }

    /// Issue #48. A peer renamed `g` over `f`; here neither file was ever
    /// touched, so neither is indexed, and their FileIds are the ones every
    /// node adopts from the path. The apply moves the bytes but must also
    /// leave the renamed file indexed at `f` under the FileId of `g`, or a
    /// later Remove of `f` from here names a FileId the peer does not have
    /// there and is skipped (the flaky cluster test of #48).
    #[test]
    fn apply_of_a_rename_of_an_unindexed_file_records_its_fileid_at_the_new_path() {
        let h = start();
        let g = FileId::adopted(b"g");
        std::fs::write(h.backing.path().join("f"), b"initial\n").unwrap();
        std::fs::write(h.backing.path().join("g"), b"renamed\n").unwrap();
        assert!(matches!(
            h.repl.apply(
                2,
                2,
                &Entry::Rename {
                    id: Some(g),
                    from: b"g".to_vec(),
                    to: b"f".to_vec(),
                    flags: 0,
                    replaced: None,
                },
            ),
            Ok(true)
        ));
        assert_eq!(
            std::fs::read(h.backing.path().join("f")).unwrap(),
            b"renamed\n"
        );
        assert!(!h.backing.path().join("g").exists());
        let st = h.repl.state();
        assert_eq!(st.index.get(b"f"), Some(g), "f is the file that was g");
        assert_eq!(st.index.get(b"g"), None);
    }

    /// 0x5 r1 shape: the incoming FileId lost on one node and a Sideline
    /// was journaled, but on this peer it occupies the live path (it won
    /// here). Apply must leave it at `from` (issue #2).
    #[test]
    fn apply_of_a_sideline_keeps_the_file_at_the_live_path_where_it_won() {
        let h = start();
        let y = FileId([0xa2; 16]);
        std::fs::write(h.backing.path().join("f"), b"winner\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", y);
            st.index.take_version(y, ver_at(1, 3, 3), &[]);
        }
        let name = conflict(b"f", y);
        assert!(
            matches!(
                h.repl.apply(
                    2,
                    2,
                    &Entry::Sideline {
                        id: y,
                        from: b"f".to_vec(),
                        to: name.clone(),
                    },
                ),
                Ok(false)
            ),
            "Sideline must not move a FileId that won the live path"
        );
        assert_eq!(
            std::fs::read(h.backing.path().join("f")).unwrap(),
            b"winner\n"
        );
        assert!(!h
            .backing
            .path()
            .join(String::from_utf8_lossy(&name).as_ref())
            .exists());
        let st = h.repl.state();
        assert_eq!(st.index.get(b"f"), Some(y));
        assert_eq!(st.index.get(&name), None);
    }

    /// 0x1 shape: the loser sits at a nested conflict-copy path on this
    /// peer, not at the live path and not at the canonical FileId name.
    /// Sideline must move it to the FileId-hex name (issue #2).
    #[test]
    fn apply_of_a_sideline_moves_a_nested_loser_to_the_fileid_name() {
        let h = start();
        let x = FileId([0x2f; 16]);
        let y = FileId([0x04; 16]);
        std::fs::create_dir(h.backing.path().join("b")).unwrap();
        std::fs::write(h.backing.path().join("b/f0"), b"live\n").unwrap();
        let x_name = conflict(b"b/f0", x);
        let y_name = conflict(b"b/f0", y);
        let nested = conflict(&x_name, y);
        let nested_path = h
            .backing
            .path()
            .join(String::from_utf8_lossy(&nested).as_ref());
        std::fs::write(&nested_path, b"loser\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"b/f0", FileId([0x3a; 16]));
            st.index.insert(&nested, y);
        }
        assert!(
            matches!(
                h.repl.apply(
                    1,
                    1,
                    &Entry::Sideline {
                        id: y,
                        from: b"b/f0".to_vec(),
                        to: y_name.clone(),
                    },
                ),
                Ok(true)
            ),
            "Sideline must move a loser off a nested conflict path"
        );
        let dest = h
            .backing
            .path()
            .join(String::from_utf8_lossy(&y_name).as_ref());
        assert_eq!(std::fs::read(&dest).unwrap(), b"loser\n");
        assert!(!nested_path.exists());
        let st = h.repl.state();
        assert_eq!(st.index.get(&y_name), Some(y));
        assert_eq!(st.index.get(&nested), None);
        assert_ne!(st.index.get(b"b/f0"), Some(y));
    }

    /// Sideline of a FileId this node does not have must not Retry and
    /// stall later journal entries (the Create may still be in another
    /// origin's journal).
    #[test]
    fn apply_of_a_sideline_for_an_unknown_file_is_skipped() {
        let h = start();
        let y = FileId([0xa3; 16]);
        let name = conflict(b"f", y);
        assert!(
            matches!(
                h.repl.apply(
                    2,
                    2,
                    &Entry::Sideline {
                        id: y,
                        from: b"f".to_vec(),
                        to: name,
                    },
                ),
                Ok(false)
            ),
            "missing FileId must Skip, not Retry"
        );
    }

    /// Directory Create AlreadyExists must Skip (advancing applied) rather
    /// than Retry and stall the journal (issue #2).
    #[test]
    fn apply_create_of_a_directory_at_a_taken_path_is_skipped() {
        let h = start();
        let x = FileId([0xb1; 16]);
        let y = FileId([0xb2; 16]);
        std::fs::create_dir(h.backing.path().join("d")).unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"d", x);
        }
        let entry = Entry::Create {
            id: y,
            path: b"d".to_vec(),
            kind: NodeKind::Dir,
            attrs: Attrs::default(),
            rdev: 0,
            target: Vec::new(),
        };
        assert!(
            matches!(h.repl.apply(2, 2, &entry), Err(ApplyError::Skip(_))),
            "directory AlreadyExists must Skip, not Retry"
        );
        assert_eq!(h.repl.state().index.get(b"d"), Some(x));
        assert!(h.backing.path().join("d").is_dir());
    }

    /// After B4 relocates an incoming Create to a FileId conflict name,
    /// a later journaled Rename still names the original `from`. Apply
    /// must follow `path_of(id)` and complete the move (issue #2).
    #[test]
    fn apply_rename_follows_fileid_when_the_source_was_sidelined() {
        let h = start();
        let winner = FileId([0xc1; 16]);
        let moved = FileId([0xc2; 16]);
        std::fs::create_dir(h.backing.path().join("b")).unwrap();
        std::fs::write(h.backing.path().join("b/f3"), b"winner\n").unwrap();
        let name = conflict(b"b/f3", moved);
        let name_path = h
            .backing
            .path()
            .join(String::from_utf8_lossy(&name).as_ref());
        std::fs::write(&name_path, b"moved\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"b/f3", winner);
            st.index.take_version(winner, ver_at(11, 1, 1), &[]);
            st.index.insert(&name, moved);
            st.index.take_version(moved, ver_at(7, 2, 2), &[]);
        }
        assert!(
            matches!(
                h.repl.apply(
                    2,
                    3,
                    &Entry::Rename {
                        id: Some(moved),
                        from: b"b/f3".to_vec(),
                        to: b"b/f0".to_vec(),
                        flags: 0,
                        replaced: None,
                    },
                ),
                Ok(true)
            ),
            "rename must follow the FileId off the conflict path"
        );
        assert_eq!(
            std::fs::read(h.backing.path().join("b/f0")).unwrap(),
            b"moved\n"
        );
        assert_eq!(
            std::fs::read(h.backing.path().join("b/f3")).unwrap(),
            b"winner\n"
        );
        assert!(!name_path.exists());
        let st = h.repl.state();
        assert_eq!(st.index.get(b"b/f0"), Some(moved));
        assert_eq!(st.index.get(b"b/f3"), Some(winner));
        assert_eq!(st.index.get(&name), None);
    }

    /// Completing a diverted Create (source already at a conflict-copy
    /// path) must B4-sideline a live dest rather than A1-bury it, so
    /// every node keeps the same conflict copy (issue #2).
    #[test]
    fn apply_rename_from_a_conflict_path_sidelines_a_live_dest() {
        let h = start();
        let dest = FileId([0xd1; 16]);
        let winner = FileId([0xd2; 16]);
        let moved = FileId([0xd3; 16]);
        std::fs::create_dir(h.backing.path().join("b")).unwrap();
        std::fs::write(h.backing.path().join("b/f0"), b"other\n").unwrap();
        std::fs::write(h.backing.path().join("b/f3"), b"winner\n").unwrap();
        let src = conflict(b"b/f3", moved);
        let src_path = h
            .backing
            .path()
            .join(String::from_utf8_lossy(&src).as_ref());
        std::fs::write(&src_path, b"moved\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"b/f0", dest);
            st.index.take_version(dest, ver_at(1, 1, 1), &[]);
            st.index.insert(b"b/f3", winner);
            st.index.take_version(winner, ver_at(11, 1, 1), &[]);
            st.index.insert(&src, moved);
            st.index.take_version(moved, ver_at(7, 2, 2), &[]);
        }
        assert!(
            matches!(
                h.repl.apply(
                    2,
                    3,
                    &Entry::Rename {
                        id: Some(moved),
                        from: b"b/f3".to_vec(),
                        to: b"b/f0".to_vec(),
                        flags: 0,
                        replaced: None,
                    },
                ),
                Ok(true)
            ),
            "rename off a conflict path must take dest and keep the displaced file"
        );
        assert_eq!(
            std::fs::read(h.backing.path().join("b/f0")).unwrap(),
            b"moved\n"
        );
        assert_eq!(
            std::fs::read(h.backing.path().join("b/f3")).unwrap(),
            b"winner\n"
        );
        let dest_name = conflict(b"b/f0", dest);
        let dest_path = h
            .backing
            .path()
            .join(String::from_utf8_lossy(&dest_name).as_ref());
        assert_eq!(std::fs::read(&dest_path).unwrap(), b"other\n");
        assert!(!src_path.exists());
        {
            let st = h.repl.state();
            assert_eq!(st.index.get(b"b/f0"), Some(moved));
            assert_eq!(st.index.get(b"b/f3"), Some(winner));
            assert_eq!(st.index.get(&dest_name), Some(dest));
            assert!(
                st.index.tombstone(&dest).is_none(),
                "dest must be sidelined, not buried"
            );
        }
        assert!(
            journaled_rename(&h, dest, b"b/f0", &dest_name),
            "sideline must journal a Rename to the FileId conflict name"
        );
    }

    /// The origin answers gone only when it has no live record of the
    /// FileId (dropped or never known) or only a tombstone, not when a
    /// live record's backing is missing (transient).
    #[test]
    fn pull_is_gone_only_when_the_record_is_absent_or_a_tombstone() {
        let h = start();
        let live = FileId([0xa1; 16]);
        let dropped = FileId([0xa2; 16]);
        let buried = FileId([0xa3; 16]);
        let unknown = FileId([0xa4; 16]);
        std::fs::write(h.backing.path().join("live"), b"x").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"live", live);
            st.index.take_version(live, ver(1), &[]);
            st.index.insert(b"dropped", dropped);
            st.index.take_version(dropped, ver(1), &[]);
            st.index.remove_path(b"dropped");
            st.index.bury(buried, ver(2));
        }
        assert!(!h.repl.pull_is_gone(&live), "a live record is not gone");
        // The backing file was removed but the index still names it.
        std::fs::remove_file(h.backing.path().join("live")).unwrap();
        assert!(
            !h.repl.pull_is_gone(&live),
            "a live record with no backing is transient, not gone"
        );
        assert!(h.repl.pull_is_gone(&dropped), "a dropped record is gone");
        assert!(h.repl.pull_is_gone(&buried), "a tombstone is gone");
        assert!(h.repl.pull_is_gone(&unknown), "an unknown FileId is gone");
    }

    /// A lease lapse keeps the un-journaled begin_change version: an
    /// older waiting peer Data is no longer blocked on locked_here and
    /// is discarded as superseded, while a later Remove applies.
    #[test]
    fn lapsed_session_supersedes_older_peer_data_and_allows_a_newer_remove() {
        let h = start();
        let id = FileId([0x5c; 16]);
        std::fs::write(
            h.backing.path().join("f"),
            b"local
",
        )
        .unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", id);
            st.index.take_version(id, ver(1), &[]);
        }
        h.repl.begin_change(id, ver(2)).unwrap();
        h.repl.session_opened(id);
        let older = Entry::Data {
            id,
            path: b"f".to_vec(),
            version: ver(1),
            size: 4,
            attrs: Attrs::default(),
            lineage: Vec::new(),
        };
        assert!(
            matches!(h.repl.apply(2, 2, &older), Err(ApplyError::Retry(_))),
            "a session still blocks apply"
        );
        h.repl.on_lease_lapsed(id, Some(ver(2)));
        {
            let st = h.repl.state();
            assert!(st.sessions.is_empty(), "the lapsed session is closed");
            assert!(!st.locked_here.contains_key(&id), "locked_here is cleared");
            assert_eq!(st.index.version(&id), Some(ver(2)));
            // on_lease_lapsed notifies the suspect loop, which may already
            // have taken the FileId out of the set (and journaled a resend).
            assert!(
                st.suspects.contains(&id) || st.counters.suspects_resolved > 0,
                "the FileId is marked suspect (or the loop already resolved it)"
            );
            if st.suspects.contains(&id) {
                assert_eq!(
                    st.counters.entries_made, 0,
                    "a lapse itself does not journal Data/Attr"
                );
            }
        }
        assert!(
            matches!(h.repl.apply(2, 2, &older), Ok(false)),
            "older peer Data is superseded and discarded"
        );
        let rem = Entry::Remove {
            id: Some(id),
            path: b"f".to_vec(),
            dir: false,
            version: Some(ver(3)),
            lineage: vec![ver(2)],
            last_link: true,
        };
        assert!(
            matches!(h.repl.apply(2, 2, &rem), Ok(true)),
            "a newer Remove still applies"
        );
        assert!(!h.backing.path().join("f").exists());
        assert!(h.repl.state().index.tombstone(&id).is_some());
    }

    fn locked_here_retry(err: &ApplyError) -> bool {
        matches!(err, ApplyError::Retry(e) if e.to_string().contains("locked here"))
    }

    fn in_sync(repl: &Repl) -> bool {
        let st = repl.state();
        let lagging = st.journal.lag().values().any(|&n| n > 0);
        st.dirty.files() == 0 && !lagging && st.sessions.is_empty()
    }

    /// The 0x2 r1 journal-lag pattern: acquire_content has called
    /// session_opened and is still in ensure_fresh (no begin_change, no
    /// write session) when the lease lapses. After heal, a newer peer
    /// Data must apply; locked_here must not keep it retrying.
    #[test]
    fn lapse_during_ensure_fresh_allows_peer_data_and_in_sync() {
        let h = start();
        let id = FileId([0x60; 16]);
        std::fs::write(h.backing.path().join("f"), b"v1").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", id);
            st.index.take_version(id, ver(1), &[]);
        }
        // acquire_content increments locked_here, then waits in
        // ensure_fresh; begin_change has not run yet.
        h.repl.session_opened(id);
        let newer = Entry::Data {
            id,
            path: b"f".to_vec(),
            version: Version {
                seq: 2,
                node: 2,
                disk: 1,
            },
            size: 3,
            attrs: Attrs::default(),
            lineage: vec![ver(1)],
        };
        assert!(
            matches!(h.repl.apply(2, 2, &newer), Err(e) if locked_here_retry(&e)),
            "ensure_fresh's locked_here still blocks apply"
        );
        // The hold already has a FileId (and maybe a version) when the
        // lease lapses; there is no matching write session.
        h.repl.on_lease_lapsed(id, Some(ver(2)));
        {
            let st = h.repl.state();
            assert!(st.sessions.is_empty(), "no write session was opened");
            assert!(
                !st.locked_here.contains_key(&id),
                "lapse must clear locked_here even without a write session"
            );
            assert!(
                !st.suspects.contains(&id),
                "no write session: do not mark suspect"
            );
        }
        let applied = h.repl.apply(2, 2, &newer);
        assert!(
            !matches!(&applied, Err(e) if locked_here_retry(e)),
            "peer Data must not stay stuck on locked_here after the lapse"
        );
        assert!(in_sync(&h.repl), "in_sync becomes true after the lapse");
        // A later release_ref after drop_held must not underflow.
        h.repl.session_closed(id);
        assert!(
            !h.repl.state().locked_here.contains_key(&id),
            "a later session_closed is a no-op, not an underflow"
        );
        assert!(in_sync(&h.repl));
    }

    /// Lapse decrements locked_here once: it must not drop another
    /// genuine holder's count, and a second close (later release or
    /// settle) must not underflow.
    #[test]
    fn lapse_does_not_underflow_or_clear_another_holders_locked_here() {
        let h = start();
        let id = FileId([0x61; 16]);
        std::fs::write(h.backing.path().join("f"), b"x").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", id);
            st.index.take_version(id, ver(1), &[]);
        }
        h.repl.session_opened(id);
        h.repl.session_opened(id);
        assert_eq!(h.repl.state().locked_here.get(&id).copied(), Some(2));

        // Version missing (a hold can lapse before one is announced).
        h.repl.on_lease_lapsed(id, None);
        assert_eq!(
            h.repl.state().locked_here.get(&id).copied(),
            Some(1),
            "a live holder's refcount must remain"
        );
        let probe = Entry::Attr {
            id,
            path: b"f".to_vec(),
            version: ver(1),
            attrs: Attrs::default(),
            lineage: Vec::new(),
            xattrs: None,
        };
        assert!(
            matches!(h.repl.apply(2, 2, &probe), Err(e) if locked_here_retry(&e)),
            "the remaining holder still blocks apply"
        );

        // The remaining holder ends; further closes/lapses are no-ops.
        h.repl.session_closed(id);
        assert!(!h.repl.state().locked_here.contains_key(&id));
        h.repl.session_closed(id);
        h.repl.on_lease_lapsed(id, None);
        h.repl.on_lease_lapsed(id, Some(ver(2)));
        assert!(!h.repl.state().locked_here.contains_key(&id));
        assert!(
            !matches!(h.repl.apply(2, 2, &probe), Err(e) if locked_here_retry(&e)),
            "after the last holder ends, apply is not blocked on locked_here"
        );
    }

    fn read(h: &Harness, p: &[u8]) -> Option<Vec<u8>> {
        std::fs::read(h.backing.path().join(String::from_utf8_lossy(p).as_ref())).ok()
    }

    fn put(h: &Harness, p: &[u8], id: FileId, v: Option<Version>, body: &[u8]) {
        let full = h.backing.path().join(String::from_utf8_lossy(p).as_ref());
        std::fs::create_dir_all(full.parent().unwrap()).unwrap();
        std::fs::write(full, body).unwrap();
        let mut st = h.repl.state();
        st.index.insert(p, id);
        if let Some(v) = v {
            st.index.take_version(id, v, &[]);
        }
    }

    /// Stops the harness's background threads (the placement loop among
    /// them) and waits for them to exit, so only the test's own placement
    /// pass touches the files (issue #95). Unlike `shutdown`, replication
    /// is left running afterwards, so a pass still does its work.
    fn stop_background(h: &Harness) {
        use std::sync::atomic::Ordering;
        h.repl.stop.store(true, Ordering::SeqCst);
        h.repl.cv.notify_all();
        let threads = std::mem::take(&mut *crate::repl::core::lock(&h.repl.threads));
        for t in threads {
            let _ = t.join();
        }
        h.repl.stop.store(false, Ordering::SeqCst);
    }

    fn place(h: &Harness) -> crate::repl::place::Pass {
        h.repl.place_winners(&mut std::collections::HashSet::new())
    }

    fn journal_len(h: &Harness) -> usize {
        h.repl.state().journal.entries().count()
    }

    /// 0x2 r2 shape (n1/n2): the FileId that holds the live path on n3
    /// sits only in its FileId conflict copy here, and the live path is
    /// free. The placement pass moves it back, without journaling.
    #[test]
    fn placement_moves_a_conflict_copy_back_to_a_free_live_path() {
        let h = start();
        let x = FileId([0x57; 16]);
        let side = conflict(b"f0", x);
        put(&h, &side, x, Some(ver_at(1, 3, 3)), b"payload\n");
        let before = journal_len(&h);
        place(&h);
        assert_eq!(read(&h, b"f0").as_deref(), Some(&b"payload\n"[..]));
        assert_eq!(read(&h, &side), None);
        let st = h.repl.state();
        assert_eq!(st.index.get(b"f0"), Some(x));
        assert_eq!(st.index.get(&side), None);
        assert_eq!(st.index.version(&x), Some(ver_at(1, 3, 3)));
        drop(st);
        assert_eq!(
            journal_len(&h),
            before,
            "the move is local: nothing journaled"
        );
    }

    /// 0x2 r2 shape (n3): the FileId already holds the live path.
    #[test]
    fn placement_leaves_a_file_that_holds_its_live_path() {
        let h = start();
        stop_background(&h);
        let x = FileId([0x57; 16]);
        put(&h, b"f0", x, Some(ver_at(1, 3, 3)), b"payload\n");
        let pass = place(&h);
        assert_eq!(pass.moved, 0);
        assert_eq!(read(&h, b"f0").as_deref(), Some(&b"payload\n"[..]));
        assert_eq!(h.repl.state().index.get(b"f0"), Some(x));
    }

    /// 0x5 r1 shape (n2/n3): the lesser version holds the live path and
    /// the greater one sits in its FileId conflict copy. The newest takes
    /// the live path and the other goes to its own FileId conflict name,
    /// which is where n1 already has them.
    #[test]
    fn placement_swaps_a_newer_conflict_copy_onto_the_live_path() {
        let h = start();
        stop_background(&h);
        let lesser = FileId([0x2b; 16]);
        let greater = FileId([0x33; 16]);
        let g_side = conflict(b"a/f3", greater);
        let l_side = conflict(b"a/f3", lesser);
        put(&h, b"a/f3", lesser, Some(ver_at(1, 2, 2)), b"lesser\n");
        put(&h, &g_side, greater, Some(ver_at(2, 1, 1)), b"greater\n");
        let before = journal_len(&h);
        place(&h);
        assert_eq!(read(&h, b"a/f3").as_deref(), Some(&b"greater\n"[..]));
        assert_eq!(read(&h, &l_side).as_deref(), Some(&b"lesser\n"[..]));
        assert_eq!(read(&h, &g_side), None);
        let st = h.repl.state();
        assert_eq!(st.index.get(b"a/f3"), Some(greater));
        assert_eq!(st.index.get(&l_side), Some(lesser));
        assert_eq!(st.index.get(&g_side), None);
        assert_eq!(st.index.version(&greater), Some(ver_at(2, 1, 1)));
        assert_eq!(st.index.version(&lesser), Some(ver_at(1, 2, 2)));
        drop(st);
        assert_eq!(
            journal_len(&h),
            before,
            "the swap is local: nothing journaled"
        );
        // n1's placement: already right, and a second pass changes nothing.
        assert_eq!(place(&h), crate::repl::place::Pass::default());
        assert_eq!(read(&h, b"a/f3").as_deref(), Some(&b"greater\n"[..]));
    }

    /// Version order is seq, then node, then disk: a copy with the same
    /// seq and node but a greater disk is newer.
    #[test]
    fn placement_orders_versions_by_disk_last() {
        let h = start();
        let a = FileId([0x41; 16]);
        let b = FileId([0x42; 16]);
        let b_side = conflict(b"f", b);
        put(&h, b"f", a, Some(ver_at(3, 2, 1)), b"a\n");
        put(&h, &b_side, b, Some(ver_at(3, 2, 7)), b"b\n");
        place(&h);
        assert_eq!(h.repl.state().index.get(b"f"), Some(b));
        assert_eq!(h.repl.state().index.get(&conflict(b"f", a)), Some(a));
    }

    /// An unknown version or equal versions: nothing moves.
    #[test]
    fn placement_leaves_unknown_and_equal_versions_alone() {
        let h = start();
        stop_background(&h);
        let live = FileId([0x51; 16]);
        let copy = FileId([0x52; 16]);
        let side = conflict(b"u", copy);
        put(&h, b"u", live, None, b"live\n");
        put(&h, &side, copy, Some(ver_at(9, 1, 1)), b"copy\n");
        let tie_live = FileId([0x61; 16]);
        let tie_copy = FileId([0x62; 16]);
        let tie_side = conflict(b"t", tie_copy);
        put(&h, b"t", tie_live, Some(ver_at(2, 1, 1)), b"live\n");
        put(&h, &tie_side, tie_copy, Some(ver_at(2, 1, 1)), b"copy\n");
        let unknown_copy = FileId([0x71; 16]);
        let unknown_side = conflict(b"n", unknown_copy);
        put(&h, &unknown_side, unknown_copy, None, b"copy\n");
        let pass = place(&h);
        assert_eq!(pass.moved, 0);
        assert_eq!((pass.deferred, pass.waiting), (0, 3));
        let st = h.repl.state();
        assert_eq!(st.index.get(b"u"), Some(live));
        assert_eq!(st.index.get(&side), Some(copy));
        assert_eq!(st.index.get(b"t"), Some(tie_live));
        assert_eq!(st.index.get(&tie_side), Some(tie_copy));
        assert_eq!(st.index.get(b"n"), None);
        assert_eq!(st.index.get(&unknown_side), Some(unknown_copy));
        drop(st);
        assert_eq!(read(&h, b"u").as_deref(), Some(&b"live\n"[..]));
        assert_eq!(read(&h, b"n"), None);
    }

    /// Either file locked here or in a session: skipped, then moved on a
    /// later pass once the lock is gone.
    #[test]
    fn placement_skips_a_locked_pair_and_retries() {
        let h = start();
        stop_background(&h);
        let lesser = FileId([0x81; 16]);
        let greater = FileId([0x82; 16]);
        let g_side = conflict(b"k", greater);
        put(&h, b"k", lesser, Some(ver_at(1, 1, 1)), b"lesser\n");
        put(&h, &g_side, greater, Some(ver_at(5, 1, 1)), b"greater\n");
        h.repl.state().locked_here.insert(lesser, 1);
        let pass = place(&h);
        assert_eq!((pass.moved, pass.deferred), (0, 1));
        assert_eq!(h.repl.state().index.get(b"k"), Some(lesser));
        h.repl.state().locked_here.remove(&lesser);
        h.repl.state().locked_here.insert(greater, 1);
        assert_eq!(place(&h).moved, 0);
        assert_eq!(h.repl.state().index.get(b"k"), Some(lesser));
        h.repl.state().locked_here.remove(&greater);
        place(&h);
        assert_eq!(h.repl.state().index.get(b"k"), Some(greater));
    }

    /// The background loop runs a pass when a namespace entry was applied.
    #[test]
    fn placement_loop_wakes_on_an_applied_namespace_entry() {
        let h = start();
        let lesser = FileId([0x91; 16]);
        let greater = FileId([0x92; 16]);
        let g_side = conflict(b"w", greater);
        put(&h, b"w", lesser, Some(ver_at(1, 1, 1)), b"lesser\n");
        put(&h, &g_side, greater, Some(ver_at(4, 1, 1)), b"greater\n");
        h.repl
            .placement_gen
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        h.repl.cv.notify_all();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while h.repl.state().index.get(b"w") != Some(greater) {
            assert!(
                std::time::Instant::now() < deadline,
                "the loop did not place the newest version"
            );
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert_eq!(read(&h, b"w").as_deref(), Some(&b"greater\n"[..]));
    }

    fn unversioned_remove(id: FileId, path: &[u8], last_link: bool) -> Entry {
        Entry::Remove {
            id: Some(id),
            path: path.to_vec(),
            dir: false,
            version: None,
            lineage: Vec::new(),
            last_link,
        }
    }

    /// 0x5 r3 shape (n3): the FileId lives only in its FileId conflict
    /// copy here; the origin removed its last link at the live path. The
    /// copy goes too, and the record with it.
    #[test]
    fn last_link_remove_follows_the_fileid_into_its_conflict_copy() {
        let h = start();
        let x = FileId([0xfa; 16]);
        let side = conflict(b"a/f3", x);
        put(&h, &side, x, Some(ver_at(4, 3, 3)), b"sidecar\n");
        let applied = h.repl.apply(1, 1, &unversioned_remove(x, b"a/f3", true));
        assert!(matches!(applied, Ok(true)));
        assert_eq!(read(&h, &side), None, "the conflict copy must go");
        let st = h.repl.state();
        assert_eq!(st.index.get(&side), None);
        assert!(st.index.rec(&x).is_none(), "no record is left");
    }

    /// The origin removed the last link at the live path; here the file
    /// also has a FileId conflict copy link: both go. Another FileId at
    /// an unrelated path stays.
    #[test]
    fn last_link_remove_takes_every_path_of_the_fileid() {
        let h = start();
        let x = FileId([0xe1; 16]);
        let other = FileId([0xe2; 16]);
        put(&h, b"f", x, Some(ver_at(2, 1, 1)), b"x\n");
        let side = conflict(b"f", x);
        std::fs::hard_link(
            h.backing.path().join("f"),
            h.backing
                .path()
                .join(String::from_utf8_lossy(&side).as_ref()),
        )
        .unwrap();
        h.repl.state().index.insert(&side, x);
        put(&h, b"g", other, Some(ver_at(1, 1, 1)), b"other\n");
        assert!(matches!(
            h.repl.apply(2, 2, &unversioned_remove(x, b"f", true)),
            Ok(true)
        ));
        assert_eq!(read(&h, b"f"), None);
        assert_eq!(read(&h, &side), None);
        assert_eq!(read(&h, b"g").as_deref(), Some(&b"other\n"[..]));
        let st = h.repl.state();
        assert!(st.index.rec(&x).is_none());
        assert_eq!(st.index.get(b"g"), Some(other));
    }

    /// Removing one of several hard links (not the last): only that path
    /// goes; the other link keeps the file and its record on this peer.
    #[test]
    fn non_last_link_remove_keeps_the_other_links() {
        let h = start();
        let x = FileId([0xd1; 16]);
        put(&h, b"f", x, Some(ver_at(3, 1, 1)), b"shared\n");
        std::fs::hard_link(h.backing.path().join("f"), h.backing.path().join("h")).unwrap();
        h.repl.state().index.insert(b"h", x);
        assert!(matches!(
            h.repl.apply(2, 2, &unversioned_remove(x, b"f", false)),
            Ok(true)
        ));
        assert_eq!(read(&h, b"f"), None);
        assert_eq!(read(&h, b"h").as_deref(), Some(&b"shared\n"[..]));
        let st = h.repl.state();
        assert_eq!(st.index.get(b"h"), Some(x));
        assert_eq!(st.index.version(&x), Some(ver_at(3, 1, 1)));
    }

    /// A last-link Remove whose path names another FileId here leaves
    /// that file alone (it still removes the FileId's own paths).
    #[test]
    fn last_link_remove_leaves_another_file_at_the_path() {
        let h = start();
        let x = FileId([0xc1; 16]);
        let y = FileId([0xc2; 16]);
        let side = conflict(b"f", x);
        put(&h, b"f", y, Some(ver_at(5, 2, 2)), b"winner\n");
        put(&h, &side, x, Some(ver_at(1, 1, 1)), b"loser\n");
        assert!(matches!(
            h.repl.apply(1, 1, &unversioned_remove(x, b"f", true)),
            Ok(true)
        ));
        assert_eq!(read(&h, b"f").as_deref(), Some(&b"winner\n"[..]));
        assert_eq!(read(&h, &side), None);
        assert_eq!(h.repl.state().index.get(b"f"), Some(y));
    }
    fn table_info(h: &Harness, f: FileId) -> crate::net::wire::VersionInfo {
        let t = h.repl.locks.versions();
        let t = crate::repl::core::lock(&t);
        t.get(&f).cloned().unwrap_or_default()
    }

    fn table_holders(h: &Harness, f: FileId, v: Version, holders: &[crate::config::NodeId]) {
        let t = h.repl.locks.versions();
        crate::repl::core::lock(&t).on_holders(f, v, holders);
    }

    /// 0x5 r3 shape (n1/n2): this node (1) has no record of the file but
    /// is still a holder and committed holder of its version. It drops
    /// itself, locally and for the voters, and only itself. Only the end
    /// state is asserted: the background placement pass runs the same
    /// drop and may get there first (issue #83).
    #[test]
    fn a_node_without_a_record_stops_being_a_holder() {
        let h = start();
        let x = FileId([0xfa; 16]);
        let v = ver_at(4, 3, 3);
        table_holders(&h, x, v, &[1, 2, 3]);
        // The background placement pass may run the same drop before this
        // call (issue #83), so only the end state is checked, and this
        // call may find the drop already done.
        let dropped = h.repl.drop_holdings_without_record();
        assert!(dropped <= 1, "dropped {dropped}");
        let i = table_info(&h, x);
        assert_eq!(i.holders, [2, 3]);
        assert_eq!(i.committed_holders, [2, 3]);
        assert_eq!(i.committed, Some(v));
        assert_eq!(h.repl.drop_holdings_without_record(), 0, "done once");
    }

    /// The only holder, or a node that still has a record (a live file or
    /// a tombstone), stays a holder.
    #[test]
    fn a_holder_with_a_record_or_alone_stays() {
        let h = start();
        let alone = FileId([0xa1; 16]);
        table_holders(&h, alone, ver_at(2, 1, 1), &[1]);
        let live = FileId([0xa2; 16]);
        put(&h, b"f", live, Some(ver_at(3, 1, 1)), b"x\n");
        table_holders(&h, live, ver_at(3, 1, 1), &[1, 2]);
        let buried = FileId([0xa3; 16]);
        h.repl.state().index.bury(buried, ver_at(5, 2, 2));
        table_holders(&h, buried, ver_at(5, 2, 2), &[1, 2]);
        assert_eq!(h.repl.drop_holdings_without_record(), 0);
        assert_eq!(table_info(&h, alone).committed_holders, [1]);
        assert_eq!(table_info(&h, live).holders, [1, 2]);
        assert_eq!(table_info(&h, buried).holders, [1, 2]);
    }

    /// After a restart `holders` is empty while `awaiting` is rebuilt: an
    /// acknowledgement must still announce this node (it has the file),
    /// or voters would read the set as this node dropping its copy.
    #[test]
    fn an_ack_after_a_restart_still_announces_this_node() {
        let h = start();
        let x = FileId([0xb1; 16]);
        let v = ver_at(6, 1, 1);
        put(&h, b"f", x, Some(v), b"x\n");
        table_holders(&h, x, v, &[1]);
        h.repl.state().awaiting.insert(1, (x, v));
        h.repl.on_ack(2, 1);
        assert_eq!(table_info(&h, x).holders, [1, 2]);
    }

    fn unknown_data(id: FileId, path: &[u8], seq: u64) -> Entry {
        Entry::Data {
            id,
            path: path.to_vec(),
            version: Version {
                seq,
                node: 3,
                disk: 3,
            },
            size: 25,
            attrs: Attrs::default(),
            lineage: Vec::new(),
        }
    }

    fn skipped_enoent(r: &Applied) -> bool {
        matches!(r, Err(ApplyError::Skip(e)) if e.kind() == io::ErrorKind::NotFound)
    }

    fn show(r: &Applied) -> String {
        match r {
            Ok(b) => format!("Ok({b})"),
            Err(ApplyError::Skip(e)) => format!("Skip({e})"),
            Err(ApplyError::Retry(e)) => format!("Retry({e})"),
        }
    }

    /// 0x5 r3: n1/n2 had no record of the winner 23b4e05b and live b/f3
    /// was free when its Data (seq 1 node 3) arrived. It was skipped with
    /// ENOENT. It must not be skipped: the whole file is copied (here no
    /// peer is connected, so the entry is retried instead).
    #[test]
    fn data_for_an_unknown_file_at_a_free_path_is_not_skipped() {
        let h = start();
        let winner = FileId([0x23; 16]);
        let r = h.repl.apply(3, 3, &unknown_data(winner, b"b/f3", 1));
        assert!(
            !skipped_enoent(&r),
            "Data for a FileId unknown here must not be skipped: {}",
            show(&r)
        );
        assert!(matches!(r, Err(ApplyError::Retry(_))), "{}", show(&r));
    }

    /// 0x6 r1 root f0: same shape at a root path.
    #[test]
    fn data_for_an_unknown_root_file_is_not_skipped() {
        let h = start();
        let f0 = FileId([0xfa; 16]);
        let r = h.repl.apply(2, 2, &unknown_data(f0, b"f0", 1));
        assert!(
            !skipped_enoent(&r),
            "Data for a FileId unknown here must not be skipped: {}",
            show(&r)
        );
    }

    /// A retry after a failed copy has bound the FileId (record without a
    /// version, file still missing): it must still copy the whole file.
    #[test]
    fn retry_after_binding_an_unknown_file_is_not_skipped() {
        let h = start();
        let id = FileId([0x24; 16]);
        h.repl.state().index.insert(b"f", id);
        let r = h.repl.apply(3, 3, &unknown_data(id, b"f", 1));
        assert!(!skipped_enoent(&r), "{}", show(&r));
    }

    /// The path is another FileId's here (indexed): left untouched.
    #[test]
    fn data_for_an_unknown_file_leaves_a_taken_path_untouched() {
        let h = start();
        let other = FileId([0xd3; 16]);
        let unknown = FileId([0x23; 16]);
        std::fs::write(h.backing.path().join("f"), b"other\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", other);
            st.index.take_version(
                other,
                Version {
                    seq: 1,
                    node: 1,
                    disk: 1,
                },
                &[],
            );
        }
        let r = h.repl.apply(3, 3, &unknown_data(unknown, b"f", 1));
        assert!(matches!(r, Ok(false)), "{}", show(&r));
        assert_eq!(
            std::fs::read(h.backing.path().join("f")).unwrap(),
            b"other\n"
        );
        let st = h.repl.state();
        assert_eq!(st.index.get(b"f"), Some(other));
        assert!(!st.index.has_record(&unknown));
    }

    /// An unindexed file sits at the path (not recorded here): left
    /// untouched, current behaviour.
    #[test]
    fn data_for_an_unknown_file_leaves_an_unindexed_file_untouched() {
        let h = start();
        let unknown = FileId([0x25; 16]);
        std::fs::write(h.backing.path().join("g"), b"unrecorded\n").unwrap();
        let r = h.repl.apply(3, 3, &unknown_data(unknown, b"g", 1));
        // No connected node to pull from: retried, not applied.
        assert!(!matches!(r, Ok(true)), "{}", show(&r));
        assert_eq!(
            std::fs::read(h.backing.path().join("g")).unwrap(),
            b"unrecorded\n"
        );
        assert_eq!(h.repl.state().index.get(b"g"), None);
    }

    fn rename_entry(id: FileId, from: &[u8], to: &[u8]) -> Entry {
        Entry::Rename {
            id: Some(id),
            from: from.to_vec(),
            to: to.to_vec(),
            flags: 0,
            replaced: None,
        }
    }

    /// 0x4 r1, option 2: n3 had FileId 61680b0a recorded at c/f1 with no
    /// file there. n2's Rename c/f1 -> f3 (entry 3170) was skipped with
    /// ENOENT and the record stayed at c/f1. The record must move to f3
    /// when f3 is free.
    #[test]
    fn rename_of_a_stale_record_moves_it_to_a_free_path() {
        let h = start();
        let id = FileId([0x61; 16]);
        std::fs::create_dir(h.backing.path().join("c")).unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"c/f1", id);
            st.index.take_version(id, ver(1), &[]);
        }
        let r = h.repl.apply(2, 2, &rename_entry(id, b"c/f1", b"f3"));
        assert!(matches!(r, Ok(true)), "{}", show(&r));
        let st = h.repl.state();
        assert_eq!(
            st.index.path_of(&id).map(<[u8]>::to_vec),
            Some(b"f3".to_vec())
        );
        assert_eq!(st.index.get(b"c/f1"), None);
        assert_eq!(st.index.version(&id), Some(ver(1)));
    }

    /// Option 2 guard: `to` holds another file (here unindexed): the
    /// record stays, current behaviour (skip).
    #[test]
    fn rename_of_a_stale_record_leaves_a_busy_target_untouched() {
        let h = start();
        let id = FileId([0x62; 16]);
        std::fs::create_dir(h.backing.path().join("c")).unwrap();
        std::fs::write(h.backing.path().join("f3"), b"other\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"c/f1", id);
            st.index.take_version(id, ver(1), &[]);
        }
        let r = h.repl.apply(2, 2, &rename_entry(id, b"c/f1", b"f3"));
        assert!(skipped_enoent(&r), "{}", show(&r));
        let st = h.repl.state();
        assert_eq!(
            st.index.path_of(&id).map(<[u8]>::to_vec),
            Some(b"c/f1".to_vec())
        );
        drop(st);
        assert_eq!(
            std::fs::read(h.backing.path().join("f3")).unwrap(),
            b"other\n"
        );
    }

    /// Option 2 guard: the source file exists, but the Rename fails ENOENT
    /// because the target's parent directory is missing: nothing moves.
    #[test]
    fn rename_enoent_with_the_source_present_does_not_move_the_record() {
        let h = start();
        let id = FileId([0x63; 16]);
        put(&h, b"f", id, Some(ver(1)), b"here\n");
        let r = h.repl.apply(2, 2, &rename_entry(id, b"f", b"nodir/g"));
        assert!(skipped_enoent(&r), "{}", show(&r));
        assert_eq!(
            h.repl.state().index.path_of(&id).map(<[u8]>::to_vec),
            Some(b"f".to_vec())
        );
    }

    /// Data entry for `id` at `path` with version seq `seq` node 2 and the
    /// lineage [seq 1 node 3] (the 0x4 r1 shape: n3 had seq 1 node 3).
    fn data_from_node2(id: FileId, path: &[u8], seq: u64) -> Entry {
        Entry::Data {
            id,
            path: path.to_vec(),
            version: Version {
                seq,
                node: 2,
                disk: 2,
            },
            size: 42848,
            attrs: Attrs::default(),
            lineage: vec![Version {
                seq: 1,
                node: 3,
                disk: 3,
            }],
        }
    }

    /// Sets up n3 of 0x4 r1: FileId recorded at c/f1, version seq 1, no
    /// file at c/f1.
    fn stale_record_at_c_f1(h: &Harness, id: FileId) {
        std::fs::create_dir(h.backing.path().join("c")).unwrap();
        let mut st = h.repl.state();
        st.index.insert(b"c/f1", id);
        st.index.take_version(
            id,
            Version {
                seq: 1,
                node: 3,
                disk: 3,
            },
            &[],
        );
    }

    fn index_path(h: &Harness, id: FileId) -> Option<Vec<u8>> {
        h.repl.state().index.path_of(&id).map(<[u8]>::to_vec)
    }

    /// 0x4 r1 reproduction: n2's Rename c/f1 -> f3 (entry 3170) is skipped
    /// on b80c210 but now moves the record; the following Data (path f3,
    /// seq 2 node 2) must then copy the whole file to f3, not be skipped.
    #[test]
    fn stale_record_rename_then_data_copies_to_the_new_path() {
        let h = start();
        let id = FileId([0x61; 16]);
        stale_record_at_c_f1(&h, id);
        let r = h.repl.apply(2, 2, &rename_entry(id, b"c/f1", b"f3"));
        assert!(matches!(r, Ok(true)), "rename: {}", show(&r));
        assert_eq!(index_path(&h, id), Some(b"f3".to_vec()));
        let r = h.repl.apply(2, 2, &data_from_node2(id, b"f3", 2));
        assert!(
            !skipped_enoent(&r),
            "Data after the moved record must not be skipped: {}",
            show(&r)
        );
        // No connected node to copy from here: retried, not skipped.
        assert!(matches!(r, Err(ApplyError::Retry(_))), "{}", show(&r));
        assert_eq!(index_path(&h, id), Some(b"f3".to_vec()));
    }

    /// Option 1 without the Rename: the record is still at the missing
    /// c/f1 when Data with path f3 arrives. If f3 is free, the record
    /// moves to f3 and the whole file is copied there.
    #[test]
    fn data_for_a_stale_record_moves_it_to_the_free_hint() {
        let h = start();
        let id = FileId([0x64; 16]);
        stale_record_at_c_f1(&h, id);
        let r = h.repl.apply(2, 2, &data_from_node2(id, b"f3", 2));
        assert!(!skipped_enoent(&r), "{}", show(&r));
        assert!(matches!(r, Err(ApplyError::Retry(_))), "{}", show(&r));
        assert_eq!(index_path(&h, id), Some(b"f3".to_vec()));
        assert_eq!(h.repl.state().index.get(b"c/f1"), None);
    }

    /// Option 1 guard: the hint path holds another file (unindexed): the
    /// record stays at c/f1 and the file at the hint is untouched.
    #[test]
    fn data_for_a_stale_record_leaves_a_busy_hint_untouched() {
        let h = start();
        let id = FileId([0x65; 16]);
        stale_record_at_c_f1(&h, id);
        std::fs::write(h.backing.path().join("f3"), b"other\n").unwrap();
        let r = h.repl.apply(2, 2, &data_from_node2(id, b"f3", 2));
        assert!(!matches!(r, Ok(true)), "{}", show(&r));
        assert_eq!(index_path(&h, id), Some(b"c/f1".to_vec()));
        assert_eq!(
            std::fs::read(h.backing.path().join("f3")).unwrap(),
            b"other\n"
        );
    }

    /// Issue #70: `repl_late_version_wait` is how long a late create whose
    /// file has no version yet is retried before the conflict is decided.
    /// With 0 it is decided at once.
    #[test]
    fn zero_late_version_wait_decides_at_once() {
        for (wait, decides_at_once) in [("0s", true), ("2s", false)] {
            let state = tempfile::tempdir().unwrap();
            let backing = tempfile::tempdir().unwrap();
            // Single node: its only peer is itself, so the network never
            // binds a listen port (#97). The config still needs a valid one.
            let port = 1;
            let mut cfg = cfg(port, state.path());
            cfg.repl_late_version_wait = wait.parse().unwrap();
            let store = Store::open(state.path()).unwrap();
            let flusher = Flusher::new(Arc::new(store));
            let net = Network::start(&cfg).unwrap();
            let locks = LockManager::start(Settings::from_config(&cfg), net.clone());
            let repl = Arc::new(
                Repl::start(
                    &cfg,
                    backing.path(),
                    1,
                    Arc::clone(&flusher),
                    net.clone(),
                    locks.clone(),
                    None,
                )
                .unwrap(),
            );
            let local = FileId([0x31; 16]);
            let incoming = FileId([0x32; 16]);
            std::fs::write(backing.path().join("g"), b"local\n").unwrap();
            {
                let mut st = repl.state();
                st.index.insert(b"g", local);
                // Made here by node 1 as its entry 5.
                st.index.set_stamp(local, 1, 5);
            }
            let create = Entry::Create {
                id: incoming,
                path: b"g".to_vec(),
                kind: crate::net::wire::NodeKind::File,
                attrs: Attrs::default(),
                rdev: 0,
                target: Vec::new(),
            };
            // From node 2, which had not seen node 1's entry 5.
            let r = repl.apply_with_deps(2, 2, &[], &create);
            if decides_at_once {
                assert!(
                    !matches!(&r, Err(ApplyError::Retry(e)) if e.to_string().contains("late create")),
                    "wait {wait}"
                );
            } else {
                assert!(
                    matches!(&r, Err(ApplyError::Retry(e)) if e.to_string().contains("late create")),
                    "wait {wait}"
                );
            }
        }
    }
    /// Issue #59: an xattr entry with no version (from a protocol-7 old
    /// build, or an old journal record reread after an upgrade) is not
    /// applied to a file or a directory. A versioned one still is.
    #[test]
    fn unversioned_xattr_entries_are_not_applied() {
        let h = start();
        let f = FileId([0x71; 16]);
        let d = FileId([0x72; 16]);
        std::fs::write(h.backing.path().join("f"), b"f\n").unwrap();
        std::fs::create_dir(h.backing.path().join("d")).unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"f", f);
            st.index.insert(b"d", d);
        }
        let xattr = |id, path: &[u8], value: &[u8], version| Entry::Xattr {
            id,
            path: path.to_vec(),
            name: b"user.old".to_vec(),
            value: Some(value.to_vec()),
            version,
            mode_owner: None,
        };
        let get = |p: &str| h.repl.backing.xattrs(p.as_bytes()).unwrap();
        let rf = h.repl.apply(2, 2, &xattr(f, b"f", b"1", None));
        let rd = h.repl.apply(2, 2, &xattr(d, b"d", b"2", None));
        assert!(rf.is_ok(), "{}", show(&rf));
        assert!(rd.is_ok(), "{}", show(&rd));
        assert_eq!(get("f"), vec![], "unversioned file xattr applied");
        assert_eq!(get("d"), vec![], "unversioned directory xattr applied");
        // Versioned xattr entries (protocol 8) still apply.
        assert!(matches!(
            h.repl.apply(2, 2, &xattr(f, b"f", b"3", Some(ver(1)))),
            Ok(true)
        ));
        assert!(matches!(
            h.repl.apply(2, 2, &xattr(d, b"d", b"4", Some(ver(1)))),
            Ok(true)
        ));
        assert_eq!(get("f"), vec![(b"user.old".to_vec(), b"3".to_vec())]);
        assert_eq!(get("d"), vec![(b"user.old".to_vec(), b"4".to_vec())]);
    }

    /// Issue #58: a peer's rename of one hard link (h -> h2 of the
    /// file also named a) must move h, not the file's other link.
    #[test]
    fn rename_of_one_hard_link_moves_that_link() {
        let h = start();
        let id = FileId([0x58; 16]);
        let b = h.backing.path();
        std::fs::write(b.join("a"), b"one\n").unwrap();
        std::fs::hard_link(b.join("a"), b.join("h")).unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"a", id);
            st.index.insert(b"h", id);
        }
        let r = h.repl.apply(
            2,
            2,
            &Entry::Rename {
                id: Some(id),
                from: b"h".to_vec(),
                to: b"h2".to_vec(),
                flags: 0,
                replaced: None,
            },
        );
        assert!(r.is_ok(), "{}", show(&r));
        let mut names: Vec<String> = std::fs::read_dir(b)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n != ".syncfs")
            .collect();
        names.sort();
        let indexed: Vec<Vec<u8>> = [b"a".as_slice(), b"h", b"h2"]
            .iter()
            .filter(|p| h.repl.state().index.get(p) == Some(id))
            .map(|p| p.to_vec())
            .collect();
        assert_eq!(
            names,
            vec!["a".to_string(), "h2".to_string()],
            "backing names"
        );
        assert_eq!(
            indexed,
            vec![b"a".to_vec(), b"h2".to_vec()],
            "indexed names"
        );
    }

    fn names_in(b: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(b)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n != ".syncfs")
            .collect();
        // The kept-copy folder is listed by its entries
        // (.syncfs-conflicts/<file id hex>), not as itself.
        if let Some(i) = names.iter().position(|n| n == ".syncfs-conflicts") {
            names.remove(i);
            if let Ok(rd) = std::fs::read_dir(b.join(".syncfs-conflicts")) {
                for e in rd.flatten() {
                    names.push(format!(
                        ".syncfs-conflicts/{}",
                        e.file_name().to_string_lossy()
                    ));
                }
            }
        }
        names.sort();
        names
    }

    fn s(p: &[u8]) -> String {
        String::from_utf8_lossy(p).into_owned()
    }

    /// Issue #58 fallback: the rename's source no longer names the file
    /// here (a sideline moved it to its conflict name). The rename still
    /// follows the file id to where it is now.
    #[test]
    fn rename_follows_the_file_id_when_from_no_longer_names_it() {
        let h = start();
        let id = FileId([0x5a; 16]);
        let b = h.backing.path();
        let c = conflict(b"g", id);
        std::fs::write(b.join(s(&c)), b"moved\n").unwrap();
        h.repl.state().index.insert(&c, id);
        let r = h.repl.apply(
            2,
            2,
            &Entry::Rename {
                id: Some(id),
                from: b"g".to_vec(),
                to: b"g2".to_vec(),
                flags: 0,
                replaced: None,
            },
        );
        assert!(r.is_ok(), "{}", show(&r));
        assert_eq!(names_in(b), vec!["g2".to_string()]);
        assert_eq!(std::fs::read(b.join("g2")).unwrap(), b"moved\n");
        assert_eq!(h.repl.state().index.get(b"g2"), Some(id));
    }

    /// Issue #101: a sideline of one link (h) of a file that also has
    /// the link a moves h to the conflict name and keeps a.
    #[test]
    fn sideline_of_one_hard_link_moves_that_link() {
        let h = start();
        let id = FileId([0x59; 16]);
        let b = h.backing.path();
        std::fs::write(b.join("a"), b"one\n").unwrap();
        std::fs::hard_link(b.join("a"), b.join("h")).unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"a", id);
            st.index.insert(b"h", id);
        }
        let name = conflict(b"h", id);
        let r = h.repl.apply(
            2,
            2,
            &Entry::Sideline {
                id,
                from: b"h".to_vec(),
                to: name.clone(),
            },
        );
        assert!(r.is_ok(), "{}", show(&r));
        let mut want = vec!["a".to_string(), s(&name)];
        want.sort();
        assert_eq!(names_in(b), want, "h moved to the conflict name, a kept");
        let st = h.repl.state();
        assert_eq!(st.index.get(b"a"), Some(id));
        assert_eq!(st.index.get(b"h"), None);
        assert_eq!(st.index.get(&name), Some(id));
    }

    /// Issue #103 (chosen by Claude): when the file has another link and
    /// won the live path here, a sideline leaves the source in place.
    /// This used to record the #58 option 2 rare case, which moved it.
    #[test]
    fn sideline_moves_from_when_the_winner_here_has_another_link() {
        let h = start();
        let id = FileId([0x5b; 16]);
        let b = h.backing.path();
        std::fs::write(b.join("a"), b"winner\n").unwrap();
        std::fs::hard_link(b.join("a"), b.join("h")).unwrap();
        let other = FileId([0x6c; 16]);
        let other_name = conflict(b"h", other);
        std::fs::write(b.join(s(&other_name)), b"other\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"a", id);
            st.index.insert(b"h", id);
            st.index.take_version(id, ver_at(5, 1, 1), &[]);
            st.index.insert(&other_name, other);
            st.index.take_version(other, ver_at(1, 2, 2), &[]);
        }
        let name = conflict(b"h", id);
        let r = h.repl.apply(
            2,
            2,
            &Entry::Sideline {
                id,
                from: b"h".to_vec(),
                to: name.clone(),
            },
        );
        assert!(r.is_ok(), "{}", show(&r));
        assert!(b.join("a").exists());
        assert!(b.join("h").exists(), "winner with another link stays at h");
        assert!(!b.join(s(&name)).exists());
    }
    /// Issue #103: a file with another hard link that won the live path
    /// here must stay at that path when a peer's sideline names it.
    /// Today the sideline moves it to the conflict name because the file
    /// has another link (issue #58, sideline option 2).
    #[test]
    fn sideline_keeps_a_winning_hard_linked_file_at_the_live_path() {
        let h = start();
        let id = FileId([0x5b; 16]);
        let b = h.backing.path();
        std::fs::write(b.join("a"), b"winner\n").unwrap();
        std::fs::hard_link(b.join("a"), b.join("h")).unwrap();
        let other = FileId([0x6c; 16]);
        let other_name = conflict(b"h", other);
        std::fs::write(b.join(s(&other_name)), b"other\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"a", id);
            st.index.insert(b"h", id);
            st.index.take_version(id, ver_at(5, 1, 1), &[]);
            st.index.insert(&other_name, other);
            st.index.take_version(other, ver_at(1, 2, 2), &[]);
        }
        let name = conflict(b"h", id);
        let r = h.repl.apply(
            2,
            2,
            &Entry::Sideline {
                id,
                from: b"h".to_vec(),
                to: name.clone(),
            },
        );
        assert!(r.is_ok(), "{}", show(&r));
        assert!(b.join("h").exists(), "h should stay: the file won here");
        assert!(b.join("a").exists());
        assert!(
            !b.join(s(&name)).exists(),
            "h was moved to the conflict name"
        );
    }

    /// Issue #103: a losing file that still sits at `from` and has another
    /// hard link is still moved to the conflict name.
    #[test]
    fn sideline_moves_a_losing_hard_linked_file_off_the_live_path() {
        let h = start();
        let id = FileId([0x5b; 16]);
        let b = h.backing.path();
        std::fs::write(b.join("a"), b"loser\n").unwrap();
        std::fs::hard_link(b.join("a"), b.join("h")).unwrap();
        let other = FileId([0x6c; 16]);
        let other_name = conflict(b"h", other);
        std::fs::write(b.join(s(&other_name)), b"other\n").unwrap();
        {
            let mut st = h.repl.state();
            st.index.insert(b"a", id);
            st.index.insert(b"h", id);
            st.index.take_version(id, ver_at(1, 1, 1), &[]);
            st.index.insert(&other_name, other);
            st.index.take_version(other, ver_at(5, 2, 2), &[]);
        }
        let name = conflict(b"h", id);
        let r = h.repl.apply(
            2,
            2,
            &Entry::Sideline {
                id,
                from: b"h".to_vec(),
                to: name.clone(),
            },
        );
        assert!(matches!(r, Ok(true)), "{}", show(&r));
        assert!(b.join("a").exists(), "the other link stays");
        assert!(!b.join("h").exists(), "losing link is moved off h");
        assert!(b.join(s(&name)).exists());
    }
    /// Issue #43: two replicas start with the same two files at f, but
    /// only one has run its local placement pass when a rename-over
    /// arrives. The same Remove and Rename must leave both trees equal.
    #[test]
    fn rename_over_converges_whichever_replica_placed_the_conflict_first() {
        let x = FileId([0x41; 16]);
        let y = FileId([0x42; 16]);
        let z = FileId([0x43; 16]);
        let tree = |h: &Harness| -> std::collections::BTreeMap<String, String> {
            names_in(h.backing.path())
                .into_iter()
                .map(|n| {
                    let body = std::fs::read_to_string(h.backing.path().join(&n)).unwrap();
                    (n, body)
                })
                .collect()
        };
        let run = |placed_first: bool| {
            let h = start43(9);
            put(&h, b"f", x, Some(ver(1)), b"older file\n");
            put(&h, &conflict(b"f", y), y, Some(ver(2)), b"newer file\n");
            put(&h, b"src", z, Some(ver(3)), b"replacement\n");
            if placed_first {
                place(&h);
                assert_eq!(read(&h, b"f").as_deref(), Some(b"newer file\n".as_slice()));
            }
            // The origin had already placed Y at f and replaced it with Z:
            // it journals the displaced file's Remove, then the Rename.
            let remove = Entry::Remove {
                id: Some(y),
                path: b"f".to_vec(),
                dir: false,
                version: Some(ver(2)),
                lineage: Vec::new(),
                last_link: true,
            };
            let r = h.repl.apply(2, 2, &remove);
            assert!(r.is_ok(), "{}", show(&r));
            let r = h.repl.apply(
                2,
                2,
                &Entry::Rename {
                    id: Some(z),
                    from: b"src".to_vec(),
                    to: b"f".to_vec(),
                    flags: 0,
                    replaced: Some(crate::net::wire::Replaced::File(y)),
                },
            );
            assert!(r.is_ok(), "{}", show(&r));
            h
        };
        let (left, right) = (run(true), run(false));
        for e in preserved43(&left) {
            ok43(right.repl.apply(2, 2, &e));
        }
        for e in preserved43(&right) {
            ok43(left.repl.apply(3, 3, &e));
        }
        place(&left);
        place(&right);
        let placed = tree(&left);
        let not_placed = tree(&right);
        assert_eq!(
            placed, not_placed,
            "issue #43: replicas applying the same entries diverged"
        );
    }
    // ---- Issue #43: protocol 9 rename targets and Preserve ----

    const X43: FileId = FileId([0x41; 16]);
    const Y43: FileId = FileId([0x42; 16]);
    const Z43: FileId = FileId([0x43; 16]);

    fn start43(protocol: u16) -> Harness {
        let h = start();
        stop_background(&h);
        h.net.set_protocol_for_test(protocol);
        h
    }

    fn journals43(h: &Harness) -> Vec<Entry> {
        h.repl
            .state()
            .journal
            .entries()
            .map(|(_, r)| r.entry.clone())
            .collect()
    }

    fn preserved43(h: &Harness) -> Vec<Entry> {
        journals43(h)
            .into_iter()
            .filter(|e| matches!(e, Entry::Preserve(_)))
            .collect()
    }

    fn tree43(h: &Harness) -> std::collections::BTreeMap<String, Vec<u8>> {
        names_in(h.backing.path())
            .into_iter()
            .map(|n| {
                let b = std::fs::read(h.backing.path().join(&n)).unwrap();
                (n, b)
            })
            .collect()
    }

    fn ok43(r: Applied) {
        assert!(r.is_ok(), "{}", show(&r));
    }

    fn rename43(replaced: crate::net::wire::Replaced) -> Entry {
        Entry::Rename {
            id: Some(Z43),
            from: b"src".to_vec(),
            to: b"f".to_vec(),
            flags: 0,
            replaced: Some(replaced),
        }
    }

    fn remove43(id: FileId, version: u64, lineage: &[u64]) -> Entry {
        Entry::Remove {
            id: Some(id),
            path: b"f".to_vec(),
            dir: false,
            version: Some(ver(version)),
            lineage: lineage.iter().map(|v| ver(*v)).collect(),
            last_link: true,
        }
    }

    fn preserve43(version: u64) -> Entry {
        use crate::net::wire::PreservedContent;
        Entry::Preserve(Box::new(crate::net::wire::PreservedFile {
            id: X43,
            path: conflict(b"f", X43),
            version: Some(ver(version)),
            lineage: (1..version).map(ver).collect(),
            changed: Some((2, 5)),
            kind: NodeKind::File,
            attrs: Attrs {
                mode: 0o644,
                ..Attrs::default()
            },
            rdev: 0,
            xattrs: Vec::new(),
            content: PreservedContent::Inline(format!("kept version {version}\n").into_bytes()),
        }))
    }

    #[test]
    fn p43_rename_keeps_a_different_local_file_and_announces_it() {
        use crate::net::wire::Replaced;
        let h = start43(9);
        put(&h, b"f", X43, Some(ver(1)), b"local x");
        put(&h, b"src", Z43, Some(ver(3)), b"z");
        ok43(h.repl.apply(2, 2, &rename43(Replaced::File(Y43))));
        assert_eq!(read(&h, b"f").as_deref(), Some(b"z".as_slice()));
        assert_eq!(
            read(&h, &conflict(b"f", X43)).as_deref(),
            Some(b"local x".as_slice())
        );
        assert_eq!(h.repl.state().index.get(&conflict(b"f", X43)), Some(X43));
        let p = preserved43(&h);
        assert_eq!(p.len(), 1, "{p:?}");
        assert!(matches!(&p[0], Entry::Preserve(k) if k.id == X43 && k.version == Some(ver(1))));
        assert_eq!(
            read(&h, &conflict(b"f", X43)).as_deref(),
            Some(b"local x".as_slice())
        );
        assert_eq!(preserved43(&h).len(), 1);
    }

    #[test]
    fn p43_rename_records_and_overwrites_only_the_named_file() {
        use crate::net::wire::Replaced;
        let origin = start43(9);
        put(&origin, b"f", Y43, Some(ver(2)), b"y");
        put(&origin, b"src", Z43, Some(ver(3)), b"z");
        origin
            .repl
            .prepare_rename(b"src".to_vec(), b"f".to_vec(), 0)
            .unwrap();
        let sent = journals43(&origin)
            .into_iter()
            .find(|e| matches!(e, Entry::Rename { .. }))
            .unwrap();
        assert_eq!(sent, rename43(Replaced::File(Y43)));

        let h = start43(9);
        put(&h, b"f", Y43, Some(ver(2)), b"y");
        put(&h, b"src", Z43, Some(ver(3)), b"z");
        ok43(h.repl.apply(2, 2, &sent));
        assert_eq!(names_in(h.backing.path()), vec!["f".to_string()]);
        assert_eq!(read(&h, b"f").as_deref(), Some(b"z".as_slice()));
        assert!(preserved43(&h).is_empty());
    }

    #[test]
    fn p43_preserve_restores_a_missing_file() {
        use crate::net::wire::Replaced;
        let sender = start43(9);
        put(&sender, b"f", X43, Some(ver(1)), b"local x");
        put(&sender, b"src", Z43, Some(ver(3)), b"z");
        ok43(sender.repl.apply(2, 2, &rename43(Replaced::File(Y43))));
        let sent = preserved43(&sender);
        assert_eq!(sent.len(), 1);

        let h = start43(9);
        put(&h, b"f", Z43, Some(ver(3)), b"z");
        ok43(h.repl.apply(3, 3, &sent[0]));
        assert_eq!(tree43(&h), tree43(&sender));
        assert_eq!(h.repl.state().index.version(&X43), Some(ver(1)));
        assert!(
            preserved43(&h).is_empty(),
            "a receiver does not announce it again"
        );

        // Missing, and the kept name itself is free.
        let h = start43(9);
        ok43(h.repl.apply(2, 2, &preserve43(2)));
        assert_eq!(
            read(&h, &conflict(b"f", X43)).as_deref(),
            Some(b"kept version 2\n".as_slice())
        );
    }

    #[test]
    fn p43_preserve_after_a_deliberate_delete_that_saw_it_stays_deleted() {
        let h = start43(9);
        put(&h, b"f", X43, Some(ver(2)), b"kept version 2");
        h.repl.state().index.take_version(X43, ver(2), &[ver(1)]);
        h.repl.state().index.set_stamp(X43, 2, 5);
        // The deleter removed version 2, with a new session version 3.
        ok43(h.repl.apply_with_deps(
            3,
            3,
            &[(2, 5)],
            &remove43(X43, 3, &[ver(1), ver(2)].map(|v| v.seq)),
        ));
        assert!(read(&h, b"f").is_none());
        ok43(h.repl.apply(2, 2, &preserve43(2)));
        assert!(
            names_in(h.backing.path()).is_empty(),
            "{:?}",
            names_in(h.backing.path())
        );
        assert!(h.repl.state().index.rec(&X43).is_none());
        // An older version stays deleted as well.
        ok43(h.repl.apply(2, 2, &preserve43(1)));
        assert!(names_in(h.backing.path()).is_empty());
    }

    #[test]
    fn p43_preserve_after_an_older_delete_or_one_that_had_not_seen_it_restores_a_conflict_copy() {
        // The kept content is newer than the deletion.
        let h = start43(9);
        put(&h, b"f", X43, Some(ver(1)), b"old");
        ok43(h.repl.apply(3, 3, &remove43(X43, 2, &[1])));
        put(&h, b"f", Y43, Some(ver(5)), b"other file");
        ok43(h.repl.apply(2, 2, &preserve43(3)));
        assert_eq!(read(&h, b"f").as_deref(), Some(b"other file".as_slice()));
        assert_eq!(
            read(&h, &kept_name(X43)).as_deref(),
            Some(b"kept version 3\n".as_slice())
        );
        assert_eq!(h.repl.state().index.tombstone(&X43), None);

        // The deletion is numerically newer, but its writer had not seen
        // the kept version.
        let h = start43(9);
        ok43(h.repl.apply_with_deps(3, 3, &[], &remove43(X43, 4, &[1])));
        ok43(h.repl.apply(2, 2, &preserve43(3)));
        assert_eq!(
            read(&h, &kept_name(X43)).as_deref(),
            Some(b"kept version 3\n".as_slice())
        );
        assert_eq!(h.repl.state().index.version(&X43), Some(ver(3)));

        // The deletion saw this content version. A newer journal stamp
        // alone does not bring versioned content back (issue #137).
        let h = start43(9);
        ok43(
            h.repl
                .apply_with_deps(3, 3, &[(2, 4)], &remove43(X43, 4, &[1, 3])),
        );
        ok43(h.repl.apply(2, 2, &preserve43(3)));
        assert_eq!(
            read(&h, &kept_name(X43)),
            None,
            "{:?}",
            names_in(h.backing.path())
        );

        // For a versionless file the journal stamps still decide.
        let h = start43(9);
        ok43(
            h.repl
                .apply_with_deps(3, 3, &[(2, 4)], &remove43(X43, 4, &[1, 3])),
        );
        let mut e = preserve43(3);
        if let Entry::Preserve(k) = &mut e {
            k.version = None;
            k.lineage.clear();
        }
        ok43(h.repl.apply(2, 2, &e));
        assert_eq!(
            read(&h, &kept_name(X43)).as_deref(),
            Some(b"kept version 3\n".as_slice())
        );
    }

    #[test]
    fn p43_late_remove_and_late_rename_announce_the_kept_files() {
        let h = start43(9);
        put(&h, b"f", X43, Some(ver(2)), b"changed here");
        h.repl.state().index.set_stamp(X43, 1, 9);
        ok43(h.repl.apply_with_deps(3, 3, &[], &remove43(X43, 3, &[1])));
        assert_eq!(
            read(&h, &kept_name(X43)).as_deref(),
            Some(b"changed here".as_slice())
        );
        let p = preserved43(&h);
        assert_eq!(p.len(), 1, "{p:?}");

        // The deleting node restores it as a conflict copy.
        let deleter = start43(9);
        ok43(
            deleter
                .repl
                .apply_with_deps(3, 3, &[], &remove43(X43, 3, &[1])),
        );
        ok43(deleter.repl.apply(1, 1, &p[0]));
        assert_eq!(
            read(&deleter, &kept_name(X43)).as_deref(),
            Some(b"changed here".as_slice())
        );

        // A late rename of a superseded file keeps both.
        let h = start43(9);
        put(&h, b"f", X43, Some(ver(2)), b"changed here");
        put(&h, b"src", Z43, Some(ver(3)), b"z");
        h.repl.state().index.set_stamp(X43, 1, 9);
        ok43(
            h.repl
                .apply_with_deps(3, 3, &[], &rename43(crate::net::wire::Replaced::File(X43))),
        );
        assert_eq!(read(&h, b"f").as_deref(), Some(b"z".as_slice()));
        assert_eq!(
            read(&h, &conflict(b"f", X43)).as_deref(),
            Some(b"changed here".as_slice())
        );
        assert_eq!(preserved43(&h).len(), 1);

        // A late rename onto the very file it replaced, which changed here.
        let h = start43(9);
        put(&h, b"f", X43, Some(ver(4)), b"newer x");
        put(&h, b"src", Z43, Some(ver(1)), b"z");
        h.repl.state().index.set_stamp(X43, 1, 9);
        ok43(
            h.repl
                .apply_with_deps(3, 3, &[], &rename43(crate::net::wire::Replaced::File(X43))),
        );
        assert_eq!(read(&h, b"f").as_deref(), Some(b"newer x".as_slice()));
        let p = preserved43(&h);
        assert!(
            p.iter()
                .any(|e| matches!(e, Entry::Preserve(k) if k.id == Z43)),
            "{p:?}"
        );
    }

    #[test]
    fn p43_two_nodes_preserving_the_same_file_make_no_duplicates_or_loops() {
        use crate::net::wire::Replaced;
        let a = start43(9);
        let b = start43(9);
        let c = start43(9);
        for h in [&a, &b] {
            put(h, b"f", X43, Some(ver(1)), b"local x");
            put(h, b"src", Z43, Some(ver(3)), b"z");
            ok43(h.repl.apply(4, 4, &rename43(Replaced::File(Y43))));
            assert_eq!(preserved43(h).len(), 1);
        }
        put(&c, b"f", Z43, Some(ver(3)), b"z");
        let from_a = preserved43(&a)[0].clone();
        let from_b = preserved43(&b)[0].clone();
        for _ in 0..2 {
            ok43(b.repl.apply(2, 2, &from_a));
            ok43(a.repl.apply(3, 3, &from_b));
            ok43(c.repl.apply(2, 2, &from_a));
            ok43(c.repl.apply(3, 3, &from_b));
        }
        for h in [&a, &b, &c] {
            place(h);
        }
        assert_eq!(tree43(&a), tree43(&b));
        assert_eq!(tree43(&a), tree43(&c));
        assert_eq!(tree43(&c).len(), 2);
        assert_eq!(preserved43(&a).len(), 1);
        assert_eq!(preserved43(&b).len(), 1);
        assert!(journals43(&c).is_empty(), "{:?}", journals43(&c));
    }

    #[test]
    fn p43_protocol_8_rename_and_late_remove_behave_as_before() {
        use crate::net::wire::{self, Message, Replaced};
        let h = start43(8);
        put(&h, b"f", X43, Some(ver(1)), b"local x");
        put(&h, b"src", Z43, Some(ver(3)), b"z");
        // A protocol 8 rename carries no replaced file and overwrites
        // whatever is at the destination.
        let msg = Message::JournalEntry {
            origin: 2,
            seq: 1,
            deps: Vec::new(),
            entry: rename43(Replaced::File(Y43)),
        };
        let mut frame = Vec::new();
        wire::write_frame_at(&mut frame, &msg, 8).unwrap();
        let Message::JournalEntry { entry, .. } =
            wire::read_frame_at(&mut frame.as_slice(), wire::MAX_FRAME_LEN, 8).unwrap()
        else {
            panic!("not a journal entry");
        };
        assert_eq!(entry, rename_entry(Z43, b"src", b"f"));
        ok43(h.repl.apply(2, 2, &entry));
        assert_eq!(names_in(h.backing.path()), vec!["f".to_string()]);
        assert_eq!(read(&h, b"f").as_deref(), Some(b"z".as_slice()));

        // A late remove keeps the file locally and announces nothing.
        let h = start43(8);
        put(&h, b"f", X43, Some(ver(2)), b"changed here");
        h.repl.state().index.set_stamp(X43, 1, 9);
        ok43(h.repl.apply_with_deps(3, 3, &[], &remove43(X43, 3, &[1])));
        assert_eq!(read(&h, b"f").as_deref(), Some(b"changed here".as_slice()));
        assert!(journals43(&h).is_empty());

        // Local renames at protocol 8 record no replaced file.
        put(&h, b"src", Z43, Some(ver(3)), b"z");
        h.repl
            .prepare_rename(b"src".to_vec(), b"f".to_vec(), 0)
            .unwrap();
        let r = journals43(&h)
            .into_iter()
            .find(|e| matches!(e, Entry::Rename { .. }))
            .unwrap();
        assert_eq!(r, rename_entry(Z43, b"src", b"f"));
    }
    fn data43(version: u64) -> Entry {
        Entry::Data {
            id: X43,
            path: b"f".to_vec(),
            version: ver(version),
            size: 4,
            attrs: Attrs::default(),
            lineage: (1..version).map(ver).collect(),
        }
    }

    /// A freshness check learned that a peer removed the file after seeing
    /// version 5. The delayed Data for version 5 stays deleted; content the
    /// deleter had not seen is still a candidate for restoration.
    #[test]
    fn p43_removal_learned_from_a_peer_keeps_the_deleters_lineage() {
        let h = start43(9);
        put(&h, b"f", X43, Some(ver(1)), b"old");
        h.repl
            .remove_local(X43, ver(6), &[ver(1), ver(2), ver(5)])
            .unwrap();
        ok43(h.repl.apply(2, 2, &data43(5)));
        ok43(h.repl.apply_data_via(2, X43, b"f", ver(5)));
        ok43(h.repl.apply(2, 2, &preserve43(5)));
        assert!(
            names_in(h.backing.path()).is_empty(),
            "{:?}",
            names_in(h.backing.path())
        );
        assert_eq!(h.repl.state().index.tombstone(&X43), Some(ver(6)));

        // Version 4 is not in that deleter's lineage, nor is newer version 7.
        ok43(h.repl.apply(2, 2, &preserve43(4)));
        assert_eq!(
            read(&h, &kept_name(X43)).as_deref(),
            Some(b"kept version 4\n".as_slice())
        );
    }

    #[test]
    fn p43_protocol_8_removal_learned_from_a_peer_is_unchanged() {
        let h = start43(8);
        put(&h, b"f", X43, Some(ver(1)), b"old");
        h.repl
            .remove_local(X43, ver(6), &[ver(1), ver(2), ver(5)])
            .unwrap();
        ok43(h.repl.apply(2, 2, &data43(5)));
        assert!(names_in(h.backing.path()).is_empty());
        let st = h.repl.state();
        assert_eq!(st.index.version(&X43), Some(ver(6)));
        assert_eq!(st.index.lineage(&X43), vec![ver(1)]);
    }
    /// The destination is indexed to another FileId whose file is missing
    /// on disk. A rename onto it must not retry forever.
    #[test]
    fn p43_rename_onto_an_indexed_destination_whose_file_is_missing() {
        for protocol in [9, 8] {
            let h = start43(protocol);
            put(&h, b"src", Z43, Some(ver(2)), b"moved");
            h.repl.state().index.insert(b"f", Y43);
            let mut e = rename43(crate::net::wire::Replaced::Nothing);
            if protocol == 8 {
                if let Entry::Rename { replaced, .. } = &mut e {
                    *replaced = None;
                }
            }
            ok43(h.repl.apply(2, 2, &e));
            assert_eq!(read(&h, b"f").as_deref(), Some(b"moved".as_slice()));
            assert!(read(&h, b"src").is_none());
            let st = h.repl.state();
            assert_eq!(st.index.get(b"f"), Some(Z43));
            if protocol == 9 {
                // The other file's record stays, so later data for it
                // still has somewhere to go.
                assert_eq!(st.index.get(&conflict(b"f", Y43)), Some(Y43));
            } else {
                assert!(st.index.rec(&Y43).is_none());
            }
            drop(st);
            assert!(preserved43(&h).is_empty());
        }
    }
    // ---- Preserve follow-ups ----

    fn followup_deliver(from: &Harness, origin: u16, to: &Harness) {
        for e in journals43(from) {
            let r = to.repl.apply(origin, origin, &e);
            assert!(
                !matches!(r, Err(ApplyError::Retry(_))),
                "delivering {e:?}: {}",
                show(&r)
            );
        }
    }

    /// Issue #134: a directory kept through a late rmdir must not leave an
    /// empty conflict directory on a node that made its own directory.
    #[test]
    fn p134_kept_directory_leaves_no_empty_conflict_directory() {
        let keeper = start43(9);
        let child = Y43;
        let dir = |id: FileId, path: &[u8], kind: NodeKind| Entry::Create {
            id,
            path: path.to_vec(),
            kind,
            attrs: Attrs {
                mode: 0o755,
                ..Attrs::default()
            },
            rdev: 0,
            target: Vec::new(),
        };
        std::fs::create_dir(keeper.backing.path().join("c")).unwrap();
        keeper.repl.state().index.insert(b"c", X43);
        put(&keeper, b"c/child", child, Some(ver(1)), b"child");
        keeper.repl.state().index.set_stamp(child, 1, 9);
        ok43(keeper.repl.apply_with_deps(
            3,
            3,
            &[],
            &Entry::Remove {
                id: Some(X43),
                path: b"c".to_vec(),
                dir: true,
                version: None,
                lineage: Vec::new(),
                last_link: true,
            },
        ));
        assert!(keeper.backing.path().join("c/child").exists());

        let receiver = start43(9);
        ok43(receiver.repl.apply(3, 3, &dir(Z43, b"c", NodeKind::Dir)));
        followup_deliver(&keeper, 2, &receiver);
        place(&receiver);
        assert_eq!(
            names_in(receiver.backing.path()),
            vec!["c".to_string()],
            "issue #134: preserving a directory left an empty conflict directory"
        );
        assert_eq!(receiver.repl.state().index.get(b"c"), Some(Z43));
    }

    /// Issue #135: after announcing a kept file, the keeper learns of the
    /// removal and saves the contents as a separate conflict copy. Every
    /// node must end with the same files.
    #[test]
    fn p135_restored_file_follows_the_keeper_to_its_conflict_copy() {
        let keeper = start43(9);
        put(&keeper, b"f", X43, Some(ver(2)), b"kept");
        keeper.repl.state().index.set_stamp(X43, 1, 9);
        let other = start43(9);
        put(&other, b"f", X43, Some(ver(1)), b"old");

        let remove = remove43(X43, 3, &[1]);
        ok43(keeper.repl.apply_with_deps(3, 3, &[], &remove));
        ok43(other.repl.apply_with_deps(3, 3, &[], &remove));
        let announced = preserved43(&keeper);
        assert_eq!(announced.len(), 1, "{announced:?}");
        ok43(other.repl.apply(2, 2, &announced[0]));
        place(&keeper);
        place(&other);

        // The keeper's freshness check learns that the file was removed.
        let delivered = journal_len(&keeper);
        keeper.repl.remove_local(X43, ver(3), &[ver(1)]).unwrap();
        for e in journals43(&keeper).into_iter().skip(delivered) {
            match &e {
                // The separate conflict copy reached the other nodes in the
                // soak. Supply its bytes directly: these nodes are not
                // connected.
                Entry::Data {
                    id, path, version, ..
                } if *id != X43 => {
                    let name = String::from_utf8(path.clone()).unwrap();
                    let bytes = std::fs::read(keeper.backing.path().join(&name)).unwrap();
                    std::fs::write(other.backing.path().join(&name), bytes).unwrap();
                    other.repl.state().index.take_version(*id, *version, &[]);
                }
                _ => ok43(other.repl.apply(2, 2, &e)),
            }
        }
        place(&keeper);
        place(&other);
        assert_eq!(
            tree43(&other),
            tree43(&keeper),
            "issue #135: the restored file remained after the keeper replaced it"
        );
        assert!(tree43(&keeper).values().any(|b| b == b"kept"));
    }

    /// Issue #136: unseen content survives a concurrent unlink, but as a
    /// conflict copy; the name the user deleted stays free.
    #[test]
    fn p136_unseen_content_does_not_return_to_the_unlinked_name() {
        let keeper = start43(9);
        put(&keeper, b"f", X43, Some(ver(2)), b"unseen change");
        keeper.repl.state().index.set_stamp(X43, 1, 9);
        let deleter = start43(9);
        put(&deleter, b"f", X43, Some(ver(1)), b"old");

        let remove = remove43(X43, 3, &[1]);
        ok43(deleter.repl.apply_with_deps(3, 3, &[], &remove));
        ok43(keeper.repl.apply_with_deps(3, 3, &[], &remove));
        followup_deliver(&keeper, 2, &deleter);
        place(&keeper);
        place(&deleter);

        for (who, h) in [("deleter", &deleter), ("keeper", &keeper)] {
            let names = names_in(h.backing.path());
            assert!(
                tree43(h).values().any(|b| b == b"unseen change"),
                "issue #136: {who} lost the unseen content: {names:?}"
            );
        }
        assert!(
            !deleter.backing.path().join("f").exists(),
            "issue #136: the deleted name returned on the deleting node: {:?}",
            names_in(deleter.backing.path())
        );
        assert!(
            !keeper.backing.path().join("f").exists(),
            "issue #136: the deleted name remained on the keeping node: {:?}",
            names_in(keeper.backing.path())
        );
    }

    /// Issue #137: both the keeper and the other node have content that the
    /// deletion includes. Only the keeper's journal stamp is unseen.
    #[test]
    fn p137_delete_of_seen_content_applies_on_every_node() {
        let keeper = start43(9);
        put(&keeper, b"f", X43, Some(ver(1)), b"seen by deleter");
        keeper.repl.state().index.set_stamp(X43, 2, 828);
        let other = start43(9);
        put(&other, b"f", X43, Some(ver(1)), b"seen by deleter");
        let learned = start43(9);
        put(&learned, b"f", X43, Some(ver(1)), b"seen by deleter");
        learned.repl.remove_local(X43, ver(2), &[ver(1)]).unwrap();

        let remove = remove43(X43, 2, &[1]);
        ok43(keeper.repl.apply_with_deps(3, 3, &[(2, 798)], &remove));
        let announced = preserved43(&keeper);
        // The other node still has the file when the announcement comes,
        // and only then receives the deletion.
        for e in &announced {
            ok43(other.repl.apply(2, 2, e));
            ok43(learned.repl.apply(2, 2, e));
        }
        ok43(other.repl.apply_with_deps(3, 3, &[(2, 798)], &remove));
        place(&keeper);
        place(&other);
        place(&learned);

        assert_eq!(
            names_in(keeper.backing.path()),
            names_in(other.backing.path()),
            "issue #137: only the keeper retained the deleted file"
        );
        assert_eq!(tree43(&keeper), tree43(&learned));
        assert!(
            names_in(keeper.backing.path()).is_empty(),
            "issue #137: content the deleter had seen was kept: {:?}",
            names_in(keeper.backing.path())
        );
    }
    /// Issue #134: only empty leftover conflict directories are removed.
    #[test]
    fn p134_only_empty_leftover_conflict_directories_are_removed() {
        let h = start43(9);
        let root = h.backing.path();
        for d in ["c", "keep"] {
            std::fs::create_dir(root.join(d)).unwrap();
        }
        h.repl.state().index.insert(b"c", Z43);
        h.repl.state().index.insert(b"keep", FileId([0x44; 16]));
        let c = conflict(b"c", X43);
        let keep = conflict(b"keep", Y43);
        for (p, id) in [(&c, X43), (&keep, Y43)] {
            h.repl
                .backing
                .create(
                    p,
                    NodeKind::Dir,
                    &Attrs {
                        mode: 0o755,
                        ..Attrs::default()
                    },
                    0,
                    &[],
                )
                .unwrap();
            h.repl.state().index.insert(p, id);
        }
        std::fs::write(
            root.join(String::from_utf8(keep.clone()).unwrap())
                .join("child"),
            b"child",
        )
        .unwrap();
        place(&h);
        assert!(
            !root.join(String::from_utf8(c).unwrap()).exists(),
            "issue #134: empty leftover conflict directory remains"
        );
        assert!(root
            .join(String::from_utf8(keep).unwrap())
            .join("child")
            .exists());
        assert!(root.join("c").is_dir());
    }

    /// Issue #135: a file kept across one deletion is removed everywhere
    /// when the keeper learns of a later deletion that saw its content.
    #[test]
    fn p135_later_removal_learned_by_freshness_reaches_other_nodes() {
        let keeper = start43(9);
        put(&keeper, b"f", X43, Some(ver(2)), b"kept");
        keeper.repl.state().index.set_stamp(X43, 1, 9);
        let other = start43(9);
        put(&other, b"f", X43, Some(ver(1)), b"old");
        let remove = remove43(X43, 3, &[1]);
        ok43(keeper.repl.apply_with_deps(3, 3, &[], &remove));
        ok43(other.repl.apply_with_deps(3, 3, &[], &remove));
        followup_deliver(&keeper, 2, &other);

        let delivered = journal_len(&keeper);
        keeper
            .repl
            .remove_local(X43, ver(5), &[ver(1), ver(2), ver(3), ver(4)])
            .unwrap();
        for e in journals43(&keeper).into_iter().skip(delivered) {
            ok43(other.repl.apply(2, 2, &e));
        }
        assert!(names_in(keeper.backing.path()).is_empty());
        assert!(
            names_in(other.backing.path()).is_empty(),
            "issue #135: the later removal did not reach the other node: {:?}",
            names_in(other.backing.path())
        );
    }

    /// Issue #126: `apply_data` records the new version before queueing
    /// `invalidate(&path)`, racing `ensure_fresh` + `wait_invalidated`.
    #[test]
    fn issue_126_apply_data_invalidates_before_recording_version() {
        let listeners: Vec<std::net::TcpListener> = (0..2)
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
        let states: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let backings: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let cfgs: Vec<Config> = (0..2)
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
        let locks: Vec<LockManager> = cfgs
            .iter()
            .zip(&nets)
            .map(|(c, n)| LockManager::start(Settings::from_config(c), n.clone()))
            .collect();
        let repls: Vec<Arc<Repl>> = cfgs
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let store = Store::open(states[i].path()).unwrap();
                let flusher = Flusher::new(Arc::new(store));
                Repl::start(
                    c,
                    backings[i].path(),
                    i as u64 + 1,
                    flusher,
                    nets[i].clone(),
                    locks[i].clone(),
                    None,
                )
                .unwrap()
            })
            .collect();
        for n in &nets {
            assert!(n.wait_until(std::time::Duration::from_secs(5), |s| s.reachable == 2));
        }

        let id = FileId([0x26; 16]);
        let v1 = Version {
            seq: 1,
            node: 1,
            disk: 1,
        };
        let v2 = Version {
            seq: 2,
            node: 1,
            disk: 1,
        };
        // Both nodes start at v1; node 1 has v2 on disk with dirty block 0.
        std::fs::write(backings[0].path().join("f"), b"new-bytes").unwrap();
        std::fs::write(backings[1].path().join("f"), b"old-bytes").unwrap();
        {
            let mut st1 = repls[0].state();
            st1.index.insert(b"f", id);
            st1.index.take_version(id, v2, &[v1]);
            st1.dirty.mark(id, v2, 0, 1);
            let mut st2 = repls[1].state();
            st2.index.insert(b"f", id);
            st2.index.take_version(id, v1, &[]);
        }

        // Observe node 2's local_version at the exact moment invalidate() runs.
        let seen_at_inval = Arc::new(std::sync::Mutex::new(None::<Option<Version>>));
        let seen_cb = Arc::clone(&seen_at_inval);
        let r2_weak = Arc::downgrade(&repls[1]);
        repls[1].set_invalidator(Box::new(move |_| {
            if let Some(r2) = r2_weak.upgrade() {
                *seen_cb.lock().unwrap() = Some(r2.local_version(&id));
            }
        }));

        let entry = Entry::Data {
            id,
            path: b"f".to_vec(),
            version: v2,
            size: 9,
            attrs: Attrs::default(),
            lineage: vec![v1],
        };
        let applied = repls[1].apply(1, 1, &entry);
        let observed = *seen_at_inval.lock().unwrap();

        for r in &repls {
            r.shutdown();
        }
        for l in &locks {
            l.shutdown();
        }
        for n in &nets {
            n.shutdown();
        }

        assert!(
            matches!(applied, Ok(true)),
            "apply_data failed: {}",
            show(&applied)
        );
        assert_eq!(
            observed,
            Some(Some(v1)),
            "issue #126: apply_data recorded v2 before calling invalidate(&path)"
        );
    }

    fn p146_walk(root: &std::path::Path) -> Vec<String> {
        fn walk(root: &std::path::Path, dir: &std::path::Path, out: &mut Vec<String>) {
            for e in std::fs::read_dir(dir).unwrap() {
                let e = e.unwrap();
                let p = e.path();
                let rel = p.strip_prefix(root).unwrap().to_string_lossy().into_owned();
                if rel == ".syncfs" {
                    continue;
                }
                if p.is_dir() {
                    walk(root, &p, out);
                } else {
                    out.push(rel);
                }
            }
        }
        let mut out = Vec::new();
        walk(root, root, &mut out);
        out.sort();
        out
    }

    /// Issue #146. The node that still has the file learns of the deletion
    /// from a Remove whose path is not the path the file has here, so it
    /// keeps the file under the conflict name of the Remove path. A node
    /// that had already deleted the file restores it from a Preserve or
    /// Data that names the path the keeper had, so it uses that path's
    /// conflict name.
    #[test]
    fn p146_kept_file_gets_one_conflict_name_when_local_path_differs() {
        use crate::net::wire::PreservedContent;
        let remove = Entry::Remove {
            id: Some(X43),
            path: b"f3".to_vec(),
            dir: false,
            version: Some(ver(3)),
            lineage: vec![ver(1)],
            last_link: true,
        };

        let keeper = start43(9);
        put(&keeper, b"b/f1", X43, Some(ver(2)), b"kept");
        keeper.repl.state().index.set_stamp(X43, 1, 9);
        ok43(keeper.repl.apply_with_deps(3, 3, &[], &remove));
        let keeper_names = p146_walk(keeper.backing.path());
        eprintln!("keeper {keeper_names:?}");

        let other = start43(9);
        put(&other, b"f3", X43, Some(ver(1)), b"old");
        ok43(other.repl.apply_with_deps(3, 3, &[], &remove));
        eprintln!("other after remove {:?}", p146_walk(other.backing.path()));
        std::fs::create_dir_all(other.backing.path().join("b")).unwrap();
        let preserve = Entry::Preserve(Box::new(crate::net::wire::PreservedFile {
            id: X43,
            path: b"b/f1".to_vec(),
            version: Some(ver(2)),
            lineage: vec![ver(1)],
            changed: Some((1, 9)),
            kind: NodeKind::File,
            attrs: Attrs {
                mode: 0o644,
                ..Attrs::default()
            },
            rdev: 0,
            xattrs: Vec::new(),
            content: PreservedContent::Inline(b"kept".to_vec()),
        }));
        ok43(other.repl.apply(1, 1, &preserve));
        let other_names = p146_walk(other.backing.path());
        eprintln!("other {other_names:?}");
        let kc: Vec<_> = keeper_names
            .iter()
            .filter(|n| n.contains("syncfs-conflict"))
            .cloned()
            .collect();
        let oc: Vec<_> = other_names
            .iter()
            .filter(|n| n.contains("syncfs-conflict"))
            .cloned()
            .collect();
        assert_eq!(kc, oc, "issue #146: kept file has different conflict names");
    }

    /// Issue #152. A peer that still has the file when the Preserve
    /// arrives leaves it at its live path. If that path is later replaced,
    /// the kept content must still be in .syncfs-conflicts.
    #[test]
    fn p152_peer_that_still_has_the_file_keeps_the_preserved_copy() {
        use crate::net::wire::PreservedContent;
        let remove = Entry::Remove {
            id: Some(X43),
            path: b"b/f1".to_vec(),
            dir: false,
            version: Some(ver(3)),
            lineage: vec![ver(1)],
            last_link: true,
        };
        let keeper = start43(9);
        put(&keeper, b"b/f1", X43, Some(ver(2)), b"kept");
        keeper.repl.state().index.set_stamp(X43, 1, 9);
        ok43(keeper.repl.apply_with_deps(3, 3, &[], &remove));
        let preserved = preserved43(&keeper);
        eprintln!(
            "keeper {:?} preserves {}",
            p146_walk(keeper.backing.path()),
            preserved.len()
        );

        let peer = start43(9);
        put(&peer, b"b/f1", X43, Some(ver(2)), b"kept");
        peer.repl.state().index.set_stamp(X43, 1, 9);
        let preserve = if let Some(e) = preserved.first() {
            e.clone()
        } else {
            Entry::Preserve(Box::new(crate::net::wire::PreservedFile {
                id: X43,
                path: kept_name(X43),
                version: Some(ver(2)),
                lineage: vec![ver(1)],
                changed: Some((1, 9)),
                kind: NodeKind::File,
                attrs: Attrs {
                    mode: 0o644,
                    ..Attrs::default()
                },
                rdev: 0,
                xattrs: Vec::new(),
                content: PreservedContent::Inline(b"kept".to_vec()),
            }))
        };
        ok43(peer.repl.apply(1, 1, &preserve));
        eprintln!("peer after preserve {:?}", p146_walk(peer.backing.path()));
        // Later b/f1 is replaced by a rename of b/f0.
        put(&peer, b"b/f0", Y43, Some(ver(4)), b"other");
        let rename = Entry::Rename {
            id: Some(Y43),
            from: b"b/f0".to_vec(),
            to: b"b/f1".to_vec(),
            flags: 0,
            replaced: Some(crate::net::wire::Replaced::File(X43)),
        };
        ok43(peer.repl.apply_with_deps(1, 5, &[], &rename));
        let names = p146_walk(peer.backing.path());
        eprintln!("peer after rename {:?}", names);
        put(&keeper, b"b/f0", Y43, Some(ver(4)), b"other");
        let rename_k = Entry::Rename {
            id: Some(Y43),
            from: b"b/f0".to_vec(),
            to: b"b/f1".to_vec(),
            flags: 0,
            replaced: Some(crate::net::wire::Replaced::File(X43)),
        };
        ok43(keeper.repl.apply_with_deps(1, 5, &[], &rename_k));
        eprintln!("keeper after rename {:?}", p146_walk(keeper.backing.path()));
        let want = String::from_utf8(kept_name(X43)).unwrap();
        assert!(
            names.iter().any(|n| n == &want),
            "issue #152: peer lost the kept copy: {names:?}"
        );
    }

    /// Issue #153. A Create of another FileId at b/f0 meets the local
    /// file there, and the conflict name that file would be sidelined to
    /// already exists on disk but is not indexed. The Create must not
    /// fail with EEXIST and retry forever.
    #[test]
    fn p153_create_at_taken_path_when_sideline_name_exists_unindexed() {
        let h = start43(9);
        std::fs::create_dir(h.backing.path().join("b")).unwrap();
        put(&h, b"b/f0", X43, None, b"");
        let side = crate::repl::conflict::fileid_conflict_name(b"b/f0", X43);
        std::fs::write(
            h.backing
                .path()
                .join(String::from_utf8_lossy(&side).as_ref()),
            b"",
        )
        .unwrap();
        let create = Entry::Create {
            id: Y43,
            path: b"b/f0".to_vec(),
            kind: NodeKind::File,
            attrs: Attrs {
                mode: 0o644,
                ..Attrs::default()
            },
            rdev: 0,
            target: Vec::new(),
        };
        let r = h.repl.apply(3, 3, &create);
        eprintln!(
            "p153 apply {} names {:?}",
            show(&r),
            p146_walk(h.backing.path())
        );
        assert!(
            r.is_ok(),
            "issue #153: create at a taken path kept failing: {}",
            show(&r)
        );
    }

    /// Issue #149 (partition,kill 0x2 r1 shape). A file kept across a
    /// deletion sits at its conflict name, and the same FileId is also at
    /// a live path. A rename of that live path must not leave the kept
    /// copy behind as a second, different inode of the same file.
    #[test]
    fn p149_kept_copy_beside_the_same_file_at_a_live_path() {
        let h = start43(9);
        std::fs::create_dir(h.backing.path().join("b")).unwrap();
        let side = crate::repl::conflict::fileid_conflict_name(b"f1", X43);
        put(&h, &side, X43, Some(ver(11)), b"same");
        // Same inode under the live name, as a hard link.
        std::fs::hard_link(
            h.backing
                .path()
                .join(String::from_utf8_lossy(&side).as_ref()),
            h.backing.path().join("b/f1"),
        )
        .unwrap();
        h.repl.state().index.insert(b"b/f1", X43);
        h.repl.state().index.mark_kept_after(
            X43,
            crate::repl::files::Deletion {
                version: Some(ver(2)),
                lineage: vec![ver(1)],
                seen: None,
            },
        );
        let rename = Entry::Rename {
            id: Some(X43),
            from: b"b/f1".to_vec(),
            to: b"b/f2".to_vec(),
            flags: 0,
            replaced: Some(crate::net::wire::Replaced::Nothing),
        };
        let r = h.repl.apply(1, 1, &rename);
        place(&h);
        let names = p146_walk(h.backing.path());
        eprintln!("p149 apply {} names {names:?}", show(&r));
        let side_s = String::from_utf8(side).unwrap();
        let live = h.backing.path().join("b/f2");
        let kept = h.backing.path().join(&side_s);
        if live.exists() && kept.exists() {
            use std::os::unix::fs::MetadataExt;
            let a = std::fs::metadata(&live).unwrap().ino();
            let b = std::fs::metadata(&kept).unwrap().ino();
            eprintln!("p149 inodes live {a} kept {b}");
        }
        let kept_left = names.iter().any(|n| {
            n != "b/f2" && (n.contains("syncfs-conflict") || n.starts_with(".syncfs-conflicts/"))
        });
        assert!(
            !(live.exists() && kept_left),
            "issue #149: kept copy {side_s} stayed beside the live file: {names:?}"
        );
    }

    /// Issue #149 (partition,kill 0x7 r1 shape). The keeper has the file
    /// at its kept conflict name and at a live name. Unlinking the live
    /// name here leaves the kept copy. A peer that only knows the live
    /// name removes the file entirely.
    #[test]
    fn p149_unlink_of_live_name_leaves_kept_copy_only_here() {
        let keeper = start43(9);
        let side = crate::repl::conflict::fileid_conflict_name(b"a/f1", X43);
        std::fs::create_dir(keeper.backing.path().join("a")).unwrap();
        put(&keeper, &side, X43, Some(ver(3)), b"kept");
        std::fs::hard_link(
            keeper
                .backing
                .path()
                .join(String::from_utf8_lossy(&side).as_ref()),
            keeper.backing.path().join("f2"),
        )
        .unwrap();
        keeper.repl.state().index.insert(b"f2", X43);
        keeper.repl.state().index.mark_kept_after(
            X43,
            crate::repl::files::Deletion {
                version: Some(ver(1)),
                lineage: vec![],
                seen: None,
            },
        );
        // Local unlink of f2, as the keeper did.
        std::fs::remove_file(keeper.backing.path().join("f2")).unwrap();
        keeper.repl.state().index.remove_path(b"f2");
        // The keeper learns that the file was deleted at version 4,
        // whose history includes the kept content (version 3).
        keeper.repl.remove_local(X43, ver(3), &[ver(3)]).unwrap();
        eprintln!(
            "p149b keeper after learning {:?}",
            p146_walk(keeper.backing.path())
        );

        let peer = start43(9);
        put(&peer, b"f2", X43, Some(ver(3)), b"kept");
        let remove = Entry::Remove {
            id: Some(X43),
            path: b"f2".to_vec(),
            dir: false,
            version: Some(ver(4)),
            lineage: vec![ver(3)],
            last_link: true,
        };
        let r = peer.repl.apply(1, 1, &remove);
        let kn = p146_walk(keeper.backing.path());
        let pn = p146_walk(peer.backing.path());
        eprintln!("p149b apply {} keeper {kn:?} peer {pn:?}", show(&r));
        let side_s = String::from_utf8(side).unwrap();
        let keeper_has = kn.iter().any(|n| n == &side_s);
        let peer_has = pn.iter().any(|n| n.contains("syncfs-conflict"));
        assert!(
            keeper_has == peer_has,
            "issue #149: kept copy only on the keeper: keeper {kn:?} peer {pn:?}"
        );
    }

    /// Issue #149 case 1: a kept copy whose content differs from the same
    /// file live under another name is not dropped.
    #[test]
    fn p149_kept_copy_with_different_content_beside_the_live_file_stays() {
        let h = start43(9);
        std::fs::create_dir(h.backing.path().join("b")).unwrap();
        let side = crate::repl::conflict::fileid_conflict_name(b"f1", X43);
        put(&h, &side, X43, Some(ver(2)), b"kept old");
        put(&h, b"b/f2", X43, Some(ver(11)), b"newer live");
        h.repl.state().index.mark_kept_after(
            X43,
            crate::repl::files::Deletion {
                version: Some(ver(2)),
                lineage: vec![ver(1)],
                seen: None,
            },
        );
        place(&h);
        let names = p146_walk(h.backing.path());
        assert!(
            names
                .iter()
                .any(|n| n.contains("syncfs-conflict") || n.starts_with(".syncfs-conflicts/"))
                && names.contains(&"b/f2".to_string()),
            "issue #149: kept copy with different content dropped: {names:?}"
        );
    }

    /// Issue #149 case 2: a kept copy whose content the deleter had not
    /// seen (newer than the deletion and not in its history) stays.
    #[test]
    fn p149_kept_copy_not_seen_by_the_deleter_stays() {
        let keeper = start43(9);
        let side = crate::repl::conflict::fileid_conflict_name(b"a/f1", X43);
        std::fs::create_dir(keeper.backing.path().join("a")).unwrap();
        put(&keeper, &side, X43, Some(ver(3)), b"kept");
        keeper.repl.state().index.mark_kept_after(
            X43,
            crate::repl::files::Deletion {
                version: Some(ver(1)),
                lineage: vec![],
                seen: None,
            },
        );
        keeper.repl.remove_local(X43, ver(2), &[ver(1)]).unwrap();
        place(&keeper);
        let names = p146_walk(keeper.backing.path());
        assert!(
            names
                .iter()
                .any(|n| n.contains("syncfs-conflict") || n.starts_with(".syncfs-conflicts/")),
            "issue #149: kept copy the deleter had not seen was dropped: {names:?}"
        );
        let announced = journals43(&keeper)
            .iter()
            .any(|e| matches!(e, Entry::Preserve(k) if k.id == X43));
        assert!(
            announced,
            "issue #149: kept copy the deleter had not seen was not announced"
        );
    }
}
