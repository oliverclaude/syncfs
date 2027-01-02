//! Protocol 9: files kept in a conflict are announced with Entry::Preserve
//! (issue #43). A receiver restores a missing file and never announces a
//! received Preserve again.

use std::io::{self, Read as _, Write as _};

use crate::config::NodeId;
use crate::net::wire::{Attrs, Entry, FileId, NodeKind, PreservedContent, Version, PRESERVE_SINCE};

use super::{skip, Applied, DEPS};
use crate::repl::core::{Repl, State};
use crate::repl::files::{Deletion, FileRec, LINEAGE};
use crate::repl::net::ApplyError;

/// Files up to this size carry their contents in the Preserve entry.
const INLINE_MAX: u64 = 64 * 1024;

/// The FileId conflict name of path, without adding the same suffix twice.
/// Folder at the mount root that holds content kept across a deletion.
pub(crate) const KEPT_DIR: &[u8] = b".syncfs-conflicts";

/// Where content kept across a deletion lives:
/// .syncfs-conflicts/<file id hex>. The name comes from the FileId
/// only, so every node picks the same name even when the path it knows
/// differs (issue #146, option B).
pub(crate) fn kept_conflict_name(_path: &[u8], id: FileId) -> Vec<u8> {
    let mut out = KEPT_DIR.to_vec();
    out.push(b'/');
    out.extend_from_slice(&hex_of(id));
    out
}

fn hex_of(id: FileId) -> Vec<u8> {
    id.0.iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>()
        .into_bytes()
}

/// The root-level name this branch used before the folder:
/// syncfs-conflict-<file id hex>.
pub(crate) fn root_kept_name(id: FileId) -> Vec<u8> {
    let mut out = b"syncfs-conflict-".to_vec();
    out.extend_from_slice(&hex_of(id));
    out
}

/// Whether a file this node deleted comes back for kept content.
/// Versioned content: by the deletion's content history only. Journal
/// stamps decide only where the content or the deletion has no version.
pub(crate) fn restores(
    d: &Deletion,
    version: Option<Version>,
    changed: Option<(NodeId, u64)>,
) -> bool {
    if let (Some(v), Some(del)) = (version.filter(|v| v.seq > 0), d.version) {
        if v > del {
            return true;
        }
        let included = v == del
            || d.lineage.contains(&v)
            // Older than everything a full lineage remembers.
            || (d.lineage.len() >= LINEAGE && d.lineage.first().is_some_and(|f| v < *f));
        return !included;
    }
    if let (Some((o, q)), Some(seen)) = (changed, d.seen.as_ref()) {
        if seen.iter().find(|(n, _)| *n == o).map_or(0, |(_, s)| *s) < q {
            return true;
        }
    }
    false
}

fn deletion_closure(
    d: &Deletion,
    history: &[(Version, Vec<Version>)],
) -> std::collections::BTreeSet<Version> {
    let mut seen: std::collections::BTreeSet<Version> = d.lineage.iter().copied().collect();
    let Some(del) = d.version else {
        return seen;
    };
    seen.insert(del);
    loop {
        let before = seen.len();
        for (v, ancestors) in history {
            if seen.contains(v) {
                for a in ancestors {
                    if *a < del {
                        seen.insert(*a);
                    }
                }
            }
        }
        if seen.len() == before {
            break;
        }
    }
    seen.remove(&del);
    seen
}

fn descends_over(d: &Deletion, v: Version, history: &[(Version, Vec<Version>)]) -> bool {
    deletion_closure(d, history).contains(&v)
}

pub(crate) struct Removing {
    id: FileId,
    live: bool,
    known: bool,
    deletion: Deletion,
}

impl Repl {
    /// Versions and the versions each of them descends from, as recorded
    /// here or still queued.
    pub(crate) fn local_history(&self, id: FileId) -> Vec<(Version, Vec<Version>)> {
        fn add(out: &mut Vec<(Version, Vec<Version>)>, id: FileId, e: &Entry) {
            match e {
                Entry::Data {
                    id: fid,
                    version,
                    lineage,
                    ..
                }
                | Entry::Attr {
                    id: fid,
                    version,
                    lineage,
                    ..
                } if *fid == id => out.push((*version, lineage.clone())),
                Entry::Preserve(k) if k.id == id => {
                    if let Some(v) = k.version {
                        out.push((v, k.lineage.clone()));
                    }
                }
                Entry::Remove {
                    id: Some(fid),
                    version: Some(v),
                    lineage,
                    ..
                } if *fid == id => out.push((*v, lineage.clone())),
                _ => {}
            }
        }
        let mut out = Vec::new();
        {
            let st = self.state();
            if let Some(rec) = st.index.rec(&id) {
                if let Some(v) = rec.version {
                    out.push((v, rec.lineage.clone()));
                }
            } else if let Some(rec) = st.index.snapshot(&id) {
                // A tombstone's own lineage may hold a local version the
                // deleter had not seen; only its deletion record says what
                // the deleter knew.
                if let Some(d) = rec.deletion {
                    if let Some(v) = d.version {
                        out.push((v, d.lineage));
                    }
                }
            }
            for (_, r) in st.journal.entries() {
                add(&mut out, id, &r.entry);
            }
            for e in st.relay.all_entries() {
                add(&mut out, id, e);
            }
        }
        {
            let inbox = crate::repl::core::lock(&self.inbox);
            for ib in inbox.values() {
                for q in ib.queue.values() {
                    add(&mut out, id, &q.entry);
                }
            }
        }
        out
    }

    /// Whether the deletion saw version, or the content is to come back.
    /// When the deletion's lineage is incomplete, look for the missing
    /// ancestry in local and queued entries, then at peers.
    pub(crate) fn should_restore(
        &self,
        id: FileId,
        d: &Deletion,
        version: Option<Version>,
        changed: Option<(NodeId, u64)>,
    ) -> bool {
        if !restores(d, version, changed) {
            return false;
        }
        let (Some(v), Some(del)) = (version.filter(|v| v.seq > 0), d.version) else {
            return true;
        };
        if v > del {
            return true;
        }
        let mut history = self.local_history(id);
        if descends_over(d, v, &history) {
            return false;
        }
        let mut peers = self.data_peers_up();
        for &peer in &self.peers {
            if peer != self.me && !peers.contains(&peer) && self.net.session_of(peer) != 0 {
                peers.push(peer);
            }
        }
        for peer in peers {
            match self.remote_hashes(peer, id) {
                Ok(remote) => {
                    if let Some(rv) = remote.version {
                        history.push((rv, remote.lineage));
                    }
                    if descends_over(d, v, &history) {
                        return false;
                    }
                }
                Err(e) => {
                    log::debug!("replication: history of {id} from node {peer}: {e}");
                }
            }
        }
        true
    }

    /// Completes a deletion whose deleter knew only the newest version,
    /// without asking peers.
    pub(crate) fn complete_deletion(&self, id: FileId, d: &Deletion) -> Deletion {
        let history = self.local_history(id);
        let mut out = d.clone();
        let mut seen = deletion_closure(d, &history);
        if let Some(del) = d.version {
            seen.retain(|v| *v < del);
        }
        let mut lineage: Vec<Version> = seen.into_iter().collect();
        lineage.sort();
        if lineage.len() > LINEAGE {
            // Keep the newest ones, as a recorded lineage does.
            lineage.drain(..lineage.len() - LINEAGE);
        }
        if lineage.len() >= out.lineage.len() {
            out.lineage = lineage;
        }
        out
    }

    /// For a move that overwrites nothing where it was made.
    pub(crate) fn replaced_nothing(&self) -> Option<crate::net::wire::Replaced> {
        self.preserve_enabled()
            .then_some(crate::net::wire::Replaced::Nothing)
    }

    pub(crate) fn preserve_enabled(&self) -> bool {
        self.net.protocol_target() >= PRESERVE_SINCE
    }

    /// A local Remove is being journaled: remembers what this node knew.
    pub(crate) fn note_local_deletion(
        &self,
        st: &mut State,
        entry: &Entry,
        deps: &[(NodeId, u64)],
    ) {
        if !self.preserve_enabled() {
            return;
        }
        let Entry::Remove {
            id: Some(id),
            dir: false,
            version,
            lineage,
            last_link,
            ..
        } = entry
        else {
            return;
        };
        if !*last_link && version.is_none() {
            return;
        }
        let mut seen: Vec<(NodeId, u64)> = deps
            .iter()
            .filter(|(n, _)| *n != self.me)
            .copied()
            .collect();
        seen.push((self.me, u64::MAX));
        st.index.record_deletion(
            *id,
            Deletion {
                version: *version,
                lineage: lineage.clone(),
                seen: Some(seen),
            },
        );
    }

    pub(crate) fn before_remote_remove(&self, entry: &Entry) -> Option<Removing> {
        if !self.preserve_enabled() {
            return None;
        }
        let Entry::Remove {
            id,
            path,
            dir: false,
            version,
            lineage,
            last_link,
        } = entry
        else {
            return None;
        };
        let st = self.state();
        let id = id.or_else(|| st.index.get(path))?;
        let deletion = Deletion {
            version: version.or_else(|| st.index.version(&id)),
            lineage: if version.is_some() {
                lineage.clone()
            } else {
                st.index.lineage(&id)
            },
            seen: DEPS.with(|d| d.borrow().clone()),
        };
        let live = st.index.rec(&id).is_some();
        Some(Removing {
            id,
            live,
            known: live || st.index.has_record(&id) || (!*last_link && version.is_none()),
            deletion,
        })
    }

    pub(crate) fn after_remote_remove(&self, r: Removing, result: &Applied) {
        if matches!(result, Err(ApplyError::Retry(_))) {
            return;
        }
        let mut st = self.state();
        if st.index.rec(&r.id).is_some() {
            return;
        }
        // An earlier deletion stays as it was recorded, unless this Remove
        // is that same deletion, learned earlier without its dependencies.
        if r.known && !r.live {
            let complete = st
                .index
                .deletion(&r.id)
                .is_some_and(|d| d.seen.is_some() || d.version != r.deletion.version);
            if complete || r.deletion.seen.is_none() {
                return;
            }
        }
        st.index.record_deletion(r.id, r.deletion);
    }

    /// Moves the file at path to its FileId conflict name on this node
    /// only; the caller announces it with Preserve.
    pub(crate) fn set_aside_local(&self, id: FileId, path: &[u8]) -> io::Result<Vec<u8>> {
        let name = crate::repl::conflict::fileid_conflict_name(path, id);
        {
            let st = self.state();
            if st.index.get(&name).is_some() || self.backing.exists(&name) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!(
                        "{} is taken; cannot set {} aside",
                        String::from_utf8_lossy(&name),
                        String::from_utf8_lossy(path)
                    ),
                ));
            }
        }
        let moved = match self.backing.stat(path) {
            Ok(moved) => moved,
            // Only an index record is here: move that record aside, so
            // later data for the file still has a place to go.
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let mut st = self.state();
                if st.index.get(path) != Some(id) {
                    return Err(e);
                }
                st.index.rename(path, &name);
                self.cv.notify_all();
                return Ok(name);
            }
            Err(e) => return Err(e),
        };
        self.backing.rename(path, &name, libc::RENAME_NOREPLACE)?;
        self.note_moved(path, Some(&moved));
        self.invalidate_entry(path);
        self.invalidate_entry(&name);
        let mut st = self.state();
        if st.index.get(path).is_none() {
            st.index.insert(path, id);
        }
        st.index.rename(path, &name);
        self.cv.notify_all();
        Ok(name)
    }

    /// Keeps a live file across a deletion under the same FileId, at the
    /// conflict name every node derives from the deleted path. The caller
    /// holds id. Returns whether the file is now marked.
    pub(crate) fn keep_across_delete(
        &self,
        id: FileId,
        deleted_path: &[u8],
        d: Deletion,
    ) -> io::Result<()> {
        let target = kept_conflict_name(deleted_path, id);
        self.ensure_kept_dir()?;
        let source = {
            let st = self.state();
            let Some(rec) = st.index.rec(&id) else {
                return Ok(());
            };
            if rec.paths.contains(&target) {
                target.clone()
            } else if rec.paths.iter().any(|p| p.as_slice() == deleted_path) {
                deleted_path.to_vec()
            } else {
                rec.paths[0].clone()
            }
        };
        if source != target {
            // Already at another conflict name of its own: stay there if
            // it was kept across an earlier deletion.
            let suffix = crate::repl::conflict::fileid_conflict_name(b"", id);
            let already = (source.ends_with(&suffix) || source == root_kept_name(id))
                && self.state().index.kept_after(&id).is_some();
            if !already {
                {
                    let st = self.state();
                    if st.index.get(&target).is_some_and(|k| k != id)
                        || self.backing.exists(&target)
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            format!(
                                "{} is taken; cannot keep the deleted file there",
                                String::from_utf8_lossy(&target)
                            ),
                        ));
                    }
                }
                match self.backing.stat(&source) {
                    Ok(moved) => {
                        self.backing
                            .rename(&source, &target, libc::RENAME_NOREPLACE)?;
                        self.note_moved(&source, Some(&moved));
                        self.invalidate_entry(&source);
                        self.invalidate_entry(&target);
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
                let mut st = self.state();
                // Add the new name first, so the record survives.
                st.index.insert(&target, id);
                if st.index.get(&source) == Some(id) {
                    st.index.remove_path(&source);
                }
                self.cv.notify_all();
            }
        }
        self.state().index.mark_kept_after(id, d);
        Ok(())
    }

    pub(crate) fn keep_or_mark(
        &self,
        id: FileId,
        deleted_path: &[u8],
        d: Deletion,
    ) -> io::Result<()> {
        match self.keep_across_delete(id, deleted_path, d.clone()) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                // Keep the content rather than lose it.
                log::warn!("replication: {e}");
                self.state().index.mark_kept_after(id, d);
                Ok(())
            }
            other => other,
        }
    }

    /// Journals a Preserve for the local file id, unless the same one is
    /// still in the journal.
    pub(crate) fn announce_preserved(&self, id: FileId) {
        if !self.preserve_enabled() {
            return;
        }
        let (path, version, lineage, changed) = {
            let st = self.state();
            let Some(rec) = st.index.rec(&id) else {
                return;
            };
            (
                rec.paths[0].clone(),
                rec.version,
                rec.lineage.clone(),
                rec.stamp,
            )
        };
        let Ok(stat) = self.backing.stat(&path) else {
            return;
        };
        let kind = crate::repl::backing::kind_of(&stat);
        let content = match kind {
            NodeKind::File if (stat.st_size as u64) <= INLINE_MAX => {
                let mut bytes = Vec::new();
                let read = self
                    .backing
                    .open_read(&path)
                    .and_then(|f| f.take(INLINE_MAX + 1).read_to_end(&mut bytes));
                match read {
                    Ok(n) if n as u64 <= INLINE_MAX => PreservedContent::Inline(bytes),
                    _ => PreservedContent::Fetch { node: self.me },
                }
            }
            NodeKind::File => PreservedContent::Fetch { node: self.me },
            NodeKind::Symlink => {
                PreservedContent::Inline(self.backing.readlink(&path).unwrap_or_default())
            }
            _ => PreservedContent::Inline(Vec::new()),
        };
        let xattrs = if kind == NodeKind::Symlink {
            Vec::new()
        } else {
            self.backing.xattrs(&path).unwrap_or_default()
        };
        let entry = Entry::Preserve(Box::new(crate::net::wire::PreservedFile {
            id,
            path,
            version,
            lineage,
            changed,
            kind,
            attrs: crate::repl::backing::attrs_of(&stat),
            rdev: stat.st_rdev,
            xattrs,
            content,
        }));
        let mut st = self.state();
        if st.journal.entries().any(|(_, r)| r.entry == entry) {
            return;
        }
        self.append(&mut st, entry);
        drop(st);
        self.cv.notify_all();
    }

    pub(crate) fn apply_preserve(&self, origin: NodeId, via: NodeId, entry: &Entry) -> Applied {
        let Entry::Preserve(kept) = entry else {
            unreachable!("apply_preserve takes a Preserve entry");
        };
        let crate::net::wire::PreservedFile {
            id,
            path,
            version,
            lineage,
            changed,
            kind,
            attrs,
            rdev,
            xattrs,
            content,
        } = kept.as_ref();
        if !self.preserve_enabled() {
            return Ok(false);
        }
        crate::repl::backing::check(path).map_err(skip)?;
        if path.is_empty() {
            return Err(skip(io::Error::new(
                io::ErrorKind::InvalidInput,
                "bad path from peer",
            )));
        }
        let _g = self.hold(*id);
        let deleted = {
            let st = self.state();
            if let Some(rec) = st.index.rec(id) {
                if rec.paths.iter().any(|p| self.backing.exists(p)) {
                    // Already at the kept name: leave it.
                    // Still at a live path: the peer has not applied the
                    // deletion, but another node kept the file across it.
                    // Move it to the kept name so a later replacement of
                    // the live path cannot drop the kept content (#152).
                    let kept = kept_conflict_name(path, *id);
                    // Only a copy kept across a deletion is announced
                    // under the folder name. A rename or create conflict
                    // copy is announced under its own conflict name and
                    // stays where it is.
                    if path.as_slice() != kept.as_slice() {
                        return Ok(false);
                    }
                    let here: Vec<Vec<u8>> = rec
                        .paths
                        .iter()
                        .filter(|p| self.backing.exists(p))
                        .cloned()
                        .collect();
                    if here.iter().any(|p| p == &kept) {
                        return Ok(false);
                    }
                    drop(st);
                    let source = here[0].clone();
                    if let Err(e) = self.ensure_kept_dir() {
                        return Err(ApplyError::Retry(e));
                    }
                    if self.backing.exists(&kept)
                        || self.state().index.get(&kept).is_some_and(|k| k != *id)
                    {
                        return Ok(false);
                    }
                    match self.backing.stat(&source) {
                        Ok(moved) => {
                            self.backing
                                .rename(&source, &kept, libc::RENAME_NOREPLACE)
                                .map_err(ApplyError::Retry)?;
                            self.note_moved(&source, Some(&moved));
                            self.invalidate_entry(&source);
                            self.invalidate_entry(&kept);
                        }
                        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
                        Err(e) => return Err(ApplyError::Retry(e)),
                    }
                    let d = self.state().index.deletion(id).unwrap_or(Deletion {
                        version: *version,
                        lineage: lineage.clone(),
                        seen: None,
                    });
                    let mut st = self.state();
                    st.index.insert(&kept, *id);
                    if st.index.get(&source) == Some(*id) {
                        st.index.remove_path(&source);
                    }
                    st.index.mark_kept_after(*id, d);
                    self.cv.notify_all();
                    return Ok(true);
                }
            }
            st.index.deletion(id)
        };
        if *kind == NodeKind::Dir {
            let suffix = crate::repl::conflict::fileid_conflict_name(b"", *id);
            // A directory deliberately kept aside by a create or rename
            // conflict is announced under its own conflict name.
            if !path.ends_with(&suffix) {
                let existing = self
                    .backing
                    .stat(path)
                    .ok()
                    .map(|s| crate::repl::backing::kind_of(&s));
                match existing {
                    Some(NodeKind::Dir) => {
                        let leftover = crate::repl::conflict::fileid_conflict_name(path, *id);
                        drop(_g);
                        self.clean_empty_conflict_dir(&leftover, *id, path);
                        return Ok(false);
                    }
                    Some(_) => {
                        log::warn!(
                            "replication: cannot restore directory {} from node {origin}: another kind of file has that path",
                            String::from_utf8_lossy(path)
                        );
                        return Ok(false);
                    }
                    None => {
                        if let Some(d) = &deleted {
                            if !self.should_restore(*id, d, *version, *changed) {
                                return Ok(false);
                            }
                        }
                        if self.state().index.get(path).is_some_and(|k| k != *id) {
                            log::warn!(
                                "replication: cannot restore directory {} from node {origin}: another file is indexed there",
                                String::from_utf8_lossy(path)
                            );
                            return Ok(false);
                        }
                        let restored = self.restore_kept(&Restore {
                            id: *id,
                            target: path,
                            version: *version,
                            lineage,
                            changed: *changed,
                            kind: *kind,
                            attrs: *attrs,
                            rdev: *rdev,
                            xattrs,
                            content,
                            sources: [via, origin, origin],
                        });
                        if matches!(restored, Ok(true)) {
                            let mut st = self.state();
                            if st.removed_dirs.remove(path).is_some() {
                                st.removed_dirs_changed = true;
                            }
                        }
                        return restored;
                    }
                }
            }
        }

        let target = if let Some(d) = deleted {
            if !self.should_restore(*id, &d, *version, *changed) {
                log::info!(
                    "replication: {id} kept by node {origin} was deleted here after its writer had seen that content; it stays deleted"
                );
                return Ok(false);
            }
            kept_conflict_name(path, *id)
        } else {
            let st = self.state();
            if st.index.get(path).is_none() && !self.backing.exists(path) {
                path.clone()
            } else {
                kept_conflict_name(path, *id)
            }
        };
        if target.starts_with(b".syncfs-conflicts/") {
            if let Err(e) = self.ensure_kept_dir() {
                return Err(ApplyError::Retry(e));
            }
        }
        self.restore_kept(&Restore {
            id: *id,
            target: &target,
            version: *version,
            lineage,
            changed: *changed,
            kind: *kind,
            attrs: *attrs,
            rdev: *rdev,
            xattrs,
            content,
            sources: [
                via,
                origin,
                match content {
                    PreservedContent::Fetch { node } => *node,
                    PreservedContent::Inline(_) => origin,
                },
            ],
        })
    }

    /// Creates a restored file at r.target. The caller holds r.id.
    fn restore_kept(&self, r: &Restore<'_>) -> Applied {
        let deleted = if r.kind != NodeKind::Dir {
            self.state().index.deletion(&r.id)
        } else {
            None
        };
        let result = self.restore_kept_inner(r);
        if let (Ok(true), Some(d)) = (&result, deleted) {
            self.state().index.mark_kept_after(r.id, d);
        }
        result
    }

    /// Connected peers that can hold file contents.
    pub(crate) fn content_peers_connected(&self) -> Vec<NodeId> {
        let snap = self.net.snapshot();
        let mut out = Vec::new();
        for p in &snap.peers {
            if p.id == self.me || p.is_self || self.net.session_of(p.id) == 0 {
                continue;
            }
            if p.role.is_none_or(|r| r.data) {
                out.push(p.id);
            }
        }
        for &p in &self.peers {
            if p != self.me && !out.contains(&p) && self.net.session_of(p) != 0 {
                let nondata = snap
                    .peers
                    .iter()
                    .any(|x| x.id == p && x.role.is_some_and(|r| !r.data));
                if !nondata {
                    out.push(p);
                }
            }
        }
        out
    }

    /// Whether a deleted file can no longer be fetched: its origin
    /// confirms the deletion and every connected node definitively lacks
    /// it (issue #131). Any timeout, disconnect or live copy: retry.
    fn deleted_content_gone(&self, r: &Restore<'_>, before: &Option<FileRec>) -> bool {
        let Some(local) = before.as_ref() else {
            return false;
        };
        if local.removed_at.is_none() || !local.paths.is_empty() || !self.preserve_enabled() {
            return false;
        }
        let local_deletion = self.state().index.deletion(&r.id);
        let Some(local_deletion) = local_deletion else {
            return false;
        };
        let origin = r.sources[1];
        let deleter = local_deletion.version.map(|v| v.node);
        let mut peers = self.content_peers_connected();
        let connected: Vec<(NodeId, u64)> =
            peers.iter().map(|&p| (p, self.net.session_of(p))).collect();

        // The source of the content must be reachable.
        for source in [origin, r.sources[2]] {
            if source != self.me && self.net.session_of(source) == 0 {
                return false;
            }
        }
        for source in r.sources {
            if source != self.me && self.net.session_of(source) != 0 && !peers.contains(&source) {
                peers.push(source);
            }
        }

        let covers = |v: Option<Version>| match (v, r.version) {
            (Some(d), Some(c)) => d >= c,
            _ => true,
        };
        let mut confirmed =
            (origin == self.me || deleter == Some(self.me)) && covers(local_deletion.version);
        for &peer in &peers {
            match self.remote_hashes(peer, r.id) {
                Ok(remote) if remote.removed => {
                    if (peer == origin || Some(peer) == deleter) && covers(remote.version) {
                        confirmed = true;
                    }
                }
                Ok(_) => return false,
                Err(e)
                    if e.get_ref()
                        .is_some_and(|x| x.is::<crate::repl::net::Absent>()) => {}
                Err(_) => return false,
            }
        }
        if !confirmed {
            return false;
        }
        if connected
            .iter()
            .any(|&(p, session)| self.net.session_of(p) != session)
        {
            return false;
        }
        // A node that connected meanwhile has not been asked.
        self.content_peers_connected()
            .iter()
            .all(|p| peers.contains(p))
    }

    fn restore_kept_inner(&self, r: &Restore<'_>) -> Applied {
        let id = r.id;
        let target = r.target;
        let before: Option<FileRec> = {
            let st = self.state();
            let indexed = st.index.get(target);
            if indexed.is_some_and(|k| k != id) {
                return Err(skip(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "another file has the name of a preserved file",
                )));
            }
            if self.backing.exists(target) {
                return Err(skip(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "the name of a preserved file is taken",
                )));
            }
            st.index.snapshot(&id)
        };
        let symlink: &[u8] = match (r.kind, r.content) {
            (NodeKind::Symlink, PreservedContent::Inline(b)) => b,
            _ => &[],
        };
        if let Err(e) = self
            .backing
            .create(target, r.kind, &r.attrs, r.rdev, symlink)
        {
            if e.kind() != io::ErrorKind::NotFound || !self.restore_removed_parent(target)? {
                return Err(skip(e));
            }
            self.backing
                .create(target, r.kind, &r.attrs, r.rdev, symlink)
                .map_err(skip)?;
        }
        self.state().index.restore_preserved(target, id, None, &[]);

        // A peer removed the file, and its deleter had seen this content.
        let mut covered: Option<Deletion> = None;
        let mut fetch_failed = false;
        let mut transient = false;
        let filled: Result<(), ApplyError> = (|| {
            match (r.kind, r.content) {
                (NodeKind::File, PreservedContent::Inline(bytes)) => {
                    let mut f = self.backing.open_write(target).map_err(ApplyError::Retry)?;
                    f.write_all(bytes).map_err(ApplyError::Retry)?;
                    f.sync_all().map_err(ApplyError::Retry)?;
                }
                (NodeKind::File, PreservedContent::Fetch { .. }) => {
                    let mut tried = Vec::new();
                    let mut last = io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("no node has the preserved file {id}"),
                    );
                    let mut sources: Vec<NodeId> = r.sources.to_vec();
                    sources.extend(self.data_peers_up());
                    for source in sources {
                        if source == self.me || tried.contains(&source) {
                            continue;
                        }
                        tried.push(source);
                        match self.copy_from(id, source, crate::repl::fresh::Copy::Missing) {
                            Ok(v)
                                if r.version
                                    .is_none_or(|want| v.is_some_and(|got| got >= want)) =>
                            {
                                self.after_restore(r);
                                return Ok(());
                            }
                            Ok(_) => {
                                last = io::Error::other(format!(
                                    "node {source} has an older copy of preserved file {id}"
                                ));
                            }
                            Err(e) => {
                                let removed = crate::repl::fresh::is_removed(&e);
                                let absent = e
                                    .get_ref()
                                    .is_some_and(|x| x.is::<crate::repl::net::Absent>());
                                let older_removal = e.kind() == io::ErrorKind::NotFound
                                    && e.to_string().ends_with("removed at an older version");
                                if !(removed || absent || older_removal) {
                                    transient = true;
                                }
                                if removed {
                                    if let Some(d) = self.state().index.deletion(&id) {
                                        if !restores(&d, r.version, None) {
                                            covered = Some(d);
                                        }
                                    }
                                }
                                last = e;
                            }
                        }
                        // A failed copy may have changed the record.
                        let mut st = self.state();
                        if st.index.rec(&id).is_none() {
                            st.index.restore_preserved(target, id, None, &[]);
                        } else {
                            st.index.forget_version(id);
                        }
                        if !self.backing.exists(target) {
                            drop(st);
                            self.backing
                                .create(target, r.kind, &r.attrs, r.rdev, &[])
                                .map_err(ApplyError::Retry)?;
                        }
                    }
                    fetch_failed = true;
                    return Err(ApplyError::Retry(last));
                }
                _ => {}
            }
            if r.kind != NodeKind::Symlink && !r.xattrs.is_empty() {
                self.backing
                    .replace_xattrs(target, r.xattrs)
                    .map_err(ApplyError::Retry)?;
            }
            {
                let mut st = self.state();
                st.index.restore_preserved(target, id, r.version, r.lineage);
            }
            self.after_restore(r);
            Ok(())
        })();

        if let Err(e) = filled {
            let _ = self.backing.remove(target, r.kind == NodeKind::Dir);
            let mut st = self.state();
            st.index.put_snapshot(id, target, before.clone());
            if let Some(d) = covered.filter(|_| !transient) {
                // No connected node has the content, and a later deletion
                // saw it: leave the file deleted instead of retrying forever.
                let local = st.index.deletion(&id);
                let replace = match (&local, st.index.rec(&id)) {
                    (_, Some(_)) => false,
                    (Some(l), None) => l.version <= d.version,
                    (None, None) => true,
                };
                if replace {
                    if local.is_none() {
                        if let Some(v) = d.version {
                            st.index.bury(id, v);
                        }
                    }
                    st.index.record_deletion(id, d);
                    drop(st);
                    self.invalidate_entry(target);
                    log::info!(
                        "replication: {id} was deleted at a peer that had seen this content; it stays deleted"
                    );
                    return Ok(false);
                }
            }
            drop(st);
            self.invalidate_entry(target);
            if fetch_failed
                && !transient
                && self.deleted_content_gone(r, &before)
                && self.state().index.deletion(&id).is_some()
            {
                log::warn!(
                    "replication: {id} stays deleted: its content {:?} is gone at every connected node",
                    r.version
                );
                return Ok(false);
            }
            return Err(e);
        }
        Ok(true)
    }

    fn after_restore(&self, r: &Restore<'_>) {
        {
            let mut st = self.state();
            if r.kind == NodeKind::Dir {
                crate::repl::core::note_dir_present(&mut st, r.target);
            }
            if let Some((o, q)) = r.changed {
                st.index.set_stamp(r.id, o, q);
            } else {
                st.index.clear_stamp(r.id);
            }
        }
        self.invalidate_entry(r.target);
        self.placement_gen
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.cv.notify_all();
        log::info!(
            "replication: restored preserved file {} at {}",
            r.id,
            String::from_utf8_lossy(r.target)
        );
    }

    /// Data for a file deleted here: kept as a conflict copy and announced
    /// if it is newer than the deletion or the deleter had not seen it.
    /// None: not such a file, or protocol 8. The caller holds id.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn data_for_deleted(
        &self,
        origin: NodeId,
        id: FileId,
        path: &[u8],
        version: Version,
        attrs: Option<&Attrs>,
        lineage: &[Version],
    ) -> Option<Applied> {
        if !self.preserve_enabled() {
            return None;
        }
        let d = self.state().index.deletion(&id)?;
        let current = DEPS_ENTRY.with(|d| d.get());
        if !self.should_restore(id, &d, Some(version), current) {
            if origin != self.me {
                self.discard(origin, id, version);
            }
            return Some(Ok(false));
        }
        let target = kept_conflict_name(path, id);
        if let Err(e) = self.ensure_kept_dir() {
            return Some(Err(ApplyError::Retry(e)));
        }
        let r = self.restore_kept(&Restore {
            id,
            target: &target,
            version: Some(version),
            lineage,
            changed: current,
            kind: NodeKind::File,
            attrs: attrs.copied().unwrap_or(Attrs {
                mode: 0o644,
                ..Attrs::default()
            }),
            rdev: 0,
            xattrs: &[],
            content: &PreservedContent::Fetch { node: origin },
            sources: [origin, origin, origin],
        });
        if matches!(r, Ok(true)) {
            self.announce_preserved(id);
        } else if matches!(r, Ok(false)) && origin != self.me {
            self.discard(origin, id, version);
        }
        Some(r)
    }
}

thread_local! {
    /// The journal position of the entry this thread is applying.
    pub(crate) static DEPS_ENTRY: std::cell::Cell<Option<(NodeId, u64)>> =
        const { std::cell::Cell::new(None) };
}

struct Restore<'a> {
    id: FileId,
    target: &'a [u8],
    version: Option<Version>,
    lineage: &'a [Version],
    changed: Option<(NodeId, u64)>,
    kind: NodeKind,
    attrs: Attrs,
    rdev: u64,
    xattrs: &'a [(Vec<u8>, Vec<u8>)],
    content: &'a PreservedContent,
    sources: [NodeId; 3],
}

impl Repl {
    /// Makes sure the kept-copy folder .syncfs-conflicts exists at the
    /// root, the same way on every node (issue #146).
    ///
    /// - Missing: made here with the id derived from its path, so nodes
    ///   that make it at the same time agree it is one directory. The
    ///   Create is journaled, so it replicates.
    /// - A directory: used as it is.
    /// - A file or symlink (made before the name was reserved): renamed
    ///   aside to .syncfs-conflicts.syncfs-conflict-<its file id hex>,
    ///   journaled, with a warning; then the folder is made.
    pub(crate) fn ensure_kept_dir(&self) -> io::Result<()> {
        let dir = KEPT_DIR;
        match self.backing.stat(dir) {
            Ok(st) if crate::repl::backing::kind_of(&st) == NodeKind::Dir => {
                let mut st = self.state();
                if st.index.get(dir).is_none() {
                    st.index.id_at(dir);
                }
                return Ok(());
            }
            Ok(_) => self.move_aside_kept_dir_occupant()?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let id = FileId::adopted(dir);
        let attrs = Attrs {
            mode: 0o755,
            ..Attrs::default()
        };
        {
            let mut st = self.state();
            st.index.insert(dir, id);
            self.append(
                &mut st,
                Entry::Create {
                    id,
                    path: dir.to_vec(),
                    kind: NodeKind::Dir,
                    attrs,
                    rdev: 0,
                    target: Vec::new(),
                },
            );
        }
        match self.backing.create(dir, NodeKind::Dir, &attrs, 0, &[]) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                if !self
                    .backing
                    .stat(dir)
                    .is_ok_and(|st| crate::repl::backing::kind_of(&st) == NodeKind::Dir)
                {
                    return Err(e);
                }
            }
            Err(e) => return Err(e),
        }
        self.invalidate_entry(dir);
        self.cv.notify_all();
        Ok(())
    }

    fn move_aside_kept_dir_occupant(&self) -> io::Result<()> {
        let dir = KEPT_DIR;
        let id = self.state().index.id_at(dir);
        let mut aside = dir.to_vec();
        aside.extend_from_slice(b".syncfs-conflict-");
        aside.extend_from_slice(&hex_of(id));
        if self.backing.exists(&aside) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "{} is taken; cannot move {} aside",
                    String::from_utf8_lossy(&aside),
                    String::from_utf8_lossy(dir)
                ),
            ));
        }
        {
            let mut st = self.state();
            self.append(
                &mut st,
                Entry::Rename {
                    id: Some(id),
                    from: dir.to_vec(),
                    to: aside.clone(),
                    flags: 0,
                    replaced: None,
                },
            );
            st.index.insert(&aside, id);
            if st.index.get(dir) == Some(id) {
                st.index.remove_path(dir);
            }
        }
        self.backing.rename(dir, &aside, libc::RENAME_NOREPLACE)?;
        self.invalidate_entry(dir);
        self.invalidate_entry(&aside);
        log::warn!(
            "replication: {} at the mount root is not a directory; moved it to {} so kept copies can go in the folder",
            String::from_utf8_lossy(dir),
            String::from_utf8_lossy(&aside)
        );
        Ok(())
    }
}
