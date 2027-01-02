//! Conflict copies. A node's change that another copy was written without
//! (a peer fell back to an older copy while this node was away) is kept as
//! `name.syncfs-conflict-<node>-<UTC time>` before the newer copy replaces
//! it. The conflict copy is a new file and replicates like one.

use std::io;
use std::time::SystemTime;

use super::net::ApplyError;
use crate::config::NodeId;
use crate::net::wire::{Attrs, Entry, FileId, NodeKind, Version};

use super::backing::attrs_of;
use super::core::Repl;
use super::files::diverged;

/// `path.syncfs-conflict-<me>-<YYYYMMDDTHHMMSSZ>`.
pub fn conflict_name(path: &[u8], me: NodeId, at: SystemTime) -> Vec<u8> {
    let ts: String = humantime::format_rfc3339_seconds(at)
        .to_string()
        .chars()
        .filter(|c| *c != '-' && *c != ':')
        .collect();
    let mut out = path.to_vec();
    out.extend_from_slice(format!(".syncfs-conflict-{me}-{ts}").as_bytes());
    out
}

/// A deterministic conflict path for a file set aside because two
/// FileIds met at `path`. The name uses the loser's FileId (full
/// 16-byte lowercase hex) so every node agrees even when the file
/// has no version (issue #2).
pub fn fileid_conflict_name(path: &[u8], id: FileId) -> Vec<u8> {
    let mut out = path.to_vec();
    let hex: String = id.0.iter().map(|b| format!("{b:02x}")).collect();
    out.extend_from_slice(format!(".syncfs-conflict-{hex}").as_bytes());
    out
}

/// Whether `path` is a conflict-copy name (`….syncfs-conflict-…`),
/// either a FileId-hex B4 copy or a UTC keep-if-diverged copy.
pub fn is_conflict_copy_path(path: &[u8]) -> bool {
    const MARK: &[u8] = b".syncfs-conflict-";
    path.windows(MARK.len()).any(|w| w == MARK)
}

/// A missing version is older than any real one (seq starts at 1).
fn version_or_none(v: Option<Version>) -> Version {
    v.filter(|v| v.seq > 0).unwrap_or(Version {
        seq: 0,
        node: 0,
        disk: 0,
    })
}

impl Repl {
    /// Of two files meeting at one path, whether `incoming` stays there and
    /// `local` goes to its conflict name: the newer Version wins (an
    /// unversioned file loses to any real one), FileId breaks a tie (the
    /// rule of [`Repl::apply_create_at_taken_path`]).
    pub(crate) fn incoming_wins(&self, incoming: FileId, local: FileId) -> bool {
        let incoming_ver = version_or_none(self.version_for(incoming));
        let local_ver = version_or_none(self.state().index.version(&local));
        (incoming_ver, incoming) > (local_ver, local)
    }

    /// Keeps the local copy of `id` aside if replacing it with a copy at
    /// `incoming` (which went through `lineage`) would lose a change of
    /// this node's. The caller holds `id`. Returns whether it did.
    pub(crate) fn keep_if_diverged(
        &self,
        id: FileId,
        incoming: Version,
        lineage: &[Version],
    ) -> io::Result<bool> {
        let (local, path) = {
            let st = self.state();
            (
                st.index.version(&id),
                st.index.path_of(&id).map(<[u8]>::to_vec),
            )
        };
        let (Some(local), Some(path)) = (local, path) else {
            return Ok(false);
        };
        if !self.backing.exists(&path) {
            // Removed here: nothing to keep (issue #54, a write the remove
            // was late for brings the file back).
            return Ok(false);
        }
        if !diverged(Some(local), self.me, self.disk, incoming, lineage) {
            return Ok(false);
        }
        self.conflict_copy(id, &path, local, incoming)?;
        Ok(true)
    }

    fn conflict_copy(
        &self,
        id: FileId,
        path: &[u8],
        local: Version,
        incoming: Version,
    ) -> io::Result<()> {
        let mut name = conflict_name(path, self.me, SystemTime::now());
        let base = name.clone();
        let mut n = 1;
        while self.backing.exists(&name) {
            n += 1;
            name = base.clone();
            name.extend_from_slice(format!("-{n}").as_bytes());
        }
        self.backing.copy_file(path, &name)?;
        let stat = self.backing.stat(&name)?;
        let new = FileId::random();
        let version = Version {
            seq: 1,
            node: self.me,
            disk: self.disk,
        };
        let mut st = self.state();
        st.index.insert(&name, new);
        st.index.set_version(new, version);
        // The original's marks described the change that is now in the
        // copy; the original becomes the incoming copy.
        st.dirty.forget(id);
        let blocks = (stat.st_size as u64).div_ceil(self.block_size);
        st.dirty.mark_all(new, version, blocks);
        let attrs = attrs_of(&stat);
        self.append(
            &mut st,
            Entry::Create {
                id: new,
                path: name.clone(),
                kind: NodeKind::File,
                attrs,
                rdev: 0,
                target: Vec::new(),
            },
        );
        // The copy's extended attributes go out as they do for any file
        // (a dirty-block pull does not carry them; issue #54).
        for (xname, value) in self.backing.xattrs(&name).unwrap_or_default() {
            self.append(
                &mut st,
                Entry::Xattr {
                    id: new,
                    path: name.clone(),
                    name: xname,
                    value: Some(value),
                    version: Some(version),
                    mode_owner: None,
                },
            );
        }
        let seq = self.append(
            &mut st,
            Entry::Data {
                id: new,
                path: name.clone(),
                version,
                size: stat.st_size as u64,
                attrs,
                lineage: Vec::new(),
            },
        );
        st.awaiting.insert(seq, (new, version));
        st.holders
            .entry((new, version))
            .or_default()
            .insert(self.me);
        st.counters.conflict_copies += 1;
        drop(st);
        if let Some(s) = self.stats.get() {
            s.conflict_copy();
        }
        self.flusher.flush_now()?;
        self.cv.notify_all();
        log::warn!(
            "replication: {} (version {} from node {}) was replaced by version {} from node {} \
             that does not include it; this node's copy is kept as {}",
            String::from_utf8_lossy(path),
            local.seq,
            local.node,
            incoming.seq,
            incoming.node,
            String::from_utf8_lossy(&name)
        );
        Ok(())
    }

    /// The newest known version of `id`: already in the index, or a
    /// Data/Attr still queued in any inbox (the Create entry itself
    /// carries no version).
    fn version_for(&self, id: FileId) -> Option<Version> {
        if let Some(v) = self.state().index.version(&id).filter(|v| v.seq > 0) {
            return Some(v);
        }
        let inbox = super::core::lock(&self.inbox);
        let mut found = None;
        for ib in inbox.values() {
            for q in ib.queue.values() {
                let v = match &q.entry {
                    Entry::Data {
                        id: fid, version, ..
                    } if *fid == id && version.seq > 0 => Some(*version),
                    Entry::Attr {
                        id: fid, version, ..
                    } if *fid == id && version.seq > 0 => Some(*version),
                    _ => None,
                };
                if let Some(v) = v {
                    found = Some(found.map_or(v, |f: Version| f.max(v)));
                }
            }
        }
        found
    }

    /// Moves `id` from `path` to the FileId conflict name, keeping the
    /// same FileId and its version, and journals a Rename so peers
    /// apply the same path.
    pub(crate) fn sideline_as_conflict(&self, id: FileId, path: &[u8]) -> io::Result<Vec<u8>> {
        let name = fileid_conflict_name(path, id);
        if self.state().index.get(&name) == Some(id) && self.backing.exists(&name) {
            if self.state().index.get(path) == Some(id) {
                if let Err(e) = self.backing.remove(path, false) {
                    if e.kind() != io::ErrorKind::NotFound {
                        return Err(e);
                    }
                }
                self.invalidate_entry(path);
                let mut st = self.state();
                st.index.remove_path(path);
            }
            return Ok(name);
        }
        let st = self.backing.stat(path).ok();
        let kind = st.as_ref().map(super::backing::kind_of);
        let linked = st.as_ref().is_some_and(|st| st.st_nlink > 1);
        if kind.is_some_and(|k| k != NodeKind::File) || linked {
            // A directory, symlink or special file, or a file with other
            // hard links (issue #54): move it, with what is under it (a
            // copy would split the links).
            self.backing.rename(path, &name, 0)?;
            self.invalidate_entry(path);
            self.invalidate_entry(&name);
            let mut st = self.state();
            st.index.rename(path, &name);
            if st.index.get(&name) != Some(id) {
                st.index.insert(&name, id);
            }
            self.append(
                &mut st,
                Entry::Rename {
                    id: Some(id),
                    from: path.to_vec(),
                    to: name.clone(),
                    flags: 0,
                    replaced: self.replaced_nothing(),
                },
            );
            drop(st);
            self.cv.notify_all();
            return Ok(name);
        } else if self.backing.exists(path) {
            self.clear_unindexed_sideline(path, &name)?;
            self.backing.copy_file(path, &name)?;
            if let Err(e) = self.backing.remove(path, false) {
                if e.kind() != io::ErrorKind::NotFound {
                    return Err(e);
                }
            }
        }
        self.invalidate_entry(path);
        self.invalidate_entry(&name);
        let mut st = self.state();
        // Add the conflict path first so remove_path is not the last link
        // (that would drop the FileRec and its version).
        st.index.insert(&name, id);
        if st.index.get(path) == Some(id) {
            st.index.remove_path(path);
        }
        self.append(
            &mut st,
            Entry::Rename {
                id: Some(id),
                from: path.to_vec(),
                to: name.clone(),
                flags: 0,
                replaced: self.replaced_nothing(),
            },
        );
        drop(st);
        self.cv.notify_all();
        Ok(name)
    }

    /// Issue #153. The conflict name a file is sidelined to can already
    /// exist on disk without being indexed (a leftover). Copying onto it
    /// fails with EEXIST and the entry is retried forever. If the leftover
    /// is a regular file with exactly the bytes of `path`, it is the same
    /// leftover: remove it, and the copy puts the same bytes back. Any
    /// other unindexed file at that name is moved aside, so nothing is
    /// lost, and the copy can be made.
    fn clear_unindexed_sideline(&self, path: &[u8], name: &[u8]) -> io::Result<()> {
        if self.state().index.get(name).is_some() || !self.backing.exists(name) {
            return Ok(());
        }
        let kind = self
            .backing
            .stat(name)
            .ok()
            .as_ref()
            .map(super::backing::kind_of);
        let same = kind == Some(NodeKind::File)
            && matches!(
                (self.read_all(path), self.read_all(name)),
                (Ok(a), Ok(b)) if a == b
            );
        if same {
            self.backing.remove(name, false)?;
        } else {
            // Under .syncfs, which the soak checker and users do not list,
            // so a leftover only this node has does not stop convergence.
            let base = name.rsplit(|b| *b == b'/').next().unwrap_or(name);
            let mut aside = b".syncfs/unindexed-".to_vec();
            aside.extend_from_slice(base);
            let mut n = 0;
            while self.backing.exists(&aside) || self.state().index.get(&aside).is_some() {
                n += 1;
                aside = b".syncfs/unindexed-".to_vec();
                aside.extend_from_slice(base);
                aside.extend_from_slice(format!("-{n}").as_bytes());
            }
            self.backing.rename(name, &aside, libc::RENAME_NOREPLACE)?;
            log::warn!(
                "replication: moved unindexed {} aside to {}",
                String::from_utf8_lossy(name),
                String::from_utf8_lossy(&aside)
            );
        }
        self.invalidate_entry(name);
        Ok(())
    }

    fn read_all(&self, path: &[u8]) -> io::Result<Vec<u8>> {
        use std::io::Read as _;
        let mut v = Vec::new();
        self.backing.open_read(path)?.read_to_end(&mut v)?;
        Ok(v)
    }

    /// `path` already names another file: pick a winner by Version (seq,
    /// then node, then disk; an unversioned file loses to any real
    /// Version; FileId breaks a tie) and keep the loser as a conflict
    /// copy named `path.syncfs-conflict-<fileid-hex>`, same FileId, and
    /// journal a Rename when the local file is the one moved, or a
    /// Sideline when the incoming file is created at the FileId name
    /// (issue #2).
    ///
    /// Does not skip: skipping would still advance `applied` and leave
    /// two FileIds at one path. Does not retry only because a version
    /// is unknown.
    pub(crate) fn apply_create_at_taken_path(
        &self,
        id: FileId,
        path: &[u8],
        kind: NodeKind,
        attrs: &Attrs,
        rdev: u64,
        target: &[u8],
    ) -> Result<bool, ApplyError> {
        let local_id = self.state().index.get(path);
        let Some(local_id) = local_id else {
            return Err(ApplyError::Retry(io::Error::other(
                "path exists but is not indexed; waiting",
            )));
        };
        if local_id == id {
            return Ok(false);
        }
        let incoming = self.version_for(id);
        if incoming.is_none() && self.unseen_create(local_id) {
            // A late create (issue #54) whose file's first Data may still
            // be on its way: the node that saw the collision the other way
            // round decided with that version. Wait for it a little.
            let mut waits = super::core::lock(&self.late_waits);
            let since = *waits.entry(id).or_insert_with(std::time::Instant::now);
            if since.elapsed() < self.late_version_wait {
                return Err(ApplyError::Retry(io::Error::other(
                    "late create: waiting for the file's version",
                )));
            }
        }
        super::core::lock(&self.late_waits).remove(&id);
        let incoming_ver = version_or_none(incoming);
        let local_ver = version_or_none(self.state().index.version(&local_id));
        if (incoming_ver, id) > (local_ver, local_id) {
            self.sideline_as_conflict(local_id, path)
                .map_err(ApplyError::Retry)?;
            self.backing
                .create(path, kind, attrs, rdev, target)
                .map_err(ApplyError::Retry)?;
            let mut st = self.state();
            st.index.insert(path, id);
            drop(st);
            self.cv.notify_all();
            Ok(true)
        } else {
            let name = fileid_conflict_name(path, id);
            if self.state().index.get(&name) == Some(id) && self.backing.exists(&name) {
                return Ok(false);
            }
            if !self.backing.exists(&name) {
                self.backing
                    .create(&name, kind, attrs, rdev, target)
                    .map_err(ApplyError::Retry)?;
            }
            let mut st = self.state();
            st.index.insert(&name, id);
            self.append(
                &mut st,
                Entry::Sideline {
                    id,
                    from: path.to_vec(),
                    to: name,
                },
            );
            drop(st);
            self.cv.notify_all();
            Ok(true)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflict_names() {
        let t = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_790_000_000);
        assert_eq!(
            conflict_name(b"d/f.txt", 3, t),
            b"d/f.txt.syncfs-conflict-3-20260921T141320Z".to_vec()
        );
        assert_eq!(
            fileid_conflict_name(
                b"f",
                FileId([
                    0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
                    0x0e, 0x0f, 0x10
                ])
            ),
            b"f.syncfs-conflict-0102030405060708090a0b0c0d0e0f10".to_vec()
        );
    }

    #[test]
    fn conflict_copy_paths_are_recognised() {
        assert!(is_conflict_copy_path(
            b"b/f0.syncfs-conflict-d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1"
        ));
        assert!(is_conflict_copy_path(
            b"d/f.txt.syncfs-conflict-3-20260921T141320Z"
        ));
        assert!(!is_conflict_copy_path(b"b/f0"));
        assert!(!is_conflict_copy_path(b"b/f3"));
    }
}
