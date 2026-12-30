//! Replication over the network: sending this node's journal, applying
//! peers' journals, and serving and pulling blocks and block hashes.

use std::collections::BTreeMap;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::mpsc;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use crate::config::NodeId;
use crate::net::wire::{
    Attrs, BlockHash, Entry, FileId, FileMeta, Message, Presence, PullMode, Version,
};

use super::backing::{hash_block, Backing};
use super::core::{lock, Repl};
use super::journal::Record;
use super::ranges::Ranges;
use super::relay::Queued;

/// Unacknowledged journal entries in flight per peer.
const SEND_WINDOW: u64 = 256;
/// Resend from the last acknowledged entry after this long without one.
const RESEND_AFTER: Duration = Duration::from_secs(10);
/// How often a waiting request checks that its connection is still there.
const RPC_POLL: Duration = Duration::from_millis(100);
/// Data per block pull and per hash reply.
const PULL_BYTES: u64 = 4 << 20;
const HASH_BYTES: u64 = 256 << 20;

/// How often positions go to each data peer, and how often a node asks
/// a relay for the entries of an origin it cannot reach.
const POSITIONS_EVERY: Duration = Duration::from_secs(1);
const RELAY_POLL: Duration = Duration::from_millis(300);
/// Entries per origin in one answer to `CatchUpRequest`.
const RELAY_BATCH: usize = 256;

pub(crate) fn start(repl: &Arc<Repl>) {
    let weak = Arc::downgrade(repl);
    test_handler_delay();
    repl.net.add_handler(
        Message::is_repl,
        Arc::new(move |from, msg| {
            if let Some(r) = weak.upgrade() {
                r.receive(from, msg);
            }
        }),
    );
    let mut threads = lock(&repl.threads);
    for &p in &repl.peers {
        let weak = Arc::downgrade(repl);
        threads.push(
            std::thread::Builder::new()
                .name(format!("syncfs-repl-tx-{p}"))
                .spawn(move || send_loop(weak, p))
                .expect("spawning a replication sender"),
        );
    }
    let weak = Arc::downgrade(repl);
    threads.push(
        std::thread::Builder::new()
            .name("syncfs-repl-relay".into())
            .spawn(move || relay_loop(weak))
            .expect("spawning the relay puller"),
    );
    let weak = Arc::downgrade(repl);
    threads.push(
        std::thread::Builder::new()
            .name("syncfs-repl-suspects".into())
            .spawn(move || super::fresh::suspect_loop(weak))
            .expect("spawning the suspect checker"),
    );
    let weak = Arc::downgrade(repl);
    threads.push(
        std::thread::Builder::new()
            .name("syncfs-repl-place".into())
            .spawn(move || super::place::placement_loop(weak))
            .expect("spawning the placement checker"),
    );
    let weak = Arc::downgrade(repl);
    threads.push(
        std::thread::Builder::new()
            .name("syncfs-repl-repair".into())
            .spawn(move || super::repair::repair_loop(weak))
            .expect("spawning the stale-record repair"),
    );
}

/// What a send loop last gossiped: the session, when, and the positions.
type PositionsSent = Option<(u64, Instant, Vec<(NodeId, u64)>)>;

fn send_loop(weak: Weak<Repl>, peer: NodeId) {
    let mut session = 0u64;
    let mut sent = 0u64;
    let mut last_acked = 0u64;
    let mut last_progress = Instant::now();
    let mut positions_sent: PositionsSent = None;
    let mut dropped = false;
    loop {
        let Some(r) = weak.upgrade() else { return };
        if r.stopping() {
            return;
        }
        let snap = r.net.snapshot();
        let role = snap
            .peers
            .iter()
            .find(|p| p.id == peer)
            .and_then(|p| p.role);
        if role.is_some_and(|ro| !ro.data) {
            if !dropped {
                log::info!("replication: node {peer} stores no data; not replicating to it");
                dropped = true;
                let mut st = r.state();
                st.dirty.drop_peer(peer);
                st.journal.drop_peer(peer);
                st.relay.drop_peer(peer);
            }
            let st = r.state();
            let _ = r.cv.wait_timeout(st, Duration::from_millis(500));
            continue;
        }
        if dropped && role.is_some() {
            // Restarted with a backing directory (it rebuilds from peers).
            log::info!("replication: node {peer} stores data now; replicating to it");
            dropped = false;
            r.add_data_peer(peer);
        }
        let s = r.net.session_of(peer);
        if s != session {
            // New connection (or none): resend from the last acknowledged
            // entry; pulls in flight on the old one are lost.
            session = s;
            let mut st = r.state();
            st.dirty.restore(peer);
            sent = st.journal.acked(peer);
        }
        if s != 0 && role.is_some() {
            // Positions: on a new connection, on a change, and now and then.
            let pos = r.positions();
            let due = match &positions_sent {
                None => true,
                Some((sess, at, last)) => {
                    *sess != s
                        || (*last != pos && at.elapsed() >= POSITIONS_EVERY)
                        || at.elapsed() >= POSITIONS_EVERY * 5
                }
            };
            if due {
                r.net.send(
                    peer,
                    Message::Positions {
                        applied: pos.clone(),
                    },
                );
                positions_sent = Some((s, Instant::now(), pos));
            }
        }
        if s != 0 {
            let st = r.state();
            let acked = st.journal.acked(peer);
            if acked != last_acked {
                last_acked = acked;
                last_progress = Instant::now();
            }
            sent = sent.max(acked);
            if sent > acked && last_progress.elapsed() > RESEND_AFTER {
                sent = acked;
                last_progress = Instant::now();
            }
            let room = SEND_WINDOW.saturating_sub(sent - acked) as usize;
            let batch = st.journal.sendable(sent, room);
            drop(st);
            for (seq, rec) in batch {
                let since = entry_since(&rec.entry);
                if since > crate::net::protocol::BASELINE && r.net.protocol_target() < since {
                    // Issue #43: not sent to a cluster below the protocol that has it.
                    break;
                }
                if !r.net.send_at(
                    peer,
                    Message::JournalEntry {
                        origin: r.me,
                        seq,
                        deps: rec.deps,
                        entry: rec.entry,
                    },
                    since,
                ) {
                    break;
                }
                sent = seq;
            }
        }
        let st = r.state();
        let _ = r.cv.wait_timeout(st, Duration::from_millis(100));
    }
}

impl Repl {
    /// Replicates to `peer` from now on (it may have stored no data so far).
    pub(crate) fn add_data_peer(&self, peer: NodeId) {
        let mut st = self.state();
        st.dirty.add_peer(peer);
        st.journal.add_peer(peer);
        st.relay.add_peer(peer);
    }

    /// What this node tells peers in `Positions`.
    pub(crate) fn positions(&self) -> Vec<(NodeId, u64)> {
        let st = self.state();
        let mut p: Vec<(NodeId, u64)> = st.applied_durable.iter().map(|(o, s)| (*o, *s)).collect();
        p.push((self.me, st.journal.durable()));
        p
    }

    pub(crate) fn receive(self: &Arc<Self>, from: NodeId, msg: Message) {
        match msg {
            Message::JournalEntry {
                origin,
                seq,
                deps,
                entry,
            } if origin != self.me && self.peers.contains(&origin) => {
                // From the origin, or forwarded by `from`.
                let mut inbox = lock(&self.inbox);
                let ib = inbox.entry(origin).or_default();
                ib.insert(
                    origin,
                    seq,
                    Queued {
                        deps,
                        entry,
                        via: from,
                    },
                );
                if !ib.worker {
                    ib.worker = true;
                    let weak = Arc::downgrade(self);
                    let spawned = std::thread::Builder::new()
                        .name(format!("syncfs-repl-rx-{origin}"))
                        .spawn(move || apply_loop(weak, origin));
                    match spawned {
                        Ok(h) => lock(&self.threads).push(h),
                        Err(e) => {
                            ib.worker = false;
                            log::error!("replication: cannot start applier for node {origin}: {e}");
                        }
                    }
                }
                drop(inbox);
                self.cv.notify_all();
            }
            Message::Positions { applied } => {
                let session = self.net.session_of(from);
                self.state().relay.learn(from, &applied);
                self.positions_heard(from, session);
                self.cv.notify_all();
            }
            Message::CatchUpRequest { req, .. } if self.is_rebuilding() => {
                // Its entries may be ahead of its data: not a relay yet.
                self.net.send(from, Message::CatchUpDone { req });
            }
            Message::TreeRequest { req, after } => {
                let me = Arc::clone(self);
                let _ = std::thread::Builder::new()
                    .name("syncfs-repl-tree".into())
                    .spawn(move || me.serve_tree(from, req, after));
            }
            Message::CatchUpRequest { req, since } => {
                let batches: Vec<(NodeId, Vec<(u64, Record)>)> = {
                    let st = self.state();
                    since
                        .iter()
                        .filter(|(o, _)| *o != self.me && *o != from)
                        .map(|&(o, after)| (o, st.relay.serve(o, after, RELAY_BATCH)))
                        .collect()
                };
                let mut n = 0;
                for (origin, entries) in batches {
                    for (seq, rec) in entries {
                        n += 1;
                        let since = entry_since(&rec.entry);
                        if since > crate::net::protocol::BASELINE
                            && self.net.protocol_target() < since
                        {
                            // Issue #43: not sent to a cluster below the protocol that has it.
                            break;
                        }
                        self.net.send_at(
                            from,
                            Message::JournalEntry {
                                origin,
                                seq,
                                deps: rec.deps,
                                entry: rec.entry,
                            },
                            since,
                        );
                    }
                }
                self.state().counters.entries_forwarded += n;
                self.net.send(from, Message::CatchUpDone { req });
            }
            Message::CatchUpDone { .. } => {}
            Message::JournalAck { origin, seq } if origin == self.me => self.on_ack(from, seq),
            Message::BlockPull { req, file, mode } => {
                let me = Arc::clone(self);
                let _ = std::thread::Builder::new()
                    .name("syncfs-repl-serve".into())
                    .spawn(move || me.serve_pull(from, req, file, mode));
            }
            Message::HashRequest {
                req,
                file,
                from: first,
                block_size,
            } => {
                let me = Arc::clone(self);
                let _ = std::thread::Builder::new()
                    .name("syncfs-repl-hash".into())
                    .spawn(move || me.serve_hashes(from, req, file, first, block_size));
            }
            Message::BlockData { req, .. }
            | Message::BlockDone { req, .. }
            | Message::HashReply { req, .. }
            | Message::TreeReply { req, .. } => {
                let tx = lock(&self.rpc).get(&req).cloned();
                if let Some(tx) = tx {
                    let _ = tx.send(msg);
                }
            }
            other => log::debug!("replication: unexpected {} from node {from}", other.kind()),
        }
    }

    pub(crate) fn on_ack(&self, peer: NodeId, seq: u64) {
        let mut announce = Vec::new();
        {
            let mut st = self.state();
            let st = &mut *st;
            let done = super::core::on_journal_ack(
                &mut st.journal,
                &mut st.dirty,
                &st.awaiting,
                peer,
                seq,
            );
            let peers: Vec<NodeId> = st.journal.peers().collect();
            for (s, id, v) in done {
                // This node holds what it journaled while it has a record
                // of the file (`holders` is not kept over a restart, so add
                // it again); without one it no longer does, and the set
                // sent without it says so (see `on_holders_from`).
                let here = st.index.has_record(&id);
                let h = st.holders.entry((id, v)).or_default();
                let me_changed = if here {
                    h.insert(self.me)
                } else {
                    h.remove(&self.me)
                };
                if h.insert(peer) || me_changed {
                    announce.push((id, v, h.iter().copied().collect::<Vec<_>>()));
                }
                if peers.iter().all(|p| h.contains(p)) {
                    st.awaiting.remove(&s);
                    st.holders.remove(&(id, v));
                }
            }
        }
        for (id, v, h) in announce {
            self.announce_holders(id, v, h);
        }
        self.cv.notify_all();
    }

    /// Sends `msg` (which carries `req`) to `peer` and returns the
    /// receiver for the answers.
    pub(crate) fn call(&self, peer: NodeId, req: u64, msg: Message) -> io::Result<Rpc<'_>> {
        let (tx, rx) = mpsc::channel();
        lock(&self.rpc).insert(req, tx);
        let rpc = Rpc {
            repl: self,
            req,
            rx,
            peer,
            session: self.net.session_of(peer),
        };
        if !self.net.send(peer, msg) {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                format!("node {peer} is not connected"),
            ));
        }
        Ok(rpc)
    }

    pub(crate) fn req(&self) -> u64 {
        self.next_req
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    fn pull_max_blocks(&self) -> u64 {
        (PULL_BYTES / self.block_size).max(1)
    }

    /// Whether a `BlockPull` for `file` should be answered as
    /// definitively gone: this node has no live record of the FileId
    /// (it was dropped or never known) or only a tombstone. A rebuild,
    /// or a live record whose backing cannot be opened, is not gone.
    pub(crate) fn pull_is_gone(&self, file: &FileId) -> bool {
        if self.rebuild_missing(file) {
            return false;
        }
        self.state().index.rec(file).is_none()
    }

    /// Where `file`, indexed at `path`, is on disk now. A local rename is
    /// journaled, and the index moved to the new names, before its syscall
    /// (see prepare_rename). While it is in flight, the moved file and
    /// everything below a moved directory are still at the old path, so
    /// serving them by the indexed path would read whatever is at the new
    /// path, often the file the rename replaces (#73).
    fn disk_path(&self, st: &super::core::State, file: FileId, path: Vec<u8>) -> Vec<u8> {
        use super::files::under;
        use super::prepare::InflightOp;
        let Some(InflightOp::Rename {
            from, to, flags, ..
        }) = st.inflight.as_ref().map(|i| &i.op)
        else {
            return path;
        };
        let rebase = |p: &[u8], prefix: &[u8], dest: &[u8]| {
            let mut out = dest.to_vec();
            out.extend_from_slice(&p[prefix.len()..]);
            out
        };
        if *flags & libc::RENAME_EXCHANGE != 0 {
            if under(&path, to) {
                return rebase(&path, to, from);
            }
            if under(&path, from) {
                return rebase(&path, from, to);
            }
            return path;
        }
        // The destination may be a directory above the source, whose other
        // children stay where they are. The moved entry itself always ends
        // up at the destination.
        let moved =
            under(&path, to) && !(under(to, from) && path != *to && self.backing.exists(&path));
        if moved && st.index.get(&path) == Some(file) {
            return rebase(&path, to, from);
        }
        path
    }

    /// Sends an answer of serve_pull or serve_hashes.
    fn serve_send(&self, peer: NodeId, msg: Message) {
        #[cfg(test)]
        if let Some(sent) = super::core::lock(&self.test_served).as_mut() {
            sent.push(msg);
            return;
        }
        self.net.send(peer, msg);
    }

    /// Whether `file` is the new FileId of a local create that is in
    /// flight. A create is journaled, and the new FileId indexed at the
    /// path, before its syscall (see prepare_create). Until the syscall
    /// has made the file, or the failed create has been undone, the path
    /// may still hold another file, so serving the new FileId by its
    /// indexed path could send that other file's bytes (#75). The inflight
    /// marker is set by prepare_create and cleared by confirm, abort, or
    /// the retraction of an undurable entry, so it covers the window on
    /// every exit path. Startup recovers a leftover marker before serving.
    fn create_in_flight(&self, st: &super::core::State, file: FileId) -> bool {
        matches!(
            st.inflight.as_ref().map(|i| &i.op),
            Some(super::prepare::InflightOp::Create { id, .. }) if *id == file
        )
    }

    fn serve_pull(&self, peer: NodeId, req: u64, file: FileId, mode: PullMode) {
        // A rebuilding node has nothing to serve of a file it lacks.
        let lacking = self.rebuild_missing(&file);
        let (blocks, more, path, version, creating) = {
            let mut st = self.state();
            let path = st
                .index
                .path_of(&file)
                .map(<[u8]>::to_vec)
                .map(|p| self.disk_path(&st, file, p))
                .filter(|_| !lacking);
            let version = st.index.version(&file);
            let creating = self.create_in_flight(&st, file);
            match mode {
                PullMode::Discard(v) => {
                    st.dirty.discard(peer, file, v);
                    (Ranges::default(), false, path, version, creating)
                }
                PullMode::Dirty { restart } => {
                    if restart {
                        st.dirty.restore(peer);
                    }
                    if path.is_none() {
                        st.dirty.forget(file);
                    }
                    let (r, more) = st.dirty.take_for_pull(peer, file, self.pull_max_blocks());
                    (r, more, path, version, creating)
                }
                PullMode::Ranges(list) => {
                    let mut r: Ranges = list.into_iter().collect();
                    let r = r.take_front(self.pull_max_blocks());
                    (r, false, path, version, creating)
                }
            }
        };
        let mut size = 0;
        let mut count = 0u64;
        // Not there yet while its create is in flight (#75): answer as a
        // miss, never as gone (the new FileId has a live record).
        let path = if creating { None } else { path };
        let found = match path.as_deref().map(|p| self.backing.open_read(p)) {
            Some(Ok(f)) => {
                size = f.metadata().map(|m| m.len()).unwrap_or(0);
                let mut sent = 0u64;
                for n in blocks.iter().flat_map(|(a, b)| a..b) {
                    let data = match Backing::read_block(&f, n, self.block_size) {
                        Ok(d) => d,
                        Err(e) => {
                            log::warn!("replication: reading block {n} of {file}: {e}");
                            break;
                        }
                    };
                    sent += data.len() as u64;
                    count += 1;
                    self.serve_send(
                        peer,
                        Message::BlockData {
                            req,
                            block: n,
                            hash: hash_block(&data),
                            data,
                        },
                    );
                }
                let mut st = self.state();
                st.counters.blocks_sent += count;
                st.counters.bytes_sent += sent;
                true
            }
            _ => false,
        };
        let gone = self.pull_is_gone(&file);
        self.serve_send(
            peer,
            Message::BlockDone {
                req,
                blocks: count,
                found,
                size,
                version,
                more,
                gone: gone && !found,
            },
        );
    }

    fn hash_max(&self, block_size: u64) -> u64 {
        (HASH_BYTES / block_size.max(1)).clamp(1, 65536)
    }

    fn serve_hashes(&self, peer: NodeId, req: u64, file: FileId, first: u64, block_size: u64) {
        let (path, version, lineage, removed) = {
            let st = self.state();
            (
                st.index
                    .path_of(&file)
                    .map(<[u8]>::to_vec)
                    .map(|p| self.disk_path(&st, file, p)),
                st.index.version(&file),
                match st.index.deletion(&file) {
                    Some(d)
                        if self.preserve_enabled()
                            && d.version == st.index.version(&file)
                            && !d.lineage.is_empty() =>
                    {
                        d.lineage[d.lineage.len().saturating_sub(super::files::LINEAGE)..].to_vec()
                    }
                    _ => st.index.lineage(&file),
                },
                st.index.tombstone(&file).is_some(),
            )
        };
        // A deletion made without fetching the newest version lacks that
        // version's ancestry. Send what this node knows of it in the same
        // field (issue #131).
        let lineage = if self.preserve_enabled() && removed {
            let d = self.state().index.deletion(&file);
            match d {
                Some(d) if d.version == version => self.complete_deletion(file, &d).lineage,
                _ => lineage,
            }
        } else {
            lineage
        };
        let creating = {
            let st = self.state();
            self.create_in_flight(&st, file)
        };
        let reply =
            |presence, size, attrs, hashes: Vec<BlockHash>, more, xattrs| Message::HashReply {
                req,
                presence,
                version,
                meta: FileMeta { size, attrs },
                from: first,
                hashes,
                more,
                xattrs,
                lineage: lineage.clone(),
            };
        // Not there yet while its create is in flight (#75): Missing, as
        // for a rebuilding node, which the requester treats as transient.
        if creating || self.rebuild_missing(&file) {
            let msg = reply(
                Presence::Missing,
                0,
                Attrs::default(),
                Vec::new(),
                false,
                Vec::new(),
            );
            self.serve_send(peer, msg);
            return;
        }
        let msg = (|| {
            let path = path?;
            let st = self.backing.stat(&path).ok()?;
            let attrs = super::backing::attrs_of(&st);
            let size = st.st_size as u64;
            if block_size != self.block_size {
                log::warn!("replication: node {peer} uses another block_size; cannot compare");
                return None;
            }
            let total = size.div_ceil(block_size);
            let f = self.backing.open_read(&path).ok()?;
            let end = total.min(first.saturating_add(self.hash_max(block_size)));
            let mut hashes = Vec::new();
            for n in first..end {
                hashes.push(hash_block(&Backing::read_block(&f, n, block_size).ok()?));
            }
            let xattrs = if first == 0 {
                match self.backing.xattrs(&path) {
                    Ok(x) => x,
                    Err(e) => {
                        log::warn!("replication: reading xattrs of {file}: {e}");
                        return None;
                    }
                }
            } else {
                Vec::new()
            };
            Some(reply(
                Presence::Found,
                size,
                attrs,
                hashes,
                end < total,
                xattrs,
            ))
        })()
        .unwrap_or_else(|| {
            let presence = if removed {
                Presence::Removed
            } else {
                Presence::Absent
            };
            reply(presence, 0, Attrs::default(), Vec::new(), false, Vec::new())
        });
        self.serve_send(peer, msg);
    }

    /// Asks `peer` for every block hash of `file`.
    pub(crate) fn remote_hashes(&self, peer: NodeId, file: FileId) -> io::Result<RemoteFile> {
        let mut out = RemoteFile::default();
        loop {
            let req = self.req();
            let rpc = self.call(
                peer,
                req,
                Message::HashRequest {
                    req,
                    file,
                    from: out.hashes.len() as u64,
                    block_size: self.block_size,
                },
            )?;
            match rpc.recv()? {
                Message::HashReply {
                    presence,
                    version,
                    meta,
                    hashes,
                    more,
                    xattrs,
                    lineage,
                    ..
                } => {
                    let why = match presence {
                        Presence::Found => None,
                        Presence::Removed => {
                            out.version = version;
                            out.lineage = lineage;
                            out.removed = true;
                            return Ok(out);
                        }
                        Presence::Missing => {
                            // Not a "gone": ask again or elsewhere.
                            return Err(io::Error::new(
                                io::ErrorKind::WouldBlock,
                                super::fresh::Missing,
                            ));
                        }
                        Presence::Absent => Some("does not have"),
                    };
                    if let Some(why) = why {
                        return Err(io::Error::new(
                            io::ErrorKind::NotFound,
                            Absent(format!("node {peer} {why} {file}")),
                        ));
                    }
                    out.version = version;
                    out.lineage = lineage;
                    out.size = meta.size;
                    out.attrs = meta.attrs;
                    if out.hashes.is_empty() {
                        out.xattrs = xattrs;
                    }
                    out.hashes.extend(hashes);
                    if !more {
                        return Ok(out);
                    }
                }
                other => return Err(io::Error::other(format!("unexpected {}", other.kind()))),
            }
        }
    }

    /// Pulls blocks of `file` from `peer` into `out`. Returns the peer's
    /// size, version and whether it has more dirty blocks for us.
    pub(crate) fn pull(
        &self,
        peer: NodeId,
        file: FileId,
        mode: PullMode,
        out: &std::fs::File,
    ) -> io::Result<Pulled> {
        let req = self.req();
        let rpc = self.call(peer, req, Message::BlockPull { req, file, mode })?;
        let mut bytes = 0u64;
        let mut blocks = 0u64;
        // The end, once it came; blocks may still follow it (see
        // `Message::BlockDone`).
        let mut done: Option<(u64, Pulled)> = None;
        loop {
            if let Some((want, _)) = &done {
                if blocks >= *want {
                    break;
                }
            }
            match rpc.recv()? {
                Message::BlockData {
                    block, hash, data, ..
                } => {
                    if hash_block(&data) != hash {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("block {block} of {file} from node {peer}: checksum mismatch"),
                        ));
                    }
                    out.write_all_at(&data, block * self.block_size)?;
                    bytes += data.len() as u64;
                    blocks += 1;
                }
                Message::BlockDone {
                    blocks: want,
                    found,
                    size,
                    version,
                    more,
                    gone,
                    ..
                } => {
                    done = Some((
                        want,
                        Pulled {
                            found,
                            size,
                            version,
                            more,
                            gone,
                        },
                    ));
                }
                other => return Err(io::Error::other(format!("unexpected {}", other.kind()))),
            }
        }
        let mut st = self.state();
        st.counters.blocks_received += blocks;
        st.counters.bytes_received += bytes;
        Ok(done.expect("loop ends with the answer").1)
    }
}

#[derive(Default, Debug)]
pub(crate) struct RemoteFile {
    pub version: Option<Version>,
    pub size: u64,
    pub attrs: Attrs,
    pub hashes: Vec<BlockHash>,
    pub xattrs: Vec<(Vec<u8>, Vec<u8>)>,
    pub lineage: Vec<Version>,
    /// The file was removed at `version` there.
    pub removed: bool,
}

/// A peer answered that it has no record of the file.
#[derive(Debug)]
pub(crate) struct Absent(pub(crate) String);

impl std::fmt::Display for Absent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Absent {}

pub(crate) struct Pulled {
    pub found: bool,
    pub size: u64,
    #[allow(dead_code)]
    pub version: Option<Version>,
    pub more: bool,
    /// Definitive: the sender has no record or only a tombstone.
    /// See [`Message::BlockDone`].
    pub gone: bool,
}

/// Answers to one request; unregisters on drop.
pub(crate) struct Rpc<'a> {
    repl: &'a Repl,
    req: u64,
    rx: mpsc::Receiver<Message>,
    peer: NodeId,
    /// The connection the request went out on: answers cannot come once
    /// it is gone.
    session: u64,
}

impl Rpc<'_> {
    pub fn recv(&self) -> io::Result<Message> {
        let deadline = Instant::now() + self.repl.rpc_timeout;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.rx.recv_timeout(left.min(RPC_POLL)) {
                Ok(m) => return Ok(m),
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            if self.repl.net.session_of(self.peer) != self.session {
                return Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    format!("node {} went away", self.peer),
                ));
            }
            if left.is_zero() {
                break;
            }
        }
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "no answer from peer",
        ))
    }
}

impl Drop for Rpc<'_> {
    fn drop(&mut self) {
        lock(&self.repl.rpc).remove(&self.req);
    }
}

/// Why applying an entry did not complete.
pub(crate) enum ApplyError {
    /// Try again later (peer unreachable, timeout).
    Retry(io::Error),
    /// Give up on this entry.
    Skip(io::Error),
}

/// An entry retried this long is reported (once) as stuck.
const STUCK_AFTER: Duration = Duration::from_secs(10);

/// `SYNCFS_TEST_HOLD_APPLY` is a path. While that file exists, peer journal
/// entries are received but not applied. Tests use it to hold a lock
/// handoff open. Unset, this does nothing. The variable is read once, so
/// it has to be set before the daemon starts.
fn test_apply_held() -> bool {
    static HOLD: std::sync::OnceLock<Option<std::path::PathBuf>> = std::sync::OnceLock::new();
    HOLD.get_or_init(|| {
        std::env::var_os("SYNCFS_TEST_HOLD_APPLY")
            .filter(|p| !p.is_empty())
            .map(std::path::PathBuf::from)
    })
    .as_ref()
    .is_some_and(|p| p.exists())
}

fn apply_loop(weak: Weak<Repl>, origin: NodeId) {
    let mut backoff = Duration::from_millis(50);
    // The entry being retried: (seq, since, reported).
    let mut retrying: Option<(u64, Instant, bool)> = None;
    loop {
        let Some(r) = weak.upgrade() else { return };
        if r.stopping() {
            return;
        }
        if r.rebuild_holds_entries() {
            // The tree is being made; its positions say where to go on.
            let st = r.state();
            let _ = r.cv.wait_timeout(st, Duration::from_millis(200));
            continue;
        }
        if test_apply_held() {
            // A test is holding apply open so a lock handoff can be caught
            // mid-wait. Entries stay in the inbox until the file is removed.
            let st = r.state();
            let _ = r.cv.wait_timeout(st, Duration::from_millis(20));
            continue;
        }
        // The next entry to apply, if it and its dependencies are here.
        let next = {
            let (applied, all) = {
                let st = r.state();
                (
                    st.applied.get(&origin).copied().unwrap_or(0),
                    st.applied.clone(),
                )
            };
            lock(&r.inbox)
                .entry(origin)
                .or_default()
                .next(r.me, applied, &all)
        };
        let Some((seq, q)) = next else {
            // Acknowledge again whatever is applied (the ack may be lost).
            let applied = r.state().applied.get(&origin).copied().unwrap_or(0);
            if applied > 0 {
                r.net.send(
                    origin,
                    Message::JournalAck {
                        origin,
                        seq: applied,
                    },
                );
            }
            let st = r.state();
            let _ = r.cv.wait_timeout(st, Duration::from_millis(200));
            continue;
        };
        super::apply::preserve::DEPS_ENTRY.with(|d| d.set(Some((origin, seq))));
        let res = r.apply_with_deps(origin, q.via, &q.deps, &q.entry);
        super::apply::preserve::DEPS_ENTRY.with(|d| d.set(None));
        let done = |r: &Repl, ok: bool| {
            let mut st = r.state();
            if ok {
                st.counters.entries_applied += 1;
            }
            if q.via != origin {
                st.counters.entries_relayed += 1;
            }
            st.applied.insert(origin, seq);
            st.applied_changed = true;
            let file = match &q.entry {
                Entry::Preserve { .. } => None,
                e => super::apply::entry_file(e),
            };
            if let Some(id) = file {
                // A late entry (issue #54) leaves the stamp: the local
                // change stays unseen until an entry that saw it arrives.
                let late = st.index.stamp(&id).is_some_and(|(o, s)| {
                    o != origin && q.deps.iter().find(|(n, _)| *n == o).map_or(0, |(_, d)| *d) < s
                });
                if !late {
                    st.index.set_stamp(id, origin, seq);
                }
            }
            if matches!(
                q.entry,
                Entry::Create { .. }
                    | Entry::Link { .. }
                    | Entry::Remove { .. }
                    | Entry::Rename { .. }
                    | Entry::Sideline { .. }
                    | Entry::Preserve { .. }
            ) {
                r.placement_gen
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            st.relay.keep(
                origin,
                seq,
                Record {
                    deps: q.deps.clone(),
                    entry: q.entry.clone(),
                },
            );
            drop(st);
            // Durable before acknowledging.
            if r.flusher.flush_now().is_ok() {
                let mut st = r.state();
                let d = st.applied_durable.entry(origin).or_default();
                *d = (*d).max(seq);
                drop(st);
                r.net.send(origin, Message::JournalAck { origin, seq });
            }
            r.cv.notify_all();
        };
        match res {
            Ok(applied) => {
                backoff = Duration::from_millis(50);
                if !applied {
                    r.state().counters.entries_skipped += 1;
                }
                done(&r, applied);
            }
            Err(ApplyError::Skip(e)) => {
                log::warn!(
                    "replication: skipping entry {seq} from node {origin} ({:?}): {e}",
                    q.entry
                );
                r.state().counters.apply_errors += 1;
                done(&r, false);
            }
            Err(ApplyError::Retry(e)) => {
                log::debug!("replication: entry {seq} from node {origin}: {e}; retrying");
                let (since, reported) = match &mut retrying {
                    Some((s, since, reported)) if *s == seq => (*since, reported),
                    _ => {
                        let r = retrying.insert((seq, Instant::now(), false));
                        (r.1, &mut r.2)
                    }
                };
                if !*reported && since.elapsed() >= STUCK_AFTER {
                    *reported = true;
                    log::warn!(
                        "replication: entry {seq} from node {origin} still not applied after \
                         {}s ({e}); later entries from node {origin} wait for it: {:?}",
                        STUCK_AFTER.as_secs(),
                        q.entry
                    );
                }
                // A copy whose sender went away is dropped: the origin
                // resends on its next connection, and meanwhile the relay
                // loop asks a peer that has the entry.
                if r.data_peers_up().contains(&q.via) {
                    lock(&r.inbox)
                        .entry(origin)
                        .or_default()
                        .insert(origin, seq, q);
                }
                drop(r);
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_secs(2));
            }
        }
    }
}

/// The protocol version an entry needs to be sent.
fn entry_since(e: &crate::net::wire::Entry) -> u16 {
    use crate::net::wire::Entry;
    match e {
        Entry::Preserve { .. }
        | Entry::Rename {
            replaced: Some(_), ..
        } => crate::net::wire::PRESERVE_SINCE,
        _ => crate::net::protocol::BASELINE,
    }
}

/// Asks relays for the entries of origins this node cannot reach.
fn relay_loop(weak: Weak<Repl>) {
    loop {
        let Some(r) = weak.upgrade() else { return };
        if r.stopping() {
            return;
        }
        let up = r.data_peers_up();
        let mut ask: BTreeMap<NodeId, Vec<(NodeId, u64)>> = BTreeMap::new();
        {
            let st = r.state();
            let inbox = lock(&r.inbox);
            for &o in &r.peers {
                if up.contains(&o) {
                    continue;
                }
                let applied = st.applied.get(&o).copied().unwrap_or(0);
                if inbox.get(&o).is_some_and(|ib| ib.has(applied + 1)) {
                    continue;
                }
                let best = up
                    .iter()
                    .map(|&p| (st.relay.position(p, o), p))
                    .max()
                    .filter(|(pos, _)| *pos > applied);
                if let Some((_, p)) = best {
                    ask.entry(p).or_default().push((o, applied));
                }
            }
        }
        for (p, since) in ask {
            log::debug!("replication: asking node {p} for entries of {since:?}");
            let req = r.req();
            r.net.send(p, Message::CatchUpRequest { req, since });
        }
        let st = r.state();
        let _ = r.cv.wait_timeout(st, RELAY_POLL);
    }
}

/// `SYNCFS_TEST_HANDLER_DELAY_MS` delays registering the replication
/// handler by that many milliseconds, to widen the start-up window of
/// issue #72 (a peer's `Positions` dropped before the handler exists).
fn test_handler_delay() {
    if let Some(ms) = std::env::var("SYNCFS_TEST_HANDLER_DELAY_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        std::thread::sleep(Duration::from_millis(ms));
    }
}

#[cfg(test)]
mod serve_tests {
    use super::*;
    use crate::net::wire::NodeKind;
    use crate::repl::prepare::tests::{attrs_of_test, start as start_harness, Harness};

    /// The answers serve_pull and serve_hashes give for the file.
    fn served(h: &Harness, file: FileId) -> (Vec<Message>, Vec<Message>) {
        let repl = h.repl();
        *crate::repl::core::lock(&repl.test_served) = Some(Vec::new());
        repl.serve_pull(2, 1, file, PullMode::Ranges(vec![(0, 16)]));
        let pull = crate::repl::core::lock(&repl.test_served).take().unwrap();
        *crate::repl::core::lock(&repl.test_served) = Some(Vec::new());
        repl.serve_hashes(2, 2, file, 0, repl.block_size);
        let hashes = crate::repl::core::lock(&repl.test_served).take().unwrap();
        (pull, hashes)
    }

    fn new_id(h: &Harness, path: &[u8]) -> FileId {
        h.repl().state().index.get(path).expect("indexed")
    }

    /// #75: a create is journaled, and its new FileId indexed at the path,
    /// before its syscall. If another file is still at the path on disk
    /// (the create will fail with EEXIST), a peer that pulls or asks for
    /// the hashes of the new FileId meanwhile must not be served that
    /// other file: the answer is "not there yet", and never "gone".
    #[test]
    fn serve_while_a_create_is_in_flight_at_an_occupied_path() {
        let h = start_harness();
        std::fs::write(h.backing_path().join("f"), b"old\n").unwrap();
        h.repl()
            .prepare_create(b"f".to_vec(), NodeKind::File, attrs_of_test(), 0, b"")
            .unwrap();
        let id = new_id(&h, b"f");
        let (pull, hashes) = served(&h, id);
        let data: Vec<_> = pull
            .iter()
            .filter(|m| matches!(m, Message::BlockData { .. }))
            .collect();
        assert!(data.is_empty(), "served the other file's bytes: {data:?}");
        let done = pull
            .iter()
            .find_map(|m| match m {
                Message::BlockDone { found, gone, .. } => Some((*found, *gone)),
                _ => None,
            })
            .expect("BlockDone");
        assert_eq!(done, (false, false), "pull answer (found, gone)");
        match hashes.as_slice() {
            [Message::HashReply { presence, .. }] => {
                assert_eq!(*presence, Presence::Missing, "hash answer")
            }
            other => panic!("hash answer {other:?}"),
        }

        // The create fails (EEXIST) and is undone: nothing is in flight,
        // and the old file is served as itself again.
        h.repl().abort_namespace().unwrap();
        assert!(h.repl().state().inflight.is_none());
    }

    /// After its syscall and confirm, the created file is served normally.
    #[test]
    fn serve_after_a_create_is_confirmed() {
        let h = start_harness();
        h.repl()
            .prepare_create(b"g".to_vec(), NodeKind::File, attrs_of_test(), 0, b"")
            .unwrap();
        let id = new_id(&h, b"g");
        let (pull, _) = served(&h, id);
        assert!(pull.iter().any(|m| matches!(
            m,
            Message::BlockDone {
                found: false,
                gone: false,
                ..
            }
        )));
        std::fs::write(h.backing_path().join("g"), b"new\n").unwrap();
        h.repl().end_namespace(Some(b"g")).unwrap();
        let (pull, hashes) = served(&h, id);
        assert!(
            pull.iter()
                .any(|m| matches!(m, Message::BlockDone { found: true, .. })),
            "{pull:?}"
        );
        assert!(
            matches!(
                hashes.as_slice(),
                [Message::HashReply {
                    presence: Presence::Found,
                    ..
                }]
            ),
            "{hashes:?}"
        );
    }
}
