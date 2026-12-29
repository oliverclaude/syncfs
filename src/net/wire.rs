//! The node-to-node wire format.
//!
//! A connection starts with an 8-byte preamble in each direction: the magic
//! `SYNCFS` and the protocol version as a big-endian `u16`. The preamble
//! never changes, so any two versions can tell that they disagree. After it
//! come frames:
//!
//! ```text
//! +----------------------+------------------------------+
//! | length: u32, BE      | payload: postcard(Message)   |
//! +----------------------+------------------------------+
//! ```
//!
//! `length` counts the payload only, must be at least 1 and at most
//! [`MAX_FRAME_LEN`] ([`HANDSHAKE_MAX_FRAME_LEN`] before the handshake
//! completes). The payload must decode to exactly one [`Message`] with no
//! bytes left over. Any violation closes the connection.
//!
//! [`Message`] variants are identified by their position, so variants and
//! fields are only ever appended within a protocol version; anything else
//! bumps [`PROTOCOL_VERSION`].

use std::io::{self, Read, Write};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::protocol::Range;
use crate::config::NodeId;

pub const MAGIC: [u8; 6] = *b"SYNCFS";
pub const PROTOCOL_VERSION: u16 = 9;
/// The first protocol with the replaced file of a Rename and the Preserve
/// entry (issue #43).
pub const PRESERVE_SINCE: u16 = 9;
/// The preamble of the plain handshake (`Hello`/`Welcome`), which plain
/// protocol 7 builds speak. Stays 7 when the data protocol moves on.
pub const PLAIN_PREAMBLE: u16 = 7;
/// The preamble of the extended handshake (issue #33): `HelloExt` /
/// `WelcomeExt` carry each side's protocol range, and heartbeats carry the
/// cluster's protocol target. A handshake generation, not a protocol
/// version; the data protocol is negotiated inside it.
pub const EXTENDED_PREAMBLE: u16 = 0x8001;
pub const PREAMBLE_LEN: usize = 8;
/// Largest payload: a 16 MiB block (the largest `block_size`) plus headroom.
pub const MAX_FRAME_LEN: u32 = 32 << 20;
/// Largest payload accepted before the peer is authenticated.
pub const HANDSHAKE_MAX_FRAME_LEN: u32 = 64 << 10;

#[derive(Debug, Error)]
pub enum WireError {
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("not a syncfs peer (bad magic)")]
    BadMagic,
    #[error("frame of {0} bytes exceeds the limit of {1}")]
    TooLarge(u32, u32),
    #[error("empty frame")]
    Empty,
    #[error("undecodable frame: {0}")]
    Decode(#[from] postcard::Error),
    #[error("{0} trailing bytes after the message")]
    Trailing(usize),
    #[error("no framing for protocol {0}")]
    UnknownVersion(u16),
}

impl WireError {
    /// The peer closed the connection cleanly between frames.
    pub fn is_eof(&self) -> bool {
        matches!(self, WireError::Io(e) if e.kind() == io::ErrorKind::UnexpectedEof)
    }
}

/// The plain-handshake preamble.
pub fn preamble() -> [u8; PREAMBLE_LEN] {
    preamble_of(PLAIN_PREAMBLE)
}

/// A preamble announcing `v` ([`PLAIN_PREAMBLE`] or [`EXTENDED_PREAMBLE`]).
pub fn preamble_of(v: u16) -> [u8; PREAMBLE_LEN] {
    let mut p = [0; PREAMBLE_LEN];
    p[..6].copy_from_slice(&MAGIC);
    p[6..].copy_from_slice(&v.to_be_bytes());
    p
}

/// Checks the magic and returns the peer's protocol version.
pub fn parse_preamble(p: &[u8; PREAMBLE_LEN]) -> Result<u16, WireError> {
    if p[..6] != MAGIC {
        return Err(WireError::BadMagic);
    }
    Ok(u16::from_be_bytes([p[6], p[7]]))
}

/// Encodes `msg` as one frame (length prefix included).
pub fn encode(msg: &Message) -> Vec<u8> {
    let mut out = vec![0; 4];
    out = postcard::to_extend(msg, out).expect("serializing to a Vec cannot fail");
    let len = (out.len() - 4) as u32;
    out[..4].copy_from_slice(&len.to_be_bytes());
    out
}

/// Decodes one frame payload (without the length prefix).
pub fn decode_payload(payload: &[u8]) -> Result<Message, WireError> {
    if payload.is_empty() {
        return Err(WireError::Empty);
    }
    let (msg, rest) = postcard::take_from_bytes(payload)?;
    if !rest.is_empty() {
        return Err(WireError::Trailing(rest.len()));
    }
    Ok(msg)
}

fn check_len(len: u32, max: u32) -> Result<usize, WireError> {
    match len {
        0 => Err(WireError::Empty),
        n if n > max => Err(WireError::TooLarge(n, max)),
        n => Ok(n as usize),
    }
}

pub fn write_frame(w: &mut impl Write, msg: &Message) -> io::Result<()> {
    w.write_all(&encode(msg))
}

/// Reads one frame of at most `max` payload bytes.
pub fn read_frame(r: &mut impl Read, max: u32) -> Result<Message, WireError> {
    let mut len = [0; 4];
    r.read_exact(&mut len)?;
    let n = check_len(u32::from_be_bytes(len), max)?;
    let mut payload = vec![0; n];
    r.read_exact(&mut payload)?;
    decode_payload(&payload)
}

/// How message payloads are written at one protocol version. Protocol 8
/// is plain postcard ([`encode`] / [`decode_payload`]); protocol 7 is
/// plain postcard under the trailing-field rule ([`since_8`], issue
/// #40); a later version that changes shapes adds its own.
pub trait Dialect: Send + Sync {
    fn encode_payload(&self, msg: &Message, out: Vec<u8>) -> Vec<u8>;
    fn decode_payload(&self, payload: &[u8]) -> Result<Message, WireError>;
}

thread_local! {
    /// Set while a message is written or read at protocol 7 (see
    /// [`since_8`]).
    static AT_7: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Set while a message is written or read at protocol 7 or 8.
    static BEFORE_9: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The protocol 7 and 8 rule for fields added in protocol 9: as
/// since_8, the field is omitted and read back as None.
mod since_9 {
    use super::BEFORE_9;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer, T: Serialize>(v: &Option<T>, s: S) -> Result<S::Ok, S::Error> {
        if BEFORE_9.with(|a| a.get()) {
            s.serialize_unit()
        } else {
            v.serialize(s)
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
        d: D,
    ) -> Result<Option<T>, D::Error> {
        if BEFORE_9.with(|a| a.get()) {
            <()>::deserialize(d)?;
            Ok(None)
        } else {
            Option::<T>::deserialize(d)
        }
    }
}

fn before_9<T>(f: impl FnOnce() -> T) -> T {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            BEFORE_9.with(|a| a.set(self.0));
        }
    }
    let _reset = Reset(BEFORE_9.with(|a| a.replace(true)));
    f()
}

/// The protocol 7 rule for fields added in protocol 8 (issue #40): a
/// field marked `#[serde(with = "since_8")]` was appended after
/// everything protocol 7 has (it is the last field of its entry, and the
/// entry is the last field of the message), and at 7 it is written as a
/// unit (no bytes) and read back as `None`, so the bytes are protocol
/// 7's. Everywhere else (protocol 8, the journal on disk) it is an
/// `Option`. Today the marked fields are [`Entry::Attr::xattrs`],
/// [`Entry::Xattr::version`] and [`Entry::Xattr::mode_owner`] (issue
/// #54); a later trailing field follows the same rule by the same mark.
mod since_8 {
    use super::AT_7;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer, T: Serialize>(v: &Option<T>, s: S) -> Result<S::Ok, S::Error> {
        if AT_7.with(|a| a.get()) {
            s.serialize_unit()
        } else {
            v.serialize(s)
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
        d: D,
    ) -> Result<Option<T>, D::Error> {
        if AT_7.with(|a| a.get()) {
            <()>::deserialize(d)?;
            Ok(None)
        } else {
            Option::<T>::deserialize(d)
        }
    }
}

/// Runs `f` with messages written and read at protocol 7.
fn at_7<T>(f: impl FnOnce() -> T) -> T {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            AT_7.with(|a| a.set(self.0));
        }
    }
    let _reset = Reset(AT_7.with(|a| a.replace(true)));
    f()
}

/// Protocol 7: plain postcard under the protocol 7 trailing-field rule
/// ([`since_8`]).
struct Plain7;

impl Dialect for Plain7 {
    fn encode_payload(&self, msg: &Message, out: Vec<u8>) -> Vec<u8> {
        before_9(|| {
            at_7(|| postcard::to_extend(msg, out).expect("serializing to a Vec cannot fail"))
        })
    }
    fn decode_payload(&self, payload: &[u8]) -> Result<Message, WireError> {
        before_9(|| at_7(|| decode_payload(payload)))
    }
}

/// Protocol 8: protocol 9's trailing fields are omitted.
struct Plain8;

impl Dialect for Plain8 {
    fn encode_payload(&self, msg: &Message, out: Vec<u8>) -> Vec<u8> {
        before_9(|| postcard::to_extend(msg, out).expect("serializing to a Vec cannot fail"))
    }
    fn decode_payload(&self, payload: &[u8]) -> Result<Message, WireError> {
        before_9(|| decode_payload(payload))
    }
}

struct Plain;

impl Dialect for Plain {
    fn encode_payload(&self, msg: &Message, out: Vec<u8>) -> Vec<u8> {
        postcard::to_extend(msg, out).expect("serializing to a Vec cannot fail")
    }
    fn decode_payload(&self, payload: &[u8]) -> Result<Message, WireError> {
        decode_payload(payload)
    }
}

static TEST_DIALECTS: std::sync::RwLock<Vec<(u16, &'static dyn Dialect)>> =
    std::sync::RwLock::new(Vec::new());

/// The framing of protocol `v`, if this build has one.
pub fn dialect(v: u16) -> Option<&'static dyn Dialect> {
    if v == PROTOCOL_VERSION {
        return Some(&Plain);
    }
    if v == 7 {
        return Some(&Plain7);
    }
    if v == 8 {
        return Some(&Plain8);
    }
    TEST_DIALECTS
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .find(|(w, _)| *w == v)
        .map(|(_, d)| *d)
}

/// Tests only: defines the framing of a version this build does not have,
/// to exercise a switch (`tests/protocol.rs` fakes protocol 8). The first
/// definition of a version wins.
#[doc(hidden)]
pub fn define_test_dialect(v: u16, d: &'static dyn Dialect) {
    let mut l = TEST_DIALECTS.write().unwrap_or_else(|e| e.into_inner());
    if v != PROTOCOL_VERSION && v != 7 && v != 8 && !l.iter().any(|(w, _)| *w == v) {
        l.push((v, d));
    }
}

/// Writes `msg` as one frame at protocol `v`.
pub fn write_frame_at(w: &mut impl Write, msg: &Message, v: u16) -> Result<(), WireError> {
    let d = dialect(v).ok_or(WireError::UnknownVersion(v))?;
    let mut out = d.encode_payload(msg, vec![0; 4]);
    let len = (out.len() - 4) as u32;
    out[..4].copy_from_slice(&len.to_be_bytes());
    w.write_all(&out)?;
    Ok(())
}

/// Reads one frame of at most `max` payload bytes at protocol `v`.
pub fn read_frame_at(r: &mut impl Read, max: u32, v: u16) -> Result<Message, WireError> {
    let d = dialect(v).ok_or(WireError::UnknownVersion(v))?;
    let mut len = [0; 4];
    r.read_exact(&mut len)?;
    let n = check_len(u32::from_be_bytes(len), max)?;
    let mut payload = vec![0; n];
    r.read_exact(&mut payload)?;
    if payload.is_empty() {
        return Err(WireError::Empty);
    }
    d.decode_payload(&payload)
}

/// Incremental frame decoder for byte streams that arrive in pieces.
#[derive(Debug)]
pub struct FrameDecoder {
    buf: Vec<u8>,
    max: u32,
}

impl FrameDecoder {
    pub fn new(max: u32) -> Self {
        Self {
            buf: Vec::new(),
            max,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// The next complete frame, `None` if more bytes are needed. After an
    /// error the stream is unusable.
    pub fn next_frame(&mut self) -> Result<Option<Message>, WireError> {
        let Some(len) = self.buf.get(..4) else {
            return Ok(None);
        };
        let n = check_len(
            u32::from_be_bytes(len.try_into().expect("4 bytes")),
            self.max,
        )?;
        if self.buf.len() < 4 + n {
            return Ok(None);
        }
        let msg = decode_payload(&self.buf[4..4 + n]);
        self.buf.drain(..4 + n);
        msg.map(Some)
    }
}

/// Everything nodes say to each other.
///
/// Lock messages: `key` is the path relative to the mount root; `req`
/// identifies one attempt of the requesting node, and replies echo it.
/// They also carry file versions (see `crate::repl::version`): the request
/// names the file, grants say what the voter knows about its versions,
/// the confirm announces the version the holder's session will write, and
/// the release says whether it did.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum Message {
    /// First frame from the dialing node.
    Hello(Hello),
    /// Accepting node's answer to an acceptable `Hello`.
    Welcome(Welcome),
    /// Accepting node refuses the connection; it closes right after.
    Reject(Reject),
    /// Sent every `heartbeat_interval` in both directions.
    Heartbeat(Heartbeat),
    /// The sender is shutting down; the receiver marks it down at once.
    Goodbye {
        reason: String,
    },

    // Whole-file locks (see `crate::lock`).
    /// Phase 1: asks a voter for a provisional grant.
    LockRequest {
        req: u64,
        key: Vec<u8>,
        ballot: Ballot,
        /// The file at `key`, if it exists on the requester.
        file: Option<FileId>,
    },
    /// Phase 1 reply: provisional grant.
    LockGrant {
        req: u64,
        ballot: Ballot,
        /// What this voter knows about the requested file's versions.
        known: Option<VersionInfo>,
        /// Journal heads of the nodes that released conflicting keys: the
        /// new holder applies their journals that far first (see
        /// `crate::lock::handoff`).
        after: Vec<(NodeId, u64)>,
    },
    /// Refusal of a request, confirmation or renewal; also sent unasked
    /// when an older ballot preempts a provisional grant.
    LockDeny {
        req: u64,
        ballot: Ballot,
        reason: DenyReason,
        holder: Option<NodeId>,
    },
    /// Phase 2: turns the provisional grant into a lease.
    LockConfirm {
        req: u64,
        key: Vec<u8>,
        ballot: Ballot,
        lease_ms: u64,
        /// The version this lock session will write, if it writes.
        version: Option<(FileId, Version)>,
    },
    /// Phase 2 reply: the lease started when the voter received the confirm.
    LockConfirmed {
        req: u64,
        ballot: Ballot,
    },
    /// Extends a confirmed lease by `lease_ms` from receipt.
    LockRenew {
        req: u64,
        key: Vec<u8>,
        ballot: Ballot,
        lease_ms: u64,
    },
    LockRenewed {
        req: u64,
        ballot: Ballot,
    },
    /// Drops whatever grant `ballot` has for `key`.
    LockRelease {
        key: Vec<u8>,
        ballot: Ballot,
        /// Whether the announced version was written.
        outcome: Option<Outcome>,
        /// The releasing node's journal head (0: nothing to wait for).
        head: u64,
    },

    // Asynchronous replication (see `crate::repl`).
    /// One entry of `origin`'s metadata journal. `deps` are the journal
    /// positions of other origins the sender had applied when it made the
    /// entry; receivers apply it only after those.
    JournalEntry {
        origin: NodeId,
        seq: u64,
        deps: Vec<(NodeId, u64)>,
        entry: Entry,
    },
    /// Everything of `origin`'s journal up to `seq` is applied and durable.
    JournalAck {
        origin: NodeId,
        seq: u64,
    },
    /// Asks for blocks of `file`, or drops marks (see [`PullMode`]).
    BlockPull {
        req: u64,
        file: FileId,
        mode: PullMode,
    },
    /// One block (shorter at the end of the file; empty past it).
    BlockData {
        req: u64,
        block: u64,
        hash: BlockHash,
        data: Vec<u8>,
    },
    /// End of the answer to a `BlockPull`. `more`: dirty blocks are left,
    /// pull again. `blocks`: how many `BlockData` came before it (they may
    /// arrive after it when the bulk lane opened during the answer).
    /// `gone` (protocol 7): the sender has no record of this FileId (it
    /// was dropped or never known) or only a tombstone, so it will not
    /// serve those bytes later. Distinct from `found == false && !gone`,
    /// which is transient (rebuilding, or the backing file could not be
    /// opened while a live record still exists).
    BlockDone {
        req: u64,
        blocks: u64,
        found: bool,
        size: u64,
        version: Option<Version>,
        more: bool,
        gone: bool,
    },
    /// Asks for the block hashes of `file` from block `from` on.
    HashRequest {
        req: u64,
        file: FileId,
        from: u64,
        block_size: u64,
    },
    HashReply {
        req: u64,
        presence: Presence,
        version: Option<Version>,
        /// Size and attributes.
        meta: FileMeta,
        from: u64,
        hashes: Vec<BlockHash>,
        /// More hashes follow (ask again from `from + hashes.len()`).
        more: bool,
        /// The file's extended attributes, sorted by name (in the first
        /// reply only, `from == 0`).
        xattrs: Vec<(Vec<u8>, Vec<u8>)>,
        /// Earlier versions of the sender's copy (oldest first).
        lineage: Vec<Version>,
    },
    /// How far the sender has durably applied each origin's journal (its
    /// own journal under its own id). Sent to data peers about once a
    /// second.
    Positions {
        applied: Vec<(NodeId, u64)>,
    },
    /// The nodes known to hold `version` of `file` completely.
    VersionHolders {
        file: FileId,
        version: Version,
        holders: Vec<NodeId>,
    },

    /// Asks a node for the entries of other origins it keeps for
    /// forwarding (`crate::repl::relay`): for each `(origin, after)`, the
    /// entries after `after`, as `JournalEntry` messages (with the
    /// original `origin`), then `CatchUpDone`.
    CatchUpRequest {
        req: u64,
        since: Vec<(NodeId, u64)>,
    },
    CatchUpDone {
        req: u64,
    },
    /// Asks for the sender's directory tree, the nodes after path `after`
    /// (in path order; empty: from the start).
    TreeRequest {
        req: u64,
        after: Vec<u8>,
    },
    TreeReply {
        req: u64,
        /// The sender is rebuilding itself: not a source.
        rebuilding: bool,
        /// What the sender had applied before it listed (its `Positions`).
        positions: Vec<(NodeId, u64)>,
        nodes: Vec<TreeNode>,
        /// More nodes follow (ask again after the last path).
        more: bool,
    },

    // Step 5 addendum: skipping the start-up grace on a cold start.
    /// "Could you be relying on a lease I granted before I restarted?"
    LockFreshQuery {
        round: u64,
    },
    /// `fresh`: no lock acquired since this process started, and no
    /// attempt in progress that counts a vote from the asker.
    LockFreshReply {
        round: u64,
        fresh: bool,
    },

    // Issue #33: only on connections that opened with
    // [`EXTENDED_PREAMBLE`]; plain-7 peers cannot decode these.
    /// First frame from the dialing node, with its protocol range.
    HelloExt(HelloExt),
    /// Accepting node's answer to an acceptable `HelloExt`.
    WelcomeExt(WelcomeExt),
    /// The heartbeat of an extended connection: also announces the
    /// sender's protocol target.
    HeartbeatExt(HeartbeatExt),
    /// The sender's last frame on this lane at the lane's current
    /// version: every later frame from it on this lane is at `version`.
    /// Sent once per lane and direction when the target moves (F-C).
    Switch {
        version: u16,
    },
}

impl Message {
    /// Lock and version messages (handled by `crate::lock`).
    pub fn is_lock(&self) -> bool {
        matches!(
            self,
            Message::LockRequest { .. }
                | Message::LockGrant { .. }
                | Message::LockDeny { .. }
                | Message::LockConfirm { .. }
                | Message::LockConfirmed { .. }
                | Message::LockRenew { .. }
                | Message::LockRenewed { .. }
                | Message::LockRelease { .. }
                | Message::LockFreshQuery { .. }
                | Message::LockFreshReply { .. }
                | Message::VersionHolders { .. }
        )
    }

    /// Large or numerous messages that queue behind control messages.
    pub fn is_bulk(&self) -> bool {
        matches!(
            self,
            Message::JournalEntry { .. }
                | Message::BlockData { .. }
                | Message::BlockDone { .. }
                | Message::HashReply { .. }
                | Message::TreeReply { .. }
        )
    }

    /// Replication messages (handled by `crate::repl`).
    pub fn is_repl(&self) -> bool {
        matches!(
            self,
            Message::JournalEntry { .. }
                | Message::JournalAck { .. }
                | Message::BlockPull { .. }
                | Message::BlockData { .. }
                | Message::BlockDone { .. }
                | Message::HashRequest { .. }
                | Message::HashReply { .. }
                | Message::Positions { .. }
                | Message::CatchUpRequest { .. }
                | Message::CatchUpDone { .. }
                | Message::TreeRequest { .. }
                | Message::TreeReply { .. }
        )
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Message::Hello(_) => "hello",
            Message::Welcome(_) => "welcome",
            Message::Reject(_) => "reject",
            Message::Heartbeat(_) => "heartbeat",
            Message::Goodbye { .. } => "goodbye",
            Message::LockRequest { .. } => "lock-request",
            Message::LockGrant { .. } => "lock-grant",
            Message::LockDeny { .. } => "lock-deny",
            Message::LockConfirm { .. } => "lock-confirm",
            Message::LockConfirmed { .. } => "lock-confirmed",
            Message::LockRenew { .. } => "lock-renew",
            Message::LockRenewed { .. } => "lock-renewed",
            Message::LockRelease { .. } => "lock-release",
            Message::JournalEntry { .. } => "journal-entry",
            Message::JournalAck { .. } => "journal-ack",
            Message::BlockPull { .. } => "block-pull",
            Message::BlockData { .. } => "block-data",
            Message::BlockDone { .. } => "block-done",
            Message::HashRequest { .. } => "hash-request",
            Message::HashReply { .. } => "hash-reply",
            Message::Positions { .. } => "positions",
            Message::VersionHolders { .. } => "version-holders",
            Message::CatchUpRequest { .. } => "catch-up-request",
            Message::CatchUpDone { .. } => "catch-up-done",
            Message::TreeRequest { .. } => "tree-request",
            Message::TreeReply { .. } => "tree-reply",
            Message::LockFreshQuery { .. } => "lock-fresh-query",
            Message::LockFreshReply { .. } => "lock-fresh-reply",
            Message::HelloExt(_) => "hello-ext",
            Message::WelcomeExt(_) => "welcome-ext",
            Message::HeartbeatExt(_) => "heartbeat-ext",
            Message::Switch { .. } => "switch",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Hello {
    pub node_id: NodeId,
    pub cluster_name: String,
    /// Sorted node ids of the sender's `peers`.
    pub members: Vec<NodeId>,
    /// Random per process start; a change means the peer restarted.
    pub incarnation: u64,
    /// `CARGO_PKG_VERSION` of the sender, for diagnostics.
    pub software: String,
    pub role: Role,
    /// Which connection of the pair this is.
    pub lane: Lane,
}

/// The connections between two nodes. Every pair has a main connection;
/// two data nodes also open a bulk lane for journal entries, blocks and
/// hash replies, so transfers never queue in front of locks and
/// heartbeats. The bulk lane belongs to the main connection with the same
/// incarnations and lives and dies with it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum Lane {
    #[default]
    Main,
    Bulk,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Welcome {
    pub node_id: NodeId,
    pub incarnation: u64,
    pub software: String,
    /// Sorted ids of the acceptor's members, so the dialer can compare too.
    pub members: Vec<NodeId>,
    pub role: Role,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Reject {
    pub reason: RejectReason,
    pub detail: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum RejectReason {
    /// Different `cluster_name`.
    ClusterName,
    /// Different set of node ids in `peers`. No longer sent (protocol 3
    /// accepts such peers with a warning); kept so variants keep their
    /// positions.
    Membership,
    /// The dialer's node id is not a member.
    UnknownNode,
    /// The dialer claims the acceptor's own node id.
    SameNodeId,
    /// Only the lower node id dials; a higher one dialed.
    WrongDirection,
    /// The dialer's newest protocol is older than the cluster's target
    /// (sent only after `HelloExt`; plain-7 dialers are turned away at the
    /// preamble).
    ProtocolBelowTarget { target: u16 },
}

/// What a node stores.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Role {
    /// Has a backing directory (a mount), as opposed to a voter-only
    /// daemon.
    pub data: bool,
    /// Identity of the backing directory's disk (0 for daemons).
    pub disk: u64,
}

/// Cluster-wide identity of a file, directory or other node, kept across
/// renames.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct FileId(pub [u8; 16]);

impl std::fmt::Display for FileId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for b in &self.0[..8] {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

/// What a `BlockPull` asks for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum PullMode {
    /// The blocks the asker is missing according to the answering node's
    /// dirty bitmap. `restart`: the asker starts applying an entry, so
    /// blocks sent to it earlier and not acknowledged were lost (a failed
    /// attempt) and are marked again first.
    Dirty { restart: bool },
    /// These block ranges.
    Ranges(Vec<(u64, u64)>),
    /// The asker already has this version: drop its marks up to it.
    Discard(Version),
}

/// BLAKE3 of a block, truncated.
pub type BlockHash = [u8; 16];

/// One version of a file's contents and attributes. Ordered by `seq`, then
/// `node`. See `crate::repl::version` for how versions are made.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Version {
    pub seq: u64,
    pub node: NodeId,
    /// The writer's disk id.
    pub disk: u64,
}

/// What a voter knows about one file.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct VersionInfo {
    /// Newest version announced; `pending` while its writer's session may
    /// still be writing it (or ended without saying).
    pub latest: Option<Version>,
    pub pending: bool,
    /// Nodes known to hold `latest` completely.
    pub holders: Vec<NodeId>,
    /// Newest version known to be on a quorum of nodes, and those nodes.
    pub committed: Option<Version>,
    pub committed_holders: Vec<NodeId>,
}

/// End of a lock session, for the version table.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Outcome {
    pub file: FileId,
    pub version: Version,
    pub written: bool,
}

/// Attributes carried by journal entries and hash replies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Attrs {
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub mtime: (i64, u32),
    pub atime: (i64, u32),
}

/// A directory's mode, owner and group (issue #54).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct ModeOwner {
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum NodeKind {
    File,
    Dir,
    Symlink,
    Fifo,
    Socket,
    CharDevice,
    BlockDevice,
}

/// Whether the sender of a `HashReply` has the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum Presence {
    Found,
    /// Unknown there.
    Absent,
    /// Removed there at `version` (a tombstone).
    Removed,
    /// The sender is rebuilding and does not have the content yet: ask
    /// another node.
    Missing,
}

/// One node of a directory tree listing (`TreeReply`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct TreeNode {
    pub path: Vec<u8>,
    pub id: FileId,
    pub kind: NodeKind,
    /// Size and attributes.
    pub meta: FileMeta,
    pub rdev: u64,
    /// Symlink target.
    pub target: Vec<u8>,
    pub version: Option<Version>,
    pub lineage: Vec<Version>,
}

/// A file's size and attributes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct FileMeta {
    pub size: u64,
    pub attrs: Attrs,
}

/// What the origin of a protocol 9 Rename replaced at its
/// destination (issue #43).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum Replaced {
    /// The destination was free at the origin.
    Nothing,
    /// The origin replaced this file.
    File(FileId),
}

/// How a receiver gets the contents of a Preserve entry (issue #43).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum PreservedContent {
    /// The contents of a small regular file, or a symlink's target.
    Inline(Vec<u8>),
    /// Pull the whole file by its FileId from node, or another holder.
    Fetch { node: NodeId },
}

/// The file a Preserve entry names (issue #43).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct PreservedFile {
    pub id: FileId,
    /// Where the sender kept it.
    pub path: Vec<u8>,
    pub version: Option<Version>,
    pub lineage: Vec<Version>,
    /// The journal entry that last changed the kept content.
    pub changed: Option<(NodeId, u64)>,
    pub kind: NodeKind,
    pub attrs: Attrs,
    pub rdev: u64,
    pub xattrs: Vec<(Vec<u8>, Vec<u8>)>,
    pub content: PreservedContent,
}

#[cfg(test)]
#[inline(never)]
fn preserved_strategy() -> proptest::strategy::BoxedStrategy<Box<PreservedFile>> {
    use proptest::strategy::Strategy;
    proptest::prelude::any::<PreservedFile>()
        .prop_map(Box::new)
        .boxed()
}

/// One change in a metadata journal. Paths are relative to the mount
/// root, as the origin saw them when it made the change.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum Entry {
    Create {
        id: FileId,
        path: Vec<u8>,
        kind: NodeKind,
        attrs: Attrs,
        rdev: u64,
        /// Symlink target.
        target: Vec<u8>,
    },
    /// New hard link `path` to the file at `existing`.
    Link {
        id: FileId,
        existing: Vec<u8>,
        path: Vec<u8>,
    },
    Remove {
        id: Option<FileId>,
        path: Vec<u8>,
        dir: bool,
        /// The last link of a regular file: the remove's version (a
        /// tombstone) and the copy's earlier versions.
        version: Option<Version>,
        lineage: Vec<Version>,
        /// The origin removed the file's last link (its record is gone
        /// there): a peer removes every path of `id`, conflict copies
        /// included. Otherwise only `path` goes (one of several links).
        last_link: bool,
    },
    Rename {
        id: Option<FileId>,
        from: Vec<u8>,
        to: Vec<u8>,
        flags: u32,
        /// What the origin replaced at to (protocol 9, issue #43). A
        /// receiver overwrites only that file. None: made before
        /// protocol 9, or received on an older protocol; applied as before.
        #[serde(with = "since_9")]
        replaced: Option<Replaced>,
    },
    /// Mode, owner and times after a change.
    Attr {
        id: FileId,
        path: Vec<u8>,
        version: Version,
        attrs: Attrs,
        /// Earlier versions of the origin's copy (oldest first).
        lineage: Vec<Version>,
        /// A directory's complete set of extended attributes after the
        /// change (protocol 8, issue #54); applying it replaces the
        /// directory's set. `None` for other files, on protocol 7 and in
        /// older journal records (the extended attributes are left as
        /// they are).
        #[serde(with = "since_8")]
        xattrs: Option<Vec<(Vec<u8>, Vec<u8>)>>,
    },
    Xattr {
        id: FileId,
        path: Vec<u8>,
        name: Vec<u8>,
        value: Option<Vec<u8>>,
        /// The version of the file the change belongs to (protocol 8,
        /// issue #54): late detection and the winner, as for a write.
        /// Absent on protocol 7 connections and in journal records written
        /// before it existed (`None`: applied as before).
        #[serde(with = "since_8")]
        version: Option<Version>,
        /// A directory's mode and owner after the change (protocol 8,
        /// issue #54), so the directory's state converges whichever of
        /// two late changes wins. Not its times. `None` for files, on
        /// protocol 7 and in older journal records.
        #[serde(with = "since_8")]
        mode_owner: Option<ModeOwner>,
    },
    /// Contents changed: pull the dirty blocks from the origin.
    Data {
        id: FileId,
        path: Vec<u8>,
        version: Version,
        size: u64,
        attrs: Attrs,
        /// Earlier versions of the origin's copy (oldest first).
        lineage: Vec<Version>,
    },
    /// A losing incoming Create was placed at the FileId-hex conflict
    /// name (`to` is `from` plus `.syncfs-conflict-<fileid-hex>`).
    /// Distinct from [`Entry::Rename`], which still moves a *local*
    /// loser. Peers apply this unless this FileId won the live path
    /// `from` here (issue #2).
    Sideline {
        id: FileId,
        from: Vec<u8>,
        to: Vec<u8>,
    },
    /// A file the sender kept in a conflict (protocol 9, issue #43). A
    /// receiver that lacks the file restores it; one that has it leaves it.
    Preserve(
        #[cfg_attr(test, proptest(strategy = "preserved_strategy()", no_params))]
        Box<PreservedFile>,
    ),
}

/// Orders lock attempts: lower is older and wins conflicts. `counter` is a
/// Lamport clock, `node` breaks ties.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Ballot {
    pub counter: u64,
    pub node: NodeId,
}

impl std::fmt::Display for Ballot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.counter, self.node)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum DenyReason {
    /// Another node holds a confirmed lease on a conflicting key.
    Held,
    /// An older attempt has a provisional grant on a conflicting key.
    Older,
    /// This attempt's provisional grant was taken over by an older one.
    Preempted,
    /// The voter restarted less than one lease ago and grants nothing yet.
    Quarantine,
    /// The requested lease is longer than this voter's
    /// `lock_lease_timeout` (the nodes are configured differently).
    Lease,
    /// Confirm or renew for a grant the voter does not have.
    NotHeld,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Heartbeat {
    pub seq: u64,
    /// Node ids the sender currently sees up, itself included.
    pub up: Vec<NodeId>,
}

/// `Hello` of the extended handshake.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct HelloExt {
    pub hello: Hello,
    /// The versions the sender speaks, and the one it speaks now.
    pub protocol: Range,
}

/// `Welcome` of the extended handshake.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct WelcomeExt {
    pub welcome: Welcome,
    pub protocol: Range,
}

/// `Heartbeat` of an extended connection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct HeartbeatExt {
    pub seq: u64,
    /// Node ids the sender currently sees up, itself included.
    pub up: Vec<NodeId>,
    /// The protocol version the sender has persisted as the cluster's
    /// target.
    pub target: u16,
}

#[cfg(test)]
mod tests {
    /// Issue #54: on protocol 7 an `Xattr` goes without its version, as a
    /// protocol 7 build reads it (the same bytes as the old shape: the
    /// version is the entry's last field and the message's); it reads back
    /// with no version. On 8 the version goes along.
    #[test]
    fn xattr_has_its_protocol_7_shape_on_7() {
        let v = Version {
            seq: 3,
            node: 1,
            disk: 9,
        };
        let mo = ModeOwner {
            mode: 0o700,
            uid: 1,
            gid: 2,
        };
        let msg = |version, mode_owner| Message::JournalEntry {
            origin: 1,
            seq: 2,
            deps: vec![(2, 1)],
            entry: Entry::Xattr {
                id: FileId([4; 16]),
                path: b"f".to_vec(),
                name: b"user.k".to_vec(),
                value: Some(b"v".to_vec()),
                version,
                mode_owner,
            },
        };
        let mut at7 = Vec::new();
        write_frame_at(&mut at7, &msg(Some(v), Some(mo)), 7).unwrap();
        // The old shape: the 8 layout of an entry without either lacks two
        // bytes (`None`, `None`) at the end.
        let none8 = encode(&msg(None, None));
        let mut old = none8[..none8.len() - 2].to_vec();
        let len = (old.len() - 4) as u32;
        old[..4].copy_from_slice(&len.to_be_bytes());
        assert_eq!(at7, old);
        assert_eq!(
            read_frame_at(&mut &at7[..], MAX_FRAME_LEN, 7).unwrap(),
            msg(None, None)
        );
        let mut at8 = Vec::new();
        write_frame_at(&mut at8, &msg(Some(v), Some(mo)), 8).unwrap();
        assert_eq!(
            read_frame_at(&mut &at8[..], MAX_FRAME_LEN, 8).unwrap(),
            msg(Some(v), Some(mo))
        );
    }

    /// Issue #54: on protocol 7 an `Attr` goes without its `xattrs`, the
    /// old shape (the field is the entry's last and the message's); it
    /// reads back with none. On 8 a directory's xattrs go along.
    #[test]
    fn attr_has_its_protocol_7_shape_on_7() {
        let v = Version {
            seq: 3,
            node: 1,
            disk: 9,
        };
        let msg = |xattrs| Message::JournalEntry {
            origin: 1,
            seq: 2,
            deps: vec![(2, 1)],
            entry: Entry::Attr {
                id: FileId([4; 16]),
                path: b"d".to_vec(),
                version: v,
                attrs: Attrs {
                    mode: 0o700,
                    uid: 1,
                    gid: 2,
                    mtime: (3, 4),
                    atime: (5, 6),
                },
                lineage: vec![v],
                xattrs,
            },
        };
        let set = Some(vec![(b"user.k".to_vec(), b"v".to_vec())]);
        let mut at7 = Vec::new();
        write_frame_at(&mut at7, &msg(set.clone()), 7).unwrap();
        let none8 = encode(&msg(None));
        let mut old = none8[..none8.len() - 1].to_vec();
        let len = (old.len() - 4) as u32;
        old[..4].copy_from_slice(&len.to_be_bytes());
        assert_eq!(at7, old);
        assert_eq!(
            read_frame_at(&mut &at7[..], MAX_FRAME_LEN, 7).unwrap(),
            msg(None)
        );
        let mut at8 = Vec::new();
        write_frame_at(&mut at8, &msg(set.clone()), 8).unwrap();
        assert_eq!(
            read_frame_at(&mut &at8[..], MAX_FRAME_LEN, 8).unwrap(),
            msg(set)
        );
    }

    use super::*;
    use proptest::prelude::*;

    fn hello() -> Message {
        Message::Hello(Hello {
            node_id: 2,
            cluster_name: "syncfs".into(),
            members: vec![1, 2, 3],
            incarnation: 0xdead_beef,
            software: "0.1.0".into(),
            role: Role::default(),
            lane: Lane::Main,
        })
    }

    #[test]
    fn preamble_roundtrip() {
        assert_eq!(parse_preamble(&preamble()).unwrap(), PLAIN_PREAMBLE);
        assert_eq!(
            parse_preamble(&preamble_of(EXTENDED_PREAMBLE)).unwrap(),
            EXTENDED_PREAMBLE
        );
        assert!(matches!(
            parse_preamble(b"HTTP/1.1"),
            Err(WireError::BadMagic)
        ));
    }

    /// The #33 messages come after every plain-7 variant, so the plain-7
    /// encodings are unchanged; pins the extended heartbeat's layout.
    #[test]
    fn extended_messages_are_appended() {
        let f = encode(&Message::HeartbeatExt(HeartbeatExt {
            seq: 1,
            up: vec![1, 2],
            target: 7,
        }));
        assert_eq!(f, [0, 0, 0, 6, 30, 1, 2, 1, 2, 7]);
        let plain = encode(&Message::LockFreshReply {
            round: 1,
            fresh: true,
        });
        assert_eq!(plain[4], 27, "last plain-7 variant keeps its index");
        assert_eq!(encode(&Message::Switch { version: 8 }), [0, 0, 0, 2, 31, 8]);
        let r = Reject {
            reason: RejectReason::ProtocolBelowTarget { target: 8 },
            detail: String::new(),
        };
        assert_eq!(encode(&Message::Reject(r)), [0, 0, 0, 4, 2, 5, 8, 0]);
    }

    #[test]
    fn frame_layout_is_stable() {
        // Variant 3 (Heartbeat), seq 1, up [1, 2]: pins the encoding.
        let f = encode(&Message::Heartbeat(Heartbeat {
            seq: 1,
            up: vec![1, 2],
        }));
        assert_eq!(f, [0, 0, 0, 5, 3, 1, 2, 1, 2]);
    }

    #[test]
    fn rejects_bad_frames() {
        let mut r: &[u8] = &[0, 0, 0, 0];
        assert!(matches!(
            read_frame(&mut r, MAX_FRAME_LEN),
            Err(WireError::Empty)
        ));
        let mut r: &[u8] = &[0xff, 0, 0, 0];
        assert!(matches!(
            read_frame(&mut r, MAX_FRAME_LEN),
            Err(WireError::TooLarge(..))
        ));
        let mut big = encode(&hello());
        big.splice(..4, (HANDSHAKE_MAX_FRAME_LEN + 1).to_be_bytes());
        assert!(matches!(
            read_frame(&mut big.as_slice(), HANDSHAKE_MAX_FRAME_LEN),
            Err(WireError::TooLarge(..))
        ));
        let mut f = encode(&hello());
        f.push(0);
        let n = (f.len() - 4) as u32;
        f.splice(..4, n.to_be_bytes());
        assert!(matches!(
            read_frame(&mut f.as_slice(), MAX_FRAME_LEN),
            Err(WireError::Trailing(1))
        ));
        let mut r: &[u8] = &[0, 0, 0, 1, 200];
        assert!(matches!(
            read_frame(&mut r, MAX_FRAME_LEN),
            Err(WireError::Decode(_))
        ));
        let mut r: &[u8] = &[0, 0, 0, 9, 3];
        assert!(read_frame(&mut r, MAX_FRAME_LEN).unwrap_err().is_eof());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(1000))]

        #[test]
        fn roundtrip(msg: Message) {
            let f = encode(&msg);
            let back = read_frame(&mut f.as_slice(), MAX_FRAME_LEN).unwrap();
            prop_assert_eq!(back, msg);
        }

        #[test]
        fn split_stream_roundtrip(msgs: Vec<Message>, cuts in proptest::collection::vec(any::<usize>(), 0..8)) {
            let stream: Vec<u8> = msgs.iter().flat_map(encode).collect();
            let mut points: Vec<usize> = cuts.iter().map(|c| c % (stream.len() + 1)).collect();
            points.push(0);
            points.push(stream.len());
            points.sort_unstable();
            let mut d = FrameDecoder::new(MAX_FRAME_LEN);
            let mut out = Vec::new();
            for w in points.windows(2) {
                d.push(&stream[w[0]..w[1]]);
                while let Some(m) = d.next_frame().unwrap() {
                    out.push(m);
                }
            }
            prop_assert_eq!(out, msgs);
        }

        #[test]
        fn garbage_never_panics(bytes: Vec<u8>) {
            let _ = decode_payload(&bytes);
            let _ = read_frame(&mut bytes.as_slice(), HANDSHAKE_MAX_FRAME_LEN);
            let mut d = FrameDecoder::new(HANDSHAKE_MAX_FRAME_LEN);
            d.push(&bytes);
            while let Ok(Some(_)) = d.next_frame() {}
        }

        #[test]
        fn mutated_frames_never_panic(msg: Message, flips in proptest::collection::vec((any::<usize>(), any::<u8>()), 1..6), cut: usize) {
            let mut f = encode(&msg);
            for (i, b) in flips {
                let i = i % f.len();
                f[i] ^= b;
            }
            f.truncate(cut % (f.len() + 1));
            if let Ok(m) = read_frame(&mut f.as_slice(), MAX_FRAME_LEN) {
                // Whatever decodes must re-encode to a valid frame.
                let again = encode(&m);
                prop_assert_eq!(read_frame(&mut again.as_slice(), MAX_FRAME_LEN).unwrap(), m);
            }
        }
    }

    #[test]
    fn protocol_7_frames_at_version_are_the_plain_frames() {
        let m = Message::Switch { version: 8 };
        let mut out = Vec::new();
        write_frame_at(&mut out, &m, PROTOCOL_VERSION).unwrap();
        assert_eq!(out, encode(&m));
        assert_eq!(
            read_frame_at(&mut &out[..], MAX_FRAME_LEN, PROTOCOL_VERSION).unwrap(),
            m
        );
    }

    #[test]
    fn a_version_without_framing_is_refused() {
        let v = PROTOCOL_VERSION + 100;
        let mut out = Vec::new();
        assert!(matches!(
            write_frame_at(&mut out, &Message::Switch { version: 1 }, v),
            Err(WireError::UnknownVersion(w)) if w == v
        ));
        assert!(out.is_empty());
        assert!(matches!(
            read_frame_at(
                &mut &encode(&Message::Switch { version: 1 })[..],
                MAX_FRAME_LEN,
                v
            ),
            Err(WireError::UnknownVersion(_))
        ));
    }
}
