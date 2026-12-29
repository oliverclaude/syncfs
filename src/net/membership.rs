//! Peer membership: one TCP connection per pair of nodes, heartbeats, peer
//! state tracking and reconnects.
//!
//! Threads, not async: with at most 98 peers a node runs one reader and one
//! writer thread per connection plus one dialer thread per higher-id peer
//! (about 250 threads in a 99-node full mesh), all blocking on sockets or
//! channels. The FUSE side is synchronous too, so nothing needs an async
//! runtime.
//!
//! - The lower node id dials, the higher accepts ([`Identity::dials`]).
//! - Both sides send a heartbeat every `heartbeat_interval`. Any frame
//!   counts as a sign of life; a connection that is silent for
//!   [`DOWN_AFTER_HEARTBEATS`] intervals is closed and the peer is `down`.
//! - The dialer reconnects with exponential backoff (from
//!   `heartbeat_interval / 2`, doubling, capped at 5 x `heartbeat_interval`
//!   but at least 1 s and at most 30 s, with +-20% jitter) and resets it
//!   after a successful handshake.
//! - A new connection from a peer replaces an existing one (the peer
//!   restarted before we noticed the old connection died).
//! - Two data nodes also open a bulk lane: a second connection, dialed the
//!   same way right after the main one is up, that carries journal entries,
//!   blocks and hash replies ([`Message::is_bulk`]). It belongs to the main
//!   connection and fails with it (either one closing closes both), so a
//!   session number covers both. Until it is up, bulk messages queue
//!   behind control messages on the main connection.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::io;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::json;

use super::handshake::{self, HandshakeError, Identity, PeerProtocol};
use super::protocol::{self, Agreement, Range, BASELINE};
use super::wire::{
    self, Heartbeat, HeartbeatExt, Lane, Message, Role, Welcome, MAX_FRAME_LEN, PLAIN_PREAMBLE,
};
use crate::config::{Config, LiveDuration, NodeId};
use crate::repl::store::Flusher;
use crate::status::{FnProvider, Provider};

/// A peer silent for this many heartbeat intervals is considered down.
pub const DOWN_AFTER_HEARTBEATS: u32 = 3;
/// Stack size of network threads: they only shuffle frames, and a 99-node
/// mesh runs about 250 of them.
const NET_THREAD_STACK: usize = 256 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum PeerState {
    /// Never connected since this node started.
    Unknown,
    /// First connection attempt in progress (dialing side only).
    Connecting,
    Up,
    /// Was up, or a connection attempt failed.
    Down,
    /// The handshake was refused because the configurations disagree.
    Rejected,
}

/// One peer as seen by this node.
#[derive(Clone, Debug, Serialize)]
pub struct PeerStatus {
    pub id: NodeId,
    pub address: String,
    #[serde(rename = "self")]
    pub is_self: bool,
    pub state: PeerState,
    /// Milliseconds since `state` last changed.
    pub state_age_ms: u64,
    /// Milliseconds since the last frame from the peer.
    pub last_seen_ms_ago: Option<u64>,
    /// `outbound` if this node dials the peer, else `inbound`.
    pub direction: &'static str,
    /// Successful handshakes so far.
    pub connects: u64,
    /// The peer's process incarnation (changes when it restarts).
    pub incarnation: Option<u64>,
    pub last_error: Option<String>,
    /// Nodes the peer reported up in its last heartbeat.
    pub sees: Vec<NodeId>,
    /// The peer's member ids, when they differ from ours (accepted, with a
    /// warning).
    pub members_mismatch: Option<Vec<NodeId>>,
    /// What the peer stores, from its last handshake.
    pub role: Option<Role>,
    /// The bulk lane to the peer is open.
    pub bulk_lane: bool,
    /// `plain` or `extended`: how the last handshake with the peer went
    /// (issue #33).
    pub handshake: Option<&'static str>,
    /// The protocol range the peer advertised in its last handshake (a
    /// plain-7 peer: 7 only). For this node: its own range.
    pub protocol: Option<Range>,
    /// The protocol version the session with the peer runs at: the
    /// lowest one any lane writes or reads at (F-C). `None` when down.
    pub session_protocol: Option<u16>,
}

/// The protocol state a network starts from, persisted by mounts and
/// voters (issue #33). Without it the agreement starts at the baseline
/// and is not persisted.
pub struct ProtocolStore {
    pub agreement: Arc<Mutex<Agreement>>,
    /// Where the agreement is persisted; `None` keeps it in memory.
    pub flusher: Option<Arc<Flusher>>,
}

impl ProtocolStore {
    /// Loads the agreement persisted in `flusher`'s store and refuses a
    /// target this node cannot speak (F-E).
    pub fn open(flusher: &Arc<Flusher>, cfg: &Config) -> anyhow::Result<ProtocolStore> {
        let ids: Vec<NodeId> = cfg.peers.iter().map(|p| p.id).collect();
        let agreement = protocol::persisted(flusher, cfg.node_id, &ids, cfg.max_protocol)?;
        // The offline downgrade and the unpin (issue #39), before the
        // start-up check and before networking.
        let store = || cfg.state_dir.join("store.redb").display().to_string();
        if cfg.protocol_unpin {
            let cleared = lock(&agreement).unpin();
            flusher.flush_now()?;
            if cleared {
                log::warn!(
                    "protocol: protocol_unpin cleared the pin (Meta key protocol.pin); if \
                     protocol_downgrade_to is set again later, or on another node, the pin returns"
                );
            }
        }
        if let Some(to) = cfg.protocol_downgrade_to {
            let result = lock(&agreement).downgrade(to);
            match result {
                Ok(lowered) => {
                    flusher.flush_now()?;
                    log::warn!(
                        "protocol: protocol_downgrade_to={to}: {} and pinned at {to}; this is \
                         applied again at every start while the setting is set",
                        if lowered {
                            format!("target lowered to {to}")
                        } else {
                            format!("target already {to}")
                        }
                    );
                }
                Err(e) => {
                    return Err(anyhow::anyhow!(
                        "refusing to start: protocol_downgrade_to={to}: {e} (the target is \
                         persisted in {})",
                        store()
                    ))
                }
            }
        }
        protocol::check_startup(&lock(&agreement)).map_err(|e| {
            anyhow::anyhow!(
                "refusing to start: {e} (the target is persisted in {})",
                store()
            )
        })?;
        Ok(ProtocolStore {
            agreement,
            flusher: Some(Arc::clone(flusher)),
        })
    }
}

/// Membership at one instant.
#[derive(Clone, Debug, Serialize)]
pub struct Snapshot {
    pub node_id: NodeId,
    pub cluster_size: usize,
    pub quorum: usize,
    /// Up peers plus this node.
    pub reachable: usize,
    pub have_quorum: bool,
    pub peers: Vec<PeerStatus>,
    /// Configuration problems worth an operator's attention.
    pub warnings: Vec<String>,
}

impl Snapshot {
    pub fn up_ids(&self) -> Vec<NodeId> {
        self.peers
            .iter()
            .filter(|p| p.is_self || p.state == PeerState::Up)
            .map(|p| p.id)
            .collect()
    }

    pub fn state_of(&self, id: NodeId) -> Option<PeerState> {
        self.peers.iter().find(|p| p.id == id).map(|p| p.state)
    }
}

/// To the writer thread: a control message, or "a bulk message is
/// queued". Control messages (heartbeats, locks) go out before queued bulk
/// ones (journal entries, blocks), so transfers cannot delay them much.
enum Out {
    /// A message and the protocol version it needs (7, the baseline, for every message
    /// today; see [`Network::send_at`]).
    Msg(Box<Message>, u16),
    Bulk,
    /// Look again: the target or the session's version changed.
    Wake,
}

/// The versions one lane of a session writes (`sent`) and reads (`got`)
/// at. Each changes once per switch, at a `Switch` marker (F-C).
#[derive(Clone, Copy, Debug, Default)]
struct LaneVersions {
    sent: u16,
    got: u16,
}

/// The versions of a session's lanes.
#[derive(Clone, Copy, Debug, Default)]
struct Versions {
    main: LaneVersions,
    bulk: Option<LaneVersions>,
}

impl Versions {
    fn new(start: u16) -> Versions {
        Versions {
            main: LaneVersions {
                sent: start,
                got: start,
            },
            bulk: None,
        }
    }

    /// The session's version: a switch is complete once its marker has
    /// been sent and received on every lane.
    fn session(&self) -> u16 {
        [Some(self.main), self.bulk]
            .into_iter()
            .flatten()
            .map(|l| l.sent.min(l.got))
            .min()
            .unwrap_or(self.main.sent)
    }

    fn lane(&mut self, lane: Lane) -> Option<&mut LaneVersions> {
        match lane {
            Lane::Main => Some(&mut self.main),
            Lane::Bulk => self.bulk.as_mut(),
        }
    }
}

/// Which connection a reader or writer thread serves.
struct LaneCtx {
    /// Index of the peer's slot.
    index: usize,
    session: u64,
    lane: Lane,
    /// The bulk lane's number (0 for the main connection).
    lane_id: u64,
    peer: PeerProtocol,
}

struct Conn {
    stream: TcpStream,
    tx: Sender<Out>,
    bulk: Arc<Mutex<std::collections::VecDeque<(Message, u16)>>>,
}

struct PeerInfo {
    state: PeerState,
    since: Instant,
    last_seen: Option<Instant>,
    incarnation: Option<u64>,
    connects: u64,
    last_error: Option<String>,
    sees: Vec<NodeId>,
    members_mismatch: Option<Vec<NodeId>>,
    warning: Option<String>,
    role: Option<Role>,
    session: u64,
    conn: Option<Conn>,
    /// The bulk lane of the current session, and its number.
    lane: Option<Conn>,
    lane_id: u64,
    /// Why the session was closed from this side (its bulk lane failed,
    /// or the peer cannot speak the target), if it was.
    close_reason: Option<String>,
    /// Protocol versions of the current session's lanes.
    versions: Versions,
    /// How the last main-connection handshake went.
    protocol: Option<PeerProtocol>,
}

struct Slot {
    id: NodeId,
    address: String,
    info: Mutex<PeerInfo>,
}

struct Shared {
    me: Identity,
    self_address: String,
    /// `heartbeat_interval`; a reload can change it
    /// ([`Network::set_heartbeat`]).
    heartbeat: LiveDuration,
    /// `net_handshake_timeout`, fixed at start (issue #70).
    handshake_timeout: Duration,
    quorum: usize,
    cluster_size: usize,
    /// Other members, sorted by id.
    slots: Vec<Slot>,
    stopping: AtomicBool,
    next_session: AtomicU64,
    /// Bumped on every state change.
    epoch: Mutex<u64>,
    changed: Condvar,
    /// Last time each refusal message was logged at warn level.
    logged: Mutex<HashMap<String, Instant>>,
    acceptor: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Where to listen, until [`Network::listen`] binds it (issue #72).
    pending_listen: Mutex<Option<SocketAddr>>,
    /// A listener handed over with [`Network::listen_on`] (issue #61).
    given_listener: Mutex<Option<TcpListener>>,
    /// The bound listen address (`None` before listening, and for a
    /// standalone node). Shared by clones, which may listen.
    listen: Mutex<Option<SocketAddr>>,
    handlers: std::sync::RwLock<Vec<(Filter, Handler)>>,
    /// What every configured node supports, and the protocol target.
    protocol: Arc<Mutex<Agreement>>,
    /// Persists a raised target before heartbeats announce it.
    flusher: Option<Arc<Flusher>>,
    /// The target heartbeats announce: only ever one that is persisted.
    announced: AtomicU16,
}

/// Receives the messages its filter accepts (never handshake, heartbeat
/// and goodbye). Runs on the connection's reader thread, so it must not
/// block.
pub type Handler = Arc<dyn Fn(NodeId, Message) + Send + Sync>;
pub type Filter = fn(&Message) -> bool;

/// The running membership service. Cheap to clone.
#[derive(Clone)]
pub struct Network {
    shared: Arc<Shared>,
}

fn random_u64() -> u64 {
    std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Network {
    /// Binds `cfg.listen` and starts connecting to the peers. A standalone
    /// node (no peers) starts nothing.
    pub fn start(cfg: &Config) -> io::Result<Network> {
        Self::start_with_disk(cfg, 0)
    }

    /// Like [`start`](Self::start), announcing the backing directory's
    /// disk id to peers.
    pub fn start_with_disk(cfg: &Config, disk: u64) -> io::Result<Network> {
        Self::start_with(cfg, disk, None)
    }

    /// Like [`start_with_disk`](Self::start_with_disk), with the persisted
    /// protocol agreement (issue #33).
    pub fn start_with(
        cfg: &Config,
        disk: u64,
        store: Option<ProtocolStore>,
    ) -> io::Result<Network> {
        let net = Self::deferred(cfg, disk, store)?;
        net.listen()?;
        Ok(net)
    }

    /// Like [`start_with`](Self::start_with), but does not bind or connect
    /// yet: call [`listen`](Self::listen) once every message handler is
    /// registered, so no peer message arrives before its handler exists
    /// and is dropped (issue #72).
    pub fn deferred(cfg: &Config, disk: u64, store: Option<ProtocolStore>) -> io::Result<Network> {
        let mut me = Identity::from_config(cfg, random_u64());
        me.role.disk = disk;
        let heartbeat = cfg.heartbeat_interval.get();
        let now = Instant::now();
        let slots = cfg
            .peers
            .iter()
            .filter(|p| p.id != cfg.node_id)
            .map(|p| Slot {
                id: p.id,
                address: p.address.clone(),
                info: Mutex::new(PeerInfo {
                    state: PeerState::Unknown,
                    since: now,
                    last_seen: None,
                    incarnation: None,
                    connects: 0,
                    last_error: None,
                    sees: Vec::new(),
                    members_mismatch: None,
                    warning: None,
                    role: None,
                    session: 0,
                    conn: None,
                    lane: None,
                    lane_id: 0,
                    close_reason: None,
                    versions: Versions::default(),
                    protocol: None,
                }),
            })
            .collect();
        let self_address = cfg
            .peers
            .iter()
            .find(|p| p.id == cfg.node_id)
            .map_or_else(|| cfg.listen.to_string(), |p| p.address.clone());
        let (protocol, flusher) = match store {
            Some(s) => (s.agreement, s.flusher),
            None => (
                Arc::new(Mutex::new(Agreement::new(
                    me.node_id,
                    &me.members,
                    Range::own(cfg.max_protocol, BASELINE),
                    BASELINE,
                ))),
                None,
            ),
        };
        let announced = AtomicU16::new(lock(&protocol).target());
        let shared = Arc::new(Shared {
            me,
            self_address,
            heartbeat: LiveDuration::new(heartbeat),
            handshake_timeout: cfg.net_handshake_timeout.get(),
            quorum: cfg.quorum(),
            cluster_size: cfg.cluster_size(),
            slots,
            stopping: AtomicBool::new(false),
            next_session: AtomicU64::new(1),
            epoch: Mutex::new(0),
            changed: Condvar::new(),
            logged: Mutex::new(HashMap::new()),
            acceptor: Mutex::new(None),
            pending_listen: Mutex::new(None),
            given_listener: Mutex::new(None),
            listen: Mutex::new(None),
            handlers: std::sync::RwLock::new(Vec::new()),
            protocol,
            flusher,
            announced,
        });
        shared.maybe_upgrade();
        if shared.slots.is_empty() {
            return Ok(Network { shared });
        }
        *lock(&shared.pending_listen) = Some(cfg.listen);
        Ok(Network { shared })
    }

    /// Uses the listener a test passed to this process as an inherited
    /// file descriptor in `SYNCFS_TEST_LISTEN_FD`, if set (issue #61).
    /// The variable is removed once read, so a node started again later
    /// binds its port as usual. Unset outside tests.
    fn test_inherited_listener() -> io::Result<Option<TcpListener>> {
        use std::os::fd::{AsRawFd, FromRawFd};
        let Some(v) = std::env::var_os("SYNCFS_TEST_LISTEN_FD") else {
            return Ok(None);
        };
        std::env::remove_var("SYNCFS_TEST_LISTEN_FD");
        let fd: i32 = v
            .to_str()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| io::Error::other("SYNCFS_TEST_LISTEN_FD is not a file descriptor"))?;
        // SAFETY: the test passed this process its bound listener as `fd`,
        // and nothing else in this process uses it.
        let listener = unsafe { TcpListener::from_raw_fd(fd) };
        // Don't pass it on to processes this node starts.
        unsafe { libc::fcntl(listener.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
        Ok(Some(listener))
    }

    /// Uses `listener`, already bound by the caller, instead of binding
    /// `cfg.listen` when [`listen`](Self::listen) runs (issue #61). For
    /// tests, which can then hold the port from the moment it is picked
    /// until the node listens on it. The listener must be bound to
    /// `cfg.listen`.
    #[doc(hidden)]
    pub fn listen_on(&self, listener: TcpListener) {
        *lock(&self.shared.given_listener) = Some(listener);
    }

    /// Binds the listen address and starts accepting and dialing. Does
    /// nothing if already listening, or for a standalone node.
    pub fn listen(&self) -> io::Result<()> {
        let shared = Arc::clone(&self.shared);
        let Some(addr) = lock(&shared.pending_listen).take() else {
            return Ok(());
        };
        let cfg_listen = addr;
        let listener = match lock(&shared.given_listener).take() {
            Some(given) => given,
            None => match Self::test_inherited_listener()? {
                Some(inherited) => inherited,
                None => TcpListener::bind(cfg_listen)?,
            },
        };
        let listen = listener.local_addr()?;
        *lock(&shared.listen) = Some(listen);
        log::info!(
            "node {} of cluster {:?} listening on {listen}; {} peers, quorum {}",
            shared.me.node_id,
            shared.me.cluster_name,
            shared.slots.len(),
            shared.quorum
        );
        let sh = Arc::clone(&shared);
        let acceptor = std::thread::Builder::new()
            .stack_size(NET_THREAD_STACK)
            .name("syncfs-accept".into())
            .spawn(move || accept_loop(sh, listener))?;
        *lock(&shared.acceptor) = Some(acceptor);
        for i in 0..shared.slots.len() {
            if shared.me.dials(shared.slots[i].id) {
                let sh = Arc::clone(&shared);
                std::thread::Builder::new()
                    .stack_size(NET_THREAD_STACK)
                    .name(format!("syncfs-dial-{}", shared.slots[i].id))
                    .spawn(move || dial_loop(sh, i))?;
            }
        }
        Ok(())
    }

    /// Adds a receiver for the application messages `filter` accepts (the
    /// first matching handler gets each message). Messages nobody handles
    /// are dropped.
    pub fn add_handler(&self, filter: Filter, h: Handler) {
        self.shared
            .handlers
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push((filter, h));
    }

    /// This node's role as announced to peers.
    pub fn role(&self) -> Role {
        self.shared.me.role
    }

    /// The members other than this node.
    pub fn peer_ids(&self) -> Vec<NodeId> {
        self.shared.slots.iter().map(|s| s.id).collect()
    }

    /// The cluster's protocol target as this node has it (issue #33).
    #[cfg(test)]
    pub(crate) fn set_protocol_for_test(&self, v: u16) {
        lock(&self.shared.protocol).set_target_for_test(v);
    }

    pub fn protocol_target(&self) -> u16 {
        self.shared.target()
    }

    /// The target this node's heartbeats announce (persisted).
    pub fn protocol_announced(&self) -> u16 {
        self.shared.announced.load(Ordering::SeqCst)
    }

    /// The bound listen address (`None` for a standalone node).
    pub fn listen_addr(&self) -> Option<SocketAddr> {
        *lock(&self.shared.listen)
    }

    pub fn snapshot(&self) -> Snapshot {
        self.shared.snapshot()
    }

    /// Sends `msg` to peer `id` if it is connected. Bulk messages
    /// ([`Message::is_bulk`]) go on the bulk lane, or queue behind control
    /// messages while there is none.
    pub fn send(&self, id: NodeId, msg: Message) -> bool {
        self.send_at(id, msg, BASELINE)
    }

    /// Like [`send`](Self::send), for a message that exists only from
    /// protocol `since` on: it waits, in order with everything sent after
    /// it on its lane, until the session with the peer has switched to
    /// `since` on every lane (F-C). Returns false when the peer is not
    /// connected or cannot speak `since`.
    pub fn send_at(&self, id: NodeId, msg: Message, since: u16) -> bool {
        self.shared
            .slots
            .iter()
            .find(|s| s.id == id)
            .and_then(|s| {
                let i = lock(&s.info);
                let main = i.conn.as_ref()?;
                if since > BASELINE && !i.protocol.is_some_and(|p| p.range().supports(since)) {
                    return Some(false);
                }
                Some(match (&i.lane, msg.is_bulk()) {
                    (Some(lane), true) => lane.tx.send(Out::Msg(Box::new(msg), since)).is_ok(),
                    (None, true) => {
                        lock(&main.bulk).push_back((msg, since));
                        main.tx.send(Out::Bulk).is_ok()
                    }
                    (_, false) => main.tx.send(Out::Msg(Box::new(msg), since)).is_ok(),
                })
            })
            .unwrap_or(false)
    }

    /// The current connection's session number for peer `id` (changes on
    /// every reconnect; 0 when not connected).
    pub fn session_of(&self, id: NodeId) -> u64 {
        self.shared
            .slots
            .iter()
            .find(|s| s.id == id)
            .map_or(0, |s| {
                let i = lock(&s.info);
                if i.conn.is_some() {
                    i.session
                } else {
                    0
                }
            })
    }

    /// Waits until `pred` holds for a snapshot or `timeout` passes.
    pub fn wait_until(&self, timeout: Duration, pred: impl Fn(&Snapshot) -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        let mut epoch = lock(&self.shared.epoch);
        loop {
            drop(epoch);
            if pred(&self.snapshot()) {
                return true;
            }
            epoch = lock(&self.shared.epoch);
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            // Wake on changes, and at least every heartbeat (ages move).
            let wait = (deadline - now).min(self.shared.heartbeat.get());
            epoch = self
                .shared
                .changed
                .wait_timeout(epoch, wait)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// Waits for the next state change, up to `timeout`.
    pub fn wait_change(&self, timeout: Duration) {
        let epoch = lock(&self.shared.epoch);
        let _ = self.shared.changed.wait_timeout(epoch, timeout);
    }

    /// Says goodbye to every peer and stops reconnecting.
    /// The heartbeat interval in effect.
    pub fn heartbeat(&self) -> Duration {
        self.shared.heartbeat.get()
    }

    /// Applies a new `heartbeat_interval` from a configuration reload.
    /// Connections stay up: every writer sends its next heartbeat on the
    /// new schedule, and the read and write timeouts of open connections
    /// (the down detection) move to the new value at once.
    pub fn set_heartbeat(&self, heartbeat: Duration) {
        let sh = &self.shared;
        sh.heartbeat.set(heartbeat);
        let down_after = Some(sh.down_after());
        for slot in &sh.slots {
            let i = lock(&slot.info);
            for c in [&i.conn, &i.lane].into_iter().flatten() {
                // The reader and writer share the socket, and with it its
                // timeouts.
                let _ = c.stream.set_read_timeout(down_after);
                let _ = c.stream.set_write_timeout(down_after);
            }
        }
        sh.notify();
    }

    pub fn shutdown(&self) {
        let sh = &self.shared;
        if sh.stopping.swap(true, Ordering::SeqCst) {
            return;
        }
        for s in &sh.slots {
            if let Some(c) = &lock(&s.info).conn {
                let _ = c.tx.send(Out::Msg(
                    Box::new(Message::Goodbye {
                        reason: "shutting down".into(),
                    }),
                    BASELINE,
                ));
            }
        }
        // Give the writers a moment to flush the goodbyes.
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline && sh.slots.iter().any(|s| lock(&s.info).conn.is_some()) {
            std::thread::sleep(Duration::from_millis(10));
        }
        for s in &sh.slots {
            let mut i = lock(&s.info);
            for c in [i.conn.take(), i.lane.take()].into_iter().flatten() {
                let _ = c.stream.shutdown(Shutdown::Both);
            }
        }
        if let Some(addr) = self.listen_addr() {
            // Wake the accept loop so it sees `stopping`.
            let ip = if addr.ip().is_unspecified() {
                match addr {
                    SocketAddr::V4(_) => [127, 0, 0, 1].into(),
                    SocketAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
                }
            } else {
                addr.ip()
            };
            let woke = TcpStream::connect_timeout(
                &SocketAddr::new(ip, addr.port()),
                Duration::from_secs(1),
            );
            // Wait for the listener to close, so the port can be reused.
            if let (Ok(_), Some(t)) = (woke, lock(&sh.acceptor).take()) {
                let _ = t.join();
            }
        }
        sh.notify();
    }

    /// The `.syncfs/peers` provider.
    pub fn provider(&self) -> Arc<dyn Provider> {
        let net = self.clone();
        Arc::new(FnProvider::new("peers", move || {
            let snap = net.snapshot();
            let sh = &net.shared;
            json!({
                "implemented": true,
                "cluster_name": sh.me.cluster_name,
                "node_id": sh.me.node_id,
                "protocol_version": wire::PROTOCOL_VERSION,
                "protocol": {
                    "own": sh.advertised(),
                    "target": sh.target(),
                    "pin": lock(&sh.protocol).pin(),
                    "announced": sh.announced.load(Ordering::SeqCst),
                    "heard": lock(&sh.protocol).heard().clone(),
                },
                "listen": net.listen_addr().map(|a| a.to_string()),
                "heartbeat_ms": sh.heartbeat.get().as_millis() as u64,
                "down_after_ms": sh.down_after().as_millis() as u64,
                "cluster_size": snap.cluster_size,
                "quorum": snap.quorum,
                "reachable": snap.reachable,
                "have_quorum": snap.have_quorum,
                "up": snap.up_ids(),
                "warnings": snap.warnings,
                "peers": snap.peers,
            })
        }))
    }
}

impl Shared {
    /// Silence after which a peer counts as down (the read timeout of
    /// every connection).
    fn down_after(&self) -> Duration {
        self.heartbeat.get() * DOWN_AFTER_HEARTBEATS
    }

    fn notify(&self) {
        *lock(&self.epoch) += 1;
        self.changed.notify_all();
    }

    fn stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    fn snapshot(&self) -> Snapshot {
        let now = Instant::now();
        let ms = |d: Duration| d.as_millis() as u64;
        let mut peers: Vec<PeerStatus> =
            self.slots
                .iter()
                .map(|s| {
                    let i = lock(&s.info);
                    PeerStatus {
                        id: s.id,
                        address: s.address.clone(),
                        is_self: false,
                        state: i.state,
                        state_age_ms: ms(now - i.since),
                        last_seen_ms_ago: i.last_seen.map(|t| ms(now - t)),
                        direction: if self.me.dials(s.id) {
                            "outbound"
                        } else {
                            "inbound"
                        },
                        connects: i.connects,
                        incarnation: i.incarnation,
                        last_error: i.last_error.clone(),
                        sees: i.sees.clone(),
                        members_mismatch: i.members_mismatch.clone(),
                        role: i.role,
                        bulk_lane: i.lane.is_some(),
                        handshake: i.protocol.map(|p| {
                            if p.is_extended() {
                                "extended"
                            } else {
                                "plain"
                            }
                        }),
                        protocol: i.protocol.map(|p| p.range()),
                        session_protocol: i.conn.as_ref().map(|_| i.versions.session()),
                    }
                })
                .collect();
        let warnings: Vec<String> = self
            .slots
            .iter()
            .filter_map(|s| lock(&s.info).warning.clone())
            .collect();
        let up = peers.iter().filter(|p| p.state == PeerState::Up).count();
        let mut sees: Vec<NodeId> = peers
            .iter()
            .filter(|p| p.state == PeerState::Up)
            .map(|p| p.id)
            .chain([self.me.node_id])
            .collect();
        sees.sort_unstable();
        peers.push(PeerStatus {
            id: self.me.node_id,
            address: self.self_address.clone(),
            is_self: true,
            state: PeerState::Up,
            state_age_ms: 0,
            last_seen_ms_ago: Some(0),
            direction: "self",
            connects: 0,
            incarnation: Some(self.me.incarnation),
            last_error: None,
            sees,
            members_mismatch: None,
            role: Some(self.me.role),
            bulk_lane: false,
            handshake: None,
            protocol: Some(self.advertised()),
            session_protocol: None,
        });
        peers.sort_by_key(|p| p.id);
        let reachable = up + 1;
        Snapshot {
            node_id: self.me.node_id,
            cluster_size: self.cluster_size,
            quorum: self.quorum,
            reachable,
            have_quorum: reachable >= self.quorum,
            peers,
            warnings,
        }
    }

    fn up_ids(&self) -> Vec<NodeId> {
        let mut up: Vec<NodeId> = self
            .slots
            .iter()
            .filter(|s| lock(&s.info).state == PeerState::Up)
            .map(|s| s.id)
            .collect();
        up.push(self.me.node_id);
        up.sort_unstable();
        up
    }

    fn set_state(&self, slot: &Slot, state: PeerState, error: Option<String>) {
        let mut i = lock(&slot.info);
        if i.state != state {
            i.state = state;
            i.since = Instant::now();
        }
        if error.is_some() {
            i.last_error = error;
        }
        drop(i);
        self.notify();
    }

    fn own_range(&self) -> Range {
        lock(&self.protocol).own()
    }

    /// What this node advertises in handshakes: its range, with the target
    /// its heartbeats announce (persisted) as `active`.
    fn advertised(&self) -> Range {
        let announced = self.announced_target();
        Range {
            active: announced,
            ..self.own_range()
        }
    }

    fn slot_index(&self, slot: &Slot) -> usize {
        self.slots
            .iter()
            .position(|s| s.id == slot.id)
            .expect("slot of this network")
    }

    /// Wakes the writers of `slot`'s session.
    fn wake(&self, slot: &Slot) {
        let i = lock(&slot.info);
        for c in [&i.conn, &i.lane].into_iter().flatten() {
            let _ = c.tx.send(Out::Wake);
        }
    }

    /// Wakes every writer (the announced target changed).
    fn wake_all(&self) {
        for s in &self.slots {
            self.wake(s);
        }
    }

    /// Records that `ctx`'s lane now writes (`sent`) or reads at `v`, and
    /// wakes the session's writers when the session's version changes.
    fn lane_switched(&self, ctx: &LaneCtx, sent: bool, v: u16) {
        let slot = &self.slots[ctx.index];
        let mut i = lock(&slot.info);
        if i.session != ctx.session || (ctx.lane == Lane::Bulk && i.lane_id != ctx.lane_id) {
            return;
        }
        let before = i.versions.session();
        if let Some(l) = i.versions.lane(ctx.lane) {
            if sent {
                l.sent = v;
            } else {
                l.got = v;
            }
        }
        let after = i.versions.session();
        drop(i);
        if after != before {
            log::info!("node {}: the connection now runs protocol {after}", slot.id);
            self.wake(slot);
            self.notify();
        }
    }

    /// The version of `ctx`'s session (`None` once it is gone).
    fn session_version(&self, ctx: &LaneCtx) -> Option<u16> {
        let i = lock(&self.slots[ctx.index].info);
        (i.session == ctx.session).then(|| i.versions.session())
    }

    /// The version `ctx`'s writer, now at `cur`, must switch to: the
    /// announced target when it is newer. An error when the peer cannot
    /// speak it (the session is then closed, F-D).
    fn switch_due(&self, ctx: &LaneCtx, cur: u16) -> Result<Option<u16>, String> {
        let t = self.announced_target();
        if t <= cur {
            return Ok(None);
        }
        match ctx.peer {
            PeerProtocol::Plain => Err(format!(
                "it speaks protocol 7 only; the cluster's protocol target is {t}"
            )),
            PeerProtocol::Extended(r) if !r.supports(t) => Err(format!(
                "it speaks protocol up to {}; the cluster's protocol target is {t}",
                r.max
            )),
            _ if wire::dialect(t).is_none() => Err(format!("no framing for protocol {t}")),
            _ => Ok(Some(t)),
        }
    }

    /// Closes `ctx`'s session (both lanes), recording why.
    fn close_session(&self, ctx: &LaneCtx, reason: String) {
        let slot = &self.slots[ctx.index];
        let mut i = lock(&slot.info);
        if i.session != ctx.session {
            return;
        }
        i.close_reason.get_or_insert(reason);
        for c in [&i.conn, &i.lane].into_iter().flatten() {
            let _ = c.stream.shutdown(Shutdown::Both);
        }
    }

    fn target(&self) -> u16 {
        lock(&self.protocol).target()
    }

    /// Records what `peer` advertised in a handshake (persisted with the
    /// next flush) and checks whether the cluster can move on.
    fn hear(&self, peer: NodeId, p: PeerProtocol) {
        lock(&self.protocol).hear(peer, p.range());
        self.maybe_upgrade();
    }

    /// The first node to see that every configured node supports a newer
    /// version persists it as the target and announces it.
    fn maybe_upgrade(&self) {
        let raised = {
            let mut a = lock(&self.protocol);
            let was = a.target();
            match a.full_support() {
                Some(v) if a.raise(v) => Some((was, v)),
                _ => None,
            }
        };
        if let Some((was, v)) = raised {
            log::info!(
                "protocol: every configured node supports protocol {v}: the cluster's \
                 target is now {v} (was {was})"
            );
            self.announce(v);
        }
    }

    /// A peer's heartbeat announced `target`: adopt it if it is newer and
    /// this node speaks it (a rebuilt node that lost its target, or one
    /// that was down when the target moved).
    fn adopt(&self, from: NodeId, target: u16) {
        let (raised, max, pin) = {
            let mut a = lock(&self.protocol);
            if target <= a.target() {
                return;
            }
            (a.raise(target), a.own().max, a.pin())
        };
        if raised {
            log::info!("protocol: adopting the cluster's target {target} announced by node {from}");
            self.announce(target);
        } else if let Some(pin) = pin.filter(|p| target > *p) {
            self.warn_limited(format!(
                "protocol: node {from} announces the cluster's target {target}, but this node \
                 is pinned at {pin} by a downgrade"
            ));
        } else {
            self.warn_limited(format!(
                "protocol: node {from} announces the cluster's target {target}, but this node \
                 speaks at most {max}"
            ));
        }
    }

    /// Persists the agreement, then lets heartbeats announce `v`. If the
    /// store cannot be written, nothing is announced; the next heartbeat
    /// tries again.
    fn announce(&self, v: u16) {
        if let Some(f) = &self.flusher {
            if let Err(e) = f.flush_now() {
                lock(&self.protocol).repersist_target();
                log::error!("protocol: persisting target {v} failed, not announcing it yet: {e}");
                return;
            }
        }
        if self.announced.fetch_max(v, Ordering::SeqCst) < v {
            self.wake_all();
        }
    }

    /// The target heartbeats carry.
    fn announced_target(&self) -> u16 {
        let t = self.target();
        if t > self.announced.load(Ordering::SeqCst) {
            self.announce(t);
        }
        self.announced.load(Ordering::SeqCst)
    }

    /// The configured peer whose address resolves to `ip`, if exactly one.
    fn node_at(&self, ip: std::net::IpAddr) -> Option<NodeId> {
        let mut found = self.slots.iter().filter(|s| {
            s.address
                .to_socket_addrs()
                .is_ok_and(|mut a| a.any(|a| a.ip() == ip))
        });
        match (found.next(), found.next()) {
            (Some(s), None) => Some(s.id),
            _ => None,
        }
    }

    /// Logs at warn, or at debug when the same text was warned about in
    /// the last minute (a misconfigured peer retries forever).
    fn warn_limited(&self, text: String) {
        let mut l = lock(&self.logged);
        let now = Instant::now();
        let recent = l
            .get(&text)
            .is_some_and(|t| now.duration_since(*t) < Duration::from_secs(60));
        if recent {
            log::debug!("{text}");
        } else {
            log::warn!("{text}");
            l.insert(text, now);
        }
    }
}

fn accept_loop(sh: Arc<Shared>, listener: TcpListener) {
    for stream in listener.incoming() {
        if sh.stopping() {
            return;
        }
        let Ok(stream) = stream else { continue };
        let sh = Arc::clone(&sh);
        let _ = std::thread::Builder::new()
            .stack_size(NET_THREAD_STACK)
            .name("syncfs-conn".into())
            .spawn(move || accept_one(sh, stream));
    }
}

fn accept_one(sh: Arc<Shared>, mut stream: TcpStream) {
    let peer_addr = stream
        .peer_addr()
        .map_or_else(|_| "?".into(), |a| a.to_string());
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(sh.handshake_timeout));
    let _ = stream.set_write_timeout(Some(sh.handshake_timeout));
    let own = sh.advertised();
    match handshake::accept(&mut stream, &sh.me, own) {
        Ok((hello, peer)) => {
            let start = peer.start(own);
            if sh.stopping() {
                return;
            }
            let Some(slot) = sh.slots.iter().find(|s| s.id == hello.node_id) else {
                return; // check_hello guarantees membership
            };
            sh.hear(slot.id, peer);
            if hello.lane == Lane::Bulk {
                accept_lane(&sh, slot, stream, hello.incarnation, peer, start);
                return;
            }
            run_session(
                &sh,
                slot,
                stream,
                hello.incarnation,
                &hello.members,
                hello.role,
                (peer, start),
            );
        }
        Err(HandshakeError::BelowTarget { target }) => {
            let node = stream
                .peer_addr()
                .ok()
                .and_then(|a| sh.node_at(a.ip()))
                .map_or_else(String::new, |id| format!(" (node {id})"));
            sh.warn_limited(format!(
                "refused connection from {peer_addr}{node}: it speaks protocol 7 only; the \
                 cluster's protocol target is {target}"
            ));
        }
        Err(HandshakeError::Refused(r)) => {
            sh.warn_limited(format!(
                "refused connection from {peer_addr} ({:?}): {}",
                r.reason, r.detail
            ));
        }
        Err(HandshakeError::Wire(e)) if e.is_eof() => {} // e.g. a port probe
        Err(e) => sh.warn_limited(format!("handshake with {peer_addr} failed: {e}")),
    }
}

fn backoff_bounds(heartbeat: Duration) -> (Duration, Duration) {
    let cap = (heartbeat * 5).clamp(Duration::from_secs(1), Duration::from_secs(30));
    let initial = (heartbeat / 2).clamp(Duration::from_millis(10), cap);
    (initial, cap)
}

/// An established connection: the peer's `Welcome`, how the handshake
/// went, and the version the connection starts at.
type Connected = (TcpStream, Welcome, PeerProtocol, u16);

fn connect(sh: &Shared, slot: &Slot) -> Result<Connected, HandshakeError> {
    connect_lane(sh, slot, Lane::Main)
}

/// Dials with the extended handshake; a plain-7 peer is redialed with the
/// plain one, unless the cluster has moved past protocol 7.
fn connect_lane(sh: &Shared, slot: &Slot, lane: Lane) -> Result<Connected, HandshakeError> {
    let offer = sh.advertised();
    match connect_as(sh, slot, lane, Some(offer)) {
        Err(HandshakeError::PlainPeer) => {
            let target = offer.active;
            if target > PLAIN_PREAMBLE {
                return Err(HandshakeError::BelowTarget { target });
            }
            connect_as(sh, slot, lane, None)
        }
        r => r,
    }
}

fn connect_as(
    sh: &Shared,
    slot: &Slot,
    lane: Lane,
    offer: Option<Range>,
) -> Result<Connected, HandshakeError> {
    let addrs: Vec<SocketAddr> = slot.address.to_socket_addrs()?.collect();
    let mut last = io::Error::new(io::ErrorKind::NotFound, "address resolved to nothing");
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, sh.handshake_timeout) {
            Ok(mut s) => {
                let _ = s.set_nodelay(true);
                s.set_read_timeout(Some(sh.handshake_timeout))?;
                s.set_write_timeout(Some(sh.handshake_timeout))?;
                let (w, p) = handshake::dial_lane(&mut s, &sh.me, slot.id, lane, offer)?;
                let start = offer.map_or(PLAIN_PREAMBLE, |o| p.start(o));
                return Ok((s, w, p, start));
            }
            Err(e) => last = e,
        }
    }
    Err(last.into())
}

fn dial_loop(sh: Arc<Shared>, index: usize) {
    let slot = &sh.slots[index];
    let mut backoff = backoff_bounds(sh.heartbeat.get()).0;
    let mut had_session = false;
    let mut rng = random_u64() | 1;
    while !sh.stopping() {
        // Recomputed every round: a reload may change the heartbeat.
        let (initial, cap) = backoff_bounds(sh.heartbeat.get());
        // `connecting` until the first attempt ends; afterwards retries keep
        // the down/rejected state (and its age) until one succeeds.
        if lock(&slot.info).state == PeerState::Unknown {
            sh.set_state(slot, PeerState::Connecting, None);
        }
        match connect(&sh, slot) {
            Ok((stream, w, peer, start)) => {
                had_session = true;
                backoff = initial;
                sh.hear(slot.id, peer);
                run_session(
                    &sh,
                    slot,
                    stream,
                    w.incarnation,
                    &w.members,
                    w.role,
                    (peer, start),
                );
            }
            Err(e) => {
                let state = match e {
                    HandshakeError::Rejected(_)
                    | HandshakeError::Version { .. }
                    | HandshakeError::BelowTarget { .. }
                    | HandshakeError::PeerBelowTarget { .. }
                    | HandshakeError::TargetTooNew { .. }
                    | HandshakeError::WrongNode { .. } => {
                        sh.warn_limited(format!("node {} at {}: {e}", slot.id, slot.address));
                        PeerState::Rejected
                    }
                    _ => {
                        log::debug!("node {} at {}: {e}", slot.id, slot.address);
                        PeerState::Down
                    }
                };
                sh.set_state(slot, state, Some(e.to_string()));
            }
        }
        if sh.stopping() {
            break;
        }
        // xorshift for +-20% jitter.
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let jitter = 0.8 + (rng % 1000) as f64 / 2500.0;
        let wait = backoff.mul_f64(jitter);
        // Test hook (issue #81): once the redial backoff is at its cap,
        // wait this long instead, to delay reconnecting to a restarted peer.
        // Issue #111: a paused peer can drop and come back before the
        // backoff reaches its cap, so the delay also applies to the wait
        // after a session that was up. A restart (#81) still reaches the
        // cap because its dials fail.
        let wait = match test_redial_delay() {
            Some(d) if backoff >= cap || had_session => d,
            _ => wait,
        };
        let epoch = lock(&sh.epoch);
        // Sleep, but wake early on shutdown.
        let deadline = Instant::now() + wait;
        let mut epoch = epoch;
        while !sh.stopping() && Instant::now() < deadline {
            epoch = sh
                .changed
                .wait_timeout(epoch, deadline - Instant::now())
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        drop(epoch);
        backoff = (backoff * 2).min(cap);
    }
}

/// Runs an established connection until it fails or the peer leaves.
fn run_session(
    sh: &Arc<Shared>,
    slot: &Slot,
    stream: TcpStream,
    incarnation: u64,
    members: &[NodeId],
    role: Role,
    (peer, start): (PeerProtocol, u16),
) {
    let warning = sh.me.membership_warning(slot.id, members);
    if let Some(w) = &warning {
        sh.warn_limited(w.clone());
    }
    let session = sh.next_session.fetch_add(1, Ordering::Relaxed);
    let (Ok(writer), Ok(handle)) = (stream.try_clone(), stream.try_clone()) else {
        return;
    };
    let _ = stream.set_read_timeout(Some(sh.down_after()));
    let _ = writer.set_write_timeout(Some(sh.down_after()));
    let (tx, rx) = mpsc::channel();
    let bulk = Arc::new(Mutex::new(std::collections::VecDeque::new()));
    let wbulk = Arc::clone(&bulk);
    {
        let mut i = lock(&slot.info);
        if let Some(old) = i.conn.take() {
            let _ = old.stream.shutdown(Shutdown::Both);
        }
        if i.incarnation.is_some_and(|old| old != incarnation) {
            log::info!("node {} restarted", slot.id);
        }
        i.state = PeerState::Up;
        i.since = Instant::now();
        i.last_seen = Some(Instant::now());
        i.incarnation = Some(incarnation);
        i.connects += 1;
        i.last_error = None;
        i.members_mismatch = warning.as_ref().map(|_| {
            let mut m = members.to_vec();
            m.sort_unstable();
            m.dedup();
            m
        });
        i.warning = warning;
        i.role = Some(role);
        i.protocol = Some(peer);
        i.session = session;
        i.conn = Some(Conn {
            stream: handle,
            tx,
            bulk: Arc::clone(&bulk),
        });
        if let Some(old) = i.lane.take() {
            let _ = old.stream.shutdown(Shutdown::Both);
        }
        i.close_reason = None;
        i.versions = Versions::new(start);
    }
    sh.notify();
    log::info!("node {} at {} is up", slot.id, slot.address);
    if sh.me.dials(slot.id) && sh.me.role.data && role.data {
        let sh2 = Arc::clone(sh);
        let id = slot.id;
        let _ = std::thread::Builder::new()
            .stack_size(NET_THREAD_STACK)
            .name(format!("syncfs-lane-{id}"))
            .spawn(move || dial_lane(&sh2, id, session, incarnation));
    }

    let ctx = LaneCtx {
        index: sh.slot_index(slot),
        session,
        lane: Lane::Main,
        lane_id: 0,
        peer,
    };
    let wsh = Arc::clone(sh);
    let wctx = LaneCtx { ..ctx };
    let spawned = std::thread::Builder::new()
        .stack_size(NET_THREAD_STACK)
        .name(format!("syncfs-tx-{}", slot.id))
        .spawn(move || write_loop(&wsh, &wctx, writer, &rx, &wbulk, start));
    let reason = if spawned.is_err() {
        "cannot start writer thread".to_string()
    } else {
        read_loop(sh, &ctx, &stream, start)
    };
    let _ = stream.shutdown(Shutdown::Both);
    let mut i = lock(&slot.info);
    if i.session == session {
        i.conn = None;
        if let Some(lane) = i.lane.take() {
            let _ = lane.stream.shutdown(Shutdown::Both);
        }
        let reason = i.close_reason.take().unwrap_or(reason);
        i.state = PeerState::Down;
        i.since = Instant::now();
        i.last_error = Some(reason.clone());
        drop(i);
        sh.notify();
        log::info!("node {} is down: {reason}", slot.id);
    }
}

/// Dialer side of the bulk lane of main session `session` with `id` (whose
/// process is `incarnation`). A few attempts; without a lane, bulk
/// messages keep using the main connection.
fn dial_lane(sh: &Arc<Shared>, id: NodeId, session: u64, incarnation: u64) {
    let Some(slot) = sh.slots.iter().find(|s| s.id == id) else {
        return;
    };
    let current = || lock(&slot.info).session == session && !sh.stopping();
    for attempt in 0..5u32 {
        if !current() {
            return;
        }
        match connect_lane(sh, slot, Lane::Bulk) {
            Ok((stream, w, peer, start)) if w.incarnation == incarnation => {
                run_lane(sh, slot, stream, session, peer, start);
                return;
            }
            Ok(_) => return, // the peer restarted: a new session follows
            Err(e) => log::debug!("node {id}: bulk lane attempt {attempt}: {e}"),
        }
        std::thread::sleep(Duration::from_millis(100 << attempt));
    }
    log::warn!("node {id}: no bulk lane; transfers share the main connection");
}

/// Acceptor side: attaches a bulk lane from the process `incarnation` to
/// its main connection (which may still be registering).
fn accept_lane(
    sh: &Arc<Shared>,
    slot: &Slot,
    stream: TcpStream,
    incarnation: u64,
    peer: PeerProtocol,
    start: u16,
) {
    let deadline = Instant::now() + sh.handshake_timeout;
    loop {
        let session = {
            let i = lock(&slot.info);
            (i.conn.is_some() && i.incarnation == Some(incarnation)).then_some(i.session)
        };
        if let Some(session) = session {
            run_lane(sh, slot, stream, session, peer, start);
            return;
        }
        if Instant::now() >= deadline || sh.stopping() {
            log::debug!("node {}: bulk lane without a main connection", slot.id);
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Runs the bulk lane of main session `session` until either fails.
fn run_lane(
    sh: &Arc<Shared>,
    slot: &Slot,
    stream: TcpStream,
    session: u64,
    peer: PeerProtocol,
    start: u16,
) {
    let (Ok(writer), Ok(handle)) = (stream.try_clone(), stream.try_clone()) else {
        return;
    };
    let _ = stream.set_read_timeout(Some(sh.down_after()));
    let _ = writer.set_write_timeout(Some(sh.down_after()));
    let (tx, rx) = mpsc::channel();
    let bulk = Arc::new(Mutex::new(std::collections::VecDeque::new()));
    let lane_id = sh.next_session.fetch_add(1, Ordering::Relaxed);
    {
        let mut i = lock(&slot.info);
        if i.session != session || i.conn.is_none() {
            return;
        }
        if let Some(old) = i.lane.take() {
            let _ = old.stream.shutdown(Shutdown::Both);
        }
        i.lane = Some(Conn {
            stream: handle,
            tx,
            bulk: Arc::clone(&bulk),
        });
        i.lane_id = lane_id;
        i.versions.bulk = Some(LaneVersions {
            sent: start,
            got: start,
        });
    }
    sh.notify();
    log::debug!("node {}: bulk lane up", slot.id);
    let ctx = LaneCtx {
        index: sh.slot_index(slot),
        session,
        lane: Lane::Bulk,
        lane_id,
        peer,
    };
    let wsh = Arc::clone(sh);
    let wctx = LaneCtx { ..ctx };
    let spawned = std::thread::Builder::new()
        .stack_size(NET_THREAD_STACK)
        .name(format!("syncfs-ltx-{}", slot.id))
        .spawn(move || write_loop(&wsh, &wctx, writer, &rx, &bulk, start));
    let reason = if spawned.is_err() {
        "cannot start bulk lane writer".to_string()
    } else {
        read_loop(sh, &ctx, &stream, start)
    };
    let _ = stream.shutdown(Shutdown::Both);
    let mut i = lock(&slot.info);
    if i.lane_id == lane_id && i.lane.is_some() {
        i.lane = None;
        i.versions.bulk = None;
        // The main connection goes too: what was in flight on the lane is
        // lost, and a new session tells everyone to resend.
        if i.session == session {
            if i.conn.is_some() {
                i.close_reason
                    .get_or_insert_with(|| format!("bulk lane: {reason}"));
            }
            if let Some(c) = &i.conn {
                let _ = c.stream.shutdown(Shutdown::Both);
            }
        }
        drop(i);
        sh.notify();
    }
}

fn read_loop(sh: &Shared, ctx: &LaneCtx, mut stream: &TcpStream, start: u16) -> String {
    let slot = &sh.slots[ctx.index];
    // The version this lane's frames from the peer are at.
    let mut cur = start;
    loop {
        let msg = match wire::read_frame_at(&mut stream, MAX_FRAME_LEN, cur) {
            Ok(m) => m,
            Err(e) if e.is_eof() => return "connection closed".into(),
            Err(wire::WireError::Io(e))
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                return "heartbeat timeout".into()
            }
            Err(e) => return e.to_string(),
        };
        let mut i = lock(&slot.info);
        i.last_seen = Some(Instant::now());
        match msg {
            Message::Heartbeat(h) => i.sees = h.up,
            Message::HeartbeatExt(h) => {
                i.sees = h.up;
                drop(i);
                sh.adopt(slot.id, h.target);
            }
            Message::Goodbye { reason } => return format!("left: {reason}"),
            Message::Switch { version } => {
                drop(i);
                if !ctx.peer.is_extended() {
                    return "protocol error: switch on a plain connection".into();
                }
                if version <= cur {
                    return format!("protocol error: switch to protocol {version} at {cur}");
                }
                if !sh.own_range().supports(version) || wire::dialect(version).is_none() {
                    return format!(
                        "the peer switched to protocol {version}, which this node does not speak"
                    );
                }
                log::debug!(
                    "node {}: {:?} lane: reading protocol {version}",
                    slot.id,
                    ctx.lane
                );
                cur = version;
                sh.lane_switched(ctx, false, version);
            }
            m @ (Message::Hello(_)
            | Message::Welcome(_)
            | Message::Reject(_)
            | Message::HelloExt(_)
            | Message::WelcomeExt(_)) => {
                return format!("protocol error: {} after handshake", m.kind())
            }
            other => {
                drop(i);
                let h = sh
                    .handlers
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .iter()
                    .find(|(f, _)| f(&other))
                    .map(|(_, h)| Arc::clone(h));
                match h {
                    Some(h) => h(slot.id, other),
                    None => log::debug!("node {}: dropping {} (no handler)", slot.id, other.kind()),
                }
            }
        }
    }
}

fn write_loop(
    sh: &Shared,
    ctx: &LaneCtx,
    mut stream: TcpStream,
    rx: &mpsc::Receiver<Out>,
    bulk: &Mutex<std::collections::VecDeque<(Message, u16)>>,
    start: u16,
) {
    let extended = ctx.peer.is_extended();
    // The version this lane's frames to the peer are at.
    let mut cur = start;
    let mut seq = 0u64;
    let mut next_beat = Instant::now();
    // Bulk messages announced but not sent yet.
    let mut queued = 0usize;
    // Messages waiting for the session to reach their version, and
    // everything sent after them (order is kept).
    let mut held: std::collections::VecDeque<(Message, u16)> = Default::default();
    'run: loop {
        // F-C: the last frame at the old version is the marker.
        match sh.switch_due(ctx, cur) {
            Ok(None) => {}
            Ok(Some(v)) => {
                if wire::write_frame_at(&mut stream, &Message::Switch { version: v }, cur).is_err()
                {
                    break;
                }
                log::debug!(
                    "node {}: {:?} lane: writing protocol {v}",
                    sh.slots[ctx.index].id,
                    ctx.lane
                );
                cur = v;
                sh.lane_switched(ctx, true, v);
            }
            Err(reason) => {
                let id = sh.slots[ctx.index].id;
                sh.warn_limited(format!("closing the connection to node {id}: {reason}"));
                sh.close_session(ctx, reason);
                break;
            }
        }
        let Some(session) = sh.session_version(ctx) else {
            break;
        };
        while held.front().is_some_and(|(_, since)| *since <= session) {
            let (m, _) = held.pop_front().expect("checked");
            if wire::write_frame_at(&mut stream, &m, cur).is_err() {
                break 'run;
            }
        }
        let now = Instant::now();
        let out = if now >= next_beat {
            next_beat = now + sh.heartbeat.get();
            seq += 1;
            // Only an extended connection's peer can decode the target.
            let beat = if extended {
                Message::HeartbeatExt(HeartbeatExt {
                    seq,
                    up: sh.up_ids(),
                    target: sh.announced_target(),
                })
            } else {
                Message::Heartbeat(Heartbeat {
                    seq,
                    up: sh.up_ids(),
                })
            };
            // Heartbeats never wait behind held messages.
            if wire::write_frame_at(&mut stream, &beat, cur).is_err() {
                break;
            }
            continue;
        } else if queued > 0 {
            // Control messages first, then one bulk message.
            match rx.try_recv() {
                Ok(o) => o,
                Err(mpsc::TryRecvError::Disconnected) => break,
                Err(mpsc::TryRecvError::Empty) => {
                    queued -= 1;
                    match lock(bulk).pop_front() {
                        Some((m, since)) => Out::Msg(Box::new(m), since),
                        None => continue,
                    }
                }
            }
        } else {
            match rx.recv_timeout(next_beat - now) {
                Ok(o) => o,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => break,
            }
        };
        let (msg, since) = match out {
            Out::Bulk => {
                queued += 1;
                continue;
            }
            Out::Wake => continue,
            Out::Msg(m, since) => (*m, since),
        };
        let bye = matches!(msg, Message::Goodbye { .. });
        // A goodbye ends the session: it does not wait either.
        if !bye && (!held.is_empty() || since > session) {
            held.push_back((msg, since));
            continue;
        }
        if wire::write_frame_at(&mut stream, &msg, cur).is_err() || bye {
            break;
        }
    }
    let _ = stream.shutdown(Shutdown::Both);
}

/// SYNCFS_TEST_REDIAL_DELAY_MS: see the dial loop. Unset, this does
/// nothing. The variable is read once.
fn test_redial_delay() -> Option<Duration> {
    static DELAY: std::sync::OnceLock<Option<Duration>> = std::sync::OnceLock::new();
    *DELAY.get_or_init(|| {
        std::env::var("SYNCFS_TEST_REDIAL_DELAY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(Duration::from_millis)
    })
}

/// Test harnesses (#97): a listener bound to a free port on 127.0.0.1,
/// kept open until [`start_on`] hands it to the node, so nothing else can
/// take the port in between.
#[cfg(test)]
pub(crate) fn test_listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").unwrap()
}

/// The port `l` is bound to.
#[cfg(test)]
pub(crate) fn test_port(l: &TcpListener) -> u16 {
    l.local_addr().unwrap().port()
}

/// Like [`Network::start`], but listens on `listener`, which is already
/// bound to `cfg.listen`, instead of binding the port again (#97).
#[cfg(test)]
pub(crate) fn start_on(cfg: &crate::config::Config, listener: TcpListener) -> Network {
    let net = Network::deferred(cfg, 0, None).unwrap();
    net.listen_on(listener);
    net.listen().unwrap();
    net
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_is_bounded() {
        let (i, c) = backoff_bounds(Duration::from_secs(1));
        assert_eq!((i, c), (Duration::from_millis(500), Duration::from_secs(5)));
        let (i, c) = backoff_bounds(Duration::from_millis(100));
        assert_eq!((i, c), (Duration::from_millis(50), Duration::from_secs(1)));
        let (_, c) = backoff_bounds(Duration::from_secs(60));
        assert_eq!(c, Duration::from_secs(30));
    }
}
