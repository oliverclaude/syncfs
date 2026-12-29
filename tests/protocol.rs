//! Protocol handshake generations and the automatic upgrade (issue #33),
//! in process over localhost TCP.

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use syncfs::config::{resolve, Config, Environment, Mode, NodeId, PartialConfig, Peer};
use syncfs::net::protocol::{self, Agreement, Range};
use syncfs::net::wire::{
    self, Dialect, HeartbeatExt, Hello, HelloExt, Lane, Message, RejectReason, Role, Welcome,
    WelcomeExt, WireError, EXTENDED_PREAMBLE, HANDSHAKE_MAX_FRAME_LEN, MAGIC, PLAIN_PREAMBLE,
    PREAMBLE_LEN,
};
use syncfs::net::{Network, PeerState, ProtocolStore};
use syncfs::repl::store::{decode, Flusher, Store, Table};

const WAIT: Duration = Duration::from_secs(10);

fn config(id: NodeId, ports: &[(NodeId, u16)], listen: u16) -> Config {
    let p = PartialConfig {
        cluster_name: Some("proto".into()),
        node_id: Some(id),
        mode: Some(Mode::Daemon),
        listen: Some(format!("127.0.0.1:{listen}").parse().unwrap()),
        peers: Some(
            ports
                .iter()
                .map(|&(id, port)| Peer {
                    id,
                    address: format!("127.0.0.1:{port}"),
                })
                .collect(),
        ),
        state_dir: Some("/tmp/syncfs-protocol-test".into()),
        heartbeat_interval: Some("100ms".parse().unwrap()),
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

/// A fake protocol 10 for this test process: frames carry a 0xF9 byte
/// before the postcard payload, so a frame read at the wrong version fails
/// to decode (0xF9 starts a varint far past the last variant).
struct Fake10;

impl Dialect for Fake10 {
    fn encode_payload(&self, msg: &Message, mut out: Vec<u8>) -> Vec<u8> {
        out.push(0xF9);
        out.extend_from_slice(&wire::encode(msg)[4..]);
        out
    }
    fn decode_payload(&self, payload: &[u8]) -> Result<Message, WireError> {
        match payload.split_first() {
            Some((0xF9, rest)) => wire::decode_payload(rest),
            _ => Err(WireError::Empty),
        }
    }
}

fn fake_10() {
    wire::define_test_dialect(10, &Fake10);
}

#[test]
fn the_fake_10_framing_differs_from_7() {
    fake_10();
    let m = Message::JournalAck { origin: 1, seq: 2 };
    let mut at8 = Vec::new();
    wire::write_frame_at(&mut at8, &m, 10).unwrap();
    assert!(wire::read_frame_at(&mut &at8[..], wire::MAX_FRAME_LEN, 7).is_err());
    assert_eq!(
        wire::read_frame_at(&mut &at8[..], wire::MAX_FRAME_LEN, 10).unwrap(),
        m
    );
    let at7 = wire::encode(&m);
    assert!(wire::read_frame_at(&mut &at7[..], wire::MAX_FRAME_LEN, 10).is_err());
}

fn members(n: usize) -> Vec<(NodeId, u16)> {
    let listeners = common::listen_ports(n);
    let ports = common::ports_of(&listeners);
    common::hold(listeners);
    (1..=n as NodeId).zip(ports).collect()
}

fn range(min: u16, max: u16, active: u16) -> Range {
    Range { min, max, active }
}

/// A network whose agreement starts from `own` and `target` (lets tests
/// pretend a build speaks a newer protocol than this one).
fn start(cfg: &Config, own: Range, target: u16, flusher: Option<Arc<Flusher>>) -> Network {
    fake_10();
    let ids: Vec<NodeId> = cfg.peers.iter().map(|p| p.id).collect();
    let agreement = Arc::new(Mutex::new(Agreement::new(cfg.node_id, &ids, own, target)));
    common::start_network_with(cfg, 0, Some(ProtocolStore { agreement, flusher })).unwrap()
}

fn handshake_of(net: &Network, peer: NodeId) -> Option<&'static str> {
    net.snapshot()
        .peers
        .iter()
        .find(|p| p.id == peer)
        .and_then(|p| p.handshake)
}

fn preamble(v: u16) -> Vec<u8> {
    let mut p = MAGIC.to_vec();
    p.extend_from_slice(&v.to_be_bytes());
    p
}

fn read_preamble(s: &mut TcpStream) -> Option<u16> {
    let mut p = [0; PREAMBLE_LEN];
    s.read_exact(&mut p).ok()?;
    wire::parse_preamble(&p).ok()
}

fn closed(s: &mut TcpStream) -> bool {
    let mut b = [0; 64];
    loop {
        match s.read(&mut b) {
            Ok(0) => return true,
            Ok(_) => continue,
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => return true,
            Err(_) => return false,
        }
    }
}

fn plain_hello(node_id: NodeId) -> Hello {
    Hello {
        node_id,
        cluster_name: "proto".into(),
        members: vec![1, 2],
        incarnation: 7,
        software: "plain-7".into(),
        role: Role::default(),
        lane: wire::Lane::Main,
    }
}

#[test]
fn new_nodes_use_the_extended_handshake() {
    let m = members(2);
    let a = common::start_network(&config(1, &m, m[0].1)).unwrap();
    let b = common::start_network(&config(2, &m, m[1].1)).unwrap();
    assert!(a.wait_until(WAIT, |s| s.state_of(2) == Some(PeerState::Up)));
    assert!(b.wait_until(WAIT, |s| s.state_of(1) == Some(PeerState::Up)));
    assert_eq!(handshake_of(&a, 2), Some("extended"));
    assert_eq!(handshake_of(&b, 1), Some("extended"));
    let peer = a.snapshot().peers.into_iter().find(|p| p.id == 2).unwrap();
    let p = peer.protocol.unwrap();
    assert_eq!(
        (p.min, p.max),
        (protocol::MIN_SUPPORTED, protocol::MAX_SUPPORTED)
    );
    // Both builds speak 8 (issue #54): the cluster moves there by itself.
    assert!(a.wait_until(WAIT, |_| a.protocol_target() == protocol::MAX_SUPPORTED));
    a.shutdown();
    b.shutdown();
}

/// An old plain-7 dialer (writes preamble 7 first) is answered with the
/// plain handshake and gets plain heartbeats.
#[test]
fn a_plain_7_dialer_is_accepted_with_the_plain_handshake() {
    let m = members(2);
    let node2 = common::start_network(&config(2, &m, m[1].1)).unwrap();
    let mut s = TcpStream::connect(("127.0.0.1", m[1].1)).unwrap();
    s.set_read_timeout(Some(WAIT)).unwrap();
    s.write_all(&preamble(PLAIN_PREAMBLE)).unwrap();
    assert_eq!(read_preamble(&mut s), Some(PLAIN_PREAMBLE));
    wire::write_frame(&mut s, &Message::Hello(plain_hello(1))).unwrap();
    match wire::read_frame(&mut s, HANDSHAKE_MAX_FRAME_LEN).unwrap() {
        Message::Welcome(w) => assert_eq!(w.node_id, 2),
        other => panic!("{other:?}"),
    }
    assert!(node2.wait_until(WAIT, |s| s.state_of(1) == Some(PeerState::Up)));
    assert_eq!(handshake_of(&node2, 1), Some("plain"));
    match wire::read_frame(&mut s, wire::MAX_FRAME_LEN).unwrap() {
        Message::Heartbeat(_) => {}
        other => panic!("a plain peer must get plain heartbeats, got {other:?}"),
    }
    node2.shutdown();
}

/// A plain-7 acceptor: writes preamble 7 first and closes on any other
/// dialer preamble; on a plain `Hello` it welcomes as node 2.
fn plain_7_acceptor(listener: TcpListener, attempts: Arc<Mutex<Vec<u16>>>) {
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let Ok(mut s) = s else { return };
            let attempts = Arc::clone(&attempts);
            std::thread::spawn(move || {
                s.set_read_timeout(Some(WAIT)).unwrap();
                s.write_all(&preamble(PLAIN_PREAMBLE)).unwrap();
                let Some(theirs) = read_preamble(&mut s) else {
                    return;
                };
                attempts.lock().unwrap().push(theirs);
                if theirs != PLAIN_PREAMBLE {
                    return; // closes, as a plain-7 build does
                }
                let Ok(Message::Hello(h)) = wire::read_frame(&mut s, HANDSHAKE_MAX_FRAME_LEN)
                else {
                    return;
                };
                let w = Welcome {
                    node_id: 2,
                    incarnation: 9,
                    software: "plain-7".into(),
                    members: h.members,
                    role: Role::default(),
                };
                wire::write_frame(&mut s, &Message::Welcome(w)).unwrap();
                // Stay up a while, answering nothing (heartbeats keep it up
                // for 3 intervals).
                std::thread::sleep(Duration::from_secs(2));
            });
        }
    });
}

#[test]
fn a_new_dialer_falls_back_to_the_plain_handshake_for_a_plain_7_acceptor() {
    let m = members(2);
    let listener = common::take_listener(m[1].1);
    let attempts = Arc::new(Mutex::new(Vec::new()));
    plain_7_acceptor(listener, Arc::clone(&attempts));
    let node1 = common::start_network(&config(1, &m, m[0].1)).unwrap();
    assert!(node1.wait_until(WAIT, |s| s.state_of(2) == Some(PeerState::Up)));
    assert_eq!(handshake_of(&node1, 2), Some("plain"));
    let seen = attempts.lock().unwrap().clone();
    assert_eq!(
        &seen[..2],
        [EXTENDED_PREAMBLE, PLAIN_PREAMBLE],
        "offers extended, then redials plain"
    );
    let peer = node1
        .snapshot()
        .peers
        .into_iter()
        .find(|p| p.id == 2)
        .unwrap();
    assert_eq!(peer.protocol, Some(range(7, 7, 7)), "plain-7 speaks 7 only");
    node1.shutdown();
}

/// Once the cluster's target is past 7, a plain-7 dialer is turned away at
/// the preamble: it sees a different preamble and the connection closes.
#[test]
fn a_plain_7_dialer_is_turned_away_once_the_target_is_past_7() {
    let m = members(2);
    let node2 = start(&config(2, &m, m[1].1), range(7, 10, 10), 10, None);
    let mut s = TcpStream::connect(("127.0.0.1", m[1].1)).unwrap();
    s.set_read_timeout(Some(WAIT)).unwrap();
    s.write_all(&preamble(PLAIN_PREAMBLE)).unwrap();
    assert_eq!(read_preamble(&mut s), Some(EXTENDED_PREAMBLE));
    assert!(closed(&mut s));
    assert_eq!(node2.snapshot().state_of(1), Some(PeerState::Unknown));
    node2.shutdown();
}

/// The dialing side of the same rule: a node whose target is past 7 does
/// not fall back to a plain-7 acceptor, and says why.
#[test]
fn a_node_past_7_does_not_fall_back_to_a_plain_7_acceptor() {
    let m = members(2);
    let listener = common::take_listener(m[1].1);
    let attempts = Arc::new(Mutex::new(Vec::new()));
    plain_7_acceptor(listener, Arc::clone(&attempts));
    let node1 = start(&config(1, &m, m[0].1), range(7, 10, 10), 10, None);
    assert!(node1.wait_until(WAIT, |s| s.state_of(2) == Some(PeerState::Rejected)));
    let err = node1.snapshot().peers[1].last_error.clone().unwrap();
    assert!(
        err.contains("protocol 7 only") && err.contains("target is 10"),
        "{err}"
    );
    assert!(
        attempts
            .lock()
            .unwrap()
            .iter()
            .all(|v| *v == EXTENDED_PREAMBLE),
        "never redials plain"
    );
    node1.shutdown();
}

fn flusher(dir: &std::path::Path) -> Arc<Flusher> {
    Flusher::new(Arc::new(Store::open(dir).unwrap()))
}

/// Every configured node advertises 10: the first to see it persists 10 and
/// announces it; every node ends with target 10.
#[test]
fn the_cluster_moves_on_once_every_node_supports_a_newer_version() {
    fake_10();
    let m = members(3);
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut flushers = Vec::new();
    let nets: Vec<Network> = (0..3)
        .map(|i| {
            let ids: Vec<NodeId> = m.iter().map(|p| p.0).collect();
            let f = flusher(dirs[i].path());
            let a = protocol::persisted(&f, m[i].0, &ids, None).unwrap();
            // Pretend this build speaks 7..=10.
            *a.lock().unwrap() = Agreement::new(m[i].0, &ids, range(7, 10, 7), 7);
            flushers.push(Arc::clone(&f));
            common::start_network_with(
                &config(m[i].0, &m, m[i].1),
                0,
                Some(ProtocolStore {
                    agreement: a,
                    flusher: Some(f),
                }),
            )
            .unwrap()
        })
        .collect();
    for n in &nets {
        assert!(
            n.wait_until(WAIT, |_| n.protocol_announced() == 10),
            "{}",
            n.protocol_target()
        );
    }
    // Persisted before it was announced.
    for (i, f) in flushers.iter().enumerate() {
        let v = f
            .store()
            .get(Table::Meta, protocol::TARGET_KEY)
            .unwrap()
            .map(|b| decode::<u16>(&b).unwrap());
        assert_eq!(v, Some(10), "node {}", m[i].0);
    }
    for n in &nets {
        n.shutdown();
    }
}

/// A node capped at 7 (or a plain-7 node) holds the whole cluster at 7.
#[test]
fn one_node_that_speaks_only_7_holds_the_cluster() {
    let m = members(3);
    let owns = [range(7, 10, 7), range(7, 10, 7), range(7, 7, 7)];
    let nets: Vec<Network> = (0..3)
        .map(|i| start(&config(m[i].0, &m, m[i].1), owns[i], 7, None))
        .collect();
    for n in &nets {
        assert!(n.wait_until(WAIT, |s| s.reachable == 3));
    }
    std::thread::sleep(Duration::from_millis(500));
    for n in &nets {
        assert_eq!(n.protocol_target(), 7);
    }
    for n in &nets {
        n.shutdown();
    }
}

/// A node that has not heard every configured member (here node 4 never
/// starts) cannot decide, but adopts the target its peers announce in
/// their heartbeats (as a rebuilt node that lost its Meta keys does).
#[test]
fn a_node_adopts_the_target_announced_in_heartbeats() {
    let m = members(4);
    let three = &m[..3];
    // Nodes 1 and 2 already agreed on 10 with node 3; node 3 lost it.
    let n1 = start(&config(1, three, m[0].1), range(7, 10, 10), 10, None);
    let n2 = start(&config(2, three, m[1].1), range(7, 10, 10), 10, None);
    // Node 3 believes the cluster is {1, 2, 3, 4} and never hears node 4.
    let n3 = start(&config(3, &m, m[2].1), range(7, 10, 7), 7, None);
    assert!(n3.wait_until(WAIT, |_| n3.protocol_target() == 10));
    for n in [n1, n2, n3] {
        n.shutdown();
    }
}

fn peer_of(net: &Network, id: NodeId) -> syncfs::net::PeerStatus {
    net.snapshot()
        .peers
        .into_iter()
        .find(|p| p.id == id)
        .unwrap()
}

/// F-D2: an extended dialer whose newest protocol is older than the
/// acceptor's target is refused with `ProtocolBelowTarget`.
#[test]
fn an_extended_node_below_the_target_is_rejected_with_a_reason() {
    let m = members(2);
    let n2 = start(&config(2, &m, m[1].1), range(7, 10, 10), 10, None);
    let n1 = start(&config(1, &m, m[0].1), range(7, 7, 7), 7, None);
    assert!(n1.wait_until(WAIT, |s| s.state_of(2) == Some(PeerState::Rejected)));
    let err = peer_of(&n1, 2).last_error.unwrap();
    assert!(
        err.contains("ProtocolBelowTarget")
            && err.contains("node 1 speaks protocol up to 7; the cluster's protocol target is 10"),
        "{err}"
    );
    assert_ne!(n2.snapshot().state_of(1), Some(PeerState::Up));
    // The reason on the wire.
    let mut s = TcpStream::connect(("127.0.0.1", m[1].1)).unwrap();
    s.set_read_timeout(Some(WAIT)).unwrap();
    s.write_all(&preamble(EXTENDED_PREAMBLE)).unwrap();
    assert_eq!(read_preamble(&mut s), Some(EXTENDED_PREAMBLE));
    let hello = HelloExt {
        hello: plain_hello(1),
        protocol: range(7, 7, 7),
    };
    wire::write_frame(&mut s, &Message::HelloExt(hello)).unwrap();
    match wire::read_frame(&mut s, HANDSHAKE_MAX_FRAME_LEN).unwrap() {
        Message::Reject(r) => {
            assert_eq!(r.reason, RejectReason::ProtocolBelowTarget { target: 10 })
        }
        other => panic!("{other:?}"),
    }
    n1.shutdown();
    n2.shutdown();
}

/// A dialled node that cannot speak the dialler's target answers
/// `Reject {ProtocolBelowTarget}` instead of `WelcomeExt`, so the dialler
/// shows `rejected` with the reason (and the acceptor never comes up).
#[test]
fn a_node_that_cannot_speak_the_dialers_target_rejects_it_with_the_reason() {
    let m = members(2);
    let n1 = start(&config(1, &m, m[0].1), range(7, 10, 10), 10, None);
    let n2 = start(&config(2, &m, m[1].1), range(7, 7, 7), 7, None);
    assert!(n1.wait_until(WAIT, |s| s.state_of(2) == Some(PeerState::Rejected)));
    let err = peer_of(&n1, 2).last_error.unwrap();
    assert!(
        err.contains("rejected by peer")
            && err.contains("ProtocolBelowTarget")
            && err.contains("node 2 speaks protocol up to 7; node 1's protocol target is 10"),
        "{err}"
    );
    std::thread::sleep(Duration::from_millis(300));
    assert_ne!(n2.snapshot().state_of(1), Some(PeerState::Up));
    assert_eq!(n2.protocol_target(), 7);
    n1.shutdown();
    n2.shutdown();
}

/// The reject on the wire: a raw extended dialer whose target (10) is past
/// what the node speaks (7) gets `Reject`, not `WelcomeExt`.
#[test]
fn the_reject_names_the_dialers_target() {
    let m = members(2);
    let n2 = start(&config(2, &m, m[1].1), range(7, 7, 7), 7, None);
    let mut s = TcpStream::connect(("127.0.0.1", m[1].1)).unwrap();
    s.set_read_timeout(Some(WAIT)).unwrap();
    s.write_all(&preamble(EXTENDED_PREAMBLE)).unwrap();
    assert_eq!(read_preamble(&mut s), Some(EXTENDED_PREAMBLE));
    let hello = HelloExt {
        hello: plain_hello(1),
        protocol: range(7, 10, 10),
    };
    wire::write_frame(&mut s, &Message::HelloExt(hello)).unwrap();
    match wire::read_frame(&mut s, HANDSHAKE_MAX_FRAME_LEN).unwrap() {
        Message::Reject(r) => {
            assert_eq!(r.reason, RejectReason::ProtocolBelowTarget { target: 10 });
            assert!(r.detail.contains("speaks protocol up to 7"), "{}", r.detail);
        }
        other => panic!("expected a reject, got {other:?}"),
    }
    assert!(closed(&mut s));
    n2.shutdown();
}

/// The dialer's own check, for an acceptor that does not reject first (a
/// raw one that answers `WelcomeExt` with a range below the dialer's
/// target): the dialer refuses it and says why.
#[test]
fn a_dialer_refuses_an_acceptor_that_answers_below_its_target() {
    let m = members(2);
    let listener = common::take_listener(m[1].1);
    let n1 = start(&config(1, &m, m[0].1), range(7, 10, 10), 10, None);
    let _raw = RawLane::accept(&listener, range(7, 7, 7), Arc::new(AtomicU16::new(7)));
    assert!(n1.wait_until(WAIT, |s| s.state_of(2) == Some(PeerState::Rejected)));
    let err = peer_of(&n1, 2).last_error.unwrap();
    assert!(
        err.contains("it speaks protocol up to 7; the cluster's protocol target is 10"),
        "{err}"
    );
    n1.shutdown();
}

/// Two nodes whose targets differ start the connection at the newer one;
/// a connected peer that cannot speak a target the node then adopts is
/// closed and, on redial, turned away.
#[test]
fn a_connected_peer_that_cannot_speak_the_new_target_is_closed() {
    let m = members(3);
    // Node 2 is at 10 and only knows node 1; node 3 speaks 7 only.
    let n2 = start(&config(2, &m[..2], m[1].1), range(7, 10, 10), 10, None);
    let n3 = start(&config(3, &[m[0], m[2]], m[2].1), range(7, 7, 7), 7, None);
    std::thread::sleep(Duration::from_millis(200));
    let n1 = start(&config(1, &m, m[0].1), range(7, 10, 7), 7, None);
    assert!(n1.wait_until(WAIT, |_| n1.protocol_target() == 10));
    assert!(n1.wait_until(WAIT, |s| s.state_of(2) == Some(PeerState::Up)));
    let p2 = peer_of(&n1, 2);
    assert_eq!((p2.session_protocol, p2.connects), (Some(10), 1));
    assert!(n1.wait_until(WAIT, |s| s.state_of(3) == Some(PeerState::Rejected)));
    let err = peer_of(&n1, 3).last_error.unwrap();
    assert!(
        err.contains("protocol up to 7") && err.contains("target is 10"),
        "{err}"
    );
    // Node 1 closed it without ever writing a marker node 3 cannot read.
    let err3 = peer_of(&n3, 1).last_error.unwrap_or_default();
    assert!(!err3.contains("switched to protocol"), "{err3}");
    for n in [n1, n2, n3] {
        n.shutdown();
    }
}

/// Collects what a node delivers to its handlers: (from, message).
fn collect(net: &Network) -> Arc<Mutex<Vec<(NodeId, Message)>>> {
    let got = Arc::new(Mutex::new(Vec::new()));
    let g = Arc::clone(&got);
    net.add_handler(
        |m| matches!(m, Message::JournalAck { .. } | Message::BlockData { .. }),
        Arc::new(move |from, m| g.lock().unwrap().push((from, m))),
    );
    got
}

fn block(i: u64) -> Message {
    Message::BlockData {
        req: 1,
        block: i,
        hash: [0; 16],
        data: vec![7; 2000],
    }
}

fn wait_for(what: &str, f: impl Fn() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < WAIT, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// F-C with real nodes: two data nodes (main connection and bulk lane)
/// stream to each other on both lanes; the target moves to 10 when node 3
/// first advertises, and the session switches in place: no reconnect,
/// nothing lost or reordered. A message that exists only at 10 waits until
/// the session has switched on every lane.
#[test]
fn a_live_session_switches_in_place_with_traffic_on_both_lanes() {
    let m = members(3);
    let mut c1 = config(1, &m, m[0].1);
    let mut c2 = config(2, &m, m[1].1);
    c1.mode = Mode::Mount;
    c2.mode = Mode::Mount;
    let n1 = start(&c1, range(7, 10, 7), 7, None);
    let n2 = start(&c2, range(7, 10, 7), 7, None);
    let got1 = collect(&n1);
    let got2 = collect(&n2);
    for (n, peer) in [(&n1, 2), (&n2, 1)] {
        assert!(n.wait_until(WAIT, |_| peer_of(n, peer).bulk_lane));
        assert_eq!(peer_of(n, peer).session_protocol, Some(7));
    }
    // Only at 10: held while the session is at 7.
    assert!(n1.send_at(
        2,
        Message::JournalAck {
            origin: 1,
            seq: 800
        },
        10
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let senders: Vec<_> = [(n1.clone(), 2), (n2.clone(), 1)]
        .into_iter()
        .map(|(n, peer)| {
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let mut i = 0u64;
                while !stop.load(Ordering::SeqCst) {
                    assert!(n.send(peer, block(i)));
                    assert!(n.send(peer, Message::JournalAck { origin: 10, seq: i }));
                    i += 1;
                    std::thread::sleep(Duration::from_millis(1));
                }
                i
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !got2
            .lock()
            .unwrap()
            .iter()
            .any(|(_, m)| matches!(m, Message::JournalAck { seq: 800, .. })),
        "a protocol-10 message went out at 7"
    );
    // Node 3 advertises 7..=10: both data nodes raise to 10 at about the
    // same time and both start switching.
    let n3 = start(&config(3, &m, m[2].1), range(7, 10, 7), 7, None);
    for (n, peer) in [(&n1, 2), (&n2, 1)] {
        assert!(n.wait_until(WAIT, |_| peer_of(n, peer).session_protocol == Some(10)));
    }
    wait_for("the held message", || {
        got2.lock()
            .unwrap()
            .iter()
            .any(|(_, m)| matches!(m, Message::JournalAck { seq: 800, .. }))
    });
    std::thread::sleep(Duration::from_millis(200));
    stop.store(true, Ordering::SeqCst);
    let sent: Vec<u64> = senders.into_iter().map(|s| s.join().unwrap()).collect();
    for (got, n) in [(&got2, sent[0]), (&got1, sent[1])] {
        wait_for("every message", || {
            got.lock().unwrap().len() as u64 >= 2 * n
        });
        let g = got.lock().unwrap();
        let blocks: Vec<u64> = g
            .iter()
            .filter_map(|(_, m)| match m {
                Message::BlockData { block, .. } => Some(*block),
                _ => None,
            })
            .collect();
        let acks: Vec<u64> = g
            .iter()
            .filter_map(|(_, m)| match m {
                Message::JournalAck { origin: 10, seq } => Some(*seq),
                _ => None,
            })
            .collect();
        assert_eq!(
            blocks,
            (0..n).collect::<Vec<_>>(),
            "bulk lane in order, none lost"
        );
        assert_eq!(
            acks,
            (0..n).collect::<Vec<_>>(),
            "main connection in order, none lost"
        );
    }
    for (n, peer) in [(&n1, 2), (&n2, 1)] {
        let p = peer_of(n, peer);
        assert_eq!(
            (p.connects, p.state),
            (1, PeerState::Up),
            "switched without a reconnect"
        );
    }
    for n in [n1, n2, n3] {
        n.shutdown();
    }
}

/// One connection of a raw extended peer (node 2, a data node) that a test
/// drives by hand: it accepts node 1's dial, writes at a version it
/// switches with explicit markers, and records what it reads with the
/// version each frame was read at.
struct RawLane {
    lane: Lane,
    hello: HelloExt,
    w: Arc<Mutex<(TcpStream, u16)>>,
    read: Arc<Mutex<Vec<(u16, Message)>>>,
}

impl RawLane {
    fn accept(l: &TcpListener, own: Range, target: Arc<AtomicU16>) -> RawLane {
        let (mut s, _) = l.accept().unwrap();
        s.set_read_timeout(Some(WAIT)).unwrap();
        assert_eq!(read_preamble(&mut s), Some(EXTENDED_PREAMBLE));
        s.write_all(&preamble(EXTENDED_PREAMBLE)).unwrap();
        let hello = match wire::read_frame(&mut s, HANDSHAKE_MAX_FRAME_LEN).unwrap() {
            Message::HelloExt(h) => h,
            other => panic!("{other:?}"),
        };
        let welcome = WelcomeExt {
            welcome: Welcome {
                node_id: 2,
                incarnation: 99,
                software: "raw".into(),
                members: hello.hello.members.clone(),
                role: Role {
                    data: true,
                    disk: 0,
                },
            },
            protocol: own,
        };
        wire::write_frame(&mut s, &Message::WelcomeExt(welcome)).unwrap();
        let start = own.active.max(hello.protocol.active);
        let w = Arc::new(Mutex::new((s.try_clone().unwrap(), start)));
        let read = Arc::new(Mutex::new(Vec::new()));
        let r = Arc::clone(&read);
        std::thread::spawn(move || {
            let mut cur = start;
            while let Ok(m) = wire::read_frame_at(&mut s, wire::MAX_FRAME_LEN, cur) {
                if let Message::Switch { version } = m {
                    cur = version;
                }
                r.lock().unwrap().push((cur, m));
            }
        });
        // Heartbeats, so node 1 keeps the connection.
        let beat = Arc::clone(&w);
        std::thread::spawn(move || {
            for seq in 0.. {
                {
                    let mut g = beat.lock().unwrap();
                    let v = g.1;
                    let m = Message::HeartbeatExt(HeartbeatExt {
                        seq,
                        up: vec![1, 2],
                        target: target.load(Ordering::SeqCst),
                    });
                    if wire::write_frame_at(&mut g.0, &m, v).is_err() {
                        return;
                    }
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        RawLane {
            lane: hello.hello.lane,
            hello,
            w,
            read,
        }
    }

    fn send(&self, m: &Message) {
        let mut g = self.w.lock().unwrap();
        let v = g.1;
        wire::write_frame_at(&mut g.0, m, v).unwrap();
    }

    fn switch(&self, v: u16) {
        let mut g = self.w.lock().unwrap();
        let cur = g.1;
        wire::write_frame_at(&mut g.0, &Message::Switch { version: v }, cur).unwrap();
        g.1 = v;
    }

    fn drop_now(&self) {
        let _ = self.w.lock().unwrap().0.shutdown(std::net::Shutdown::Both);
    }

    fn saw(&self, f: impl Fn(&(u16, Message)) -> bool) -> bool {
        self.read.lock().unwrap().iter().any(f)
    }
}

/// A data node (node 1) with a raw peer on main and bulk; node 1's target
/// can only move by adopting (node 3 never starts).
fn raw_pair() -> (Network, TcpListener, Arc<AtomicU16>, RawLane, RawLane) {
    raw_pair_at(7)
}

/// Like [`raw_pair`], with the raw peer advertising `active` as its target.
fn raw_pair_at(active: u16) -> (Network, TcpListener, Arc<AtomicU16>, RawLane, RawLane) {
    let m = members(3);
    let listener = common::take_listener(m[1].1);
    let mut c1 = config(1, &m, m[0].1);
    c1.mode = Mode::Mount;
    c1.heartbeat_interval = "200ms".parse().unwrap();
    let n1 = start(&c1, range(7, 10, 7), 7, None);
    let target = Arc::new(AtomicU16::new(active));
    let main = RawLane::accept(&listener, range(7, 10, active), Arc::clone(&target));
    let bulk = RawLane::accept(&listener, range(7, 10, active), Arc::clone(&target));
    assert_eq!((main.lane, bulk.lane), (Lane::Main, Lane::Bulk));
    assert!(n1.wait_until(WAIT, |_| peer_of(&n1, 2).bulk_lane));
    (n1, listener, target, main, bulk)
}

/// Both sides switch at once: the peer writes its markers on both lanes
/// before it has read anything from node 1 at the new version, while
/// node 1 (adopting 10 from the peer's heartbeat) writes its own; traffic
/// is in flight both ways on both lanes. The session ends at 10 with every
/// frame decoded at the version its sender wrote it at.
#[test]
fn both_sides_switching_at_once_needs_no_tie_break() {
    let (n1, _l, target, main, bulk) = raw_pair();
    let got1 = collect(&n1);
    assert!(n1.send_at(
        2,
        Message::JournalAck {
            origin: 1,
            seq: 800
        },
        10
    ));
    for i in 0..50 {
        assert!(n1.send(2, block(i)));
        assert!(n1.send(2, Message::JournalAck { origin: 10, seq: i }));
    }
    main.send(&Message::JournalAck { origin: 2, seq: 1 });
    bulk.send(&block(1));
    // Announce 10 and switch both lanes without waiting for node 1.
    target.store(10, Ordering::SeqCst);
    main.send(&Message::HeartbeatExt(HeartbeatExt {
        seq: 1000,
        up: vec![1, 2],
        target: 10,
    }));
    main.switch(10);
    bulk.switch(10);
    main.send(&Message::JournalAck { origin: 2, seq: 2 });
    bulk.send(&block(2));
    for i in 50..100 {
        assert!(n1.send(2, block(i)));
        assert!(n1.send(2, Message::JournalAck { origin: 10, seq: i }));
    }
    assert!(n1.wait_until(WAIT, |_| peer_of(&n1, 2).session_protocol == Some(10)));
    wait_for("node 1 got the peer's frames", || {
        got1.lock().unwrap().len() == 4
    });
    // Node 1's markers: exactly one per lane, then everything at 10.
    for l in [&main, &bulk] {
        wait_for("node 1's marker", || {
            l.saw(|(_, m)| matches!(m, Message::Switch { version: 10 }))
        });
        let r = l.read.lock().unwrap();
        let switches = r
            .iter()
            .filter(|(_, m)| matches!(m, Message::Switch { .. }))
            .count();
        assert_eq!(switches, 1);
    }
    wait_for("the held message, after the switch", || {
        main.saw(|(v, m)| *v == 10 && matches!(m, Message::JournalAck { seq: 800, .. }))
    });
    wait_for("all blocks", || {
        bulk.read
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, m)| matches!(m, Message::BlockData { .. }))
            .count()
            == 100
    });
    let blocks: Vec<u64> = bulk
        .read
        .lock()
        .unwrap()
        .iter()
        .filter_map(|(_, m)| match m {
            Message::BlockData { block, .. } => Some(*block),
            _ => None,
        })
        .collect();
    assert_eq!(blocks, (0..100).collect::<Vec<_>>());
    let p = peer_of(&n1, 2);
    assert_eq!((p.connects, p.state), (1, PeerState::Up));
    assert_eq!(n1.protocol_target(), 10);
    n1.shutdown();
}

/// A message that exists only at 10 waits until the session has switched
/// on every lane, not just the one it travels on.
#[test]
fn a_message_only_at_8_waits_for_every_lane() {
    let (n1, _l, target, main, bulk) = raw_pair();
    assert!(n1.send_at(
        2,
        Message::JournalAck {
            origin: 1,
            seq: 800
        },
        10
    ));
    assert!(n1.send(
        2,
        Message::JournalAck {
            origin: 1,
            seq: 801
        }
    ));
    let held = |l: &RawLane| l.saw(|(_, m)| matches!(m, Message::JournalAck { origin: 1, .. }));
    target.store(10, Ordering::SeqCst);
    main.send(&Message::HeartbeatExt(HeartbeatExt {
        seq: 1000,
        up: vec![1, 2],
        target: 10,
    }));
    main.switch(10);
    for l in [&main, &bulk] {
        wait_for("node 1's marker", || {
            l.saw(|(_, m)| matches!(m, Message::Switch { version: 10 }))
        });
    }
    std::thread::sleep(Duration::from_millis(300));
    assert!(!held(&main), "released before the bulk lane switched");
    assert_eq!(peer_of(&n1, 2).session_protocol, Some(7));
    bulk.switch(10);
    let order = || -> Vec<(u16, u64)> {
        main.read
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(v, m)| match m {
                Message::JournalAck { origin: 1, seq } => Some((*v, *seq)),
                _ => None,
            })
            .collect()
    };
    wait_for("the held messages", || order().len() == 2);
    let order = order();
    assert_eq!(
        order,
        [(10, 800), (10, 801)],
        "in order, the later one waited too"
    );
    n1.shutdown();
}

/// A new connection starts at the newer of the two sides' targets: node 1
/// (target 7) writes at the peer's 10 from its first frame, with no marker.
#[test]
fn a_new_connection_starts_at_the_newer_target() {
    let (n1, _l, _target, main, bulk) = raw_pair_at(10);
    for l in [&main, &bulk] {
        wait_for("a frame", || !l.read.lock().unwrap().is_empty());
        assert!(l.read.lock().unwrap().iter().all(|(v, _)| *v == 10));
        assert!(!l.saw(|(_, m)| matches!(m, Message::Switch { .. })));
    }
    assert!(n1.wait_until(WAIT, |_| peer_of(&n1, 2).session_protocol == Some(10)));
    assert!(
        n1.wait_until(WAIT, |_| n1.protocol_target() == 10),
        "adopted from heartbeats"
    );
    n1.shutdown();
}

/// A lane dropping mid-switch drops the whole session; node 1 reconnects
/// and the new connection starts at the target.
#[test]
fn a_lane_dropping_mid_switch_drops_the_session_which_reconnects_at_the_target() {
    let (n1, listener, target, main, bulk) = raw_pair();
    target.store(10, Ordering::SeqCst);
    main.send(&Message::HeartbeatExt(HeartbeatExt {
        seq: 1000,
        up: vec![1, 2],
        target: 10,
    }));
    main.switch(10);
    // Mid-switch: node 1 has adopted 10 and switched its side of both lanes;
    // the peer's bulk lane goes before its own marker.
    assert!(n1.wait_until(WAIT, |_| n1.protocol_target() == 10));
    wait_for("node 1's bulk marker", || {
        bulk.saw(|(_, m)| matches!(m, Message::Switch { version: 10 }))
    });
    assert_eq!(
        peer_of(&n1, 2).session_protocol,
        Some(7),
        "not switched yet"
    );
    bulk.drop_now();
    assert!(n1.wait_until(WAIT, |_| peer_of(&n1, 2).state != PeerState::Up));
    let err = peer_of(&n1, 2).last_error.unwrap_or_default();
    assert!(err.contains("bulk lane"), "{err}");
    main.drop_now();
    let main2 = RawLane::accept(&listener, range(7, 10, 10), Arc::clone(&target));
    assert_eq!(main2.lane, Lane::Main);
    assert_eq!(main2.hello.protocol.active, 10, "node 1 kept the target");
    // Node 1's first frames on the new connection are already at 10.
    wait_for("a frame on the new connection", || {
        !main2.read.lock().unwrap().is_empty()
    });
    assert!(main2.read.lock().unwrap().iter().all(|(v, _)| *v == 10));
    assert!(!main2.saw(|(_, m)| matches!(m, Message::Switch { .. })));
    let bulk2 = RawLane::accept(&listener, range(7, 10, 10), Arc::clone(&target));
    assert_eq!(bulk2.lane, Lane::Bulk);
    assert!(n1.wait_until(WAIT, |_| {
        let p = peer_of(&n1, 2);
        p.state == PeerState::Up && p.connects == 2 && p.bulk_lane && p.session_protocol == Some(10)
    }));
    n1.shutdown();
}

/// F-E: a node whose store says the cluster switched past what its build
/// speaks refuses to start, naming the target (a voter here; mounts share
/// the same check).
#[test]
fn a_node_refuses_to_start_past_the_protocol_it_speaks() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let target = protocol::MAX_SUPPORTED + 1;
    {
        let store = Store::open(&state).unwrap();
        store
            .commit(&[(
                Table::Meta,
                protocol::TARGET_KEY.to_vec(),
                Some(syncfs::repl::store::encode(&target)),
            )])
            .unwrap();
    }
    let m = members(2);
    let mut child = std::process::Command::new(common::BIN)
        .args([
            "--mode",
            "daemon",
            "--cluster-name",
            "proto",
            "--node-id",
            "1",
        ])
        .args(["--listen", &format!("127.0.0.1:{}", m[0].1)])
        .args(["--peer", &format!("1@127.0.0.1:{}", m[0].1)])
        .args(["--peer", &format!("2@127.0.0.1:{}", m[1].1)])
        .arg("--state-dir")
        .arg(&state)
        .arg("--foreground")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    let status = loop {
        if let Some(st) = child.try_wait().unwrap() {
            break st;
        }
        if std::time::Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the node started although its store's target is {target}");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let mut err = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut err)
        .unwrap();
    assert!(!status.success());
    assert!(
        err.contains("refusing to start") && err.contains(&format!("protocol target is {target}")),
        "{err}"
    );
}

/// Like `start`, with this node pinned at `pin` by an offline downgrade
/// (#39).
fn start_pinned(cfg: &Config, own: Range, target: u16, pin: u16) -> Network {
    fake_10();
    let ids: Vec<NodeId> = cfg.peers.iter().map(|p| p.id).collect();
    let mut a = Agreement::new(cfg.node_id, &ids, own, target);
    a.restore_pin(pin);
    let agreement = Arc::new(Mutex::new(a));
    common::start_network_with(
        cfg,
        0,
        Some(ProtocolStore {
            agreement,
            flusher: None,
        }),
    )
    .unwrap()
}

/// #39: a node pinned at 7 by a downgrade advertises nothing newer, so a
/// cluster whose builds all speak 10 stays at 7.
#[test]
fn a_pinned_node_holds_the_cluster_at_its_pin() {
    let m = members(3);
    let n1 = start(&config(1, &m, m[0].1), range(7, 10, 7), 7, None);
    let n2 = start(&config(2, &m, m[1].1), range(7, 10, 7), 7, None);
    let n3 = start_pinned(&config(3, &m, m[2].1), range(7, 10, 7), 7, 7);
    for n in [&n1, &n2, &n3] {
        assert!(n.wait_until(WAIT, |s| s.reachable == 3));
    }
    std::thread::sleep(Duration::from_millis(500));
    for n in [&n1, &n2, &n3] {
        assert_eq!(n.protocol_target(), 7);
    }
    assert_eq!(peer_of(&n1, 3).protocol, Some(range(7, 7, 7)));
    for n in [n1, n2, n3] {
        n.shutdown();
    }
}

/// #39 (every node must be downgraded): a node still at target 10 is
/// turned away by a node pinned at 7, which stays at 7.
#[test]
fn a_node_that_was_not_downgraded_is_turned_away_by_a_pinned_node() {
    let m = members(2);
    let n2 = start_pinned(&config(2, &m, m[1].1), range(7, 10, 7), 7, 7);
    let n1 = start(&config(1, &m, m[0].1), range(7, 10, 10), 10, None);
    assert!(n1.wait_until(WAIT, |s| s.state_of(2) == Some(PeerState::Rejected)));
    let err = peer_of(&n1, 2).last_error.unwrap();
    assert!(err.contains("ProtocolBelowTarget"), "{err}");
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(n2.protocol_target(), 7);
    assert_ne!(n2.snapshot().state_of(1), Some(PeerState::Up));
    n1.shutdown();
    n2.shutdown();
}

/// A voter daemon config for node 1 of `m`, with `state` and extra `-o`
/// options, for start-up tests run through `ProtocolStore::open` (#39).
fn daemon_config(m: &[(NodeId, u16)], state: &std::path::Path, options: &str) -> Config {
    let mut p = PartialConfig {
        cluster_name: Some("proto".into()),
        node_id: Some(1),
        mode: Some(Mode::Daemon),
        listen: Some(format!("127.0.0.1:{}", m[0].1).parse().unwrap()),
        peers: Some(
            m.iter()
                .map(|&(id, port)| Peer {
                    id,
                    address: format!("127.0.0.1:{port}"),
                })
                .collect(),
        ),
        state_dir: Some(state.to_path_buf()),
        ..Default::default()
    };
    if !options.is_empty() {
        let o = syncfs::config::parse_mount_options([options], std::path::Path::new("/"), false)
            .unwrap();
        p = p.overlay(o.layer);
    }
    let env = Environment {
        is_root: false,
        home: Some("/tmp".into()),
        xdg_state_home: None,
        cwd: "/".into(),
    };
    resolve(p, &env).unwrap().config
}

/// One start of the node: what `ProtocolStore::open` makes of the store.
struct Started {
    target: u16,
    pin: Option<u16>,
    own_max: u16,
}

fn start_node(cfg: &Config) -> anyhow::Result<Started> {
    let f = flusher(&cfg.state_dir);
    let ps = ProtocolStore::open(&f, cfg)?;
    let a = ps.agreement.lock().unwrap();
    Ok(Started {
        target: a.target(),
        pin: a.pin(),
        own_max: a.own().max,
    })
}

fn stored(state: &std::path::Path, key: &[u8]) -> Option<u16> {
    Store::open(state)
        .unwrap()
        .get(Table::Meta, key)
        .unwrap()
        .map(|b| decode::<u16>(&b).unwrap())
}

/// Puts `target` and what nodes 2 and 3 advertised into a fresh store.
fn store_at(state: &std::path::Path, target: u16, heard: &[(NodeId, Range)]) {
    let mut ops = vec![(
        Table::Meta,
        protocol::TARGET_KEY.to_vec(),
        Some(syncfs::repl::store::encode(&target)),
    )];
    for (id, r) in heard {
        ops.push((
            Table::Meta,
            format!("protocol.heard.{id}").into_bytes(),
            Some(syncfs::repl::store::encode(r)),
        ));
    }
    Store::open(state).unwrap().commit(&ops).unwrap();
}

const PIN_KEY: &[u8] = b"protocol.pin";

/// #39: `protocol_downgrade_to` lowers the target and pins it at start;
/// it is applied again at every start, so after `protocol_unpin` a
/// restart with the downgrade setting still set pins again.
#[test]
fn the_downgrade_setting_lowers_and_pins_at_every_start() {
    fake_10();
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    store_at(&state, 10, &[(2, range(7, 10, 10)), (3, range(7, 10, 10))]);
    let m = members(3);

    let s = start_node(&daemon_config(&m, &state, "protocol_downgrade_to=7")).unwrap();
    assert_eq!((s.target, s.pin, s.own_max), (7, Some(7), 7));
    assert_eq!(stored(&state, protocol::TARGET_KEY), Some(7));
    assert_eq!(stored(&state, PIN_KEY), Some(7));

    // Restart with the setting removed: the pin stays.
    let s = start_node(&daemon_config(&m, &state, "")).unwrap();
    assert_eq!((s.target, s.pin), (7, Some(7)));

    // protocol_unpin clears it, and the key is deleted.
    let s = start_node(&daemon_config(&m, &state, "protocol_unpin")).unwrap();
    assert_eq!(
        (s.target, s.pin, s.own_max),
        (7, None, protocol::MAX_SUPPORTED)
    );
    assert_eq!(stored(&state, PIN_KEY), None);

    // The downgrade setting still set: pinned again.
    let s = start_node(&daemon_config(&m, &state, "protocol_downgrade_to=7")).unwrap();
    assert_eq!((s.target, s.pin), (7, Some(7)));
    assert_eq!(stored(&state, PIN_KEY), Some(7));
}

/// #39 (D2): a downgrade is refused at start, with the reason, if a
/// configured node never advertised or does not speak the version.
#[test]
fn the_downgrade_setting_is_refused_when_a_member_cannot_follow() {
    fake_10();
    let m = members(3);
    for (heard, why) in [
        (vec![(2, range(7, 10, 10))], "never advertised"),
        (
            vec![(2, range(7, 10, 10)), (3, range(10, 10, 10))],
            "do not speak",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir_all(&state).unwrap();
        store_at(&state, 10, &heard);
        let err = start_node(&daemon_config(&m, &state, "protocol_downgrade_to=7"))
            .err()
            .expect("refused")
            .to_string();
        assert!(
            err.contains("refusing to start: protocol_downgrade_to=7") && err.contains(why),
            "{err}"
        );
        assert_eq!(stored(&state, protocol::TARGET_KEY), Some(10), "unchanged");
        assert_eq!(stored(&state, PIN_KEY), None);
    }
}

/// #39: validated against `max_protocol` (a version above the cap is not
/// one this node speaks) and F-E.
#[test]
fn the_downgrade_setting_respects_max_protocol() {
    fake_10();
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    store_at(&state, 10, &[(2, range(7, 10, 10))]);
    let m = members(2);
    // Target 10 is already 10, so only the pin would be set; with
    // max_protocol 7 this node does not speak 10.
    let err = start_node(&daemon_config(
        &m,
        &state,
        "protocol_downgrade_to=10,max_protocol=7",
    ))
    .err()
    .expect("refused")
    .to_string();
    assert!(
        err.contains("protocol_downgrade_to=10") && err.contains("this node speaks only"),
        "{err}"
    );
    assert_eq!(stored(&state, PIN_KEY), None);
}

/// Both settings together are a configuration error naming both.
#[test]
fn downgrade_and_unpin_together_are_refused() {
    let p = PartialConfig {
        protocol_downgrade_to: Some(7),
        protocol_unpin: Some(true),
        ..Default::default()
    };
    let env = Environment {
        is_root: false,
        home: Some("/tmp".into()),
        xdg_state_home: None,
        cwd: "/".into(),
    };
    let err = resolve(p, &env).unwrap_err().to_string();
    assert!(
        err.contains("protocol_downgrade_to") && err.contains("protocol_unpin"),
        "{err}"
    );
}

/// Issue #40: helpers for a raw protocol 7 peer that speaks only the old
/// shapes, built without this build's protocol 7 encoder. It reads and
/// writes frames as raw bytes.
mod old7 {
    use super::*;

    pub const JOURNAL_ENTRY: u8 = 13;

    /// Reads one frame as (payload) bytes.
    pub fn read_raw(s: &mut TcpStream) -> std::io::Result<Vec<u8>> {
        let mut len = [0; 4];
        s.read_exact(&mut len)?;
        let mut p = vec![0; u32::from_be_bytes(len) as usize];
        s.read_exact(&mut p)?;
        Ok(p)
    }

    pub fn write_raw(s: &mut TcpStream, payload: &[u8]) -> std::io::Result<()> {
        s.write_all(&(payload.len() as u32).to_be_bytes())?;
        s.write_all(payload)
    }

    /// The old (protocol 7) bytes of a `JournalEntry` carrying `entry`
    /// in its protocol 8 shape with the added fields `None`: those
    /// `None`s are trailing 0 bytes, `added` of them.
    pub fn old_shape(msg: &Message, added: usize) -> Vec<u8> {
        let f = wire::encode(msg);
        let p = &f[4..];
        assert_eq!(p[0], JOURNAL_ENTRY);
        assert!(p[p.len() - added..].iter().all(|b| *b == 0));
        p[..p.len() - added].to_vec()
    }
}

/// Issue #40: on a connection running protocol 7, `Attr` and `Xattr`
/// journal entries go in and come out in their protocol 7 shape. The raw
/// peer builds and checks the old bytes itself: the protocol 8 encoding
/// with its trailing `None` bytes cut off.
#[test]
fn a_protocol_7_peer_gets_and_sends_the_old_attr_and_xattr_shapes() {
    use old7::*;
    use syncfs::net::wire::{Attrs, Entry, FileId, Version};
    let m = members(3);
    let listener = common::take_listener(m[1].1);
    let mut c1 = config(1, &m, m[0].1);
    c1.mode = Mode::Mount;
    c1.heartbeat_interval = "200ms".parse().unwrap();
    // Node 1 speaks 7..=8 but starts at target 7; the raw peer speaks 7 only.
    let n1 = start(&c1, range(7, 8, 7), 7, None);
    let got = Arc::new(Mutex::new(Vec::new()));
    let g = Arc::clone(&got);
    n1.add_handler(
        |m| matches!(m, Message::JournalEntry { .. }),
        Arc::new(move |_, m| g.lock().unwrap().push(m)),
    );
    // Handshake both lanes as a peer that speaks only 7.
    let accept7 = |l: &TcpListener| -> (TcpStream, Lane) {
        let (mut s, _) = l.accept().unwrap();
        s.set_read_timeout(Some(WAIT)).unwrap();
        assert_eq!(read_preamble(&mut s), Some(EXTENDED_PREAMBLE));
        s.write_all(&preamble(EXTENDED_PREAMBLE)).unwrap();
        let hello = match wire::read_frame(&mut s, HANDSHAKE_MAX_FRAME_LEN).unwrap() {
            Message::HelloExt(h) => h,
            other => panic!("{other:?}"),
        };
        let welcome = WelcomeExt {
            welcome: Welcome {
                node_id: 2,
                incarnation: 99,
                software: "raw-7".into(),
                members: hello.hello.members.clone(),
                role: Role {
                    data: true,
                    disk: 0,
                },
            },
            protocol: range(7, 7, 7),
        };
        wire::write_frame(&mut s, &Message::WelcomeExt(welcome)).unwrap();
        (s, hello.hello.lane)
    };
    let (main, lm) = accept7(&listener);
    let (bulk, lb) = accept7(&listener);
    assert_eq!((lm, lb), (Lane::Main, Lane::Bulk));
    assert!(n1.wait_until(WAIT, |_| peer_of(&n1, 2).bulk_lane));
    assert_eq!(peer_of(&n1, 2).session_protocol, Some(7));

    // Heartbeats on main keep the session up.
    let mut hb = main.try_clone().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let st = Arc::clone(&stop);
    let hbt = std::thread::spawn(move || {
        for seq in 0.. {
            if st.load(Ordering::SeqCst) {
                return;
            }
            let m = Message::HeartbeatExt(HeartbeatExt {
                seq,
                up: vec![1, 2],
                target: 7,
            });
            if wire::write_frame(&mut hb, &m).is_err() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    });

    let v = Version {
        seq: 3,
        node: 1,
        disk: 9,
    };
    let attrs = Attrs {
        mode: 0o750,
        uid: 1,
        gid: 2,
        mtime: (3, 4),
        atime: (5, 6),
    };
    let attr = |xattrs| Message::JournalEntry {
        origin: 1,
        seq: 5,
        deps: vec![],
        entry: Entry::Attr {
            id: FileId([4; 16]),
            path: b"d".to_vec(),
            version: v,
            attrs,
            lineage: vec![v],
            xattrs,
        },
    };
    let xattr = |version, mode_owner| Message::JournalEntry {
        origin: 1,
        seq: 6,
        deps: vec![],
        entry: Entry::Xattr {
            id: FileId([6; 16]),
            path: b"d".to_vec(),
            name: b"user.k".to_vec(),
            value: Some(b"v".to_vec()),
            version,
            mode_owner,
        },
    };
    let set = Some(vec![(b"user.k".to_vec(), b"v".to_vec())]);
    let mo = syncfs::net::wire::ModeOwner {
        mode: 0o700,
        uid: 1,
        gid: 2,
    };
    let old_attr = old_shape(&attr(None), 1);
    let old_xattr = old_shape(&xattr(None, None), 2);

    // Node 1 sends entries that carry the protocol 8 fields: on 7 they
    // must arrive in the old shape.
    assert!(n1.send(2, attr(set.clone())));
    assert!(n1.send(2, xattr(Some(v), Some(mo))));
    let mut bulk_r = bulk.try_clone().unwrap();
    let mut seen = Vec::new();
    let t = Instant::now();
    while seen.len() < 2 && t.elapsed() < WAIT {
        let p = read_raw(&mut bulk_r).expect("a frame from node 1");
        if p.first() == Some(&JOURNAL_ENTRY) {
            seen.push(p);
        }
    }
    assert_eq!(seen.len(), 2, "both journal entries arrived");
    assert_eq!(seen[0], old_attr, "Attr on protocol 7 is the old shape");
    assert_eq!(seen[1], old_xattr, "Xattr on protocol 7 is the old shape");

    // The raw peer sends the old shapes; node 1 reads them, with no
    // protocol 8 fields, and the connection stays up.
    let mut bulk_w = bulk.try_clone().unwrap();
    write_raw(&mut bulk_w, &old_attr).unwrap();
    write_raw(&mut bulk_w, &old_xattr).unwrap();
    wait_for("node 1 got both old-shape entries", || {
        got.lock().unwrap().len() == 2
    });
    let got = got.lock().unwrap().clone();
    assert_eq!(got, vec![attr(None), xattr(None, None)]);
    assert_eq!(peer_of(&n1, 2).state, PeerState::Up);
    assert_eq!(peer_of(&n1, 2).session_protocol, Some(7));
    stop.store(true, Ordering::SeqCst);
    n1.shutdown();
    let _ = hbt.join();
}

/// #61: another listener tries to take each node's port before the node
/// starts, where the old helper had already released it. The ports stay
/// held by the listeners `members` picked, so the attempt fails and the
/// nodes start.
#[test]
fn nodes_start_even_if_another_listener_tries_the_port_first() {
    let m = members(2);
    for &(_, port) in &m {
        let taken = TcpListener::bind(("127.0.0.1", port));
        assert!(
            taken.is_err(),
            "port {port} was free before the node started (#61)"
        );
    }
    let a = common::start_network(&config(1, &m, m[0].1));
    let b = common::start_network(&config(2, &m, m[1].1));
    assert!(a.is_ok(), "node 1: {:?}", a.err());
    assert!(b.is_ok(), "node 2: {:?}", b.err());
}
