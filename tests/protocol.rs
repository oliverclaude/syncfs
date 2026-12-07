//! Protocol handshake generations and the automatic upgrade (issue #33),
//! in process over localhost TCP.

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use syncfs::config::{resolve, Config, Environment, Mode, NodeId, PartialConfig, Peer};
use syncfs::net::protocol::{self, Agreement, Range};
use syncfs::net::wire::{
    self, Hello, Message, Role, Welcome, EXTENDED_PREAMBLE, HANDSHAKE_MAX_FRAME_LEN, MAGIC,
    PLAIN_PREAMBLE, PREAMBLE_LEN,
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

fn members(n: usize) -> Vec<(NodeId, u16)> {
    let ports = common::listen_ports(n);
    (1..=n as NodeId).zip(ports).collect()
}

fn range(min: u16, max: u16, active: u16) -> Range {
    Range { min, max, active }
}

/// A network whose agreement starts from `own` and `target` (lets tests
/// pretend a build speaks a newer protocol than this one).
fn start(cfg: &Config, own: Range, target: u16, flusher: Option<Arc<Flusher>>) -> Network {
    let ids: Vec<NodeId> = cfg.peers.iter().map(|p| p.id).collect();
    let agreement = Arc::new(Mutex::new(Agreement::new(cfg.node_id, &ids, own, target)));
    Network::start_with(cfg, 0, Some(ProtocolStore { agreement, flusher })).unwrap()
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
    let a = Network::start(&config(1, &m, m[0].1)).unwrap();
    let b = Network::start(&config(2, &m, m[1].1)).unwrap();
    assert!(a.wait_until(WAIT, |s| s.state_of(2) == Some(PeerState::Up)));
    assert!(b.wait_until(WAIT, |s| s.state_of(1) == Some(PeerState::Up)));
    assert_eq!(handshake_of(&a, 2), Some("extended"));
    assert_eq!(handshake_of(&b, 1), Some("extended"));
    let peer = a.snapshot().peers.into_iter().find(|p| p.id == 2).unwrap();
    assert_eq!(
        peer.protocol,
        Some(range(protocol::MIN_SUPPORTED, protocol::MAX_SUPPORTED, 7))
    );
    assert_eq!(a.protocol_target(), protocol::BASELINE);
    a.shutdown();
    b.shutdown();
}

/// An old plain-7 dialer (writes preamble 7 first) is answered with the
/// plain handshake and gets plain heartbeats.
#[test]
fn a_plain_7_dialer_is_accepted_with_the_plain_handshake() {
    let m = members(2);
    let node2 = Network::start(&config(2, &m, m[1].1)).unwrap();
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
    let listener = TcpListener::bind(("127.0.0.1", m[1].1)).unwrap();
    let attempts = Arc::new(Mutex::new(Vec::new()));
    plain_7_acceptor(listener, Arc::clone(&attempts));
    let node1 = Network::start(&config(1, &m, m[0].1)).unwrap();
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
    let node2 = start(&config(2, &m, m[1].1), range(7, 8, 8), 8, None);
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
    let listener = TcpListener::bind(("127.0.0.1", m[1].1)).unwrap();
    let attempts = Arc::new(Mutex::new(Vec::new()));
    plain_7_acceptor(listener, Arc::clone(&attempts));
    let node1 = start(&config(1, &m, m[0].1), range(7, 8, 8), 8, None);
    assert!(node1.wait_until(WAIT, |s| s.state_of(2) == Some(PeerState::Rejected)));
    let err = node1.snapshot().peers[1].last_error.clone().unwrap();
    assert!(
        err.contains("protocol 7 only") && err.contains("target is 8"),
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

/// Every configured node advertises 8: the first to see it persists 8 and
/// announces it; every node ends with target 8.
#[test]
fn the_cluster_moves_on_once_every_node_supports_a_newer_version() {
    let m = members(3);
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut flushers = Vec::new();
    let nets: Vec<Network> = (0..3)
        .map(|i| {
            let ids: Vec<NodeId> = m.iter().map(|p| p.0).collect();
            let f = flusher(dirs[i].path());
            let a = protocol::persisted(&f, m[i].0, &ids, None).unwrap();
            // Pretend this build speaks 7..=8.
            *a.lock().unwrap() = Agreement::new(m[i].0, &ids, range(7, 8, 7), 7);
            flushers.push(Arc::clone(&f));
            Network::start_with(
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
            n.wait_until(WAIT, |_| n.protocol_announced() == 8),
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
        assert_eq!(v, Some(8), "node {}", m[i].0);
    }
    for n in &nets {
        n.shutdown();
    }
}

/// A node capped at 7 (or a plain-7 node) holds the whole cluster at 7.
#[test]
fn one_node_that_speaks_only_7_holds_the_cluster() {
    let m = members(3);
    let owns = [range(7, 8, 7), range(7, 8, 7), range(7, 7, 7)];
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
    // Nodes 1 and 2 already agreed on 8 with node 3; node 3 lost it.
    let n1 = start(&config(1, three, m[0].1), range(7, 8, 8), 8, None);
    let n2 = start(&config(2, three, m[1].1), range(7, 8, 8), 8, None);
    // Node 3 believes the cluster is {1, 2, 3, 4} and never hears node 4.
    let n3 = start(&config(3, &m, m[2].1), range(7, 8, 7), 7, None);
    assert!(n3.wait_until(WAIT, |_| n3.protocol_target() == 8));
    for n in [n1, n2, n3] {
        n.shutdown();
    }
}

/// A node that cannot speak the announced target does not take it.
#[test]
fn a_target_this_node_cannot_speak_is_not_adopted() {
    let m = members(3);
    let three = &m[..3];
    let n1 = start(&config(1, three, m[0].1), range(7, 8, 8), 8, None);
    let n2 = start(&config(2, &m[..2], m[1].1), range(7, 7, 7), 7, None);
    assert!(n2.wait_until(WAIT, |s| s.state_of(1) == Some(PeerState::Up)));
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(n2.protocol_target(), 7);
    n1.shutdown();
    n2.shutdown();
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
