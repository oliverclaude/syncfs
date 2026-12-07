//! Connection setup: preamble exchange, `Hello` / `Welcome` / `Reject`.
//!
//! Two handshake generations (issue #33). The plain one (preamble 7,
//! `Hello`/`Welcome`) is what protocol 7 builds speak. The extended one
//! (preamble [`EXTENDED_PREAMBLE`], `HelloExt`/`WelcomeExt`) also carries
//! each side's protocol range. A dialer offers the extended handshake and
//! falls back to the plain one when the peer answers with preamble 7; an
//! acceptor reads the dialer's preamble before writing its own and answers
//! in kind.
//!
//! Exactly one connection exists per pair of nodes, opened by the node with
//! the lower id. The dialer sends `Hello`; the acceptor checks it with
//! [`Identity::check_hello`] and answers `Welcome` or `Reject` (then
//! closes). The dialer checks that the node that answered is the one it
//! meant to reach.

use std::io::{Read, Write};
use std::net::TcpStream;

use thiserror::Error;

use super::protocol::Range;
use super::wire::{
    self, Hello, HelloExt, Message, Reject, RejectReason, Role, Welcome, WelcomeExt, WireError,
    EXTENDED_PREAMBLE, HANDSHAKE_MAX_FRAME_LEN, PLAIN_PREAMBLE, PREAMBLE_LEN,
};
use crate::config::{Config, NodeId};

/// Who this node is, as presented to peers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub node_id: NodeId,
    pub cluster_name: String,
    /// Sorted ids of all members, this node included.
    pub members: Vec<NodeId>,
    pub incarnation: u64,
    pub role: Role,
}

impl Identity {
    pub fn from_config(cfg: &Config, incarnation: u64) -> Self {
        let mut members: Vec<NodeId> = cfg.peers.iter().map(|p| p.id).collect();
        if members.is_empty() {
            members.push(cfg.node_id);
        }
        members.sort_unstable();
        members.dedup();
        Self {
            node_id: cfg.node_id,
            cluster_name: cfg.cluster_name.clone(),
            members,
            incarnation,
            role: Role {
                data: cfg.mode == crate::config::Mode::Mount,
                disk: 0,
            },
        }
    }

    pub fn hello(&self) -> Hello {
        Hello {
            node_id: self.node_id,
            cluster_name: self.cluster_name.clone(),
            members: self.members.clone(),
            incarnation: self.incarnation,
            software: env!("CARGO_PKG_VERSION").into(),
            role: self.role,
            lane: wire::Lane::Main,
        }
    }

    pub fn welcome(&self) -> Welcome {
        Welcome {
            node_id: self.node_id,
            incarnation: self.incarnation,
            software: env!("CARGO_PKG_VERSION").into(),
            members: self.members.clone(),
            role: self.role,
        }
    }

    /// A warning if `theirs` (a peer's member ids) differs from ours. A
    /// different set is accepted (cluster_name is the identity), but the
    /// two nodes then disagree about the quorum size.
    pub fn membership_warning(&self, peer: NodeId, theirs: &[NodeId]) -> Option<String> {
        let mut theirs = theirs.to_vec();
        theirs.sort_unstable();
        theirs.dedup();
        (theirs != self.members).then(|| {
            format!(
                "node {peer} has peers {theirs:?}, node {} has {:?}: accepted, but the nodes \
                 disagree about cluster size and quorum; fix the peer lists",
                self.node_id, self.members
            )
        })
    }

    /// Whether this node dials `peer` (lower id dials higher).
    pub fn dials(&self, peer: NodeId) -> bool {
        self.node_id < peer
    }

    /// Decides whether to accept a connection that sent `h`.
    pub fn check_hello(&self, h: &Hello) -> Result<(), Reject> {
        let reject = |reason, detail: String| Err(Reject { reason, detail });
        if h.cluster_name != self.cluster_name {
            return reject(
                RejectReason::ClusterName,
                format!(
                    "node {} is in cluster {:?}, node {} in {:?}",
                    h.node_id, h.cluster_name, self.node_id, self.cluster_name
                ),
            );
        }
        if h.node_id == self.node_id {
            return reject(
                RejectReason::SameNodeId,
                format!("both nodes have node_id {}", h.node_id),
            );
        }
        if !self.members.contains(&h.node_id) {
            return reject(
                RejectReason::UnknownNode,
                format!(
                    "node {} is not in node {}'s peers {:?}",
                    h.node_id, self.node_id, self.members
                ),
            );
        }
        if !Identity::dials_to(h.node_id, self.node_id) {
            return reject(
                RejectReason::WrongDirection,
                format!(
                    "node {} dialed node {}; only the lower id dials",
                    h.node_id, self.node_id
                ),
            );
        }
        Ok(())
    }

    fn dials_to(from: NodeId, to: NodeId) -> bool {
        from < to
    }
}

/// How a connection's handshake went: the plain handshake of protocol 7
/// builds, or the extended one with the peer's protocol range (#33).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerProtocol {
    Plain,
    Extended(Range),
}

impl PeerProtocol {
    /// What the peer speaks: a plain-7 peer speaks 7 only.
    pub fn range(&self) -> Range {
        match self {
            PeerProtocol::Plain => Range {
                min: PLAIN_PREAMBLE,
                max: PLAIN_PREAMBLE,
                active: PLAIN_PREAMBLE,
            },
            PeerProtocol::Extended(r) => *r,
        }
    }

    pub fn is_extended(&self) -> bool {
        matches!(self, PeerProtocol::Extended(_))
    }

    /// The version a new connection starts at, given the range `own` this
    /// node advertised in its handshake: the newer of the two sides'
    /// targets (`active`), which the handshake checks both speak. A plain
    /// connection stays at 7.
    pub fn start(&self, own: Range) -> u16 {
        match self {
            PeerProtocol::Plain => PLAIN_PREAMBLE,
            PeerProtocol::Extended(r) => r.active.max(own.active),
        }
    }
}

#[derive(Debug, Error)]
pub enum HandshakeError {
    #[error("{0}")]
    Wire(#[from] WireError),
    #[error("peer speaks protocol version {theirs}, this node {ours}")]
    Version { ours: u16, theirs: u16 },
    /// We offered the extended handshake and the peer answered with the
    /// plain-7 preamble (it closes): redial with the plain handshake.
    #[error("peer speaks only the plain protocol 7 handshake")]
    PlainPeer,
    /// The peer speaks protocol 7 only, and the cluster has moved past it.
    #[error("it speaks protocol 7 only; the cluster's protocol target is {target}")]
    BelowTarget { target: u16 },
    /// The peer's newest protocol is older than this node's target (F-D2,
    /// dialing side: the acceptor's range came in `WelcomeExt`).
    #[error("it speaks protocol up to {max}; the cluster's protocol target is {target}")]
    PeerBelowTarget { max: u16, target: u16 },
    /// The peer's target is newer than this build (or its cap) speaks. A
    /// conforming acceptor rejects such a dialer first, so this only guards
    /// against one that does not.
    #[error("its protocol target is {target}; this node speaks protocol up to {max}")]
    TargetTooNew { target: u16, max: u16 },
    #[error("rejected by peer ({:?}): {}", .0.reason, .0.detail)]
    Rejected(Reject),
    #[error("refused ({:?}): {}", .0.reason, .0.detail)]
    Refused(Reject),
    #[error("expected node {expected} at this address, node {got} answered")]
    WrongNode { expected: NodeId, got: NodeId },
    #[error("unexpected {0} during handshake")]
    Unexpected(&'static str),
}

impl From<std::io::Error> for HandshakeError {
    fn from(e: std::io::Error) -> Self {
        HandshakeError::Wire(e.into())
    }
}

fn read_preamble(s: &mut TcpStream) -> Result<u16, HandshakeError> {
    let mut p = [0; PREAMBLE_LEN];
    s.read_exact(&mut p)?;
    Ok(wire::parse_preamble(&p)?)
}

/// Dialer side. Returns the peer's `Welcome`.
pub fn dial(s: &mut TcpStream, me: &Identity, expect: NodeId) -> Result<Welcome, HandshakeError> {
    dial_lane(s, me, expect, wire::Lane::Main, None).map(|(w, _)| w)
}

/// Dialer side of a connection on `lane`. With `offer`, opens with the
/// extended handshake advertising that range; a plain-7 peer then answers
/// with its plain preamble and closes ([`HandshakeError::PlainPeer`]), and
/// the caller may redial without an offer. The dialer always writes its
/// preamble first.
pub fn dial_lane(
    s: &mut TcpStream,
    me: &Identity,
    expect: NodeId,
    lane: wire::Lane,
    offer: Option<Range>,
) -> Result<(Welcome, PeerProtocol), HandshakeError> {
    let ours = if offer.is_some() {
        EXTENDED_PREAMBLE
    } else {
        PLAIN_PREAMBLE
    };
    s.write_all(&wire::preamble_of(ours))?;
    let theirs = read_preamble(s)?;
    if theirs != ours {
        return Err(if offer.is_some() && theirs == PLAIN_PREAMBLE {
            HandshakeError::PlainPeer
        } else {
            HandshakeError::Version { ours, theirs }
        });
    }
    let mut hello = me.hello();
    hello.lane = lane;
    let check = |w: Welcome, p: PeerProtocol| {
        if w.node_id == expect {
            Ok((w, p))
        } else {
            Err(HandshakeError::WrongNode {
                expected: expect,
                got: w.node_id,
            })
        }
    };
    match offer {
        None => {
            wire::write_frame(s, &Message::Hello(hello))?;
            match wire::read_frame(s, HANDSHAKE_MAX_FRAME_LEN)? {
                Message::Welcome(w) => check(w, PeerProtocol::Plain),
                Message::Reject(r) => Err(HandshakeError::Rejected(r)),
                other => Err(HandshakeError::Unexpected(other.kind())),
            }
        }
        Some(protocol) => {
            wire::write_frame(s, &Message::HelloExt(HelloExt { hello, protocol }))?;
            match wire::read_frame(s, HANDSHAKE_MAX_FRAME_LEN)? {
                Message::WelcomeExt(w) => {
                    let (w, p) = check(w.welcome, PeerProtocol::Extended(w.protocol))?;
                    let r = p.range();
                    if r.max < protocol.active {
                        return Err(HandshakeError::PeerBelowTarget {
                            max: r.max,
                            target: protocol.active,
                        });
                    }
                    if !protocol.supports(r.active) {
                        return Err(HandshakeError::TargetTooNew {
                            target: r.active,
                            max: protocol.max,
                        });
                    }
                    Ok((w, p))
                }
                Message::Reject(r) => Err(HandshakeError::Rejected(r)),
                other => Err(HandshakeError::Unexpected(other.kind())),
            }
        }
    }
}

/// Acceptor side. Reads the dialer's preamble before writing its own, so
/// it can answer a plain-7 dialer in kind. `own` is this node's range,
/// with its persisted target as `active`: while that is newer than 7, a
/// plain-7 dialer is turned away at the preamble (it sees a version
/// mismatch and closes), and an extended dialer whose newest protocol is
/// older gets `Reject {ProtocolBelowTarget}` (F-D2), and so does one whose
/// target is newer than this node speaks (instead of `WelcomeExt`, so both
/// sides see why). Returns the accepted `Hello` and how the handshake went.
pub fn accept(
    s: &mut TcpStream,
    me: &Identity,
    own: Range,
) -> Result<(Hello, PeerProtocol), HandshakeError> {
    let target = own.active;
    let theirs = match read_preamble(s) {
        Ok(v) => v,
        Err(e) => {
            let _ = s.write_all(&wire::preamble_of(PLAIN_PREAMBLE));
            return Err(e);
        }
    };
    let extended = match theirs {
        EXTENDED_PREAMBLE => true,
        PLAIN_PREAMBLE if target > PLAIN_PREAMBLE => {
            let _ = s.write_all(&wire::preamble_of(EXTENDED_PREAMBLE));
            return Err(HandshakeError::BelowTarget { target });
        }
        PLAIN_PREAMBLE => false,
        _ => {
            let _ = s.write_all(&wire::preamble_of(PLAIN_PREAMBLE));
            return Err(HandshakeError::Version {
                ours: PLAIN_PREAMBLE,
                theirs,
            });
        }
    };
    let (h, peer) = if extended {
        s.write_all(&wire::preamble_of(EXTENDED_PREAMBLE))?;
        match wire::read_frame(s, HANDSHAKE_MAX_FRAME_LEN)? {
            Message::HelloExt(h) => (h.hello, PeerProtocol::Extended(h.protocol)),
            other => return Err(HandshakeError::Unexpected(other.kind())),
        }
    } else {
        s.write_all(&wire::preamble_of(PLAIN_PREAMBLE))?;
        match wire::read_frame(s, HANDSHAKE_MAX_FRAME_LEN)? {
            Message::Hello(h) => (h, PeerProtocol::Plain),
            other => return Err(HandshakeError::Unexpected(other.kind())),
        }
    };
    let checked = me.check_hello(&h).and_then(|()| {
        let theirs = peer.range();
        if theirs.max < target {
            Err(Reject {
                reason: RejectReason::ProtocolBelowTarget { target },
                detail: format!(
                    "node {} speaks protocol up to {}; the cluster's protocol target is {target}",
                    h.node_id, theirs.max
                ),
            })
        } else if !own.supports(theirs.active) {
            // The dialer's target is newer than this node speaks.
            Err(Reject {
                reason: RejectReason::ProtocolBelowTarget {
                    target: theirs.active,
                },
                detail: format!(
                    "node {} speaks protocol up to {}; node {}'s protocol target is {}",
                    me.node_id, own.max, h.node_id, theirs.active
                ),
            })
        } else {
            Ok(())
        }
    });
    if let Err(r) = checked {
        let _ = wire::write_frame(s, &Message::Reject(r.clone()));
        return Err(HandshakeError::Refused(r));
    }
    let welcome = me.welcome();
    let answer = if extended {
        Message::WelcomeExt(WelcomeExt {
            welcome,
            protocol: own,
        })
    } else {
        Message::Welcome(welcome)
    };
    wire::write_frame(s, &answer)?;
    Ok((h, peer))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn me() -> Identity {
        Identity {
            node_id: 2,
            cluster_name: "c".into(),
            members: vec![1, 2, 3],
            incarnation: 1,
            role: Role::default(),
        }
    }

    fn hello(node_id: NodeId) -> Hello {
        Hello {
            node_id,
            cluster_name: "c".into(),
            members: vec![3, 1, 2],
            incarnation: 9,
            software: "x".into(),
            role: Role::default(),
            lane: wire::Lane::Main,
        }
    }

    fn reason(h: Hello) -> Option<RejectReason> {
        me().check_hello(&h).err().map(|r| r.reason)
    }

    #[test]
    fn hello_checks() {
        assert_eq!(reason(hello(1)), None);
        let mut h = hello(1);
        h.cluster_name = "other".into();
        assert_eq!(reason(h), Some(RejectReason::ClusterName));
        assert_eq!(reason(hello(2)), Some(RejectReason::SameNodeId));
        assert_eq!(reason(hello(7)), Some(RejectReason::UnknownNode));
        // A different member set is accepted, with a warning.
        let mut h = hello(1);
        h.members = vec![1, 2, 3, 4];
        assert_eq!(reason(h.clone()), None);
        let w = me().membership_warning(1, &h.members).unwrap();
        assert!(w.contains("[1, 2, 3, 4]") && w.contains("[1, 2, 3]"), "{w}");
        assert_eq!(me().membership_warning(1, &[3, 2, 1]), None);
        assert_eq!(reason(hello(3)), Some(RejectReason::WrongDirection));
    }
}
