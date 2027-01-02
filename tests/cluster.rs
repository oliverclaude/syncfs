//! Multi-process clusters on localhost: nodes are killed, stopped and
//! restarted, and every survivor's view of peers and quorum must converge
//! within a bounded time.

mod common;

use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

use common::{is_mounted, unmount, wait_for, wait_until, wait_until_for, BIN, MOUNT_WAIT};

/// Heartbeat used by the test clusters; peers are down after 3 of these.
const HEARTBEAT: &str = "100ms";
/// Bound on every convergence: down detection (300 ms), the reconnect
/// backoff cap (1 s) and process start-up, with slack for slow CI.
const CONVERGE: Duration = Duration::from_secs(8);

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Mount,
    Daemon,
}

struct Node {
    id: u16,
    kind: Kind,
    dir: PathBuf,
    args: Vec<String>,
    env: Vec<(String, String)>,
    child: Option<Child>,
    /// Held until the first start, which hands it to the node (#61).
    listener: Option<std::net::TcpListener>,
}

impl Node {
    fn mnt(&self) -> PathBuf {
        self.dir.join("mnt")
    }

    /// The node's stderr, appended across restarts.
    fn log(&self) -> std::fs::File {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join("log"))
            .unwrap()
    }

    fn status_file(&self) -> PathBuf {
        match self.kind {
            Kind::Mount => self.mnt().join(".syncfs/status.json"),
            Kind::Daemon => self.dir.join("state/status.json"),
        }
    }

    fn start(&mut self) {
        let mut cmd = Command::new(BIN);
        if self.kind == Kind::Mount {
            cmd.arg(self.dir.join("backing")).arg(self.mnt());
        } else {
            cmd.args(["--mode", "daemon"]);
        }
        if let Some(l) = &self.listener {
            common::pass_listener(&mut cmd, l);
        }
        use std::os::unix::process::CommandExt;
        // SAFETY: only async-signal-safe calls.
        unsafe {
            let fd = self.listener.as_ref().map(std::os::fd::AsRawFd::as_raw_fd);
            cmd.pre_exec(move || common::let_listen_fd_through(fd));
        }
        let child = cmd
            .args(&self.args)
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .arg("--foreground")
            .stdin(Stdio::null())
            .stderr(self.log())
            .spawn()
            .unwrap();
        self.child = Some(child);
        // The node has the listener now; a restart binds the port itself.
        self.listener = None;
        let f = self.status_file();
        wait_until_for(&format!("node {} start", self.id), MOUNT_WAIT, || {
            if let Some(st) = self.child.as_mut().unwrap().try_wait().unwrap() {
                let log = std::fs::read_to_string(self.dir.join("log")).unwrap_or_default();
                panic!("node {} exited: {st}\n{log}", self.id);
            }
            (self.kind == Kind::Daemon || is_mounted(&self.mnt())) && f.exists()
        });
    }

    fn signal(&mut self, sig: i32) {
        let pid = self.child.as_ref().unwrap().id() as i32;
        unsafe { libc::kill(pid, sig) };
    }

    /// Stops the node: SIGTERM for mounts (clean unmount), SIGKILL for
    /// daemons (no goodbye; peers see the connection drop).
    fn stop(&mut self) {
        let sig = match self.kind {
            Kind::Mount => libc::SIGTERM,
            Kind::Daemon => libc::SIGKILL,
        };
        self.signal(sig);
        self.child.take().unwrap().wait().unwrap();
        if self.kind == Kind::Mount && is_mounted(&self.mnt()) {
            unmount(&self.mnt());
        }
    }

    fn peers(&self) -> Option<Value> {
        self.status("peers")
    }

    fn status(&self, section: &str) -> Option<Value> {
        let raw = std::fs::read(self.status_file()).ok()?;
        let v: Value = serde_json::from_slice(&raw).ok()?;
        Some(v[section].clone())
    }

    /// SIGKILL, even for a mount (which then needs a lazy unmount).
    fn kill(&mut self) {
        self.signal(libc::SIGKILL);
        self.child.take().unwrap().wait().unwrap();
        if self.kind == Kind::Mount {
            for (cmd, arg) in [("fusermount3", "-uz"), ("umount", "-l")] {
                if !is_mounted(&self.mnt()) {
                    break;
                }
                let _ = Command::new(cmd)
                    .arg(arg)
                    .arg(self.mnt())
                    .stderr(Stdio::null())
                    .status();
            }
        }
    }

    fn backing(&self) -> PathBuf {
        self.dir.join("backing")
    }

    fn running(&self) -> bool {
        self.child.is_some()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            // SIGTERM unmounts cleanly; a stopped (SIGSTOP) node needs SIGCONT.
            unsafe {
                libc::kill(c.id() as i32, libc::SIGCONT);
                libc::kill(c.id() as i32, libc::SIGTERM);
            }
            let _ = c.wait();
            if self.kind == Kind::Mount && is_mounted(&self.mnt()) {
                for (cmd, arg) in [("fusermount3", "-uz"), ("umount", "-l")] {
                    let _ = Command::new(cmd)
                        .arg(arg)
                        .arg(self.mnt())
                        .stderr(Stdio::null())
                        .status();
                }
            }
        }
    }
}

struct Cluster {
    _tmp: tempfile::TempDir,
    nodes: Vec<Node>,
}

impl Cluster {
    fn new(kinds: &[Kind]) -> Cluster {
        let mut c = Cluster::build(kinds, &[]);
        c.start_all();
        c
    }

    /// Nodes with `extra` arguments each, not started yet.
    fn build(kinds: &[Kind], extra: &[&str]) -> Cluster {
        let tmp = tempfile::Builder::new()
            .prefix("syncfs-cluster-")
            .tempdir()
            .unwrap();
        let listeners = common::listen_ports(kinds.len());
        let ports = common::ports_of(&listeners);
        let peers: Vec<String> = ports
            .iter()
            .enumerate()
            .flat_map(|(i, p)| ["--peer".to_string(), format!("{}@127.0.0.1:{p}", i + 1)])
            .collect();
        let nodes = kinds
            .iter()
            .enumerate()
            .map(|(i, &kind)| {
                let id = i as u16 + 1;
                let dir = tmp.path().join(format!("n{id}"));
                for d in ["backing", "mnt", "state"] {
                    std::fs::create_dir_all(dir.join(d)).unwrap();
                }
                let mut args: Vec<String> = [
                    "--config",
                    "/dev/null",
                    "--cluster-name",
                    "test",
                    "--heartbeat-interval",
                    HEARTBEAT,
                    "--node-id",
                ]
                .iter()
                .map(|s| s.to_string())
                .collect();
                args.push(id.to_string());
                args.push("--listen".into());
                args.push(format!("127.0.0.1:{}", ports[i]));
                args.push("--state-dir".into());
                args.push(dir.join("state").display().to_string());
                args.extend(peers.iter().cloned());
                args.extend(extra.iter().map(|s| s.to_string()));
                Node {
                    id,
                    kind,
                    dir,
                    args,
                    env: Vec::new(),
                    child: None,
                    listener: None,
                }
            })
            .collect();
        let mut c = Cluster { _tmp: tmp, nodes };
        for (n, l) in c.nodes.iter_mut().zip(listeners) {
            n.listener = Some(l);
        }
        c
    }

    fn start_all(&mut self) {
        for n in &mut self.nodes {
            n.start();
        }
    }

    fn node(&mut self, id: u16) -> &mut Node {
        &mut self.nodes[id as usize - 1]
    }

    /// Waits until every running node sees exactly the running nodes up,
    /// with the matching quorum verdict. Returns how long it took.
    fn converge(&self, what: &str) -> Duration {
        let t = Instant::now();
        let up: Vec<u16> = self
            .nodes
            .iter()
            .filter(|n| n.running())
            .map(|n| n.id)
            .collect();
        let size = self.nodes.len();
        let quorum = size / 2 + 1;
        let mut last = Vec::new();
        loop {
            last.clear();
            let ok = self.nodes.iter().filter(|n| n.running()).all(|n| {
                let Some(p) = n.peers() else { return false };
                let seen: Vec<u16> = p["up"]
                    .as_array()
                    .map(|a| a.iter().map(|v| v.as_u64().unwrap() as u16).collect())
                    .unwrap_or_default();
                let good = p["implemented"] == true
                    && seen == up
                    && p["reachable"] == up.len()
                    && p["quorum"] == quorum
                    && p["cluster_size"] == size
                    && p["have_quorum"] == (up.len() >= quorum)
                    // Mounts are done rebuilding (tests that watch a
                    // rebuild slow it down and wait themselves).
                    && (n.kind != Kind::Mount
                        || n.env.iter().any(|(k, _)| k == "SYNCFS_TEST_REBUILD_DELAY_MS")
                        || n.status("replication")
                            .is_some_and(|r| r["rebuild"]["active"] == false));
                last.push(format!(
                    "node {}: up {seen:?} have_quorum {}",
                    n.id, p["have_quorum"]
                ));
                good
            });
            if ok {
                return t.elapsed();
            }
            assert!(
                t.elapsed() < CONVERGE,
                "{what}: no convergence on up={up:?} within {CONVERGE:?}: {last:#?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn peer_field(&self, observer: u16, peer: u16, field: &str) -> Value {
        let p = self.nodes[observer as usize - 1].peers().unwrap();
        p["peers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["id"] == peer)
            .unwrap()[field]
            .clone()
    }
}

fn report(name: &str, d: Duration) {
    eprintln!("converged after {name} in {} ms", d.as_millis());
}

#[test]
fn daemons_only_three_nodes() {
    let mut c = Cluster::new(&[Kind::Daemon, Kind::Daemon, Kind::Daemon]);
    report("start", c.converge("start"));
    let inc = c.peer_field(1, 2, "incarnation");
    c.node(2).stop();
    report("kill 2", c.converge("kill 2"));
    assert_eq!(c.peer_field(1, 2, "state"), "down");
    c.node(3).stop();
    report("kill 3 (quorum lost)", c.converge("kill 3"));
    c.node(2).start();
    c.node(3).start();
    report("restart 2 and 3", c.converge("restart"));
    assert_ne!(c.peer_field(1, 2, "incarnation"), inc);
    assert_eq!(c.peer_field(1, 2, "connects"), 2);
    // A clean exit removes the status file.
    let f = c.node(1).status_file();
    c.node(1).signal(libc::SIGTERM);
    let st = c.node(1).child.take().unwrap().wait().unwrap();
    assert!(st.success(), "{st}");
    assert!(!f.exists());
    report("node 1 leaves", c.converge("leave"));
    assert_eq!(c.peer_field(2, 1, "last_error"), "left: shutting down");
}

#[test]
fn mixed_three_nodes() {
    require_fuse!();
    let mut c = Cluster::new(&[Kind::Mount, Kind::Mount, Kind::Daemon]);
    report("start", c.converge("start"));
    c.node(3).stop(); // SIGKILL the voter
    report("kill voter 3", c.converge("kill 3"));
    c.node(2).stop(); // SIGTERM mount 2
    report("stop mount 2", c.converge("stop 2"));
    assert_eq!(c.node(1).peers().unwrap()["have_quorum"], false);
    c.node(3).start();
    report("voter 3 back", c.converge("restart 3"));
    assert_eq!(c.node(1).peers().unwrap()["have_quorum"], true);
    c.node(2).start();
    report("mount 2 back", c.converge("restart 2"));
}

#[test]
fn mixed_five_nodes() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::new(&[Mount, Daemon, Daemon, Mount, Daemon]);
    report("start", c.converge("start"));
    // A hung node (SIGSTOP) is detected by heartbeat timeout.
    c.node(5).signal(libc::SIGSTOP);
    let t = Instant::now();
    loop {
        let states: Vec<Value> = [1, 2, 3, 4]
            .iter()
            .map(|&o| c.peer_field(o, 5, "state"))
            .collect();
        if states.iter().all(|s| s == "down") {
            break;
        }
        assert!(
            t.elapsed() < CONVERGE,
            "stopped node 5 not detected: {states:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    report("SIGSTOP 5", t.elapsed());
    assert_eq!(c.peer_field(1, 5, "last_error"), "heartbeat timeout");
    c.node(5).signal(libc::SIGCONT);
    report("SIGCONT 5", c.converge("cont 5"));
    // Lose two of five: 3 >= quorum 3.
    c.node(2).stop();
    c.node(4).stop();
    report("kill 2, stop 4", c.converge("lose two"));
    assert_eq!(c.node(1).peers().unwrap()["have_quorum"], true);
    // A third loss breaks quorum.
    c.node(3).stop();
    report("kill 3", c.converge("lose three"));
    assert_eq!(c.node(1).peers().unwrap()["have_quorum"], false);
    for id in [2, 3, 4] {
        c.node(id).start();
    }
    report("restart 2, 3, 4", c.converge("restart"));
}

/// Different peer lists (same cluster_name) are accepted; both sides warn
/// in `.syncfs/peers`, `status.json` and the daemon's status file.
#[test]
fn mismatched_peer_lists_warn() {
    require_fuse!();
    let mut c = Cluster::build(&[Kind::Mount, Kind::Daemon], &[]);
    // Node 2 also lists a node 3 that node 1 does not know.
    c.node(2)
        .args
        .extend(["--peer".into(), "3@127.0.0.1:1".into()]);
    c.start_all();
    let warned = |n: &Node| {
        n.peers()
            .and_then(|p| p["warnings"].as_array().map(|w| w.len()))
            == Some(1)
    };
    wait_until("both nodes warn", || {
        warned(&c.nodes[0]) && warned(&c.nodes[1])
    });
    let p = c.node(1).peers().unwrap();
    assert_eq!(p["peers"][1]["state"], "up");
    assert_eq!(
        p["peers"][1]["members_mismatch"],
        serde_json::json!([1, 2, 3])
    );
    let yaml = std::fs::read_to_string(c.node(1).mnt().join(".syncfs/peers")).unwrap();
    assert!(
        yaml.contains("warnings:") && yaml.contains("disagree"),
        "{yaml}"
    );
    let p2 = c.node(2).peers().unwrap();
    assert_eq!(
        p2["peers"][0]["members_mismatch"],
        serde_json::json!([1, 2])
    );
}

/// The maximum cluster size: 99 voter processes (each with ~250 network
/// threads), full mesh. Heavy, so opt-in:
/// `cargo test --release --test cluster -- --ignored --nocapture`.
#[test]
#[ignore = "heavy: 99 processes"]
fn daemons_99_nodes() {
    let t = Instant::now();
    let mut c = Cluster::new(&[Kind::Daemon; 99]);
    eprintln!("99 nodes started in {:?}", t.elapsed());
    report("start (99)", c.converge("start"));
    for id in [7, 50, 99] {
        c.node(id).stop();
    }
    report("kill 3 of 99", c.converge("kill 3"));
    for id in [7, 50, 99] {
        c.node(id).start();
    }
    report("restart 3 of 99", c.converge("restart 3"));
}

// ---------------------------------------------------------------------------
// Write locks across processes. Leases are short (1 s) so expiry and the
// start-up quarantine take about a second. Replication does not exist yet
// (step 7), so files that several nodes write are created in every backing
// directory before the cluster starts.

const LEASE: Duration = Duration::from_secs(1);

fn cpath(p: &std::path::Path) -> CString {
    CString::new(p.as_os_str().as_bytes()).unwrap()
}

fn rename_exchange(a: &std::path::Path, b: &std::path::Path) {
    let rc = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            cpath(a).as_ptr(),
            libc::AT_FDCWD,
            cpath(b).as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    assert_eq!(
        rc,
        0,
        "RENAME_EXCHANGE failed: {}",
        std::io::Error::last_os_error()
    );
}

fn lock_cluster(kinds: &[Kind], lock_wait: &str, files: &[&str]) -> Cluster {
    lock_cluster_with(kinds, lock_wait, |backing| {
        for f in files {
            std::fs::write(backing.join(f), b"initial\n").unwrap();
        }
    })
}

/// A started lock cluster whose backing directories `setup` filled first.
fn lock_cluster_with(kinds: &[Kind], lock_wait: &str, setup: impl Fn(&std::path::Path)) -> Cluster {
    let mut c = Cluster::build(
        kinds,
        &[
            "--lock-lease-timeout",
            "1s",
            "--lock-wait",
            lock_wait,
            "--freshness-timeout",
            "2s",
        ],
    );
    for n in &c.nodes {
        if n.kind == Kind::Mount {
            setup(&n.backing());
        }
    }
    c.start_all();
    c.converge("start");
    // Voters grant nothing during their first lease.
    std::thread::sleep(LEASE + Duration::from_millis(100));
    c
}

fn open_rw(p: &std::path::Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new().read(true).write(true).open(p)
}

fn errno(r: std::io::Result<impl Sized>) -> Option<i32> {
    r.err().and_then(|e| e.raw_os_error())
}

/// Retries `f` until it succeeds (releases reach voters asynchronously).
fn eventually<T>(what: &str, mut f: impl FnMut() -> std::io::Result<T>) -> T {
    let t = Instant::now();
    loop {
        match f() {
            Ok(v) => return v,
            Err(e) => assert!(t.elapsed() < CONVERGE, "{what}: {e}"),
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn locks_conflicting_open_is_busy_and_reads_stay_local() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "0s", &["f"]);
    let f1 = c.node(1).mnt().join("f");
    let f2 = c.node(2).mnt().join("f");
    let mut w = open_rw(&f1).unwrap();
    use std::io::Write;
    w.write_all(b"from node 1\n").unwrap();
    // Node 2 may read its own copy, but neither open it for writing nor
    // create, remove or rename over it.
    assert_eq!(std::fs::read(&f2).unwrap(), b"initial\n");
    assert_eq!(errno(open_rw(&f2)), Some(libc::EBUSY));
    assert_eq!(errno(std::fs::remove_file(&f2)), Some(libc::EBUSY));
    assert_eq!(
        errno(std::fs::rename(&f2, c.node(2).mnt().join("g"))),
        Some(libc::EBUSY)
    );
    std::fs::write(c.node(2).mnt().join("other"), b"ok").unwrap();
    // .syncfs/locks on the holder, including its own vote: this node
    // confirms its lease locally, and a mount renders status live. Waiting
    // on the daemon voter (node 3) flakes: quorum is 2 of 3, so that node
    // may only have a short provisional grant, and it rewrites status.json
    // only every 5 heartbeats (issue #11).
    let held = c.node(1).status("locks").unwrap();
    assert_eq!(held["held"], 1, "{held:#}");
    assert_eq!(held["locks"][0]["path"], "/f");
    assert_eq!(held["locks"][0]["valid"], true);
    let leased = held["votes"].as_array().is_some_and(|a| {
        a.iter()
            .any(|g| g["path"] == "/f" && g["holder"] == 1 && g["state"] == "leased")
    });
    assert!(leased, "{held:#}");
    // Closing releases.
    drop(w);
    let mut w2 = eventually("node 2 opens after release", || open_rw(&f2));
    w2.write_all(b"node 2\n").unwrap();
    assert_eq!(errno(open_rw(&f1)), Some(libc::EBUSY));
    drop(w2);
    c.converge("end");
}

/// A file replaced by a peer's rename while this node waited for its lock
/// is gone: the open gets `ESTALE` and the kernel looks the path up again,
/// so it opens the renamed file instead of writing to one nobody else will
/// see (found by the soak test).
#[test]
fn locks_open_of_a_file_replaced_while_waiting_opens_the_new_file() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f", "g"]);
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    let w = open_rw(&m1.join("f")).unwrap();
    let f2 = m2.join("f");
    let waiter = std::thread::spawn(move || {
        let mut f = open_rw(&f2)?;
        let mut s = String::new();
        std::io::Read::read_to_string(&mut f, &mut s)?;
        Ok::<_, std::io::Error>(s)
    });
    std::thread::sleep(Duration::from_millis(500));
    std::fs::write(m1.join("g"), b"renamed\n").unwrap();
    std::fs::rename(m1.join("g"), m1.join("f")).unwrap();
    drop(w);
    assert_eq!(waiter.join().unwrap().unwrap(), "renamed\n");
    c.converge("end");
}

/// A file a peer renamed away while this node waited for its lock: the
/// open gets `ESTALE`, and the kernel's second try (with `O_CREAT`)
/// creates the path anew instead of writing into the renamed file (found
/// by the soak test as a lost committed write).
#[test]
fn locks_open_of_a_file_renamed_away_while_waiting_does_not_follow_it() {
    require_fuse!();
    use std::io::Write;
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    let w = open_rw(&m1.join("f")).unwrap();
    let f2 = m2.join("f");
    let waiter = std::thread::spawn(move || {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&f2)?;
        f.write_all(b"node 2\n")
    });
    std::thread::sleep(Duration::from_millis(500));
    std::fs::rename(m1.join("f"), m1.join("h")).unwrap();
    drop(w);
    waiter.join().unwrap().unwrap();
    c.converge("end");
    let b1 = c.node(1).backing();
    eventually("node 1 has both files", || {
        let f = std::fs::read_to_string(b1.join("f"))?;
        let h = std::fs::read_to_string(b1.join("h"))?;
        (f == "node 2\n" && h == "initial\n")
            .then_some(())
            .ok_or_else(|| std::io::Error::other(format!("f {f:?}, h {h:?}")))
    });
}

/// An open through a name the kernel still has cached after a peer
/// renamed the file away gets `ESTALE`, and the kernel's second lookup
/// finds the name gone; the write does not land in the renamed file (found
/// by the soak test). Node 2's unlink of `x` waits for node 1's lock with
/// the directory locked, which holds back the kernel's invalidation of `f`.
#[test]
fn locks_open_through_a_name_a_peer_renamed_away_does_not_follow_it() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f", "x"]);
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    let x1 = open_rw(&m1.join("x")).unwrap();
    std::fs::metadata(m2.join("f")).unwrap();
    let x2 = m2.join("x");
    let remover = std::thread::spawn(move || std::fs::remove_file(&x2));
    std::thread::sleep(Duration::from_millis(100));
    std::fs::rename(m1.join("f"), m1.join("g")).unwrap();
    let b2 = c.node(2).backing();
    eventually("node 2 applies the rename", || {
        std::fs::metadata(b2.join("g")).map(|_| ())
    });
    // With the fix the kernel's second lookup waits for the directory, so
    // node 1 lets the unlink go on a little later.
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(500));
        drop(x1);
    });
    let opened = std::fs::OpenOptions::new().write(true).open(m2.join("f"));
    if let Ok(f) = &opened {
        use std::io::Write;
        (&*f).write_all(b"through the old name\n").unwrap();
    }
    releaser.join().unwrap();
    remover.join().unwrap().unwrap();
    c.converge("end");
    assert_eq!(std::fs::read_to_string(b2.join("g")).unwrap(), "initial\n");
    assert!(!b2.join("f").exists());
    assert_eq!(errno(opened.map(|_| ())), Some(libc::ENOENT));
}

/// Issue #124: an open that looks a file up before rejoin catches up and then
/// waits in `rejoin_gate` while a peer's rename of that file is applied must
/// get `ESTALE` (and retry lookup to `ENOENT`), not follow the moved inode
/// and write into the renamed path.
#[test]
fn locks_open_waiting_for_rejoin_of_a_renamed_file_does_not_follow_it() {
    require_fuse!();
    use std::io::Write;
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    let b2 = c.node(2).backing();
    c.node(2).stop();
    std::fs::rename(m1.join("f"), m1.join("g")).unwrap();

    // Hold peer apply on node 2 when it restarts so `f` is still on disk
    // while node 2 is in rejoin.
    let gate = c._tmp.path().join("hold-apply-124");
    std::fs::write(&gate, b"").unwrap();
    c.node(2)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), gate.display().to_string()));
    c.node(2).start();
    // Wait until node 2 sees node 1 up and is rejoining.
    eventually("node 2 sees node 1 and is rejoining", || {
        let up = c.peer_field(2, 1, "state") == "up";
        let rejoining = c
            .node(2)
            .status("replication")
            .is_some_and(|r| r["rejoining"] == true);
        (up && rejoining)
            .then_some(())
            .ok_or_else(|| std::io::Error::other("node 2 not rejoining with node 1 yet"))
    });

    let f2 = m2.join("f");
    let opener = std::thread::spawn(move || {
        let opened = std::fs::OpenOptions::new().read(true).write(true).open(&f2);
        if let Ok(mut f) = opened {
            f.write_all(
                b"through the old name
",
            )
            .unwrap();
            Ok(())
        } else {
            opened.map(|_| ())
        }
    });
    // Let the open pass lookup and `take_moved` and block in `rejoin_gate`.
    std::thread::sleep(Duration::from_millis(300));
    let _ = std::fs::remove_file(&gate);
    let opened = opener.join().unwrap();
    c.converge("end");
    assert_eq!(
        std::fs::read_to_string(b2.join("g")).unwrap(),
        "initial
",
        "open through old name `f` followed the rename into `g`"
    );
    assert!(!b2.join("f").exists());
    assert_eq!(errno(opened), Some(libc::ENOENT));
}

/// Issue #124, option 2: the same rejoin-gate race for unlink, rename and
/// truncate. Node 2 restarts, looks f up on its stale disk, and waits in
/// the gate while node 1's rename f -> g is applied. The operation on
/// f must not act on the file now at g.
fn rejoin_race_setup() -> (Cluster, PathBuf, PathBuf) {
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m1 = c.node(1).mnt();
    c.node(2).stop();
    std::fs::rename(m1.join("f"), m1.join("g")).unwrap();
    let gate = c._tmp.path().join("hold-apply-124");
    std::fs::write(&gate, b"").unwrap();
    c.node(2)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), gate.display().to_string()));
    c.node(2).start();
    eventually("node 2 sees node 1 and is rejoining", || {
        let up = c.peer_field(2, 1, "state") == "up";
        let rejoining = c
            .node(2)
            .status("replication")
            .is_some_and(|r| r["rejoining"] == true);
        (up && rejoining)
            .then_some(())
            .ok_or_else(|| std::io::Error::other("node 2 not rejoining with node 1 yet"))
    });
    let m2 = c.node(2).mnt();
    (c, gate, m2)
}

#[test]
fn locks_unlink_waiting_for_rejoin_of_a_renamed_file_does_not_follow_it() {
    require_fuse!();
    let (mut c, gate, m2) = rejoin_race_setup();
    let b2 = c.node(2).backing();
    let f2 = m2.join("f");
    let remover = std::thread::spawn(move || std::fs::remove_file(&f2));
    std::thread::sleep(Duration::from_millis(300));
    let _ = std::fs::remove_file(&gate);
    let removed = remover.join().unwrap();
    c.converge("end");
    assert!(
        b2.join("g").exists(),
        "unlink of old name f removed the renamed file g"
    );
    assert_eq!(errno(removed), Some(libc::ENOENT));
}

#[test]
fn locks_rename_waiting_for_rejoin_of_a_renamed_file_does_not_follow_it() {
    require_fuse!();
    let (mut c, gate, m2) = rejoin_race_setup();
    let b2 = c.node(2).backing();
    let (f2, h2) = (m2.join("f"), m2.join("h"));
    let mover = std::thread::spawn(move || std::fs::rename(&f2, &h2));
    std::thread::sleep(Duration::from_millis(300));
    let _ = std::fs::remove_file(&gate);
    let moved = mover.join().unwrap();
    c.converge("end");
    assert!(
        b2.join("g").exists(),
        "rename of old name f moved the renamed file g"
    );
    assert!(!b2.join("h").exists());
    assert_eq!(errno(moved), Some(libc::ENOENT));
}

#[test]
fn locks_truncate_waiting_for_rejoin_of_a_renamed_file_does_not_follow_it() {
    require_fuse!();
    let (mut c, gate, m2) = rejoin_race_setup();
    let b2 = c.node(2).backing();
    let f2 = m2.join("f");
    let trunc = std::thread::spawn(move || {
        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&f2)
            .map(|_| ())
    });
    std::thread::sleep(Duration::from_millis(300));
    let _ = std::fs::remove_file(&gate);
    let _ = trunc.join().unwrap();
    c.converge("end");
    assert_eq!(
        std::fs::read_to_string(b2.join("g")).unwrap(),
        "initial\n",
        "truncate through old name f followed the rename into g"
    );
}

/// Unlinking a file a peer just wrote, without opening it here first: the
/// tombstone descends from the peer's version (no conflict copy on the
/// writer), although this node never fetched that content (found by the
/// soak test).
#[test]
fn locks_unlink_after_a_peer_write_is_not_a_conflict() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    for round in 0..3 {
        let name = format!("f{round}");
        std::fs::write(m2.join(&name), b"from node 2\n").unwrap();
        c.converge(&format!("created {round}"));
        std::fs::write(m1.join(&name), b"from node 1\n").unwrap();
        std::fs::remove_file(m2.join(&name)).unwrap();
        let b1 = c.node(1).backing().join(&name);
        eventually("node 1 applies the remove", || {
            (!b1.exists())
                .then_some(())
                .ok_or_else(|| std::io::Error::other("still there"))
        });
    }
    c.converge("end");
    let leftovers: Vec<_> = std::fs::read_dir(c.node(1).backing())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains("syncfs-conflict"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
    assert_eq!(c.node(1).status("stats").unwrap()["conflict_copies"], 0);
}

/// An unlink whose file the lock handoff replaced (a peer renamed another
/// file onto the path while this node waited) gets `ESTALE`; the kernel
/// looks the path up again and removes the file that is there now.
#[test]
fn locks_unlink_of_a_file_replaced_while_waiting_removes_the_new_file() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f", "g"]);
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    let w = open_rw(&m1.join("f")).unwrap();
    let f2 = m2.join("f");
    let waiter = std::thread::spawn(move || std::fs::remove_file(&f2));
    std::thread::sleep(Duration::from_millis(500));
    std::fs::write(m1.join("g"), b"renamed\n").unwrap();
    std::fs::rename(m1.join("g"), m1.join("f")).unwrap();
    drop(w);
    waiter.join().unwrap().unwrap();
    c.converge("end");
    let b1 = c.node(1).backing();
    eventually("node 1 applies the remove", || {
        (!b1.join("f").exists() && !b1.join("g").exists())
            .then_some(())
            .ok_or_else(|| std::io::Error::other("still there"))
    });
    assert_eq!(c.node(1).status("stats").unwrap()["conflict_copies"], 0);
    assert_eq!(c.node(2).status("stats").unwrap()["conflict_copies"], 0);
}

/// A SIGKILLed mount whose entry-invalidation thread is stuck in the
/// kernel behind a directory lock that a waiting unlink holds must not
/// hang (issue #3): the watchdog aborts the FUSE connection, the unlink
/// fails, the process exits and the mount answers ENOTCONN.
#[test]
fn killed_mount_with_a_stuck_invalidation_is_aborted() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Daemon],
        &["--lock-lease-timeout", "1s", "--lock-wait", "10s"],
    );
    let inval = c.node(2).dir.join("hold-inval");
    c.node(2)
        .env
        .push(("SYNCFS_TEST_HOLD_INVAL".into(), inval.display().to_string()));
    for n in &c.nodes {
        if n.kind == Kind::Mount {
            std::fs::create_dir_all(n.backing().join("d")).unwrap();
            std::fs::write(n.backing().join("d/f"), b"x").unwrap();
            std::fs::write(n.backing().join("d/g"), b"x").unwrap();
        }
    }
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    // Node 2's kernel knows d, so applying the removal of d/g queues an
    // invalidation, which is held back.
    std::fs::metadata(m2.join("d")).unwrap();
    std::fs::write(&inval, b"1").unwrap();
    std::fs::remove_file(m1.join("d/g")).unwrap();
    let b2 = c.node(2).backing();
    eventually("d/g removed on node 2", || {
        match b2.join("d/g").try_exists()? {
            true => Err(std::io::Error::other("still there")),
            false => Ok(()),
        }
    });
    // Node 2's unlink holds d's lock in its kernel while it waits for f's.
    let _w = open_rw(&m1.join("d/f")).unwrap();
    let f2 = m2.join("d/f");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(std::fs::remove_file(&f2));
    });
    std::thread::sleep(Duration::from_millis(500));
    if let Ok(r) = rx.try_recv() {
        panic!("unlink did not wait: {r:?}");
    }
    // Released, the invalidation blocks in the kernel behind that lock.
    std::fs::remove_file(&inval).unwrap();
    let pid = c.node(2).child.as_ref().unwrap().id();
    eventually("syncfs-inval-e is stuck in the kernel", || {
        thread_state(pid, "syncfs-inval-e")
            .filter(|&s| s == 'D')
            .map(|_| ())
            .ok_or_else(|| std::io::Error::other("not in D"))
    });
    c.node(2).signal(libc::SIGKILL);
    let t = Instant::now();
    let limit = Duration::from_secs(5);
    let mut child = c.node(2).child.take().unwrap();
    let exited = loop {
        if child.try_wait().unwrap().is_some() {
            break true;
        }
        if t.elapsed() > limit {
            break false;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    if !exited {
        // Release it so that the test can clean up, then fail.
        abort_fuse(&m2);
        let _ = child.wait();
    }
    let unlink = rx.recv_timeout(Duration::from_secs(5));
    // A name the kernel has not cached needs the (gone) daemon.
    let after = errno(std::fs::metadata(m2.join("never-looked-up")));
    for (cmd, arg) in [("fusermount3", "-uz"), ("umount", "-l")] {
        if !is_mounted(&m2) {
            break;
        }
        let _ = Command::new(cmd)
            .arg(arg)
            .arg(&m2)
            .stderr(Stdio::null())
            .status();
    }
    assert!(exited, "killed node 2 did not exit within {limit:?}");
    eprintln!("killed node exited {:?} after SIGKILL", t.elapsed());
    let e = errno(unlink.expect("unlink still waiting"));
    assert!(
        matches!(e, Some(libc::ENOTCONN) | Some(libc::ECONNABORTED)),
        "unlink: {e:?}"
    );
    assert_eq!(after, Some(libc::ENOTCONN));
}

/// The state letter of `pid`'s thread named `comm`, if there is one.
fn thread_state(pid: u32, comm: &str) -> Option<char> {
    for t in std::fs::read_dir(format!("/proc/{pid}/task")).ok()? {
        let dir = t.ok()?.path();
        let name = std::fs::read_to_string(dir.join("comm")).unwrap_or_default();
        if name.trim_end() != comm {
            continue;
        }
        let stat = std::fs::read_to_string(dir.join("stat")).ok()?;
        return stat.rsplit_once(") ")?.1.chars().next();
    }
    None
}

/// Aborts the FUSE connection of the mount at `mnt` through
/// /sys/fs/fuse/connections; false if it cannot.
fn abort_fuse(mnt: &std::path::Path) -> bool {
    let Ok(info) = std::fs::read_to_string("/proc/self/mountinfo") else {
        return false;
    };
    let want = mnt.to_string_lossy();
    let dev = info.lines().rev().find_map(|l| {
        let f: Vec<&str> = l.split(' ').collect();
        (f.get(4) == Some(&&*want)).then(|| f.get(2).map(|d| d.to_string()))?
    });
    let Some(minor) = dev.as_deref().and_then(|d| d.split(':').nth(1)) else {
        return false;
    };
    std::fs::write(format!("/sys/fs/fuse/connections/{minor}/abort"), "1").is_ok()
}

/// A rename whose source a peer replaced while this node waited for the
/// lock must move the file that is there now, not the kernel's cached
/// dentry for the old one (issue #4). Apply on node 2 is held until the
/// rename is inside the handoff wait, so the replacement lands during
/// that wait and not before the syscall.
#[test]
fn locks_rename_replaced_during_handoff_moves_the_file_that_is_there() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Daemon],
        &[
            "--lock-lease-timeout",
            "1s",
            "--lock-wait",
            "10s",
            "--freshness-timeout",
            "15s",
        ],
    );
    let gate = c.node(2).dir.join("hold-apply");
    let inval = c.node(2).dir.join("hold-inval");
    // The files are created only after node 2 has caught up, so the hold
    // covers the replacement and not the start-up rejoin.
    c.node(2)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), gate.display().to_string()));
    c.node(2)
        .env
        .push(("SYNCFS_TEST_HOLD_INVAL".into(), inval.display().to_string()));
    for n in &c.nodes {
        if n.kind == Kind::Mount {
            std::fs::create_dir_all(n.backing().join("c")).unwrap();
            std::fs::write(n.backing().join("f"), b"old\n").unwrap();
        }
    }
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));

    let m1 = c.node(1).mnt();
    let m2 = c.node(2).mnt();
    // A first change lets node 2 pass its start-up rejoin before the hold.
    std::fs::write(m2.join("ready"), b"1").unwrap();
    c.converge("node 2 rejoined");
    std::fs::write(&gate, b"1").unwrap();
    std::fs::write(&inval, b"1").unwrap();
    // The kernel caches the old file. Later reads must not follow it.
    assert_eq!(std::fs::read(m2.join("f")).unwrap(), b"old\n");
    let old_ino = std::fs::metadata(m2.join("f")).unwrap().ino();
    std::fs::rename(m1.join("f"), m1.join("gone")).unwrap();
    std::fs::write(m1.join("f"), b"new\n").unwrap();
    // LockRelease is sent before these return; give the voters a moment
    // to record the heads, or the rename acquires with nothing to wait for.
    std::thread::sleep(Duration::from_millis(300));

    let src = m2.join("f");
    let dest = m2.join("c/f");
    let renamer = std::thread::spawn(move || std::fs::rename(&src, &dest));
    eventually("node 2 is inside the handoff wait", || {
        let v = c
            .node(2)
            .status("replication")
            .ok_or_else(|| std::io::Error::other("no replication status"))?;
        let waits = v["counters"]["handoff_waits"].as_u64().unwrap_or(0);
        (waits > 0)
            .then_some(())
            .ok_or_else(|| std::io::Error::other(format!("handoff_waits {waits}")))
    });
    std::fs::remove_file(&gate).unwrap();
    renamer
        .join()
        .expect("rename thread")
        .expect("rename should retry after ESTALE and move the file that is there");

    let b2 = c.node(2).backing();
    let m2_end = c.node(2).mnt();
    // Invalidation is still held, so this is the kernel's dentry from the
    // rename, not a lookup after the cache was dropped.
    let new_ino = std::fs::metadata(m2_end.join("c/f")).unwrap().ino();
    let through_mount = std::fs::read(m2_end.join("c/f")).unwrap();
    std::fs::remove_file(&inval).unwrap();
    let through_backing = std::fs::read(b2.join("c/f")).unwrap();
    assert_ne!(
        new_ino,
        old_ino,
        "kernel kept the old dentry at c/f (ino {old_ino}); mount {:?} backing {:?}",
        String::from_utf8_lossy(&through_mount),
        String::from_utf8_lossy(&through_backing)
    );
    assert_eq!(
        through_backing,
        b"new\n",
        "backing rename moved the wrong file: {:?}",
        String::from_utf8_lossy(&through_backing)
    );
    assert_eq!(
        through_mount,
        b"new\n",
        "kernel moved its cached dentry for the old file (mount {:?}, backing {:?})",
        String::from_utf8_lossy(&through_mount),
        String::from_utf8_lossy(&through_backing)
    );
    assert_eq!(std::fs::read(b2.join("gone")).unwrap(), b"old\n");
    assert!(!b2.join("f").exists());
    c.converge("end");
}

/// Writers on every mount contend for one file; their critical sections
/// (open for writing .. close) never overlap.
fn contend(kinds: &[Kind]) {
    use std::io::Write;
    use std::sync::{Arc, Mutex};
    let c = lock_cluster(kinds, "20s", &["shared"]);
    let epoch = Instant::now();
    let spans: Arc<Mutex<Vec<(u16, Duration, Duration)>>> = Arc::default();
    let threads: Vec<_> = c
        .nodes
        .iter()
        .filter(|n| n.kind == Kind::Mount)
        .map(|n| {
            let (id, path, spans) = (n.id, n.mnt().join("shared"), spans.clone());
            std::thread::spawn(move || {
                for round in 0..8 {
                    let mut f = std::fs::OpenOptions::new()
                        .append(true)
                        .open(&path)
                        .unwrap_or_else(|e| panic!("node {id} round {round}: {e}"));
                    let start = epoch.elapsed();
                    writeln!(f, "node {id} round {round}").unwrap();
                    std::thread::sleep(Duration::from_millis(15));
                    f.sync_all().unwrap();
                    let end = epoch.elapsed();
                    drop(f);
                    spans.lock().unwrap().push((id, start, end));
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let mut spans = spans.lock().unwrap().clone();
    spans.sort_by_key(|s| s.1);
    for w in spans.windows(2) {
        assert!(
            w[0].0 == w[1].0 || w[0].2 <= w[1].1,
            "overlapping writers: {:?} and {:?}",
            w[0],
            w[1]
        );
    }
    let writers = kinds.iter().filter(|k| **k == Kind::Mount).count();
    assert_eq!(spans.len(), writers * 8);
    eprintln!(
        "{} lock hand-overs in {:?}",
        spans.len(),
        spans.last().unwrap().2 - spans[0].1
    );
}

#[test]
fn locks_three_writers_take_turns() {
    require_fuse!();
    contend(&[Kind::Mount, Kind::Mount, Kind::Mount]);
}

#[test]
fn locks_five_nodes_with_voters_take_turns() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    contend(&[Mount, Daemon, Mount, Daemon, Mount]);
}

/// Renames involving a path another node has locked fail with EBUSY at
/// once (even with a long lock_wait); the holder's own renames move its
/// lock.
#[test]
fn locks_rename_of_locked_paths_is_busy() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let files = ["d/f", "d/g", "other", "free"];
    let mut c = Cluster::build(
        &[Mount, Mount, Daemon],
        &["--lock-lease-timeout", "1s", "--lock-wait", "10s"],
    );
    let inval = c.node(2).dir.join("hold-inval");
    c.node(2)
        .env
        .push(("SYNCFS_TEST_HOLD_INVAL".into(), inval.display().to_string()));
    for n in &c.nodes {
        std::fs::create_dir_all(n.backing().join("d")).unwrap();
        for f in files {
            std::fs::write(n.backing().join(f), b"x").unwrap();
        }
    }
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let m1 = c.node(1).mnt();
    let m2 = c.node(2).mnt();
    let _w = open_rw(&m1.join("d/f")).unwrap();
    let busy = |from: &str, to: &str| {
        let t = Instant::now();
        let e = errno(std::fs::rename(m2.join(from), m2.join(to)));
        assert!(
            t.elapsed() < Duration::from_secs(2),
            "{from} -> {to} took {:?}",
            t.elapsed()
        );
        e
    };
    // The locked file, its directory, and onto the locked file.
    assert_eq!(busy("d/f", "f2"), Some(libc::EBUSY));
    assert_eq!(busy("d", "d2"), Some(libc::EBUSY));
    assert_eq!(busy("other", "d/f"), Some(libc::EBUSY));
    // Nothing moved on node 2.
    assert!(m2.join("d/f").exists() && m2.join("other").exists());
    // Unrelated renames work, also next to the locked file.
    std::fs::rename(m2.join("free"), m2.join("free2")).unwrap();
    std::fs::rename(m2.join("d/g"), m2.join("d/g2")).unwrap();
    // The holder renames its own open file: the lock moves with it.
    // Node 2's kernel invalidations are held back across the rename, so
    // its kernel keeps the cached entry of the old name after the new one
    // shows, as it does by chance when the invalidation thread lags.
    std::fs::write(&inval, b"1").unwrap();
    std::fs::rename(m1.join("d/f"), m1.join("d/moved")).unwrap();
    eventually("lock moved to /d/moved", || {
        let l = c.node(1).status("locks").unwrap();
        let paths: Vec<_> = l["locks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["path"].clone())
            .collect();
        (paths == [serde_json::json!("/d/moved")])
            .then_some(())
            .ok_or_else(|| std::io::Error::other(format!("{paths:?}")))
    });
    // Renaming onto d/moved is busy whether or not node 2 has seen the
    // rename yet (the lock is on the path, not on a local file).
    assert_eq!(busy("other", "d/moved"), Some(libc::EBUSY));
    // Once the rename has replicated, the old path is free again. Node 2
    // sees the new name as soon as the rename is applied, but its kernel
    // may serve the cached entry of the old name until the invalidation
    // (sent from a thread of its own) is delivered, or the entry TTL ends.
    eventually("d/moved on node 2", || {
        std::fs::metadata(m2.join("d/moved"))
    });
    std::fs::remove_file(&inval).unwrap();
    eventually("d/f gone on node 2", || {
        match m2.join("d/f").try_exists()? {
            true => Err(std::io::Error::other("still there")),
            false => Ok(()),
        }
    });
    eventually("create d/f on node 2", || {
        std::fs::write(m2.join("d/f"), b"new")
    });
}

/// With a 30 s lease, a whole-cluster cold start is writable within the
/// convergence bound (the grace is skipped); a voter restarted after locks
/// were taken keeps its full grace.
#[test]
fn locks_cold_start_skips_grace_restart_does_not() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(&[Mount, Daemon, Daemon], &["--lock-lease-timeout", "30s"]);
    c.start_all();
    c.converge("start");
    let mnt = c.node(1).mnt();
    let t = Instant::now();
    eventually("first write", || std::fs::write(mnt.join("a"), b"x"));
    eprintln!("cold start: writable after {:?}", t.elapsed());
    // At least a quorum skipped (a node still probing after the first
    // lock was taken sees a non-fresh holder and keeps its grace). Daemon
    // status files are rewritten every 5 heartbeats.
    // Restart a daemon whose loss leaves a granting quorum: node 1 and the
    // other daemon must have skipped the grace.
    let victim = eventually("a quorum skipped the grace", || {
        let skipped =
            |id: u16| c.nodes[id as usize - 1].status("locks").unwrap()["grace_skipped"] == true;
        match (skipped(1), skipped(2), skipped(3)) {
            (true, true, _) => Ok(3),
            (true, false, true) => Ok(2),
            s => Err(std::io::Error::other(format!("skipped (1, 2, 3): {s:?}"))),
        }
    });
    c.node(victim).kill();
    c.node(victim).start();
    c.converge("voter back");
    let l = eventually("restarted voter status", || {
        c.node(victim)
            .status("locks")
            .filter(|l| l.is_object())
            .ok_or_else(|| std::io::Error::other("no status"))
    });
    assert_eq!(l["grace_skipped"], false, "{l:#}");
    assert!(l["grants_after_ms"].as_u64().unwrap() > 20_000, "{l:#}");
    // Nodes 1 and 2 still make a quorum.
    std::fs::write(mnt.join("b"), b"x").unwrap();
}

#[test]
fn locks_killed_holder_expires() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "10s", &["f"]);
    let f2 = c.node(2).mnt().join("f");
    // Node 1's session never wrote, but the voters cannot know: node 2
    // also waits freshness_timeout (2 s) for node 1's copy.
    let _w = open_rw(&c.node(1).mnt().join("f")).unwrap();
    // Renewals keep it held well past one lease.
    std::thread::sleep(LEASE * 2);
    assert!(c.node(1).status("locks").unwrap()["locks"][0]["valid"] == true);
    c.node(1).kill();
    let t = Instant::now();
    // Blocks (lock_wait 10 s) until node 1's lease runs out at the voters.
    let w2 = open_rw(&f2).expect("lock not freed by lease expiry");
    let waited = t.elapsed();
    eprintln!("lock moved {waited:?} after the holder was killed");
    assert!(waited >= LEASE / 3, "{waited:?}: lease ignored?");
    assert!(waited < LEASE * 3 + Duration::from_secs(2), "{waited:?}");
    drop(w2);
}

#[test]
fn locks_quorum_loss_is_erofs_while_reads_work() {
    require_fuse!();
    use std::io::{Read, Seek, Write};
    use Kind::{Daemon, Mount};
    // One mount and two voter-only daemons: the daemons alone make the
    // quorum for the mount's writes.
    let mut c = lock_cluster(&[Mount, Daemon, Daemon], "2s", &["f"]);
    let mnt = c.node(1).mnt();
    let mut open = open_rw(&mnt.join("f")).unwrap();
    open.write_all(b"one\n").unwrap();
    std::fs::write(mnt.join("new"), b"x").unwrap();

    // Partition: both voters hang. Node 1 sees them down after 3
    // heartbeats; its lease lapses within one lease.
    c.node(2).signal(libc::SIGSTOP);
    c.node(3).signal(libc::SIGSTOP);
    eventually("quorum lost", || {
        let p = c.node(1).peers().unwrap();
        (p["have_quorum"] == false)
            .then_some(())
            .ok_or_else(|| std::io::Error::other("still quorum"))
    });
    let t = Instant::now();
    assert_eq!(
        errno(std::fs::write(mnt.join("g"), b"x")),
        Some(libc::EROFS)
    );
    assert_eq!(errno(open_rw(&mnt.join("new"))), Some(libc::EROFS));
    assert_eq!(
        errno(std::fs::remove_file(mnt.join("new"))),
        Some(libc::EROFS)
    );
    assert_eq!(errno(std::fs::create_dir(mnt.join("d"))), Some(libc::EROFS));
    assert!(
        t.elapsed() < Duration::from_millis(500),
        "EROFS took {:?}",
        t.elapsed()
    );
    std::thread::sleep(LEASE);
    // The already open file: its lease lapsed, re-acquiring fails.
    assert_eq!(errno(open.write_all(b"two\n")), Some(libc::EROFS));
    // Reads are local and keep working.
    assert_eq!(std::fs::read(mnt.join("new")).unwrap(), b"x");
    let mut s = String::new();
    open.rewind().unwrap();
    open.read_to_string(&mut s).unwrap();
    assert_eq!(s, "one\nial\n");
    assert!(std::fs::read_dir(&mnt).unwrap().count() >= 2);

    // Heal: writing to the handle whose lease lapsed returns EIO (#139);
    // reopening acquires a fresh lease and writes work again.
    c.node(2).signal(libc::SIGCONT);
    c.node(3).signal(libc::SIGCONT);
    c.converge("healed");
    assert_eq!(errno(open.write_all(b"three\n")), Some(libc::EIO));
    drop(open);
    let mut open = open_rw(&mnt.join("f")).unwrap();
    open.write_all(b"three\n").unwrap();
    std::fs::write(mnt.join("g"), b"x").unwrap();
    // Restarted voters wait one lease before voting again.
    c.node(2).kill();
    c.node(3).kill();
    c.node(2).start();
    c.node(3).start();
    c.converge("voters restarted");
    let t = Instant::now();
    eventually("write after voter restart", || {
        std::fs::write(mnt.join("h"), b"x")
    });
    eprintln!("writable {:?} after the voters came back", t.elapsed());
}

/// Issue #67: a create for writing refused with EROFS (no quorum) leaves
/// no file, here or on the peers after they come back.
#[test]
fn repro67_failed_create_without_quorum_leaves_no_file() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Daemon, Daemon], "2s", &["f"]);
    let mnt = c.node(1).mnt();
    let backing = c.node(1).backing();
    std::fs::write(mnt.join("b_f2"), b"soak 1\n").unwrap();
    std::fs::remove_file(mnt.join("b_f2")).unwrap();
    c.node(2).signal(libc::SIGSTOP);
    c.node(3).signal(libc::SIGSTOP);
    eventually("quorum lost", || {
        let p = c.node(1).peers().unwrap();
        (p["have_quorum"] == false)
            .then_some(())
            .ok_or_else(|| std::io::Error::other("still quorum"))
    });
    let r = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(mnt.join("b_f2"));
    assert_eq!(errno(r), Some(libc::EROFS));
    assert!(!backing.join("b_f2").exists(), "left behind at once");
    c.node(2).signal(libc::SIGCONT);
    c.node(3).signal(libc::SIGCONT);
    c.converge("healed");
    std::thread::sleep(Duration::from_secs(2));
    assert!(!backing.join("b_f2").exists(), "left behind after the heal");
}

/// Issue #67 (soak run 8): node 3 is down and node 2 is shutting down
/// (SIGTERM; it leaves the cluster at once but keeps running, #66). Node 1
/// unlinks a file and creates it again for writing while its quorum goes.
/// The create used to be journaled under its own lock, and the write lock
/// taken after it failed with EROFS: open(2) failed, yet an empty file was
/// left on every node. A create refused for writing must leave no file.
/// The race is not deterministic (the create must win the lock just before
/// node 2 leaves): before the fix it failed in most runs.
#[test]
fn repro67_failed_create_while_peer_sigterm_hung_leaves_no_file() {
    require_fuse!();
    use Kind::Mount;
    let mut c = lock_cluster(&[Mount, Mount, Mount], "2s", &["b_f2"]);
    let mnt = c.node(1).mnt();
    let backing = c.node(1).backing();
    std::thread::sleep(Duration::from_millis(500));
    c.node(3).kill();
    c.node(2).signal(libc::SIGTERM);
    let unlinked = std::fs::remove_file(mnt.join("b_f2"));
    let created = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(mnt.join("b_f2"))
        .and_then(|mut f| std::io::Write::write_all(&mut f, b"soak x\n"));
    let created = errno(created);
    let size = std::fs::metadata(backing.join("b_f2"))
        .map(|m| m.len())
        .ok();
    eprintln!(
        "unlink: {:?}; create: {created:?}; b_f2 on the backing: {size:?}",
        errno(unlinked)
    );
    if created.is_some() {
        assert_ne!(
            size,
            Some(0),
            "a create refused with {created:?} left an empty file behind"
        );
    }
}

/// A lease lapse during a partition (the 0x2 r2 / 0x5 r2 pattern) must
/// close the write session without journaling, then after the network
/// heals the un-journaled bytes reach peers and in_sync becomes true.
#[test]
fn lease_lapse_during_a_partition_closes_the_session_and_replicates_after_heal() {
    require_fuse!();
    use std::io::Write;
    use Kind::Mount;
    let mut c = lock_cluster(&[Mount, Mount, Mount], "2s", &["f"]);
    let mnt = c.node(1).mnt();
    let mut open = open_rw(&mnt.join("f")).unwrap();
    open.write_all(b"before-lapse\n").unwrap();
    open.flush().unwrap();
    open.sync_all().unwrap();

    c.node(2).signal(libc::SIGSTOP);
    c.node(3).signal(libc::SIGSTOP);
    eventually("quorum lost", || {
        let p = c.node(1).peers().unwrap();
        (p["have_quorum"] == false)
            .then_some(())
            .ok_or_else(|| std::io::Error::other("still quorum"))
    });
    eventually("lease lapsed and session closed", || {
        let locks = c.node(1).status("locks").unwrap();
        let r = c.node(1).status("replication").unwrap();
        let lapsed = locks["counters"]["lapsed"].as_u64().unwrap_or(0);
        let sessions = r["open_sessions"].as_u64().unwrap_or(1);
        (lapsed >= 1 && sessions == 0 && r["locked_files"] == 0)
            .then_some(())
            .ok_or_else(|| {
                std::io::Error::other(format!("lapsed={lapsed} sessions={sessions} {r}"))
            })
    });
    let r = c.node(1).status("replication").unwrap();
    assert_eq!(r["open_sessions"], 0, "{r:#}");
    assert_eq!(
        std::fs::read(c.node(1).backing().join("f")).unwrap(),
        b"before-lapse\n"
    );

    c.node(2).signal(libc::SIGCONT);
    c.node(3).signal(libc::SIGCONT);
    in_sync(&c, 1);
    in_sync(&c, 2);
    in_sync(&c, 3);
    wait_same_tree(&c, 1, 2);
    wait_same_tree(&c, 1, 3);
    for id in 1..=3u16 {
        assert_eq!(
            std::fs::read(c.node(id).backing().join("f")).unwrap(),
            b"before-lapse\n",
            "node {id} missing bytes written before the lapse"
        );
    }
}

/// Every entry of a backing tree (but the hidden `.syncfs`): type, mode,
/// size, content or target, and `user.*` xattrs.
fn tree(root: &std::path::Path) -> std::collections::BTreeMap<String, String> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let mut out = std::collections::BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for e in entries.flatten() {
            let p = e.path();
            let rel = p.strip_prefix(root).unwrap().display().to_string();
            if rel == ".syncfs" {
                continue;
            }
            // Replication may be renaming or removing it right now; the
            // caller compares again.
            let Ok(md) = std::fs::symlink_metadata(&p) else {
                continue;
            };
            let mut xattrs = Vec::new();
            let mut buf = vec![0u8; 65536];
            if let Ok(n) = rustix::fs::llistxattr(&p, &mut buf[..]) {
                for name in buf[..n]
                    .split(|b| *b == 0)
                    .filter(|n| n.starts_with(b"user."))
                {
                    let name = <std::ffi::OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(name);
                    let mut v = vec![0u8; 65536];
                    let len = rustix::fs::lgetxattr(&p, name, &mut v[..]).unwrap_or(0);
                    xattrs.push(format!("{name:?}={:?}", &v[..len]));
                }
            }
            let what = if md.is_dir() {
                stack.push(p.clone());
                "dir".to_string()
            } else if md.file_type().is_symlink() {
                format!("link->{:?}", std::fs::read_link(&p).ok())
            } else if md.is_file() {
                let data = std::fs::read(&p).unwrap_or_default();
                format!("file {} {:x}", data.len(), md5ish(&data))
            } else {
                format!("special {:o}", md.mode() & libc::S_IFMT)
            };
            out.insert(
                rel,
                format!(
                    "{what} mode {:o} nlink {} {}",
                    md.permissions().mode() & 0o7777,
                    if md.is_dir() { 0 } else { md.nlink() },
                    xattrs.join(",")
                ),
            );
        }
    }
    out
}

fn md5ish(data: &[u8]) -> u64 {
    // FNV-1a: enough to tell contents apart in a test.
    data.iter().fold(0xcbf29ce484222325u64, |h, b| {
        (h ^ *b as u64).wrapping_mul(0x100000001b3)
    })
}

/// Waits until the backing trees of mount nodes `a` and `b` match.
fn wait_same_tree(c: &Cluster, a: u16, b: u16) {
    let (ra, rb) = (
        c.nodes[a as usize - 1].backing(),
        c.nodes[b as usize - 1].backing(),
    );
    let t = Instant::now();
    loop {
        let (ta, tb) = (tree(&ra), tree(&rb));
        if ta == tb {
            return;
        }
        if t.elapsed() > Duration::from_secs(20) {
            let diff: Vec<_> = ta
                .iter()
                .filter(|(k, v)| tb.get(*k) != Some(v))
                .map(|(k, v)| format!("{k}: {v} vs {:?}", tb.get(k)))
                .chain(
                    tb.keys()
                        .filter(|k| !ta.contains_key(*k))
                        .map(|k| format!("{k}: only on {b}")),
                )
                .collect();
            panic!("nodes {a} and {b} differ:\n{}", diff.join("\n"));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn in_sync(c: &Cluster, n: u16) -> Value {
    let node = &c.nodes[n as usize - 1];
    let t = Instant::now();
    loop {
        let r = node.status("replication").unwrap();
        if r["in_sync"] == true {
            return r;
        }
        assert!(
            t.elapsed() < Duration::from_secs(20),
            "node {n} not in sync: {r:#}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn replicates_changes_between_mounts() {
    require_fuse!();
    use std::os::unix::fs::{FileExt, PermissionsExt};
    use Kind::{Daemon, Mount};
    const B: usize = 64 * 1024;
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m1 = c.node(1).mnt();
    let m2 = c.node(2).mnt();
    // The tree starts equal (pre-existing files are adopted by path).
    wait_same_tree(&c, 1, 2);

    std::fs::create_dir(m1.join("d")).unwrap();
    let big: Vec<u8> = (0..3 * B + 100).map(|i| (i % 251) as u8).collect();
    std::fs::write(m1.join("d/big"), &big).unwrap();
    std::os::unix::fs::symlink("big", m1.join("d/sym")).unwrap();
    std::fs::hard_link(m1.join("d/big"), m1.join("hard")).unwrap();
    std::fs::set_permissions(m1.join("d/big"), std::fs::Permissions::from_mode(0o640)).unwrap();
    let xattrs = rustix::fs::setxattr(
        m1.join("d/big"),
        "user.k",
        b"v",
        rustix::fs::XattrFlags::empty(),
    )
    .is_ok();
    let f = open_rw(&m1.join("f")).unwrap();
    f.write_all_at(b"changed", 2).unwrap();
    drop(f);
    std::fs::write(m1.join("gone"), b"x").unwrap();
    std::fs::remove_file(m1.join("gone")).unwrap();
    std::fs::rename(m1.join("d/sym"), m1.join("sym2")).unwrap();
    wait_same_tree(&c, 1, 2);
    assert_eq!(std::fs::read(m2.join("d/big")).unwrap(), big);
    assert_eq!(std::fs::read(m2.join("f")).unwrap(), b"inchanged");
    if xattrs {
        let mut v = [0u8; 16];
        let n = rustix::fs::getxattr(m2.join("d/big"), "user.k", &mut v[..]).unwrap();
        assert_eq!(&v[..n], b"v");
    }
    let r = in_sync(&c, 1);
    assert!(
        r["counters"]["entries_made"].as_u64().unwrap() >= 8,
        "{r:#}"
    );
    let r2 = c.node(2).status("replication").unwrap();
    assert!(
        r2["counters"]["blocks_received"].as_u64().unwrap() >= 4,
        "{r2:#}"
    );

    // Only changed blocks travel: one byte in the middle of block 1.
    let before = r2["counters"]["blocks_received"].as_u64().unwrap();
    let f = open_rw(&m2.join("d/big")).unwrap();
    f.write_all_at(b"Z", B as u64 + 5).unwrap();
    f.set_len((2 * B) as u64).unwrap();
    drop(f);
    wait_same_tree(&c, 1, 2);
    let r1 = in_sync(&c, 1);
    assert_eq!(
        r1["counters"]["blocks_received"].as_u64().unwrap(),
        1,
        "{r1:#}"
    );
    let r2 = in_sync(&c, 2);
    assert_eq!(r2["counters"]["blocks_received"].as_u64().unwrap(), before);

    // A renamed file keeps its version: writing it again needs no
    // freshness wait.
    std::fs::write(m1.join("r1"), b"one").unwrap();
    std::fs::rename(m1.join("r1"), m1.join("r2")).unwrap();
    std::fs::write(m1.join("r2"), b"two").unwrap();
    wait_same_tree(&c, 1, 2);
    let r1 = in_sync(&c, 1);
    assert_eq!(r1["counters"]["fresh_waits"], 0, "{r1:#}");
    assert_eq!(std::fs::read(m2.join("r2")).unwrap(), b"two");

    // The daemon keeps the version table across a restart (its status
    // file is rewritten every 5 heartbeats).
    let files =
        |c: &mut Cluster| c.node(3).status("replication").unwrap()["versions"]["files"].clone();
    let want = c.node(1).status("replication").unwrap()["versions"]["files"].clone();
    assert!(want.as_u64().unwrap() >= 2, "{want}");
    wait_until("daemon has every version", || files(&mut c) == want);
    c.node(3).stop();
    c.node(3).start();
    assert_eq!(files(&mut c), want);
}

/// Writes, truncates and allocations through a handle whose file was
/// deleted meanwhile (unlinked, or replaced by a rename) have nothing to
/// replicate: they are counted, not warned about (#10).
#[test]
fn changes_to_a_deleted_open_file_are_not_warnings() {
    require_fuse!();
    use std::io::Write;
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    let m1 = c.node(1).mnt();
    let m2 = c.node(2).mnt();

    // Unlinked while open.
    let mut f = std::fs::File::create(m1.join("gone")).unwrap();
    f.write_all(b"before\n").unwrap();
    std::fs::remove_file(m1.join("gone")).unwrap();
    f.write_all(b"after the unlink\n").unwrap();
    f.set_len(3).unwrap();
    drop(f);

    // Replaced by a rename while open.
    std::fs::write(m1.join("old"), b"old\n").unwrap();
    std::fs::write(m1.join("new"), b"new\n").unwrap();
    let mut f = open_rw(&m1.join("old")).unwrap();
    std::fs::rename(m1.join("new"), m1.join("old")).unwrap();
    f.write_all(b"after the rename\n").unwrap();
    drop(f);

    c.converge("end");
    wait_same_tree(&c, 1, 2);
    assert!(!m2.join("gone").exists());
    assert_eq!(std::fs::read(m2.join("old")).unwrap(), b"new\n");
    let log = std::fs::read_to_string(c.node(1).dir.join("log")).unwrap();
    let warned: Vec<_> = log
        .lines()
        .filter(|l| l.contains("cannot record"))
        .collect();
    assert!(warned.is_empty(), "{warned:#?}");
    let counters = c.node(1).status("replication").unwrap()["counters"].clone();
    assert!(
        counters["deleted_changes"].as_u64().unwrap_or(0) >= 3,
        "{counters}"
    );
    assert_eq!(counters["unrecorded_changes"], 0, "{counters}");
}

/// A rename is journaled, and the index moved, before its syscall. While
/// it waits there, the origin must still serve the moved file's bytes from
/// its old path: a peer that pulls them meanwhile would otherwise get the
/// file that is still at the new path (#73).
#[test]
fn pull_during_a_rename_before_its_syscall_gets_the_moved_file() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Daemon],
        &[
            "--lock-lease-timeout",
            "1s",
            "--lock-wait",
            "5s",
            "--freshness-timeout",
            "2s",
        ],
    );
    let hold_rename = c.node(1).dir.join("hold-rename");
    let hold_apply = c.node(2).dir.join("hold-apply");
    c.node(1).env.push((
        "SYNCFS_TEST_HOLD_RENAME".into(),
        hold_rename.display().to_string(),
    ));
    c.node(2).env.push((
        "SYNCFS_TEST_HOLD_APPLY".into(),
        hold_apply.display().to_string(),
    ));
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let m1 = c.node(1).mnt();

    // Node 2 receives node 1's entries but does not apply them yet.
    std::fs::write(&hold_apply, b"").unwrap();
    std::fs::write(m1.join("old"), b"old\n").unwrap();
    std::fs::write(m1.join("new"), b"new\n").unwrap();
    let f = open_rw(&m1.join("old")).unwrap();

    // Rename `new` over `old`, held between its journal entry and syscall.
    std::fs::write(&hold_rename, b"").unwrap();
    let (from, to) = (m1.join("new"), m1.join("old"));
    let rename = std::thread::spawn(move || std::fs::rename(from, to));
    let b1 = c.node(1).backing();
    eventually("rename journaled, not yet done", || {
        (b1.join("new").exists() && std::fs::read(b1.join("old")).ok().as_deref() == Some(b"old\n"))
            .then_some(())
            .ok_or_else(|| std::io::Error::other("not held"))
    });
    std::thread::sleep(Duration::from_millis(300));

    // Node 2 applies everything, the Data of `new` included, in the window.
    std::fs::remove_file(&hold_apply).unwrap();
    let b2 = c.node(2).backing();
    eventually("node 2 applied the rename", || {
        (!b2.join("new").exists() && b2.join("old").exists())
            .then_some(())
            .ok_or_else(|| std::io::Error::other("not yet"))
    });
    // Node 2 may have created `old` empty before its Data arrives, and
    // `new` does not exist there until its Create is applied, so wait for
    // the content (bounded) instead of for the names.
    let t = Instant::now();
    let mut during = std::fs::read(b2.join("old")).unwrap_or_default();
    while during != b"new\n" && t.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(20));
        during = std::fs::read(b2.join("old")).unwrap_or_default();
    }

    std::fs::remove_file(&hold_rename).unwrap();
    rename.join().unwrap().unwrap();
    drop(f);
    assert_eq!(during, b"new\n", "node 2 pulled the wrong file's bytes");
    c.converge("end");
    wait_same_tree(&c, 1, 2);
    assert_eq!(
        std::fs::read(c.node(2).mnt().join("old")).unwrap(),
        b"new\n"
    );
}

#[test]
fn pre_existing_hard_links_stay_one_file() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster_with(&[Mount, Mount, Daemon], "5s", |b| {
        std::fs::create_dir(b.join("d")).unwrap();
        std::fs::write(b.join("d/x"), b"initial\n").unwrap();
        std::fs::hard_link(b.join("d/x"), b.join("y")).unwrap();
    });
    wait_same_tree(&c, 1, 2);
    std::fs::write(c.node(1).mnt().join("y"), b"through one link\n").unwrap();
    wait_same_tree(&c, 1, 2);
    let b2 = c.node(2).backing();
    assert_eq!(
        std::fs::read(b2.join("d/x")).unwrap(),
        b"through one link\n"
    );
    use std::os::unix::fs::MetadataExt;
    assert_eq!(std::fs::metadata(b2.join("y")).unwrap().nlink(), 2);
    let r = in_sync(&c, 1);
    assert_eq!(r["counters"]["apply_errors"], 0, "{r:#}");
}

#[test]
fn stale_copy_is_brought_up_to_date_when_locked() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Daemon],
        &[
            "--lock-lease-timeout",
            "1s",
            "--lock-wait",
            "5s",
            "--freshness-timeout",
            "2s",
        ],
    );
    for n in &c.nodes {
        std::fs::write(n.backing().join("f"), b"initial\n").unwrap();
    }
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));

    // Node 2 misses a write; when it locks the file again, it first
    // fetches the newest version (by journal or by the freshness check).
    c.node(2).stop();
    std::fs::write(c.node(1).mnt().join("f"), b"version two\n").unwrap();
    c.node(2).start();
    c.converge("node 2 back");
    let m2 = c.node(2).mnt();
    let f = eventually("lock on node 2", || open_rw(&m2.join("f")));
    assert_eq!(std::fs::read(m2.join("f")).unwrap(), b"version two\n");
    drop(f);

    // Now node 1 writes and goes away before node 2 can pull: node 2
    // waits freshness_timeout for it, then continues from its own copy
    // (the newest copy a majority has).
    c.node(2).signal(libc::SIGSTOP);
    std::fs::write(c.node(1).mnt().join("f"), b"version three\n").unwrap();
    c.node(1).kill();
    c.node(2).signal(libc::SIGCONT);
    let t = Instant::now();
    let f = eventually("lock on node 2 without node 1", || open_rw(&m2.join("f")));
    let waited = t.elapsed();
    drop(f);
    let r = c.node(2).status("replication").unwrap();
    let pulled = std::fs::read(m2.join("f")).unwrap();
    if pulled == b"version three\n" {
        // The journal entry got through before the kill.
        eprintln!("node 2 had the write already: {r:#}");
    } else {
        assert_eq!(pulled, b"version two\n");
        assert!(waited >= Duration::from_secs(2), "{waited:?}");
        assert!(
            r["counters"]["fresh_fallbacks"].as_u64().unwrap() >= 1,
            "{r:#}"
        );
    }
}

#[test]
fn crash_while_writing_resends_after_restart() {
    require_fuse!();
    use std::os::unix::fs::FileExt;
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m1 = c.node(1).mnt();
    let f = open_rw(&m1.join("f")).unwrap();
    let data = vec![7u8; 200_000];
    f.write_all_at(&data, 0).unwrap();
    // Killed with the file open: its changes may not be journaled.
    c.node(1).kill();
    drop(f);
    c.node(1).start();
    c.converge("node 1 back");
    let r = c.node(1).status("replication").unwrap();
    assert_eq!(r["unclean_start"], true, "{r:#}");
    wait_same_tree(&c, 1, 2);
    assert_eq!(std::fs::read(c.node(2).backing().join("f")).unwrap(), data);
    let r = in_sync(&c, 1);
    assert_eq!(r["suspects"], 0, "{r:#}");
    // A clean stop after that is recorded as clean.
    c.node(1).stop();
    c.node(1).start();
    let r = c.node(1).status("replication").unwrap();
    assert_eq!(r["unclean_start"], false, "{r:#}");
}

/// A killed node can come back with a file still in the index but empty on
/// disk. The peer has the bytes. A path-only comparison reports nothing to
/// restore and the node stays in sync with the empty file (issue #2).
#[test]
fn restarted_node_repairs_an_empty_file_a_peer_still_has() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let body = b"content that must survive\n";
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    std::fs::write(c.node(1).mnt().join("f"), body).unwrap();
    let b2 = c.node(2).backing();
    wait_for("node 2 has the write", || {
        (std::fs::read(b2.join("f")).ok().as_deref() == Some(&body[..])).then_some(())
    });
    c.node(2).kill();
    // Crash window: the path is still there, the bytes are not.
    std::fs::write(b2.join("f"), b"").unwrap();
    c.node(2).start();
    c.converge("node 2 back");
    wait_for("node 2 restored the content", || {
        (std::fs::read(c.node(2).backing().join("f")).ok().as_deref() == Some(&body[..]))
            .then_some(())
    });
    let r = in_sync(&c, 2);
    assert_eq!(r["in_sync"], true, "{r:#}");
}

/// Node 3 is behind. The origin journals a write, a peer has the bytes, then
/// the origin's backing file is gone so a pull from the origin returns
/// found=false. Applying that as "gone; a later entry will say" leaves node 3
/// empty and in sync (issue #2).
#[test]
fn data_gone_at_the_origin_is_fetched_from_another_peer() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Mount, Daemon],
        &[
            "--lock-lease-timeout",
            "1s",
            "--lock-wait",
            "5s",
            "--freshness-timeout",
            "2s",
        ],
    );
    let gate = c.node(3).dir.join("hold-apply");
    c.node(3)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), gate.display().to_string()));
    for n in &c.nodes {
        if n.kind == Kind::Mount {
            std::fs::write(n.backing().join("f"), b"initial\n").unwrap();
        }
    }
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    // A first change lets node 3 pass start-up rejoin before the hold.
    std::fs::write(c.node(1).mnt().join("ready"), b"1").unwrap();
    wait_for("node 3 has ready", || {
        c.node(3).backing().join("ready").exists().then_some(())
    });
    std::fs::write(&gate, b"1").unwrap();
    let body = b"bytes still on a peer\n";
    std::fs::write(c.node(1).mnt().join("f"), body).unwrap();
    let b2 = c.node(2).backing();
    wait_for("node 2 has the write", || {
        (std::fs::read(b2.join("f")).ok().as_deref() == Some(&body[..])).then_some(())
    });
    // Origin index still names the file, but a pull finds nothing there.
    std::fs::remove_file(c.node(1).backing().join("f")).unwrap();
    std::fs::remove_file(&gate).unwrap();
    wait_for("node 3 fetched the content from a peer", || {
        (std::fs::read(c.node(3).backing().join("f")).ok().as_deref() == Some(&body[..]))
            .then_some(())
    });
    let r = in_sync(&c, 3);
    assert_eq!(r["in_sync"], true, "{r:#}");
}

/// The origin writes a file, then replaces it by renaming another file
/// over the path, which drops the old FileId's last link and leaves the
/// origin without those bytes. A peer still holding the earlier Data
/// must not stall on `found: false` (issue #2, path replace).
#[test]
fn data_replaced_by_rename_over_does_not_stall_a_peer() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Mount, Daemon],
        &[
            "--lock-lease-timeout",
            "1s",
            "--lock-wait",
            "5s",
            "--freshness-timeout",
            "2s",
        ],
    );
    let gate = c.node(3).dir.join("hold-apply");
    c.node(3)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), gate.display().to_string()));
    for n in &c.nodes {
        if n.kind == Kind::Mount {
            std::fs::write(n.backing().join("f"), b"initial\n").unwrap();
        }
    }
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    std::fs::write(c.node(1).mnt().join("ready"), b"1").unwrap();
    wait_for("node 3 has ready", || {
        c.node(3).backing().join("ready").exists().then_some(())
    });
    std::fs::write(&gate, b"1").unwrap();
    let old = b"bytes that will be replaced\n";
    std::fs::write(c.node(1).mnt().join("f"), old).unwrap();
    let b2 = c.node(2).backing();
    wait_for("node 2 has the first write", || {
        (std::fs::read(b2.join("f")).ok().as_deref() == Some(&old[..])).then_some(())
    });
    let new = b"replacement content\n";
    std::fs::write(c.node(1).mnt().join("g"), new).unwrap();
    std::fs::rename(c.node(1).mnt().join("g"), c.node(1).mnt().join("f")).unwrap();
    wait_for("node 2 has the replacement", || {
        (std::fs::read(b2.join("f")).ok().as_deref() == Some(&new[..]) && !b2.join("g").exists())
            .then_some(())
    });
    std::fs::remove_file(&gate).unwrap();
    wait_for("node 3 applied the replacement without stalling", || {
        (std::fs::read(c.node(3).backing().join("f")).ok().as_deref() == Some(&new[..])
            && !c.node(3).backing().join("g").exists())
        .then_some(())
    });
    let r = in_sync(&c, 3);
    assert_eq!(r["in_sync"], true, "{r:#}");
    let log = std::fs::read_to_string(c.node(3).dir.join("log")).unwrap_or_default();
    assert!(
        !log.contains("no connected node has version"),
        "peer stalled on the replaced Data:\n{log}"
    );
}

/// Renaming over one of two hard links must not tombstone the FileId:
/// the remaining link still has the bytes, and a peer can fetch them.
#[test]
fn rename_over_one_hard_link_keeps_the_other() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Mount, Daemon],
        &[
            "--lock-lease-timeout",
            "1s",
            "--lock-wait",
            "5s",
            "--freshness-timeout",
            "2s",
        ],
    );
    let gate = c.node(3).dir.join("hold-apply");
    c.node(3)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), gate.display().to_string()));
    for n in &c.nodes {
        if n.kind == Kind::Mount {
            std::fs::write(n.backing().join("f"), b"initial\n").unwrap();
        }
    }
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    std::fs::write(c.node(1).mnt().join("ready"), b"1").unwrap();
    wait_for("node 3 has ready", || {
        c.node(3).backing().join("ready").exists().then_some(())
    });
    std::fs::write(&gate, b"1").unwrap();
    let old = b"kept on the other link\n";
    std::fs::write(c.node(1).mnt().join("f"), old).unwrap();
    std::fs::hard_link(c.node(1).mnt().join("f"), c.node(1).mnt().join("h")).unwrap();
    let b2 = c.node(2).backing();
    wait_for("node 2 has the file and the hard link", || {
        (std::fs::read(b2.join("f")).ok().as_deref() == Some(&old[..])
            && std::fs::read(b2.join("h")).ok().as_deref() == Some(&old[..]))
        .then_some(())
    });
    let new = b"replacement at f\n";
    std::fs::write(c.node(1).mnt().join("g"), new).unwrap();
    std::fs::rename(c.node(1).mnt().join("g"), c.node(1).mnt().join("f")).unwrap();
    wait_for("node 2 has f replaced and h unchanged", || {
        (std::fs::read(b2.join("f")).ok().as_deref() == Some(&new[..])
            && std::fs::read(b2.join("h")).ok().as_deref() == Some(&old[..]))
        .then_some(())
    });
    std::fs::remove_file(&gate).unwrap();
    wait_for("node 3 has f replaced and h unchanged", || {
        (std::fs::read(c.node(3).backing().join("f")).ok().as_deref() == Some(&new[..])
            && std::fs::read(c.node(3).backing().join("h")).ok().as_deref() == Some(&old[..]))
        .then_some(())
    });
    let r = in_sync(&c, 3);
    assert_eq!(r["in_sync"], true, "{r:#}");
    let log = std::fs::read_to_string(c.node(3).dir.join("log")).unwrap_or_default();
    assert!(
        !log.contains("no connected node has version"),
        "peer stalled fetching Data still present on a remaining link:\n{log}"
    );
}

/// RENAME_EXCHANGE swaps two paths and drops neither FileId, so a peer
/// applying earlier Data can still fetch the bytes from the origin.
#[test]
fn rename_exchange_does_not_drop_either_file() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Mount, Daemon],
        &[
            "--lock-lease-timeout",
            "1s",
            "--lock-wait",
            "5s",
            "--freshness-timeout",
            "2s",
        ],
    );
    let gate = c.node(3).dir.join("hold-apply");
    c.node(3)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), gate.display().to_string()));
    for n in &c.nodes {
        if n.kind == Kind::Mount {
            std::fs::write(n.backing().join("f"), b"initial-f\n").unwrap();
            std::fs::write(n.backing().join("g"), b"initial-g\n").unwrap();
        }
    }
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    std::fs::write(c.node(1).mnt().join("ready"), b"1").unwrap();
    wait_for("node 3 has ready", || {
        c.node(3).backing().join("ready").exists().then_some(())
    });
    std::fs::write(&gate, b"1").unwrap();
    let a = b"content of f\n";
    let b = b"content of g\n";
    std::fs::write(c.node(1).mnt().join("f"), a).unwrap();
    std::fs::write(c.node(1).mnt().join("g"), b).unwrap();
    let b2 = c.node(2).backing();
    wait_for("node 2 has both writes", || {
        (std::fs::read(b2.join("f")).ok().as_deref() == Some(&a[..])
            && std::fs::read(b2.join("g")).ok().as_deref() == Some(&b[..]))
        .then_some(())
    });
    rename_exchange(&c.node(1).mnt().join("f"), &c.node(1).mnt().join("g"));
    wait_for("node 2 has the swap", || {
        (std::fs::read(b2.join("f")).ok().as_deref() == Some(&b[..])
            && std::fs::read(b2.join("g")).ok().as_deref() == Some(&a[..]))
        .then_some(())
    });
    std::fs::remove_file(&gate).unwrap();
    wait_for("node 3 has the swap", || {
        (std::fs::read(c.node(3).backing().join("f")).ok().as_deref() == Some(&b[..])
            && std::fs::read(c.node(3).backing().join("g")).ok().as_deref() == Some(&a[..]))
        .then_some(())
    });
    let r = in_sync(&c, 3);
    assert_eq!(r["in_sync"], true, "{r:#}");
    let log = std::fs::read_to_string(c.node(3).dir.join("log")).unwrap_or_default();
    assert!(
        !log.contains("no connected node has version"),
        "peer stalled after RENAME_EXCHANGE:\n{log}"
    );
}

/// A session-final Data entry must make the whole file match the origin
/// (issue #2). Dirty-block apply of a later session leaves blocks the
/// origin did not rewrite; a stale or torn prefix would be recorded as
/// the new version if the final entry were not verified or copied whole.
#[test]
fn session_final_data_repairs_stale_blocks_dirty_pull_would_miss() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Mount, Daemon],
        &[
            "--lock-lease-timeout",
            "1s",
            "--lock-wait",
            "5s",
            "--freshness-timeout",
            "2s",
            "--block-size",
            "4K",
        ],
    );
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let block = 4096usize;
    let first = vec![0xa5u8; block * 2];
    std::fs::write(c.node(1).mnt().join("f"), &first).unwrap();
    wait_for("every node has the two-block file", || {
        [1u16, 2, 3]
            .iter()
            .all(|n| {
                std::fs::read(c.node(*n).backing().join("f"))
                    .ok()
                    .as_deref()
                    == Some(first.as_slice())
            })
            .then_some(())
    });
    // Corrupt a block the next write will not touch.
    let mut torn = first.clone();
    torn[..16].copy_from_slice(&[0x11u8; 16]);
    std::fs::write(c.node(3).backing().join("f"), &torn).unwrap();
    let mut second = first.clone();
    second.extend(std::iter::repeat_n(0x5au8, block));
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(c.node(1).mnt().join("f"))
            .unwrap();
        f.write_all(&second[block * 2..]).unwrap();
        f.sync_all().unwrap();
    }
    wait_for("node 2 has the appended file intact", || {
        (std::fs::read(c.node(2).backing().join("f")).ok().as_deref() == Some(second.as_slice()))
            .then_some(())
    });
    wait_for(
        "node 3 copied the whole file, not only the new block",
        || {
            (std::fs::read(c.node(3).backing().join("f")).ok().as_deref()
                == Some(second.as_slice()))
            .then_some(())
        },
    );
    for id in [1u16, 2, 3] {
        let r = in_sync(&c, id);
        assert_eq!(r["in_sync"], true, "node {id}: {r:#}");
    }
}

/// A change reaches whose origin went away before it could send it:
/// a third mount forwards it, ordered and once.
#[test]
fn changes_are_forwarded_when_the_origin_is_down() {
    require_fuse!();
    let mut c = lock_cluster(&[Kind::Mount, Kind::Mount, Kind::Mount], "5s", &["f"]);
    c.node(3).signal(libc::SIGSTOP);
    let m1 = c.node(1).mnt();
    std::fs::write(m1.join("f"), b"one\n").unwrap();
    std::fs::write(m1.join("g"), b"two\n").unwrap();
    let b2 = c.node(2).backing();
    wait_for("node 2 has both changes", || {
        (std::fs::read(b2.join("f")).ok()? == b"one\n"
            && std::fs::read(b2.join("g")).ok()? == b"two\n")
            .then_some(())
    });
    c.node(1).kill();
    c.node(3).signal(libc::SIGCONT);
    let b3 = c.node(3).backing();
    let t = Instant::now();
    while std::fs::read(b3.join("f")).ok().as_deref() != Some(b"one\n")
        || std::fs::read(b3.join("g")).ok().as_deref() != Some(b"two\n")
    {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "node 3 lacks the changes: {:?} {:?}\n{:#}\n{:#}\n{}",
            std::fs::read(b3.join("f")).map(String::from_utf8),
            std::fs::read(b3.join("g")).map(String::from_utf8),
            c.node(3).status("replication").unwrap(),
            c.node(2).status("replication").unwrap(),
            std::fs::read_to_string(c.node(3).dir.join("log")).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let r = c.node(3).status("replication").unwrap();
    assert!(
        r["counters"]["entries_relayed"].as_u64().unwrap() >= 1,
        "{r:#}"
    );
    let r2 = c.node(2).status("replication").unwrap();
    assert!(
        r2["counters"]["entries_forwarded"].as_u64().unwrap() >= 1,
        "{r2:#}"
    );
    // Node 3 is writable without waiting for node 1.
    let t = Instant::now();
    std::fs::write(c.node(3).mnt().join("f"), b"three\n").unwrap();
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    // Node 1 comes back, takes the newer write, and has nothing left to
    // send.
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 3);
    wait_same_tree(&c, 2, 3);
    let r = in_sync(&c, 1);
    assert_eq!(r["suspects"], 0, "{r:#}");
    in_sync(&c, 3);
}

/// A node's change that a peer wrote over without having it (after the
/// freshness fallback) is kept as a conflict copy when the node returns.
#[test]
fn diverged_change_is_kept_as_a_conflict_copy() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    // Node 1 writes while node 2 is frozen, and dies before node 2 gets it.
    c.node(2).signal(libc::SIGSTOP);
    std::fs::write(c.node(1).mnt().join("f"), b"from node 1\n").unwrap();
    std::thread::sleep(Duration::from_millis(500));
    c.node(1).kill();
    c.node(2).signal(libc::SIGCONT);
    // Node 2 falls back to its own copy after freshness_timeout and writes.
    let m2 = c.node(2).mnt();
    eventually("write on node 2", || {
        std::fs::write(m2.join("f"), b"from node 2\n")
    });
    // Node 1 comes back: its change is kept aside, node 2's wins.
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
    let names: Vec<String> = std::fs::read_dir(c.node(1).backing())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("f.syncfs-conflict-1-"))
        .collect();
    assert_eq!(names.len(), 1, "{names:?}");
    let b1 = c.node(1).backing();
    assert_eq!(std::fs::read(b1.join(&names[0])).unwrap(), b"from node 1\n");
    assert_eq!(std::fs::read(b1.join("f")).unwrap(), b"from node 2\n");
    let b2 = c.node(2).backing();
    assert_eq!(std::fs::read(b2.join(&names[0])).unwrap(), b"from node 1\n");
    assert_eq!(c.node(1).status("stats").unwrap()["conflict_copies"], 1);
    assert_eq!(c.node(2).status("stats").unwrap()["conflict_copies"], 0);
    let r = in_sync(&c, 1);
    assert_eq!(r["counters"]["conflict_copies"], 1, "{r:#}");
    in_sync(&c, 2);
}

/// Taking a lock without the previous holder's changes (the handoff or
/// freshness fallback) is in the lock audit log, which the soak test uses to
/// excuse reads that miss those changes (#5).
#[test]
fn lock_fallbacks_are_in_the_lock_log() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let log = c.node(2).dir.join("locks.log");
    c.node(2).stop();
    c.node(2)
        .env
        .push(("SYNCFS_TEST_LOCK_LOG".into(), log.display().to_string()));
    c.node(2).start();
    c.converge("node 2 back");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    // Node 1 writes while node 2 is frozen, and dies before node 2 gets it.
    c.node(2).signal(libc::SIGSTOP);
    std::fs::write(c.node(1).mnt().join("f"), b"from node 1\n").unwrap();
    std::thread::sleep(Duration::from_millis(500));
    c.node(1).kill();
    c.node(2).signal(libc::SIGCONT);
    let m2 = c.node(2).mnt();
    let f = eventually("lock on node 2 without node 1", || open_rw(&m2.join("f")));
    let read = std::fs::read(m2.join("f")).unwrap();
    drop(f);
    let text = std::fs::read_to_string(&log).unwrap();
    let fell_back: Vec<&str> = text.lines().filter(|l| l.starts_with("F\t")).collect();
    if read == b"from node 1\n" {
        // The entry got through before node 2 froze.
        eprintln!("node 2 had the write already: {fell_back:?}");
        return;
    }
    assert_eq!(read, b"initial\n");
    assert!(
        fell_back.iter().any(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            f[1] == "2" && f[3].split(',').any(|o| o == "1") && f[6] == "/f"
        }),
        "no fallback without node 1 on /f in {text}"
    );
}

/// Removing a file leaves a versioned tombstone: a node with a stale copy
/// cannot write it back to life unless the remover is unreachable; a write
/// made after the fallback wins over the remove when the remover returns.
#[test]
fn removes_leave_tombstones() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f", "g"]);
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    // Node 2 has a stale copy when it opens f: ENOENT, never a write.
    c.node(2).signal(libc::SIGSTOP);
    std::fs::remove_file(m1.join("f")).unwrap();
    c.node(2).signal(libc::SIGCONT);
    let r = open_rw(&m2.join("f"));
    assert_eq!(errno(r), Some(libc::ENOENT));
    wait_same_tree(&c, 1, 2);
    assert!(!c.node(2).backing().join("f").exists());

    // Node 1 removes g and dies before node 2 hears of it; node 2 falls
    // back and writes g: when node 1 returns, the write wins.
    c.node(2).signal(libc::SIGSTOP);
    std::fs::remove_file(m1.join("g")).unwrap();
    std::thread::sleep(Duration::from_millis(500));
    c.node(1).kill();
    c.node(2).signal(libc::SIGCONT);
    eventually("write on node 2", || {
        std::fs::write(m2.join("g"), b"written after\n")
    });
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
    assert_eq!(
        std::fs::read(c.node(1).backing().join("g")).ok(),
        Some(b"written after\n".to_vec()),
        "{}\n{}",
        std::fs::read_to_string(c.node(1).dir.join("log")).unwrap_or_default(),
        std::fs::read_to_string(c.node(2).dir.join("log")).unwrap_or_default()
    );
    in_sync(&c, 1);
    in_sync(&c, 2);
}

/// Contents of the regular files under `root` (skipping `.syncfs`), by path.
fn contents(root: &std::path::Path) -> std::collections::BTreeMap<String, String> {
    let mut out = std::collections::BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for e in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let p = e.path();
            let rel = p.strip_prefix(root).unwrap().display().to_string();
            if rel == ".syncfs" {
                continue;
            }
            if p.is_dir() {
                stack.push(p);
            } else if let Ok(d) = std::fs::read(&p) {
                out.insert(rel, String::from_utf8_lossy(&d).into_owned());
            }
        }
    }
    out
}

/// A lock cluster (mounts 1 and 2, daemon 3) whose node 2 holds peer
/// journal entries unapplied while the returned gate file exists, and
/// refuses creates and renames after a handoff gap for `gap_timeout`.
fn gap_cluster(gap_timeout: &str) -> (Cluster, PathBuf) {
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let gate = c.node(2).dir.join("hold-apply");
    c.node(2).stop();
    c.node(2).args.push("--handoff-gap-timeout".into());
    c.node(2).args.push(gap_timeout.into());
    c.node(2)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), gate.display().to_string()));
    c.node(2).start();
    c.converge("node 2 back");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    (c, gate)
}

/// Issue #42 (soak 0x3, `f3`): node 1 renames `f` onto `g` and dies before
/// node 2 applies it; node 2's lock on `g` goes ahead without node 1's
/// entries (handoff gap). A create of `g` then fails with EBUSY, or node
/// 1's rename would later replace the new file with no conflict copy. The
/// refusal lasts until the entries arrive.
#[test]
fn handoff_gap_create_at_a_peers_rename_target_is_not_lost() {
    require_fuse!();
    let (mut c, gate) = gap_cluster("60s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    // Node 2 receives node 1's rename but does not apply it; node 1 dies.
    std::fs::write(&gate, b"1").unwrap();
    std::fs::rename(m1.join("f"), m1.join("g")).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    c.node(1).kill();
    let create = |name: &str| {
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(m2.join(name))
    };
    // EBUSY, possibly after a wait while node 1's session is still up.
    let r = create("g");
    assert_eq!(errno(r), Some(libc::EBUSY));
    assert!(!c.node(2).backing().join("g").exists());
    assert!(c.node(2).backing().join("f").exists(), "rename still held");
    // A rename onto the same name is refused too.
    std::fs::write(m2.join("h"), b"h\n").unwrap();
    let r = std::fs::rename(m2.join("h"), m2.join("g"));
    assert_eq!(errno(r), Some(libc::EBUSY));
    // Every acquisition checks again: still refused.
    assert_eq!(errno(create("g")), Some(libc::EBUSY));
    let l = c.node(2).status("locks").unwrap();
    assert_eq!(l["counters"]["handoff_gap_refused"], 3, "{l:#}");

    // Once node 2 applies node 1's rename, `g` is node 1's file and
    // writes to it go through.
    std::fs::remove_file(&gate).unwrap();
    eventually("node 2 applied the rename", || {
        std::fs::read(c.node(2).backing().join("g"))
    });
    std::fs::write(m2.join("g"), b"written after\n").unwrap();
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
    for n in [1, 2] {
        let t = contents(&c.node(n).backing());
        assert_eq!(
            t.get("g").map(String::as_str),
            Some("written after\n"),
            "node {n}: {t:?}"
        );
        assert_eq!(
            t.get("h").map(String::as_str),
            Some("h\n"),
            "node {n}: {t:?}"
        );
        assert!(!t.contains_key("f"), "node {n}: {t:?}");
    }
}

/// Issue #54: creates and renames under a lock taken across a handoff gap
/// fail with EBUSY until `handoff_gap_timeout` has passed since the gap
/// began, then go ahead.
#[test]
fn handoff_gap_create_is_busy_until_the_timeout_then_goes_ahead() {
    require_fuse!();
    let (mut c, gate) = gap_cluster("3s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::write(&gate, b"1").unwrap();
    std::fs::rename(m1.join("f"), m1.join("g")).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    c.node(1).kill();
    let create = || {
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(m2.join("g"))
    };
    assert_eq!(errno(create()), Some(libc::EBUSY));
    let began = Instant::now();
    loop {
        match create() {
            Ok(_) => break,
            Err(e) => {
                assert_eq!(e.raw_os_error(), Some(libc::EBUSY), "{e}");
                assert!(began.elapsed() < Duration::from_secs(10), "still EBUSY");
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let waited = began.elapsed();
    assert!(
        waited >= Duration::from_millis(2500),
        "went ahead after {waited:?}"
    );
    assert!(c.node(2).backing().join("g").exists());
    // Given up on node 1's head: a rename onto `g` (the same gap) goes
    // ahead at once.
    std::fs::write(m2.join("h"), b"h\n").unwrap();
    let t = Instant::now();
    std::fs::rename(m2.join("h"), m2.join("g")).unwrap();
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    let l = c.node(2).status("locks").unwrap();
    assert!(
        l["counters"]["handoff_gap_refused"].as_u64().unwrap() >= 1,
        "{l:#}"
    );
    assert!(
        l["counters"]["handoff_gap_continued"].as_u64().unwrap() >= 1,
        "{l:#}"
    );
    std::fs::remove_file(&gate).unwrap();
}

/// Node 1 does `one` and stops before node 2 applies it (a handoff gap);
/// node 2 does `two` once it goes through (after `handoff_gap_timeout`
/// for creates, links and renames). Then node 2 applies node 1's late
/// entries and node 1 comes back. Returns the cluster once both trees are
/// the same (issue #54).
fn late_entry(
    one: impl Fn(&std::path::Path),
    two: impl Fn(&std::path::Path) -> std::io::Result<()>,
) -> Cluster {
    let (mut c, gate) = gap_cluster("2s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::write(&gate, b"1").unwrap();
    one(&m1);
    std::thread::sleep(Duration::from_millis(300));
    c.node(1).stop();
    eventually("node 2's change after the gap", || two(&m2));
    std::fs::remove_file(&gate).unwrap();
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
    c
}

fn late_rename_onto(make: impl Fn(&std::path::Path) -> std::io::Result<()>) -> Cluster {
    late_entry(
        |m| std::fs::rename(m.join("f"), m.join("g")).unwrap(),
        |m| make(&m.join("g")),
    )
}

/// The single conflict copy of `name` in `t`.
fn conflict_copy<'a>(t: &'a std::collections::BTreeMap<String, String>, name: &str) -> &'a str {
    let copies: Vec<&String> = t
        .keys()
        .filter(|k| k.starts_with(&format!("{name}.syncfs-conflict-")))
        .collect();
    assert_eq!(copies.len(), 1, "{t:?}");
    &t[copies[0]]
}

/// Issue #54: a late rename onto a file its writer never saw (node 2's
/// new `g`, made after the gap timeout) keeps both: the newer (node 2's,
/// written) stays at `g`, node 1's file becomes a conflict copy.
#[test]
fn late_rename_onto_a_new_file_keeps_both() {
    require_fuse!();
    let mut c = late_rename_onto(|g| std::fs::write(g, b"written after\n"));
    for n in [1, 2] {
        let t = contents(&c.node(n).backing());
        assert_eq!(
            t.get("g").map(String::as_str),
            Some("written after\n"),
            "node {n}: {t:?}"
        );
        assert_eq!(conflict_copy(&t, "g"), "initial\n", "node {n}");
        assert!(!t.contains_key("f"), "node {n}: {t:?}");
    }
}

/// Calls `f` until it no longer fails with EBUSY, for at most CONVERGE,
/// and returns the last result.
fn retry_while_busy<T>(mut f: impl FnMut() -> std::io::Result<T>) -> std::io::Result<T> {
    let t = Instant::now();
    loop {
        let r = f();
        if r.as_ref().err().and_then(|e| e.raw_os_error()) != Some(libc::EBUSY)
            || t.elapsed() >= CONVERGE
        {
            return r;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A node that restarts takes changes only once it has caught up with its
/// peers: its mkdir of a directory a peer made meanwhile fails with EEXIST
/// instead of racing the peer's entry.
#[test]
fn restarted_node_catches_up_before_changes() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    c.node(2).stop();
    let m1 = c.node(1).mnt();
    for i in 0..50 {
        std::fs::write(m1.join(format!("f{i}")), format!("{i}\n")).unwrap();
    }
    std::fs::create_dir(m1.join("d")).unwrap();
    c.node(2).start();
    // Issue #81: the restarted node 2 holds its first change until it has
    // caught up, for at most the ~2 s start wait (#67). Node 1 (the lower id, which dials node 2)
    // redials with a backoff of up to about 1.2 s, and catch-up follows.
    // If that passes the start wait, node 2 answers EBUSY while it is
    // still behind: either the rejoin gate refuses (#67), or node 1 is not
    // connected yet and the create is refused for the lock handoff gap
    // (#42). Both are EBUSY by design, and both end once node 2 has
    // caught up, so retry on EBUSY for a bounded time. Then d, made on
    // node 1 meanwhile, must be there: EEXIST.
    let d2 = c.node(2).mnt().join("d");
    let r = retry_while_busy(|| std::fs::create_dir(&d2));
    assert_eq!(errno(r), Some(libc::EEXIST));
    let r = c.node(2).status("replication").unwrap();
    assert_eq!(r["rejoining"], false, "{r:#}");
    wait_same_tree(&c, 1, 2);
}

/// As `restarted_node_catches_up_before_changes`, with node 1's redial of the restarted node 2 delayed past
/// node 2's start wait (issue #81). SYNCFS_TEST_REDIAL_DELAY_MS makes
/// node 1 wait 3 s between redials once its backoff is at the cap, so
/// node 2's first mkdir runs before node 1 is back and is refused with
/// EBUSY. It must still end with EEXIST.
#[test]
fn restarted_node_catches_up_before_changes_with_a_delayed_redial() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    // Node 1 reads the variable at its start, so restart it with it set.
    c.node(1).stop();
    c.node(1)
        .env
        .push(("SYNCFS_TEST_REDIAL_DELAY_MS".into(), "3000".into()));
    c.node(1).start();
    c.converge("node 1 back with the delayed redial");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    c.node(2).stop();
    let m1 = c.node(1).mnt();
    for i in 0..50 {
        std::fs::write(m1.join(format!("f{i}")), format!("{i}\n")).unwrap();
    }
    std::fs::create_dir(m1.join("d")).unwrap();
    c.node(2).start();
    // As in restarted_node_catches_up_before_changes: retry on EBUSY (#81).
    let d2 = c.node(2).mnt().join("d");
    let r = retry_while_busy(|| std::fs::create_dir(&d2));
    assert_eq!(errno(r), Some(libc::EEXIST));
    wait_same_tree(&c, 1, 2);
}

/// Namespace create, rename and unlink (and symlink) are journaled
/// durably before the backing syscall, even when the periodic flusher
/// is slowed down. A kill after those syscalls therefore still has the
/// journal: on restart the tree is the post-change tree (the rename is
/// not lost, so `f` is gone and `g` holds the bytes). Peers converge
/// from the journal.
#[test]
fn crash_window_namespace_changes_are_reconciled() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster_with(&[Mount, Mount, Daemon], "5s", |b| {
        std::fs::write(b.join("f"), b"f\n").unwrap();
    });
    // Slow the periodic flusher so only flush_now (journal-first) can
    // make these entries durable before the kill.
    c.node(1).stop();
    c.node(1).args.push("--store-flush-interval".into());
    c.node(1).args.push("60s".into());
    c.node(1).start();
    c.converge("node 1 back");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let m1 = c.node(1).mnt();
    if let Err(e) = std::fs::create_dir(m1.join("d2")) {
        // Seen only on the arm runner as root (PR #71): say why.
        let log = c.node(1).log_text();
        let tail: Vec<&str> = log.lines().rev().take(60).collect();
        let tail: Vec<&str> = tail.into_iter().rev().collect();
        panic!(
            "create d2 on node 1: {e}\nnode 1 replication: {:#?}\nnode 2 replication: {:#?}\nnode 1 log tail:\n{}",
            c.node(1).status("replication"),
            c.node(2).status("replication"),
            tail.join("\n")
        );
    }
    std::os::unix::fs::symlink("f", m1.join("s")).unwrap();
    std::fs::rename(m1.join("f"), m1.join("g")).unwrap();
    c.node(1).kill();
    // Back to the default flush interval, as clearing the test hook did.
    if let Some(i) = c
        .node(1)
        .args
        .iter()
        .position(|a| a == "--store-flush-interval")
    {
        c.node(1).args.drain(i..i + 2);
    }
    c.node(1).start();
    c.converge("node 1 restarted");
    wait_same_tree(&c, 1, 2);
    let m2 = c.node(2).mnt();
    for m in [&m1, &m2] {
        assert!(m.join("d2").is_dir(), "{m:?}");
        assert_eq!(
            std::fs::read_link(m.join("s")).unwrap(),
            std::path::Path::new("f")
        );
        assert!(!m.join("f").exists(), "rename was journaled, so f is gone");
        assert_eq!(std::fs::read(m.join("g")).unwrap(), b"f\n");
    }
}

/// Issue #72: a node starts listening before its replication handler is
/// registered, so a peer's `Positions` sent on the new connection can be
/// dropped. The node then hears nothing from that peer until the peer
/// resends (up to 5 s), and meanwhile its first change fails with EBUSY.
/// `SYNCFS_TEST_HANDLER_DELAY_MS` widens that window so it is hit every
/// time.
#[test]
fn restart_hears_peer_positions_sent_before_its_handler_is_registered() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    c.node(1).stop();
    c.node(1)
        .env
        .push(("SYNCFS_TEST_HANDLER_DELAY_MS".into(), "500".into()));
    c.node(1).start();
    c.converge("node 1 back");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let r = std::fs::create_dir(c.node(1).mnt().join("d"));
    assert_eq!(errno(r), None, "first create on node 1 after its restart");
}

/// A new lock holder first applies the previous holder's journal up to
/// the head it released with. If those entries do not arrive within
/// `freshness_timeout` while their origin is connected, the operation
/// fails with EBUSY instead of acting without them.
///
/// Namespace create/rename/unlink are now durable before the syscall,
/// so this uses a write: session-final Data is still only flushed by
/// the periodic flusher.
#[test]
fn handoff_timeout_refuses_with_ebusy() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    // Node 1 flushes its store rarely, so its Data entry is not sent
    // (only durable entries are) while it stays connected.
    c.node(1).stop();
    c.node(1).args.push("--store-flush-interval".into());
    c.node(1).args.push("60s".into());
    c.node(1).start();
    c.converge("node 1 back");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::write(m1.join("f"), b"one\n").unwrap();
    let t = Instant::now();
    let r = std::fs::write(m2.join("f"), b"two\n");
    assert_eq!(errno(r), Some(libc::EBUSY));
    // After waiting freshness_timeout (2 s), not much longer.
    assert!(
        t.elapsed() >= Duration::from_millis(1900) && t.elapsed() < Duration::from_secs(5),
        "{:?}",
        t.elapsed()
    );
    assert_eq!(std::fs::read(m2.join("f")).unwrap(), b"initial\n");
    let l = c.node(2).status("locks").unwrap();
    assert_eq!(l["counters"]["handoff_refused"], 1, "{l:#}");
    // Once node 1's entries go out, the same file shows the write.
    c.node(1).stop();
    // Back to the default flush interval, as clearing the test hook did.
    if let Some(i) = c
        .node(1)
        .args
        .iter()
        .position(|a| a == "--store-flush-interval")
    {
        c.node(1).args.drain(i..i + 2);
    }
    c.node(1).start();
    c.converge("node 1 flushing again");
    wait_same_tree(&c, 1, 2);
    assert_eq!(std::fs::read(m2.join("f")).unwrap(), b"one\n");
}

/// Issue #74: a slow start-up is not a pause. Node 1 restarts with its
/// start-up delayed by 290 ms (SYNCFS_TEST_HANDLER_DELAY_MS). With the rest
/// of start-up, that is longer than the pause limit (3 heartbeats =
/// 300 ms), counted from before start-up.
/// If that delay counted as a pause, node 2's positions that arrived
/// before the pause was recorded would be ignored, and node 1's first
/// write would fail with EBUSY.
#[test]
fn restart_with_a_slow_start_is_not_taken_as_a_pause() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    c.node(1).stop();
    c.node(1)
        .env
        .push(("SYNCFS_TEST_HANDLER_DELAY_MS".into(), "290".into()));
    c.node(1).start();
    c.converge("node 1 back after a slow start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let r = std::fs::write(c.node(1).mnt().join("f"), b"one\n");
    assert_eq!(
        errno(r),
        None,
        "first write on node 1 after its slow restart"
    );
}

/// After a reconnect, local changes wait (briefly) until the node has
/// caught up with the peer: a node that was cut off gets EEXIST for a
/// directory made meanwhile instead of racing the peer's entry.
#[test]
fn reconnected_node_catches_up_before_changes() {
    reconnected_catch_up(false);
}

/// As `reconnected_node_catches_up_before_changes`, with node 1's redial of
/// node 2 delayed past node 2's reconnect wait (issue #111).
/// SYNCFS_TEST_REDIAL_DELAY_MS makes node 1 wait 3 s before redialing a
/// peer it was connected to (issue #111: a paused node 2 drops and comes
/// back before node 1's backoff reaches its cap, so the #81 cap-only delay
/// never applies). Node 2's mkdir then runs before node 1 is back and is
/// refused with EBUSY. It must still end with EEXIST.
#[test]
fn reconnected_node_catches_up_before_changes_with_a_delayed_redial() {
    reconnected_catch_up(true);
}

fn reconnected_catch_up(delayed_redial: bool) {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    if delayed_redial {
        // Node 1 reads the variable at its start, so restart it with it set.
        c.node(1).stop();
        c.node(1)
            .env
            .push(("SYNCFS_TEST_REDIAL_DELAY_MS".into(), "3000".into()));
        c.node(1).start();
        c.converge("node 1 back with the delayed redial");
        std::thread::sleep(LEASE + Duration::from_millis(100));
    }
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    for round in 0..3 {
        c.node(2).signal(libc::SIGSTOP);
        eventually("node 2 seen down", || {
            (c.peer_field(1, 2, "state") == "down")
                .then_some(())
                .ok_or_else(|| std::io::Error::other("still up"))
        });
        let d = format!("d{round}");
        std::fs::create_dir(m1.join(&d)).unwrap();
        // Durable on node 1 (one store flush) before node 2 is back.
        std::thread::sleep(Duration::from_millis(300));
        c.node(2).signal(libc::SIGCONT);
        let t = Instant::now();
        // EROFS while the quorum comes back; never a second mkdir.
        // EBUSY while node 2 is not caught up: the rejoin gate (#67), or
        // node 1 is not connected yet and the create is refused for the
        // lock handoff gap (#42). Both are EBUSY by design and end once
        // node 2 has caught up, so retry on EBUSY for at most CONVERGE
        // (8 s), as the #81 restart test does. Issue #111.
        // The old check that the mkdir finished within 4 s is dropped:
        // retry_while_busy already stops at CONVERGE, and 4 s is shorter
        // than that bound, so it would fail a retry that is still allowed.
        let r = loop {
            let r = retry_while_busy(|| std::fs::create_dir(m2.join(&d)));
            match errno(r) {
                Some(libc::EROFS) if t.elapsed() < CONVERGE => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                e => break e,
            }
        };
        assert_eq!(r, Some(libc::EEXIST), "round {round}");
    }
    let r = c.node(2).status("replication").unwrap();
    assert_eq!(r["rejoining"], false, "{r:#}");
    wait_same_tree(&c, 1, 2);
}

/// Issue #67 (soak run 7): node 1 was away while node 2 created f0, then
/// came back but could not catch up within the reconnect wait (here: its
/// apply is held). Its voters had restarted, so no lock handoff named
/// node 2's entries. The rejoin gate let node 1's create of f0 through
/// after 2 s: a new file, which lost to node 2's f0 and ended up as a
/// conflict copy although the write succeeded. Until node 1 has caught
/// up, its writes must fail with EBUSY; once caught up, the write lands
/// in f0.
#[test]
fn repro67_rejoin_not_caught_up_refuses_writes_until_caught_up() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    let hold = c.node(1).dir.join("hold-apply");
    c.node(1).stop();
    c.node(1)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), hold.display().to_string()));
    c.node(1).start();
    c.converge("node 1 back");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());

    // Node 1 is away (paused, as in a partition) while node 2 makes f0.
    c.node(1).signal(libc::SIGSTOP);
    eventually("node 1 seen down", || {
        (c.peer_field(2, 1, "state") == "down")
            .then_some(())
            .ok_or_else(|| std::io::Error::other("still up"))
    });
    std::fs::write(m2.join("f0"), b"two\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    // The voters forget node 2's lock on f0 (no handoff for node 1).
    c.node(3).kill();
    c.node(3).start();
    c.node(2).stop();
    c.node(2).start();
    // Node 1 comes back but cannot apply node 2's entries.
    std::fs::write(&hold, b"").unwrap();
    c.node(1).signal(libc::SIGCONT);
    c.converge("node 1 resumed");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    assert!(!c.node(1).backing().join("f0").exists());

    let t = Instant::now();
    let first = errno(std::fs::write(m1.join("f0"), b"one\n"));
    eprintln!(
        "write while not caught up: {first:?} after {:?}",
        t.elapsed()
    );
    assert_eq!(first, Some(libc::EBUSY), "accepted before catching up");
    assert!(!c.node(1).backing().join("f0").exists());

    // Caught up: the same write goes through and stays in f0.
    std::fs::remove_file(&hold).unwrap();
    eventually("write after catching up", || {
        std::fs::write(m1.join("f0"), b"one\n")
    });
    wait_same_tree(&c, 1, 2);
    for n in [1, 2] {
        let b = c.node(n).backing();
        assert_eq!(std::fs::read(b.join("f0")).unwrap(), b"one\n", "node {n}");
        let copies: Vec<_> = std::fs::read_dir(&b)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains("syncfs-conflict"))
            .collect();
        assert!(copies.is_empty(), "node {n}: {copies:?}");
    }
}

/// #67, option C: after a rejoin with no connected data node that has
/// changes this node lacks, writes go ahead after the reconnect wait.
#[test]
fn rejoin_with_no_data_node_ahead_allows_writes() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let m1 = c.node(1).mnt();

    c.node(1).signal(libc::SIGSTOP);
    eventually("node 1 seen down", || {
        (c.peer_field(2, 1, "state") == "down")
            .then_some(())
            .ok_or_else(|| std::io::Error::other("still up"))
    });
    std::fs::write(c.node(2).mnt().join("f0"), b"two\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    // The only data node that could supply f0 goes away.
    c.node(2).stop();
    c.node(1).signal(libc::SIGCONT);
    eventually("node 1 sees node 3", || {
        (c.peer_field(1, 3, "state") == "up")
            .then_some(())
            .ok_or_else(|| std::io::Error::other("not up"))
    });

    let t = Instant::now();
    let r = errno(std::fs::write(m1.join("g"), b"one\n"));
    eprintln!(
        "write with no data node ahead: {r:?} after {:?}",
        t.elapsed()
    );
    assert_eq!(r, None, "refused with no data node ahead");
    assert!(t.elapsed() < Duration::from_secs(10), "{:?}", t.elapsed());
    let log = c.node(1).log_text();
    assert!(!log.contains("changes fail with EBUSY"), "refused a write");
    assert!(log.contains("no connected data node has changes this node lacks"));
}

/// #67 backstop: a connected data node stays ahead, so writes get EBUSY,
/// until handoff_gap_timeout runs out; then they go ahead with a warning.
#[test]
fn rejoin_refusal_ends_after_handoff_gap_timeout() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    let hold = c.node(1).dir.join("hold-apply");
    c.node(1).stop();
    c.node(1)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), hold.display().to_string()));
    c.node(1).args.push("--handoff-gap-timeout".into());
    c.node(1).args.push("4s".into());
    c.node(1).start();
    c.converge("node 1 back");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let m1 = c.node(1).mnt();

    c.node(1).signal(libc::SIGSTOP);
    eventually("node 1 seen down", || {
        (c.peer_field(2, 1, "state") == "down")
            .then_some(())
            .ok_or_else(|| std::io::Error::other("still up"))
    });
    std::fs::write(c.node(2).mnt().join("f0"), b"two\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    std::fs::write(&hold, b"").unwrap();
    c.node(1).signal(libc::SIGCONT);
    c.converge("node 1 resumed");

    // Node 1 never applies node 2's entries while the hold file exists.
    let t = Instant::now();
    let mut refused = 0;
    let accepted = loop {
        match errno(std::fs::write(m1.join("g"), b"one\n")) {
            None => break t.elapsed(),
            Some(libc::EBUSY) => refused += 1,
            Some(e) => panic!("write failed with {e}"),
        }
        assert!(t.elapsed() < Duration::from_secs(15), "never accepted");
        std::thread::sleep(Duration::from_millis(200));
    };
    eprintln!("refused {refused} times, accepted after {accepted:?}");
    assert!(refused > 0, "accepted at once");
    assert!(accepted >= Duration::from_secs(1), "{accepted:?}");
    let log = c.node(1).log_text();
    assert!(
        log.contains("changes fail with EBUSY"),
        "no refusal warning"
    );
    assert!(log.contains("taking changes anyway"), "no backstop warning");
    std::fs::remove_file(&hold).unwrap();
}

/// #67, startup: a node that starts behind a connected data node refuses
/// writes with EBUSY until it has caught up.
#[test]
fn start_behind_data_node_refuses_writes_until_caught_up() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    let hold = c.node(1).dir.join("hold-apply");
    c.node(1).stop();
    std::fs::write(c.node(2).mnt().join("g"), b"two\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    std::fs::write(&hold, b"").unwrap();
    c.node(1)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), hold.display().to_string()));
    c.node(1).start();
    c.converge("node 1 started");
    let m1 = c.node(1).mnt();

    let t = Instant::now();
    let first = errno(std::fs::write(m1.join("h"), b"one\n"));
    eprintln!(
        "write while behind at start: {first:?} after {:?}",
        t.elapsed()
    );
    assert_eq!(first, Some(libc::EBUSY), "accepted before catching up");

    std::fs::remove_file(&hold).unwrap();
    eventually("write after catching up", || {
        std::fs::write(m1.join("h"), b"one\n")
    });
    wait_same_tree(&c, 1, 2);
    assert_eq!(
        std::fs::read(c.node(1).backing().join("g")).unwrap(),
        b"two\n"
    );
}

/// Panics for a write that took too long, naming the check, every time
/// measured so far and the tail of each node's log, so a flake on a slow
/// runner says what the node was doing (issue #46).
fn too_slow(c: &mut Cluster, times: &[(&str, Duration)], check: &str, limit: Duration) -> ! {
    let mut report = format!("{check}: over {limit:?}\ntimes: {times:?}\n");
    for n in 1..=c.nodes.len() as u16 {
        let log = std::fs::read_to_string(c.node(n).dir.join("log")).unwrap_or_default();
        let lines: Vec<&str> = log.lines().collect();
        let tail = &lines[lines.len().saturating_sub(60)..];
        report.push_str(&format!(
            "--- node {n} log (last 60 lines)\n{}\n",
            tail.join("\n")
        ));
    }
    panic!("{report}");
}

/// Lines in node 2's log now, so a later read can see what was logged
/// during a write.
fn node2_log_lines(c: &Cluster) -> usize {
    std::fs::read_to_string(c.nodes[1].dir.join("log"))
        .unwrap_or_default()
        .lines()
        .count()
}

/// How long node 2 logged that its process did not run, in log lines
/// after `before`. The line is
/// "rejoin: this process did not run for N ms" and has no timestamp;
/// a line that appears while a write is in flight is a pause that ended
/// during that write (issue #46).
fn pauses_logged_since(c: &Cluster, before: usize) -> Duration {
    let log = std::fs::read_to_string(c.nodes[1].dir.join("log")).unwrap_or_default();
    let mut total = Duration::ZERO;
    for line in log.lines().skip(before) {
        let Some(rest) = line.split("this process did not run for ").nth(1) else {
            continue;
        };
        if let Some(ms) = rest
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<u64>().ok())
        {
            total += Duration::from_millis(ms);
        }
    }
    total
}

/// The time a timed write counts against its limit: its wall-clock time,
/// minus any pause node 2 logged while the write was in flight (#46).
/// The 500 ms limit itself is unchanged.
fn counted_write_time(c: &Cluster, wall: Duration, log_before: usize) -> Duration {
    wall.saturating_sub(pauses_logged_since(c, log_before))
}

/// One timed write of `name` to `f` on node 2, as `reconnect_waits_are_short`
/// counts it.
fn timed_write(c: &mut Cluster, m2: &std::path::Path, name: &str) -> Duration {
    let before = node2_log_lines(c);
    let t = Instant::now();
    std::fs::write(m2.join("f"), name).unwrap();
    let wall = t.elapsed();
    counted_write_time(c, wall, before)
}

/// The reconnect wait stays short: a peer leaving costs nothing, a peer
/// coming back delays the next change by at most a moment.
#[test]
fn reconnect_waits_are_short() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m2 = c.node(2).mnt();
    let mut times: Vec<(&str, Duration)> = Vec::new();
    let mut timed = |c: &mut Cluster, name: &'static str, limit: Duration| {
        let took = timed_write(c, &m2, name);
        times.push((name, took));
        if took >= limit {
            too_slow(c, &times, name, limit);
        }
    };
    let short = Duration::from_millis(500);
    timed(&mut c, "warm", Duration::MAX);
    timed(&mut c, "steady", short);
    c.node(1).stop();
    timed(&mut c, "left", short);
    c.node(1).start();
    c.converge("node 1 back");
    timed(&mut c, "back", Duration::from_millis(2500));
    timed(&mut c, "again", short);
    wait_same_tree(&c, 1, 2);
}

/// A new member (new store, empty backing directory) rebuilds from a peer
/// instead of starting empty.
#[test]
fn new_member_rebuilds_from_peers() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    let m1 = c.node(1).mnt();
    std::fs::create_dir(m1.join("d")).unwrap();
    std::fs::write(m1.join("d/x"), b"x\n").unwrap();
    c.node(2).stop();
    let dir = c.node(2).dir.clone();
    for sub in ["backing", "state"] {
        std::fs::remove_dir_all(dir.join(sub)).unwrap();
        std::fs::create_dir(dir.join(sub)).unwrap();
    }
    std::fs::write(m1.join("later"), b"later\n").unwrap();
    c.node(2).start();
    c.converge("new member");
    let r = c.node(2).status("replication").unwrap();
    assert_eq!(r["rebuild"]["cause"], "new_member", "{r:#}");
    let m2 = c.node(2).mnt();
    assert_eq!(std::fs::read(m2.join("d/x")).unwrap(), b"x\n");
    assert_eq!(std::fs::read(m2.join("later")).unwrap(), b"later\n");
    std::fs::write(m2.join("new"), b"n\n").unwrap();
    wait_same_tree(&c, 1, 2);
}

/// A node whose disk is lost (backing directory wiped, marker gone)
/// rebuilds from a peer; local leftovers move to `.syncfs/orphans`, and a
/// version only the lost disk had does not block writers.
#[test]
fn lost_disk_is_rebuilt_and_its_lost_writes_do_not_block() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m1 = c.node(1).mnt();
    std::fs::create_dir(m1.join("d")).unwrap();
    std::fs::write(m1.join("d/x"), vec![7u8; 200_000]).unwrap();
    let f0 = std::fs::read(m1.join("f")).unwrap();
    eventually("replicated to node 2", || {
        std::fs::read(c.node(2).mnt().join("d/x")).and_then(|b| {
            (b.len() == 200_000)
                .then_some(())
                .ok_or(std::io::Error::other("short"))
        })
    });
    // Node 2 writes f while node 1 is down, then loses its disk.
    c.node(1).stop();
    std::fs::write(c.node(2).mnt().join("f"), b"only on the lost disk\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    c.node(2).stop();
    let b2 = c.node(2).backing();
    std::fs::remove_dir_all(&b2).unwrap();
    std::fs::create_dir(&b2).unwrap();
    std::fs::write(b2.join("stray"), b"left over\n").unwrap();
    c.node(1).start();
    c.node(2).start();
    c.converge("both back");
    eventually("rebuild finishes", || {
        let r = c.node(2).status("replication").unwrap();
        (r["rebuild"]["active"] == false)
            .then_some(r)
            .ok_or_else(|| std::io::Error::other("still rebuilding"))
    });
    let r = c.node(2).status("replication").unwrap();
    assert_eq!(r["rebuild"]["cause"], "disk_lost", "{r:#}");
    assert_eq!(r["rebuild"]["orphans"], 1, "{r:#}");
    let m2 = c.node(2).mnt();
    assert_eq!(std::fs::read(m2.join("d/x")).unwrap(), vec![7u8; 200_000]);
    assert_eq!(std::fs::read(m2.join("f")).unwrap(), f0);
    assert!(!m2.join("stray").exists());
    let orphans: Vec<_> = std::fs::read_dir(b2.join(".syncfs/orphans"))
        .unwrap()
        .map(|e| e.unwrap().path().join("stray"))
        .collect();
    assert_eq!(orphans.len(), 1);
    assert_eq!(std::fs::read(&orphans[0]).unwrap(), b"left over\n");
    // The version only node 2's lost disk had does not make f read-only.
    std::fs::write(m1.join("f"), b"after the loss\n").unwrap();
    wait_same_tree(&c, 1, 2);
    assert_eq!(std::fs::read(b2.join("f")).unwrap(), b"after the loss\n");
}

/// A voter-only daemon restarted as a mount has an empty backing directory
/// with no marker: it rebuilds from its peers like a node that lost its
/// disk (tree at once, fetch on demand, fill in the background, `EROFS`
/// until done), with no lost writes to wait for.
#[test]
fn daemon_upgraded_to_mount_rebuilds_from_peers() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "2s", &[]);
    let m1 = c.node(1).mnt();
    std::fs::create_dir(m1.join("d")).unwrap();
    std::fs::write(m1.join("d/f"), vec![5u8; 300_000]).unwrap();
    std::fs::write(m1.join("g"), b"small").unwrap();
    eventually("replicated to node 2", || {
        std::fs::read(c.node(2).mnt().join("g"))
    });

    // Upgrade node 3: same id and peers, now with a backing directory.
    c.node(3).stop();
    c.node(3).kind = Mount;
    // Slow the background copies down so the test sees the rebuild going.
    c.node(3)
        .env
        .push(("SYNCFS_TEST_REBUILD_DELAY_MS".into(), "1500".into()));
    c.node(3).start();
    c.converge("node 3 back as a mount");
    let m3 = c.node(3).mnt();
    let rep = c.node(3).status("replication").unwrap();
    assert_eq!(rep["rebuild"]["active"], true, "{rep:#}");
    // The tree is there at once; contents come on demand, checksummed.
    assert!(m3.join("d").is_dir());
    assert_eq!(std::fs::read(m3.join("g")).unwrap(), b"small");
    // No writes until caught up.
    assert_eq!(
        errno(std::fs::write(m3.join("new"), b"x")),
        Some(libc::EROFS)
    );
    eventually("rebuild finishes", || {
        let r = c.node(3).status("replication").unwrap();
        (r["rebuild"]["active"] == false)
            .then_some(r)
            .ok_or_else(|| std::io::Error::other("still rebuilding"))
    });
    let r = c.node(3).status("replication").unwrap();
    assert_eq!(r["rebuild"]["files_done"], r["rebuild"]["files_total"]);
    assert_eq!(
        std::fs::read(c.node(3).backing().join("d/f")).unwrap(),
        vec![5u8; 300_000]
    );
    // A daemon had no unreplicated writes: nothing to keep as a conflict.
    assert_eq!(c.node(1).status("stats").unwrap()["conflict_copies"], 0);
    // Caught up: a normal writer with a new disk id.
    eventually("write after rebuild", || {
        std::fs::write(m3.join("new"), b"x")
    });
}

// ---------------------------------------------------------------------
// Reloading the configuration in place (#21): `mount -o remount` and
// SIGHUP.

/// A started lock cluster whose timings come from a YAML file per node
/// (`<dir>/syncfs.yaml`), so that `-o` options of a remount can override
/// them (command-line flags would win over `-o`). Every node registers in
/// `<dir>/run`.
fn reload_cluster(kinds: &[Kind]) -> Cluster {
    let mut c = Cluster::build(kinds, &[]);
    for n in &mut c.nodes {
        let yaml = n.dir.join("syncfs.yaml");
        write_reload_yaml(&yaml, "1s");
        let i = n.args.iter().position(|a| a == "/dev/null").unwrap();
        n.args[i] = yaml.display().to_string();
        n.env.push((
            "XDG_RUNTIME_DIR".into(),
            n.dir.join("run").display().to_string(),
        ));
    }
    c.start_all();
    c.converge("start");
    // Voters grant nothing during their first lease.
    std::thread::sleep(LEASE + Duration::from_millis(100));
    c
}

fn write_reload_yaml(path: &std::path::Path, lease: &str) {
    std::fs::write(
        path,
        format!("lock_lease_timeout: {lease}\nlock_wait: 0s\nfreshness_timeout: 2s\n"),
    )
    .unwrap();
}

impl Node {
    /// Runs `mount.fuse.syncfs` the way mount(8) does for `mount -o
    /// remount,OPTIONS MOUNTPOINT` without an fstab entry: the kernel's
    /// options for the mount, `remount`, then the new ones.
    fn remount(&self, options: &str) -> std::process::Output {
        let helper = self.dir.join("mount.fuse.syncfs");
        if !helper.exists() {
            std::os::unix::fs::symlink(BIN, &helper).unwrap();
        }
        let uid = unsafe { libc::geteuid() };
        let gid = unsafe { libc::getegid() };
        Command::new(&helper)
            .arg(self.backing())
            .arg(self.mnt())
            .arg("-o")
            .arg(format!(
                "rw,nosuid,nodev,relatime,user_id={uid},group_id={gid},remount,{options}"
            ))
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .output()
            .unwrap()
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(self.dir.join("log")).unwrap_or_default()
    }

    /// Waits until the node's log has `n` reload outcomes.
    fn wait_reloads(&self, n: usize) -> String {
        wait_for(&format!("node {} reload {n}", self.id), || {
            let log = self.log_text();
            let done = log.matches("reload: done").count()
                + log.matches("reload refused").count()
                + log.matches("reload failed").count()
                + log.matches("reload: configuration unchanged").count();
            (done >= n).then_some(log)
        })
    }
}

#[test]
fn reload_remount_changes_settings_live_keeping_open_files_and_locks() {
    require_fuse!();
    use std::io::{Read, Seek, Write};
    use Kind::{Daemon, Mount};
    let mut c = reload_cluster(&[Mount, Mount, Daemon]);
    std::fs::write(c.node(1).mnt().join("f"), b"one\n").unwrap();
    let f1 = c.node(1).mnt().join("f");
    let f2 = c.node(2).mnt().join("f");
    // Node 1 holds the lock on f through an open file.
    let mut w = open_rw(&f1).unwrap();
    w.seek(std::io::SeekFrom::End(0)).unwrap();
    w.write_all(b"two\n").unwrap();
    let lock_before = c.node(1).status("locks").unwrap();
    assert_eq!(lock_before["held"], 1, "{lock_before:#}");
    // lock_wait 0: node 2 fails at once.
    let t = Instant::now();
    assert_eq!(errno(open_rw(&f2)), Some(libc::EBUSY));
    assert!(t.elapsed() < Duration::from_millis(500));

    for id in [1, 2] {
        let out = c.node(id).remount("lock_wait=1500ms,log_level=debug");
        assert!(out.status.success(), "{out:?}");
        let msg = String::from_utf8_lossy(&out.stderr);
        assert!(msg.contains("to reload"), "{msg}");
        let log = c.node(id).wait_reloads(1);
        assert!(log.contains("reload: lock_wait: 0s -> 1s 500ms"), "{log}");
        assert!(log.contains("reload: log_level: info -> debug"), "{log}");
    }
    let n1 = c.node(1);
    assert!(is_mounted(&n1.mnt()));
    let cfg = n1.status("config").unwrap();
    assert_eq!(cfg["lock_wait"], "1s 500ms", "{cfg:#}");
    assert_eq!(cfg["log_level"], "debug", "{cfg:#}");
    // Settings not given in the remount are still the YAML's.
    assert_eq!(cfg["freshness_timeout"], "2s", "{cfg:#}");
    let locks = n1.status("locks").unwrap();
    assert_eq!(locks["lock_wait"], "1s 500ms", "{locks:#}");
    // The same lock session, never lapsed: the remount did not touch it.
    assert_eq!(locks["held"], 1, "{locks:#}");
    assert_eq!(locks["locks"][0]["path"], "/f");
    assert_eq!(
        locks["locks"][0]["ballot"],
        lock_before["locks"][0]["ballot"]
    );
    assert_eq!(locks["counters"]["lapsed"], 0, "{locks:#}");
    // Node 2 now waits lock_wait before giving up.
    let t = Instant::now();
    assert_eq!(errno(open_rw(&f2)), Some(libc::EBUSY));
    let waited = t.elapsed();
    assert!(waited >= Duration::from_millis(1300), "waited {waited:?}");
    // The open file still works, and closing it releases the lock.
    w.write_all(b"three\n").unwrap();
    drop(w);
    let mut r = String::new();
    std::fs::File::open(&f1)
        .unwrap()
        .read_to_string(&mut r)
        .unwrap();
    assert_eq!(r, "one\ntwo\nthree\n");
    let w2 = eventually("node 2 opens after release", || open_rw(&f2));
    drop(w2);
    assert_eq!(std::fs::read(&f2).unwrap(), b"one\ntwo\nthree\n");
    c.converge("end");
}

#[test]
fn reload_refused_change_keeps_the_config() {
    require_fuse!();
    let mut c = reload_cluster(&[Kind::Mount, Kind::Mount, Kind::Daemon]);
    let n1 = c.node(1);
    // Mixed with an allowed change: all or nothing.
    let out = n1.remount("lock_wait=3s,block_size=128K");
    // The helper only hands the request over; the refusal is in the log.
    assert!(out.status.success(), "{out:?}");
    let log = n1.wait_reloads(1);
    assert!(log.contains("reload refused, nothing changed"), "{log}");
    assert!(log.contains("block_size: 64KiB -> 128KiB"), "{log}");
    assert!(!log.contains("reload: lock_wait"), "{log}");
    let cfg = n1.status("config").unwrap();
    assert_eq!(cfg["block_size"], "64KiB", "{cfg:#}");
    assert_eq!(cfg["lock_wait"], "0s", "{cfg:#}");
    // cluster_name was given as a command-line flag, which wins over -o:
    // the remount cannot change it, and says so.
    let out = n1.remount("cluster_name=other");
    assert!(out.status.success(), "{out:?}");
    let log = n1.wait_reloads(2);
    assert!(
        log.contains("cluster_name from mount -o cannot take effect"),
        "{log}"
    );
    assert_eq!(n1.status("config").unwrap()["cluster_name"], "test");
    // A refused remount is not remembered: a plain SIGHUP afterwards
    // changes nothing.
    n1.signal(libc::SIGHUP);
    let log = n1.wait_reloads(3);
    assert!(log.contains("reload: configuration unchanged"), "{log}");
    // Bad option syntax fails in the helper, before the daemon is asked.
    let out = n1.remount("lock_wait=soon");
    assert!(!out.status.success(), "{out:?}");
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        n1.log_text().matches("reload: ").count(),
        log.matches("reload: ").count()
    );
    // No daemon at that mountpoint: the helper fails.
    let mut out = Command::new(n1.dir.join("mount.fuse.syncfs"))
        .arg("syncfs")
        .arg(n1.dir.join("backing"))
        .args(["-o", "remount,lock_wait=1s"])
        .envs(n1.env.iter().map(|(k, v)| (k, v)))
        .output()
        .unwrap();
    assert!(!out.status.success(), "{out:?}");
    out.stderr.truncate(400);
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("no running syncfs daemon"),
        "{out:?}"
    );
    assert!(is_mounted(&n1.mnt()));
    c.converge("end");
}

/// SIGHUP (`systemctl reload`) re-reads the YAML file on mounts and voters
/// alike, and unmounts nothing. lock_lease_timeout is cluster-wide: it
/// changes live, with a warning, and a lock held across the change stays.
#[test]
fn reload_sighup_rereads_yaml_without_unmounting() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = reload_cluster(&[Mount, Mount, Daemon]);
    std::fs::write(c.node(1).mnt().join("f"), b"x").unwrap();
    let w = open_rw(&c.node(1).mnt().join("f")).unwrap();
    for id in [1, 2, 3] {
        write_reload_yaml(&c.node(id).dir.join("syncfs.yaml"), "2s");
        c.node(id).signal(libc::SIGHUP);
    }
    for id in [1, 2, 3] {
        let log = c.node(id).wait_reloads(1);
        assert!(
            log.contains("re-reading the configuration (SIGHUP)"),
            "{log}"
        );
        assert!(
            log.contains("reload: lock_lease_timeout: 1s -> 2s"),
            "{log}"
        );
        assert!(log.contains("is cluster-wide"), "{log}");
        assert!(!log.contains("unmounting"), "{log}");
        assert!(c
            .node(id)
            .child
            .as_mut()
            .unwrap()
            .try_wait()
            .unwrap()
            .is_none());
    }
    for id in [1, 2] {
        assert!(is_mounted(&c.node(id).mnt()));
    }
    // The voter shows it in status.json (written every 5 heartbeats).
    wait_for("voter shows the new lease", || {
        let v = c.node(3).status("locks")?;
        (v["lease_timeout"] == "2s").then_some(())
    });
    // Held across the change and renewed with the new lease.
    std::thread::sleep(Duration::from_secs(3));
    let locks = c.node(1).status("locks").unwrap();
    assert_eq!(locks["lease_timeout"], "2s", "{locks:#}");
    assert_eq!(locks["locks"][0]["valid"], true, "{locks:#}");
    assert_eq!(locks["counters"]["lapsed"], 0, "{locks:#}");
    drop(w);
    // SIGTERM still unmounts.
    c.node(2).stop();
    assert!(!is_mounted(&c.node(2).mnt()));
}

/// A file created at a path whose previous file was unlinked while still
/// open under the same write lock gets its own session: its content
/// replicates and no session is left on the removed file (#27).
#[test]
fn file_created_where_an_open_file_was_unlinked_replicates() {
    require_fuse!();
    use std::io::Write;
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m1 = c.node(1).mnt();
    let mut a = open_rw(&m1.join("f")).unwrap();
    a.write_all(b"A").unwrap();
    std::fs::remove_file(m1.join("f")).unwrap();
    std::fs::write(m1.join("f"), b"new file").unwrap();
    let s = c.node(1).status("replication").unwrap();
    assert!(
        s["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|x| !x["path"].is_null()),
        "session on a removed file: {}",
        s["sessions"]
    );
    drop(a);
    let b2 = c.node(2).backing();
    eventually("node 2 has the new file", || {
        let got = std::fs::read(b2.join("f"))?;
        (got == b"new file")
            .then_some(())
            .ok_or_else(|| std::io::Error::other(format!("{:?}", String::from_utf8_lossy(&got))))
    });
}

/// A file whose index entry went stale (its file left the backing
/// directory without a record, as in a crash window) loses its record when
/// a new file takes the path. Its unsent changes and any session go with it:
/// nothing is left for a file that no longer exists (#27, leak b).
#[test]
fn displaced_file_record_leaves_no_unsent_changes() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    // Node 2 cannot pull: node 1's change to f stays unsent for it.
    c.node(2).signal(libc::SIGSTOP);
    let m1 = c.node(1).mnt();
    std::fs::write(m1.join("f"), b"changed\n").unwrap();
    eventually("node 1 holds an unsent change for node 2", || {
        let r = c.node(1).status("replication").unwrap();
        (r["dirty_files"] == 1 && r["open_sessions"] == 0)
            .then_some(())
            .ok_or_else(|| std::io::Error::other(r.to_string()))
    });
    // The index still names f's file; the backing directory no longer has
    // it. Past the kernel's entry cache, a new file takes the path.
    std::fs::remove_file(c.node(1).backing().join("f")).unwrap();
    std::thread::sleep(Duration::from_millis(1200));
    std::fs::write(m1.join("f"), b"").unwrap();
    eventually("nothing left for the displaced file", || {
        let r = c.node(1).status("replication").unwrap();
        let pathless = r["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["path"].is_null());
        (r["dirty_files"] == 0 && !pathless)
            .then_some(())
            .ok_or_else(|| std::io::Error::other(r.to_string()))
    });
    c.node(2).signal(libc::SIGCONT);
    in_sync(&c, 1);
}

/// A node killed in the middle of a write resends the change after its
/// restart (the file is a suspect) and, once its peers have it, keeps no
/// unsent changes: the resend is cleared when the peers acknowledge it, also
/// for a peer that was away while it was sent (#27, leak b).
#[test]
fn write_killed_mid_session_leaves_no_unsent_changes() {
    require_fuse!();
    use std::io::Write;
    let mut c = lock_cluster(&[Kind::Mount, Kind::Mount, Kind::Mount], "5s", &["f"]);
    // Node 1 flushes its store rarely: the write's entries die with it.
    c.node(1).stop();
    c.node(1).args.push("--store-flush-interval".into());
    c.node(1).args.push("60s".into());
    c.node(1).start();
    c.converge("node 1 back");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let m1 = c.node(1).mnt();
    let mut f = open_rw(&m1.join("f")).unwrap();
    f.write_all(b"written before the crash\n").unwrap();
    f.sync_all().unwrap();
    c.node(1).kill();
    drop(f);
    // Node 3 is away while node 1 resends the change.
    c.node(3).signal(libc::SIGSTOP);
    // Back to the default flush interval, as clearing the test hook did.
    if let Some(i) = c
        .node(1)
        .args
        .iter()
        .position(|a| a == "--store-flush-interval")
    {
        c.node(1).args.drain(i..i + 2);
    }
    c.node(1).start();
    let b2 = c.node(2).backing();
    eventually("node 2 has the resent change", || {
        let r = c.node(1).status("replication").unwrap();
        let got = std::fs::read(b2.join("f"))?;
        (got == b"written before the crash\n" && r["suspects"] == 0)
            .then_some(())
            .ok_or_else(|| std::io::Error::other(format!("{got:?} {r}")))
    });
    c.node(3).signal(libc::SIGCONT);
    c.converge("node 3 back");
    wait_same_tree(&c, 1, 3);
    let r = in_sync(&c, 1);
    assert_eq!(r["dirty_files"], 0, "{r:#}");
    in_sync(&c, 3);
}

/// A file unlinked while open under its write lock, with the path taken by
/// a new file, leaves no lock marker on the removed file once the handle
/// closes: a peer's later entries for it would wait for the session to end
/// forever, and the peer's journal stall (#27).
#[test]
fn unlinked_open_file_does_not_stay_locked_here() {
    require_fuse!();
    use std::io::Write;
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m1 = c.node(1).mnt();
    let mut a = open_rw(&m1.join("f")).unwrap();
    a.write_all(b"A").unwrap();
    std::fs::remove_file(m1.join("f")).unwrap();
    std::fs::write(m1.join("f"), b"new file").unwrap();
    drop(a);
    eventually("no file is still locked on node 1", || {
        let r = c.node(1).status("replication").unwrap();
        (r["locked_files"] == 0)
            .then_some(())
            .ok_or_else(|| std::io::Error::other(r["locked_files"].to_string()))
    });
}

/// A file renamed over a file that is open under its write lock: the
/// displaced file's record goes, so the lock must not stay bound to it. The
/// next write at the path starts its own session and replicates (#29, the
/// rename-over form of #27 leak a).
#[test]
fn file_renamed_over_an_open_file_replicates() {
    require_fuse!();
    use std::io::Write;
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m1 = c.node(1).mnt();
    // g gets its own record, so the rename moves a known file over f.
    std::fs::write(m1.join("g"), b"g\n").unwrap();
    let mut a = open_rw(&m1.join("f")).unwrap();
    a.write_all(b"A").unwrap();
    std::fs::rename(m1.join("g"), m1.join("f")).unwrap();
    std::fs::write(m1.join("f"), b"new file").unwrap();
    let s = c.node(1).status("replication").unwrap();
    assert!(
        s["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|x| !x["path"].is_null()),
        "session on a displaced file: {}",
        s["sessions"]
    );
    drop(a);
    let b2 = c.node(2).backing();
    eventually("node 2 has the new file", || {
        let got = std::fs::read(b2.join("f"))?;
        (got == b"new file")
            .then_some(())
            .ok_or_else(|| std::io::Error::other(format!("{:?}", String::from_utf8_lossy(&got))))
    });
}

/// A file displaced by a rename while open under its write lock leaves no
/// lock marker once the handle closes, or peers' entries for it wait for
/// the session forever (#29).
#[test]
fn file_displaced_by_rename_while_open_does_not_stay_locked_here() {
    require_fuse!();
    use std::io::Write;
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m1 = c.node(1).mnt();
    // g gets its own record, so the rename moves a known file over f.
    std::fs::write(m1.join("g"), b"g\n").unwrap();
    let mut a = open_rw(&m1.join("f")).unwrap();
    a.write_all(b"A").unwrap();
    std::fs::rename(m1.join("g"), m1.join("f")).unwrap();
    std::fs::write(m1.join("f"), b"new file").unwrap();
    drop(a);
    eventually("no file is still locked on node 1", || {
        let r = c.node(1).status("replication").unwrap();
        (r["locked_files"] == 0)
            .then_some(())
            .ok_or_else(|| std::io::Error::other(r["locked_files"].to_string()))
    });
}

/// A file open for writing renamed over another open file: its session
/// moves to the target path, which the displaced file's session must not
/// block, so its later writes replicate (#29).
#[test]
fn open_file_renamed_over_an_open_file_replicates() {
    require_fuse!();
    use std::io::Write;
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m1 = c.node(1).mnt();
    std::fs::write(m1.join("g"), b"g\n").unwrap();
    let mut a = open_rw(&m1.join("f")).unwrap();
    a.write_all(b"A").unwrap();
    let mut b = open_rw(&m1.join("g")).unwrap();
    b.write_all(b"B").unwrap();
    std::fs::rename(m1.join("g"), m1.join("f")).unwrap();
    b.write_all(b"B").unwrap();
    let s = c.node(1).status("replication").unwrap();
    assert!(
        s["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|x| !x["path"].is_null()),
        "session on a displaced file: {}",
        s["sessions"]
    );
    drop(b);
    drop(a);
    let b2 = c.node(2).backing();
    eventually("node 2 has the moved file's writes", || {
        let got = std::fs::read(b2.join("f"))?;
        (got == b"BB")
            .then_some(())
            .ok_or_else(|| std::io::Error::other(format!("{:?}", String::from_utf8_lossy(&got))))
    });
    eventually("no file is still locked on node 1", || {
        let r = c.node(1).status("replication").unwrap();
        (r["locked_files"] == 0)
            .then_some(())
            .ok_or_else(|| std::io::Error::other(r["locked_files"].to_string()))
    });
}

/// The files of node `n` that are `name` or its conflict copies, by
/// content, sorted.
fn kept(c: &Cluster, n: u16, name: &str) -> Vec<String> {
    let t = contents(&c.nodes[n as usize - 1].backing());
    let mut v: Vec<String> = t
        .iter()
        .filter(|(k, _)| {
            *k == name
                || k.starts_with(&format!("{name}.syncfs-conflict-"))
                || (k.starts_with("syncfs-conflict-") && !k.contains('/'))
                || k.starts_with(".syncfs-conflicts/")
        })
        .map(|(_, v)| v.clone())
        .collect();
    v.sort();
    v
}

fn create_new(p: &std::path::Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(p)?
        .write_all(data)
}

/// Issue #54: node 1's late create of `g` meets node 2's: both stay.
#[test]
fn late_create_of_a_file_at_a_taken_path_keeps_both() {
    require_fuse!();
    let c = late_entry(
        |m| create_new(&m.join("g"), b"one\n").unwrap(),
        |m| create_new(&m.join("g"), b"two\n"),
    );
    for n in [1, 2] {
        assert_eq!(kept(&c, n, "g"), ["one\n", "two\n"], "node {n}");
    }
}

/// The kinds at `name` and its conflict copies on node `n`, sorted
/// ("dir", "file", or "link:<target>").
fn kinds(c: &Cluster, n: u16, name: &str) -> Vec<String> {
    let root = c.nodes[n as usize - 1].backing();
    let mut v: Vec<String> = std::fs::read_dir(&root)
        .unwrap()
        .flatten()
        .filter(|e| {
            let f = e.file_name().to_string_lossy().into_owned();
            f == name || f.starts_with(&format!("{name}.syncfs-conflict-"))
        })
        .map(|e| {
            let md = std::fs::symlink_metadata(e.path()).unwrap();
            if md.is_dir() {
                "dir".to_string()
            } else if md.file_type().is_symlink() {
                format!("link:{}", std::fs::read_link(e.path()).unwrap().display())
            } else {
                "file".to_string()
            }
        })
        .collect();
    v.sort();
    v
}

/// Issue #54: node 1's late mkdir of `g` meets node 2's new file `g`:
/// the loser is kept as a conflict copy (Claude, 2026-12-12).
#[test]
fn late_mkdir_at_a_file_keeps_both() {
    require_fuse!();
    let c = late_entry(
        |m| std::fs::create_dir(m.join("g")).unwrap(),
        |m| create_new(&m.join("g"), b"two\n"),
    );
    for n in [1, 2] {
        assert_eq!(kinds(&c, n, "g"), ["dir", "file"], "node {n}");
        assert_eq!(kept(&c, n, "g"), ["two\n"], "node {n}");
    }
}

/// Issue #54: node 1's late symlink `g` meets node 2's: both stay.
#[test]
fn late_symlink_at_a_taken_path_keeps_both() {
    require_fuse!();
    let c = late_entry(
        |m| std::os::unix::fs::symlink("one", m.join("g")).unwrap(),
        |m| std::os::unix::fs::symlink("two", m.join("g")),
    );
    for n in [1, 2] {
        assert_eq!(kinds(&c, n, "g"), ["link:one", "link:two"], "node {n}");
    }
}

/// Issue #54: node 1's late remove of `f` meets node 2's write to it,
/// which node 1 never saw: the written file stays.
#[test]
fn late_remove_of_a_written_file_keeps_it() {
    require_fuse!();
    let c = late_entry(
        |m| std::fs::remove_file(m.join("f")).unwrap(),
        |m| std::fs::write(m.join("f"), b"written\n"),
    );
    for n in [1, 2] {
        assert_eq!(kept(&c, n, "f"), ["written\n"], "node {n}");
    }
}

/// Issue #54: node 1's late write to `f` meets node 2's: both versions
/// stay (one as a conflict copy).
#[test]
fn late_data_write_keeps_both_versions() {
    require_fuse!();
    let c = late_entry(
        |m| std::fs::write(m.join("f"), b"one\n").unwrap(),
        |m| std::fs::write(m.join("f"), b"two\n"),
    );
    for n in [1, 2] {
        assert_eq!(kept(&c, n, "f"), ["one\n", "two\n"], "node {n}");
    }
}

/// Issue #54: node 1's late chmod of `f` meets node 2's write to it:
/// both stay (the loser as a conflict copy).
#[test]
fn late_chmod_of_a_written_file_keeps_both() {
    require_fuse!();
    use std::os::unix::fs::PermissionsExt;
    let c = late_entry(
        |m| std::fs::set_permissions(m.join("f"), std::fs::Permissions::from_mode(0o600)).unwrap(),
        |m| std::fs::write(m.join("f"), b"two\n"),
    );
    for n in [1, 2] {
        assert_eq!(kept(&c, n, "f"), ["initial\n", "two\n"], "node {n}");
    }
}

/// Issue #54: node 1's late exchange of `f` and `g` meets node 2's write
/// to `f`: an exchange drops no file, so nothing is lost.
#[test]
fn late_exchange_loses_nothing() {
    require_fuse!();
    let c = late_entry(
        |m| {
            create_new(&m.join("g"), b"g\n").unwrap();
            std::thread::sleep(Duration::from_millis(500));
            rustix::fs::renameat_with(
                rustix::fs::CWD,
                m.join("f"),
                rustix::fs::CWD,
                m.join("g"),
                rustix::fs::RenameFlags::EXCHANGE,
            )
            .unwrap();
        },
        |m| std::fs::write(m.join("f"), b"two\n"),
    );
    for n in [1, 2] {
        let t = contents(&c.nodes[n as usize - 1].backing());
        let mut v: Vec<&String> = t.values().collect();
        v.sort();
        assert!(v.contains(&&"two\n".to_string()), "node {n}: {t:?}");
        assert!(v.contains(&&"g\n".to_string()), "node {n}: {t:?}");
    }
}

/// Issue #54: the stamp outlives a restart. Node 2 makes symlink `g`
/// after the gap and restarts before applying node 1's late symlink `g`
/// (node 1 restarts too): both still see the collision and keep both.
#[test]
fn late_create_after_a_restart_keeps_both() {
    require_fuse!();
    let (mut c, gate) = gap_cluster("2s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::write(&gate, b"1").unwrap();
    std::os::unix::fs::symlink("one", m1.join("g")).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    c.node(1).stop();
    eventually("symlink g on node 2", || {
        std::os::unix::fs::symlink("two", m2.join("g"))
    });
    c.node(2).stop();
    c.node(2).start();
    std::fs::remove_file(&gate).unwrap();
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
    for n in [1, 2] {
        assert_eq!(kinds(&c, n, "g"), ["link:one", "link:two"], "node {n}");
    }
}

/// Issue #54: node 1's late hard link `g` to `f` meets node 2's new file
/// `g`: both stay.
#[test]
fn late_link_at_a_taken_path_keeps_both() {
    require_fuse!();
    let c = late_entry(
        |m| std::fs::hard_link(m.join("f"), m.join("g")).unwrap(),
        |m| create_new(&m.join("g"), b"two\n"),
    );
    for n in [1, 2] {
        assert_eq!(kept(&c, n, "g"), ["initial\n", "two\n"], "node {n}");
    }
}

/// Issue #54: node 1's late file `g` meets node 2's new directory `g`
/// (with a file in it): both are kept.
#[test]
fn late_file_at_a_dir_keeps_both() {
    require_fuse!();
    let c = late_entry(
        |m| create_new(&m.join("g"), b"one\n").unwrap(),
        |m| {
            std::fs::create_dir(m.join("g"))?;
            create_new(&m.join("g/x"), b"x\n")
        },
    );
    for n in [1, 2] {
        assert_eq!(kinds(&c, n, "g"), ["dir", "file"], "node {n}");
        let t = contents(&c.nodes[n as usize - 1].backing());
        assert_eq!(
            t.iter()
                .filter(|(_, v)| *v == "x\n" || *v == "one\n")
                .count(),
            2,
            "node {n}: {t:?}"
        );
    }
}

/// Issue #54: the redirect of a losing directory outlives a restart.
/// Node 1's late file `g` beats node 2's directory `g` on node 1, which
/// keeps the directory at its conflict name; node 1 restarts, and node 2's
/// later file in `g` (made before node 2 heard of node 1's file) still
/// lands in that directory.
#[test]
fn late_dir_redirect_survives_a_restart() {
    require_fuse!();
    let (mut c, gate) = gap_cluster("2s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::write(&gate, b"1").unwrap();
    create_new(&m1.join("g"), b"one\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    c.node(1).stop();
    eventually("mkdir g on node 2", || std::fs::create_dir(m2.join("g")));
    create_new(&m2.join("g/x"), b"x\n").unwrap();
    c.node(1).start();
    // Node 1 applies node 2's directory (it loses to node 1's written
    // file there) and `g/x`; node 2 still holds node 1's entries.
    eventually("node 1 has g/x in the conflict directory", || {
        let t = contents(&c.node(1).backing());
        if t.iter().any(|(k, v)| k.ends_with("/x") && v == "x\n") {
            Ok(())
        } else {
            Err(std::io::Error::other(format!("{t:?}")))
        }
    });
    c.node(1).stop();
    create_new(&m2.join("g/y"), b"y\n").unwrap();
    c.node(1).start();
    std::fs::remove_file(&gate).unwrap();
    c.converge("both back");
    wait_same_tree(&c, 1, 2);
    for n in [1, 2] {
        assert_eq!(kinds(&c, n, "g"), ["dir", "file"], "node {n}");
        let t = contents(&c.nodes[n as usize - 1].backing());
        assert_eq!(
            t.get("g").map(String::as_str),
            Some("one\n"),
            "node {n}: {t:?}"
        );
        let inside: Vec<&str> = t
            .iter()
            .filter(|(k, _)| k.starts_with("g.syncfs-conflict-"))
            .map(|(_, v)| v.as_str())
            .collect();
        assert_eq!(inside, ["x\n", "y\n"], "node {n}: {t:?}");
    }
}

/// Issue #54: node 1's late chmod of directory `d` meets node 2's: an
/// attribute change is a write, so the newer stays on `d` and the other
/// is kept as an empty directory at a conflict name with its attributes.
#[test]
fn late_dir_attr_change_keeps_an_empty_conflict_dir() {
    require_fuse!();
    use std::os::unix::fs::PermissionsExt;
    let (mut c, gate) = gap_cluster("2s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::create_dir(m1.join("d")).unwrap();
    eventually("d on node 2", || {
        std::fs::metadata(c.node(2).backing().join("d")).map(|_| ())
    });
    std::fs::write(&gate, b"1").unwrap();
    std::fs::set_permissions(m1.join("d"), std::fs::Permissions::from_mode(0o700)).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    c.node(1).stop();
    eventually("chmod d on node 2", || {
        std::fs::set_permissions(m2.join("d"), std::fs::Permissions::from_mode(0o750))
    });
    std::fs::remove_file(&gate).unwrap();
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
    for n in [1u16, 2] {
        let root = c.nodes[n as usize - 1].backing();
        let mut modes: Vec<(bool, u32)> = std::fs::read_dir(&root)
            .unwrap()
            .flatten()
            .filter(|e| {
                let f = e.file_name().to_string_lossy().into_owned();
                f == "d" || f.starts_with("d.syncfs-conflict-")
            })
            .map(|e| {
                let md = std::fs::symlink_metadata(e.path()).unwrap();
                assert!(md.is_dir(), "node {n}: {:?}", e.path());
                (e.file_name() == "d", md.permissions().mode() & 0o777)
            })
            .collect();
        modes.sort();
        assert_eq!(modes, [(false, 0o700), (true, 0o750)], "node {n}");
    }
}

/// Issue #54: node 1's late xattr on `f` meets node 2's write to it: an
/// attribute change counts as a write, so the loser is kept as a
/// whole-file conflict copy (Claude, 2026-12-12).
#[test]
fn late_xattr_on_a_written_file_keeps_both() {
    require_fuse!();
    let c = late_entry(
        |m| {
            rustix::fs::setxattr(
                m.join("f"),
                "user.k",
                b"one",
                rustix::fs::XattrFlags::empty(),
            )
            .unwrap()
        },
        |m| std::fs::write(m.join("f"), b"two\n"),
    );
    for n in [1, 2] {
        assert_eq!(kept(&c, n, "f"), ["initial\n", "two\n"], "node {n}");
        let root = c.nodes[n as usize - 1].backing();
        let with: Vec<String> = std::fs::read_dir(&root)
            .unwrap()
            .flatten()
            .filter(|e| {
                let mut b = [0u8; 16];
                rustix::fs::lgetxattr(e.path(), "user.k", &mut b).is_ok()
            })
            .map(|e| std::fs::read_to_string(e.path()).unwrap_or_default())
            .collect();
        assert_eq!(with, ["initial\n"], "node {n}");
    }
}

/// (is `d`, mode, `user.k`, `user.j`, entries).
type DirState = (bool, u32, Option<Vec<u8>>, Option<Vec<u8>>, usize);

/// Node 1 does `one` to directory `d` (which has `user.j` set before) and
/// stops before node 2 applies it; node 2 does `two` to `d`. Then they
/// meet. Returns, for each node, `d` and its conflict directories,
/// sorted (issue #54).
fn late_dir(
    one: impl Fn(&std::path::Path),
    two: impl Fn(&std::path::Path) -> std::io::Result<()>,
) -> [Vec<DirState>; 2] {
    use std::os::unix::fs::PermissionsExt;
    let (mut c, gate) = gap_cluster("2s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::create_dir(m1.join("d")).unwrap();
    eventually("d on node 2", || {
        std::fs::metadata(c.node(2).backing().join("d")).map(|_| ())
    });
    rustix::fs::setxattr(
        m1.join("d"),
        "user.j",
        b"base",
        rustix::fs::XattrFlags::empty(),
    )
    .unwrap();
    eventually("user.j on node 2", || {
        let mut b = [0u8; 8];
        rustix::fs::getxattr(c.node(2).backing().join("d"), "user.j", &mut b)
            .map(|_| ())
            .map_err(Into::into)
    });
    std::fs::write(&gate, b"1").unwrap();
    one(&m1.join("d"));
    std::thread::sleep(Duration::from_millis(300));
    c.node(1).stop();
    eventually("node 2's change to d", || two(&m2.join("d")));
    std::fs::remove_file(&gate).unwrap();
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
    [1u16, 2].map(|n| {
        let root = c.nodes[n as usize - 1].backing();
        let mut got: Vec<_> = std::fs::read_dir(&root)
            .unwrap()
            .flatten()
            .filter(|e| {
                let f = e.file_name().to_string_lossy().into_owned();
                f == "d" || f.starts_with("d.syncfs-conflict-")
            })
            .map(|e| {
                assert!(e.path().is_dir(), "node {n}: {:?}", e.path());
                let get = |name| {
                    let mut b = [0u8; 16];
                    rustix::fs::lgetxattr(e.path(), name, &mut b)
                        .ok()
                        .map(|l| b[..l].to_vec())
                };
                let mode = std::fs::metadata(e.path()).unwrap().permissions().mode() & 0o777;
                let kids = std::fs::read_dir(e.path()).unwrap().count();
                (
                    e.file_name() == "d",
                    mode,
                    get("user.k"),
                    get("user.j"),
                    kids,
                )
            })
            .collect();
        got.sort();
        got
    })
}

fn set_k(p: &std::path::Path, v: &[u8]) -> rustix::io::Result<()> {
    rustix::fs::setxattr(p, "user.k", v, rustix::fs::XattrFlags::empty())
}

fn chmod(p: &std::path::Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode))
}

/// Issue #54: node 1's late xattr on directory `d` meets node 2's xattr
/// on it: the newer change (node 2's, same seq, higher node) stays on
/// `d`, and an empty conflict directory carries the losing xattr
/// (Claude, 2026-12-12 15:45).
#[test]
fn late_xattr_on_a_written_dir_keeps_an_empty_conflict_dir() {
    require_fuse!();
    let got = late_dir(
        |d| set_k(d, b"one").unwrap(),
        |d| set_k(d, b"two").map_err(Into::into),
    );
    let want = vec![
        (false, 0o755, Some(b"one".to_vec()), None, 0),
        (
            true,
            0o755,
            Some(b"two".to_vec()),
            Some(b"base".to_vec()),
            0,
        ),
    ];
    assert_eq!(got, [want.clone(), want]);
}

/// Issue #54: node 1's late chmod of `d` meets node 2's xattr on it.
/// Node 2's wins; the directory ends with node 2's xattr and mode (the
/// xattr entry carries the mode), and node 1's chmod is kept on an empty
/// conflict directory (Claude, 2026-12-12 16:13).
#[test]
fn late_dir_chmod_meets_an_xattr_change() {
    require_fuse!();
    let got = late_dir(
        |d| chmod(d, 0o700).unwrap(),
        |d| set_k(d, b"two").map_err(Into::into),
    );
    let want = vec![
        (false, 0o700, None, Some(b"base".to_vec()), 0),
        (
            true,
            0o755,
            Some(b"two".to_vec()),
            Some(b"base".to_vec()),
            0,
        ),
    ];
    assert_eq!(got, [want.clone(), want]);
}

/// Issue #54: node 1's late xattr on `d` meets node 2's chmod of it.
/// Node 2's wins; the directory ends with node 2's mode and without the
/// xattr (the attribute entry carries the full xattr set), and node 1's
/// xattr is kept on an empty conflict directory (Claude, 2026-12-12 16:13).
#[test]
fn late_dir_xattr_meets_a_chmod() {
    require_fuse!();
    let got = late_dir(|d| set_k(d, b"one").unwrap(), |d| chmod(d, 0o750));
    let want = vec![
        (false, 0o755, Some(b"one".to_vec()), None, 0),
        (true, 0o750, None, Some(b"base".to_vec()), 0),
    ];
    assert_eq!(got, [want.clone(), want]);
}

/// Issue #54: while the cluster is not on protocol 8 (a node is capped at
/// 7), an xattr change fails with ENOTSUP; other writes go ahead.
#[test]
fn xattr_change_is_refused_while_a_node_is_on_7() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Daemon],
        &["--lock-lease-timeout", "1s", "--lock-wait", "5s"],
    );
    std::fs::write(c.node(1).backing().join("f"), b"initial\n").unwrap();
    std::fs::write(c.node(2).backing().join("f"), b"initial\n").unwrap();
    c.node(3).args.push("--max-protocol".into());
    c.node(3).args.push("7".into());
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let f = c.node(1).mnt().join("f");
    let r = rustix::fs::setxattr(&f, "user.k", b"v", rustix::fs::XattrFlags::empty());
    assert_eq!(r, Err(rustix::io::Errno::NOTSUP));
    std::fs::write(&f, b"still writable\n").unwrap();
}

/// Issue #40: a cluster held at protocol 7 (a node is capped at 7) still
/// replicates creates, writes, directories, chmod of a file and of a
/// directory, symlinks, renames and removes; xattr changes are refused.
#[test]
fn a_cluster_held_at_7_still_replicates_changes() {
    require_fuse!();
    use std::os::unix::fs::PermissionsExt;
    use Kind::{Daemon, Mount};
    let mut c = Cluster::build(
        &[Mount, Mount, Daemon],
        &["--lock-lease-timeout", "1s", "--lock-wait", "5s"],
    );
    c.node(3).args.push("--max-protocol".into());
    c.node(3).args.push("7".into());
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let m1 = c.node(1).mnt();
    let m2 = c.node(2).mnt();
    let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o7777;
    let b2 = c.node(2).backing();
    let b1 = c.node(1).backing();

    std::fs::write(m1.join("a"), b"one\n").unwrap();
    std::fs::create_dir(m2.join("d")).unwrap();
    std::fs::write(m2.join("d/g"), b"g\n").unwrap();
    wait_same_tree(&c, 1, 2);
    std::fs::write(m2.join("a"), b"two\n").unwrap();
    std::fs::set_permissions(m1.join("a"), std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::set_permissions(m2.join("d"), std::fs::Permissions::from_mode(0o700)).unwrap();
    std::os::unix::fs::symlink("a", m1.join("l")).unwrap();
    wait_same_tree(&c, 1, 2);
    wait_for("node 2 has the chmod of a", || {
        (mode(&b2.join("a")) == 0o600).then_some(())
    });
    wait_for("node 1 has the chmod of d", || {
        (mode(&b1.join("d")) == 0o700).then_some(())
    });
    std::fs::rename(m1.join("a"), m1.join("a2")).unwrap();
    std::fs::rename(m2.join("d/g"), m2.join("g2")).unwrap();
    wait_for("renames reach the peers", || {
        (b2.join("a2").exists()
            && !b2.join("a").exists()
            && b1.join("g2").exists()
            && !b1.join("d/g").exists())
        .then_some(())
    });
    std::fs::remove_file(m1.join("g2")).unwrap();
    std::fs::remove_dir(m2.join("d")).unwrap();
    wait_for("removes reach the peers", || {
        (!b2.join("g2").exists() && !b1.join("d").exists()).then_some(())
    });
    let r = rustix::fs::setxattr(
        m1.join("a2"),
        "user.k",
        b"v",
        rustix::fs::XattrFlags::empty(),
    );
    assert_eq!(r, Err(rustix::io::Errno::NOTSUP));
    wait_same_tree(&c, 1, 2);
    assert_eq!(c.peer_field(1, 2, "session_protocol"), 7);
    assert_eq!(c.peer_field(1, 3, "session_protocol"), 7);
    for n in [1, 2] {
        assert_eq!(in_sync(&c, n)["in_sync"], true);
    }
}

/// Issue #70: `repl_reconnect_wait` sets how long a change waits after a
/// reconnect before it is refused while this node has not caught up.
#[test]
fn reconnect_wait_setting_lengthens_the_wait_before_refusal() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &[]);
    let hold = c.node(1).dir.join("hold-apply");
    c.node(1).stop();
    // freshness_timeout above the reconnect wait, so it does not cap it.
    let i = c
        .node(1)
        .args
        .iter()
        .position(|a| a == "--freshness-timeout")
        .unwrap();
    c.node(1).args[i + 1] = "15s".into();
    c.node(1).args.push("--repl-reconnect-wait".into());
    c.node(1).args.push("6s".into());
    c.node(1)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), hold.display().to_string()));
    c.node(1).start();
    c.converge("node 1 back");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());

    c.node(1).signal(libc::SIGSTOP);
    eventually("node 1 seen down", || {
        (c.peer_field(2, 1, "state") == "down")
            .then_some(())
            .ok_or_else(|| std::io::Error::other("still up"))
    });
    std::fs::write(m2.join("f0"), b"two\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    c.node(3).kill();
    c.node(3).start();
    c.node(2).stop();
    c.node(2).start();
    std::fs::write(&hold, b"").unwrap();
    c.node(1).signal(libc::SIGCONT);
    c.converge("node 1 resumed");
    std::thread::sleep(LEASE + Duration::from_millis(100));

    let t = Instant::now();
    let first = errno(std::fs::write(m1.join("f0"), b"one\n"));
    let took = t.elapsed();
    eprintln!("write while not caught up: {first:?} after {took:?}");
    assert_eq!(first, Some(libc::EBUSY), "accepted before catching up");
    // With the default 2 s wait the refusal comes after about 2 s.
    assert!(
        took >= Duration::from_millis(5500) && took < Duration::from_secs(12),
        "refused after {took:?}, expected about 6 s"
    );
    std::fs::remove_file(&hold).unwrap();
}

/// Issue #70: the five timeouts are fixed at start, so a reload that
/// changes one is refused and nothing changes.
#[test]
fn reload_refuses_changes_to_the_timeouts_fixed_at_start() {
    require_fuse!();
    let mut c = reload_cluster(&[Kind::Mount, Kind::Mount, Kind::Daemon]);
    let n1 = c.node(1);
    for (i, opt) in [
        "repl_reconnect_wait=1s",
        "repl_late_version_wait=1s",
        "repl_rpc_timeout=5s",
        "net_handshake_timeout=3s",
        "store_flush_interval=200ms",
    ]
    .iter()
    .enumerate()
    {
        let out = n1.remount(opt);
        assert!(out.status.success(), "{out:?}");
        let log = n1.wait_reloads(i + 1);
        assert!(
            log.contains("reload refused, nothing changed"),
            "{opt}: {log}"
        );
        let key = opt.split('=').next().unwrap();
        assert!(log.contains(&format!("{key}: ")), "{opt}: {log}");
    }
    let cfg = n1.status("config").unwrap();
    assert_eq!(cfg["repl_reconnect_wait"], "2s", "{cfg:#}");
    assert_eq!(cfg["store_flush_interval"], "100ms", "{cfg:#}");
}

/// Issue #69: the lease on the lock reserved for a create for writing
/// lapses after the create is journaled and before `open_created`. The
/// open then asks the voters again, fails with EROFS, and the empty file
/// is left. SYNCFS_TEST_HOLD_CREATED holds that window open.
#[test]
fn repro69_lease_lapses_between_reserved_lock_and_open_of_a_create() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Daemon, Daemon], "2s", &[]);
    let hold = c.node(1).dir.join("hold-created");
    c.node(1).stop();
    c.node(1).env.push((
        "SYNCFS_TEST_HOLD_CREATED".into(),
        hold.display().to_string(),
    ));
    c.node(1).start();
    c.converge("node 1 back");
    std::thread::sleep(LEASE + Duration::from_millis(100));
    let mnt = c.node(1).mnt();
    let backing = c.node(1).backing();
    std::fs::write(&hold, b"").unwrap();

    let m = mnt.join("n69");
    let creator = std::thread::spawn(move || {
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&m)
    });
    // The create is journaled while it waits at the hold.
    eventually("create journaled", || {
        backing
            .join("n69")
            .exists()
            .then_some(())
            .ok_or_else(|| std::io::Error::other("not yet"))
    });
    // Lose the quorum, then let the 1 s lease lapse.
    c.node(2).signal(libc::SIGSTOP);
    c.node(3).signal(libc::SIGSTOP);
    std::thread::sleep(LEASE + Duration::from_millis(500));
    let locks = c.node(1).status("locks").unwrap();
    eprintln!("locks while held: {}", locks["held"]);
    std::fs::remove_file(&hold).unwrap();
    let opened = creator.join().unwrap();
    let r = opened.as_ref().err().and_then(|e| e.raw_os_error());
    eprintln!("create for writing returned {r:?}");
    assert_eq!(
        r, None,
        "create should succeed (bug: EROFS after journaling)"
    );
    // The lease is still lapsed: the first write must fail with EROFS.
    use std::io::Write;
    let mut f = opened.unwrap();
    let w = errno(f.write_all(b"first\n"));
    eprintln!("first write while voters stopped: {w:?}");
    assert_eq!(w, Some(libc::EROFS), "write while the lease is lapsed");
    c.node(2).signal(libc::SIGCONT);
    c.node(3).signal(libc::SIGCONT);
    c.converge("healed");
    // Once the quorum is back, writing on the lapsed handle returns EIO (#139);
    // reopening acquires a fresh lease and writes work.
    assert_eq!(errno(f.write_all(b"after heal\n")), Some(libc::EIO));
    drop(f);
    let mut f = open_rw(&mnt.join("n69")).unwrap();
    f.write_all(b"after heal\n").unwrap();
    f.sync_all().unwrap();
    drop(f);
    std::thread::sleep(LEASE + Duration::from_millis(500));
    let locks = c.node(1).status("locks").unwrap();
    eprintln!("locks after close: {}", locks["held"]);
    assert_eq!(locks["held"], 0, "leaked hold: {locks:#}");
}

/// Issue #57 (#42 test 2): node 1 renames f to g and dies before node 2
/// applies it; node 2 writes f. After node 1 returns, the nodes must
/// converge. Guards #57, fixed by #54 (commit 30488ab: prepare_rename
/// adopts the id of an untouched pre-existing file).
#[test]
fn handoff_gap_write_to_a_peers_rename_source_converges() {
    require_fuse!();
    let (mut c, gate) = gap_cluster("30s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::write(&gate, b"1").unwrap();
    std::fs::rename(m1.join("f"), m1.join("g")).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    c.node(1).kill();
    let _ = std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(m2.join("f"))
        .and_then(|mut f| std::io::Write::write_all(&mut f, b"written after\n"));
    std::thread::sleep(Duration::from_millis(500));
    eprintln!(
        "after write: n1 {:?} n2 {:?}",
        contents(&c.node(1).backing()),
        contents(&c.node(2).backing())
    );
    std::fs::remove_file(&gate).unwrap();
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
    eprintln!(
        "end: n1 {:?} n2 {:?}",
        contents(&c.node(1).backing()),
        contents(&c.node(2).backing())
    );
}

/// Issue #56: node 1 removes the empty directory d and stops cleanly
/// before node 2 applies it; node 2, after the gap timeout, makes `child`
/// inside d. When node 1 returns, its late rmdir meets a directory that
/// is no longer empty: d and the new child stay on every node.
fn late_rmdir_with_new_child(child: &str, kill: bool) {
    let (mut c, gate) = gap_cluster("2s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::create_dir(m1.join("d")).unwrap();
    wait_for("node 2 has d", || {
        c.node(2).backing().join("d").is_dir().then_some(())
    });
    std::fs::write(&gate, b"1").unwrap();
    std::fs::remove_dir(m1.join("d")).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    if kill {
        c.node(1).kill();
    } else {
        c.node(1).stop();
    }
    let at = m2.join("d").join(child);
    eventually("node 2 makes the child after the gap", || {
        if child == "s" {
            std::fs::create_dir(&at)
        } else {
            std::fs::write(&at, b"child\n")
        }
    });
    std::fs::remove_file(&gate).unwrap();
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
    for n in [1, 2] {
        let t = tree(&c.node(n).backing());
        assert!(t.contains_key("d"), "node {n} lost d: {t:?}");
        let p = format!("d/{child}");
        assert!(t.contains_key(&p), "node {n} lost {p}: {t:?}");
    }
    if child == "x" {
        for n in [1, 2] {
            assert_eq!(kept(&c, n, "d/x"), ["child\n"], "node {n}");
        }
    }
}

/// Issue #56: a new file d/x made during the gap survives node 1's late
/// rmdir of d, on both nodes (node 1 stopped cleanly).
#[test]
fn late_rmdir_of_a_dir_with_a_new_file_keeps_both() {
    require_fuse!();
    late_rmdir_with_new_child("x", false);
}

/// Issue #56: a new subdirectory d/s made during the gap survives node
/// 1's late rmdir of d, on both nodes (node 1 stopped cleanly).
#[test]
fn late_rmdir_of_a_dir_with_a_new_subdir_keeps_both() {
    require_fuse!();
    late_rmdir_with_new_child("s", false);
}

/// Issue #56: the same with node 1 killed instead of stopped.
#[test]
fn late_rmdir_of_a_dir_with_a_new_file_keeps_both_after_a_kill() {
    require_fuse!();
    late_rmdir_with_new_child("x", true);
}

/// Issue #106: node 1 removes the empty directory d and stops (or is
/// killed) before node 2 applies it; node 2, after the gap timeout,
/// renames f into d (d/f). Both nodes must end with the same tree.
fn late_rmdir_with_renamed_in_child(kill: bool) {
    let (mut c, gate) = gap_cluster("2s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::create_dir(m1.join("d")).unwrap();
    wait_for("node 2 has d", || {
        c.node(2).backing().join("d").is_dir().then_some(())
    });
    std::fs::write(&gate, b"1").unwrap();
    std::fs::remove_dir(m1.join("d")).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    if kill {
        c.node(1).kill();
    } else {
        c.node(1).stop();
    }
    eventually("node 2 renames f into d after the gap", || {
        std::fs::rename(m2.join("f"), m2.join("d/f"))
    });
    std::fs::remove_file(&gate).unwrap();
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
    for n in [1, 2] {
        assert_eq!(kept(&c, n, "d/f"), ["initial\n"], "node {n}");
    }
}

/// Issue #106: f renamed into d during the gap survives node 1's late
/// rmdir of d, on both nodes (node 1 stopped cleanly).
#[test]
fn late_rmdir_of_a_dir_a_peer_renamed_a_file_into_keeps_both() {
    require_fuse!();
    late_rmdir_with_renamed_in_child(false);
}

/// Issue #106: the same with node 1 killed instead of stopped.
#[test]
fn late_rmdir_of_a_dir_a_peer_renamed_a_file_into_keeps_both_after_a_kill() {
    require_fuse!();
    late_rmdir_with_renamed_in_child(true);
}

/// Issue #105: node 1 renames the empty directory d to e and stops (or
/// is killed) before node 2 applies it; node 2, after the gap timeout,
/// makes `child` inside d. Both nodes must end with the same tree.
fn late_dir_rename_with_new_child(child: &str, kill: bool) {
    let (mut c, gate) = gap_cluster("2s");
    let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
    std::fs::create_dir(m1.join("d")).unwrap();
    wait_for("node 2 has d", || {
        c.node(2).backing().join("d").is_dir().then_some(())
    });
    std::fs::write(&gate, b"1").unwrap();
    std::fs::rename(m1.join("d"), m1.join("e")).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    if kill {
        c.node(1).kill();
    } else {
        c.node(1).stop();
    }
    let at = m2.join("d").join(child);
    eventually("node 2 makes the child after the gap", || {
        if child == "s" {
            std::fs::create_dir(&at)
        } else {
            std::fs::write(&at, b"child\n")
        }
    });
    std::fs::remove_file(&gate).unwrap();
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);
}

/// Issue #105: a new file d/x made during the gap follows node 1's late
/// rename of d to e, on both nodes (node 1 stopped cleanly).
#[test]
fn late_rename_of_a_dir_with_a_new_file_converges() {
    require_fuse!();
    late_dir_rename_with_new_child("x", false);
}

/// Issue #105: a new subdirectory d/s made during the gap follows node
/// 1's late rename of d to e, on both nodes (node 1 stopped cleanly).
#[test]
fn late_rename_of_a_dir_with_a_new_subdir_converges() {
    require_fuse!();
    late_dir_rename_with_new_child("s", false);
}

/// Issue #105: the new-file case with node 1 killed instead of stopped.
#[test]
fn late_rename_of_a_dir_with_a_new_file_converges_after_a_kill() {
    require_fuse!();
    late_dir_rename_with_new_child("x", true);
}

/// Issue #46: a write that is slow only because node 2's process did not
/// run (a scheduling stall, seen as a pause) must not fail the 500 ms
/// check. Node 2 is stopped for about 800 ms while a timed write is in
/// flight, as the CI failure's 816 ms write would be.
#[test]
fn reconnect_wait_check_ignores_a_pause_during_the_write() {
    reconnect_wait_check(false);
}

/// Continues nodes that a test stopped, even if the test panics, so a
/// failure does not leave stopped processes behind.
struct ContinueOnDrop(Vec<i32>);

impl Drop for ContinueOnDrop {
    fn drop(&mut self) {
        for &pid in &self.0 {
            unsafe { libc::kill(pid, libc::SIGCONT) };
        }
    }
}

/// As `reconnect_wait_check_ignores_a_pause_during_the_write`, but on the
/// first attempt of each round node 1 and node 3 are stopped during node
/// 2's pause (issue #119). Node 2 then resumes without quorum, and the
/// write in flight is refused with EROFS, as in the CI failure. The peers
/// are continued after that write returns, and also if the test panics.
/// Later attempts of the same round leave the peers running, so the
/// repeated pause can succeed.
#[test]
fn reconnect_wait_check_ignores_a_pause_during_the_write_with_peers_stopped() {
    reconnect_wait_check(true);
}

/// Waits until node 2's peers are connected again, node 2 has quorum, and
/// it is no longer rejoining. The same wait #116 uses between rounds.
fn wait_node2_peers_back(c: &mut Cluster, round: usize) {
    c.converge("node 2's peers back after the pause");
    let t = Instant::now();
    loop {
        let rejoining = c
            .node(2)
            .status("replication")
            .map(|r| r["rejoining"] == true);
        if rejoining == Some(false) {
            break;
        }
        assert!(
            t.elapsed() < CONVERGE,
            "node 2 still rejoining {CONVERGE:?} after its peers came back (round {round})"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn reconnect_wait_check(stop_peers_once: bool) {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    let m2 = c.node(2).mnt();
    std::fs::write(m2.join("f"), b"warm").unwrap();
    let short = Duration::from_millis(500);
    let peer_pids = [
        c.node(1).child.as_ref().unwrap().id() as i32,
        c.node(3).child.as_ref().unwrap().id() as i32,
    ];
    // Issue #119, option 1: the write in flight during the pause can be
    // refused with EROFS when node 2 resumes before its peers are back
    // and it has no quorum. That refusal is designed. Repeat the round
    // with a fresh pause, up to 3 attempts, after the same wait #116
    // uses. A round that keeps getting EROFS fails at that limit.
    const ATTEMPTS: usize = 3;
    for round in 0..3 {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let pid = c.node(2).child.as_ref().unwrap().id() as i32;
            let path = m2.clone();
            let before = node2_log_lines(&c);
            let h = std::thread::spawn(move || {
                let t = Instant::now();
                let r = std::fs::write(path.join("f"), format!("stall{round}"));
                (t.elapsed(), r)
            });
            unsafe { libc::kill(pid, libc::SIGSTOP) };
            let stop_peers = stop_peers_once && attempt == 1;
            let _continue = if stop_peers {
                for &peer in &peer_pids {
                    unsafe { libc::kill(peer, libc::SIGSTOP) };
                }
                Some(ContinueOnDrop(peer_pids.to_vec()))
            } else {
                None
            };
            std::thread::sleep(Duration::from_millis(800));
            unsafe { libc::kill(pid, libc::SIGCONT) };
            let joined = h.join();
            // Continue the peers before any wait or panic.
            drop(_continue);
            let (wall, wrote) = joined.expect("writer thread panicked");
            match wrote {
                Ok(()) => {
                    // The same accounting reconnect_waits_are_short applies to a write.
                    let counted = counted_write_time(&c, wall, before);
                    eprintln!(
                        "stall round {round} attempt {attempt}: wall {wall:?}, counted {counted:?}"
                    );
                    assert!(
                        counted < short,
                        "round {round}: write counted {counted:?} (wall {wall:?}), over {short:?}"
                    );
                    break;
                }
                Err(e) if e.raw_os_error() == Some(libc::EROFS) => {
                    assert!(
                        attempt < ATTEMPTS,
                        "round {round}: the write in flight during the pause was refused with EROFS on all {ATTEMPTS} attempts"
                    );
                    eprintln!(
                        "stall round {round} attempt {attempt}: EROFS; waiting for peers and repeating the round"
                    );
                    wait_node2_peers_back(&mut c, round);
                }
                Err(e) => panic!("round {round}: write failed: {e}"),
            }
        }
        // Issue #116, option 1: the pause drops node 2's peers. Before the
        // next write is timed, wait until they are connected again, node 2
        // has quorum, and it is no longer rejoining (caught up). Otherwise
        // the next write can count the reconnect wait, or fail with EROFS
        // while node 2 has no quorum.
        if round < 2 {
            wait_node2_peers_back(&mut c, round);
        }
    }
}

/// Issue #28: a higher-numbered node creates a file (its create session's
/// version is unannounced, so voters drop it in VersionTable::on_release) and
/// a lower-numbered node overwrites it before applying the creator's Data
/// entry. Because version::next runs before lock handoff (wait_applied), the
/// lower-numbered node picks (seq 1, node 1) < (seq 1, node 3); peers discard
/// the overwrite as superseded and a subsequent locked read sees the stale
/// creation content.
#[test]
fn overwrite_after_create_is_visible_under_lock() {
    require_fuse!();
    use std::io::{Read, Seek, SeekFrom, Write};
    let mut c = Cluster::build(
        &[Kind::Mount, Kind::Mount, Kind::Mount],
        &[
            "--lock-lease-timeout",
            "1s",
            "--lock-wait",
            "5s",
            "--freshness-timeout",
            "2s",
        ],
    );
    let hold = c._tmp.path().join("hold-apply-n1");
    c.node(1)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), hold.display().to_string()));
    c.node(2)
        .env
        .push(("SYNCFS_TEST_HOLD_APPLY".into(), hold.display().to_string()));
    c.start_all();
    c.converge("start");
    std::thread::sleep(LEASE + Duration::from_millis(100));

    let (m1, m2, m3) = (c.node(1).mnt(), c.node(2).mnt(), c.node(3).mnt());

    // 1. Node 3 creates f and writes v(1, 3), keeping it open so Entry::Create
    //    replicates to node 1 before Entry::Data is journaled.
    let mut f3 = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(m3.join("f"))
        .unwrap();
    f3.write_all(b"from-node-3\n").unwrap();
    f3.flush().unwrap();

    // 2. Wait until node 1 has applied Entry::Create (file exists, local_version == None).
    eventually("node 1 sees created file", || {
        std::fs::metadata(m1.join("f")).map(|_| ())
    });

    // 3. Hold apply on node 1, then close on node 3 so Entry::Data v(1, 3) is
    //    queued on node 1 and LockRelease (with unannounced v(1, 3)) is dropped
    //    by voters' VersionTable::on_release.
    std::fs::write(&hold, b"").unwrap();
    drop(f3);
    std::thread::sleep(Duration::from_millis(150));

    // 4. Node 1 opens f for writing: acquires lock (voters know nothing,
    //    local_version is None -> announces v(1, 1)), then blocks on handoff
    //    waiting for node 3's Entry::Data.
    let p1 = m1.join("f");
    let writer = std::thread::spawn(move || {
        let mut f1 = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&p1)
            .unwrap();
        let mut before = String::new();
        f1.read_to_string(&mut before).unwrap();
        f1.seek(SeekFrom::Start(0)).unwrap();
        f1.set_len(0).unwrap();
        f1.write_all(b"from-node-1\n").unwrap();
        drop(f1);
        before
    });

    // 5. Let node 1 confirm v(1, 1) and enter handoff wait, then release apply.
    std::thread::sleep(Duration::from_millis(200));
    std::fs::remove_file(&hold).unwrap();
    let seen_by_n1 = writer.join().expect("node 1 writer panicked");
    assert_eq!(
        seen_by_n1, "from-node-3\n",
        "node 1 handoff should see node 3 create"
    );

    // 6. Locked reads (O_RDWR) on node 3 and node 2 must see node 1's overwrite.
    let mut got3 = String::new();
    open_rw(&m3.join("f"))
        .unwrap()
        .read_to_string(&mut got3)
        .unwrap();
    assert_eq!(
        got3, "from-node-1\n",
        "stale read under lock on node 3: saw {got3:?}"
    );

    let mut got2 = String::new();
    open_rw(&m2.join("f"))
        .unwrap()
        .read_to_string(&mut got2)
        .unwrap();
    assert_eq!(
        got2, "from-node-1\n",
        "stale read under lock on node 2: saw {got2:?}"
    );
}

/// Issue #140: the soak opens files without O_CLOEXEC. A node restarted
/// while such a descriptor is open inherits it, so the writer's close does
/// not release the handle. A later rename then moves the still-held path
/// lock to the destination. After the application closes and renames, no
/// write session and no path lock should remain.
#[test]
fn p140_restarted_node_does_not_keep_a_closed_writers_lock_after_rename() {
    require_fuse!();
    use std::os::fd::AsRawFd;
    use Kind::Mount;
    let mut c = Cluster::new(&[Mount, Mount, Mount]);
    c.converge("start");
    let m1 = c.node(1).mnt();
    std::fs::write(m1.join("f0"), b"hello").unwrap();
    c.converge("created");
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(m1.join("f0"))
        .unwrap();
    // Opened the way tests/soak.rs opens files now: with O_CLOEXEC, so a
    // restarted daemon does not inherit this descriptor (issue #148).
    let fd = f.as_raw_fd();
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    assert!(flags >= 0);
    assert_ne!(flags & libc::FD_CLOEXEC, 0, "std opens are close-on-exec");
    let soak = include_str!("soak.rs");
    for call in [
        "OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::CLOEXEC",
        "OFlags::RDWR | OFlags::CLOEXEC",
        "OFlags::RDONLY | OFlags::CLOEXEC",
    ] {
        assert!(
            soak.contains(call),
            "issue #148: tests/soak.rs must open with O_CLOEXEC: {call}"
        );
    }
    use std::io::Write;
    (&f).write_all(b"world").unwrap();

    c.node(3).stop();
    c.node(3).start();
    c.converge("node 3 restarted");

    drop(f);
    std::fs::rename(m1.join("f0"), m1.join("f1")).unwrap();
    std::thread::sleep(Duration::from_millis(800));

    let st = c.node(1).status("replication").unwrap();
    let sessions = st["open_sessions"].as_u64().unwrap_or(0);
    assert_eq!(
        sessions, 0,
        "issue #140: write session still open after close and rename: {st}"
    );
    assert_eq!(st["in_sync"], true, "issue #140: node 1 not in sync: {st}");
}

/// Issue #147 upgrade: a conflict copy listed in the rebuild tree, then
/// gone on every peer before it is copied, must not stay as a zero-filled
/// placeholder on the upgraded node.
#[test]
fn p147_upgrade_rebuild_does_not_leave_an_unfetched_conflict_copy() {
    require_fuse!();
    use Kind::{Daemon, Mount};
    let mut c = lock_cluster(&[Mount, Mount, Daemon], "5s", &["f"]);
    c.node(2).signal(libc::SIGSTOP);
    std::fs::write(c.node(1).mnt().join("f"), b"from node 1\n").unwrap();
    std::thread::sleep(Duration::from_millis(500));
    c.node(1).kill();
    c.node(2).signal(libc::SIGCONT);
    let m2 = c.node(2).mnt();
    eventually("write on node 2", || {
        std::fs::write(m2.join("f"), b"from node 2\n")
    });
    c.node(1).start();
    c.converge("node 1 back");
    wait_same_tree(&c, 1, 2);

    let conflicts = |dir: &std::path::Path| -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains("syncfs-conflict"))
            .collect()
    };
    let before = conflicts(&c.node(1).backing());
    assert!(!before.is_empty(), "setup did not make a conflict copy");

    c.node(3).stop();
    c.node(3).kind = Mount;
    c.node(3)
        .env
        .push(("SYNCFS_TEST_REBUILD_DELAY_MS".into(), "2500".into()));
    c.node(3).start();
    // Remove the conflict copies while the upgraded node is still copying.
    for n in [1u16, 2] {
        for name in conflicts(&c.node(n).backing()) {
            let _ = std::fs::remove_file(c.node(n).backing().join(name));
        }
    }
    eventually("rebuild finishes", || {
        let r = c.node(3).status("replication").unwrap();
        (r["rebuild"]["active"] == false)
            .then_some(())
            .ok_or_else(|| std::io::Error::other("still rebuilding"))
    });
    std::thread::sleep(Duration::from_millis(500));
    let left = conflicts(&c.node(3).backing());
    let peers: Vec<_> = [1u16, 2]
        .into_iter()
        .map(|n| conflicts(&c.node(n).backing()))
        .collect();
    assert!(
        left.is_empty(),
        "issue #147: upgraded node kept conflict copy {left:?}; peers {peers:?}"
    );
}

/// The reserved name .syncfs-conflicts at the mount root refuses user
/// create, rename, link, mkdir, symlink and remove with EROFS. The
/// daemon still makes the folder itself, and peers apply that.
#[test]
fn reserved_kept_folder_name_refuses_user_changes() {
    require_fuse!();
    let mut c = lock_cluster(&[Kind::Mount, Kind::Mount, Kind::Mount], "5s", &["f"]);
    let m = c.node(1).mnt();
    let reserved = m.join(".syncfs-conflicts");
    let erofs = Some(libc::EROFS);
    assert_eq!(errno(std::fs::write(&reserved, b"user\n")), erofs, "create");
    assert_eq!(errno(std::fs::create_dir(&reserved)), erofs, "mkdir");
    assert_eq!(
        errno(std::os::unix::fs::symlink("f", &reserved)),
        erofs,
        "symlink"
    );
    assert_eq!(
        errno(std::fs::rename(m.join("f"), &reserved)),
        erofs,
        "rename onto"
    );
    assert_eq!(
        errno(std::fs::hard_link(m.join("f"), &reserved)),
        erofs,
        "link"
    );
    assert!(
        m.join("f").exists(),
        "rename onto the reserved name moved f"
    );

    // The daemon makes the folder when it keeps a file, and peers apply it.
    let mut c2 = late_entry(
        |m| std::fs::remove_file(m.join("f")).unwrap(),
        |m| std::fs::write(m.join("f"), b"written\n"),
    );
    // The folder exists now, so a user remove reaches the name.
    let m2 = c2.node(1).mnt();
    let reserved2 = m2.join(".syncfs-conflicts");
    assert!(reserved2.is_dir(), "folder visible in the mount");
    assert_eq!(errno(std::fs::remove_dir(&reserved2)), erofs, "rmdir");
    assert_eq!(
        errno(std::fs::rename(&reserved2, m2.join("moved"))),
        erofs,
        "rename away"
    );
    assert!(reserved2.is_dir(), "user remove deleted the folder");
    for n in [1u16, 2] {
        let folder = c2.nodes[n as usize - 1].backing().join(".syncfs-conflicts");
        assert!(folder.is_dir(), "node {n} has no kept-copy folder");
        let copies: Vec<_> = std::fs::read_dir(&folder)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert!(!copies.is_empty(), "node {n} folder is empty");
    }
    let _ = &mut c;
}

fn aside_names(backing: &std::path::Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(backing)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with(".syncfs-conflicts.syncfs-conflict-"))
        .collect();
    v.sort();
    v
}

/// An existing user file or symlink named .syncfs-conflicts is renamed
/// aside to the same name on every node, content kept, warning logged.
#[test]
fn existing_user_file_named_kept_folder_is_renamed_aside() {
    require_fuse!();
    for symlink in [false, true] {
        let mut c = Cluster::build(
            &[Kind::Mount, Kind::Mount, Kind::Daemon],
            &[
                "--lock-lease-timeout",
                "1s",
                "--lock-wait",
                "5s",
                "--freshness-timeout",
                "2s",
            ],
        );
        for n in &c.nodes {
            let b = n.backing();
            std::fs::write(b.join("f"), b"initial\n").unwrap();
            if symlink {
                std::os::unix::fs::symlink("target-of-user", b.join(".syncfs-conflicts")).unwrap();
            } else {
                std::fs::write(b.join(".syncfs-conflicts"), b"user content\n").unwrap();
            }
        }
        c.start_all();
        c.converge("start");
        std::thread::sleep(LEASE + Duration::from_millis(100));
        let gate = c.node(2).dir.join("hold-apply");
        c.node(2).stop();
        c.node(2).args.push("--handoff-gap-timeout".into());
        c.node(2).args.push("2s".into());
        c.node(2)
            .env
            .push(("SYNCFS_TEST_HOLD_APPLY".into(), gate.display().to_string()));
        c.node(2).start();
        c.converge("node 2 back");
        std::thread::sleep(LEASE + Duration::from_millis(100));
        let (m1, m2) = (c.node(1).mnt(), c.node(2).mnt());
        std::fs::write(&gate, b"1").unwrap();
        std::fs::remove_file(m1.join("f")).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        c.node(1).stop();
        eventually("node 2's change after the gap", || {
            std::fs::write(m2.join("f"), b"written\n")
        });
        std::fs::remove_file(&gate).unwrap();
        c.node(1).start();
        c.converge("node 1 back");
        wait_same_tree(&c, 1, 2);

        let mut names = Vec::new();
        for n in [1u16, 2] {
            let b = c.nodes[n as usize - 1].backing();
            let aside = aside_names(&b);
            assert_eq!(aside.len(), 1, "symlink={symlink} node {n}: {aside:?}");
            let p = b.join(&aside[0]);
            if symlink {
                assert_eq!(
                    std::fs::read_link(&p).unwrap(),
                    std::path::Path::new("target-of-user"),
                    "symlink={symlink} node {n}"
                );
            } else {
                assert_eq!(std::fs::read(&p).unwrap(), b"user content\n", "node {n}");
            }
            assert!(b.join(".syncfs-conflicts").is_dir(), "node {n} folder");
            names.push(aside);
        }
        assert_eq!(names[0], names[1], "symlink={symlink}");
        let warned = (1..=2).any(|n| {
            c.node(n)
                .log_text()
                .contains("is not a directory; moved it to")
        });
        assert!(warned, "symlink={symlink}: no warning logged");
    }
}
