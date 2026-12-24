//! Shared helpers for tests that mount a real syncfs.

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub const BIN: &str = env!("CARGO_BIN_EXE_syncfs");

/// Returns why FUSE mounts cannot be tested here, if they cannot.
pub fn fuse_unavailable() -> Option<String> {
    if std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/fuse")
        .is_err()
    {
        return Some("/dev/fuse is not accessible".into());
    }
    let is_root = unsafe { libc::geteuid() } == 0;
    if !is_root && which("fusermount3").is_none() {
        return Some("fusermount3 is not installed (apt install fuse3)".into());
    }
    None
}

pub fn which(cmd: &str) -> Option<PathBuf> {
    std::env::var_os("PATH")?
        .to_str()?
        .split(':')
        .map(|d| Path::new(d).join(cmd))
        .find(|p| p.is_file())
}

/// Skips the calling test (by returning) when FUSE is unavailable.
#[macro_export]
macro_rules! require_fuse {
    () => {
        if let Some(why) = common::fuse_unavailable() {
            eprintln!("SKIPPED: {why}");
            return;
        }
    };
}

pub fn is_mounted(mountpoint: &Path) -> bool {
    let want = mountpoint.to_string_lossy().into_owned();
    std::fs::read_to_string("/proc/self/mountinfo")
        .unwrap_or_default()
        .lines()
        .any(|l| l.split(' ').nth(4) == Some(want.as_str()))
}

/// Default bound for [`wait_until`]. Mount and daemon-start waits use
/// [`MOUNT_WAIT`] instead: under load a FUSE mount can take longer than
/// this (issue #12).
pub const DEFAULT_WAIT: Duration = Duration::from_secs(10);

/// Bound for waiting until a test mount or daemon is up.
pub const MOUNT_WAIT: Duration = Duration::from_secs(30);

pub fn wait_until(what: &str, cond: impl FnMut() -> bool) {
    wait_until_for(what, DEFAULT_WAIT, cond)
}

pub fn wait_until_for(what: &str, timeout: Duration, mut cond: impl FnMut() -> bool) {
    let timeout = wait_floor(timeout);
    let start = Instant::now();
    while !cond() {
        assert!(start.elapsed() < timeout, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// If `SYNCFS_TEST_WAIT` is set to a number of seconds, use at least that
/// long, so a loaded machine can stretch waits without a rebuild.
pub fn wait_floor(timeout: Duration) -> Duration {
    wait_floor_from(timeout, std::env::var("SYNCFS_TEST_WAIT").ok().as_deref())
}

pub fn wait_floor_from(timeout: Duration, env: Option<&str>) -> Duration {
    match env.and_then(|s| s.parse::<u64>().ok()) {
        Some(secs) => timeout.max(Duration::from_secs(secs)),
        None => timeout,
    }
}

/// Unmounts, retrying briefly while the kernel still reports the mount
/// busy (closing a file finishes asynchronously).
pub fn unmount(mountpoint: &Path) {
    let is_root = unsafe { libc::geteuid() } == 0;
    let start = Instant::now();
    loop {
        let out = if is_root {
            Command::new("umount").arg(mountpoint).output()
        } else {
            Command::new("fusermount3")
                .arg("-u")
                .arg(mountpoint)
                .output()
        }
        .unwrap();
        if out.status.success() {
            return;
        }
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("busy") && start.elapsed() < Duration::from_secs(5),
            "unmount {}: {err}",
            mountpoint.display()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A syncfs mounted in the foreground in a temporary directory.
pub struct Mounted {
    pub tmp: tempfile::TempDir,
    pub backing: PathBuf,
    pub mnt: PathBuf,
    pub child: Option<Child>,
}

impl Mounted {
    pub fn new(extra: &[&str]) -> Self {
        Self::with_backing(|_| {}, extra)
    }

    /// Like [`new`](Self::new), running `prepare` on the backing
    /// directory before mounting.
    pub fn with_backing(prepare: impl FnOnce(&Path), extra: &[&str]) -> Self {
        let tmp = tempfile::Builder::new()
            .prefix("syncfs-test-")
            .tempdir()
            .unwrap();
        let backing = tmp.path().join("backing");
        let mnt = tmp.path().join("mnt");
        std::fs::create_dir(&backing).unwrap();
        std::fs::create_dir(&mnt).unwrap();
        prepare(&backing);
        let child = Command::new(BIN)
            .arg(&backing)
            .arg(&mnt)
            .arg("--foreground")
            .arg("--state-dir")
            .arg(tmp.path().join("state"))
            .arg("--config")
            .arg("/dev/null")
            .args(extra)
            .stdin(Stdio::null())
            .spawn()
            .unwrap();
        let mut m = Mounted {
            tmp,
            backing,
            mnt,
            child: Some(child),
        };
        let mnt = m.mnt.clone();
        wait_until_for("mount", MOUNT_WAIT, || {
            if let Some(status) = m.child.as_mut().unwrap().try_wait().unwrap() {
                panic!("syncfs exited early: {status}");
            }
            is_mounted(&mnt)
        });
        m
    }

    pub fn m(&self, rel: &str) -> PathBuf {
        self.mnt.join(rel)
    }

    pub fn b(&self, rel: &str) -> PathBuf {
        self.backing.join(rel)
    }

    /// Unmounts and checks that the daemon exits cleanly.
    pub fn finish(mut self) {
        unmount(&self.mnt);
        let status = self.child.take().unwrap().wait().unwrap();
        assert!(status.success(), "syncfs exit status {status}");
    }
}

impl Drop for Mounted {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            if is_mounted(&self.mnt) {
                let _ = Command::new("fusermount3")
                    .arg("-u")
                    .arg(&self.mnt)
                    .status();
                let _ = Command::new("umount").arg("-l").arg(&self.mnt).status();
            }
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// `n` free TCP listeners on 127.0.0.1 for node listeners, on ports chosen below the
/// kernel's ephemeral range so that outgoing connections (of this or a
/// concurrent test) cannot take them before or between node restarts.
pub fn listen_ports(n: usize) -> Vec<std::net::TcpListener> {
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let low = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
        .ok()
        .and_then(|s| s.split_whitespace().next()?.parse::<u16>().ok())
        .unwrap_or(32768);
    let (base, span) = (10_000u16, low.saturating_sub(10_000).max(1000));
    // Spread concurrent test binaries apart by pid.
    let _ = NEXT.compare_exchange(
        0,
        (std::process::id() % u32::from(span)) as u16 + 1,
        Ordering::SeqCst,
        Ordering::SeqCst,
    );
    let mut out = Vec::new();
    while out.len() < n {
        let off = NEXT.fetch_add(1, Ordering::SeqCst) % span;
        let port = base + off;
        if let Ok(l) = std::net::TcpListener::bind(("127.0.0.1", port)) {
            out.push(l);
        }
    }
    out
}

/// Retries `f` until it returns `Some`, for up to 10 s.
#[allow(dead_code)]
pub fn wait_for<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out waiting for {what}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The port `l` is bound to.
#[allow(dead_code)]
pub fn port_of(l: &std::net::TcpListener) -> u16 {
    l.local_addr().unwrap().port()
}

/// The ports of `listeners`.
#[allow(dead_code)]
pub fn ports_of(listeners: &[std::net::TcpListener]) -> Vec<u16> {
    listeners.iter().map(port_of).collect()
}

use syncfs::net::Network;

type StartFn = fn(&syncfs::config::Config) -> std::io::Result<syncfs::net::Network>;

thread_local! {
    /// Listeners from [`listen_ports`] on this thread, by port, until the
    /// node that listens on the port takes it (issue #61).
    static HELD: std::cell::RefCell<std::collections::HashMap<u16, std::net::TcpListener>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

/// Keeps `listeners` for the nodes started on this thread.
#[allow(dead_code)]
pub fn hold(listeners: Vec<std::net::TcpListener>) {
    HELD.with(|h| {
        let mut h = h.borrow_mut();
        for l in listeners {
            h.insert(port_of(&l), l);
        }
    });
}

fn take_held(port: u16) -> Option<std::net::TcpListener> {
    HELD.with(|h| h.borrow_mut().remove(&port))
}

fn port_in(cfg: &syncfs::config::Config) -> Option<u16> {
    cfg.listen
        .to_string()
        .rsplit_once(':')
        .and_then(|(_, p)| p.parse().ok())
}

/// `Network::start(cfg)`, on the listener [`listen_ports`] bound for its
/// port if this thread still holds it.
#[allow(dead_code)]
pub fn start_network(cfg: &syncfs::config::Config) -> std::io::Result<syncfs::net::Network> {
    start_on(cfg, Network::start as StartFn)
}

#[allow(dead_code)]
pub fn start_network_with(
    cfg: &syncfs::config::Config,
    disk: u64,
    store: Option<syncfs::net::ProtocolStore>,
) -> std::io::Result<syncfs::net::Network> {
    let held = port_in(cfg).and_then(take_held);
    match held {
        None => Network::start_with(cfg, disk, store),
        Some(l) => {
            let net = Network::deferred(cfg, disk, store)?;
            net.listen_on(l);
            net.listen()?;
            Ok(net)
        }
    }
}

fn start_on(cfg: &syncfs::config::Config, plain: StartFn) -> std::io::Result<syncfs::net::Network> {
    let held = port_in(cfg).and_then(take_held);
    match held {
        None => plain(cfg),
        Some(l) => {
            let net = Network::deferred(cfg, 0, None)?;
            net.listen_on(l);
            net.listen()?;
            Ok(net)
        }
    }
}

/// The listener [`listen_ports`] bound for `port`, for a test that
/// listens on it itself (a fake peer).
#[allow(dead_code)]
pub fn take_listener(port: u16) -> std::net::TcpListener {
    HELD.with(|h| h.borrow_mut().remove(&port))
        .unwrap_or_else(|| panic!("no held listener for port {port}"))
}

/// Environment variable naming the listener handed to a node (#61).
#[allow(dead_code)]
pub const LISTEN_FD_ENV: &str = "SYNCFS_TEST_LISTEN_FD";

/// Names `listener` in `cmd`'s environment, so the node takes it over
/// instead of binding its port (issue #61). The descriptor stays
/// close-on-exec here; [`let_listen_fd_through`] copies it into the
/// child before exec. The caller drops its own copy after the spawn.
#[allow(dead_code)]
pub fn pass_listener(cmd: &mut Command, _listener: &std::net::TcpListener) {
    cmd.env(LISTEN_FD_ENV, CHILD_LISTEN_FD.to_string());
}

/// In a child before exec: if a listener was passed (#61), duplicate it
/// onto [`CHILD_LISTEN_FD`], which survives the exec. The environment
/// names that descriptor. Call from the spawn's `pre_exec`.
#[allow(dead_code)]
pub fn let_listen_fd_through(fd: Option<i32>) -> std::io::Result<()> {
    let Some(fd) = fd else {
        return Ok(());
    };
    // dup2 clears close-on-exec on the new descriptor.
    if unsafe { libc::dup2(fd, CHILD_LISTEN_FD) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Descriptor number the passed listener gets in the child (#61).
#[allow(dead_code)]
pub const CHILD_LISTEN_FD: i32 = 200;
