//! Command-line interface. Usage follows the FUSE helper convention
//! (`syncfs BACKING_DIR MOUNTPOINT -o opts`) so `mount(8)` and fstab can
//! call it directly.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use clap::Parser;

use crate::config::{
    absolutize, ByteSize, HumanDuration, LogLevel, Mode, NodeId, PartialConfig, Peer, Sources,
};

#[derive(Debug, Parser)]
#[command(
    name = "syncfs",
    version,
    about = "Replicating FUSE filesystem",
    after_help = "Precedence: built-in defaults < YAML config file < -o options < command-line flags.\n\
                  Example: syncfs /srv/data /mnt/data -o node_id=2,allow_other --print-config\n\
                  \n\
                  Signals: SIGINT and SIGTERM unmount (or stop a daemon); SIGHUP reloads the\n\
                  configuration in place (systemctl reload). `mount -o remount,OPTIONS MOUNTPOINT`\n\
                  reloads with new -o options. Only log_level, lock_wait, freshness_timeout,\n\
                  lock_lease_timeout and heartbeat_interval can change (the last two on every node);\n\
                  a reload changing any other setting is refused. The outcome is in the log."
)]
pub struct Cli {
    /// Local backing directory (this node's source of truth). Mount mode only.
    #[arg(value_name = "BACKING_DIR", conflicts_with = "backing_dir")]
    pub backing_dir_arg: Option<PathBuf>,

    /// Where to mount the filesystem. Mount mode only.
    #[arg(value_name = "MOUNTPOINT", conflicts_with = "mountpoint")]
    pub mountpoint_arg: Option<PathBuf>,

    /// YAML config file [default: /etc/syncfs/syncfs.yaml, skipped if missing]
    #[arg(short, long, value_name = "PATH")]
    pub config: Option<PathBuf>,

    /// Mount options, comma-separated (key=value,flag,noflag). Repeatable.
    #[arg(short = 'o', value_name = "OPTIONS")]
    pub options: Vec<String>,

    /// This node's id (1..=65535) [default: 1]
    #[arg(long, value_name = "ID")]
    pub node_id: Option<NodeId>,

    /// mount: store data and mount; daemon: voter-only, no data [default: mount]
    #[arg(long, value_enum)]
    pub mode: Option<Mode>,

    /// Address for node-to-node traffic [default: 0.0.0.0:7420]
    #[arg(long, value_name = "IP:PORT")]
    pub listen: Option<SocketAddr>,

    /// Cluster member, this node included. Repeatable; replaces the config file's list.
    #[arg(long = "peer", value_name = "ID@HOST:PORT")]
    pub peers: Vec<Peer>,

    /// Cluster name; nodes with a different name are refused [default: syncfs]
    #[arg(long, value_name = "NAME")]
    pub cluster_name: Option<String>,

    /// Same as the BACKING_DIR argument.
    #[arg(long, value_name = "PATH")]
    pub backing_dir: Option<PathBuf>,

    /// Same as the MOUNTPOINT argument.
    #[arg(long, value_name = "PATH")]
    pub mountpoint: Option<PathBuf>,

    /// Dirty bitmaps and journal [default: /var/lib/syncfs as root, else $XDG_STATE_HOME/syncfs]
    #[arg(long, value_name = "PATH")]
    pub state_dir: Option<PathBuf>,

    /// Lock lease; a dead holder's lock expires after this [default: 30s]
    #[arg(long, value_name = "DURATION")]
    pub lock_lease_timeout: Option<HumanDuration>,

    /// How long a write waits for a lock held by another node before
    /// failing with EBUSY; 0 fails at once [default: 10s]
    #[arg(long, value_name = "DURATION")]
    pub lock_wait: Option<HumanDuration>,

    /// After taking a lock, how long to wait for the newest version of the
    /// file when only an unreachable node has it, before continuing from
    /// the newest version a majority has [default: 30s]
    #[arg(long, value_name = "DURATION")]
    pub freshness_timeout: Option<HumanDuration>,

    /// After a lock handoff went ahead without a previous holder's changes
    /// (it is down or cut off), how long creates, links and renames under
    /// that lock fail with EBUSY before they go ahead [default: 30s]
    #[arg(long, value_name = "DURATION")]
    pub handoff_gap_timeout: Option<HumanDuration>,

    /// Peer heartbeat interval [default: 1s]
    #[arg(long, value_name = "DURATION")]
    pub heartbeat_interval: Option<HumanDuration>,
    /// After a reconnect or a pause, how long a local change waits to catch
    /// up with the connected data peers before it is refused with EBUSY;
    /// at most freshness_timeout, and less than handoff_gap_timeout
    /// [default: 2s]
    #[arg(long, value_name = "DURATION")]
    pub repl_reconnect_wait: Option<HumanDuration>,

    /// How long a late create waits for its file's version before the
    /// conflict is decided without it; 0 decides at once [default: 2s]
    #[arg(long, value_name = "DURATION")]
    pub repl_late_version_wait: Option<HumanDuration>,

    /// How long to wait for one answer from a peer [default: 10s]
    #[arg(long, value_name = "DURATION")]
    pub repl_rpc_timeout: Option<HumanDuration>,

    /// Time allowed for connecting to a peer and for the handshake; at
    /// least heartbeat_interval [default: 5s]
    #[arg(long, value_name = "DURATION")]
    pub net_handshake_timeout: Option<HumanDuration>,

    /// How often batched store changes are committed; less than
    /// lock_lease_timeout [default: 100ms]
    #[arg(long, value_name = "DURATION")]
    pub store_flush_interval: Option<HumanDuration>,

    /// Dirty-bitmap block size, power of two, 4K..16M [default: 64K]
    #[arg(long, value_name = "SIZE")]
    pub block_size: Option<ByteSize>,

    /// Newest protocol version this node advertises; holds the automatic
    /// protocol upgrade of the whole cluster at this version [default: the
    /// newest this build speaks]
    #[arg(long, value_name = "VERSION")]
    pub max_protocol: Option<u16>,

    /// Debug mode: verbose logging (log level debug unless set)
    #[arg(short, long)]
    pub debug: bool,

    /// Let other users access the mount (needs user_allow_other in /etc/fuse.conf for non-root)
    #[arg(long)]
    pub allow_other: bool,

    /// Let root access the mount
    #[arg(long)]
    pub allow_root: bool,

    /// error, warn, info, debug or trace [default: info]
    #[arg(long, value_enum)]
    pub log_level: Option<LogLevel>,

    /// Stay in the foreground instead of daemonizing (implied by --debug)
    #[arg(short, long)]
    pub foreground: bool,

    /// Print the effective configuration as YAML and exit
    #[arg(long)]
    pub print_config: bool,
}

impl Cli {
    /// Converts the arguments into configuration sources. Relative paths
    /// are resolved against `cwd`.
    pub fn sources(&self, cwd: &Path) -> Sources {
        let abs = |p: &Option<PathBuf>| p.as_deref().map(|p| absolutize(p, cwd));
        let flag = |b: bool| b.then_some(true);
        Sources {
            cli: PartialConfig {
                cluster_name: self.cluster_name.clone(),
                node_id: self.node_id,
                mode: self.mode,
                listen: self.listen,
                peers: (!self.peers.is_empty()).then(|| self.peers.clone()),
                backing_dir: abs(&self.backing_dir_arg).or_else(|| abs(&self.backing_dir)),
                mountpoint: abs(&self.mountpoint_arg).or_else(|| abs(&self.mountpoint)),
                state_dir: abs(&self.state_dir),
                lock_lease_timeout: self.lock_lease_timeout,
                lock_wait: self.lock_wait,
                freshness_timeout: self.freshness_timeout,
                handoff_gap_timeout: self.handoff_gap_timeout,
                heartbeat_interval: self.heartbeat_interval,
                repl_reconnect_wait: self.repl_reconnect_wait,
                repl_late_version_wait: self.repl_late_version_wait,
                repl_rpc_timeout: self.repl_rpc_timeout,
                net_handshake_timeout: self.net_handshake_timeout,
                store_flush_interval: self.store_flush_interval,
                block_size: self.block_size,
                debug: flag(self.debug),
                allow_other: flag(self.allow_other),
                allow_root: flag(self.allow_root),
                log_level: self.log_level,
                foreground: flag(self.foreground),
                max_protocol: self.max_protocol,
                // YAML and -o only (issue #39).
                ..Default::default()
            },
            cli_config_file: abs(&self.config),
            mount_options: self.options.clone(),
            sloppy: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    fn sources(args: &[&str]) -> Sources {
        let cli =
            Cli::try_parse_from(std::iter::once("syncfs").chain(args.iter().copied())).unwrap();
        cli.sources(Path::new("/home/u"))
    }

    #[test]
    fn clap_definition_is_valid() {
        Cli::command().debug_assert();
    }

    #[test]
    fn positional_fuse_helper_style() {
        let s = sources(&[
            "data",
            "/mnt/x",
            "-o",
            "node_id=2,debug",
            "-o",
            "allow_other",
        ]);
        assert_eq!(s.cli.backing_dir, Some("/home/u/data".into()));
        assert_eq!(s.cli.mountpoint, Some("/mnt/x".into()));
        assert_eq!(s.mount_options, vec!["node_id=2,debug", "allow_other"]);
        // Flags not given stay unset, so lower layers can supply them.
        assert_eq!(s.cli.debug, None);
        assert_eq!(s.cli.node_id, None);
        assert_eq!(s.cli.peers, None);
    }

    #[test]
    fn all_flags() {
        let s = sources(&[
            "--config",
            "c.yaml",
            "--node-id",
            "3",
            "--mode",
            "daemon",
            "--listen",
            "[::]:7500",
            "--peer",
            "1@a:1",
            "--peer",
            "3@b:1",
            "--backing-dir",
            "/b",
            "--mountpoint",
            "/m",
            "--state-dir",
            "/s",
            "--lock-lease-timeout",
            "1m",
            "--heartbeat-interval",
            "2s",
            "--block-size",
            "1M",
            "-d",
            "--allow-root",
            "--log-level",
            "trace",
            "--max-protocol",
            "7",
        ]);
        assert_eq!(s.cli_config_file, Some("/home/u/c.yaml".into()));
        let c = s.cli;
        assert_eq!(c.node_id, Some(3));
        assert_eq!(c.mode, Some(Mode::Daemon));
        assert_eq!(c.listen, Some("[::]:7500".parse().unwrap()));
        assert_eq!(c.peers.unwrap().len(), 2);
        assert_eq!(c.backing_dir, Some("/b".into()));
        assert_eq!(c.mountpoint, Some("/m".into()));
        assert_eq!(c.state_dir, Some("/s".into()));
        assert_eq!(c.lock_lease_timeout, Some(HumanDuration::from_secs(60)));
        assert_eq!(c.heartbeat_interval, Some(HumanDuration::from_secs(2)));
        assert_eq!(c.block_size, Some(ByteSize(1 << 20)));
        assert_eq!(c.debug, Some(true));
        assert_eq!(c.allow_root, Some(true));
        assert_eq!(c.allow_other, None);
        assert_eq!(c.log_level, Some(LogLevel::Trace));
        assert_eq!(c.max_protocol, Some(7));
    }

    #[test]
    fn rejects_bad_values_and_conflicts() {
        for args in [
            &["--node-id", "x"][..],
            &["--peer", "nope"],
            &["--mode", "voter"],
            &["--block-size", "big"],
            &["/a", "--backing-dir", "/b"],
            &["/a", "/m", "--mountpoint", "/n"],
        ] {
            let argv = std::iter::once("syncfs").chain(args.iter().copied());
            assert!(Cli::try_parse_from(argv).is_err(), "{args:?}");
        }
    }
}
