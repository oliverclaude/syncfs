//! Runs the real `syncfs` binary.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn syncfs(args: &[&str]) -> Output {
    let home = std::env::temp_dir().join("syncfs-cli-test-home");
    Command::new(env!("CARGO_BIN_EXE_syncfs"))
        .args(args)
        .env("HOME", &home)
        .env_remove("XDG_STATE_HOME")
        .current_dir(std::env::temp_dir())
        .output()
        .expect("run syncfs")
}

fn example() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/syncfs.yaml")
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[test]
fn example_config_is_valid_and_complete() {
    let ex = example();
    let o = syncfs(&["--config", ex.to_str().unwrap(), "--print-config"]);
    assert!(o.status.success(), "{}", stderr(&o));
    let out = stdout(&o);
    assert!(out.contains("# cluster size: 3, quorum: 2"), "{out}");
    assert!(out.contains("backing_dir: /srv/syncfs"), "{out}");

    // The example documents every key: its YAML keys equal the printed ones.
    let keys = |text: &str| -> Vec<String> {
        text.lines()
            .filter(|l| !l.starts_with(['#', ' ', '-']) && l.contains(':'))
            .map(|l| l.split(':').next().unwrap().to_string())
            .collect()
    };
    assert_eq!(keys(&std::fs::read_to_string(&ex).unwrap()), keys(&out));
}

#[test]
fn print_config_round_trips_as_yaml() {
    let ex = example();
    let first = stdout(&syncfs(&[
        "--config",
        ex.to_str().unwrap(),
        "--print-config",
    ]));
    let dumped = std::env::temp_dir().join("syncfs-cli-test-roundtrip.yaml");
    std::fs::write(&dumped, &first).unwrap();
    let second = syncfs(&["--config", dumped.to_str().unwrap(), "--print-config"]);
    assert!(second.status.success(), "{}", stderr(&second));
    let body = |s: &str| {
        s.lines()
            .skip(1)
            .filter(|l| !l.starts_with("# config file"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert_eq!(body(&first), body(&stdout(&second)));
}

#[test]
fn precedence_file_then_options_then_flags() {
    let ex = example();
    let o = syncfs(&[
        "--config",
        ex.to_str().unwrap(),
        "-o",
        "node_id=2,block_size=4K,log_level=warn",
        "--log-level",
        "trace",
        "--print-config",
    ]);
    assert!(o.status.success(), "{}", stderr(&o));
    let out = stdout(&o);
    assert!(out.contains("node_id: 2\n"), "{out}"); // -o over file
    assert!(out.contains("block_size: 4KiB\n"), "{out}"); // -o over file
    assert!(out.contains("log_level: trace\n"), "{out}"); // flag over -o
    assert!(out.contains("mountpoint: /mnt/syncfs\n"), "{out}"); // file over default
    assert!(out.contains("heartbeat_interval: 1s\n"), "{out}");
}

#[test]
fn invalid_config_fails_with_every_reason() {
    let o = syncfs(&["--print-config", "-o", "node_id=0,block_size=3"]);
    assert_eq!(o.status.code(), Some(1));
    let err = stderr(&o);
    for needle in [
        "node_id must be",
        "needs backing_dir",
        "needs mountpoint",
        "block_size 3",
    ] {
        assert!(err.contains(needle), "{needle}: {err}");
    }
}

#[test]
fn missing_requested_config_file_fails() {
    let o = syncfs(&["--config", "/nonexistent/syncfs.yaml", "--print-config"]);
    assert_eq!(o.status.code(), Some(1));
    assert!(stderr(&o).contains("cannot read config file"));
}

#[test]
fn daemon_mode_needs_no_paths() {
    let o = syncfs(&["--mode", "daemon", "--print-config"]);
    assert!(o.status.success(), "{}", stderr(&o));
    assert!(stdout(&o).contains("mode: daemon\n"));
}

// Issue #70: the five formerly hard-coded timeouts are settings.

const TIMEOUTS_70: [(&str, &str); 5] = [
    ("repl_reconnect_wait", "2s"),
    ("repl_late_version_wait", "2s"),
    ("repl_rpc_timeout", "10s"),
    ("net_handshake_timeout", "5s"),
    ("store_flush_interval", "100ms"),
];

fn config70(name: &str, body: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("syncfs-cli-test-70-{name}.yaml"));
    std::fs::write(&p, format!("mode: daemon\n{body}")).unwrap();
    p
}

#[test]
fn timeouts70_have_their_defaults() {
    let o = syncfs(&["--mode", "daemon", "--print-config"]);
    assert!(o.status.success(), "{}", stderr(&o));
    let out = stdout(&o);
    for (k, v) in TIMEOUTS_70 {
        assert!(out.contains(&format!("{k}: {v}\n")), "{k}: {v}: {out}");
    }
}

#[test]
fn timeouts70_come_from_file_options_and_flags() {
    let f = config70(
        "layers",
        "repl_reconnect_wait: 1s\nrepl_late_version_wait: 0s\nrepl_rpc_timeout: 20s\n\
         net_handshake_timeout: 6s\nstore_flush_interval: 200ms\n",
    );
    let f = f.to_str().unwrap();
    // The file alone.
    let o = syncfs(&["--config", f, "--print-config"]);
    assert!(o.status.success(), "{}", stderr(&o));
    let out = stdout(&o);
    for want in [
        "repl_reconnect_wait: 1s\n",
        "repl_late_version_wait: 0s\n",
        "repl_rpc_timeout: 20s\n",
        "net_handshake_timeout: 6s\n",
        "store_flush_interval: 200ms\n",
    ] {
        assert!(out.contains(want), "{want:?}: {out}");
    }
    // -o over the file, flags over -o.
    let o = syncfs(&[
        "--config",
        f,
        "-o",
        "repl_reconnect_wait=1500ms,net_handshake_timeout=7s,store_flush_interval=300ms",
        "--repl-reconnect-wait",
        "1200ms",
        "--print-config",
    ]);
    assert!(o.status.success(), "{}", stderr(&o));
    let out = stdout(&o);
    assert!(out.contains("repl_reconnect_wait: 1s 200ms\n"), "{out}");
    assert!(out.contains("net_handshake_timeout: 7s\n"), "{out}");
    assert!(out.contains("store_flush_interval: 300ms\n"), "{out}");
    assert!(out.contains("repl_rpc_timeout: 20s\n"), "{out}");
    // Flags alone.
    let o = syncfs(&[
        "--mode",
        "daemon",
        "--repl-late-version-wait",
        "3s",
        "--repl-rpc-timeout",
        "15s",
        "--print-config",
    ]);
    assert!(o.status.success(), "{}", stderr(&o));
    let out = stdout(&o);
    assert!(out.contains("repl_late_version_wait: 3s\n"), "{out}");
    assert!(out.contains("repl_rpc_timeout: 15s\n"), "{out}");
}

fn fails70(args: &[&str], needle: &str) {
    let o = syncfs(args);
    assert_eq!(o.status.code(), Some(1), "{args:?}: {}", stdout(&o));
    let err = stderr(&o);
    assert!(err.contains(needle), "{args:?}: want {needle:?}: {err}");
}

#[test]
fn timeouts70_ranges_are_checked() {
    let d = ["--mode", "daemon", "--print-config"];
    let case = |flag: &'static str, v: &'static str| -> Vec<&'static str> {
        let mut a = d.to_vec();
        a.extend([flag, v]);
        a
    };
    for (flag, lo, hi) in [
        ("--repl-reconnect-wait", "9ms", "11m"),
        ("--repl-rpc-timeout", "199ms", "11m"),
        ("--net-handshake-timeout", "99ms", "6m"),
        ("--store-flush-interval", "0ms", "61s"),
    ] {
        fails70(&case(flag, lo), &flag[2..].replace('-', "_"));
        fails70(&case(flag, hi), &flag[2..].replace('-', "_"));
    }
    fails70(
        &case("--repl-late-version-wait", "11m"),
        "repl_late_version_wait",
    );
    fails70(&case("--repl-reconnect-wait", "0"), "repl_reconnect_wait");
    // Boundaries and a zero late version wait are fine.
    for (flag, v) in [
        ("--repl-reconnect-wait", "10ms"),
        ("--repl-late-version-wait", "0"),
        ("--repl-late-version-wait", "10m"),
        ("--repl-rpc-timeout", "200ms"),
        // 100 ms is allowed only with a heartbeat no longer than that.
    ] {
        let o = syncfs(&case(flag, v));
        assert!(o.status.success(), "{flag} {v}: {}", stderr(&o));
    }
    let o = syncfs(&[
        "--mode",
        "daemon",
        "--print-config",
        "--net-handshake-timeout",
        "100ms",
        "--heartbeat-interval",
        "100ms",
        "--lock-lease-timeout",
        "1s",
    ]);
    assert!(o.status.success(), "{}", stderr(&o));
    // 60 s is allowed only with a lease longer than that.
    let o = syncfs(&[
        "--mode",
        "daemon",
        "--print-config",
        "--store-flush-interval",
        "60s",
        "--lock-lease-timeout",
        "61s",
    ]);
    assert!(o.status.success(), "{}", stderr(&o));
    let o = syncfs(&case("--store-flush-interval", "1ms"));
    assert!(o.status.success(), "{}", stderr(&o));
}

#[test]
fn timeouts70_cross_rules_are_warnings_and_accepted() {
    let d = ["--mode", "daemon", "--print-config"];
    let warns = |extra: &[&str]| -> String {
        let mut a = d.to_vec();
        a.extend_from_slice(extra);
        let o = syncfs(&a);
        assert!(o.status.success(), "{extra:?}: {}", stderr(&o));
        stderr(&o)
    };
    // Defaults: no warning.
    let err = warns(&[]);
    assert!(!err.contains("warning:"), "{err}");

    // The effective reconnect wait (at most freshness_timeout) is not
    // below handoff_gap_timeout.
    for extra in [
        vec!["--repl-reconnect-wait", "5s", "--handoff-gap-timeout", "5s"],
        vec![
            "--repl-reconnect-wait",
            "10s",
            "--freshness-timeout",
            "4s",
            "--handoff-gap-timeout",
            "4s",
        ],
    ] {
        let err = warns(&extra);
        assert!(
            err.contains("is not less than handoff_gap_timeout")
                && err.contains("no longer refuses writes with EBUSY")
                && err.contains("conflict copies"),
            "{extra:?}: {err}"
        );
    }
    // reconnect_wait > freshness_timeout
    let err = warns(&[
        "--repl-reconnect-wait",
        "3s",
        "--freshness-timeout",
        "2s",
        "--repl-rpc-timeout",
        "2s",
    ]);
    assert!(
        err.contains("repl_reconnect_wait (3s) is longer than freshness_timeout (2s)")
            && err.contains("the extra is ignored"),
        "{err}"
    );
    // rpc_timeout > freshness_timeout
    let err = warns(&["--freshness-timeout", "5s"]);
    assert!(
        err.contains("repl_rpc_timeout (10s) is longer than freshness_timeout (5s)")
            && err.contains("stall a freshness check or lock wait"),
        "{err}"
    );
    // handshake_timeout < heartbeat_interval
    let err = warns(&["--net-handshake-timeout", "500ms"]);
    assert!(
        err.contains("net_handshake_timeout (500ms) is shorter than heartbeat_interval (1s)")
            && err.contains("flap"),
        "{err}"
    );
    // flush_interval >= lock_lease_timeout
    let err = warns(&["--store-flush-interval", "30s"]);
    assert!(
        err.contains("store_flush_interval (30s) is not less than lock_lease_timeout (30s)")
            && err.contains("loses changes that looked written"),
        "{err}"
    );
    // Every warning is reported together.
    let err = warns(&[
        "--net-handshake-timeout",
        "500ms",
        "--store-flush-interval",
        "30s",
    ]);
    assert!(
        err.contains("net_handshake_timeout") && err.contains("store_flush_interval"),
        "{err}"
    );
}
