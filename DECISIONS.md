# Design decisions

This file is a log of design choices for syncfs, so people and agents
working on the code can see what was decided, which options were on
the table, and whether the choice is in `main` yet.

Add a new entry at the top (newest first). Same-day entries go in the
order the decisions were taken, newest first, when that order is
known. Each entry should have:

- the date in SAST (Africa/Johannesburg, UTC+2)
- the area
- a link to the issue or pull request, if there is one
- the options that were considered, when they were recorded
- what was chosen
- why, when a reason was recorded

Do not invent options or reasons. If a choice is not in `main` yet,
say so (`decided, not yet merged` or `decided, not yet implemented`).

## 2026-11-30 — Locks: a lock left bound to a file a rename replaced (#29)

**Issue:** [#29](https://github.com/oliverclaude/syncfs/issues/29)

The rename-over form of #27 leak a. A file is open for writing under
its path lock, and a local rename puts another file at that path. The
displaced file's record and session go, but the lock stayed bound to
it, so the next write at the path reopened a session on a file with no
path, and the new content might not replicate.

**Choice.** Extend Option 2 of leak a (unbind, as `unbind_removed`
does, and end the lock session there as 385fb8e does) to the
rename-over path, approved by Claude when he picked #29. No new
options were raised. The unbind runs in `after()` for the rename,
before the write locks under the old path are re-keyed: a file that was
itself open for writing and is renamed over the open file then moves
its session to the target key instead of being blocked by the
displaced file's binding. An exchange (`RENAME_EXCHANGE`) drops no
file, so the unbind does nothing there.

**Status.** Implemented on `bug/grokbot/#29`: 784a03f (tests), d0c3206
(fix). Merged to `main` via
[PR #31](https://github.com/oliverclaude/syncfs/pull/31) (merge commit
f0c18a3).

## 2026-11-28 — Replication: unsent changes left for a dropped file (#27, leak b)

**Issue:** [#27](https://github.com/oliverclaude/syncfs/issues/27)

Two gaps left dirty marks that nothing could send or clear. (1) The
index drops a file's record when its last path goes without a
tombstone (another file recorded at a stale path, a directory renamed
over, stale paths after a rebuild); none of those paths cleared the
file's unsent changes or session. (2) The after-crash resend of a
suspect file was not registered for clearing on acknowledgement, so a
peer that got it relayed or copied the whole file left its marks.

**Options.** For (1):
- Option 1: the index records every record it drops, and one central
  place clears their unsent changes and sessions. Covers every path,
  also ones added later.
- Option 2: each caller that records a path clears the file it
  displaced. Explicit, but a future caller can forget it.
- Option 3: a displaced file becomes a tombstone instead of being
  deleted. Changes replication behaviour for displaced files; the
  riskiest.

For (2):
- 2a: register the resend for clearing on acknowledgement, as the crash
  comparison and conflict copies do.
- 2b: leave it; rely on (1) once the record goes. Marks stay while the
  file exists.

Both regression tests were asked for: a deterministic stale-index test
and a test that kills a node mid-write.

**Choice.** Option 1 and 2a, with both tests, chosen by Claude. The
reasons are the trade-offs above, as they were offered; no other reason
was recorded.

**Status.** Implemented on `bug/grokbot/#27-leak-b`: c8583ef (tests),
4301caa and b979f79 (Option 1; the clearing runs at each store flush),
48c32f8 (2a). Merged to `main` via
[PR #30](https://github.com/oliverclaude/syncfs/pull/30) (merge commit
fe91bbd).

Also on this branch, no new choice: the unbind of leak a (2cf074d,
already on `main`) left the removed file's lock marker (`locked_here`)
up, because the later release no longer names the file. A peer's
entries for that file then waited for the session forever, and a node
stalled with `journal_unacked`. 385fb8e ends the lock session at the
unbind (test in 3ff0e40). The rename-over variant of leak a (a lock
still bound to a file a rename replaced; the 125 s pathless session) is
found but not fixed; extending Option 2 to it needs Claude's approval.
(Later fixed as #29; see the 2026-11-30 entry.)

## 2026-11-27 — Locks: a file created where a locked file was removed (#27, leak a)

**Issue:** [#27](https://github.com/oliverclaude/syncfs/issues/27)

Found by the trace (option B below). A file is open for writing under
its path lock, then removed and a new file created at the same path
while the lock is still held. The lock stayed bound to the removed
file, so the new file got no session of its own: its content never
replicated, and a session with no path stayed open on the removed
file.

**Options.** Option 1: rebind when the new file joins: when a file
joins a held path lock tied to a different, deleted file, end the old
session and rebind the lock to the new file with a fresh version (needs
a new lock-manager call; writes via the old deleted handle would count
against the new file, causing extra resends). Option 2: unbind at the
delete. When a local delete removes the
lock's file, clear the lock's file and version so the next file
created under the held lock starts its own session through the
existing path.

**Choice.** Option 2, chosen by Claude. (No reason was recorded.)

**Status.** Implemented on `bug/grokbot/#27` in 2cf074d (the fix plus
the regression test `file_created_where_an_open_file_was_unlinked_replicates`).
Merged to `main` (`--no-ff`, merge commit 3c0b465, with #27 kept open
for leak b). The
removed file's version is no longer reported by
the lock release when other references keep the lock; it settles
through the holders of its tombstone instead.

## 2026-11-27 — Replication: leaked sessions and dirty marks (#27)

**Issue:** [#27](https://github.com/oliverclaude/syncfs/issues/27)

A node stays out of sync with matching trees because it keeps a write
session or dirty marks for a file that no longer has a path, and
nothing ends or clears them.

**Options.** A: a periodic clean-up on each store flush that ends the
sessions and drops the marks of pathless files not locked here (logged
as a warning). B: trace each leak with debug logging and fix it where
it starts. C: make `in_sync` ignore pathless sessions and marks. Also
offered: A plus B's logging.

**Choice.** B. (No reason was recorded.)

**Status.** Merged. The trace logging (e877bd9) and the leak a fix
went to `main` in merge commit 3c0b465; the leak b fix went in via
[PR #30](https://github.com/oliverclaude/syncfs/pull/30) (merge commit
fe91bbd). See the entries above.

## 2026-11-26 — Replication: remaining #2 fixes

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2)

Three choices, after origin-side tombstones still left stalls and
`in_sync` divergence in crash-and-restart runs.

**Stalls.** When a node applies a peer's `Create` or `Rename` and that
drops a file's last link, the receiving node also buries the old file
and journals a `Remove`. (The alternative was to leave the receiving
side as it is.)

**Same version, different bytes.** Verify the whole file once a write
session's final `Data` entry is applied, before recording the version.
(The alternatives were to check every copied change, or to re-run the
reconcile check after a partition heals.)

**Two file ids at one path after a partition.** Pick a winner and keep
the loser as a replicated conflict copy. (The alternative was to split
this into its own issue.) The rule for picking the winner is still to
be settled.

**Status.** Decided, not yet merged. The winner rule is still open.

## 2026-11-26 — #2 rescore

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2)

Rescored to effort 4, likelihood 3, total 7 (was effort 4, likelihood
2, total 6).

**Why.** After soak work on `bug/grokbot/#2`, origin-side tombstones
were in, but peer-applied `Create`/`Rename` still dropped a file
record silently (stalls in 3 of 12 partition+kill runs), and live
`in_sync`-true divergence remained in 3 of 12 (split file ids at one
path, and the same version with different bytes).

**Status.** Recorded on the issue. The issue is still open.

## 2026-11-25 — Replication: tombstone when a create or rename-over drops a last link (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2)

A follow-up to the stall investigation below. Options:

1. On the receiving node, skip a stuck change when a later inbox
   entry gives that path to a different file.
2. Add a protocol signal that the change was superseded.
3. At the source, journal a `Remove` / tombstone when a `Create` or
   a rename-over drops a file's last link.

**Choice.** 3 only, not 1 or 2. A remaining hard link is left alone
(only the last link is tombstoned). `RENAME_EXCHANGE` journals nothing
for the swap, because nothing is displaced.

**Status.** Decided, not yet merged. Implemented on `bug/grokbot/#2`.

## 2026-11-25 — Replication: stalls after option A (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2)

Option A (do not advance `applied` until the bytes are here) caused
journal stalls in 12 of 12 crash-and-restart soak runs. Options:

1. Find out why the bytes are missing on every connected node.
2. After a time limit, skip the change, mark the file as missing, and
   keep `in_sync` false until a later fetch works.
3. Merge only the unclean-start reconcile (E) and hold A.

**Choice.** 1.

**Finding.** The path was taken over by a different file id (`Create`
or a rename-over). The origin dropped the file record with no
tombstone or `Remove`, so it could no longer supply the bytes and
other nodes had no record telling them to stop waiting.

**Status.** The finding led to the source-tombstone choice above.
Not merged on its own.

## 2026-11-25 — Replication: apply path and unclean-start reconcile (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2)

When a file's bytes are copied and the origin no longer has them:

- **A.** Try the other connected peers, and do not mark the change
  applied until the bytes arrive.
- **B.** Try the other peers, then skip the change anyway (as in
  [PR #24](https://github.com/oliverclaude/syncfs/pull/24)).
- **C.** Skip the change, mark the file as missing, and keep
  `in_sync` false until a later fetch works.

After an unclean start, reconcile should fetch when:

- **D.** The peer has a newer version, or the same version and a
  different size.
- **E.** Also compare block hashes when the version and size match.

**Choice.** A plus E.

**Why.** A node must not claim a version whose content it does not
have. `in_sync` still means the node has no pending work; it does not
start meaning “content matches.”

**Status.** Decided, not yet merged. Implemented on `bug/grokbot/#2`.
Option A later caused the stalls recorded above.

## 2026-11-25 — PR #24 rejected

**Pull request:** [PR #24](https://github.com/oliverclaude/syncfs/pull/24)
(`bug/kommit/#2`, “repl: repair an empty file a restarted node still
claims”).

**Choice.** Rejected and closed without merging. The branch is kept.
Issue [#2](https://github.com/oliverclaude/syncfs/issues/2) stays open.

**Status.** Done. The later #2 apply-path choice (A, not B) is the
alternative to this PR's skip-if-missing behaviour.

## 2026-11-24 — Fault-soak CI job held (#14)

**Issue:** [#14](https://github.com/oliverclaude/syncfs/issues/14)

The issue asked for a short fault soak in CI. It noted the job would
be red until the open fault-run bugs were fixed, and that it could
start with `continue-on-error` or only with seeds that pass.

A try on `main` (8d9863e) found only 1 of 8 faulted `soak_three_mounts`
runs passed, a seed that passed once failed on repeat, and a failing
run takes ~160–190 s, which blows a 5-minute budget.

**Choice.** Option C: hold the job until [#2](https://github.com/oliverclaude/syncfs/issues/2),
[#3](https://github.com/oliverclaude/syncfs/issues/3) and
[#5](https://github.com/oliverclaude/syncfs/issues/5) are fixed, then
re-check which seeds pass reliably and add the short fault soak as a
blocking CI job. The issue stays open. (The lettered alternatives to
C were not written down on the issue.)

**Status.** Held. #3 and #5 are fixed; #2 is still open. The job is
not in CI yet.

## 2026-11-19 to 2026-11-22 — Process

How work is tracked and landed (also summarised in
[CONTRIBUTING.md](CONTRIBUTING.md) and the README's Issue tracking
section):

- Every issue and enhancement is tracked on GitHub, with full detail.
- Each one gets labels `effort:N` and `likelihood:M`, both 1 to 5,
  lower better, and a comment `Score: effort N, likelihood M, total X.
  Reason: …`.
- Work is picked by the lowest total, then lower effort, then lower
  issue number.
- A bug found while working on something else is filed as its own
  scored issue and is not fixed in that change.
- Work is done on a branch `bug/grokbot/#N`, merged `--no-ff` into
  `main` only after tests and CI pass, then the issue is closed with
  a comment. No force-push to `main`.
- At a design point, the owner chooses among two or more options
  before the code is changed.

**Status.** In use. Scoring and pick order are in CONTRIBUTING.md
(since 6da6154, 2026-11-20).

## 2026-11-21 — Releases

**Choice.** Ship `v0.2.0-pre` as a pre-release, with `.deb` packages
and musl binaries. Also publish dated nightly pre-releases tagged
`nightly-YYYYMMDD` (UTC date; package version `0.2.0~nightly.YYYYMMDD`).

**Status.** In main. Described in the README's Installing section.
The `Package` workflow publishes both.

## 2026-11-21 — Remount reloads config in place

**Issues:** [#21](https://github.com/oliverclaude/syncfs/issues/21)
(level 1, done), [#20](https://github.com/oliverclaude/syncfs/issues/20)
(level 2, later).

**Choice.** `mount -o remount` reloads the configuration in place
through the `mount.syncfs` helper, which writes
`<state_dir>/remount.json` and signals the daemon with SIGHUP
(`systemctl reload` does the same). Live-changeable settings are
applied; node-identity and mount-fixed settings are refused. The
outcome is reported only in the daemon's log, not by `mount`'s exit
code: `mount -o remount` exits 0 once the daemon has the request.

What a reload does (from the README, which matches the code):

- Applied at once: `log_level`, `lock_wait`, `freshness_timeout`.
- Applied at once, with a warning to change every node:
  `lock_lease_timeout`, `heartbeat_interval`.
- Refused (the node's identity, or fixed when the kernel mount is
  made): `cluster_name`, `node_id`, `mode`, `listen`, `peers`,
  `backing_dir`, `mountpoint`, `state_dir`, `block_size`,
  `allow_other`, `allow_root`, `debug`, `foreground`. If any
  refused setting differs, nothing is changed.

A full daemon restart that hands over the FUSE connection, so the
binary can be upgraded without unmounting, is a later enhancement
([#20](https://github.com/oliverclaude/syncfs/issues/20)).

**Status.** Level 1 is in main (edffd28 and follow-ups, #21). Level 2
is not implemented.

## 2026-11-19 — Lock handoff timeout

**Choice.** If the previous holder is down or cut off and nobody
connected has its journal entries, the new holder carries on without
them (`handoff_gaps`), as the freshness fallback does; diverged
changes are kept as a conflict copy when that node rejoins. If the
entries are still missing after `freshness_timeout` although the
holder, or a peer that has them, is reachable, the new holder gives
the lock back and the operation fails with `EBUSY` (`handoff_refused`).

**Status.** In main (7353834).

## 2026-11-19 — Fault-run behaviour

Decided together for the fault-soak failures, then filed as separate
issues.

**Killed mount hangs ([#3](https://github.com/oliverclaude/syncfs/issues/3),
option A).** A watchdog that does not hold the mount's FUSE handle
aborts the FUSE connection when the daemon dies, so the mount returns
`ENOTCONN` instead of hanging.

**Rename after a lock wait ([#4](https://github.com/oliverclaude/syncfs/issues/4),
option A).** A rename returns `ESTALE` when a different file sits at
the source name after the lock wait, so the kernel looks the name up
again.

**Handoff gap and the soak checker ([#5](https://github.com/oliverclaude/syncfs/issues/5),
option A).** The handoff gap stays as it is (availability first). The
soak checker excuses a stale locked read that follows a logged
handoff or freshness fallback.

**Status.** The rename `ESTALE` is in main (ae2c039, #4). The soak
excuse is in main (d5be362 and follow-ups, #5). The watchdog is
implemented (0a1a3fd, with the test a987e3c and README 20baaa2, #3):
a killed mount now exits and answers `ENOTCONN` within about 200 ms.
The soak harness's 30 s abort stays as a backstop, e.g. for a
process-group kill that takes the watchdog down too.

## 2026-11-19 — Rename races return ESTALE

**Choice.** An open or unlink that finds its file renamed by another
node since the kernel's lookup returns `ESTALE`, so the kernel looks
the path up again and retries. A write that races a rename on another
node returns `ESTALE` too.

**Status.** In main (d163781 for open after the lock/handoff; dd4be27
for a name a peer has already renamed away; later ae2c039 for rename
after the lock wait, under #4 above).

## 2026-11-19 — Unlink lineage (option B)

**Choice.** Unlinking a file's last link does not fetch the file's
newest content. The delete's tombstone lists the newest version the
lock knows of in its lineage, so a peer that wrote that version does
not keep a conflict copy. If a different file is now at the path, the
unlink returns `ESTALE`. If the unlink fails, nothing is recorded and
the local copy keeps its version.

Options recorded at the time:

- **A.** Unlink runs the same freshness pull as open, then removes.
  Simpler, but unlink can then fail `EBUSY`, and it pulls data only
  to delete it.
- **B.** Put the voters' newest known version in the `Remove`
  lineage without fetching content.

**Status.** In main (d0809cd).

## 2026-11-17 — Disk loss

**Choice.** A marker file in the backing directory
(`<backing_dir>/.syncfs/disk`: cluster name, node id, disk id)
detects a lost or replaced disk. The node rebuilds the tree from a
peer, mounts immediately, fetches missing files on demand and fills
the rest in the background, and refuses writes (`EROFS`) until it is
fully caught up. The same path is used when a voter-only daemon is
restarted as a mount.

**Status.** In main. Described in the README under Rebuild.

## 2026-11-17 — Install

**Choice.** The `.deb` sets the binary, mount helpers, example
config, docs and systemd units up, but enables and starts nothing
until the user does (`systemctl enable --now` after editing the
config).

**Status.** In main. Described in the README under Installing.

## 2026-11-17 — Rejoin

**Choice.**

- A new empty node rebuilds from a peer.
- Paths missing after a crash are restored from a peer (tree
  comparison in the crash window).
- When a delete races a write, the write wins: a peer applies the
  remove only if its copy is not newer.
- Nodes hold writes until they have caught up after a start and
  after a reconnect.

**Status.** In main. Described in the README under Rejoin, Crash
window, Tombstones and Rebuild.

## 2026-11-17 — Replication

**Choice.**

- Reads take no lock and are served from the local copy, which may
  lag by the replication delay.
- Tombstones waited for step 8 (now done).
- Voter versions are persisted in the store flusher's batches
  (every 100 ms, or sooner when a flush is requested).
- Peers forward each other's journal changes, so a node that cannot
  reach the origin can still catch up.
- Bulk data (journal entries, blocks, hash replies) uses a separate
  TCP connection (the bulk lane) between two data nodes, so a large
  transfer does not delay a lock or a heartbeat.

**Status.** In main.

## 2026-11-17 — Versions

**Choice.** One version bump per lock session. The version is
committed once it has been replicated to a majority of the cluster
(voter-only daemons count in the denominator but never hold data).
Every voter, daemons included, persists a version table.

**Status.** In main. Described in the README under Versions.

## 2026-11-17 — Freshness

**Choice.** A lock acquirer first brings its copy up to the newest
version the granting voters report. If only unreachable nodes have
that version, it waits up to `freshness_timeout`, then continues from
the newest committed copy it can reach (holders of the newest
committed version first). If its copy is still older than the newest
committed version the voters report, the session refuses to write
(`EBUSY`). When the unreachable node rejoins, its diverged changes
are kept as a conflict copy.

Version and dirty-block state live in the sidecar store
`<state_dir>/store.redb`, keyed by file identity (a 128-bit id that
follows the file across renames). Dirty marks and the voter version
table are saved in the store flusher's batches. Missing blocks are
found by comparing BLAKE3 block hashes.

**Status.** In main. Described in the README under Freshness, File
identity, and Journal and dirty blocks.

## 2026-11-17 — Locks

**Choice.**

- `lock_wait` blocks until the wait is used up, then the operation
  fails with `EBUSY` (`lock_wait: 0` fails at once).
- Lock keys are paths relative to the mount root, not inode numbers.
  Renaming a locked path (or a path that contains a locked file, or
  renaming onto one) fails at once with `EBUSY`; it does not wait for
  `lock_wait`, and the other node's lock is never moved.
- A voter's start-up grace is skipped when all nodes start fresh
  (the cold-start probe: no live lease can depend on what this node
  forgot).
- For cluster identity, the handshake rejects a peer only when
  `cluster_name` differs. A mismatch of node-id lists is accepted
  with a warning in the log, `.syncfs/peers` and `status.json` (each
  node still computes quorum from its own peer list). Other handshake
  refusals (`SameNodeId`, `UnknownNode`, `WrongDirection`) are
  routing checks, not identity.

**Status.** In main. The identity warning is 2613de7 (protocol 3,
“identity option B”).
