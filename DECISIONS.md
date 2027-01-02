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

## 2027-01-02: #155: file live on one node, only its kept copy on the others, option 1 chosen by Claude

**Issue:** [#155](https://github.com/oliverclaude/syncfs/issues/155). Status: decided, not yet merged. Chosen by Claude 2027-01-02 13:09 SAST. No protocol change.

- 1. When a node has a file only as a kept copy in `.syncfs-conflicts`, and a connected peer has the same file live at a path with exactly the same bytes, the node renames its kept copy to that live path and clears the kept marker. No transfer.
- 2. Same condition, but the node drops its kept copy and copies the live file from the peer. Extra transfer.
- 3. Leave it for now.
- **Chosen by Claude: option 1.** If something else occupies the live path here, or its directory is missing here, the copy stays and this is logged.

## 2027-01-02: #149, #150, #153, #154: kept copies left on one node and soak leftovers

**Issues:** [#149](https://github.com/oliverclaude/syncfs/issues/149), [#150](https://github.com/oliverclaude/syncfs/issues/150), [#153](https://github.com/oliverclaude/syncfs/issues/153), [#154](https://github.com/oliverclaude/syncfs/issues/154). Status: decided, not yet merged. No protocol change.

**#149 case 1 (partition,kill 0x2 r1): a kept copy beside the same file live under another name.** Chosen by Claude (2027-01-02 08:55 SAST, confirmed 10:09 SAST): drop the kept copy only when its content matches the live file exactly. If one inode has both names (a hard link), removing the kept name is enough.

**#149 case 2 (partition,kill 0x7 r1): a kept copy that is the only name left here, while the other nodes deleted the file.**
- Earlier option 3 (08:55 SAST): the keeper re-announces the copy so every node restores it.
- Option A (10:09 SAST): instead of re-announcing, the keeper drops its kept copy once it learns that the deletion covered or saw that content version. Same "the deleter saw it" rule as #43 D2 A and group 1 D1 A, applied in reverse. Content newer than the deletion, or outside its history, stays.
- **Chosen by Claude: option A, 2027-01-02 10:09 SAST.** The re-announce was dropped because the deleters had seen the content: in 0x7 the kept copy and the deletion are both version 3.3, and a Preserve of that version does not restore a file deleted at the same version.

**#153:** plain fix. When the conflict name a file is sidelined to already exists on disk but is not indexed, reuse it if it has exactly the same bytes, otherwise move it aside under `.syncfs/`, then finish the create.

**#150:** plain fix, soak checker only. Accept a directory conflict copy that holds files.

**#154:** plain fix, soak checker only. Accept a kept copy in `.syncfs-conflicts` whose content is a known write replaced by another node's rename onto, or unlink of, the same path while the write was running, even with no fault.

## 2027-01-02: #146: name collision for the kept-copy folder .syncfs-conflicts, options 2+3 chosen by Claude

**Issue:** [#146](https://github.com/oliverclaude/syncfs/issues/146). Status: decided, not yet merged. Answer given around 2026-12-30/2027-01-02, recorded 2027-01-02. No protocol change.

**Location (2026-12-30 13:16):** kept copies of deleted files go in the hidden folder `.syncfs-conflicts/` at the mount root, as `.syncfs-conflicts/<file id hex>`. Rename, link and create conflict copies stay unchanged.

**If a user file or symlink named `.syncfs-conflicts` already exists at the root:**
- 1. Leave the user's file alone and keep the old kept-copy names while the name is taken.
- 2. Rename the user's file aside deterministically on every node, to `.syncfs-conflicts.syncfs-conflict-<its file id hex>`, journaled so it replicates, and log a warning.
- 3. Reserve the name from now on: creating, renaming onto, linking, mkdir or symlinking `.syncfs-conflicts` at the root by users fails with an error, the same way as the reserved `.syncfs`.
- **Chosen by Claude: 2+3.** An existing user directory with that name is used as the folder.

## 2026-12-30: #140, #146, #147, #148: kept conflict names and rebuild placeholders, #146 B and #147 A chosen by Claude

**Issues:** [#140](https://github.com/oliverclaude/syncfs/issues/140), [#146](https://github.com/oliverclaude/syncfs/issues/146), [#147](https://github.com/oliverclaude/syncfs/issues/147), [#148](https://github.com/oliverclaude/syncfs/issues/148). Status: decided, not yet merged. Decided 2026-12-30 12:25 SAST. No protocol change.

**#146: kept copies of one file ending up under different conflict names.**
- A. Carry the keeper's chosen name in the Preserve entry. Does not cover restores from Data, and adding a field is a protocol change.
- B. Name kept conflict copies from the FileId only (`syncfs-conflict-<file id hex>` at the root; location chosen by Claude 2026-12-30 13:16: hidden `.syncfs-conflicts/` folder, so `.syncfs-conflicts/<file id hex>`). Keep the `kept_after` marker so placement never moves them back. Existing old-style kept copies are renamed once, locally, the same way on every node.
- C. Restorers rename later. Extra visible rename; depends on Preserve carrying the keeper's name.
- **Chosen by Claude: B.**

**#147: leftover conflict copies after partition and upgrade soaks.**
- A. Fix the known parts now and file a new issue for the two unexplained partition cases (0x2 r1, 0x7 r1).
- **Chosen by Claude: A.** The unexplained cases are #149.

**#147 upgrade: plain fix.** A rebuild placeholder is deleted only when every data peer is connected and says the file is absent or removed.

**#148 / #140: plain fix.** The soak harness opens files with `O_CLOEXEC`, so a restarted daemon does not inherit an open descriptor and keep its lock.

## 2026-12-30: #8, #126, #139, #142: Stale locked reads and rename races, Q1 A, Q2 A and Q3 A chosen by Claude

**Issues:** [#8](https://github.com/oliverclaude/syncfs/issues/8), [#126](https://github.com/oliverclaude/syncfs/issues/126), [#139](https://github.com/oliverclaude/syncfs/issues/139), [#142](https://github.com/oliverclaude/syncfs/issues/142). Status: decided, not yet merged. Decided 2026-12-30 07:19 SAST. Applies to protocol 9; no protocol change.

**Q1 (#139): writing to an open file after its lock lease lapses.**
- A. Return an error (`EIO`, `LockError::Lapsed`) on the next write once the lease has lapsed (or `EROFS` while quorum is still lost), requiring the program to reopen the file. Never silently re-acquire the lock and drop the write. Also re-check the lease after `acquire_content` / `ensure_fresh`. Normal connected writes, which renew every `lease / 3`, are unaffected.
- B. Re-acquire the lock with a fresh session, check freshness, and allow the write to continue on the existing file handle.
- **Chosen by Claude: A.**

**Q2 (#142): announcing a newly created file's version to voters.**
- A. After a create (and on the rare join and post-handoff bump paths), confirm the new version with a quorum round before returning, reusing the existing `LockConfirm` / `LockConfirmed` messages (+1 RTT on create only, no protocol change).
- B. Keep the version unannounced until release and rely on peers to discover it from journal handoff.
- **Chosen by Claude: A.**

**Q3 (#8): clearing the rename moved mark on cached FUSE names.**
- A. Keep the moved mark until the kernel has actually dropped the old name (sequence-counter based, cleared when `syncfs-inval-e` finishes `inval_entry` or when the inode is forgotten), so every concurrent open through the old name gets `ESTALE` and re-looks up, not just the first one. Also preserve `#124` rejoin-gate detection with a per-inode `moved_gen` counter.
- B. Keep the one-shot `take_moved` clear and rely on `inval_entry` winning the race.
- **Chosen by Claude: A.**

**#126: plain fix.** Swap `record_version` and `invalidate` in `apply_data` so page-cache invalidation is queued before the new version is recorded, matching `copy_from`.

## 2026-12-30: #131, #134, #135, #136, #137: Preserve follow-ups, D1 A, D2 A and D3 A chosen by Claude

**Issues:** [#131](https://github.com/oliverclaude/syncfs/issues/131), [#134](https://github.com/oliverclaude/syncfs/issues/134), [#135](https://github.com/oliverclaude/syncfs/issues/135), [#136](https://github.com/oliverclaude/syncfs/issues/136), [#137](https://github.com/oliverclaude/syncfs/issues/137). Status: decided, not yet merged. Decided 2026-12-30 05:39 SAST. Applies to protocol 9; no protocol change.

**D1 (#131, #137): whether the deleter saw the content.**
- A. One content-version rule on keepers and receivers, filling in missing deletion history from peers or later queued entries. Stamps are used only for versionless files.
- B. Keep the previous OR rule and make all nodes restore whenever one node kept the content.
- C. Keep divergent rules but have a refusing receiver tell the keeper to delete.
- **Chosen by Claude: A.**

**D2 (#135, #136): where content kept across a deletion lives.**
- A. Keep the FileId, move the kept content to the same conflict name on every node, and save a marker so placement never moves it back to the deleted name. Later removals replicate, with no duplicate conflict copies.
- B. Delete the original FileId everywhere and replicate one separate conflict file with a deterministic new FileId.
- C. Allow the restored content to return to the free original name, and only broadcast later removals.
- **Chosen by Claude: A.**

**D3 (#131): missing content that no connected node has.**
- A. Stop with a warning when the origin confirms the deletion and all connected nodes definitively lack the content. Keep retrying on timeouts or disconnects.
- B. Stop only when complete lineage proves the deletion covered the content; otherwise retry indefinitely.
- C. Move the entry to a separate persistent pending list and continue with later entries.
- **Chosen by Claude: A.**

**#134: plain fix.** No directory is preserved as a conflict copy. A preserved directory reuses an existing directory at its path or is recreated there if missing. Only empty leftover conflict directories are removed. Intentional conflict directories from directory attribute, create and rename conflicts (issue #54) remain.

## 2026-12-29: #43: option 1 with Preserve entry (B) and restore-if-newer-or-unseen (A), chosen by Claude

**Issue:** [#43](https://github.com/oliverclaude/syncfs/issues/43). Status: decided, not yet merged.

**Cause.** Nodes kept, deleted or moved conflicting files by local decisions that other nodes never heard about. A Rename overwrote whatever file was at its destination on each receiver, and a file kept after a late Remove or Rename was not announced. The nodes reported in sync while their trees differed.

**Options.**
1. Make each destructive rename identify the file it replaced, and announce files that are preserved.
2. Make placement itself consistent across nodes.
3. Compare whole trees between live nodes.

How to announce a kept file:
- A. Reuse existing Create, Data, Rename and Sideline entries.
- B. Add a new protocol 9 Preserve entry.
- C. Save the preserved content as a separate new conflict file.

When the receiver has deleted that file:
- A. Restore it as a conflict copy if the kept content is newer than the deletion or the deleter had not seen it.
- B. Always restore it as a conflict copy.
- C. Never restore a file recorded as deleted.

**Chosen by Claude:** option 1 (2026-12-29 14:13 SAST); Preserve entry (B) and restore-if-newer-or-unseen (A) (2026-12-29 16:15 SAST).

**What changed.**
- Protocol 9: Entry::Rename gains a trailing field naming the FileId it replaced, or that the destination was free. Receivers overwrite only that file; any other file at the destination is moved to a conflict copy and announced with Preserve.
- New Entry::Preserve names the file, its version, how to get its contents (inline for small files, fetched by FileId otherwise) and where it was kept. Late removes and renames that keep a file announce it too, as does newer data kept for a locally deleted file.
- A receiver restores a missing file, leaves a file it already has, and never announces a received Preserve again. If it deleted the file, the stored deletion record decides whether to restore a conflict copy.
- A removal learned from a peer without its Remove entry records the deleter's lineage too. If restoring fails to fetch content and a peer reports a later deletion that had seen that content, the file stays deleted.
- If a rename's destination only holds the index record of another file that is missing on disk, that record moves to its conflict name and the rename proceeds.
- While any node is below protocol 9, the cluster keeps the previous behaviour, and connections at 7 and 8 use the old Rename shape.

## 2026-12-29: #28: option 1, chosen by Claude

**Issue:** [#28](https://github.com/oliverclaude/syncfs/issues/28). Status: decided, not yet merged.

**Cause.** A create takes its lock before the file exists, so the version of its first write is never announced to the voters. VersionTable::on_release ignored that written version on release. The next writer chose its own version before the lock handoff applied the creator's write. If the next writer had a lower node number, its write got a lower version and peers discarded it, so later reads under the lock saw the creator's content. This happens without faults too.

**Options.**
1. Record unannounced written versions in VersionTable::on_release, and bump the session version after the handoff if the local copy is newer.
2. Announce the create session's version to voters in open_created.
3. Choose or re-confirm the session version after the lock handoff.

**Chosen by Claude (2026-12-29 06:13 SAST):** option 1.

**What changed.**
- src/repl/version.rs: VersionTable::on_release records a written outcome as latest (pending false, holder the writer) when latest is none or older.
- src/lock/manager.rs: after the handoff, a new session whose local copy is at or above the session's version bumps its version above that copy. No protocol change and no extra confirmation round trip.

## 2026-12-28: #124: option 2, re-check moved marks after the rejoin gate wait. Chosen by Claude (2026-12-28).

**Issue:** [#124](https://github.com/oliverclaude/syncfs/issues/124). Status: decided, not yet merged.

**Cause.** Not a regression of #42/#53. After a restart, a write-open looked the name up on the stale disk and checked the moved mark before open_write. open_write then waited in the rejoin gate while a peer's rename of that file was applied and marked the inode moved. After the wait, the open locked and wrote the inode at its new path, so the committed Rmw of c/f0 landed in b/f2 and c/f0 was missing on every node.

**Chosen by Claude (2026-12-28 21:08 SAST):** option 2. Re-check take_moved / take_moved_from after the rejoin gate wait for every mutating FUSE op that a peer rename applied during the wait could redirect. On a hit, undo anything taken (release_write for a write-open) and return ESTALE so the kernel looks the name up again.

**What changed.** src/fs/mod.rs:
- open_inode: after open_write returns, re-check take_moved; on a hit release the write lock and return ESTALE.
- mutate: after hooks.before (which waits in the rejoin gate), one helper moved_after_gate re-checks unlink and rmdir (take_moved_from), rename (take_moved_from on the source, and on the target for exchange), path-based setattr without a file handle (take_moved), and setxattr/removexattr (take_moved). On a hit it returns ESTALE before the change; the guard is dropped, which releases the locks.

**Other ops.**
- rmdir: included, same name-based Remove as unlink.
- xattr: included, inode-based like setattr.
- setattr with a file handle (ftruncate, fchmod): not re-checked. The caller opened that file, and a renamed open file is still that file.
- Write, allocate on an open handle: not re-checked, same reason.
- create, mkdir, mknod, symlink: not re-checked. They create the name itself; if a peer moved the old occupant away the name is free, and if a peer put something there the exclusive create fails with EEXIST.
- link: not re-checked. The source is the inode being linked, which stays that file after a rename, and the new name fails with EEXIST if taken.
- Read-only open: not held by the rejoin gate.

**Tests.** The open test and the truncate test (open with O_TRUNC) fail before the fix. The unlink and rename tests with the same setup pass before the fix too: unlink and rename act on the name on disk, so when the name is gone they return ENOENT anyway, and rename also compares the source identity after its lock wait.

## 2026-12-28: #122: option 1, fix the soak harness so a restart does not pass a stale listen fd

**Issue:** [#122](https://github.com/oliverclaude/syncfs/issues/122). Status: decided, not yet merged.

**Problem.** After #61, the soak harness kept the passed listen fd in the global `SOAK_LISTEN_FD` and never cleared it. A restart of a killed node then passed the closed (or reused) fd number on, and the spawn failed with EBADF. Soaks with kill faults stopped after about 16 s.

**Options.**
1. Fix the test harness, then rerun the full soak.
2. Soak with the harness from before #61, in a scratch worktree only.
3. Run only fault modes that do not restart nodes.

**Chosen by Claude (2026-12-28 18:05 SAST):** option 1.

**Fix shape: bot default, Claude did not choose.** Clear `SOAK_LISTEN_FD` right after `spawn_tied` returns, next to dropping the listener. The spawn is done by then, so the first start still hands the listener over and the #61 port handoff is unchanged. The other shape was to pass the fd per start instead of through the global.

## 2026-12-27: #103: option 1, decide who won when `from` still names the file. Chosen by Claude (2026-12-27).

**Issue:** [#103](https://github.com/oliverclaude/syncfs/issues/103). Status: decided, not yet merged.

**Problem.** A sideline moves a winning file's contested link aside when the file has other hard links. Sideline apply skipped the move as "won here" only when `from` was the file's only name (#58, sideline option 2). With another link it moved `from` to the conflict name even on a node where the file won the live path. Placement does not put a multi-link conflict copy back.

**Options.**
1. Decide who won when `from` still names the file. If the file at `from` won, by the same version and FileId comparison the create conflict uses, leave `from` in place even when the file has other links. If it lost, move `from` to the conflict name as today.
2. Skip whenever `from` still names the file, even with other links. This undoes option 2 for a loser that is still at `from`.
3. Keep option 2 and teach placement to restore a multi-link winner.

**Chosen by Claude (2026-12-27 16:10 SAST):** option 1.

This supersedes the accepted rare case of #58 sideline option 2: a file with another link that won the live path is no longer moved aside, when the other file can be identified.

**Other file not identified.** The other file is the one other file indexed at a conflict copy of `from` (`from.syncfs-conflict-<fileid>`). If there is none, or more than one, the comparison cannot be made. Then `from` is still moved to the conflict name, as #58 option 2 did. The #101 test `sideline_of_one_hard_link_moves_that_link` has no other file and expects that move.

## 2026-12-27: #119: option 1, repeat the round when the paused write is refused. Chosen by Claude (2026-12-27).

**Issue:** [#119](https://github.com/oliverclaude/syncfs/issues/119). Status: decided, not yet merged.

**Problem.** `reconnect_wait_check_ignores_a_pause_during_the_write` failed in CI: the write in flight during node 2's pause returned EROFS. The 800 ms stop is longer than the 300 ms peer-down timeout, so on resume node 2 sees its peers down until they reconnect and the lock refuses the write with EROFS for no quorum. That refusal is designed. The #116 wait only runs between rounds, not for the write already in flight.

**Options.**
1. Test only: if the write in flight during the pause gets EROFS, wait until node 2's peers and quorum are back and node 2 is no longer rejoining, the same wait #116 uses, then repeat that round with a fresh pause, up to 3 attempts per round. The pause-accounting assert stays.
2. Test only: retry EROFS in the writer thread. The successful retry happens after the pause has ended, so that round may no longer show a write that spanned the pause.
3. Product: after a pause, a write waits for quorum to return instead of failing with EROFS at once.

**Chosen by Claude (2026-12-27 08:06 SAST):** option 1, test-only. No product change.

**Trade-off.** Repeating a round costs extra test time. A round that keeps being refused fails at the limit of 3 attempts, with a message that says so.

## 2026-12-27: #111: option 1, the reconnect catch-up tests retry mkdir on EBUSY. Chosen by Claude (2026-12-27).

**Issue:** [#111](https://github.com/oliverclaude/syncfs/issues/111). Status: decided, not yet merged.

**Problem.** `reconnected_node_catches_up_before_changes` failed in CI: mkdir on the reconnected node 2 got EBUSY (16) instead of EEXIST (17). After the pause, node 1 can stay away past node 2's reconnect wait. Node 2 then takes changes and refuses the create for the lock handoff gap (#42), the same designed EBUSY as #81 case 2. The test retried only EROFS.

**Chosen by Claude (2026-12-27 06:11 SAST):** option 1, test-only. Both `reconnected_node_catches_up_before_changes` and a delayed-redial sibling retry mkdir on EBUSY with `retry_while_busy`, bounded by CONVERGE (8 s), as #81 does. The EROFS retry stays, and the result must still be EEXIST. The 4 s elapsed check is dropped, because it is shorter than that retry bound.

**Trade-off.** The test accepts a temporary EBUSY while node 2 is still catching up, so it no longer fails on that designed refusal. It still fails if the mkdir does not end as EEXIST within CONVERGE. The delayed-redial sibling also widens the #81 test hook: `SYNCFS_TEST_REDIAL_DELAY_MS` now delays the wait after a session that was up, not only once the backoff is at its cap, because a paused peer comes back before the cap. The hook still does nothing when the variable is unset.

## 2026-12-26: #116: option 1, the test waits for node 2's peers to reconnect before the next timed write. Chosen by Claude (2026-12-26).

**Issue:** [#116](https://github.com/oliverclaude/syncfs/issues/116). Status: decided, not yet merged.

**Problem.** `reconnect_wait_check_ignores_a_pause_during_the_write` failed now and then. The logged "did not run" time covers the 800 ms stop. The extra counted time comes after node 2 resumes, while it waits for its peers to reconnect and to catch up, and that wait is not logged as a pause. Under CPU load the next write could also fail with EROFS while node 2 had no quorum.

**Options.**
1. Change only this test: after node 2 resumes, wait until its peers are connected again, it has quorum, and it has caught up, before the next write is timed.
2. Change the accounting both timing tests share, so the catch-up wait after a pause is also subtracted. This needs timestamps or a recorded duration in the product log.
3. Change the product so a write after a pause waits for quorum instead of failing with EROFS.

**Chosen by Claude (2026-12-26 16:05 SAST):** option 1. Test only; no product change.

**Trade-off.** The test no longer covers a write that lands while the peers are still reconnecting.

## 2026-12-26: #113: option 1, grace period of 2 s, chosen by Claude (2026-12-26).

**Issue:** [#113](https://github.com/oliverclaude/syncfs/issues/113). Status: decided, not yet merged.

**Problem.** After #44, the soak checker still rejected the kept conflict copy of 0x5 r1. Its saved write started at 28.804 s, and the last fault event was a heal at 28.412 s. The trace showed an earlier divergence, from lock fallbacks at 26.135 s, that was still unresolved after that heal: node 2 unlinked and created `a/f3` again, and node 3's other file survived and later met the new one. The copy is legitimate.

**Options.**
1. Give the checker a grace period after a heal: accept a copy if any fault or heal happened within 2 s before the saved write started.
2. Let the checker look for an earlier unresolved divergence on that path in the recorded reads.
3. Change the product so nodes settle earlier divergence before a later unlink or create.

**Chosen by Claude (2026-12-26 08:43 SAST):** option 1. In addition to the #44 rule, the soak checker accepts a conflict copy if a fault or heal on any node happened within 2 s (the reconnect wait, `DEFAULT_REPL_RECONNECT_WAIT`) before the losing write started. Checker only; no product change.

## 2026-12-26: #44: option 1, the soak checker accepts a conflict copy when any node had a fault at or after the saved write. Chosen by Claude (2026-12-26).

**Issue:** [#44](https://github.com/oliverclaude/syncfs/issues/44). Status: decided, not yet merged.

**Problem.** The partition,kill soak rejected conflict copies whose saved write was by a node that was not cut off or restarted after that write. A cluster test on main shows the copy can be legitimate: after a handoff gap, a node that was away comes back with a newer file that wins, and the file kept aside is the one written by the node that stayed up.

**Options.**
1. Accept a copy when any node had a fault at or after the saved write started.
2. Accept a copy when the other node, the one whose file won or that was away, was cut off or restarted.
3. Change the product so the staying node's file is not moved aside.

**Chosen by Claude (2026-12-26 05:27 SAST):** option 1. The soak checker accepts a conflict copy when any node had a fault (cut off, killed, or restarted) at or after the saved write started, not only the node that wrote it. Checker only; no product change.

**Known looseness.** An unrelated fault after the write also excuses the copy, so a truly spurious copy can pass if some node had a fault afterwards.

**Remaining case.** Of the 4 kept copies, 3 now pass. 0x5 r1 still fails: its saved write started at 28.8 s, and the last fault event was a heal at 28.4 s, so no node had a fault at or after the write.

## 2026-12-25: #46: option 2, keep the 500 ms limit and discount a logged pause. Chosen by Claude (2026-12-25). Subtracting rather than retrying: bot default, Claude did not choose.

**Issue:** [#46](https://github.com/oliverclaude/syncfs/issues/46). Status: decided, not yet merged.

**Problem.** `reconnect_waits_are_short` failed once in CI when a write took 816 ms, over its 500 ms limit. The original log was lost. Locally the writes take a few ms, and a pause of node 2 followed by a write does not slow that write (4-7 ms). Stopping node 2 for about 800 ms while a timed write is in flight makes that write take about 805 ms, which matches the failure: the stall itself is inside the measured time.

**Options.**
1. Raise the 500 ms limit.
2. Keep the 500 ms limit, but do not fail a write that was slow because node 2 logged a pause.
3. Change the product reconnect check.

**Chosen by Claude (2026-12-25 20:54 SAST):** option 2. The 500 ms limit stays. A timed write counts its wall-clock time minus any "this process did not run for N ms" that node 2 logged while the write was in flight. Subtracting rather than retrying the write once was the bot default; Claude did not choose that detail. The node log has no timestamps, so a pause line that appears between the start and the end of the write is taken as a pause that ended during it. Test only; product behaviour is unchanged.

## 2026-12-25: #106, #105: option 1, extend the #56 fix: recreate a removed parent before a rename into it, and send a child for a renamed directory to its new name. Chosen by Claude (2026-12-25).

**Issues:** [#106](https://github.com/oliverclaude/syncfs/issues/106), [#105](https://github.com/oliverclaude/syncfs/issues/105). Status: decided, not yet merged.

**Problem.** In #106, node 1 removed the empty directory `d` during a handoff gap, and node 2 renamed `f` into it (`d/f`). Node 2 kept `d` (the #56 late-rmdir skip), but node 1 skipped the rename because `d` was gone there. In #105, node 1 renamed `d` to `e` during the gap, and node 2 made a child inside `d`. Node 2 moved the child to `e` with the directory, but node 1 skipped the child's create because `d` was gone there. In both cases the nodes ended different.

**Options.**
1. Extend the #56 fix.
2. Keep the late change and save the child under a conflict name.
3. Undo the late directory change on the node that still has the child.

**Chosen by Claude (2026-12-25):** option 1, extend the #56 fix. A rename into a directory this node removed makes the directory again with its old id, then renames. Each node also remembers where it renamed a directory (persisted `renamed_dirs`, old name to new name). A create, or a rename into, under the old name applies under the new name, following chains.

**Forgetting rule.** `removed_dirs` entries are kept until the directory is made again for a child. `renamed_dirs` entries are likewise kept, with no timeout, and dropped when a directory is made at or renamed to the old name again, so a later directory at that name is not confused with the renamed one.

**Not fixed here:** [#108](https://github.com/oliverclaude/syncfs/issues/108) and [#109](https://github.com/oliverclaude/syncfs/issues/109).

## 2026-12-25: #56: option 1, keep the directory and the new child: a late rmdir of a directory that gained a child the remover had not seen is skipped, and a missing parent is recreated for the child. Chosen by Claude (2026-12-25).

**Issue:** [#56](https://github.com/oliverclaude/syncfs/issues/56). Status: decided, not yet merged.

**Problem.** During a handoff gap, node 1 removed the empty directory
`d` and stopped before node 2 applied it; node 2, after
`handoff_gap_timeout`, created a file or subdirectory inside `d`.
When node 1 returned, node 2 skipped the late rmdir ("Directory not
empty"), and node 1 skipped the child's create ("No such file or
directory"), so the nodes differed. The late-remove check looks only at
the stamp of `d` itself, and a child does not stamp its directory. A
killed node 1 hid this, because the compare after an unclean stop
restored `d` and the child from node 2.

**Options.**
1. Keep the directory and the new child on every node.
2. Let the rmdir win, and save the child under a conflict name.
3. Keep `d` deleted, and keep the directory and its child in a conflict directory.

**Chosen by Claude (2026-12-25):** option 1, keep the directory and the
new child. A late rmdir of a directory with something under it that the
remover had not seen is skipped. Each node remembers the directories it
removed (persisted `removed_dirs`, with their ids). When a create
fails because its parent is missing and that parent is a directory this
node removed, the parent is made again with its old id, then the child
is created.

**Open follow-ups:** [#105](https://github.com/oliverclaude/syncfs/issues/105)
(late rename of a directory that got a new child during the gap) and
[#106](https://github.com/oliverclaude/syncfs/issues/106) (late rmdir of
a directory a peer renamed a file into during the gap) are not fixed
here.

## 2026-12-25: #57: closed as fixed by #54 (30488ab, prepare_rename adopts the id of an untouched pre-existing file); regression test added. Chosen by Claude (2026-12-25).

**Issue:** [#57](https://github.com/oliverclaude/syncfs/issues/57). Status: decided, not yet merged.

**Problem.** In #42 test 2, node 1 renamed `f` to `g` and died before
node 2 applied it; node 2 wrote `f`. On builds before #54 the nodes
never converged afterwards.

**Finding.** The failure does not reproduce on main (9 of 9 runs
converge). It diverges on builds from before 30488ab (d6dbf8c 3 of 3,
b5f9d94 1 of 1). 30488ab (#54, PR #55) made `prepare_rename` adopt the
id of an untouched pre-existing file, so the rename names the file and
the new path is indexed under that id.

**Chosen by Claude (2026-12-25):** option 1, close #57 as fixed by #54
and add the convergence test as a regression test.

## 2026-12-24: #58: B, chosen by Claude; sideline multi-link: option 2, chosen by Claude

**Issues:** [#58](https://github.com/oliverclaude/syncfs/issues/58),
[#101](https://github.com/oliverclaude/syncfs/issues/101). Status: decided, not yet merged.

**Problem.** Renaming one hard link of a file left the peer with the
wrong names, and both nodes still reported in_sync. When a peer applied
the rename, it looked the file up by id and used the file's first name
in sorted order, not the name the entry said was moved. The sideline
(conflict-name move) used the same lookup (#101).

**Chosen by Claude:** B, 2026-12-24. local_path (src/repl/apply.rs)
prefers the name it was given when that name still belongs to the file
id, and otherwise follows the id (index.path_of). This applies to every
caller: rename, link, sideline, attribute and xattr lookups.

**Chosen by Claude:** sideline multi-link: option 2, 2026-12-24. With B,
a sideline whose source still names the file would find src == from and
skip it as "won here". So in Sideline apply, that skip applies only when
from is the file's only name. If the file also has other links, from is
moved to the conflict name to, as the node that made the sideline did.

**Accepted rare case (part of option 2):** on a node where a file with
another link won the live path, a sideline now moves from to the
conflict name, where before it skipped only if from was the first name
in sorted order.

## 2026-12-24: #59: B, new nodes ignore xattr entries that have no version

**Issue:** [#59](https://github.com/oliverclaude/syncfs/issues/59). Status: decided, not yet merged.

**Problem.** Nodes on an older build (protocol 7 only) do not refuse
xattr changes while the cluster is at protocol 7. Their xattr entries
carry no version, and new nodes applied them without checks, so the
#54 late-xattr winner rule and directory conflict copies could not
apply to them.

**Chosen by Claude:** B, 2026-12-24. New nodes ignore xattr entries
that have no version (from protocol-7 old builds, or old journal
entries reread after an upgrade). Old-node xattr changes are then lost
on new nodes, which can differ from the old node.

**Options considered:**

- **A:** accept them, but treat a missing version as the lowest version
  when the change is late, so a late one loses to any versioned change.
- **B:** ignore xattr entries that have no version.
- **C:** accept them as before and document the rolling-upgrade limit.

**Bot defaults (bot default, Claude did not choose):**

- In `src/repl/apply.rs`, an xattr entry for a file or directory with
  version `None` is not applied and returns "not applied". A warning
  with the path, the xattr name and the origin node is logged once per
  entry.
- The entry is still marked applied and acknowledged, so it is not
  retried or resent. It is still kept for forwarding (the relay log),
  as before: entries are applied strictly in sequence order, so a
  missing sequence number would stall later entries from that origin
  on a node that gets them through a relay. Forwarding it only passes
  on an entry that every new node ignores the same way.
- Mode, owner and other non-xattr parts are unchanged: an entry with
  no version never carried them.
- README: a known-limits line says that during a rolling upgrade,
  xattr changes made on old (protocol-7) nodes are not replicated to
  new nodes.

## 2026-12-24: #97: A plus remove unused port pick, chosen by Claude

**Issue:** [#97](https://github.com/oliverclaude/syncfs/issues/97). Status: decided, not yet merged.

**Problem.** Lib unit test harnesses bound port 0 to pick a free port,
closed it, and let the node bind the number later. Another listener
could take the port in between, so the node failed with "Address
already in use" (the same race as #61).

**Chosen by Claude:** A plus remove unused port pick, 2026-12-24.

- **A** at the 3 harnesses that bind (`src/lock/hooks.rs`,
  `src/repl/prepare.rs`, `src/repl/repair.rs`): keep the bound listener
  and hand it to the node with `Network::listen_on`, through one small
  shared test-only helper in `src/net/membership.rs`.
- Remove the unused port pick at the 4 single-node sites
  (`src/lock/hooks.rs`, `src/repl/reconcile.rs`, `src/repl/apply.rs`
  twice). Those nodes list only themselves as peers, so `Network`
  starts with no peer slots and never binds the listen port. Config
  still needs a nonzero listen port, so they use the fixed port 1,
  which is never bound.

## 2026-12-24: #61: A, keep the picked listen socket open and hand it to the node

**Issue:** [#61](https://github.com/oliverclaude/syncfs/issues/61). Status: decided, not yet merged.

**Problem.** `listen_ports` in `tests/common/mod.rs` bound a port to
check it was free, then closed it and returned the number. The node
bound the port later, and another listener could take it in between,
so the node failed with "Address already in use".

**Chosen by Claude:** A, 2026-12-24. Keep the check socket open and
pass it to the node, which uses it instead of binding the port again.
The daemon's normal start path stays unchanged.

**Rejected:**

- **B:** bind port 0 inside the node and read the real port back.
  Rejected: config rejects port 0, and tests write ports into peer
  lists before starting, so startup order would change.
- **C:** retry on "Address already in use" in the test helpers.
  Rejected: a retry must rewrite the port in every peer list and
  restart nodes already started, and it narrows the race instead of
  removing it.

**How it is done.** `listen_ports` returns the bound listeners.
In-process tests (protocol, net, locks) keep them per thread and give
each to the node through the new `Network::listen_on`, a hidden public
method used only by tests; `Network::start` then listens on it instead
of binding. Tests that spawn the `syncfs` binary (cluster, soak) cannot
pass a socket directly, so the child gets a copy of the listener on
descriptor 200 before exec, and `listen` uses it when
`SYNCFS_TEST_LISTEN_FD` is set. The variable is removed once read, so a
restart binds its port as usual. Without the variable, `listen` binds
as before.

## 2026-12-24: #95: A, stop the harness background threads before the test's placement pass

**Issue:** [#95](https://github.com/oliverclaude/syncfs/issues/95). Status: decided, not yet merged.

**Problem.** `placement_leaves_unknown_and_equal_versions_alone` failed
once in CI with `(deferred, waiting)` = (1, 2) instead of (0, 3). The
harness's background placement loop can be looking at one of the pairs
at the same moment as the test's own pass. `place_one` then cannot mark
the pair as being written and counts it as deferred, before it gets to
the unknown or equal version check that would count it as waiting.

**Options considered:**

- **A:** stop the harness's background threads before the test's own
  placement pass. Test-only change.
- **B:** repeat the pass until no pair is deferred, with a time limit,
  then check the counts. Rejected: still relies on timing, and weakens
  the check if a pair is deferred for a real reason.
- **C:** make placement passes take turns in the product, so a pass
  waits instead of seeing another pass's hold. Rejected: a product
  behavior change for a test problem.

**Chosen by Claude:** A, 2026-12-24. Implemented as the test helper
`stop_background`, which stops and joins the harness's replication
threads and then lets replication run on, so a pass still does its
work. Used in the four placement tests that check pass counts.

## 2026-12-24: #62: A, a bad SYNCFS_SOAK_* value fails the soak run

**Issue:** [#62](https://github.com/oliverclaude/syncfs/issues/62). Status: decided, not yet merged.

**Problem.** A mistyped `SYNCFS_SOAK_SEED`, `SYNCFS_SOAK_SECS`,
`SYNCFS_SOAK_WORKERS` or `SYNCFS_SOAK_PATHS` was silently ignored and
the run fell back to the default. An unknown name in
`SYNCFS_SOAK_FAULTS` or `SYNCFS_SOAK_OPS` was silently ignored; if no
fault name matched, the run injected no faults and passed without
testing any.

**Chosen by Claude:**

- **Behavior A:** any bad value fails the run with a clear message,
  before the cluster starts. The message names the variable, the value
  and what is accepted.
- **Scope:** all six settings, `SYNCFS_SOAK_SEED`, `SECS`, `FAULTS`,
  `WORKERS`, `PATHS` and `OPS`.

**Rejected:**

- **B:** warn about a bad value and carry on with the default.
  Rejected: the run still goes ahead and can pass without testing what
  was asked for.
- **C:** fail on a bad value, but treat an empty value as unset (use
  the default). Rejected: an accidentally empty `FAULTS` would quietly
  change which faults run.
- **Scope, only the three settings named in the issue** (`SEED`, `SECS`,
  `FAULTS`). Rejected: the same silent fallback exists in `WORKERS`,
  `PATHS` and `OPS`.

**Bot defaults implied by A** (Claude did not choose these separately):

- An unknown name in `FAULTS` or `OPS` fails the run.
- `none` is allowed only on its own in `FAULTS`. `none` is not a known
  op, so in `OPS` it fails like any unknown name.
- Case handling is unchanged: `FAULTS` is case-sensitive and `OPS` is
  case-insensitive. The messages list the names in lower case.
- An empty value, or an empty item in a list, is a bad value. An unset
  variable still gives the default.
- `SECS=0` (the run does nothing for 0 s, then checks and passes),
  `WORKERS=0` (no worker does any operation) and `PATHS=0` (no paths,
  so a worker panics later when it picks one) are rejected: each must
  be at least 1.
- `SYNCFS_SOAK_KEEP` is unchanged.

Implemented as small pure functions in `tests/soak.rs` that take the
value as `Option<&str>` and return `Result`, checked at the start of the
run before the cluster starts.

## 2026-12-24: #63: A, keep the soak temp dir when the soak panics

**Issue:** [#63](https://github.com/oliverclaude/syncfs/issues/63). Status: decided, not yet merged.

**Problem.** When the soak panics before its final check, for example
"node N exited at start" or "cluster did not come up", its
`/tmp/syncfs-soak-*` directory was removed, so the node logs were lost
and the CI upload on failure found nothing.

**Options considered:**

- **A:** keep the directory whenever the soak ends in a panic, and print
  its path. Passing runs and normal final-check failures keep their
  current behavior.
- **B:** always keep the directory and print its path. Rejected: `/tmp`
  fills with soak directories from passing runs, including nightly CI
  runs, unless something cleans them up.
- **C:** keep the directory on a panic only in CI or when an env var is
  set. Rejected: local early panics still lose their logs unless the
  variable is set.

**Chosen by Claude:** A. Implemented as a wrapper around the temp dir
that is the last field of `Soak`, so the nodes are stopped before the
directory is kept or removed.

## 2026-12-24: #65: A, new soak ignore reason

**Issue:** [#65](https://github.com/oliverclaude/syncfs/issues/65). Status: decided, not yet merged.

**Problem.** Both soak tests (`soak_three_mounts` and
`soak_five_nodes_with_daemons`) had the `#[ignore]` reason "finds
divergence under concurrent writes; fixed in the next commits", from
2026-11-17. The issue also said the #14 entry in this file still said
"#2 is still open"; that was already fixed in 4e72258 (2026-12-15).

**Options considered:**

- **A:** "long randomized fault run; run explicitly with --ignored (the
  CI soak job does)". Factual, and does not depend on which bugs are
  open.
- **B:** "run by the soak workflow on pushes to main and nightly (#14)".
  Rejected: accurate today, but goes stale if the workflow changes, for
  example when it moves to pull requests.
- **C:** "soak not reliable yet; run with --ignored". Rejected: ties the
  text to open bugs again, which is how the old text went stale.

**Chosen by Claude:** A, the same text on both tests. The tests stay
ignored; only the reason text changes.

## 2026-12-23 16:52: #89: A, chosen by Claude, 2026-12-23 16:52

**Issue:** [#89](https://github.com/oliverclaude/syncfs/issues/89). Status: decided, not yet merged.

**Problem.** As root, one SIGTERM on a busy mount fails with EBUSY and
leaves the mount in place. When the shutdown deadline (#66) then exits
the daemon, the mount point stays behind as a disconnected FUSE mount.

**Options recorded on the issue:**

- lazily detach the mount itself before the deadline exit;
- leave cleanup to the operator or service manager.

**Chosen by Claude (2026-12-23 16:52):** A, at the shutdown deadline,
lazily detach the daemon's own mount before exiting, using the same lazy
detach path as the second signal (MNT_DETACH for root mounts, the
fusermount3 fallback for user mounts). The detach is skipped if the
mount is already detached, and the outcome is logged.

## 2026-12-23 16:13: #66: A, shutdown deadline after the first stop signal

**Issue:** [#66](https://github.com/oliverclaude/syncfs/issues/66). Status: decided, not yet merged.

**Problem.** After SIGINT or SIGTERM, a mount that is still busy (open
files, a working directory, held directory descriptors) keeps its daemon
running: as root the first signal fails with EBUSY, and after a lazy
detach the kernel keeps the FUSE connection until the last user is gone.
The daemon waited without a limit.

**Options considered:**

- **A:** a shutdown deadline. If the daemon has not exited N seconds
  after the first stop signal, it logs a warning and exits.
- **B:** after a lazy detach, abort the daemon's own FUSE connection.
- **C:** keep lazy-unmount semantics and fix the test harnesses.
- **D:** stop replication and other threads at the first stop signal
  (does not end the FUSE session by itself).

**Chosen by Claude (2026-12-23 16:13):** A, a shutdown deadline.
N = 10 s fixed (bot default, Claude did not choose). No abort and no new
setting.

## 2026-12-23 14:30: #69: A, keep a create's reserved lock until the create finishes

**Issue:** [#69](https://github.com/oliverclaude/syncfs/issues/69). Status: decided, not yet merged.

**Problem.** A create for writing reserves the write lock before the
create is journaled. The open after the create joins that hold only while
its lease is valid. If the lease lapsed in between, the open asked the
voters again and could fail with EROFS after the create was journaled,
leaving an empty file.

**Options considered:**

- **A:** keep the reserved hold until the create finishes, so the open
  can join it even after the lease lapsed. Later writes still check the
  lease and fail with EROFS while it is lapsed.
- **B:** renew the lease, or check its remaining time, before journaling,
  and fail the create cleanly if that fails. It only narrows the window.
- **C:** undo or remove the journaled create if the open fails.
- **A+B:** both.

**Chosen by Claude (2026-12-23 14:30):** A, keep the reserved hold until
the create finishes.

**Narrowed by Claude (2026-12-23 14:53):** only the create's own open
(`open_created`) may join a reserved hold whose lease lapsed. Normal write
opens and changes to a file that is not open keep the old rule: they join
only while the lease is valid, otherwise they ask the voters.

## 2026-12-23 13:56: #70: make five hard-coded timeouts configurable

**Issue:** [#70](https://github.com/oliverclaude/syncfs/issues/70). Status: decided, not yet merged.

**Problem.** `RECONNECT_WAIT` (2 s), `LATE_VERSION_WAIT` (2 s),
`RPC_TIMEOUT` (10 s), `HANDSHAKE_TIMEOUT` (5 s) and `FLUSH_INTERVAL`
(100 ms) were constants, while the other timeouts are settings.

**Choices:**

- **Names.** A: the same unprefixed style as the existing settings.
  B: prefixed by area. **B, chosen by Claude (2026-12-23 13:36):**
  `repl_reconnect_wait`, `repl_late_version_wait`, `repl_rpc_timeout`,
  `net_handshake_timeout`, `store_flush_interval`, with matching flags,
  `-o` keys and config keys.
- **Reload.** A: live, with `repl_late_version_wait` cluster-wide.
  B: all live. C: all fixed at start, like `handoff_gap_timeout`.
  **C, chosen by Claude (2026-12-23 13:36).** A reload that changes one
  is refused.
- **Scope.** A: all five in one PR. B: split in two. C: one PR per
  setting. **A, chosen by Claude (2026-12-23 13:36).**
- **Test hook `SYNCFS_TEST_FLUSH_INTERVAL_MS`.** A: keep it, overriding
  the setting. B: move the tests that use it to `store_flush_interval`
  and delete it. **B, chosen by Claude (2026-12-23 13:38).**
- **Validation.** A: the one safety rule as a hard error, the others as
  warnings. B: warnings only. C: every cross-setting rule a hard error.
  Claude first chose C (2026-12-23 13:36). Hard errors then clashed with
  existing tests: the reconnect wait against a 2 s `handoff_gap_timeout`,
  a 60 s flush interval against a 1 s lease, and the 10 s RPC timeout
  against a 2 s `freshness_timeout`. **Warnings for all cross-setting
  rules, chosen by Claude on 2026-12-23 at 13:56**, replacing his earlier
  C. Each warning says what can happen. The single-setting range checks
  (zero, min/max) stay hard errors: bot default, Claude did not choose.

## 2026-12-20 13:55: #74: A, start pause detection only after start-up

**Issue:** [#74](https://github.com/oliverclaude/syncfs/issues/74). Status: decided, not yet merged.

**Problem.** The pause detector's last-tick time started when the `Repl`
was constructed, before start-up. A slow start-up, longer than the pause
limit (3 heartbeats), was recorded as a pause. A peer's positions that
arrived before that false pause were then ignored, and the restarted
node's first change could fail with EBUSY. In
`handoff_timeout_refuses_with_ebusy`, that was node 1's own write after
its restart.

**Options considered:**

- **A:** start pause detection only after start-up: reset the detector's
  clock when its ticker starts, after `net::start`. Product change.
- **B:** after a pause, accept positions from the current connection.
  This changes the pause rules more broadly.
- **C:** in the test, retry node 1's write on EBUSY. Test only, but it
  hides a product refusal that users could also hit.

**Chosen by Claude (2026-12-20 13:55):** A, start pause detection only
after start-up.

**Rejected:** B (accept positions from the current connection after a
pause) and C (the test retries on EBUSY).

## 2026-12-20 08:26: #83: A, assert the end state only

**Issue:** [#83](https://github.com/oliverclaude/syncfs/issues/83). Status: decided, not yet merged.

**Problem.** `a_node_without_a_record_stops_being_a_holder` recorded node 1
as a holder of a file it has no record of, then checked that node 1 was
still listed before calling `drop_holdings_without_record` itself. The
harness starts a real `Repl`, whose background placement pass runs the same
drop. If that pass ran between the two, node 1 was already gone and the
check failed.

**Options considered:**

- **A:** assert only the end state: holders and committed holders [2, 3],
  committed version kept, 0 or 1 from the test's own drop call, and 0 from
  a second call. Test only.
- **B:** add a test-only hook to pause the placement loop in this test, so
  only the test's own call drops. Test only, but adds a hook to product
  code paths.
- **C:** run the drop logic on a bare version table, without a live
  `Repl` and its background threads. Test only, but needs more
  restructuring.

**Chosen by Claude (2026-12-20 08:26):** A, assert the end state only.

**Rejected:** B (test-only hook to pause placement) and C (bare version
table).

## 2026-12-18 17:04: Retry the restarted node's mkdir on EBUSY in the restart catch-up test (#81)

**Issue:** [#81](https://github.com/oliverclaude/syncfs/issues/81). Status: decided, not yet merged.

**Problem.** `restarted_node_catches_up_before_changes` restarts node 2 and
at once runs `mkdir d` on it, expecting EEXIST because node 1 made `d`
meanwhile. A restarted node holds its first change until it has caught up,
for at most the ~2 s start wait (#67). Node 1, the lower id, redials node 2
with a backoff of up to about 1.2 s, and catch-up follows. If that passes
the start wait, node 2 answers EBUSY while it is still behind: either the
rejoin gate refuses (#67), or node 1 is not connected yet and the create is
refused for the lock handoff gap (#42). Both answers are by design. The
test assumed the first mkdir always waits long enough.

**Options considered:**

- **A:** in the test, retry node 2's `mkdir d` on EBUSY for a bounded time,
  then expect EEXIST. No product change.
- **B:** in the test, wait until node 2 has caught up before the mkdir.
  This weakens the test, which checks that the first change itself waits
  for catch-up.
- **C:** make the product wait longer before refusing. This changes the
  start wait of #67.
- **D:** make the product wait for a peer that is briefly down. This is a
  product change, and it misses route 1, where node 1 is connected but its
  changes are not applied yet.

**Chosen by Claude (2026-12-18 17:04):** A.

**Rejected:** B (wait for caught-up first; weakens the test), C (the
product waits longer; changes #67) and D (wait for a peer that is briefly
down; a product change that misses route 1).

## 2026-12-18 15:08: Record whether a create's path was taken, so recovery undoes a create that failed with EEXIST (#77)

**Issue:** [#77](https://github.com/oliverclaude/syncfs/issues/77). Status: decided, not yet merged.

**Problem.** A local create is journaled, and its new FileId indexed at the
path, before its syscall. If another file is at the path on disk, the
exclusive create fails with EEXIST, and the live path undoes the create. If
the node crashes before that undo, recovery decided from
`backing_matches`, which for a create only checked that something is at the
path. It took the failed create as done: the path kept the failed create's
FileId, with the other file's bytes, and the other file's own FileId, if it
had one, was not restored.

**Options considered:**

- **A:** just before the create syscall, record in the inflight marker
  whether the path was already taken. On recovery, if it was, the exclusive
  create cannot have succeeded, so undo the create and leave the existing
  file and its FileId intact. If the path was free and a file is there now,
  confirm the create as before. Markers from older versions lack the field
  and decode as not taken.
- **B:** on recovery, undo the create when the marker holds a displaced
  snapshot. This misses a file at the path that is not indexed.
- **C:** after a successful syscall, record the created file's inode and
  device in the marker, and trust the create on recovery only if they
  match. This adds a write per create, and a crash between the syscall and
  that record needs a fallback.

**Chosen by Claude (2026-12-18 15:08):** A.

**Rejected:** B (undo when the marker holds a displaced snapshot; misses
unindexed files) and C (record the created inode and device; an extra write
per create and needs a fallback).

## 2026-12-18: Register the lock and replication handlers before the node accepts connections (#72)

**Issue:** [#72](https://github.com/oliverclaude/syncfs/issues/72). Status: decided, not yet merged.

**Problem.** A node started listening and connecting to its peers before its
lock and replication handlers were registered. A peer message that arrived in
that window was dropped. When the dropped message was a peer's `Positions`,
the restarted node had not heard that peer, and the start gate (#67) treats an
unheard data peer as ahead, so the node's first change failed with EBUSY until
the peer resent its positions (up to 5 s). This was the intermittent EBUSY in
`crash_window_namespace_changes_are_reconciled`.

**Options considered:**

- **A:** register the lock and replication handlers before the node accepts
  connections, so no message can arrive before its handler exists.
- **B:** queue messages that arrive before their handler exists, and deliver
  them once it is registered.
- **C:** resend `Positions` sooner, which only narrows the window.
- **D:** change only the test, so it waits for catch-up or retries on EBUSY.

**Chosen by Claude (2026-12-18):** A.

**Rejected:** B (queue early messages), C (resend sooner), and D (test-only).

## 2026-12-18 05:56: Answer "not there yet" for a new FileId while its create is in flight (#75)

**Issue:** [#75](https://github.com/oliverclaude/syncfs/issues/75). Status: decided, not yet merged.

**Problem.** A create is journaled, and the new FileId indexed at the path,
before its syscall. If another file is still at the path on disk (the create
then fails with EEXIST), a peer that pulled or asked for the hashes of the new
FileId in that window could be served the other file's bytes. The window was
found by reading the code and shown with a unit test; it was not reproduced
through FUSE.

**Options considered:**

- **A:** while a create is in flight, `serve_pull` and `serve_hashes`
  answer for its new FileId as "not there yet". The pull reply carries
  `gone=false`, so no peer treats the file as deleted.
- **B:** refuse to serve the new FileId only when the path was occupied at
  prepare.
- **C:** hide the new FileId from serving until after the syscall.
- Close #75 without a change.

**Chosen by Claude:** A.

**Rejected:** B, C, and closing #75 without a change.

## 2026-12-17 13:12: Serve a renamed file from its old path while the rename is in flight (#73)

**Issue:** [#73](https://github.com/oliverclaude/syncfs/issues/73). Status: decided, not yet merged.

**Problem.** A rename is journaled, and the index moved to the new names,
before its syscall. A peer that pulled the moved file in that window was
served by the indexed path, which still held the file the rename replaced.
The peer stored those bytes, and the nodes ended with different contents.

**Options considered:**

- **A:** while a rename is in flight (`st.inflight` from/to), `serve_pull`
  and `serve_hashes` read the moved file from its old (`from`) path.
- **B:** one lock covering the rename syscall and the index update.
- **C:** the receiver checks the pulled blocks against hashes and retries.

**Chosen by Claude:** A.

**Rejected:** B (touches locking on the write path and crash-recovery
ordering), C (extra round trips and retries, and it does not fix the source).

## 2026-12-16 07:36 — Writes after a rejoin wait until caught up (#67, fix 2)

**Issue:** [#67](https://github.com/oliverclaude/syncfs/issues/67). Status: decided, not yet merged.

**Problem.** After the 2 s rejoin wait (or the startup wait of
`freshness_timeout`), a node took writes even when a connected data node had
changes it had not applied yet. A write to a file that peer had changed made a
conflict copy, and the committed change lost its name.

**Options considered:**

- **A (strict):** refuse writes with EBUSY until caught up, with no limit.
- **B:** refuse writes with EBUSY until caught up, but only up to
  `handoff_gap_timeout`; then take writes with a warning.
- **C:** refuse writes with EBUSY only while a connected data node is ahead of
  this node; with no such node, take writes. No time limit.
- **C with B's timeout backstop.**

Also considered for the scope of the rejoin fix: let causal order pick the
conflict winner, or split the rejoin case into a separate issue.

**Chosen by Claude:** C with B's timeout backstop. After the rejoin wait, writes
get EBUSY only while a connected data node is ahead of this node. When no
connected node can supply missing changes, writes go ahead. Once
`handoff_gap_timeout` (default 30 s) runs out, writes go ahead with a warning,
as before. The startup wait follows the same rule. Reads are not affected.

**Rejected:** A (strict), B alone, C without the timeout. For the rejoin scope:
the causal-order conflict winner, and splitting it into a separate issue.

**Implementation detail.** A connected data node that has not yet sent its
positions on its current connection counts as ahead.

## 2026-12-16 07:19 — Check a create's write lock before journaling it (#67, fix 1)

**Issue:** [#67](https://github.com/oliverclaude/syncfs/issues/67). Status: decided, not yet merged.

**Problem.** A create for writing journaled the new file and only then took the
content lock. When the lock failed (EROFS), the empty file stayed, and it
replicated over a committed file.

**Options considered:** take the write lock and do the checks that can fail
before journaling the create; or journal first and undo the create on failure.

**Chosen by Claude:** take the lock and do the checks first.

**Rejected:** undo on failure.

**Follow-up:** a lease that lapses between the reserved lock and the open can
still leave an empty file
([#69](https://github.com/oliverclaude/syncfs/issues/69)).

## 2026-12-15 — Short fault soak in CI (#14)

**Issue:** [#14](https://github.com/oliverclaude/syncfs/issues/14)

The hold recorded on 2026-11-24 ended once [#2](https://github.com/oliverclaude/syncfs/issues/2),
[#3](https://github.com/oliverclaude/syncfs/issues/3) and [#5](https://github.com/oliverclaude/syncfs/issues/5)
were closed. Later partition,kill failures stayed open as separate issues
(#28, #43, #44 and others).

**Measurement.** 10 runs of `soak_three_mounts` on `main` c76ef44, release,
30 s, all faults, random seeds, one at a time: **2 of 10 passed (20%)**.
7 of 10 failed with `node N did not stop in 30 s` after a SIGTERM stop
([#66](https://github.com/oliverclaude/syncfs/issues/66)). Other failures
were stale reads under lock (#28), no convergence (#43 or #7), an unexpected
conflict copy (#44) and lost committed changes
([#67](https://github.com/oliverclaude/syncfs/issues/67)). Seeds
0x7626abe064df and 0x762e82ff8ffc passed once each. A later check of the
workflow step repeated 0x7626abe064df, and it failed with no convergence,
so a fixed seed is not deterministic.

Choices, chosen by Claude (2026-12-15 20:13 SAST):

- **Gate: measure first.** Measure the pass rate on current `main` (c76ef44) before adding the job.
- **When it runs: pushes to `main` plus nightly.** Not on pull requests yet; move to every pull request once it is reliable.
- **Duration and seeds:** each run is 30 s, with one fixed seed plus one random seed. The seed is always printed. The fixed seed is 0x7626abe064df, which passed in measurement run 4.
- **Faults: all faults,** including disk loss (open bug #7), on `soak_three_mounts`.
- **Runners: amd64 and arm** (`ubuntu-24.04` and `ubuntu-24.04-arm`).
- **Failures:** upload `/tmp/syncfs-soak-*` on failure, and fail the job if FUSE is missing or the soak was skipped. The skip check is a workflow `grep` for `SKIPPED:` and for the soak's seed line, so #64 is not changed.
- **Non-blocking:** `continue-on-error` until it is reliable.
- **#61** is fixed separately and is not touched here.

**Status.** Decided; the workflow `.github/workflows/soak.yml` adds the job as chosen, not yet merged.

## 2026-12-15 — Protocol 7 shapes once protocol 8 changed the wire (#40)

**Issue:** [#40](https://github.com/oliverclaude/syncfs/issues/40), F-F
from #33: how old message shapes are encoded on a connection that runs an
older protocol. Protocol 8 (PR #55, merged) changed only `Entry::Attr`
(a trailing `xattrs`) and `Entry::Xattr` (trailing `version` and
`mode_owner`), and PR #55 already writes them in their protocol 7 shape
on protocol 7 connections.

Choices, chosen by Claude (2026-12-15 09:25 SAST):

- **Encoding: (a).** Keep the trailing-field mechanism built in #54.
  Rejected: (b) mirror types; (c) generalise it into a per-version rule.
- **The `Attr`/`Xattr` protocol 7 encoding: (b).** Fold it into the
  chosen encoding: the per-entry handling becomes the one trailing-field
  rule for protocol 7. In the code the rule is the serde adapter
  `since_8`, marked on each field protocol 8 appended; it was already one
  adapter shared by the three fields, so the fold-in renames and
  redocuments it and changes no behaviour. Rejected: (a) keep the
  special cases and document them.
- **Messages that cannot be expressed in protocol 7: (a).** None exist
  today; decide when protocol 9 needs it. Rejected: (b) record now that
  such a message waits for the switch.
- **Tests: (a).** A raw-peer test with hand-built old-shape `Attr` and
  `Xattr` frames, independent of this build's protocol 7 encoder, plus a
  cluster test that a cluster held at 7 still replicates chmod, rename
  and other changes. Rejected: (b) an old binary in CI; (c) only
  `--max-protocol 7` on the new build.
- **Journal and relay records: (a).** Records are always stored in the
  newest layout, and older layouts are migrated on read. This matches
  the documented rule that an older binary on a store written at a higher
  version is unsupported (#39). Rejected: (b) store records in the
  active target's layout.
- **Closing: (a).** Do the tests, docs and decision records in a PR,
  then close #40.

## 2026-12-12 — Lock handoff: continue after a timeout; late entries become conflict copies (#54)

**Issue:** [#54](https://github.com/oliverclaude/syncfs/issues/54), the
follow-up to #42 / PR #53: EBUSY forever is not acceptable when the
previous holder dies and never comes back. Direction (option 1), chosen
by Claude 2026-12-11 23:08 SAST: after a timeout, creates, links and
renames under a lock taken across a handoff gap go ahead; the missing
holder's late entries become conflict copies, the newer file stays.
Rejected: renames carrying the replaced id (needs protocol 8), and
evicting the dead node.

Choices (12 Dec 05:21 SAST unless noted):

- **Shape of (1): format A, chosen by Claude** (16:16 SAST): `Attr` and
  `Xattr` each get an optional last field, written as a unit (no bytes)
  on protocol 7 connections and read back as `None`, with journal
  records on disk migrated. A directory's `Attr` carries its full set of
  extended attributes (`xattrs`; applying it replaces the directory's
  set); a directory's `Xattr` carries its mode, uid and gid
  (`mode_owner`), **not its times** (the times option, "yes", was
  rejected). Rejected: B (`Xattr` only, one entry per xattr, `Attr`'s
  shape unchanged); C (a new directory snapshot entry type). This
  extends the 14:13 mechanism (the 7 encoding of `Xattr`) to `Attr` by
  Claude's choice; it bears on #40. Protocol 8 was not in `main` yet, so
  no protocol 9 is needed. Not chosen by Claude (mechanics): the
  conflict directory keeps the loser as its entry would: an attribute
  change keeps its attributes and its whole xattr set; an xattr change
  keeps that xattr with the directory's mode and owner (no times). Each
  node keeps its directory's last change kind (`dir_changes`, kept from
  15:45) so the node whose own change lost builds the copy its peers
  build from the entry.
- **Directory entries carry both kinds of change: option (1), chosen by
  Claude** (16:13 SAST), for a late directory attribute change meeting a
  late xattr change to the same directory (either way round): the
  entries carry both, so the directory itself converges on every node.
  Rejected: (2) only the conflict copy agrees; (3) document it as a known
  gap.
- **Late xattr change on a directory: (a), chosen by Claude** (15:45
  SAST): when a late xattr change on a directory loses under W1 (version,
  file id), an empty conflict directory carries the losing xattr, as for
  a late directory attribute change (09:27 (ii)). Rejected: (b) a full
  attribute snapshot on directory xattr changes; (c) leave it as it was
  (applied as before).
  Not chosen by Claude (mechanics): each node keeps, per directory, its
  last attribute or xattr change (store Meta key `dir_changes`), so the
  node whose own change lost knows what the conflict directory carries
  (still needed after 16:16: the peers build the copy from the entry, so
  the loser's node must build the same one).
- **1A, chosen by Claude:** detect late entries with the journal `deps`
  vector plus a per-file stamp (the last entry that changed the file
  here), persisted. No wire change, no protocol bump.
- **2 S1, chosen by Claude:** a create, link or rename that hits a gap
  gets `EBUSY` until the timeout has passed since the gap began, then
  goes ahead; not blocking inside the operation.
- **3B, chosen by Claude** (05:22 SAST): a new setting
  `handoff_gap_timeout`, default 30 s (the same as `freshness_timeout`).
  Rejected: reusing `freshness_timeout`, and `lock_wait`.
- **4 L3, chosen by Claude:** every entry type goes through the generic
  vector-clock check, not only rename-onto.
- **5 W1, chosen by Claude:** the winner is decided by the existing
  (version, file id) rule; the loser goes to the deterministic
  `name.syncfs-conflict-<file id hex>` name.
- **6A, chosen by Claude:** the stamp lives in the index record and is
  flushed with the store.
- **Late directory create vs a file at the path (either way round),
  chosen by Claude** (08:56 SAST): sideline the loser as a conflict copy
  (not refuse and log).
- **Protocol 7 encoding of Xattr: (a), chosen by Claude** (14:13 SAST):
  on connections running protocol 7 an `Xattr` is sent without the
  version (its old shape); on 8 with it. Entries received on 7 get no
  version and are applied as before. This takes #40's mirror-types idea
  for this one entry only; no other #40 work. Rejected: (b) all of #40
  now; (c) strip pre-upgrade Xattr entries in the migration; (d) hold all
  Xattr entries until the cluster is on 8. (16:16: the same mechanism
  now also covers `Attr`, see below.)
- **Refused xattr errno: (a) ENOTSUP, chosen by Claude** (10:10 SAST),
  while the cluster is not on 8. Rejected: (b) EBUSY; (c) EROFS.
- **Xattr entry shape, chosen by Claude** (10:10 SAST): the version goes
  into the existing `Xattr` entry (its last field), with a migration for
  journals on disk (old records read with no version and written again).
  Rejected: a new versioned entry type.
- Not chosen by Claude (mechanics he did not object to): "on 8" means
  this node's saved protocol target is at least 8; the protocol tests'
  fake 8 moved to 9.
- **Xattr changes on a protocol 7 cluster: (c), chosen by Claude**
  (09:46 SAST): refuse xattr changes until the whole cluster is on
  protocol 8; from then on xattr entries carry a version (09:27 b). None
  of #40's protocol 7 encoding work.
- **Directory versions: (b), chosen by Claude** (09:46 SAST): a local
  version bump on each directory attribute change (one above the current
  version, this node, this disk), used only for late detection and W1,
  with no voter changes. Rejected: (a) full lock and voter versions for
  directories.
- **Dir vs file, the losing directory's later entries: (b), chosen by
  Claude** (09:27 SAST): keep W1, and redirect the other node's later
  entries under the losing directory's old path to its conflict name,
  with a new map saved in the store (Meta key `redirects`) that survives
  restarts. Rejected: (a) a directory always wins against a file (departs
  from W1); (c) entries carry their parent's id (a wire change).
- **Xattr version: (b), chosen by Claude** (09:27 SAST): add a version to
  the Xattr entry, a wire change with a protocol bump from 7 to 8 —
  Claude's chosen exception to 1A, for xattrs only. Rejected: (a) an
  extra versioned Attr entry.
- **Directory conflict copy after a late attribute change: (ii), chosen
  by Claude** (09:27 SAST): an empty directory at the conflict name that
  carries the losing attributes. Rejected: (i) the newer attributes win
  with no copy; (iii) copy the whole subtree.
- **Attribute change counts as a write, chosen by Claude** (09:02 SAST):
  a change to mode, owner, times or xattrs of a file or directory gets
  the same late-entry check, W1 winner, conflict-copy handling and
  stamp/version bump as a data write, with no separate attribute path.
  It replaces the 08:56 answer "late xattr change: whole-file conflict
  copy (c)". Implemented for files (data, mode, owner, times, xattrs)
  and for directory mode, owner and times; a late xattr change to a
  directory: see 15:45 (a); a late directory xattr change against a late
  directory attribute change (either way round): see 16:13 (1).

Not chosen by Claude, forced by the code: the index's old-record read
chain gets one more step (`FileRecV1`, the record before the stamp), as
for earlier record changes; records without a stamp count as seen.

Decided, not yet merged.

## 2026-12-11 — Lock handoff: creates and renames during a handoff gap (#42)

**Issue:** [#42](https://github.com/oliverclaude/syncfs/issues/42). The
partition+kill soak (seed 0x3) lost 4 committed changes on every node.
Cause: in a non-transitive partition (link 2-3 cut, both reaching node 1,
which had not caught up yet), nodes 2 and 3 took locks without each
other's journal entries (the documented handoff gap), and a peer's
rename applied later replaced or moved the files made meanwhile, with no
conflict copy.

**#42 option C (EBUSY during a handoff gap), chosen by Claude
2026-12-11** (21:34 SAST): when a lock's handoff went ahead without the
previous holders' entries, a create (file, directory, symlink, special
file), hard link or rename under that lock fails with `EBUSY`. Every
acquisition checks again, so this lasted until the missing entries were
applied here. Writes to existing files, unlinks and rmdirs are unchanged.
Merged in PR #53 (b5f9d94). Amended by #54 (2026-12-12): the `EBUSY` now
ends once `handoff_gap_timeout` has passed since the gap began.

Rejected (with the tradeoffs noted when the options were offered):

- A: Rename entries carry the replaced destination's FileId so the
  receiver keeps a conflict copy: needs a wire format change.
- B: wait for a relay that can still reach the previous holder: only
  makes the gap rarer, a dead holder still loses data.
- D: excuse these losses in the soak checker: the data is really lost.

## 2026-12-11 — Tests: flaky unlink-of-a-replaced-file test (#48)

**Issue:** [#48](https://github.com/oliverclaude/syncfs/issues/48). The
cluster test `locks_unlink_of_a_file_replaced_while_waiting_removes_the_new_file`
failed now and then, and not because of test timing: a debug-log trace
of real failures showed node 1 keeping `f` while node 2 had nothing.
Options recorded: trace it fully and build a deterministic repro first,
then fix; fix it on the unlink side; fix it on the apply side.

**Chosen by Claude** (2026-12-11 18:01 SAST): deterministic repro first,
then fix. The repro is a unit test that applies a Rename of a file this
node never indexed: it failed every time (3 of 3).

The repro showed the cause: the Rename arm moves the file by path but
does not record its FileId when this node has none, so the index does not
follow it to the new path. Fix options recorded: (A) bind the id in the
Rename arm; (B) bind in `local_path` for all arms; (C) make the peer
accept the mismatched Remove; (D) test only.

**Chosen by Claude** (2026-12-11 18:23 SAST): **option A**, bind the id
in the Rename arm. Before the backing rename, if the FileId has no
record and the source path is unindexed and exists, it is bound to that
path, as the Attr and Remove arms bind. Not yet merged (PR for #48).

## 2026-12-11 — Tests: diagnostics for the flaky reconnect wait test (#46)

**Issue:** [#46](https://github.com/oliverclaude/syncfs/issues/46). The
test `reconnect_waits_are_short` failed once in CI with a write over its
500 ms limit; it was not reproduced locally (0 of 350 runs under CPU and
IO load) and the failed log was lost to the rerun. Options recorded: add
diagnostics first; change the rejoin gate so a scheduling stall is not
taken for a pause, or cap its wait; raise the 500 ms bound; leave it and
rerun.

**Chosen by Claude** (2026-12-11 18:01 SAST): add diagnostics first. On
a failure the test prints which check was over its limit, every time
measured and the last 60 lines of each node log. The bounds and the
product are unchanged. Not yet merged (PR for #46); what to do about the
wait itself is decided after the next failure shows the cause.

## 2026-12-11 — Tests: flaky sideline-rename test (#45)

**Issue:** [#45](https://github.com/oliverclaude/syncfs/issues/45). The
test `apply_of_a_sideline_rename_moves_the_loser_to_the_fileid_name` failed
now and then because the apply wakes the placement loop, which moves the
loser back to the live path `f` when `f` is free (by design). Options
recorded: put a newer winner at `f` in the test setup; a `cfg(test)`
switch that pauses the placement loop; loosen the assertions.

**Chosen by Claude** (2026-12-11 18:01 SAST): put a newer winner at `f`
in the test setup. Test only; no change to product behaviour. Not yet
merged (PR for #45).

## 2026-12-11 — Network: offline protocol downgrade with a pin (#39)

**Issue:** [#39](https://github.com/oliverclaude/syncfs/issues/39), the
downgrade follow-up of #33 (decision 7). Options came from the read-only
survey of 2026-12-11: trigger (D1) by a CLI tool on a stopped node, a
config setting read at start, or a live control channel; range (D2) only
back to the baseline 7 or to any lower version every node supports; how
the automatic upgrade is held afterwards (D5) by a persisted pin, by
lowering `max_protocol` on every node, or both.

**Chosen by Claude** (2026-12-11 10:59 SAST):

- **D1 (b):** offline, through a new config setting read at start before
  networking (for example `protocol_downgrade_to`); nodes are restarted.
- **D2 (b):** down to any lower version that every configured node,
  voters included, supports, judged from the stored heard ranges
  (`protocol.heard.<id>`) and this node's own range. Refused if any
  member has not advertised or does not support it.
- **D5 (a):** a persisted pin, Meta key `protocol.pin`, cleared only by
  the operator. The automatic upgrade does not raise past it, a higher
  announced target is not adopted while pinned, and the pin is checked at
  start (F-E).
- **F-F:** wait for a real protocol 8; build nothing now (#40).

**Consequences of those choices** (not separate choices): each node is
downgraded on its own, offline, with nothing spread over the wire (D3);
no live session switches down, since nodes restart (D4); every configured
node must be downgraded (D6); there is no drain check, and running an
older binary on a store written at the higher version stays unsupported
and documented (D7).

**Implementation calls** (not design choices): a pinned node advertises
`max` lowered to the pin, the same way `max_protocol` lowers it. Without
that, a node that was not downgraded would still start new connections
at its higher target (a connection starts at the newer of the two
targets); with it, such a node is turned away with `ProtocolBelowTarget`.
Claude confirmed this call at 11:31 SAST on 2026-12-11.

**Forks on the settings, chosen by Claude** (2026-12-11 11:31 SAST):

- **Clearing the pin.** Options: a separate start setting
  `protocol_unpin`; removing `protocol_downgrade_to` clears it; an
  offline CLI tool. **Chosen: the separate start setting
  `protocol_unpin`.**
- **A restart while `protocol_downgrade_to` is still set.** Options: do
  nothing if already at that version and pinned; apply it again at every
  start; refuse to start until it is removed. **Chosen: applied again at
  every start.** So an unpin followed by a restart with the downgrade
  setting still present pins the node again; the README says so.

**Further implementation calls** (not design choices): if
`protocol_downgrade_to` and `protocol_unpin` are set together, the
configuration is refused with an error naming both settings.
Re-applying uses the checks of the downgrade rule, and a failure refuses
the start with the reason. Both settings are fixed for the life of the
process, like `max_protocol`. A `protocol_downgrade_to` below the oldest
version this build speaks is a configuration error, as for
`max_protocol`; one above `max_protocol` is refused by the downgrade
rule. The settings are available in YAML and as `-o` options, without
CLI flags. `protocol_unpin` clears the pin on every start while it is
set, and deletes the `protocol.pin` key.

**Unpin before the start-up check, chosen by Claude** (2026-12-11 12:57
SAST): `protocol_unpin` clears the pin before the start-up check runs, so
an inconsistent store (a pin its build cannot speak, or a target past its
pin) starts normally when unpinned instead of being refused. Option not
taken: run the pin check before unpinning. The downgrade never produces
such a store on its own.

**Status:** decided, implemented on branch `bug/grokbot/#39` (not yet
merged).

## 2026-12-07 — Network: protocol upgrade details (#33)

**Issue:** [#33](https://github.com/oliverclaude/syncfs/issues/33).
Follows the entry below. Forks raised while building it, answered by
Claude at 13:03 (F-A to F-G), 13:59 (F-C shape, F-D2, heartbeat
message) and 15:05 (the F-D2 edge case).

**Options and choices** (all chosen by Claude on 2026-12-07):

- **F-A, nodes already on plain protocol 7 and the handshake shape.**
  Options: (1) a separate handshake generation in the preamble, with
  extended `Hello`/`Welcome` carrying min/max/active, and a fallback to
  the plain-7 handshake for plain-7 peers; (2) keep preamble 7 and append
  the range to `Hello`/`Welcome` (one-time flag-day, decode errors on
  plain-7 nodes); (3) preamble 8 for the extended handshake (flag-day,
  and 8 would not be the first gated bump). **Chosen: (1)**, no flag-day;
  plain-7 peers are treated as speaking 7 only and simply hold the
  upgrade.
- **F-B, how the target is announced.** Options: (1) a new message type
  plus the target in `Hello`/`Welcome`; (2) only in `Hello`/`Welcome`;
  (3) a field on the heartbeat. **Chosen: (3)** (the recommendation was
  1): the target is announced as a heartbeat field, sent only on
  extended-handshake connections (plain-7 peers cannot decode it).
  Rebuilt nodes that lost their `Meta` keys adopt the target from peers'
  heartbeats. As built, the target travels in a separate appended
  `HeartbeatExt {seq, up, target}` message rather than a field on the
  plain `Heartbeat` (so plain encodings stay unchanged and F-F is not
  needed for it); Claude explicitly confirmed this at 13:59 after being
  told it differs from "a field on the heartbeat": keep `HeartbeatExt`.
- **F-C, how connections switch, bulk lane included.** Options: (1) drop
  the main connection and its bulk lane and redial at the new version;
  (2) switch in-band after both lanes acknowledge. **Chosen: (2)** (the
  recommendation was 1). Shape choices inside the in-band switch go back
  to Claude before they are built.
- **F-C shape, the in-band switch protocol** (13:59). Options: (1) a
  one-way `Switch {v}` marker per lane per direction, no tie-break;
  (2) prepare/ready/commit led by the dialer; (3) acknowledge on both
  lanes, then close and redial at the target. **Chosen: (1)**, the
  recommendation: each side sends `Switch {v}` on each lane as its last
  frame at the old version and writes at `v` after it; readers change
  decoding on reading it; the session counts as switched once all four
  markers (two lanes, both directions) are sent and received;
  messages that exist only at the new version wait until then; both
  sides starting at once needs no tie-break; a lane dropping mid-switch
  drops the session, which reconnects at the target.
- **F-D2, an extended-handshake peer whose max is below the target**
  (its range is only known from `HelloExt`, so it cannot be turned away
  at the preamble). Options: (1) `Reject` after `HelloExt` with a new
  appended reason `ProtocolBelowTarget {target}`; (2) close without a
  reason; (3) accept it at its version. **Chosen: (1)**, the
  recommendation; the peer shows `rejected` with that reason.
- **F-D2 edge case, a dialled node that cannot speak the dialler's
  target** (15:05). As built first, it answered `WelcomeExt` and then
  dropped the connection, so only it logged a reason and the dialler saw
  a closed connection. **Chosen by Claude:** it answers
  `Reject {ProtocolBelowTarget {target}}` (the dialler's target) instead
  of `WelcomeExt`, so both sides see the reason.
- **F-D, a node that cannot speak the target.** Options: (1) turn it
  away at the preamble with today's version mismatch and a clear log;
  (2) a new reject reason; (3) accept it at its version. **Chosen: (1)**,
  with a clear log naming the node and the target.
- **F-E, a `max_protocol` cap below an already-persisted target at
  start.** Options: (1) refuse to start with a clear error; (2) warn and
  ignore the cap; (3) start but stay isolated. **Chosen: (1).**
- **F-G, voters.** Options: (1) full participants (advertise, and may be
  the first to persist and announce the target); (2) advertise only.
  **Chosen: (1).**
- **F-F, how old message shapes are encoded** (mirror types or the
  trailing-byte trick). **Deferred** to the protocol 8 change, leaning
  mirror types.

**Status:** in `main` (PR #38, merge a4d2930, 2026-12-11): F-A, F-B
(`HeartbeatExt`), F-C with the marker shape, F-D, F-D2, F-E, F-G. F-F
waits for protocol 8 (tracked in #40).

## 2026-12-07 — Network: automatic protocol upgrade once every node supports it (#33)

**Issue:** [#33](https://github.com/oliverclaude/syncfs/issues/33). Today
the preamble carries one protocol number and both sides must match it
exactly; a mismatch closes the connection. The issue asks that new code
can keep speaking the older protocol until the cluster moves on, so that
binaries can be rolled out first.

**Options recorded** (investigation of 2026-12-07, `/workspace/issue33`):
baseline 6 (gate the three #2 shapes), baseline 7 (build the mechanism,
gate the next bump), or a hybrid; advertisement by preamble only, by a
min/max(/active) range in an extended handshake, by a list, by a
capability bitset, or in the `software` string; per-node switch with a
per-connection minimum, a cluster-wide target requested on one node, the
operator switching every node, or agreement through the lock quorum;
rollback one-way, a downgrade command with a drain check, or automatic
fallback; persistence in a `Meta` key, a file in `state_dir`, or a
config option; trigger by a CLI subcommand to the daemon, a `.syncfs`
control file, a config option with reload, or a signal.

**Choice.** All chosen by Claude on 2026-12-07:

1. The upgrade happens automatically once all nodes support a newer
   version. There is no manual trigger command (no CLI subcommand, no
   control channel).
2. Baseline 7: build the mechanism now; protocol 8 will be the first
   gated bump. The #2 shapes (`BlockDone.gone`, `Remove.last_link`,
   `Entry::Sideline`) are not gated.
3. Nodes advertise a min/max/active version range in an extended
   handshake (follows from the automatic upgrade).
4. "All nodes" is every node in the configured cluster, voters included,
   even ones that are down: each must have advertised support before the
   switch.
5. Agreement: the first node to see full support persists the new target
   and announces it to its peers.
6. A config setting caps the version, holding the automatic upgrade so a
   rollout can be tested and rolled back first.
7. Rollback: one-way after the switch for now. A binary downgrade after
   the switch is unsupported (to be documented). A downgrade command is a
   later follow-up.
8. The active/target version is stored as a `Meta` key in `store.redb`.

**Status:** in `main` (PR #38, merge a4d2930, 2026-12-11). The
downgrade command of point 7 is #39.

## 2026-12-05 — Replication: namespace turn is released on panic between prepare and confirm (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2). Follows
the entry below. On 2026-12-05 Claude chose the one-at-a-time namespace
turn over several inflight markers keyed by journal seq (the inflight
slot holds one change; a second local Create, Rename or Remove waits
instead of compensating a live one). Options 2 (repair guard) and 3
(peer apply_rename) were not chosen.

**Choice.** Chosen by Claude (5 Dec): keep that one-at-a-time shape, and
add a panic-safe release guard. `journal_*` returns a `NamespaceTurn`
whose Drop gives the turn back. `WriteHooks::prepare` returns it as an
`OpGuard`; `mutate` holds the guard across the backing syscall and
confirm or abort, so a panic or early return between prepare and
confirm/abort still releases the turn. confirm and abort no longer give
the turn themselves.

**Status:** decided, not yet merged (branch `bug/grokbot/#2`).

## 2026-12-05 — Replication: one local namespace change at a time (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2). In the
12-run soak at dc086b5, 0x4 r1 lost node 3's committed Rename `b/f1` ->
`c/f0`. Node 3's other client thread unlinked `f0` at the same moment.
The two changes take different path locks, so both ran. The unlink's
prepare (`finish_leftover_inflight`) ran between the rename's journal
flush and its syscall, took the live inflight marker for a crash leftover
and compensated it: the index went back (the renamed FileId at `b/f1`, the
displaced FileId at `c/f0`), an inverse Rename and an undelete were
journaled, and the syscall still moved the file. Peers applied both.
The live repair then refilled the missing `b/f1`.

**Options recorded.** For the lost rename: (1) fix the index/bytes
mismatch at the root, (2) a repair guard against refilling a path a
committed rename vacated, (3) a change to how peers apply a Rename whose
FileId is already at `to`. For the root cause: serialize local namespace
changes (the inflight marker holds one change), or keep several inflight
markers keyed by journal seq (changes the stored marker and its recovery).

**Choice.** Chosen by Claude (5 Dec): option 1, not 2 or 3. Implemented as
a per-node namespace turn. `prepare` of a Create, Rename or Remove takes
it, and `confirm` or `abort` gives it back (as does `prepare` if it
fails). A change on another path waits instead of compensating a live
one. `finish_leftover_inflight` now only sees a real leftover (a crash,
or a confirm or abort that failed). Local only: no protocol, store-format
or peer change. Different from the unclean-stop compare's "publish reuses
the indexed FileId" (group B (3)), which this does not touch.

**Status:** decided, not yet merged (branch `bug/grokbot/#2`).

## 2026-12-05 — Replication: the live repair also fetches a missing file at the same committed version (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2). In the
12-run soak at 0505f97, 0x2 r3 left node 1 with a record of FileId
`a864fcba…` (seq 8 node 1) at `f2` and no file there, while nodes 2 and 3
had the file at the same version. The repair (see the entry below) only
fetched when the holder's committed version was newer than the local
record's, so it left the record: committed equalled local.

**Choice.** Chosen by Claude (5 Dec): extend the repair so it also
fetches when the committed version equals the local record's version,
provided this node has no bytes for the record (its backing file is
missing at every path) and a connected holder, never this node, has the
bytes. Kept: skips for a file locked here, in a session, being written by
replication, or with a busy path; an older or unknown version is left
alone and logged once; an equal version where this node does have bytes
is left alone, so a same-version copy with different bytes is not
overwritten. The unclean-stop compare is not changed.

No other options were recorded for this change.

Decided, not yet merged.

## 2026-12-04 — Replication: live repair of a stale record only when a holder's committed version is newer (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2), option 3
of the 0x4 r1 gap (see the entry below). A live repair that fetches every
index record with no tombstone whose backing file is missing cannot tell
a stale record from a file deleted here without a record.

**Options** recorded in the 12:49 SAST note:

- A. Repair from a connected VersionInfo holder via `copy_from`; honour
  `remote.removed`. Accepts resurrecting a delete this node made without
  recording it, the same policy as the unclean-stop compare.
- B. More conservative: repair only if an extra signal says the file was
  not deleted here.
- C. Limit the repair to records left stale by a failed copy or a skipped
  Rename here, recording that event in new state.

**Choice.** Repair option B, chosen by Claude (4 Dec, 13:23 SAST): a
bounded live repair loop (condition-variable `wait_timeout`, no busy
rescan) fetches through `copy_from` from a connected holder of the
committed version only when that committed version is newer than the
local record's version (seq, then node, then disk). Equal, older or
unknown versions: leave it and log once. Skip anything locked here, in a
session, or being written by replication; keep the busy-path guards. The
unclean-stop compare is not changed; Claude is still deciding that
separately.

Decided, not yet merged.

## 2026-12-04 — Replication: stale records with a missing file: move the record on a skipped Rename, copy on Data, live repair (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2), the
0x4 r1 group A gap at b80c210. n3 had FileId 61680b0a recorded at the
missing c/f1 (version seq 1 node 3). n2's Rename c/f1 -> f3 (entry 3170)
was skipped with ENOENT, and the following Data (path f3, seq 2-4) was
skipped too, because the record was not "unknown here".

**Options** recorded in the 12:00 SAST trace:

1. `apply_data`: "no base" also covers a record with no tombstone whose
   backing file at `path_of` is missing; bind to the hint if it is free,
   then `copy_whole`, with the same busy-path guard.
2. `apply_rename`: if `backing.rename` fails ENOENT but this FileId is
   indexed (even at a missing path), rebind the index to `to` when `to`
   is free; otherwise keep the current behaviour and log.
3. A bounded live repair loop that finds index records with no tombstone
   whose backing file is missing and fetches them from a VersionInfo
   holder; skip anything locked here or in a session, and log.

**Choice.** Options 2 + 1 + 3, in that order, chosen by Claude (4 Dec,
12:39 SAST). Options 2 and 1 are implemented. Option 3 is stopped on a
design fork: how the repair tells a stale record (fetch it) from a file
deleted here without a record (do not bring it back).

Decided, not yet merged.

## 2026-12-04 — Replication: Data for a FileId unknown here copies the whole file if the path is free (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2), group A
from the 780c782 classic #2 trace (0x5 r3: n1/n2 skipped the winner
23b4e05b at b/f3; 0x6 r1: n3 skipped root f0, fa51ac59). A Data entry for
a FileId this node has no record of, and no tombstone for, went to the
dirty-pull branch, because `same_base` returns true for a missing local
version. The dirty pull failed with ENOENT and the entry was skipped.
Nothing repaired it while the node ran.

**Options** recorded for group A (2026-12-03 23:49 SAST):

1. In `apply_data`, treat "no local record of id and no tombstone" as no
   base: bind and `copy_whole`. Guard: only if the path is free or
   already indexed to this id; otherwise leave it for the compare.
2. Same as 1, but create the copy at the FileId-hex conflict name when
   the live path holds another FileId, so placement can then pick the
   winner.
3. A live "missing FileId" repair in the placement loop, fetching from
   a holder named in VersionInfo.

**Choice.** Group A option 1, chosen by Claude (4 Dec, 00:22 SAST).
Group B (1 + 3) and group C (1) are left for later.

In `apply_data`, a FileId with no record and no tombstone, whose file
is missing, is bound and copied whole if its path is free or already
maps to this FileId. The same applies to a record without a version
whose file is missing (a copy that failed after binding), so a retry
copies too instead of falling back to the dirty pull. If another file
is at the path (indexed to another FileId, or an unindexed file on
disk), the current behaviour is kept and the case is logged.

Decided, not yet merged.

## 2026-12-03 — Replication: last-link Remove follows the FileId; a node without a record stops being a holder (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2), RC1
option 4, for 0x5 r3 in the 0f40c74 official soak. One node had the
FileId only in its FileId conflict copy. A path-only unversioned
`Remove` of the live path did not reach that copy. The other nodes had
no record of the file but stayed listed as holders and committed
holders of its version.

**Options** recorded for option 4 (2026-12-03, after option 3 was
implemented):

- Following the FileId vs hard links: an unversioned `Remove` is also
  sent when one of several hard links is unlinked, and a peer cannot
  tell that from a last-link drop. (a) Follow to every path anyway
  (breaks hard links); (b) follow only to conflict-copy paths of the
  FileId; (c) follow only when the live path no longer names the FileId
  here; (d) add a last-link flag to `Remove` (protocol change).
- Dropping a holder: `VersionHolders` receivers only added holders, so a
  smaller set never removed one. (a) A sender missing from the set it
  sent is dropping its own holding (same message, new meaning);
  (b) receivers replace their set with the sent one; (c) a new message
  (protocol change); (d) clear this node's own table only, without a
  broadcast.

**Choice.** 1(d) and 2(a), chosen by Claude.

1. `Entry::Remove` gains `last_link` (an appended field inside the
   unreleased protocol 7; the exact-version handshake is unchanged).
   Origins set it when the remove left the file without a link:
   tombstone Removes, an unversioned Remove that dropped the record,
   the last-link drop in `displace_last_link`, and the compensation of
   a file Create. Unlinking one of several hard links, and directory
   removes, leave it false. A peer applying an unversioned Remove with
   the flag removes every indexed path of the FileId, conflict copies
   included, and drops the record. The Remove's path goes too only if it
   names that FileId or nothing: a file of another FileId there stays.
   Without the flag only the path goes.
2. A node clears itself from the holders and committed holders of files
   it has no record of (not even a tombstone) by broadcasting the
   existing `VersionHolders` for each listed version without itself,
   unless nobody would be left. Receivers, this node included, treat
   "sender missing from the set it sent" as the sender dropping its own
   holding and remove only the sender, never the last holder. A sender
   in its set still adds holders. The check runs in the placement loop
   (at the start, and after records were dropped).

How it is implemented (not further choices of options):
- `Entry` is the last field of the stored journal and relay records,
  and the flag is the last field of `Remove`, so a `Remove` stored before
  the flag existed lacks one trailing byte. `Record::decode` loads it as
  `last_link: false`, which keeps the old path-only behaviour.
- `holders` (the acknowledgement bookkeeping) is not kept over a
  restart, so an acknowledgement could announce a set without the
  origin, which receivers would now read as a drop. `on_ack` therefore
  includes this node while it has a record of the file and leaves it
  out when it has none.

**Status.** Decided, not yet merged. Implemented on `bug/grokbot/#2`.

## 2026-12-03 — Replication: newest version takes the live path from its FileId conflict copy (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2), RC1 in
the 0f40c74 official soak (classic #2 runs 0x2 r2, 0x5 r1, 0x5 r3). Two
FileIds that met at one path left the loser at
`path.syncfs-conflict-<fileid-hex>`, but nodes disagreed. 0x2 r2: the
same FileId held the live path on one node and sat only in its conflict
copy (live path free) on the others. 0x5 r1: the winner was swapped
across nodes (a Sideline is skipped where the loser still holds the live
path). This entry is RC1 option 3; option 4 (0x5 r3) is not implemented
here.

**Options** recorded for RC1 (from the diagnosis; 1 and 2 were not
chosen): 1. tighten the Sideline guard so `src == from` is skipped only
when the FileId is the version winner; 2. move a FileId conflict copy
back when the live path later becomes free; 3. a live "winner takes the
path" reconcile by Version; 4. for 0x5 r3, an unversioned Remove /
last-link drop follows the FileId, and a node without a FileRec does not
stay a committed holder. Options 3 and 4 were chosen (4 is the entry
above).

For option 3, these forks were recorded and decided:

- When it runs: when `caught_up()` first holds and when apply drains
  peer lag; a live loop like `suspect_loop`; or after every applied
  namespace entry and once after catch-up. **Chosen:** a live background
  loop, bounded `wait_timeout`, that runs while caught up and wakes
  whenever a peer's namespace entry was applied.
- What is recorded: a local-only deterministic rearrange; journal the
  existing `Rename`; or a new journal entry (protocol change).
  **Chosen:** local only, no journal, no protocol change.
- Locks and sessions: skip and log; rearrange anyway; or rekey the lock
  or session. **Chosen:** skip and log if `locked_here` or a session
  exists for either file; retry on the next pass.
- Ties: treat equal Versions like unknown; or break ties by FileId.
  **Chosen:** equal or unknown version: do nothing and log.

**Choice.** Option 3 with those forks, chosen by Claude. A pass
(`src/repl/place.rs`) compares each FileId conflict copy with its live
path. If the copy's Version is newer (seq, then node, then disk), the
live file moves to its own FileId conflict name and the copy takes the
live path. If the live path is free, the copy moves back. Both moves
use `RENAME_NOREPLACE`. A pair is also left alone if replication is
writing either file, a local namespace change is in flight, or either
file has other links or is not a regular file. Unknown or equal
versions are looked at again on the next namespace entry, or after 10 s,
because a Data entry can make a version known without waking the loop.

**Status.** Decided, not yet merged. Implemented on `bug/grokbot/#2`.

## 2026-12-03 — Locks: always clear locked_here on lease lapse (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2), journal
lag after the 875105f official soak (0x2 r1 and the hundreds-unacked
shape): a lease lapsed while `acquire_content` / `ensure_fresh` was
still running, so there was no matching write session.
`on_lease_lapsed` returned early, `drop_held` had already removed the
hold, and the later FUSE `release_ref` found the key not held and
skipped `session_closed`. `locked_here` stayed set, `open_sessions`
was 0, and a peer Data retried on "the file is locked here" until
healing timed out.

**Options** (from the diagnosis; 2–4 were not chosen and are not
implemented here):

1. Always clear `locked_here` on lapse, even when there is no matching
   write session (and pass a FileId to the callback when version is
   missing). Keep the existing no-journal + suspect path when a write
   session does match. Tradeoff: a local op still in `ensure_fresh`
   can race with peer apply after the exclusive lease is already gone
   (arguably correct). Must not underflow a live refcount if another
   reference still holds a real lock.
2. Do not `drop_held` until the last FUSE release, but still close a
   matching write session on lapse (partial revert of `drop_held`).
   Tradeoff: apply stays blocked until FUSE actually releases; a stuck
   fd never clears `locked_here`. Risk of reawakening "renewals kept
   alive" if lapsed holds remain in the table and get renewed.
3. If `release_ref` finds the key is not held (post-`drop_held`), still
   `session_closed` for that path's FileId when `locked_here` is set.
   Tradeoff: needs a reliable FileId after the hold is gone; easy to
   double-close if lapse already decremented a write session, or to
   close the wrong id if the path was rebound.
4. Teach `apply` not to wait on `locked_here` unless the lock manager
   still holds the file (treat a lapsed/missing hold as stale).
   Tradeoff: does not fix the leaked counter; a wrong "is it held?"
   check would apply under a live local session. `in_sync` would still
   ignore the leak unless that is also changed.

**Choice.** Option 1, chosen by Claude. Lapse decrements `locked_here`
once for the FileId (saturating; a second close after `drop_held` or
settle is a no-op). A live holder's remaining count is left in place.
The callback receives the FileId even when the hold has no version
yet. Write-session lapse is unchanged (no journal, suspect, keep the
un-journaled `begin_change` version).

**Status.** Decided, not yet merged. Implemented on `bug/grokbot/#2`.

## 2026-12-03 — Locks: close a leftover write session when the lock goes away (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2), leftover
sessions after the f0f167c official soak (0x2 r2, 0x5 r2): a lease lapse
during a partition Stall or Cut left `st.sessions` and `locked_here`
set, so `in_sync` stayed false and a peer Data waited on the local lock.
A related unbind path (`unbind_if_removed`) already cleared `locked_here`
but did not end the session unless a later `settle_dropped` flush ran.

Claude first chose leftover-session fix option 1 (end the write session
whenever the lock goes away: unbound, dropped, or the lease expires or
is lost; clear `locked_here` consistently). Options 2–4 of that list
were not chosen and are not implemented here.

**Options** for a lease lapse while the file still exists (what to
journal, and how that orders against a waiting apply):

1. Call the existing `end_session` (journal current backing contents as
   Data/Attr if `data`/`meta` and the path still exists), then
   `session_closed`. Tradeoff: a mid-write can go out half-finished; a
   later write on the still-open fd is outside that session.
2. Close the session and clear `locked_here` without journaling
   (abandon uncommitted bytes). Tradeoff: a write that already hit the
   backing may never replicate unless something else resends it.
3. (C) Close without journaling and mark the FileId suspect so a later
   compare/resend publishes the backing after the network heals.
   Tradeoff: recovers content, but is a recovery path, not only
   `end_session`.

A related question: on lapse, also `drop_held` (stop `LockRenew`; the
next write does `ensure` and starts a new session), or leave the
expired hold in `st.held` and keep renewing after the partition heals.

**Options** for the resend version vs a waiting peer Data, once (C) and
`drop_held` were chosen:

1. Keep the un-journaled `begin_change` version in the index. An older
   waiting peer Data is superseded and discarded; the suspect resend
   publishes the current backing at that local version. A newer peer
   version (for example a later Remove) still applies.
2. Roll the index version back to what it was before the lapsed
   session, then let the peer Data apply, then mark suspect. Tradeoff:
   the resend may publish the peer's content (losing un-journaled local
   bytes) unless it is given a new version after apply.
3. Leave the index version, but make `superseded` ignore an
   un-journaled local version so the peer Data can apply. Tradeoff:
   changes `superseded` for every apply, not only lapse; last writer is
   still racy unless apply and resolve are ordered.

**Choice.** C + `drop_held` + version option 1, chosen by Claude. The
unbind half is included: `end_session` + `session_closed` when
`unbind_removed` / `unbind_if_removed` succeeds (nothing is journaled
for a removed file). Suspects reuse `st.suspects` and the durable
Window; `suspect_loop` waits on the condition variable instead of
returning when the set is empty.

**Status.** Decided, not yet merged. Implemented on `bug/grokbot/#2`.

## 2026-12-02 — Replication: move a FileId back to the peer's journaled name after a crash (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2), RC2
(unclean-stop reconcile). Option 3 as first stated ("reconcile by
FileId as well as by path") was not a single approach; the options
below were recorded when that design was stopped.

**Options:**

1. Journal `Rename` from the peer's path to the local path (complete an
   unrecorded local rename). Tradeoff: a lost hard-link name can be
   dropped; if both nodes have unrecorded opposite renames, the first
   to compare wins.
2. Journal `Rename` from the local path to the peer's path (the peer's
   last-journaled name wins; this node moves back). Tradeoff: the
   journal is source of truth, but the crashed node's last unrecorded
   rename is undone.
3. Keep both names and do not invent a FileId: `Link` / `restore` the
   missing name; the current "lost rename leaves both names" policy
   stays. Tradeoff: extra names can accumulate; unrecorded renames are
   not completed.
4. A path only here publishes the FileId already in the index
   (`FileId::random()` only when there is no record); optionally
   journal size-0 `Data`. This is RC2 option 1, needed by the 0x1
   publish-a-new-id trace. Tradeoff: does not move a FileId that lives
   at different paths, and does not force a skipped compare to run.

**Choice.** Option 2, chosen by Claude. Option 4 and a forced compare
were not chosen and are not implemented here.

How it is implemented (not a further choice of options): when the
same-positions compare finds the same FileId at one local path `from`
and one different peer path `to`, and `to` is not occupied here, this
node renames `from` to `to` and journals `Rename`. It does not
publish a new FileId and does not keep both names. Same path with
different FileIds stays under B4. The existing reconcile loop still
compares with the first same-positions peer and then returns; this
change uses that peer's name. Hard links, several names for one
FileId, or a dest occupied locally are left on the existing path-only
path (those rules were not chosen).

**Status.** Decided, not yet merged. Implemented on `bug/grokbot/#2`.

## 2026-11-30 — Replication: journal a Sideline for a losing incoming Create (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2),
classic #2 on the 5187abf official soak (0x1 r1, 0x2 r3, 0x5 r1,
0x5 r2): `apply_create_at_taken_path` placed a *losing incoming*
Create at the FileId-hex conflict name with no journal entry, so
peers where that FileId still occupied the live path never moved it
aside. A local loser was already journaled as `Rename`.

**Options** (recorded when reusing `Rename` for the incoming-loser
move was stopped):

1. Reuse `Rename` and skip the apply when `from` is still occupied.
   Occupancy of `from` cannot tell a local loser that is waiting to be
   moved from a winner that must stay. Would break or weaken
   `apply_of_a_sideline_rename_moves_the_loser_to_the_fileid_name`.
2. Reuse `Rename` and skip when the winner rule says this FileId won
   `from`. `version_for` can be unknown at apply time (the 0x5 r1
   hole), so the same rule would mis-fire.
3. A new journal entry type, `Sideline { id, from, to }`, used only
   for a losing incoming Create's move-aside. Local-loser `Rename`
   stays as it is. Needs a protocol change (a new `Entry` variant).

**Choice.** Option 3, chosen by Claude.

How it is implemented (not a further choice of options): `Sideline`
is appended after `Entry::Data` (postcard discriminant 7) and folded
into the existing unreleased `PROTOCOL_VERSION` 7 bump on
`bug/grokbot/#2` (`main` is still 6; 7 has not been tagged or
released). Peers apply `Sideline` so the FileId ends up at the
conflict name `to`, unless it already occupies the live path `from`
on this node (it won here — leave it). If the FileId is not here
(its `Create` may still be in another origin's journal), or `to` is
taken by a different FileId, apply returns `Ok(false)` (skip, not
`Retry`) so later journal entries are not stalled.

A 5187abf daemon and a post-`Sideline` daemon would both handshake
as protocol 7 and then fail to decode `Entry` if a `Sideline`
appears. Mixed tips of this unreleased branch already require a
rebuild; the version was not bumped to 8.

**Status.** Decided, not yet merged. Implemented on `bug/grokbot/#2`.

## 2026-11-30 — Replication: origin answers gone for a dropped or tombstoned FileId (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2),
surfaced while merging `origin/main` (including #27 leak b) into
`bug/grokbot/#2`.

After journal-first / session-final Data is already durable, leak b
may drop the origin's record of that FileId without a tombstone (for
example the leak-b test, which raw-deletes the backing file and then
creates a new file at the path). A peer applying that Data retried
forever: `no connected node has version …; retrying`.
`later_replace_known` only skips if a later Remove or newer Data for
the same FileId is already in the inbox; a later Create of a new
FileId does not count, and no Remove was journaled because
`snapshot_displaced` requires a backing `stat`. Main does not have
this retry path, so the same test passed there. Durable seqs were not
retracted.

**Options** (recorded when the merge was stopped for a design choice):

1. Tombstone even when the backing dest is already gone, and make the
   skip see it (`displace_last_link` without requiring `stat`;
   optionally treat a later Create as a replace). Uses the existing
   skip path and does not retract a durable seq. Not enough alone if
   the sender waits for an ack of Data before sending the following
   entries, because the skip never sees the later op.
2. Skip Data when no connected node has the version, instead of
   retrying forever (perhaps after `freshness_timeout`). Simple, no
   wire change. Risk: skipping Data that is only temporarily
   unavailable, or hiding real data loss.
3. The origin answers a pull for a dropped or tombstoned FileId (or a
   version that no longer exists anywhere it can be served from) with
   a definitive "gone". The peer skips that Data and continues.
   Clearest protocol; works even if later journal entries are not yet
   in the inbox; no retraction of a durable seq. Needs a
   wire/response change.
4. Retract unflushed Data when leak-b drops the record. Does not fix
   this case: Data is already durable before the displacement.
   Conflicts with "never retract a durable seq" for the usual case.

**Choice.** Option 3, chosen by Claude.

How it is implemented (not a further choice of options): `gone` is
appended on `BlockDone` (protocol 7). Mixed 6/7 clusters already
cannot connect: the handshake requires an exact protocol version
match, and a v6 decoder would reject the trailing byte. An old v6
peer therefore never sees the new field. The serving node sets `gone`
only when it is not rebuilding and has no live index record (dropped,
never known, or only a tombstone), not when a live record's backing
cannot be opened. The applying peer still tries every other connected
data peer first (`data_gone_at_the_origin_is_fetched_from_another_peer`).
It skips only if the journal origin said gone and nobody else has the
bytes. A gone or absent answer from a relay or any other peer is not
enough to skip; `found == false && !gone` stays a retry.

**Status.** Decided, not yet merged. Implemented on `bug/grokbot/#2`:
8081c66 (wire), 2ea843c (origin), f508b47 (peer skip). The leak-b
test `displaced_file_record_leaves_no_unsent_changes` covers the
cluster case;
`pull_is_gone_only_when_the_record_is_absent_or_a_tombstone` covers
origin gone vs transient.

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

## 2026-11-26 — Replication: journal-first Create, Rename and Unlink (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2)

A SIGKILL after a successful `renameat` (or the same window on unlink
and create) and before the journal record left the backing tree changed
and the index and journal stale (soak 0x6 r1). Closing that window by
journaling before the syscall raised three choices.

**Journal rollback.** Options recorded then:

1. Retract only while the entry is not yet durable: `append` in memory,
   syscall, then flush; on syscall failure, drop the last in-memory seq
   and revert the index (`next` goes back). Peers never saw it. Does
   **not** close the 0x6 SIGKILL window (kill after a successful syscall
   and before flush is the same hole).
2. Flush (durable) before the syscall, but do not notify/send until the
   syscall succeeds. On in-process syscall failure, drop the durable
   entry from the store and the in-memory journal, and **do not reuse
   its seq** (`next` stays). On crash between flush and syscall,
   recovery must choose: redo the syscall (journal is truth) or cancel
   the unsent durable entry (backing is truth). That recovery rule is a
   further choice inside this option.
3. Flush as today so the seq is durable, and on syscall failure append
   a compensating journal entry (inverse Rename / undelete / drop the
   Create) and revert the index. Never retract a seq. Peers that already
   applied the first entry apply the compensate. Crash between durable
   append and syscall still needs a recovery redo (or the compensate is
   written on restart).

**Choice.** 3, chosen by Claude. A not-yet-flushed in-memory entry may still be retracted
if `flush_now` fails before the seq is committed (peers never saw it).

**Unclean start.** After a crash between the durable append and the
syscall, the journal and index already have the Create/Rename/Remove,
backing does not, and a peer may already have applied the durable
entry. Redo and compensate both end with every node agreeing, but they
agree on opposite outcomes. Options recorded then:

1. On unclean start, redo the syscall so backing matches the
   already-durable journal and index. If redo fails (ENOSPC, dest
   taken, `from` gone, …), then write the compensate and revert the
   index, same as an in-process syscall failure. Peers that already
   applied the first entry stay on that state when redo succeeds; they
   only undo if redo cannot complete. User-visible: a published
   operation is completed when possible.
2. On unclean start, always write the compensate and revert the index
   (treat the crash as a failed syscall). Backing is already in the
   pre-op state, so the origin is consistent as soon as the index is
   reverted. Peers that already applied the first entry apply the
   inverse and undo. User-visible: a crash aborts the operation, even
   if a peer already exposed the new tree. One recovery path; no redo
   of a syscall that might now fail for a new reason.
3. Redo if any peer has already acknowledged the durable entry (someone
   applied it; completing it avoids an undo). Compensate if no peer has
   acked it yet (the seq is still not reused; the first entry and the
   compensate are both sent, or both sit durable until sent together).
   Minimises user-visible undos when no one has seen the op, but the
   ack set can be stale across a crash, and a peer may have received
   the entry without acking yet, so this can still undo or still
   complete in the opposite case.

**Choice.** 3, chosen by Claude. If the redo fails, compensate. A crash after a successful
syscall, with the inflight marker still set, is treated as already
done, not compensated. A peer may have received the entry without
acking yet, and the ack set can be stale across a crash, so this can
still undo or still complete in the opposite case (the stale-ack
caveat).

**Create metadata.** `Entry::Create` cannot be filled from a post-syscall
`stat` if the Create is journaled first: birth times do not exist until
the inode is created, and `Mutation::Create` previously carried only
`parent`, `name`, and `kind`. Options recorded then:

1. Extend `Mutation::Create` with the intended metadata already known
   from the FUSE request and the chown policy (mode after umask,
   uid/gid, rdev, symlink target). Journal `Create` with those attrs
   before the syscall. Times are default (zeros, or "now" when a peer
   applies). After the local syscall, do not append a follow-up `Attr`
   just to copy birth times. Peers may have a slightly different
   mtime/atime than the origin.
2. Same pre-syscall `Create` with intended mode, owner, kind, rdev, and
   target, then after the syscall succeeds append an `Attr`/`SetAttr`
   from the real `stat` so peers converge on the origin's times (and
   any unexpected chown result). Every successful create becomes two
   journal entries.
3. Move only Rename and Unlink to journal-first, and keep recording
   Create from `stat` after the syscall (today's shape). Leaves the 0x6
   crash window open for create: a SIGKILL after `mknod`/`chown` and
   before record still yields an unindexed backing file (the same adopt
   hole, for creates). Incomplete against the brief, but splits the
   work if Create metadata should stay post-syscall.

**Choice.** 2, chosen by Claude.

**Status.** Implemented on `bug/grokbot/#2`. Decided, not yet merged.

## 2026-11-26 — Replication: apply Rename after a B4 sideline (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2)

After B4 relocates an incoming `Create` to a FileId conflict path, a
later journaled `Rename` still named the original `from`. Apply looked
up `index.get(from)`, returned `Ok(false)` when another FileId was
there, and `applied` still advanced, so the file stayed at the conflict
name on some nodes only. Following `path_of(id)` for the source is not
enough: moving the file onto a dest that another live FileId holds would
A1-bury that dest, while other nodes had kept it as a B4 conflict copy.
Options recorded then:

1. Rename follows `path_of(id)`; dest still A1-buried. The moved file
   reaches the dest path, but the dest FileId is tombstoned there and
   remains a conflict copy on nodes that sidelined it at `Create` —
   trees still differ.
2. Rename follows `path_of(id)`; if dest is a different live FileId,
   always B4-sideline it (FileId name and a journaled `Rename`) instead
   of burying. Converges the soak case. Changes rename-over: overwritten
   files become conflict copies instead of disappearing.
3. Rename follows `path_of(id)`; B4-sideline dest only when the source
   currently sits at a conflict-copy path (completing a diverted
   `Create`). Normal rename-over still A1-buries.

**Choice.** 3, chosen by Claude.

**Status.** Implemented on `bug/grokbot/#2`. Decided, not yet merged.

## 2026-11-26 — Replication: conflict-copy names when two file ids share a path (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2)

This supersedes the Version-based conflict-copy *name* from the earlier
26 Nov winner-rule entry. The winner rule itself is unchanged: the
greater `Version` still wins the path; an unversioned file loses to
any real `Version`; `FileId` is the last tie-break.

After that entry was implemented, soak runs showed a name split: an
unversioned local file treated as `0-0-0` produced `path.syncfs-conflict-0-0-0`
on one node and `path.syncfs-conflict-<node>-<seq>-<disk>` on a node
that already knew the version. Retrying a file `Create` until a version
was known also deadlocked apply on empty files that never get a
`Data`/`Attr`. Options recorded then:

1. Name B4 conflict copies `path.syncfs-conflict-<fileid-hex>` (the
   FileId is known at `Create`). Stop retrying a file `Create` only
   because its version is unknown.
2. Keep Version-based names, but never emit `0-0-0`, and do not Retry
   forever: Retry only while a `Data`/`Attr` is still ahead in that
   origin's inbox/journal; if no version will appear, use a FileId-based
   suffix; rename an existing `…-0-0-0` copy once a real version is
   recorded.
3. Journal the B4 sideline as a `Rename` (or `Create`) so peers apply
   the same name and the copy replicates, combined with 1 or 2.

A related hole in the same runs: directory `Create` `AlreadyExists` had
been changed to Retry and stalled later journal entries.

**Choice.** 1 plus 3, and Skip for directories, chosen by Claude. The name uses the full
16-byte lowercase FileId hex. A local loser is journaled as a `Rename`
to that path. Directory `Create` `AlreadyExists` is Skip again, as
before the two-FileId change, so `applied` advances.

**Upgrade.** Existing `path.syncfs-conflict-<node>-<seq>-<disk>` and
`path.syncfs-conflict-0-0-0` names are not rewritten. After upgrade,
new clashes use the FileId name, so a cluster may briefly have both
shapes until the old files are removed.

**Status.** Implemented on `bug/grokbot/#2`. Decided, not yet merged.

## 2026-11-26 — Replication: winner rule when two file ids share a path (#2)

**Issue:** [#2](https://github.com/oliverclaude/syncfs/issues/2)

The 26 Nov choices for the remaining #2 fixes had left the winner
rule open. Options recorded when implementing the two-FileId case:

1. The greater `Version` wins the path (`Version` order: sequence,
   then node, then disk). The loser is kept as a conflict copy that
   is a normal replicating file and reaches every node.
2. The greater `FileId` wins.
3. The lower creator node id wins, with `FileId` as the last tie-break.

**Choice.** 1, chosen by Claude. An existing rule (`diverged` / incoming-wins for the
same FileId) does not apply to two different FileIds. The chosen
order is the one `Version` already uses elsewhere. A missing version
loses to any real version; `FileId` breaks a remaining tie.

**Status of the 26 Nov #2 choices.** Stalls (apply-side `Remove` when a
peer's Create or Rename drops a last link), same version with different
bytes (verify the whole file on the session-final `Data` entry), and
this winner rule are implemented on `bug/grokbot/#2`. Decided, not
yet merged.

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

**Status.** Held at the time. #2, #3 and #5 were all closed later (#2 on
2026-12-06). See the 2026-12-15 entry "Short fault soak in CI (#14)".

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
