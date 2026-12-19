# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **`--compressed-data` / `[global] compressed_data = true`: every data-carrying
  `btrfs send` runs with `--compressed-data` (send stream v2), so extents
  compressed on the filesystem cross the wire as stored.** Off by default,
  boolean-only; covers `run`, `transfer`, `restore` (including `--volume`),
  `verify --level full` and `snapper backup`/`restore` on every target type;
  the modern flag precedes the subcommand, legacy mode takes it after the
  paths. Stream v2 needs btrfs-progs 6.0+ on the sender and on every receiver
  and Linux 6.0+ on the sender; each side is checked before anything is sent,
  over ssh where it is remote, and one that cannot do it is named with its
  version; `doctor` asks the same of this host and every ssh:// target
  (`stream_v2_support`). A receiver on a kernel older than 6.0 is warned, once,
  that it will decompress the data; `btrfs receive` is unchanged. Raw streams
  written with this option contain v2 and need btrfs-progs 6.0+ to restore.
  There is no fallback to an uncompressed stream. Global only and independent
  of a target's `compress`, which it often makes unnecessary; `estimate` and
  non-`full` `verify` use `--no-data` and do not get the flag, and estimates
  and progress count the uncompressed data.

## [0.10.1] - 2026-11-11

A follow-up to 0.10.0 about what a run says and what a lock does under
contention. A snapper volume's run summary and completion notification
counted the wrong things; an optional target that was away failed a snapper
run, and failed a native run whose other targets were all optional too; the
lock a run takes on its target could, in two separate ways, end a round of
contention with no holder at all; and a pin on a snapshot could be refused on
a loaded machine. Nothing here changes what is backed up or what is kept.
There are no configuration keys added or removed, and no change to the lock
store's on-disk shape: a 0.10.1 client and a 0.10.0 client can contend for
one lock, and the heartbeat file every lock already carried now also says
who owns the directory.

Changes an upgrade can notice:

- **A snapper target that was already up to date counts as a completed
  transfer**, as a native one always has, so a run whose only snapper volume
  had one up-to-date target and one failed target is reported "partial"
  rather than "failure".
- **A volume whose every target is optional and away succeeds** and says
  "No transfers ran: all N target(s) were skipped as optional", and its
  source retention runs. Before, the native path failed such a volume with
  "No destination endpoints could be prepared" and kept every snapshot for
  as long as the drive was away; the snapper path failed it outright.
- **A target's outcome is said in one voice** by `run`, `transfer` and
  `prune`: "is already up to date", "Transferred N snapshot(s) to <target>",
  "aborted after N of M snapshot(s)", with the target named as configured.
  `transfer` says "aborted", with how far it got, where it said "failed".

### Fixed

- **A snapper volume's run summary no longer says "0 snapshot(s)
  transferred" under a line that says otherwise**, and its completion
  notification no longer counts snapshots as transfers. The snapper path
  added the snapshot count to the target count and never filled the snapshot
  count, since snapper support arrived in 0.8.2 and the summary switched to
  that counter in 0.9.7. It now scores a target as the native path does.
  (#149)
- **An optional snapper target that is away no longer fails the run.** The
  snapper path met a drive that was not connected or a host that did not
  answer inside the transfer, where every exception was a failure, so a
  monthly drive marked optional made a red run on every timer firing while it
  was away. The snapper loop now prepares a target apart from transferring to
  it, as the native path does, and skips an optional one that cannot be
  prepared with a warning. A transfer that fails after preparation is a
  failure on both paths, whatever the target was declared. (#151, #152)
- **A native volume whose every target is optional and away no longer
  fails, and prunes its source.** The check after the destination loop,
  written for targets whose preparation failed, took "nothing prepared" for
  a failure when every target had been skipped as optional, returned exit 1
  with no error recorded, and returned before retention. It now tells the two
  apart. (#153)
- **Breaking a dead lock has one breaker.** A break removes the record that
  identifies the dead instance and then its heartbeat; a contender listing in
  between found a directory holding only a heartbeat, aged it by the
  heartbeat's old mtime and broke the same dead lock a second time. Two
  breakers meant two `rmdir`s, and the second could remove a claimant's
  fresh, still-empty directory, so a round of twelve contenders could end
  with one holder and a second contender told "File exists ... not another
  process holding it", or with no holder at all. A directory holding only a
  heartbeat is now aged by the directory's mtime, which the removal that made
  it has just refreshed. Two failures in 178 traced runs before; none in 600
  on each of three Pythons after. (#158)
- **Who owns a lock directory is decided by the exclusive create of its
  heartbeat, not by `mkdir`'s exit status.** The uutils coreutils `mkdir`,
  Ubuntu's default from 25.10 and the one on GitHub's Ubuntu runners, exits 0
  when its own call has failed with "File exists" but a directory stands at
  the path by then; GNU `mkdir` exits 1. Two contenders racing for the path a
  break had just freed were both told they made it, both wrote a record, both
  counted two, both withdrew, and the round had no holder, in one CI job in
  five. The record count is what kept it from being two holders, and it
  stays. A claimant now creates the heartbeat first, under the `set -C` the
  lock script already runs with, an exclusive create done by the shell itself
  that succeeds for exactly one claimant per directory; the one refused writes
  nothing, removes nothing and is BUSY. A claimant that still finds another
  record withdraws, taking its heartbeat with its record, and tries once more.
  A target whose shell has that `mkdir` could before refuse one of two
  contending runs for no reason; the next run took the lock, and no backup was
  at risk. Found by tracing every contender's shell on the runners; the bare
  `mkdir(2)` race never misfired there in 1.2 million rounds, the same race
  through the exec'd binary misfired in more than half of 5,000. Reported
  upstream as uutils/coreutils#16344. (#158)
- **A shared pin's acquire retries the release race for ten seconds rather
  than twenty attempts.** A contender descheduled for tens of milliseconds on
  a loaded two-CPU machine lost the race as many times in a row as the machine
  was slow, reached the count, and refused a restore or a transfer with "could
  not record a shared lock" on a perfectly writable store. What the bound
  protects against, a store that cannot be written, fails on the first attempt
  and gains nothing from a count; it is now told apart from the race and
  reported at once, so a restore from a read-only mirror learns so in one
  attempt per pin. The back-off between attempts grows to a few tens of
  milliseconds with jitter, and the message says how many attempts were made
  over how long. (#160)

### Changed

- **The CI workflow names the runner's `mkdir`** so the next change of image
  is read in the log rather than inferred from a flaky test.
- **One test planted a symbolic link over a held record in two steps**, an
  unlink and then a symlink, with the holder's heartbeat running every 0.05
  seconds; a beat between the two recreated the record and the test failed
  once in CI. The link is now created under a temporary name and renamed
  onto the record in one step. The behaviour under test is unchanged. (#154)

## [0.10.0] - 2026-10-25

This release is about the destination: what a run may delete there, what it
may publish there, and how it tells its own work from another run's. Each
fix closes a way a backup could be lost while every run involved reported
success: a prune deleting the parent an increment was being received
against; two transfers of one snapshot into one local target, the loser
deleting the winner's copy; a prune deleting a snapper backup republished
into a recycled slot number; two volumes sharing a snapshot prefix and a
destination, one of them never sent; a stale-broken snapper run publishing
over its successor's slot; and a live lock broken because the client's clock
and the target's disagreed. Each was confirmed against the released code
before it was fixed, and each fix is verified by tests that fail when the fix
is removed. There are no configuration keys added or removed.

Changes an upgrade can notice:

- **A config whose volumes share a snapshot prefix and a destination no
  longer loads.** Two distinct volumes with one effective `snapshot_prefix`
  sending to one destination are refused at load, by `run`, `config
  validate`, `doctor` and every other command that reads the file, with a
  message naming the two volumes, the prefix, the destination and the
  remedy. Such a config only ever worked by losing one of the two backups.
  Give each volume its own prefix, or send them to different destinations.
- **A local btrfs target gains a lock directory,
  `<target>/.btrfs-backup-ng.receiving`,** created below the target the
  first time a snapshot is received into it. It holds the receive locks;
  the target's pins stay in its lock file. `ssh://` and raw targets keep
  their receive locks in the lock directory they already have.
- **A raw target refuses to overwrite a stream it cannot show to be this
  source's own.** A stream under the same name sent from another source, or
  one whose record names no source (written before 0.9.10), fails the
  transfer with the reason instead of being replaced. Move or remove the
  older stream, or give the volume a prefix of its own.
- **A snapper receive refuses a slot that was written to recently.** An
  `.snapshots/<n>.incoming` left behind is removed only once it is older
  than the stale threshold (180 seconds); a younger one may be a receive
  still arriving, and the transfer fails rather than removing it. A run
  that is gone leaves it to age, and the next run clears it.
- **`prune` reports "being received by <holder>"** for a snapshot, raw
  stream or snapper slot a transfer is creating at that moment, and keeps
  it. A lock it cannot take fails that deletion rather than guessing,
  unless `--skip-remote-lock` was passed.

### Fixed

- **A prune can no longer delete the parent an increment is being received
  against.** The source pinned the parent so the source could not prune it
  mid-send, but the destination pinned nothing, so a prune of the
  destination, from a second config, another process or another machine,
  could delete its copy while the child's stream was in flight. The
  receive then failed after sending everything, or a raw target committed
  a stream whose recorded parent was gone, an increment nothing can
  restore. The destination's copy of the parent is now pinned for the span
  of the receive, every delete path re-reads the destination's pins at
  delete time, and a raw commit publishes an increment only if its parent
  is still there and still carries the identity the receive began against.
  ([#135](https://github.com/berrym/btrfs-backup-ng/issues/135))

- **Two transfers of one snapshot into one local btrfs destination no
  longer leave it empty.** Both decided, before either receive ran, that
  they were the one creating it; one committed a verified copy and the
  other, failing with "File exists" and believing the copy its own partial,
  deleted it. An `ssh://` destination took a receive lock before that probe;
  a local target took none. Every transport now holds the destination's
  receive lock from before the probe through the commit and the cleanup of
  a failed transfer, and a second transfer is refused before its stream
  starts, as that snapshot's failure rather than the run's.
  ([#136](https://github.com/berrym/btrfs-backup-ng/issues/136))

- **A prune can no longer delete a snapper backup republished into a
  recycled slot number.** `prune` deleted a slot by its number under no
  lock; when snapper recycled a number and a concurrent run republished the
  slot with a new backup, prune deleted the new backup believing it had
  removed the old occupant its plan had chosen. Every deletion, on every
  transport, now takes the artifact's receive lock before touching it, and
  a held lock is a skip, never a race. A snapper plan also records the
  `received_uuid` of the copy each slot held when it was chosen, and the
  delete, under the slot's lock, asks the slot again: one whose occupant
  changed since the plan, or whose identity cannot be read, is kept and the
  reason is logged. A slot number alone never named a backup, because
  snapper reuses numbers. `--skip-remote-lock` also now
  reaches a local btrfs target and a local raw target, where the option was
  read from a key that was never stored.
  ([#137](https://github.com/berrym/btrfs-backup-ng/issues/137))

- **Two volumes sharing a snapshot prefix and a raw destination no longer
  lose one backup silently.** Two volumes configured with one prefix into
  one raw target named their streams alike, in one run in the same second;
  the first volume published, the second volume's planner found the name
  present, called the second volume already backed up and never sent it,
  and both reported success. A second apart, the second volume's increment
  chained onto the first volume's stream by name, a chain nothing can
  restore. The config is now refused at load. Should a collision reach a
  raw target anyway, through two spellings of one remote directory or
  streams written by an earlier version, the raw store now tells streams
  apart by the source that wrote them: a stream from another source is
  neither this snapshot's backup nor a parent for it, so the shadowed
  snapshot is sent, and the commit refuses to overwrite another source's
  stream, failing that transfer loudly.
  ([#138](https://github.com/berrym/btrfs-backup-ng/issues/138))

- **A live lock is no longer broken because the client's clock and the
  target's disagree.** A lock's age was the client's `date` minus the
  record's mtime on the target, so a freshly heartbeated lock on a
  networked filesystem whose server clock ran behind the client's read as
  stale and was broken, on every transport. Staleness is now judged by the
  store's own clock, read from the mtime of a probe file written in the
  store, the same clock that stamps every record; neither `date` nor the
  client's wall clock takes part. A clock that cannot be read keeps every
  lock and pin held.
  ([#142](https://github.com/berrym/btrfs-backup-ng/issues/142))

- **A snapper run whose slot lock was broken while it was stalled no longer
  publishes over, or removes, its successor's slot.** The lock was enforced
  only at the door; every action after it acted on the slot by path. A run
  suspended past the stale threshold was stale-broken by the next run,
  which cleared the first run's in-flight receive as a leftover and received
  into the slot; the first run, waking, removed the second's receive in
  turn, or published it as its own, a read-write subvolume with no
  `received_uuid` that listing cannot see and the next run sent again whole.
  A holder now asks the lock store whether its lease still stands
  immediately before it publishes, before it abandons, and before the ssh
  receive removes the partial a failed receive left; a holder whose lease
  is gone owns nothing in the slot, touches nothing and fails its own
  transfer with the reason. A lease the store cannot confirm is refused the
  same way.
  ([#143](https://github.com/berrym/btrfs-backup-ng/issues/143))

### Changed

- **One receive lock serves every transport.** The lock body is shared;
  each endpoint supplies only the store its locks live in. The transfer
  loop takes it where the transaction is, and a structural test keeps every
  receive funnel classified as locked.

- **The lock store answers whether a holder's lease still stands**, and how
  long ago a path under it was written, by its own clock. Both are reads,
  never elevated.

- **The raw store's by-name lookup is one method**, used by correspondence,
  by the parent an increment needs, by the pre-existence probe and by the
  commit, so the four cannot disagree about what is stored under a name.

- **`prune`'s kept-slot line names the holders of a pin**, since a backup
  can now hold one as well as a restore, and the retention warning for a
  kept raw stream whose parent is missing no longer claims the break was not
  caused by a prune.

## [0.9.20] - 2026-10-22

A follow-up to 0.9.19 fixing a regression in the shared lock store's retry
bound that surfaced on slow package-build machines. There are no configuration
or on-disk format changes, and no change to the lock store's failure policy.

Fixed:

- **A shared snapshot pin no longer fails spuriously under heavy contention on
  a slow machine.** 0.9.19 made a shared acquire retry a lost
  release-vs-acquire race but bounded it at three attempts -- enough on a fast
  host, too few on a slow build VM, where three contenders churning one snapshot
  could lose the race more than three times in a row and abort with "could not
  lock ... refusing to continue" on a perfectly writable store. The bound is
  raised well above what real contention needs, and the acquire now backs off a
  few milliseconds, with jitter, between attempts so starved contenders stop
  losing the race to one another in lockstep. When the retries are genuinely
  exhausted, the message no longer asserts the store is unwritable: on a
  writable store an exhaustion is contention, not a permissions problem.

## [0.9.19] - 2026-10-22

A bugfix release hardening retention and the shared lock store against three
concurrency and accounting defects. Each was found by an adversarial review of
the 0.9.16 release and reproduced before being fixed. There are no configuration
or on-disk format changes, and no change to the lock store's failure policy.

Fixed:

- **A pruned raw stream is no longer counted as both deleted and failed.** When
  a raw stream file was removed but its `.meta` sidecar could not be (an
  immutable or read-only sidecar, say), the delete counted the snapshot as
  deleted and then -- because the sidecar unlink shared the stream unlink's
  error handler -- also as failed, so one stream appeared in both totals and
  the in-process listing kept showing a stream whose file was already gone. The
  sidecar is now removed on its own: the stream file is the backup, so once it
  is gone the snapshot is deleted, and a sidecar that cannot be removed is a
  warning rather than a second verdict.

- **A shared snapshot pin no longer fails spuriously when another holder
  releases at the same instant.** Taking a shared pin -- what a restore or a
  backup holds while it reads or writes a snapshot -- recreates the lock's
  directories and writes a record into them; a release running at the same
  instant could remove those directories between the two steps, and the acquire
  then aborted the operation with "could not lock ... refusing to continue."
  The shared acquire now retries a bounded number of times, recreating the
  directories, exactly as the exclusive acquire already did.

- **A released shared pin can no longer come back from the dead, and a sweep no
  longer removes a record its holder has just refreshed.** Two threads pinning
  one snapshot both started a keep-alive heartbeat and the second orphaned the
  first, which went on rewriting the record after the pin was released. And the
  sweep of long-abandoned holder records removed them by a path from an earlier
  listing without re-checking their age, so a stalled holder whose heartbeat
  landed between the listing and the removal lost a fresh record. The pin
  bookkeeping is now serialized and a duplicate keep-alive is dropped, and the
  sweep re-checks each record's age at the moment it removes it.

## [0.9.18] - 2026-10-22

A bugfix release for a regression introduced in 0.9.17. **Do not use 0.9.17
on a btrfs destination;** 0.9.18 carries both the GHSA-5xvm-66c9-p5ph security
fix and this one.

Fixed:

- **An exclusive lock on a local btrfs destination no longer always reports
  the lock busy.** On a btrfs target on a kernel 6.6 or newer, every exclusive
  lock a local backup takes -- the one that serializes a receive, and the one
  prune takes -- failed with `remote lock ... is busy`, so a receive or a
  prune into a local btrfs location could not run. The cause: a directory
  descriptor on btrfs lists only the entries that existed when it was opened
  until it is rewound, and the lock store listed its own freshly written
  record through such a descriptor and so never saw it. The store now rewinds
  the descriptor before it lists. Shared snapshot pins, which never list a
  directory, were unaffected, and the 0.9.17 `O_NOFOLLOW` protections are
  intact.

## [0.9.17] - 2026-10-22

A security release. The lock store created its directories and wrote its
holder records with shell operations that follow a symbolic link, and read
those records the same way. On a backup location whose lock-store directory
is writable by an account other than the one running the backup, a symlink
planted in it could redirect those writes and reads. Run as root, the common
case for a scheduled backup, this let a less-privileged local account steer a
root write or read. See the security advisory for the full account.

Security:

- **The lock store no longer follows a symbolic link when it creates a
  directory, writes a holder record, or reads one.** On this machine the
  three operations that create under the store run against file descriptors
  opened `O_NOFOLLOW`, so a link at any component fails in the kernel with no
  window between the check and the use. On a remote target, where only POSIX
  shell is available, each component is made with a plain `mkdir` and refused
  where a link stands, records are written under `set -C`, and a record that
  is a link or not a regular file is refused rather than followed or read.

Breaking:

- **A lock-store directory writable by its group or by everyone is now
  refused.** Such a directory is the precondition for the attack above, so a
  backup that would use it stops with an error naming the directory and the
  remedy (`chmod go-w <path>`); pass `--skip-remote-lock` to proceed without
  the pin at your own risk. New lock-store directories are created `0755`
  regardless of the process umask. A store created by an earlier version
  under a permissive umask (notably an interactive session on a distribution
  that sets umask `002`) is mode `0775` and will be refused until its
  permissions are tightened; a store created by a root-run timer or over ssh
  is `0755` and is unaffected.

## [0.9.16] - 2026-10-20

This release closes the lock rework begun in 0.9.15. Five defects in how
pins and locks were taken, kept, released and reported are corrected, the
lock file gains a record of who holds each pin, and `doctor` repairs what
it can prove. It also adds a glossary of the project's words and removes
a size-estimate step that never matched.

Changes an upgrade can observe:

- **A `.btrfs-backup-ng.locks.holders` directory appears beside every lock
  file**, in each snapshot directory and at each local backup location,
  holding one small record per pin with the hostname, pid and heartbeat of
  the holder. The lock file's format is unchanged; older versions read the
  file as before and ignore the directory.
- **`doctor` reports each pin with its holder, and `--fix` repairs real
  things.** The `stale_locks` check keeps its name for `--check` and JSON
  consumers; its findings now carry `pid`, `hostname` and `age`, and a
  finding is fixable only when the fix can be proven: an entry for a
  snapshot that no longer exists, an entry with nothing in it, a restore
  pin or a parent pin whose holder's beat has stopped, a dead record in a
  lock store. A pin whose holder is alive, a pin with no record, and a
  backup's own pin kept for the next run are never touched.
- **`restore --status` shows who holds each pin** and whether they are
  still there, after the pin on the same line.
- **`restore --unlock` keeps the pin of a restore that began after the
  command read the lock state**, under `all` as well, and clears a holder
  record that cannot be parsed under `all` only.
- **On a root-owned destination the lock heartbeat, release and sweep now
  elevate** as the acquire always did, so `sudo -n sh -c` appears in the
  sudo log once per beat while a transfer or restore runs there; before,
  every beat failed silently and the lock went stale after three minutes.
- **A parent pin is released at the start of every sync.** A source that
  kept a snapshot for ever as "held by a retention lock", and sent it again
  in full on every run, stops doing both on the first run.
- **`estimate` no longer runs `btrfs subvolume show`**; the `subvolume_show`
  method name no longer appears in its output.

### Added

- **A glossary of the project's words**, `docs/GLOSSARY.md`: each term with
  its plain meaning, its technical meaning and where it lives in the code,
  the on-disk form of the lock file, the holder record and the directory
  store, the lifecycle of a pin and of a record, and the words the project
  does not use. `tests/test_glossary.py` keeps it true: every code reference
  must import, every excerpt must still be in the file it names, every
  on-disk example must be what the writer produces, and the retired words
  must stay out of the source and the other documentation.

### Fixed

- **The size estimate no longer runs `btrfs subvolume show` for every
  snapshot.** The step looked for an `Exclusive` line that btrfs-progs
  prints as `Usage exclusive`, and only with quotas enabled, so it never
  matched and every estimate fell through to `btrfs filesystem du` after a
  wasted command per snapshot. Had it matched, the exclusive bytes are what
  is unique to the subvolume, not what a full send carries, so the space
  check and the progress bar would have been fed a figure near zero. The
  ladder now starts at `btrfs filesystem du`, whose Total is what a full
  send moves, with `du` as the fallback (#119).
- **`restore --unlock` erased a pin a run took while the command ran, and
  brought back a pin the run had released.** The command read the lock
  state, removed the restore pins from its copy and wrote the copy back
  whole, outside the guard `set_lock` takes: to the lock file of a local
  location, and as a reconcile of every holder record at a location that
  carries the directory store (`ssh://`, `raw://`, `raw+ssh://`, a local
  location over an `ssh://` mirror). The command now releases only the pins
  it read, each from the state at the moment of writing: a lock-file entry
  is changed under the guard through the writer `set_lock` uses, and a
  directory-store pin is dropped by its own holder record. A restore that
  begins after the command has read the state keeps its pin, under
  `--unlock all` as well. The count the command reports is what it
  released, and a write that fails part-way says how many were unlocked
  before it. A holder record the directory store cannot parse is cleared by
  `--unlock all` only; any `--unlock` cleared it before (#125).

- **A pin's heartbeat could not bring back a record removed from under a
  running restore, and lost the pin outright when that restore was the
  only holder.** A shared pin's heartbeat refreshed the holder's file with
  a plain `touch`. When `restore --unlock all` was run while a restore was
  in progress, it removed that live pin's record; the next beat recreated
  the file empty, which the listing reports as `unknown`, so the snapshot
  stayed protected but the session could no longer be named or addressed.
  When the restore was the only holder, the release had removed the
  directories with the record, the `touch` had nowhere to write, and the
  restore ran on with no pin at all: a prune on the target was free to
  delete the snapshot it was reading. The beat now runs the script the
  acquire ran, which creates the directories below the target and writes
  the complete record, so a live pin returns whole. An exclusive lock's
  beat still only touches its own files, so a holder whose lock was broken
  does not write itself into the next holder's lock.
- **Only the acquire of a lock elevated; its heartbeat, its release and
  the sweep ran unprivileged, so on a root-owned destination every pin and
  lock went stale while its holder was at work and stayed behind when the
  holder was done.** The acquire runs unprivileged first and elevates when
  the lock directory cannot be created or written, the case of a root-owned
  mirror received under `ssh_sudo`; the record it writes is then root-owned
  for the whole of its life. Every beat failed without a word, so a shared
  pin stopped protecting a restore after three minutes and an exclusive
  lock could be broken by a second process after the same interval. Every
  release failed the same way, so each pin and lock stayed on the target
  after its holder had finished, the next prune waited out the stale window
  before it could take the target lock, and the sweep could not remove what
  accumulated. A beat or a removal whose verdict says it could not write
  now runs again elevated, with the runner the acquire used; one that could
  write does not elevate. Confirmed on a root-owned target directory on a
  real host before and after (#129).

- **A deleted snapshot's entry could stay in the lock file for ever.**
  `delete_snapshots` reads the lock file again before it deletes, so a
  snapshot it deletes holds no pin at that moment; a pin taken after that
  read and before the deletion, by another target's thread or another
  process, landed in an entry for a snapshot that no longer existed.
  Nothing lists a deleted snapshot again, so nothing released that pin,
  and `restore --status` and `doctor` reported a lock held on a snapshot
  that did not exist until `--unlock` cleared it by hand; an entry with
  nothing in it, as a hand edit can leave, stayed the same way. After a
  successful deletion the entry is now removed through the guarded
  by-change writer, with a warning that names the pin when one was taken
  after the read and quietly when the entry held nothing. The deletion
  stands either way; an entry that cannot be removed is a warning that
  says how to clear it (#127).

- **A parent pin on a snapshot the destination no longer held was never
  released, so every run sent that snapshot again in full.** A transfer
  pins its incremental parent on the source under the destination's id,
  because the destination holds that parent as the base of the `send -p`.
  An interrupted run keeps its pins. When the destination's own prune then
  deleted the parent there, the pin protected nothing, but the reconcile at
  the start of a sync released pins only on snapshots present on the
  destination, and the catch-up selection counted a parent pin as a
  transfer that had not finished. Every run sent the snapshot again in
  full, the destination's prune deleted it again, and the source kept it
  for ever as held by a retention lock. The reconcile now releases this
  destination's parent pin on every snapshot, since a snapshot the
  destination does not hold cannot be the base of an incremental to it, and
  the catch-up selection counts only a snapshot's own pin as pending work.
  A snapshot's own pin on a snapshot the destination lacks is kept as
  before: that transfer has not finished (#126).

- **`doctor` read the wrong lock file for a volume with an absolute
  `snapshot_dir`, could not say who held a pin, and offered a fix that
  could never run.** The lock check looked for the file at the configured
  base, while `run` keeps each volume's snapshots, and the lock file, at
  `<base>/<source name>`, so for every such volume it reported "No locks
  held" where locks were held; it now reads the file where `run` writes
  it, and a base that is not there is reported. It judged a lock stale by
  a process id in the lock id, which no id this project writes carries,
  and offered to remove the stale lock by rewriting the file whole; the
  verdict could never be reached and the fix could never run, and both are
  gone. In their place, every pin taken in a lock file now has a holder
  record beside the file, in `<lock file>.holders`: the record a directory
  store already keeps, with hostname, pid and a heartbeat, written by the
  same machinery. The file's format is unchanged, so every reader of it
  and every older version is unaffected; the record outlives the process
  as the pin does, and its beat stops with the process. `doctor` reports
  each pin with its holder, live or gone, and `restore --status` shows the
  same. `doctor --fix` now repairs what it can prove: an entry for a
  snapshot that no longer exists, an entry with nothing in it, a restore
  pin or a parent pin whose holder's beat has stopped, and a dead record in
  a directory store, local or reached over ssh. It never touches a pin
  whose holder is alive, a pin with no record, or a backup's own pin kept
  for the next run. `restore --unlock` releases the records of the pins it
  removes (#128).

## [0.9.15] - 2026-10-19

This release corrects four defects found after 0.9.14. Pins on the source
could be lost or left behind when several targets sent in parallel, which
was the known issue carried since 0.9.12. A compressed backup to an
`ssh://` target whose remote lacked the decompressor sent the whole
stream before failing. `estimate` exited 0 when it had measured nothing
or found the destination short, and it could not estimate an `ssh://`
source at all.

Changes an upgrade can observe:

- **`estimate` can exit 2 or 3 where it exited 0.** 2 means the estimate
  ran but is not a measurement, 3 that the space check found the
  destination short; 0 now means complete and fitting. A script that
  treated any non-zero status as a failure sees the status the words
  already said.
- **A compressed `ssh://` transfer is refused before it starts when the
  remote has no decompressor**, naming the program and the host, instead
  of failing after the stream has crossed the wire.
- **`estimate ssh://host:/snapshots DEST` works**, measuring the snapshots
  on the remote host; incremental sizes are not estimated for a remote
  source, and the estimate says so.

### Fixed

- **Pins on the source were lost or left behind when several targets sent
  in parallel, or after an interrupted run.** Each target's thread held its
  own copy of a snapshot's pins and wrote that copy to the source's lock
  file whole, so a pin another target had taken was erased and one it had
  released came back; the prune at the end of a run then read the pins
  from a copy taken at some listing rather than from the file. A pin left
  behind kept a snapshot on the source after retention would have deleted
  it; a lost pin let retention delete a snapshot a target still needed as
  an incremental parent, so the next run sent it again in full. The lock
  file now records each change on its own, applied to the entry as the
  file holds it, and a deletion reads the file again before it decides.
  Backups on the targets were never affected (#122).

- **A compressed backup to an `ssh://` target whose remote lacks the
  decompressor sent the whole stream before failing.** The remote ran
  `zstd -dc | btrfs receive` and reported the receive's failure on a
  stream cut short, with the shell's "zstd: command not found" inside the
  error output, after every byte had crossed the wire. The pre-transfer
  check now asks the remote for the configured decompressor as it asks
  for btrfs, and refuses before the transfer starts, naming the program
  and the host; `doctor` already reported it (#120).
- **`estimate` exited 0 when nothing could be measured, and when the space
  check found the destination short.** It returned 1 only when nothing ran;
  once the estimate had run it returned 0 whatever it found, so a script
  could not tell "nothing to transfer" from "nothing could be measured", or
  a destination that fits from one that does not, without parsing the
  output. It now exits 2 when a snapshot that would transfer has no size or
  `--check-space` could not be made, and 3 when the check ran on measured
  sizes and the destination is short; 0 means complete and fitting. The
  JSON output gains `unmeasured_count`, and the text output says when a
  checked total is a partial sum (#123).
- **`estimate` measured an `ssh://` source's snapshots on the local
  machine.** It ran the local size commands on the remote path, so every
  row of an estimate from a remote source read "unknown", where the
  command had not already failed to list the remote directory at all,
  since it never handed the source endpoint the path. The source
  endpoint now receives the snapshot directory and the ssh options, and
  measures its own snapshots, as the engine's space check
  already asked it to, and the remote measurement runs `btrfs filesystem
  du` through `sudo -n` first where the target elevates and then as the
  remote user, as the local one does. Incremental sizes are not estimated
  for a remote source, and the estimate says so once (#124).
## [0.9.14] - 2026-10-18

This release corrects one defect in the 0.9.13 test suite: it did not start
under pytest 7.0 to 8.3, although the project declares pytest 7.0 or newer.
The product is unchanged from 0.9.13.

### Fixed

- **The test suite failed to start with pytest older than 8.4.** The test
  configuration annotated a hook with a name pytest made public in 8.4,
  while the project declares pytest 7.0 or newer, so a package build on
  pytest 7.0 to 8.3 failed before any test ran. The annotation is no
  longer evaluated, and CI now runs the suite on the oldest pytest the
  project allows (#121).

## [0.9.13] - 2026-10-18

This release corrects failures in environments without the usual
privileges or tools. A compressed backup to an `ssh://` target whose
remote shell is dash lost the first bytes of the stream. A machine
without sudo failed with "No such file or directory: 'sudo'". A size
estimate failed when sudo refused, although the user could read the
snapshot. A restore on a machine without openssl reported the missing
passphrase before the missing program. In addition, `config validate`
and `doctor` now check the snapper configuration and the `snapshot_dir`
that `run` depends on, and the unit tests run in a minimal build
environment, with a switch that lets a package build require the tools
it provides.

Changes an upgrade can observe:

- **`config validate` can exit 2, and `doctor` can report an error, for a
  configuration they previously accepted.** A snapper volume whose named
  configuration does not exist, or whose path no configuration covers
  under `auto`, and a native volume whose absolute `snapshot_dir` is
  missing or on another filesystem, could never be backed up by `run`.
  Both commands now report these conditions.
- **`run` stops at startup on a machine that is not root and has no
  sudo.** It reports the condition once, before taking its lock, instead
  of failing at the first btrfs command of each volume.
- **A space check based on a `du` figure warns and proceeds instead of
  refusing.** Such a figure counts sparse-file holes and shared data in
  full and is therefore an upper bound. A `btrfs filesystem du` figure is
  still refused on. `estimate` marks a `du` size with `<=`, labels the
  total "AT MOST", and its JSON output gains
  `total_transfer_is_upper_bound`.
- **A sudo password containing a line break is refused**, with a message
  stating the reason, rather than partly used.
- **`doctor` has a new check, `local_privilege`.** It reports whether the
  machine can run btrfs as root and whether sudo will prompt for a
  password.

### Fixed

- **`config validate` and `doctor` passed a snapper volume `run` could not
  back up, and a native volume whose snapshot_dir `run` would refuse.** A
  snapper volume was checked only as far as its path; `run` never snapshots
  that path, it uses the snapper config named by `config_name`, or under
  `auto` the one whose subvolume holds the path, and failed when there was
  none. Both now check that the config exists, or that one covers the path,
  and say which configs snapper has. A native volume's `snapshot_dir` was
  not checked at all; an absolute one must exist and be on the same btrfs
  filesystem as the source, since a snapshot cannot cross filesystems, and
  both now say so. Snapper's configs are read through
  `snapper --jsonout list-configs` where snapper is installed, so a config
  whose file only root can read is found without root, by `run` and
  `snapper detect` as well (#112, #113).
- **A compressed backup to an `ssh://` target failed when the remote's `sh`
  was dash 0.5.13.0 to 0.5.13.4.** With `ssh_sudo` and a remote sudo that
  wants a password, the receive took the password line off its input with
  the shell's `read` and handed the rest to the decompressor. Those dash
  versions read one byte past the line for every NUL byte behind it, so the
  compressed stream lost its first bytes and the decompressor rejected it.
  The transfer failed and nothing was written; backups already made are not
  affected. The password is now sent with its length in front and taken
  with `dd` by byte count, which reads nothing past it in any shell, and
  `dd` hands it straight to the sudo that reads it, so the remote shell
  never holds it. That also avoids a second fault: Fedora's dash 0.5.13.1
  could add a byte to a non-ASCII password kept in a shell variable, so
  sudo refused it. On a host whose rule wants a password the line is
  prefixed to the decompressed stream for `sudo -S btrfs receive`; only a
  NOPASSWD rule takes the `sudo -n` path. A sudo
  password containing a newline or carriage return is now refused with a
  message saying so: sudo would use only the part before it and the rest
  would be sent into the stream. A value read from a file with Windows line
  endings ends in a carriage return (#115).
- **A remote command that was refused outright was attempted again.** A
  remote command that failed with an error meant to stop the run, such as
  a sudo password refused for containing a line break, was attempted up to
  three times, logging "Command execution failed ... retrying" after each,
  before it failed anyway; a failed listing then re-ran the connection
  diagnostics, which repeated it. It now stops at once, and the diagnostics
  are not re-run for such an error; a dropped connection is still retried.
- **Size estimates failed for a user whose sudo refuses or who has no sudo,
  although the snapshot was readable.** The transfer estimate, the progress
  bar's estimate and the local estimate on the password-sudo `ssh://` route
  each ran every measuring command under sudo when not root and never as
  the user; the last of the three ran a plain `sudo`, which can prompt, and
  ran it as root too. Where `sudo -n` is refused or sudo is not installed,
  every estimate failed: `estimate` printed "unknown", the progress bar had
  no total and the space check did not run. `btrfs filesystem du` and `du`
  need no privilege on a tree the user can read, so each is now run once
  more as the user when sudo gave no answer; `btrfs subvolume show` is not,
  since it cannot read a subvolume without privilege. The three copies of
  this logic are now one, which also stops the progress estimate reporting
  a `btrfs filesystem du` total of 0 (what it prints for a tree it cannot
  read) as a size. The space check now knows which tool measured: a figure
  from `du`, which counts sparse-file holes and shared data in full, is an
  upper bound, so when it does not fit the check warns and proceeds instead
  of refusing a transfer that may fit; a `btrfs filesystem du` figure is
  refused on as before. `estimate` marks such a size `<=` and its total
  "AT MOST", and `--check-space` says when its figure is an upper bound,
  in the text and as `total_transfer_is_upper_bound` in JSON.
- **A machine without sudo failed with "No such file or directory: 'sudo'".**
  Not running as root, every local btrfs command, privileged write, remount,
  snapper slot script, partial-transfer cleanup, restore cleanup and local
  `btrfs send` of an ssh:// backup escalated through sudo, and none of them
  handled sudo being absent, as in a container or a minimal install. Where
  Python started it, the failure was "[Errno 2] No such file or directory:
  'sudo'"; where a slot script ran it, the shell's "sudo: not found"; the
  cleanup of a failed transfer's partial subvolume failed silently and left
  it behind. One place now builds the escalation for every local site and
  says, when there is no sudo, that this needs root for btrfs, that sudo is
  not installed, and to run as root or install sudo and grant this user
  sudo for btrfs. `run` says it once at the start, before the lock is
  taken; `doctor` reports it as an error, and otherwise says whether sudo
  will ask for a password to run btrfs; `restore --cleanup` says it before
  asking whether to delete anything; an ssh:// send that cannot escalate
  stops at once instead of being reported as a failed transfer.
- **Restoring an openssl-encrypted backup without openssl asked for the
  passphrase first.** On a machine with neither openssl nor a passphrase
  set, the restore said only that a passphrase was needed; once it was
  set, the restore failed again on the missing openssl. The tools are now
  checked first and the passphrase once openssl is found, both before the
  stream is read or, for raw+ssh://, fetched from the remote (#118).
- **The unit tests ran the real `sudo`.** The product retries a privileged
  call through `sudo -n` when the direct one fails, and in a unit test it
  usually fails, so a test run reached the real sudo about 250 times: as
  root wherever sudo needs no password, including `btrfs subvolume delete`
  on test paths, and as a refusal or a missing command elsewhere. Every unit
  test now finds a stand-in first on `PATH` that runs the command as the
  calling user. What each local fallback does when sudo refuses is now
  tested on purpose instead of depending on the machine.
- **The unit tests failed in a minimal build environment.** In a package
  build root without btrfs-progs, openssl, `ps` or dash, 65 tests failed.
  42 of them only needed `btrfs` to be found, and now pass; the tests that
  run `btrfs` only to see it fail get a placeholder's failure there instead
  of btrfs-progs'. A test that runs an external program for real is skipped
  where it is missing, with the reason printed, or failed when
  `BBNG_TEST_REQUIRE_TOOLS` names the program; that now includes the
  lock-script checks under dash, which failed outright before, and four that
  silently disappeared, and the tests that run zstd, gpg or openssl without
  having said so. The names the list may use are declared in one place, so
  a misspelling stops the run while a subset of the suite can be run with
  the same list. The two tests about running from a source checkout are
  skipped when the package is imported from an installed copy.

## [0.9.12] - 2026-09-27

This release makes `config validate` and `doctor` answer the question they
are asked: whether a volume's source can be backed up from this machine.
Both now require a native source to be a btrfs subvolume, name the
subvolume that holds a directory that is not one, and say when a source
cannot be read from this account instead of calling it missing. It also
fixes tests that failed wherever the temporary directory is on btrfs or
has a long path.

One change an upgrade can notice:

- **`config validate` can exit 2, and `doctor` report an error, for a
  config they used to pass.** A native volume whose path is a plain
  directory, not a subvolume, never worked with `run`, which failed at the
  snapshot; validate and doctor now say so, and name the subvolume that
  holds the directory where one does. Snapper volumes are checked as before.

### Fixed

- **`config validate` and `doctor` called a directory that is not a
  subvolume a usable source.** Both asked only whether a source exists, is
  a directory and is on btrfs, so a plain directory on btrfs passed:
  validate printed "All enabled volumes look usable from this machine." and
  exited 0, doctor printed "Volume path valid", and `run` then failed,
  because `btrfs subvolume snapshot` refuses anything that is not a
  subvolume. Both now ask one shared check, which also requires the source
  to be a subvolume root and names the subvolume that holds a directory
  that is not one: "Source /home/user is a directory inside the btrfs
  subvolume /home, not a subvolume itself, ...". validate exits 2 for it,
  as for a source that is not on btrfs, and doctor reports an error. The
  check reads an inode number and needs no root. A snapper source is not
  required to be a subvolume root: snapper takes its snapshots, and with
  `config_name = "auto"` any path at or below a snapper subvolume selects
  that config. It is checked as before (#110).
- **A source this account could not read was reported wrongly.** Depending
  on the Python version, `config validate` said it did not exist, or
  stopped with a raw "Permission denied" and exit status 1, the status that
  says the file itself must be edited; doctor said it did not exist, or
  reported its check as failed with the raw error. Both now say the source
  cannot be checked from this account, and validate exits 2.
- **Tests failed where the temporary directory is on btrfs or has a long
  path.** The ssh-agent discovery tests bind real sockets under the test's
  temporary directory, and a long enough path passes the 108-byte limit on
  a socket path; a `config validate` test relied on its temporary
  directory not being on btrfs. Both now pass wherever the suite runs
  (#111).

## [0.9.11] - 2026-09-27

This release is about what happens when a run is interrupted or has
company. A run stopped by Ctrl-C, SIGTERM or SIGHUP now stops its own
processes, removes the partial subvolume it was receiving, and only then
lets go of its locks and pins; breaking a dead lock has one winner; and a
lock or pin whose state cannot be read counts as held, never as absent.
It also fixes `config import` keeping less than btrbk did, retention
reading snapshot dates differently from `list`, and remote commands for
accounts whose login shell is csh or tcsh.

Five changes an upgrade can notice:

- **`prune` now prunes snapper destinations.** It used to report "deleting
  0" for them while `run` pruned the same destination; it now deletes what
  `run` would. Run `prune --dry-run` on a snapper volume first to see what
  it will remove.
- **Retention can keep or delete different snapshots than before** where
  it read dates wrongly: names only its old guessed formats could date
  (now kept), `timestamp_format`s ending in `_%H` or `_%H%M%S` and prefixes
  ending in `_` (the newest of a tie is now kept), snapper dates (now read as UTC) and snapper
  snapshots taken within one second. `prune --dry-run` shows the effect.
- **Ctrl-C no longer releases every pin at once.** Pins and locks are let
  go after the work under them has stopped, and a transfer on another
  thread keeps its locks until it finishes (see Changed). After Ctrl-C no
  thread begins anything new and nothing is retried (see Fixed).
- **The lock format on a target changed.** While a 0.9.10 client and a
  0.9.11 client share one target, locking still excludes, but the older
  client keeps its own weaknesses until it is upgraded; see
  "Older versions on the same target" in docs/REMOTE-LOCKS.md.
- **A snapper backup whose destination cannot be listed now fails** and
  says why, instead of sending every snapshot again in full.

### Added

- **`min = "all"` in a retention block** keeps every snapshot in that scope
  for ever: retention deletes nothing there, whatever the bucket counts or
  `keep` say. It is btrbk's `snapshot_preserve_min all`, and btrbk's
  default. Accepted at every scope (`[global.retention]`,
  `[volumes.retention]`, `[volumes.source_retention]`,
  `[volumes.targets.retention]`), inherited like any other key, and not
  a degenerate policy.

### Changed

- **Ctrl-C no longer releases every pin at once.** Since 0.9.5 a SIGINT
  handler released all of a run's pins and locks the moment Ctrl-C arrived,
  before the interrupted operation had unwound and while any other thread's
  transfer was still writing under them -- a `kill -INT` of a multi-target
  run freed the receive locks of transfers that went on writing. Ctrl-C is
  now Python's own interrupt: each operation stops its own child processes,
  waits for them, and then releases its own locks and pins as it unwinds, and
  what is left is released as the program exits. A transfer on another
  thread keeps its locks until it finishes. The pins are still released
  before the program exits; they are no longer released before the work
  under them has stopped.

### Fixed

- **`config import` kept less than btrbk did.** Three faults in one command,
  each silent, each first noticed by a prune that deleted history btrbk was
  keeping. The lexer discarded any character it had no class for, so
  `snapshot_preserve 14d 8w *m` was read as `14d 8w m` and the `*m` (keep
  every monthly snapshot) became no monthly snapshots; a leading `~` in a
  path vanished the same way. A missing `snapshot_preserve_min` was written
  as `min = "1d"` and a missing `snapshot_preserve` as this tool's default
  buckets, while btrbk's defaults are no schedule and a minimum of `all`: a
  btrbk configuration that says nothing about retention keeps everything.
  And `target_preserve` / `target_preserve_min` were dropped with a warning
  that this tool "uses one retention per volume", which has not been true
  since retention became per target. Now a directive's value is the rest of
  its line, verbatim, as btrbk reads it; an absent or `all` minimum is
  `min = "all"`; `latest` and `no` are `0s`; a minimum the importer does not
  understand is `all` with a warning; each target's `target_preserve*`,
  resolved at the narrowest scope that sets it, becomes that target's own
  `[volumes.targets.retention]`, and a target that sets neither keeps every
  backup, as btrbk does. The one shape this tool cannot prune under -- no
  schedule and a minimum of a day or less, which in btrbk keeps only the
  newest snapshot -- gets the default schedule with a warning that it keeps
  more. An unterminated quote no longer swallows the rest of the file.
  btrbk's numbers are inclusive -- `snapshot_preserve 14d` keeps the first
  snapshot of each of days 0..14, fifteen days, and `snapshot_preserve_min
  2d` keeps a snapshot for the whole of the second calendar day back -- so
  every count and every `N<unit>` minimum is written one higher (`daily =
  15`, `min = "3d"`), which keeps at least what btrbk keeps; `0` still
  disables a period and `00`, true to btrbk, keeps the current one. Each
  generated retention block names the btrbk lines it came from and the
  one-higher rule, and the import says the rule once. Measured against
  btrbk 0.32.7 live, at every hour of the day and day of the week in four
  zones: the minimum and the hourly and daily counts never delete a
  snapshot btrbk keeps. The migration guide describes the mapping and the
  one remaining difference: btrbk starts weeks on `preserve_day_of_week`
  and months and years on the first such weekday, this tool on ISO Monday
  and the first of the month, so the first snapshot of a week can differ.
- **A `raw+ssh://` receive could stall on its own stderr.** The pipeline
  that writes the stream over ssh was started with a stderr pipe nobody
  read, so an ssh that said more than the 64 KiB pipe holds blocked, and
  the stall detector reported a transfer that stopped moving. The chunked
  `ssh://` receive read its stderr only after the process had exited, the
  same fault one step later. Both are now drained as they are written, like
  every other process an endpoint starts; a structural test over the
  endpoint modules refuses any new `Popen(stderr=PIPE)` without a drain,
  and a flood test per endpoint class proves the drain.
- **`restore --status` reported "Available snapshots: 0" for a location
  holding snapper backups.** Snapper backups are numbered slots, not
  prefix-named snapshots, so the prefix listing was empty however many
  backups the location held. The status now lists the snapper backups the
  way `snapper restore --list` does, with the pins a snapper restore holds
  on each, and says when the layout is there but could not be enumerated
  rather than printing zero.
- **`prune` did not prune snapper destinations.** A snapper destination
  holds numbered slots, not prefix-named snapshots, so `prune` listed it
  through the native endpoint, found nothing, reported "Keeping 0, deleting
  0" and deleted nothing -- while `run` pruned the same destination after
  transferring. `prune` now makes the same decision `run` makes
  (`plan_snapper_retention`, each target under its own policy, the
  destination opened with the same connection, encryption and compression
  options) and carries out the same deletion (`delete_snapper_backups`),
  local, `ssh://`, `raw://` and `raw+ssh://` alike. `--dry-run` lists the
  slots it would delete, with their dates, and deletes nothing; the
  confirmation prompt shows them the same way. The source is snapper's own
  timeline and is not pruned, as before. This is a behaviour change for a
  `prune` run on a snapper volume: it now deletes what `run` would.
- **The configuration wizards replaced options they had not asked about.**
  The carry-over that saves a wizard's answers over an existing file worked
  from one fixed list of "asked" keys per wizard, while the wizards ask
  conditionally. Declining "Configure global settings?" in `config detect
  --wizard` replaced `snapshot_dir`, `timestamp_format`, `incremental`, the
  parallel counts, the retention policy, `log_file` and the notifications
  with defaults; a `raw+ssh://` target lost its `ssh_sudo` (the sudo
  question is asked only for `ssh://`) and a target outside `/mnt` its
  `require_mount`; a snapper volume re-entered through `config init -i`
  became native and lost `[volumes.snapper]`; webhook headers and timeouts
  were dropped; two volumes sharing a path collapsed into one; `--force`
  skipped the carry-over along with the question; a changed answer was not
  reported; and the diff summary compared the wizard's raw answers instead
  of what would be written. Each wizard now records, as it prompts, which
  keys it asked -- per volume and per target, with the snapper question
  covering only the config name -- and everything else in the existing file
  is kept, over any default the wizard wrote for it. Volumes and targets
  are matched by path in order of occurrence; a changed answer is reported
  with both values; `--force` skips only the question; the diff summary
  reads the configuration that would be saved.
- **Snapper backup and restore: seven edges.** After one snapshot's receive
  failed and a later one's publish failed, the engine's cleanup of the
  partial derived a path from the endpoint's current path and the copy's
  name -- by then the config's subvolume, so `<subvolume>/snapshot-<n>`,
  outside `.snapshots` -- and would have deleted a directory of the
  operator's under that name; the snapper layout's receiver now removes
  exactly the slot it opened and nothing else. A pin that could not be
  written to a location's lock FILE aborted the restore, so a backup medium
  mounted read-only could not be a snapper restore source and
  `--skip-remote-lock` did not cover that store: the flag covers it, and a
  read-only location proceeds without the pin and says so. That is one rule
  for every pin writer -- the lock file of a local btrfs location and the
  lock directory of `raw://`, `ssh://` and `raw+ssh://` alike: a location
  whose filesystem is mounted read-only cannot have anything deleted from
  it, so the pin protects against nothing and is not taken. Read-only is
  decided from the kernel's mount table together with a failed write
  attempt, by exit status, never from a tool's message; a location that
  merely refuses the write keeps the refusal and its opt-out. A restore's
  source got this tool's bookkeeping tree
  (`.btrfs-backup-ng/`) created under it -- on a dry run too -- and it no
  longer does. Two `snapper backup` runs into one local target both opened
  slot n and the second removed the first's in-flight `.incoming`; the
  backup direction now holds the same writer lock a restore holds
  (`.snapshots/.btrfs-backup-ng.restore.lock`), for the whole sync, and a
  second writer is refused with the reason. A regular file named like a
  slot in `.snapshots` made the restore's publish ask for the same number a
  thousand times; the number is now occupied by any entry named like a
  slot, and a number that stands still is refused with the entry named.
  `--dry-run` took the config's writer lock and created its file; it now
  creates nothing. A pin stayed on the backup when the send died of
  anything but the transfer error the executor expected (Ctrl-C included);
  it is released for every kind of failure.
- **Pins now protect on every location type.** A pin on a `raw://` stream
  lived only in the process that took it, so a prune in another process
  could delete the stream a restore was reading; it is now recorded in the
  location's lock store, the same directory store `ssh://` and `raw+ssh://`
  use, `--status` and `--unlock` read it, and the raw deletion asks for it
  at delete time. The deletion of a snapper slot (`run`'s prune and
  `prune`, local and `ssh://`) never consulted the lock store at all, so a
  slot pinned by a restore could be deleted from under it; it now skips a
  pinned slot and deletes nothing when the store cannot be read. The
  documentation's "a prune cannot delete what is being read" is now true
  wherever a backup lives.
- **A contended lock could fail with a shell arithmetic error instead of
  "busy".** The lock scripts read a heartbeat's mtime as `stat -c %Y FILE ||
  stat -f %m FILE`, GNU first and BSD as a fallback. On GNU `stat -f` means
  "file system status", so when the heartbeat was missing at the first call
  (the holder had won the `mkdir` and not yet written it) and present at the
  second, the fallback printed a multi-line status block and the age
  arithmetic died on it; the contender reported "could not operate the lock
  directory" for a lock that was simply held. Every lock script now reads
  times through one function: the `stat` flavour is decided once, from `/`,
  and whatever `stat` prints is checked to be digits before any arithmetic.
  A lock whose age cannot be read is busy; one that vanished between the
  `mkdir` and the check is taken; neither is a script error. The scripts
  parse under bash 3.2, dash and busybox, and survive an account whose login
  shell is csh or tcsh.
- **A run ended by SIGTERM or SIGHUP left its pins, locks and ssh control
  directories behind, and its child processes running.** Python's default
  handling of both signals ends the process without running any cleanup, so a
  run stopped by systemd or a closed terminal left every `bbng-cm-*` control
  directory in `$XDG_RUNTIME_DIR` or `/tmp`, the `receiving-*` locks on its
  `ssh://` targets until they went stale, and its `btrfs send` and `ssh`
  processes writing to the target after it had gone. The command now stops
  its child processes, then releases its locks and pins, then closes its ssh
  connections, and then dies of the signal. A second signal (a closed
  terminal sends more than one) does not cut that short, and a signal the
  operator set to be ignored -- a run under `nohup` -- stays ignored.
- **After Ctrl-C, worker threads started the next snapshot and retried.**
  Ctrl-C reaches only the main thread, and with parallel targets or volumes
  -- the default `parallel_targets = 3` and two or more targets is enough --
  the transfers run on worker threads that never saw it. After `kill -INT`
  a worker finished the snapshot it was sending and then started the next
  one in its plan; after a terminal's Ctrl-C, which also kills the
  transfer's child processes, an `ssh://` worker counted the killed transfer
  as a transient failure and sent the whole snapshot again. A volume worker
  went on to prune after its transfers, and target and volume jobs still
  waiting in the pool were started. Now the main thread requests a stop the
  moment the interrupt reaches it and cancels the jobs no worker has begun,
  and every point where a worker would begin something new -- a snapshot, a
  target, a transfer, a prune, a deletion -- checks first and logs "Not
  starting ...: the run was interrupted." instead. Nothing is retried: a
  further attempt is refused and the backoff wait ends at once. What is
  already being sent finishes (`kill -INT`) or fails as its children die (a
  terminal's Ctrl-C), as before, and releases its locks only after its
  writers have stopped. A snapshot that was not started is reported as not
  transferred. SIGTERM and SIGHUP request the same stop before they stop the
  run's processes.
- **An ssh connection stopped and started again failed as an authentication
  error.** Stopping the connection removed its control directory, and the
  restart pointed ssh at a socket in the missing directory, which ssh
  reports as a failed login. The restart now makes a new directory.
- **Remote commands failed for an account whose login shell is csh or
  tcsh.** A remote command is parsed by the account's login shell first, and
  csh reads a `!` followed by a character as a history reference even inside
  quotes. A digits check written `*[!0-9]*` made every lock script fail
  there, and made the listing of snapper backups on a btrfs target return
  nothing -- read as "no backups", so every snapshot would be sent again in
  full. No command contains such a `!` now; a test checks every string in
  the program.
- **A snapper listing that failed read as "no backups".** Any failure --
  ssh, a refused sudo, the login shell above -- and even a last slot that
  was never received returned an empty list, so a backup re-sent every
  snapshot in full into new slots and a restore found nothing. A listing
  that did not complete is now an error naming the location; one slot that
  cannot be read is left out with a warning.
- **An interrupted receive left a partial subvolume that stopped every later
  run.** Only a transfer error removed the partial a failed receive left at
  the snapshot's name. Ctrl-C, SIGTERM, SIGHUP and unexpected errors left it,
  and each later run then refused to remove something that was there before
  it started, so that snapshot failed on every run -- and the incremental
  chain behind it stopped -- until someone deleted it by hand. A receive that
  does not complete now removes the partial it created, on every
  destination type, after its writers have stopped; an ssh:// receive does
  so before it releases the receive lock on that path. What was at the path
  before the run is still never touched, and partials left by earlier runs
  are not swept.
- **Breaking a dead lock could give two winners.** The break renamed aside
  whatever lock directory sat at the path when it ran, so a contender that
  judged a dead lock and was descheduled could break and take the lock a
  faster contender had just taken afresh -- two processes each holding the
  exclusive lock that guards an `ssh://` receive, the clash it exists to
  prevent (two in 2 of 6 races over ssh to a real target). The break now
  removes the dead holder's own record, a file named by its token, which one
  contender only can remove; a new holder also checks that it is the only
  one before it reports the lock as taken.
- **Releasing a lock did not check whose it was.** A holder stalled past the
  stale threshold, whose lock had been broken and taken by another process,
  deleted that process's lock when it woke. It now removes only its own
  record, leaves the successor's lock alone and says so, and its heartbeat
  can no longer recreate its record inside the successor's lock.
- **A lock that could not be created was reported as held by another
  process.** A `mkdir` that failed for a reason other than contention (a full
  or read-only filesystem, a quota) read as "Already being received by
  another process"; it is now reported as the lock not being creatable, with
  the reason.
- **A pin whose age could not be read counted as abandoned.** Its mtime was
  read as 0, so a prune's guard reported a live pin as absent and `restore
  --unlock` swept it. A pin or lock whose age cannot be read, or on a target
  whose clock cannot be read, now counts as held: it blocks the deletion, it
  is never swept, and a warning says so. A lock directory that exists but
  cannot be listed is an error, not a target with no pins.
- **`BTRFS_BACKUP_LOG_LEVEL` did nothing.** Documented for years, read once
  at import and overwritten by every command's logger setup. It now sets
  the console level where neither a command-line flag nor the
  configuration's `quiet`/`verbose`/`btrfs_debug` says anything, and loses
  to both; a value that is not `DEBUG`, `INFO`, `WARNING` or `ERROR` is
  ignored with a warning.
- **Retention and `list` disagreed about a snapshot's date.** Retention kept
  a parser of its own -- a list of guessed formats and an unanchored search
  for digits -- so under `timestamp_format = "%Y%m%d"` the snapshot
  `20260921_1000000` was the 21st to the listing and 10:00:00 to retention,
  and a name the listing showed as "unknown" could be bucketed and deleted
  by a date only retention believed in. Retention now reads every name
  with the listing's one rule, and a name the listing leaves undated stays
  undated -- kept, never deleted -- as the README has always said. Names
  that parse under neither the configured nor the default format, which
  only the old guessed formats dated, are now kept rather than pruned.
- **A snapper `run` sent a target that was behind everything it was
  missing** and then pruned most of it. The native pipeline already sends
  only what the target's prune keeps; the snapper pipeline now asks the
  same decision its prune makes, over the target's backups plus the
  snapshots it is missing, and sends only those the prune would keep. A
  btrfs destination ends up holding exactly what it would have held had
  everything been sent and pruned; a raw destination can hold fewer
  streams, since its prune keeps a stored increment's parent and a parent
  that was never sent needs no keeping. `snapper backup`, which does not
  prune, still sends everything.
- **`[global] quiet` could silence the endpoints for the rest of the
  process.** The shared logger the endpoints write through was built
  outside the logging manager, whose job it is to clear every logger's
  level cache when a level changes; after `quiet` raised it to WARNING and
  one INFO line was refused, lowering it again (a log file at DEBUG added
  afterwards, `verbose`) changed the level and nothing else. The logger is
  now registered with the manager.
- **Snapper dates were read as local time; snapper writes them in UTC.**
  Every `info.xml` `<date>` is UTC (a snapshot `snapper list` shows at
  20:00 EDT is dated 00:00 the next day in its file), and it was parsed as
  local time. West of UTC a fresh snapper backup was "dated in the future"
  and kept out of retention for hours; east of UTC it looked older than it
  was and left its minimum window early; and a destination's backups (dated
  from `info.xml`) never agreed with the source's snapshots (dated by
  `snapper list`) about when the same snapshot was taken. The date is now
  converted at the file boundary in both directions; a raw sidecar's
  stored `info.xml` is the authority for its date, so sidecars written
  before this read correctly too.
- **A collision counter was read off any name ending in digits.** The `_N`
  that orders two snapshots sharing a timestamp was taken from the end of
  the whole name, so under a `timestamp_format` ending in `_%H` or
  `_%H%M%S`, or a prefix ending in `_`, the bare name carried a huge
  "counter" and sorted newest on a tie: retention kept the first snapshot
  of the hour as "latest" and deleted the ones created after it. The
  counter now comes only from a name that parsed with a trailing `_N`
  removed, in retention and in the listing's own order.
- **`run`'s catch-up could strand a lock and send an undated subvolume.** A
  missing snapshot this destination still held a transfer lock on (a send
  that did not finish) was left out of the catch-up, so nothing ever
  released the lock and the source kept the snapshot for ever; it is now
  always sent. A subvolume in the snapshot directory whose name yields no
  timestamp was kept by retention as unparseable, so the selection carried
  it, and a selection is an explicit request to the planner: it was sent
  as a full send, first, to every target, which the plan without a
  selection never does. It is left out of the selection.
- **The log file's completeness depended on the console level.** The
  file handler is meant to record at DEBUG whatever the screen shows, but
  the shared endpoint logger kept the console's level, so under `-q` every
  endpoint INFO line was missing from `log_file` and under the default
  level every endpoint DEBUG line. Adding the file handler now opens that
  logger to the file's level, and removing it puts the level back.
- **Commands that read the configuration for a `timestamp_format` or a
  target's options ignored its `quiet` / `verbose`:** `restore` on a
  location (`--list`, `--status`, a plain restore), `verify`, `estimate` on
  paths, `snapper list`, `snapper backup` and `snapper status`. They apply
  it now; `verify` also sets up the console logger every other command has,
  so `-v verify` shows debug output and its warnings are formatted. `run`
  printed one INFO line after reading a `quiet` configuration (the one
  announcing the log file); it applies the setting before that line.
- **A snapper slot could be published without its `info.xml`.** The write
  of the slot's metadata was soft-fail, so a publish went ahead without it
  and a restore reported success for a slot snapper does not list. In both
  directions a slot whose `info.xml` cannot be written is now abandoned and
  the transfer fails, as the documentation has said all along.
- **Two configuration keys the loader read were reported as unknown.**
  `skip_remote_lock` on a target and `timeout` under
  `[global.notifications.email]` produced "Unknown config key ... (ignored)"
  although the first was honoured and the second was in the schema; the
  warning was untrue for one and the value was never read for the other.
  Both are known and read.
- **The chunked `ssh://` receive kept a stdout pipe it never read** and
  left its stderr pipe open until garbage collection; the pipe nobody reads
  is gone and the stderr is drained like every other receive's.
- **Two snapper snapshots taken within one second could have the newer one
  deleted.** snapper dates have one-second resolution and no collision
  counter, so snapshots taken in quick succession share a timestamp, and
  retention broke the tie by input order read newest-first: the lowest
  number of a tie became "latest" and the highest its bucket's oldest member
  or nothing. Measured on real btrfs with four snapshots taken in two
  seconds under `daily = 1`: the plan kept 2 and 3 and deleted 1 and 4, the
  newest snapshot among them -- from the prune and from `run`'s catch-up
  alike. A snapper number is its creation order and now breaks the tie in
  every snapper retention path.
- Slot numbers under `.snapshots` are recognised as decimal digits only; a
  name `str.isdigit` accepted but `int` refused (a superscript digit) made
  the enumeration and the stale-temp sweep raise instead of skipping it.

## [0.9.10] - 2026-09-23

This release fixes behaviour that did not match what the tool documents.
`snapper restore` now does what the README's disaster-recovery walkthrough
says: one snapshot restored onto empty media lands, and an `ssh://` source
with `--ssh-sudo` runs unattended where the remote grants passwordless
`btrfs`. `[global] quiet`, `verbose` and `btrfs_debug` now take effect, and
the configuration wizard no longer drops options it does not ask about when
it saves over a configuration.

Three changes an upgrade can notice:

- **Retention now prunes snapshots named with a collision counter**
  (`home-20260923_1`), which earlier releases kept forever. The first `run`
  after upgrading applies each policy to them, on the source and on every
  target, and `run` prunes without asking; run `prune --dry-run` first to see
  what it will remove.
- **`run` sends a target that is behind only what its prune will keep**, so a
  catch-up transfers fewer snapshots and ends with the same ones.
- **`snapper restore` runs one at a time per config**, and a second one is
  refused with the reason. It leaves a lock file,
  `.snapshots/.btrfs-backup-ng.restore.lock`, in the config.

### Fixed

- **`snapper restore --snapshot N` onto media without the parent failed in
  the receive.** The incremental parent was chosen from the BACKUP side -- the
  highest-numbered backup below N -- and only the backup was probed for it, so
  on recovery media the send went out as an increment the receive had nothing
  to apply to. That is exactly the situation the README's walkthrough
  describes. The parent is now chosen from what the LOCAL config already
  holds, by identity (a slot's received_uuid against the identity the backup's
  stream carries), never by snapper number, which snapper reuses: a backup
  whose parent is restored is an increment from that copy, one whose parent is
  not is a full send. `--snapshot N` onto empty media is one full send into
  slot 1; `--all` rebuilds the chain with each increment received against the
  slot before it. The selection is never expanded.
- **`snapper restore ssh://... --ssh-sudo` demanded a sudo password on a
  remote that grants NOPASSWD `btrfs`.** The remote endpoint was built without
  being prepared, so the passwordless probe the backup direction and the
  native restore run never recorded that `sudo -n` would do, and the remote
  `btrfs send` was issued as `sudo -S`. The source is prepared like every
  other endpoint, and the walkthrough's command runs unattended.
- **After a snapper restore, the tool told you to run `snapper -c <config>
  list` so snapper's daemon would see the restored snapshots. That does not
  work:** snapperd keeps its cached list across repeated `snapper list` calls,
  and `snapper diff`/`undochange`/rollback go on reporting the slot as not
  found. Restarting the daemon does (`systemctl restart snapperd`), as does a
  reboot. The restore's reminder, the README, the snapper guide, the CLI
  reference and the man page now say so.
- **`[global] quiet`, `verbose` and `btrfs_debug` reach the console.** The
  console is set up from the command line before the configuration is read,
  so `quiet = true` printed exactly what a config without it did,
  `verbose = true` showed no debug output, and `btrfs_debug = true` turned
  on btrfs's `-vv` output but left the console at the level that drops it:
  without a `log_file` the setting showed nothing. Every command that reads a
  configuration now applies them as soon as it has loaded it: `btrfs_debug`
  and `verbose` show debug output, `quiet` shows warnings and errors only. A
  `-q`, `-v`, `--debug` or `--btrfs-debug` on the command line still wins. Only
  the console changes; a configured `log_file` keeps its own level. The line
  naming the configuration file is printed before the file is read, so it
  follows the command line alone.
- **The configuration wizard, saved over an existing configuration, kept
  only what it asks about.** It builds its configuration from its prompts
  and writes a target's path, `ssh_sudo`, `require_mount` and (for raw
  targets) encryption -- so saving over a file dropped every other option.
  A target's `ssh_host_key_policy = "strict"` became trust on first use,
  `ssh_key` and `ssh_port` vanished and the next run could not authenticate,
  an `optional` drive became a required one, and a target's own `retention`
  and a volume's `source_retention` were lost, behind an "Overwrite?" prompt
  whose default summary showed only per-volume counts. Volumes and targets are
  now matched by path and every option the wizard does not ask about is
  carried over; its answers win for what it does ask, including an option
  answered by leaving it out. Before the prompt it lists what it kept and
  what it will remove -- a volume or target the new configuration no longer
  has, with its options. This applies to every path that saves a wizard
  configuration over a file, and the "view changes" comparison shows what
  will actually be written.
- **Retention now manages snapshots named with a collision counter, instead
  of keeping them forever.** A second snapshot in one period under a coarse
  `timestamp_format` such as `"%Y%m%d"` -- or a scheduler that fires twice, or
  a pool migrated from btrbk -- is named `home-20260923_1`, `_2`, and so on.
  Listings, transfers and restores dated those by the timestamp before the
  counter, and the listing said retention now managed them; but retention
  parsed names on its own, found no timestamp, and kept every one on the
  source and on every target, so under a daily format each extra run of the
  day accumulated without limit. Retention now reads the counter the way the
  listings do, and only after the name as written fails, so a timestamp that
  ends in `_<digits>` keeps its meaning. Snapshots that share a timestamp
  order by the counter, numerically: the day's first is its bucket's
  representative, and the last one created is the latest, which is always
  kept. Measured on real btrfs: three runs in a day under `"%Y%m%d"` and
  `daily = 7` now keep `home-<day>` and `home-<day>_2` and prune `_1` on the
  source and the target.

### Changed

- **`run` no longer sends a target what the target's own prune deletes
  straight after** ([#104](https://github.com/berrym/btrfs-backup-ng/issues/104)).
  `run` sends everything a target is missing and then prunes it with the
  target's policy, so a target that had been away was sent its whole backlog --
  including snapshots that are neither the newest nor the oldest of their time
  bucket -- only for the prune to delete them. `run` now asks the prune's own
  retention decision first, over the target's snapshots plus the ones it is
  missing, and sends only what it keeps, each against the newest earlier
  snapshot the target holds. Measured on real btrfs with a 30-snapshot backlog
  and `daily = 3` on the target: 0.9.9 sent 31 and pruned 27; now 4 are sent,
  and the target holds the same four either way. On a raw target the result can
  hold fewer streams than before, since a snapshot that was never sent needs no
  protection as a stored increment's parent. Nothing is left out when the
  target's policy is one the prune refuses to apply, when the target cannot be
  listed, or when a name collides; `transfer` (which does not prune) and
  `run --newest-only` are unchanged.
- **A snapper restore is a transfer through the engine, into the snapper
  layout.** `restore_snapper_snapshot` had its own `btrfs send`/`btrfs
  receive` pipes, its own progress handling, three separate ways of writing
  `info.xml` (one per source kind), no pin on the backup, no check of what
  arrived, and a cleanup that deleted by existence. It is replaced by the
  planner and executor every backup uses, with the roles swapped, and by a
  snapper layout that the backup direction now runs as well: `snapper backup`
  to a btrfs target and `snapper restore` into a local config open, fill,
  publish and abandon a numbered slot through the same code. What that gives
  a restore: the backup is pinned on its location for the duration under
  `restore:<session>` and released if a transfer fails (a location you can
  read but not write takes `--skip-remote-lock`); the copy is checked in its
  slot -- a subvolume whose received_uuid is the backup's identity -- before
  the slot is published, and a copy that is not the backup's is not
  published; what the send and the receive print reaches the report through
  the drain every transfer uses, and `--btrfs-debug` puts `-vv` on both; and
  `--dry-run` prints the plan the run executes. Every selected backup lands
  in a NEW slot whether or not a copy is already there, as before.
- **A slot appears complete or not at all, in both directions.** The
  `info.xml` is written into `.snapshots/<n>.incoming/` before the directory
  is renamed to `.snapshots/<n>/`; the backup direction used to write it after
  the rename, leaving a window in which a published slot had no metadata. A
  restore that fails mid-receive leaves no numbered slot and no `.incoming`.
- **A snapshot snapper creates during a restore is never touched, and one
  restore runs into a config at a time.** The config is live while a restore
  runs and its temp is invisible to snapper, so snapper's timeline or a manual
  `snapper create` can take the number the restore was heading for. The copy
  is now published under the number that is free at that moment, with its
  `info.xml` renumbered to match, through a rename that cannot replace an
  existing entry (`renameat2` with `RENAME_NOREPLACE`; an empty directory
  snapper has just made is refused too, where `rename(2)` would take it
  over); the report names the number the copy landed under. A second
  `snapper restore` into the same config while one runs is refused with the
  reason and restores nothing (an exclusive lock on
  `.snapshots/.btrfs-backup-ng.restore.lock` in the config, which the kernel
  releases if the restore is killed); the temp a killed restore leaves is
  removed by the next restore into that config, and only then.
- **One `info.xml` for every source.** The restored slot's `info.xml` is the
  backup's own with only `<num>` changed, from local, `ssh://` and raw
  sources alike, so `<uid>`, every userdata block and any element snapper
  wrote survive verbatim. The local-source branch used to parse and
  regenerate it, which dropped what this tool does not model.
- **A `raw://` increment whose parent is neither in the config nor selected
  is refused before a byte moves.** A stored increment applies only onto its
  parent, and there is no full stream to send instead. It used to stream the
  whole increment and fail in the receive.

## [0.9.9] - 2026-09-23

Restore now runs through the same planner and executor as a backup. Three
things a restore script can notice: a same-name entry at the destination that
is not this backup's copy now refuses the run (it used to be skipped and
reported as restored); `restore --cleanup` deletes only what this tool's run
marker names; and `--compress` on an `ssh://` restore now compresses the
transfer instead of being ignored. Chain restore stays the default.

### Changed

- **A native restore is a transfer through the engine.** `restore` had its
  own planner (a chain built by walking timestamps, presence and collision
  decided by NAME), its own parent chooser, its own verifier (an existence
  check) and its own lock lifecycle around the shared transfer. It now
  selects the snapshot and hands the rest to the planner and executor every
  backup uses, with the roles swapped: presence is correspondence -- the
  copy's received_uuid against the identity the backup's stream carries, two
  hops from the original -- so a partial receive, a foreign subvolume and a
  re-created snapshot are all "absent"; the incremental parent is chosen
  from what the destination holds; the pins are taken under
  `restore:<session>` and released when a transfer fails, so a failed restore
  never leaves a pin on a remote target; every copy gets the artifact
  verdict; a partial the run made is cleaned under the authorship rule; and
  `--dry-run` prints the very plan the run executes, line for line. The
  chain a snapshot depends on comes along by default, as it always has, but
  from one rule: the source is asked what each snapshot requires
  (`required_parent_of` -- the time-ordered predecessor for a btrfs
  location, the sidecar's parent for a raw store), and the selection grows
  to that chain until it reaches what the destination already holds.
  `--no-incremental` still brings the chain, as full sends.
- **A same-name entry at the destination that is not this backup's copy
  refuses the run.** An interrupted restore leaves a subvolume under the
  right name with no received_uuid; it listed as "already restored", was
  skipped, and the run exited 0 having restored nothing -- the signature
  defect, live in every release with a `restore` command. Anything under a
  name the restore would receive is examined before a byte moves and, when
  it is not the copy (no received_uuid; a copy of a different snapshot; an
  identity that cannot be read; a plain directory), the run refuses, names
  the path and what it is, and transfers nothing. It is never deleted.
- **`restore --cleanup` deletes what a run marker names, and only that.**
  A restore now records each receive in flight in
  `DESTINATION/.btrfs-backup-ng/restore/<token>.json`, written atomically
  and removed once the copy is verified. A marker that outlived its process
  is the authorship record of a restore killed mid-receive, and `--cleanup`
  removes the subvolume it names when that subvolume has no received_uuid.
  Nothing else is deleted: a marker whose restore is still running, a marker
  over a complete received copy (the marker is stale, the copy is not), a
  marker naming a path outside the destination (including `..`) or a
  symlink, and every subvolume under no marker -- however empty -- are
  reported and left; each deletion re-checks its entry first. The
  `.partial`-suffix and metadata-only heuristics are gone; nothing ever wrote
  the first, and the second was an operator's own subvolume as often as
  anything.
- **A stored raw increment whose parent is not at the store is refused
  before streaming.** A raw backup is the stream as written, and an
  incremental stream applies only onto its parent. Restoring such an
  increment used to stream all of it and fail in the receive; the planner
  now asks the store, brings the parent first when it is there, and refuses
  the plan when it is not, leaving nothing at the destination.
- **A transfer onward from a mirror is incremental.** `btrfs send` of a
  received subvolume carries the original's uuid rather than its own, so a copy
  of a copy records the original as its received_uuid. Presence was compared
  against the middle copy's own uuid, which matched only the first hop: a
  transfer onward from an `ssh://` mirror re-sent every snapshot in full and
  then failed on the names already at the destination. Presence is now
  compared against the identity a stream actually carries, so the second hop
  is an ordinary incremental and a rerun reports the target up to date. Raw
  backups record that identity in a new sidecar field, `source_uuid`; a
  sidecar written before this release lacks it and is matched by name, as
  before.
- **`restore --in-place` refuses instead of pretending.** The flag was
  accepted and ignored: the ordinary restore ran, landed the snapshot as a
  nested subvolume at `DESTINATION/<name>`, replaced nothing, and exited 0 --
  while the README documented `--in-place` as a disaster-recovery strategy
  with copy-paste commands, and the config-driven `--volume` path never read
  the flag at all. The command now refuses ahead of every mode, before any
  endpoint is prepared (exit 2), and names the procedure that works today:
  restore into a staging directory, verify, swap the subvolumes by hand
  (README Strategy 2, whose commands now include making the received
  snapshot writable). In-place restore that verifies the staged copy against
  the backup's identity before swapping is scheduled; the running root will
  only ever be replaceable from a rescue system, because btrfs-backup-ng does
  not touch the bootloader.

### Added

- **`--compress` on an `ssh://` restore source compresses the wire.** The
  README recommends it for a slow-link restore, and the option was accepted
  and did nothing: the transfer layer dropped it for a local destination and
  the ssh endpoint's restore-direction send had no compressor. The remote now
  runs `btrfs send | <compressor>` and this host decompresses before `btrfs
  receive`, both from the one configured method, mirroring the backup
  direction. The remote pipeline exits with the SEND's status, not the
  compressor's, through a POSIX-only construction run under bash, dash and
  busybox ash; the local ssh and decompressor run under the one `pipefail`
  runner the raw pipelines use, so a failure at either end is the failure the
  executor sees. A missing local decompressor refuses before connecting.
- **`--btrfs-debug` for every command, and `[global] btrfs_debug`.** Legacy
  mode has had `--btrfs-debug` since the original tool; it put `-vv` on
  `btrfs send` and `btrfs receive`, whose output then went to DEVNULL, so the
  option did nothing anyone could see. The config-driven commands did not have
  it at all: nine of them hard-coded it off. The stderr drain now logs each
  line as it arrives, prefixed with the process that printed it (`btrfs
  receive: At subvol ...`), the option implies `--debug` because that is the
  level the lines are logged at, one helper answers every command, and a
  non-boolean value in the configuration is refused at load. The `ssh://`
  direct path, which builds its own local send and remote receive, carries
  `-vv` on both and drains the remote receive's lines as they come back over
  ssh; it had ignored the option entirely. Lines are logged on their own
  thread so a slow console cannot slow the transfer, and every transfer waits
  for its queued lines before it returns, so none are lost at exit.
- **Every transfer records a verdict on what the receive left.** After
  `btrfs receive` exits 0 the engine had nothing more to say: exit 0 was the
  whole verdict, and a subvolume under the right name that was not the
  received copy counted as a backup. The executor now records one of three
  verdicts, in the shape `verify` already uses: `ok`, when the copy's
  received_uuid is the identity the stream carried (so a copy of a copy is
  judged against the original, not the middle hop); `invalid`, when the
  artifact provably is not that copy -- not a subvolume, no received_uuid, or
  a different one -- in which case the transfer fails and the artifact is
  removed under the same authorship rule as a partial, on local and on remote
  btrfs destinations; and `unverifiable`, when the identity could not be read,
  in which case the data is kept, the transfer counts, and the log says what
  was not confirmed. A verdict that cannot be computed at all is unverifiable
  too: the data has landed, and a post-check must never be able to turn that
  into a failure. Raw destinations are judged by the endpoint's own structural
  check on the committed stream, which carries the sealed sha256; nothing is
  re-hashed. The identity is read through one probe that the listing uses as
  well, so the verdict and the planner cannot disagree about what a subvolume
  is; that probe consults the subvolume's inode and not the mount-table walk,
  because a check that can be wrong about the environment must not be able to
  condemn a copy.
- Every source endpoint answers `required_parent_of`, and the planner's
  `only=` accepts a selection and a `source_endpoint` to expand it through.
  The backup run's contract is unchanged: without a source endpoint the
  selection is planned as given.

### Fixed

- **A failed send or receive now reports what btrfs said, not only how it
  exited.** The local `btrfs send` and `btrfs receive` -- and by inheritance
  the `ssh://` receive, and the remote send -- sent stderr to DEVNULL, so a
  restore from a corrupt stream reported "btrfs send/receive failed with
  return codes: [-13, 1]" and nothing else, while "ERROR: crc32 mismatch in
  command" had been printed and discarded. Every send and receive an endpoint
  starts now has its stderr drained on a thread as it is written, with the
  last 64 KiB kept for the report and the pipe closed at EOF. The drain is
  what makes a pipe safe: `--btrfs-debug` puts `-vv` on both commands, one
  line per file operation, and a pipe read only after exit would fill, stop
  the child, and read as a stall (verified: 30,000 files under `-vv`, local
  and over ssh, complete without one). The transfer engine also hands the
  receive it starts back to the failure report, which had been given None.
  Raw transfers no longer leave a stderr pipe open until garbage collection.
- **An endpoint that refuses to send fails that transfer, not the run.** A raw
  store whose stream fails its sealed sha256, a decompressor that is not
  installed, a remote sudo with no password to give: each raised out of the
  executor, past the per-snapshot handling where pins are released and
  partials cleaned, and aborted everything after it with the pin still held.
  It is now one failed entry.
- The post-receive verdict on a raw SOURCE probed `DESTINATION/<name>.btrfs.zst`
  -- the stream file's name -- found nothing, and would have called a correct
  restore invalid and deleted it. A raw snapshot now says what its stream is
  received as.
- **A refused lock never reported an empty reason again.** Four sites logged
  why and then raised an exception carrying nothing, so a summary that quotes
  the exception -- "Transfer to X failed: " -- ended at the colon. Every
  `AbortError` now carries its reason, and a scan test refuses a bare raise.
  The case that exposed it: a transfer onward from an `ssh://` mirror. An
  `ssh://` target keeps its persistent locks in a directory of the same name a
  local endpoint uses for its lock file, so a local endpoint over that mirror
  found a directory and refused with nothing said. It no longer refuses: see
  "One lock store per location" below.
- **One lock store per location.** An `ssh://` target keeps its persistent
  locks -- the pins a restore holds, the locks a receive holds -- in a
  directory named `.btrfs-backup-ng.locks` under the target; a local endpoint
  keeps a JSON file of the same name. A local endpoint over a location that
  carries the directory (a transfer onward from an `ssh://` mirror, a prune of
  it on the host itself, `restore --status` against it) now uses that store:
  the same scripts the `ssh://` endpoint runs on the remote, run locally. A
  pin a restore takes over `ssh://` is honoured by a local prune; a pin a
  local run takes at such a location is visible to an `ssh://` prune; the
  store is consulted again at delete time; an unanswerable store deletes
  nothing. A pin in the directory store lives as long as the process that
  took it, as an `ssh://` endpoint's pins always have (a pin in the lock file
  survives across runs). A location without the directory keeps its lock
  file exactly as before; nothing is renamed or migrated, and the store is
  recognised only under the default lock file name. Renaming either store
  was rejected because a local prune with an empty lock set would have
  deleted what a remote restore holds. This covers btrfs endpoints; a local
  `raw://` endpoint still keeps its locks in memory only.
- **The transfer size estimate is asked of the endpoint that holds the
  snapshot.** It ran the local measurement whatever the source, so a transfer
  from an `ssh://` source measured nothing and warned "Could not estimate
  transfer size for space check" on every run. The `ssh://` endpoint now
  measures on the remote host with `btrfs filesystem du -s --raw`, whose
  Total is what a full stream carries; the local endpoint keeps the same
  measurement it always made. An incremental send is deliberately not sized
  -- the delta is not knowable in advance -- and says so instead of being
  reported as a failed estimate. The size parser matched the unit `B` before
  `KiB`/`MiB`/`GiB` and so returned nothing for any binary unit; it parses
  them now.
- **The `restore` man page said `--overwrite` overwrites.** The option was
  withdrawn in 0.9.6 and the CLI help has said so since; the man page kept the
  original sentence. It now matches the CLI, and a test pins the help text,
  the man page and the README's options table to each other for every option
  whose truth is "does not do what its name says".
- The README gave `-vv` as the debug level. It is the same as `-v`; the debug
  level is `--debug`. The restore documentation listed six compression methods
  where `--compress` accepts nine.

## [0.9.8] - 2026-09-21

### Fixed

- **The remaining ways a backup location could be created are closed, on
  every layer and every entry point**
  ([#102](https://github.com/berrym/btrfs-backup-ng/pull/102)). 0.9.7 stopped
  the local endpoints from creating a target, a source or an absolute
  `snapshot_dir`, and said the class was closed. It was not: ten more sites
  were live in every other layer, each reproduced on real btrfs -- one of them
  only by a real cross-machine transfer -- before it was fixed:

  - The listing created the path it was asked to enumerate. A drive that
    unmounted mid-run had its mount point rebuilt on the root filesystem by
    the next read, the pool was reported empty, and the planner scheduled full
    re-sends into the directory the read had just invented. A backup
    destination that cannot be enumerated is now refused as exactly that,
    never presented as empty.
  - `ssh://` ran `mkdir -p` on the remote at the moment of first transfer
    ("Destination path doesn't exist, creating it"), and `raw+ssh://`
    created its target outright -- its writability probe itself began with
    `mkdir -p`, so even asking whether the target was writable invented it.
  - The transfer engine's `_ensure_destination_exists` rebuilt whatever the
    endpoint's `prepare()` had just refused, one layer above every endpoint
    audit, behind a name that reads as a check. A green unit suite, exact
    mutation kills and a green loopback suite all agreed the class was
    closed; a real transfer to a real host created the directory, transferred
    into it, and exited 0.
  - The remote lock scripts ran `mkdir -p` on the full lock-tree path, so
    acquiring a lock against an unmounted destination rebuilt the mount
    point. The lock tree is now created only below an existing target.
  - `run` and `snapshot` created `<volume path>/.snapshots` *before* looking at
    the volume, so a volume whose path was not there (an unmounted data disk, a
    typo in `path`) had its snapshot tree built on the root filesystem, and from
    then on the source existed as a plain directory for every later check.
  - `Endpoint.snapshot()` created an absolute snapshot folder wherever it
    pointed, on any API call and from legacy mode.
  - The `.btrfs-backup-ng` tree under a target was created with `parents=True`,
    which would rebuild a target that vanished between the check and the mkdir.
  - Legacy mode (`btrfs-backup-ng SOURCE DEST`) built its snapshot tree before
    looking at the source, and built an absolute `-f/--snapshot-folder`
    wherever it pointed, exit 0.
  - Legacy mode reported every refusal as "Process aborted by user or error"
    and dropped the message that said why.

  The rule is now stated by what a path is: a backup location (a source, a
  target, an absolute snapshot base, however it was given) must exist and is
  never created; an output location (the restore destination,
  `verify --temp-dir`, a written config, completion or man-page file) is
  created; the program's own state is created; and anything below a location
  that exists is created one component at a time through one primitive that
  has no `parents` mode at all, so a base that is missing or vanishes mid-run
  is refused rather than rebuilt.

- **A snapper backup to a btrfs target failed in 0.9.7** with
  "Destination `<target>/.snapshots/<n>.incoming` does not exist". The receive
  slot had only ever existed as a side effect of the creation sites 0.9.7
  removed. The snapper flow now creates its own slot, below a target that must
  exist, and the target is checked before the slot lock is taken.

- **Legacy mode's `-f/--snapshot-folder` had no effect on placement.** It
  computed a directory and created it, but never told the endpoint, so every
  legacy-mode snapshot went to `<source>/.snapshots` whatever the option said.
  The option is now honoured.

- **A retention bucket count of `true` kept one snapshot, not seven.** The
  five time buckets (`hourly` … `yearly`) were read with no check while `min`
  and `keep` were validated; `daily = true` loaded clean, counted as 1, and a
  policy meant to keep seven kept one -- measured over eleven snapshots, six
  the policy said to keep were deleted. A string crashed mid-prune; a negative
  silently disabled the tier. Each bucket now takes the rule `keep` already
  had: a non-negative integer, with a boolean rejected by name, refused when
  the config loads.

- **`estimate` predicted the wrong directory under an absolute
  `snapshot_dir`.** It joined `source / snapshot_dir` by hand, which resolves
  to the absolute right operand, so it enumerated the base while the transfer
  reads `<base>/<source name>`: `list` showed two snapshots, `estimate`
  reported zero. All seven commands that resolve a snapshot directory now go
  through the one helper, and the four that carried inline copies gain its
  diagnosis when the base is missing.

- **`prune` and `snapshot` dropped configuration warnings from the log file.**
  Both logged them before installing the log file named by that same config,
  so under cron or a timer -- where the console goes nowhere -- a collected
  warning vanished. `run` and `transfer` had been fixed; these two were missed
  because the test that guarded the ordering compared character offsets in
  source text and was parametrised over exactly the two modules already fixed.
  It is replaced by a test that drives each command as a subprocess and reads
  the warning back from the file.

- **A configuration file that is not UTF-8 produced a traceback** instead of
  a configuration error; it is now a `ConfigError` naming the file. A
  non-string `gpg_recipient` died mid-backup while building the gpg command;
  it is refused at load like every other encryption key. `doctor` blessed a
  valid configuration with every volume disabled ("3 passed, 0 warnings") --
  a machine that performs no backups while doctor says all clear; it now
  warns and names the remedy. Configuration writers state `encoding="utf-8"`
  at every site, so a file written on one host reads on another whatever the
  locale.

### Changed

- **Legacy mode no longer describes an `ssh://` source it cannot use.** The
  help text dated from the original btrfs-backup, whose remote sources were
  built on sshfs; nothing of that exists here, and the form was never
  dispatched -- it fell through to the subcommand parser and was rejected as
  "invalid choice" with every subcommand listed. The source help now says a
  source is a local path, and an `ssh://` first argument is refused with the
  reason and where `ssh://` is accepted. The feature is tracked in
  [#108](https://github.com/berrym/btrfs-backup-ng/issues/108).
- **Legacy mode's default snapshot folder is `.snapshots` inside the source**
  -- what has in fact happened on every run, and what the config-driven
  commands do -- so a run that never passed `-f` sees no change. A run that
  did pass `-f`, and whose chain is therefore in `<source>/.snapshots` while
  the named folder is empty, is **refused** rather than started as a new
  chain, because the next transfer to every destination would be a full send.
  The refusal lists the three remedies: move the chain into the folder (same
  filesystem), pass `-f <source>/.snapshots` to keep it where it is, or add
  the new `--accept-full-send` flag, which is needed at most once.
- **Legacy mode's absolute `-f/--snapshot-folder` must exist**, like an
  absolute `snapshot_dir` and like the legacy destination already did in 0.9.7.
  A relative folder is created under the source.
- **`Endpoint.snapshot()` no longer creates an absolute `snapshot_folder`**;
  a relative one is created under the source, which must exist.

### Added

- **A snapshot's name is a remembered fact, and a collision is absorbed with
  the `_N` counter instead of refused.** A snapshot regenerated its name on
  every call from its parsed timestamp, so a listing could name an entry that
  is not on disk (strptime accepts `2026-9-8`, strftime writes `2026-09-08`),
  and prune, lock and verify by that path; two snapshots sharing a timestamp
  compared equal whatever their names. The name is now set once, from what is
  on disk or at creation, and identity is the name. A second snapshot whose
  name collides -- the second of the day under a coarse `timestamp_format`,
  the repeated hour of a daylight-saving fall-back, a scheduler double-fire --
  was refused with advice to wait a second, which under a coarse format could
  never work. It now takes the lowest free `_N`, btrbk's own collision
  counter, allocated inside the creation lock; the diagnosis that remains is
  judged by what the configured format actually renders at one second, one
  minute, one hour and one day apart, not by scanning the format string.

- **Foreign snapshot names are listed instead of hidden.** Anything whose
  name did not parse was skipped silently, so a btrbk pool full of `_N`
  names, or any subvolume named by another tool, listed as empty while
  holding restorable data. A prefix-matching subvolume whose name yields no
  timestamp is now listed, restorable and reported; a plain file or directory
  is still skipped. A trailing `_N` is stripped when deriving a timestamp, so
  migrated btrbk pools enter retention buckets. A snapshot with no derivable
  timestamp takes part in nothing that needs an age -- never a parent, never
  counted, never deleted by count -- and each exclusion is logged.

- **The acceptance matrix's restore proof can fail.** Seven hardware cells
  byte-verified restored data and could not fail on the defects that matter:
  the restore's return code was discarded, the incremental run's return code
  was recorded and asserted nowhere, and every cell compared a file identical
  in every snapshot of the chain. A restore that delivered the parent and
  dropped the increment passed the whole matrix. Every cell now asserts every
  return code and that the increment's own bytes were restored, and the two
  empty-prefix cells own their destinations. With that, incremental restore
  is proven on local btrfs, `ssh://`, `raw://`, `raw+ssh://` and a macOS raw
  target.

- **The rule is structural, not a list of known sites.** A test walks the
  package's syntax tree for every way a directory can be created -- `mkdir`,
  `makedirs`, `mkdtemp`, the privileged helpers, and any string containing
  `mkdir` (error text included, registered as such) -- and requires each site
  to be registered with a category its layer allows. The layers that only see
  backup locations may create only below a verified base; only the command
  line and the restore and verify engines may create an output location. An
  unregistered site, a stale entry, a `parents=True` in a below-the-base site,
  or an unguarded remote `mkdir -p` fails the suite.
- **The rule is documented** in the README, `docs/CLI-REFERENCE.md`, and the
  `btrfs-backup-ng(1)` `PATHS` section with pointers from `run`, `snapshot`,
  `transfer`, `restore`, `verify` and `snapper`.
- **A snapper acceptance cell in tier3**, local btrfs and `ssh://`, proving the
  slot is published with a Received UUID, the increment's bytes land, and a
  missing target is refused without being created.

## [0.9.7] - 2026-09-19

### Added

- **A target can be declared `optional`** — a drive connected once a month, or a
  host that is not always up, is expected to be absent. Without a way to say so
  the only choices were a run that reports failure most of the time, or no mount
  check at all.

  ```toml
  [[volumes.targets]]
  path = "/mnt/monthly-archive"
  require_mount = "/mnt/monthly-archive"
  optional = true
  ```

  A target that cannot be prepared is reported and skipped rather than failing
  the run, in `run`, `transfer` and `prune` alike. It also releases source
  retention: the source stops pruning while a *required* target is missing,
  because that target is still owed those snapshots, and an optional target is by
  definition not one the run waits for. This applies to preparing a target, not
  to a transfer that started and then failed. Targets are required unless they
  say otherwise.

- **Retention can differ between the source and each target, and can be a count**
  ([#103](https://github.com/berrym/btrfs-backup-ng/issues/103)) — there was one
  policy per volume, applied identically to the source and every target, so
  "keep many recent snapshots on the machine but the long tail on the backup
  drive" could not be expressed, and two targets could not differ from each
  other.

  ```toml
  [volumes.source_retention]     # this volume's source snapshots only
  min = "6h"
  hourly = 48

  [[volumes.targets]]
  path = "/mnt/archive"

  [volumes.targets.retention]    # this one target only
  keep = 30                      # at least the 30 most recent
  ```

  A target uses its own policy, else the volume's, else the global one; the
  source uses `source_retention`, else the volume's, else global. A config that
  sets none of the new keys resolves to the same policy everywhere, exactly as
  before.

  `keep = N` is count-based retention, and it replaces the time buckets
  (`hourly` through `yearly`) for that scope rather than combining with them — a
  count is neither obviously a floor nor a ceiling, and guessing wrong either
  wastes space or deletes history. Setting both is reported as a warning naming
  which keys are ignored. `min` is not a bucket and still applies: it is a floor,
  floors compose, and ignoring it would let a documented safety setting sit in
  the config doing nothing. So `keep = N` means "at least N"; use `min = "0s"`
  for the count alone. This is
  not a new idea: the original btrfs-backup had `--num-snapshots` and
  `--num-backups`, separately for source and destination, and the subcommand CLI
  dropped them without replacement. Those flags still work in legacy mode.

  Snapshots whose timestamp cannot be read are kept regardless of policy, as
  before, and locked snapshots are never deleted — so a `keep = 30` scope can
  legitimately hold more than 30 while transfers are pending.

- **`require_mount` accepts the mount point the target lives under** — reported
  in [#100](https://github.com/berrym/btrfs-backup-ng/issues/100). Backing up
  several machines or volumes into one drive means targets like
  `/mnt/backup/box1` while the drive is mounted at `/mnt/backup`. The check
  compared the target against each mount point for equality, so only the mount
  point itself ever passed and a subdirectory never could — leaving no way to
  protect exactly the setup that needs it most.

  ```toml
  [[volumes.targets]]
  path = "/mnt/backup/box1"
  require_mount = "/mnt/backup"
  ```

  `require_mount = true` is unchanged and still requires the target itself to be
  a mount point. The named path must be mounted **and** the target must live
  under it: naming a drive the target is not written to would confirm a mounted
  filesystem while the backup went elsewhere, so that combination is refused
  rather than passed. Invalid values (empty string, relative path, wrong type)
  fail when the config is loaded rather than part-way through a backup.

  The `config init` template, both shipped example configs, and the interactive
  wizard all produced `require_mount = true` for subdirectory targets — configs
  that abort even with the drive correctly connected. The wizard now names the
  mount point instead, and the examples and template were corrected.

### Changed

- **A configured path is no longer created for you.** A target on an external
  disk may or may not be present depending on whether that disk is mounted, and
  the path was created unconditionally — so with the disk absent the mount-point
  tree was built on the ROOT filesystem and the backup written there, invisible
  once the real disk came back and charged against the wrong filesystem's free
  space. `require_mount` does not cover this: it only works where the configured
  path IS the mount point, because that one always exists, and it is off by
  default. Local and `raw://` targets, and a source, must now exist; the failure
  names the likely cause. Directories BELOW an existing configured path are
  still created, so nothing changes for a configuration whose paths are there
  ([#102](https://github.com/berrym/btrfs-backup-ng/pull/102)).

- **An absolute `snapshot_dir` must exist before snapshots are written into it.**
  The absolute form is how snapshots are moved off the root filesystem onto a
  bigger disk. It was created with its parents, so an unmounted disk put the
  directory on root — and the snapshots then SUCCEEDED there, because a btrfs
  snapshot only needs to share a filesystem with its source, which on a btrfs
  root it does. The snapshots an operator moved away from root were silently
  put back, with every command reporting success. The per-source directory below
  the configured base is still created, and a relative `snapshot_dir` is
  unaffected.

- **`raw list`, `raw verify` and `raw backfill-metadata` now fail on a target
  they cannot read.** A missing target produced a warning on stderr and then
  "0 snapshots" with exit 0. A warning beside a zero exit is still a clean empty
  report to a timer unit or a script reading the status.

- **`config import -o` and `config init -o` refuse to replace an existing file.**
  `config import` had no existence check at all, and `config init` had one only
  when running interactively, so any non-interactive invocation silently
  replaced the file. What is replaced is the statement of which subvolumes
  matter and how long their history is kept. Pass `--force` to overwrite; the
  interactive prompt is unchanged.

- **A retention `min` that cannot be used is rejected when the config loads.**
  Values like `3000y`, `999999999d` and `100000000w` were accepted by the loader
  and then failed inside the prune path, reporting an internal-sounding
  "year -974 is out of range". The boundary check tested a different function
  from the one the engine runs; it now validates through the engine's own, and
  names the value.

- **`doctor` exits 1 when the configuration it loaded produced warnings.** The
  warnings were collected, logged, and then dropped, so an empty configuration
  reported "4 passed, 0 warnings" and exit 0 — for a file the loader had
  described as having no volumes at all.

- **`run` now transfers what a destination is MISSING, not only the snapshot it
  just created.** A target that missed a run — a drive that was unplugged, a
  host that was down, a transfer that failed — stayed behind for ever, because
  every later run offered it only the newest snapshot. Nothing went back for the
  gap and nothing said so. `transfer` has always caught up, and so have snapper
  sources, so `run` disagreed with the rest of the tool and with itself.

  **Before upgrading, know this:** a first run against a *new* target now sends
  the source's whole history rather than one snapshot. Measured with six
  snapshots of history against an empty destination, 7 transferred where 0.9.6
  sent 1. That is correct — the destination holds none of them — but on an
  established source it is a long first run.

  `--newest-only` restores the previous behaviour.

  ```sh
  btrfs-backup-ng run --newest-only
  ```

- **`ssh_sudo` on a `raw://`/`raw+ssh://` target now means "elevate only where
  elevation is needed".** A raw target stores plain files and runs no btrfs
  command, so setting `ssh_sudo` used to make a valid configuration fail against
  the very sudoers policy this project's README documents (`NOPASSWD:
  /usr/bin/btrfs`), which refuses `mkdir`, `find`, `cat`, `stat`, `mv` and `rm`.
  The destination is now probed once as the login user, and when it is usable no
  file operation elevates. A destination the user genuinely cannot write — a
  root-owned directory — still elevates exactly as before, so nothing an
  operator could previously do has been taken away.

- **The compressed `ssh://` receive no longer needs permission to run a shell as
  root.** It ran `sudo -S sh -c '<decompress> | btrfs receive'`, which asks
  sudoers for `sh`; a host configured with the documented btrfs-only policy
  refused the backup outright. `sudo` is now scoped to the `btrfs` binary on
  every path. Verified against six sudoers policies on hosts whose `/bin/sh` is
  bash, dash and busybox ash.

- **A transfer that stops making progress is now given up on.** Once the local
  `btrfs send` finishes, the remote is still applying the stream and no bytes
  move on this side, so the stall check is deliberately disarmed. That tail was
  documented as covered by the wall clock, but `transfer_timeout` defaults to
  `0` — meaning *no* wall clock — so a remote wedged mid-apply hung the run for
  ever. The tail now falls back to a generous 24-hour ceiling, logged when it
  takes effect, and the failure names the limit as this tool's own rather than
  leaving an operator hunting an ssh timeout. Set `transfer_timeout` for a
  tighter deadline. The `ssh_sudo` pipeline, which had no bound of any kind, is
  bounded too.

- **The legacy CLI exits non-zero when its retention fails.** It discarded the
  deletion result and logged the failure at debug, so a prune that removed
  nothing — an unreadable lock file, a busy target, every delete failing — was
  indistinguishable from a clean one and the run still exited 0 while the target
  filled up. This matches the `run` command, which already refused to report
  success for skipped retention.

- **Retention scopes inherit key by key instead of replacing the whole policy** —
  a narrower scope now overrides only the keys it actually writes and inherits
  the rest, resolving global to volume to source or target.

  ```toml
  [global.retention]
  min = "2d"
  daily = 14
  monthly = 6

  [volumes.retention]
  daily = 7        # min = "2d" and monthly = 6 still apply
  ```

  Previously a scope replaced its parent outright, and any key it did not name
  fell back to the built-in defaults rather than to the parent's value, so the
  block above silently became `min = "1d"` with `monthly = 12`. A
  `RetentionConfig` built in code still replaces wholesale: it states a complete
  policy deliberately, and only the loader knows which keys a file named. A
  config that sets no scoped keys resolves exactly as before.

- **A degenerate retention policy now fails the endpoint it applies to, not the
  whole volume** — a consequence of resolving retention per scope. A config whose
  volume policy is degenerate but whose `source_retention` and per-target
  policies are healthy used to fail wholesale and now prunes normally; a config
  whose volume policy is healthy but which sets a degenerate policy on one target
  used to exit 0 and now exits 1 for that target. Both verdicts are more
  accurate, but a scheduled `prune` that was green can start reporting a failure.

- **`require_mount` values that are not quite right now warn instead of stopping
  the whole config from loading** — a quoted `"true"`, a number, a relative path,
  or a mount point the target does not live under all load, with a warning naming
  the value and what it was read as. The mount check itself still refuses an
  unusable value, per target, when a backup runs; a configuration error would
  have stopped `list`, `status` and `doctor` as well as `run`, for values that
  worked on 0.9.6 and were never unsafe.

  Two values still fail loudly, because coercing them would be a guess with a
  dangerous wrong answer: an empty string, which reads as false and so turns the
  check off without saying so — usually a variable that expanded to nothing — and
  a type with no interpretation, such as a list.

  A configuration that can never run is now named when the config is read rather
  than only at backup time: a target that is not inside the mount point it names,
  or a mount point that resolves to `/`, is reported by `config validate`.

### Fixed

- **The shell completions and man pages had fallen behind the CLI** — 24 flags
  had no entry in their man page and 89 flag/shell combinations were offered by
  no completion at all, `--newest-only` among them: the flag restoring the
  previous `run` behaviour was the hardest one to discover. The man pages ship
  inside the wheel, so this reached users as authoritative documentation of a
  tool that behaved differently.

  The completions are now generated from the argument parser and a test
  regenerates and compares them, so they cannot drift again. Value suggestions
  come from the project's own tables — compression methods from the compression
  table rather than a copied list that had already fallen out of step. Man pages
  stay hand-written, because their prose says things an argparse help string
  cannot, but a test now requires every flag to appear in its page.


- **A `timestamp_format` containing `%z` broke retention and snapshot naming.**
  `strptime` returns an aware datetime for `%z` while every comparison in
  retention is against a naive `datetime.now()`, so pruning died with an
  uncaught `TypeError` — in a destructive path, on a documented option that
  `config import` emits for btrbk's `long-iso`. Separately, a snapshot's name
  was rendered through a round trip that dropped the UTC offset, so the tool
  could not parse the names it had just written.

- **An ssh host reached a shell and ssh's own option parser unchecked.** A
  hostname is now validated where each endpoint stores it, and quoted at the
  one site that builds a shell string. A host beginning with `-` is read by ssh
  as an option, `-oProxyCommand=` among them, no matter how it is quoted.

- **`restore` ignored `-c`.** It resolved `timestamp_format` by searching the
  default locations rather than the configuration it was given, so a pool under
  a custom format was reported as empty with advice naming the wrong prefix.

- **`config import` wrote configurations it could not read back.** Values were
  interpolated straight into TOML, so a path containing a quote produced an
  unparseable file, and — worse — a path containing a backslash produced a
  valid one that loaded as a DIFFERENT directory: `/mnt/a\backup` became
  `/mnt/a\x08ackup`, because TOML reads `\b` as a backspace. Both write paths
  now verify the result loads before saving, and print the conversion instead
  of reporting a successful write of a file that does not work.

- **A btrbk path containing a space was truncated at the space.** btrbk reads a
  directive's value as the rest of the line, verbatim; this importer took only
  the first token, so `volume /mnt/sp ace` converted to `/mnt/sp` — a
  configuration naming a directory the operator never wrote. Internal spacing,
  tabs, surrounding quotes and mid-line comments now match btrbk 0.32.7 exactly.
- `raw+ssh://` asked the **local** filesystem about a **remote** target:
  `preflight_send` checked for the stream locally, so a restore from a raw+ssh
  backup failed every time — or, where both hosts use the same path, passed
  against the wrong file — and the pre-transfer space check measured the machine
  being backed up rather than the one receiving.
- A `raw+ssh` publish could be interrupted or collide: the rename-and-sidecar
  window took no lock, and the `.part` name was built from the local pid, so two
  hosts backing up to one target could overwrite each other.
- `prune` reported success for deletions that never happened. Every delete path
  returned `None` and none of them raised, so an unreadable lock file, a locked
  snapshot, a busy raw target, a refused remote sudo and a plain `btrfs
  subvolume delete` failure all counted as pruned: a pass that removed nothing
  reported "Deleted N snapshot(s)" and exited 0. Deletion now returns what it
  actually did, and `prune` reports and exits from that.
- A retention lock on a raw target pinned nothing — a prune deleted the stream a
  restore was reading — and on the count-based path a locked stream was paid for
  out of the number of backups asked for, leaving one usable where two were
  requested.
- `--convert-rw` and `--sync` were accepted and ignored.
- Cleanup deleted things it had not created. A failed transfer removed
  `{dest}/{name}` on the sole evidence that the path existed, so a pre-existing
  subvolume of the same name was destroyed; `restore --cleanup` treated any
  empty subvolume as debris, which is what an operator's own `btrfs subvolume
  create` looks like. Both now require positive evidence of authorship.
- `transfer_timeout = 0` means "no limit", but it was passed to a poll that read
  it as "zero seconds", so every transfer could fail instantly.
- Notification email could hang indefinitely: the SMTP connection had no timeout.
- A raw snapshot's timestamp lost its timezone, so its fields described the
  wrong moment.
- A run reported how many snapshots it *planned* to move rather than how many it
  delivered, and "3 of 5 delivered, 2 failed" logged the same as "nothing moved".
- SSH readiness was cached for five minutes, so "connectivity and filesystem
  readiness" passed for a host that had gone down.
- `doctor` reported OK for checks that did not run, and said a configuration was
  valid when it contained no usable volumes.
- `restore` overrode an explicitly empty `snapshot_prefix`, which is a supported
  choice, by inferring one from the names it found.
- A transfer could deadlock: the parent kept a pipe open after handing it to a
  child, so the pipeline never saw EOF. All pipeline construction now goes
  through one builder.
- A raw sidecar whose stream had been deleted was listed as a restorable backup.
- `list`, `status`, `config validate`, `raw` and `install` exited 0 for the very
  state they exist to detect — an unreadable source, an empty target, a config
  with no volumes, a skipped install step.
- A newly created snapshot was registered once per command rather than once.
- `skip_remote_lock` was documented and honoured by the endpoint but silently
  dropped by the config parser, so setting it did nothing — and it is the option
  a read-only destination needs.
- `--remove-locks` was accepted and did nothing at all.
- `estimate --check-space` skipped the check while announcing "No data to
  transfer" when it simply could not measure the snapshots.
- `prune` sent a "success" notification for a prune whose own exit code reported
  failure.

- **`prune` ignored the per-scope retention keys and deleted what `run` keeps** —
  the resolution added for `source_retention` and per-target `retention` landed
  on the run pipeline only. The standalone `prune` command, the snapper prune
  phase and `run --dry-run` each still resolved one policy per volume and applied
  it to the source and to every target. On a config with
  `[volumes.source_retention] keep = 8` and a target `keep = 2`, `run` kept 8 and
  2 while `prune` fell back to the global policy and deleted from both, silently,
  exiting 0 and logging a policy line that never mentioned the count.

- **`prune` performed no `require_mount` check** — the only command without one,
  so it would operate inside the empty mount-point directory of a drive that is
  not connected: reporting the real backups as gone and, under a count-based
  policy, deleting whatever an earlier unguarded run had written to the root
  filesystem there.

- **A missing snapshot directory made `prune` skip that volume's targets** — the
  source was skipped with a `continue` that left the loop, so a volume whose
  snapshot directory had been removed never had its backups pruned again, while
  `prune` reported success.

- **The source was pruned even when a target never received its snapshots** —
  `run` prunes the source after transferring, on the grounds that lock reconcile
  holds any snapshot a failed transfer still needs. A target refused before
  transfer, by `require_mount` or any other failure to prepare, never reaches the
  code that takes those locks, so the snapshots it was owed were held by nothing
  and were deleted to satisfy retention. If *every* target was refused the run
  returned before pruning, so a partial failure pruned where a total failure did
  not. The source is now pruned only when every target succeeded.

- **The completion notification miscounted what happened** — `snapshots_created`
  was the number of fully-successful volumes, so a volume that created a snapshot
  and delivered it to one target while another failed reported zero snapshots
  created. And a single-volume run reported `failure` rather than `partial`
  whenever anything failed, even with a backup successfully delivered, which
  reads identically to a run that achieved nothing.

- **`raw list` reported backups that do not exist** — any filename containing
  `.btrfs` was inferred as a stream, so a foreign sidecar such as btrbk's
  `<stream>.info` was listed as a second snapshot, offered for restore and
  counted by retention. A file is now recognised only when everything after
  `.btrfs` is a suffix this tool writes, and that rule is applied at all four
  sites that enumerate streams. The sidecar backfill scan mattered most: it would
  have written a `.meta` for the foreign file, making the phantom authoritative.

- **`--skip-remote-lock` did nothing on a `raw+ssh://` target** —
  `RawEndpoint.set_lock` reads the value, but only `SSHEndpoint` ever stored it,
  so the abort whose own message recommends the flag could not be relaxed on that
  transport.

- **`RawEndpoint.correspondents_of` could raise despite documenting that it never
  does** — a listing entry without a usable name reached an unguarded
  `get_name()`, in a method three call sites rely on.

- **`log_file` recorded only a fraction of the run while looking complete** —
  the shared logger is a standalone `logging.Logger("btrfs-backup-ng")` named
  with hyphens, while 36 modules across `cli/` and `core/` log through
  `logging.getLogger(__name__)` under `btrfs_backup_ng` with underscores. Those
  are unrelated logger trees, so a file handler attached only to the former never
  saw a single line from `run`, `transfer`, `restore`, `operations` or any other
  module that logs that way. An operator reading the log after a failure was
  missing most of what happened. Config warnings were missing for a second
  reason: they were emitted before the handler from that same config was
  installed. Both are fixed, and enabling file logging no longer changes console
  verbosity for the rest of the process.


- **Planning a transfer re-listed the destination once per snapshot**
  ([#106](https://github.com/berrym/btrfs-backup-ng/issues/106)) — deciding which
  snapshots were already at the destination asked the endpoint about each one
  individually, and each question triggered a fresh listing. On an `ssh://`
  destination that is a remote `btrfs subvolume list` per source snapshot, so a
  44-snapshot source spent over two minutes deciding what to send before sending
  anything, logging "Found 44 remote snapshots" once per snapshot. The listing is
  now taken once. Local and `raw://` destinations were unaffected in practice
  because their listings are cached; `SSHEndpoint` is the only endpoint that does
  not cache.


- **A target that failed to prepare was not counted, so the run could report
  success** — `_backup_volume` prepared each destination in a loop, and a failure
  there was logged and recorded in the error list, but the success verdict was
  computed from a variable declared below that loop and never saw it, and the
  failure counter was untouched. A volume with more than one target, where one
  failed and another transferred, therefore exited 0 and sent a "success"
  notification, with the failure visible only as a log line. Single-target
  volumes were unaffected, which is why this went unnoticed.

  This covers every reason a destination can fail to prepare, including
  `require_mount`: the mount check could correctly detect that an external drive
  was absent, refuse the target, and the run would still report that the backup
  had worked. The snapper path already accounted for this correctly; only the
  native path did not.

- **Mount points containing spaces were invisible, breaking the common desktop
  layout** — the kernel escapes space, tab, newline and backslash in every path
  field of `/proc/mounts` (`\040`, `\011`, `\012`, `\134`), and four separate
  parsers compared the raw field against a real path. udisks2 mounts removable
  drives at `/run/media/<user>/<volume label>`, and labels routinely contain
  spaces, so on a systemd desktop the single most common external-drive layout
  could not be matched at all: `require_mount` could never be satisfied, and
  `is_btrfs` reported a btrfs drive as not-btrfs purely because of its label.
  One decoder now serves every reader of the mount table.

- **`require_mount` pointed at a memory-backed filesystem is refused** — `/run`
  is `tmpfs` and always mounted, and udisks2 mounts drives beneath it, so
  `require_mount = "/run"` confirmed a filesystem that is present exactly when
  the drive is absent, and the backup was written into RAM. The containment
  check cannot catch this, because the target genuinely is under `/run`.

- **`require_mount` was silently ignored for `raw://` targets during `run`** —
  the check that exists to stop a backup landing on the root filesystem when an
  external drive is not mounted. `run` carried two inline copies of the mount
  check that decided whether a target was local by testing the path with
  `startswith(("ssh://", "raw://", "raw+ssh://"))`, which put `raw://` on the
  exempt list. So `require_mount = true` on an unmounted `raw:///mnt/usb/...`
  target was skipped entirely, the backup was written to the root filesystem,
  and the run reported success — while `transfer`, which used a different
  implementation, refused the same target correctly.

  All three call sites now share one scheme-aware check. Behaviour for local
  and remote targets is unchanged; `raw://` targets are now checked, which is
  what `require_mount` was always documented to do.

## [0.9.6] - 2026-08-25

### Fixed

- **Re-running an interrupted restore no longer fails on the snapshot it should
  have skipped** — the known issue shipped in 0.9.5. Restore works out the prefix
  a location uses when you did not pass `--prefix`, but only the source learned
  it; the destination was still read under the empty prefix it was built with, so
  a snapshot sitting right there was invisible and got re-sent onto its own name
  (`creating subvolume ... failed: File exists`). Both sides are now read under
  the same prefix.

- **Incremental restore from a `raw://` or `raw+ssh://` backup silently became a
  full transfer** — raw snapshots do not record a prefix, so a comparison that
  demanded an exact match discarded every one of them and no incremental parent
  was ever found. Restores still succeeded, just by sending everything. Where
  neither side declares a prefix, the names are asked instead, using the same
  split every listing already uses.

- **`restore --interactive` and `restore --status` disagreed with `restore
  --list` about the same location** — `--interactive` answered "No snapshots
  available" and the restore then exited 0 having restored nothing, for a
  location the same command without `-i` restores fine; `--status` reported
  "Available snapshots: 0" for a location `--list` shows as full. All three now
  go through one lister and each says which prefix it used.

- **Asking for a snapshot that is already at the destination said nothing
  useful** — it reported "No snapshots need to be restored", the same sentence
  used when nothing matched and when the location was empty. It now names what it
  found and counts it as skipped. The exit status stays 0: a request that is
  already satisfied is not a failed restore, and a restore script that re-runs
  after success must keep working.

- **A collision check that could not run reported "no collision"** — so a caller
  acting on it would receive onto a name that may already exist, which is what
  the check exists to prevent. It now raises, naming the snapshot and the cause.

- **A restore could abort entirely on a destination holding an unrelated
  snapshot** — ordering two snapshots with different prefixes raises, and the
  parent search compared as it walked. An unorderable pair now falls back to a
  full send, which always works.

- **A restore that failed to lock its parent left the snapshot locked forever**
  — the two locks were taken one after the other, but only the block that
  releases them covered the second, so a failure in between left the first in
  place. Since 0.9.5 a lock on a remote target persists rather than dying with
  the process, so the leaked one blocked every later prune of that snapshot
  until it aged out as stale. Both are now released, and only the ones actually
  taken.

- **`--dry-run` could describe a restore different from the one performed** — it
  ignored `--no-incremental` and previewed incrementals that the run would send
  in full, offered snapshots as parents that would not be at the destination
  yet, and named parents that are not on the backup side (where `btrfs send -p`
  computes the delta). The preview and the run now make the same choice from the
  same inputs, which is what sizing a restore over a slow link depends on.

- **An undeliverable backup is found before the transfer starts** — a corrupt
  stream, a missing decompressor or an unsupported cipher were all detected
  inside the send, so the failure arrived mid-transfer. They are checked first.

### Changed

- **`--overwrite` does not replace snapshots and says so** — it reports that
  existing snapshots were left in place and the restore continues, bringing back
  whatever is missing. Nothing at the destination is deleted.

  Replacement was implemented, put through four adversarial reviews, and
  withdrawn. `btrfs receive` names the subvolume after its source, so replacing
  means deleting the existing copy first, and there is no way to stage the
  replacement instead: a received subvolume cannot be renamed or moved, and btrfs
  refuses to clear its read-only flag while the `received_uuid` incremental send
  depends on is set. The destination therefore holds neither copy while the
  transfer runs, and each review found another way for that window to end in
  permanent loss — most conclusively a corrupt backup, where every check of
  whether the replacement could be delivered ran after the deletion, so the last
  good copy was destroyed to make room for something that could not arrive.

  To replace a snapshot, remove it and restore again. See
  [docs/RESTORE-OVERWRITE.md](docs/RESTORE-OVERWRITE.md) for the full reasoning
  and the constraint a future design has to satisfy.

## [0.9.5] - 2026-08-23

The "a lock only one process can see is not a lock" release.

Two processes could not see each other's work on a remote target. A restore
pinned the snapshot it was reading and a prune skipped what was pinned, but the
pin lived in the restoring process's memory, so a prune running anywhere else --
a cron job, a second terminal, another machine -- was free to delete the
snapshot mid-restore. Locks are now recorded on the target itself, where anything
that can reach it can see them.

This release also drops the paramiko dependency, removes the wall-clock limit on
transfers in favour of detecting an actually-stuck one, and fixes a set of
commands that described the same backup location three different ways.

### Known issue

Re-running an interrupted restore **without** `--prefix`, against a location
whose prefix has to be inferred, fails on the first snapshot it should have
skipped ("creating subvolume ... failed: File exists") instead of skipping it.
The restore reports the failure rather than claiming success. Passing an
explicit `--prefix` avoids it entirely. This predates the release; the fix is
tracked for 0.9.6.


### Added

- **A prune in one process can no longer delete the snapshot a restore is
  reading in another** — a restore pins the snapshot it reads and a prune skips
  what is pinned; both halves worked, on different data. The pin lived in the
  restoring process's memory, and a prune is normally a different process: a
  cron job, a second terminal, a scheduler on another machine. It lists the
  destination fresh, so every snapshot it sees carries an empty lock set —
  including the one being read at that moment. The delete went through and the
  restore failed partway with a stream whose parent had gone. Locks are now
  recorded on the destination itself, beside the data they protect, so any
  process that can reach it can see them. `ssh://` and `raw+ssh://` targets
  persist locks; a local `raw://` target still keeps them in memory for the run
  and still says so.

  A snapshot pin is shared: any number of restores and transfers may hold the
  same snapshot at once, and it stays pinned until the last of them lets go —
  which is what the in-memory contract already meant. Whole-target locks, held
  by mutating operations, remain exclusive. `raw+ssh://` gains the per-target
  mutual exclusion local `raw://` always had, and across machines, which the
  local flock never provided.

  Mutual exclusion is built from operations that are already atomic on the
  remote filesystem — `mkdir`, which exactly one of any number of racing
  creators wins, and `mv`, which is what makes breaking an abandoned lock safe.
  Staleness is computed entirely from the destination's own clock, never by
  comparing a local one: the two machines this was developed against disagree by
  four seconds, and client-side arithmetic would let the fast one break locks
  that are alive. A lock whose heartbeat stops is broken by the next contender,
  so a crashed restore costs one staleness window rather than needing manual
  cleanup, and an interrupted run releases immediately on Ctrl-C rather than
  waiting that window out.

- **`restore --status` and `--unlock` tell the truth about a remote target** —
  they used to answer "This target does not persist locks", which was accurate
  and useless: a backup tool that reports it cannot protect a restore is not
  protecting the restore. They now report what actually holds a remote
  destination, every holder of a snapshot rather than just the first, and a
  holder whose record cannot be read as `unknown` rather than omitting it —
  because "something holds this and we cannot say what" must never be rounded
  down to "nothing holds this". `--unlock` clears leftover pins without
  disturbing a lock a running operation is holding.

- **`--skip-remote-lock`, and a matching `skip_remote_lock` target option** — a
  destination that cannot record a lock now stops the operation rather than
  continuing unprotected, because continuing leaves the restore exposed while a
  prune elsewhere sees nothing holding the snapshot. That default is wrong for
  one real setup: a destination you can read but not write, where no lock can be
  taken and none is needed. This is how you say so. It relaxes only that
  failure — locks are still read, so nothing begins reporting a target as
  unlocked without having looked.

- **Two transfers can no longer create the same subvolume on one destination** —
  nothing serialised two machines writing to one `ssh://` target. What btrfs
  actually does was measured before this was designed, because the answer
  changes the fix: two `btrfs receive` runs into one directory under different
  names both succeed, while two under the same name leave one failing with
  "creating subvolume ... failed: File exists" — after it has transferred the
  entire snapshot. So the lock is scoped to the destination subvolume rather
  than the whole target, and backups of `/`, `/home` and `/var` to one
  destination still run in parallel. What it adds is timing and attribution: the
  clash is refused before the stream starts, by a message naming the host and
  process holding the path, across machines. For snapper it spans both halves of
  the transaction — the receive into `.snapshots/<n>.incoming` and the rename
  that publishes it — so a second writer cannot publish between them.

- **`restore --list` finds the prefix a location uses, like `restore` does** — the
  most ordinary command there is, `restore --list <destination>` with no
  `--prefix`, answered "No snapshots matched" for a location holding a perfectly
  good backup, then told the operator to re-run with a prefix it had just worked
  out for itself. It now lists them, and says which prefix it used. An explicit
  `--prefix` is still never second-guessed, and a location holding two prefixes is
  still reported rather than guessed between.

- **Transfers are no longer limited by a wall clock at all, by default** — a
  transfer that is moving data is succeeding, and ending it because a timer expired
  confused operator policy with fault detection. Any fixed value is a guess about
  link speed times dataset size; the old fixed one hour, in nine places, ended first
  syncs that were working perfectly (36 GB over 100 Mbit is about 50 minutes at line
  rate before overhead). `transfer_timeout` in `[global]` remains for operators who
  need a real deadline, and defaults to unlimited. Reported by Michael J Gruber
  (@mjg) (#93).
- **Stall detection** — a transfer that stops moving data is now given up on within
  minutes instead of waiting out the wall clock, and a transfer that is merely slow
  is never stopped by it. Bytes are counted out-of-band from `/proc/<pid>/io`, so
  nothing is routed through Python and the direct pipe stays direct. The local
  `btrfs send` runs under sudo and its counters are unreadable to us; the ssh
  process is ours, and bytes leaving on the socket is the same evidence. Where
  nothing can be read the check disables itself rather than reporting a healthy
  transfer as stuck. It applies only while the send is running, so the tail of a
  transfer -- where the remote is still applying what it already received -- is
  never mistaken for a stall. Tunable as `transfer_stall_timeout` in `[global]`;
  0 disables it.

### Fixed

- **`raw backfill-metadata` warned that a `raw+ssh://` target was not
  lock-protected, three lines before locking it** — the warning was true when
  `SSHRawEndpoint.target_lock` was a no-op. It is not true now, so the command
  was telling operators to work around a hazard that no longer exists. Removed.

- **`restore --interactive` and `restore --status` disagreed with `restore
  --list` about the same location** — `--list` learned to work out the prefix a
  location actually uses; its siblings did not. `--interactive` answered "No
  snapshots available" and the restore then exited 0, having restored nothing,
  for a location the same command without `-i` restores fine; `--status`
  reported "Available snapshots: 0" for a location `--list` shows as full. All
  three now go through one lister, so a fourth view cannot drift from them, and
  each says which prefix it used rather than substituting one silently.

### Changed

- **`paramiko` is no longer a dependency** — it was a second implementation of one
  case, a transfer to a remote whose `sudo` requires a password, and every install
  carried `cryptography`, `pynacl`, `bcrypt` and `cffi` for it: 31 MB and 13
  packages against 9.2 MB and 6 without. Nothing is lost. The OpenSSH pipeline
  performs the same transfer, and was measured against a real remote with
  password-required sudo doing it byte-identically, compressed and uncompressed,
  in both the backup and restore directions, with a wrong password failing cleanly
  and writing nothing. Two implementations of one path had already cost a release:
  the pipeline compressed and paramiko did not, so password-sudo users silently got
  uncompressed backups. It also opened its own connection, bypassing the OpenSSH
  ControlMaster the rest of the tool sets up. SSH host-key verification is
  unchanged.

## [0.9.4] - 2026-08-20

The "a check that did not run is not a check that passed" release.

Twenty-one fixes, nearly all of them the same defect wearing different clothes: a
value read from your config and then quietly dropped, a check that could not run
reported as though it had passed, a setting recognised and discarded without a
word. Individually small; together they meant the program could tell you it had
done something it had not. Several were found by running the real CLI between two
real machines rather than by reading code, and two of those could restore the
wrong data while reporting success.

Nothing here changes a config format. Two behaviours change, both listed below.

### Security

- **A root systemd unit could run a binary an ordinary user can replace** — `install`
  checked the executable's own owner and mode, but replacing a file is `unlink` plus
  `create`, which is a write to the *directory*. A root-owned binary in a
  user-writable directory passed the check. Every parent directory is now checked
  for a non-root owner and for group/other write, with sticky directories exempted.
  A binary that cannot be examined at all now says the check did **not** run,
  instead of producing the most reassuring output of any case.
- **Symlink race when writing as root** — the guard was `islink()` followed by the
  operation, so a link swapped in between the two won and the write or `chmod`
  followed it. Both now use `O_NOFOLLOW`, moving the check inside the kernel call.

### Fixed

- **`restore` could restore a different volume than you asked for, and report
  success** — on `raw+ssh://`, `--prefix` was ignored for every stream that has a
  `.meta` sidecar, which is all of them. Two volumes sharing one destination
  returned both sets; `restore --prefix X` restored the other volume too, said
  "Restored: 2, Failed: 0", exited 0, and used one volume's snapshot as the
  incremental parent of the other's stream. Found on real hardware between two
  machines.
- **An explicit `--prefix` was silently replaced** — prefix inference ran even when
  you had named the prefix yourself, so a restore asked for one volume listed and
  restored another, and exited 0. Inference now applies only when no prefix was
  given; a prefix that matches nothing is a mismatch to report, not a guess to make.
- **Compression to an ssh:// target delivered zero bytes on Debian, Ubuntu, Alpine
  and most NAS boxes** — POSIX gives an asynchronous list `/dev/null` for stdin when
  job control is off; bash exempts a backgrounded pipeline, dash and busybox ash do
  not, so the remote decompressor lost its input. Measured with `btrfs receive`
  replaced by a byte counter.
- **A signal left `btrfs receive` running on Debian-family remotes** — the remote
  command is a script wrapped in `sh -c`, with the cleanup trap in the inner
  shell. bash exec-replaces a sole final command, so the signal reached the trap;
  dash and busybox ash fork and wait, so the signal killed the outer shell and
  orphaned the decompressor, the receive and the subshell. The wrapper is now
  `exec`-ed, which behaves identically on both. Reproduced in a dash container --
  hardware testing runs against a bash host, so it could not have surfaced there.
- **A `raw://` location holding backups reported as empty** — a prefix mismatch
  produced "no snapshots found" and exit 0, because the prefix diagnostics could not
  parse raw filenames (`name.btrfs`, plus compression and encryption suffixes). They
  now report what prefixes are actually present, on local and remote raw alike.
- **`ssh_port` was ignored on restore** — a non-standard port connected to 22 while
  logging that the target's `ssh_port` had been applied. The value was read, then
  dropped by the endpoint's key whitelist because it was threaded under the wrong
  name.
- **`ssh_password_auth = false` did nothing on restore** — the option could not be
  returned under any value it could hold, and the endpoint read the setting from a
  command-line flag that does not exist. It was honoured for backups and ignored for
  restores, so a target configured to refuse password authentication refused it when
  writing and offered it when reading back.
- **`doctor` reported two things it had not established** — it probed for a command
  named after the compression *method* rather than its binary, so `lzo` (whose binary
  is `lzop`) was reported missing though it works; and a remote decompressor check
  passed on the strength of the local machine. Both now report only what they
  actually checked.
- **`estimate` presented a floor as a measurement** — incremental sizes come from
  `btrfs send --no-data`, a metadata-only stream whose real transfer runs roughly
  10-100x larger, and it was printed as "Total data to transfer" with no caveat and
  emitted as a bare number in `--json`. Underestimated totals now print as "AT
  LEAST" with the reason, affected rows are marked, and `--json` carries
  `total_transfer_is_lower_bound`. Measured full transfers stay unqualified.
- **A transfer killed by our own timeout looked like an ssh problem** — both monitors
  logged "Transfer timed out" and recorded no reason anywhere the run summary or
  transaction log would find it, so the natural suspect was an ssh idle timeout,
  which also commonly defaults to an hour. The limit now names itself and its value,
  and says it is not an ssh idle or keepalive timeout.
- **Overlapping runs** — a timer firing while the previous transfer was still running
  started a second run over the same volumes and targets. systemd declines to start
  a second copy of one unit, so the packaged timer was covered by systemd rather than
  by us, and a manual run racing a timer run was not covered at all. A run lock keyed
  on the config file now covers every target type.
- **The source tarball was missing `examples/`, so building from source failed its
  own tests** — the manifest named `config.example.toml`, a file that stopped
  existing when the examples moved into `examples/`, so it shipped nothing. Four
  tests read those files at collection time and failed from the sdist. This is the
  same failure that lost `docs/` in 0.9.3, so the check is now on the invariant:
  any directory the test suite reads must be declared in the manifest.
- **btrbk migration produced configs that did not match the source** — `no` (btrbk's
  "off") was carried across as a literal value, producing `ssh://no@host/...` and
  `ssh_key = "no"`; a `target` declared at global scope was discarded, migrating to
  volumes with no destination at all; an explicitly declared target type was overruled
  by an unrelated option, silently changing the backup format; `backend` was ignored,
  so a config that chose the non-sudo backend migrated to one that elevates; ssh
  options were emitted on purely local targets; and six recognised options were
  stored and never read. Each is now carried, or reported as not carried, with the
  reason.

### Changed

- **A run that cannot start because another is in progress now exits non-zero.** The
  cause is benign, but no backup was made, and a run that did not happen must not
  report success. A timer reporting this repeatedly means the schedule fires faster
  than a run takes.
- **`compress` on a local btrfs target now warns at config load.** It was accepted and
  then dropped — correctly, since compressing only to decompress on the same machine
  buys nothing — but nothing said so, and the config read as though backups were
  compressed. The backup still runs, uncompressed.

### Documentation

- **`core/progress.py` now states where its bars actually appear** — every `ssh://`
  btrfs backup takes the direct-pipe path and never reaches that module, and even on
  the traditional path it needs an interactive terminal, a known size, no compression
  and no rate limit. The direct pipe cannot use it because those helpers count bytes
  by pulling them through Python, which is exactly what that path exists to avoid.

Thanks to Michael J Gruber (@mjg) for the transfer-timeout report and the questions
that led to the timeout, overlapping-run and `estimate` fixes (#93).

## [0.9.3] - 2026-08-16

### Fixed

- **Docs are now included in the source tarball** — `docs/` was omitted from the sdist, so building
  from the source distribution and running the test suite failed at collection when
  `test_docs_commands.py` read `docs/SNAPPER-INTEGRATION.md`. The docs now ship, fixing distribution
  builds. Thanks to Michael J Gruber (@mjg) for the detailed report (#91).

## [0.9.2] - 2026-08-05

The config, restoration, and SSH-reliability polish release.

### Added

- **Restore snapper snapshots from `raw://` / `raw+ssh://` backups** — snapper backups on non-btrfs or
  remote raw destinations are now fully restorable, with snapper metadata reconstructed so the restored
  snapshot is operationally complete (`snapper diff`/`undochange`/`cleanup` all work).
- **Pick an exact snapper backup on restore** — `snapper restore` gains `--backup-name` and `--date` for
  when a snapper number was reused after a prune.
- **Encryption in the setup wizard** — `config init --interactive` now prompts for encryption on raw
  targets (none/gpg/openssl_enc), requiring a GPG recipient when you choose gpg.
- **Config typos are reported** — loading a config warns about any key it doesn't recognize (e.g.
  `retenion`), so a misplaced setting can't silently do nothing.
- **Decrypt options for restore** — `restore` / `snapper restore` accept `--gpg-keyring` /
  `--openssl-cipher` for encrypted raw backups with a non-default keyring/cipher.

### Fixed

- **`ssh_port` is now honored** — a non-default port in the config was silently ignored (connections
  always used 22).
- **SSH could fail with a misleading "authentication failed"** — the internal ControlMaster socket path
  could exceed the OS Unix-socket length limit and abort the connection; the path is now kept short.
  Affected *every* remote operation on some hosts.
- **btrbk migration preserves retention faithfully** — no longer drops yearly retention, mis-reads `3m`
  (months) as minutes, emits an unloadable minimum, or ignores per-subvolume retention; warns clearly
  about btrbk rules with no equivalent.
- **Remote failures show the real reason** — a failed remote `btrfs receive` reports the actual cause
  (e.g. "No space left on device", "cannot find parent subvolume") instead of a generic message.
- **`doctor` backup-age & failure checks work again** — they mis-read transaction-log timestamps and
  silently failed with a confusing warning.
- **`install` service works outside `/usr/bin`** — the generated systemd service points at the real
  binary (via PATH), fixing `--user` / pipx / uv / venv installs.
- **Wizard configs handle special characters** — paths/passwords with backslashes or quotes now
  serialize to valid config instead of a broken or silently-altered one.
- **`snapper restore --list` no longer requires a target config.**

### Security

- **Shell-quoting sweep** — paths and snapshot names are consistently shell-escaped everywhere they reach
  a remote shell, closing whitespace/metacharacter fragility and injection vectors (two ran under remote
  sudo).

### Documentation

- Documented `--ssh-auth-sock` in completions and manpages for every command that accepts it.
- Audited every README example against the real CLI; documented `ssh_host_key_policy`.

## [0.9.1] - 2026-07-27

The verification and SSH-security hardening release.

### Security

- **SSH host-key verification (fixes a man-in-the-middle exposure).** The password-based-sudo
  transfer path accepted any server host key — including a *changed* one — without verification,
  so a network attacker able to impersonate the backup destination could capture the SSH and sudo
  passwords and the backup stream. Key-based SSH auth was unaffected. Host keys are now verified
  on every connection (a changed key is refused loudly), and under `sudo` they are verified and
  pinned against the invoking operator's `~/.ssh/known_hosts` rather than root's. A security
  advisory (GHSA) accompanies this release.
- **Configurable host-key policy.** New `ssh_host_key_policy` (config) / `--ssh-host-key-policy`
  (CLI): `accept-new` (default — trust first contact, reject a changed key) or `strict`
  (known_hosts-only, refuse an unknown host). An unrecognized value fails closed.
- **Predictable-path hardening.** SSH ControlMaster sockets now live in an unpredictable, private
  0700 directory (preferring `$XDG_RUNTIME_DIR`) and are cleaned up on close — closing a local
  socket-hijack vector. The internal command lock and the raw+ssh remote metadata write no longer
  use predictable, symlink-plantable paths.
- Operator `ssh_opts` (e.g. an explicit `StrictHostKeyChecking`) are now honored on the primary
  SSH transport (they were previously silently dropped).

### Changed

- **raw+ssh host-key policy is now explicit.** raw+ssh targets previously set no
  `StrictHostKeyChecking` and inherited the ambient default (which, under `BatchMode`,
  accidentally refused unknown hosts). They now default to `accept-new`, matching the btrfs
  transport. If you relied on the accidental refuse-unknown behavior, set
  `ssh_host_key_policy = strict`.

### Fixed

- **Verification now actually verifies.** The `verify` command previously could report success on
  a non-subvolume, skipped data on stream checks, ran a false-negative full-restore, and never
  consulted a raw backup's sealed checksum. Verification now validates real structure, recomputes
  and compares sealed checksums, and does a standalone full-restore; output is honest ("checked N
  of M", a distinct *unverifiable* state, and a top-level JSON `verdict`), with `--all` to verify
  every snapshot.
- **Crash-atomic persistence.** Operation state, transfer manifests, and lock files are now written
  atomically (temp + fsync + rename), so a crash mid-write can no longer corrupt resume state or a
  lock file.

### Removed

- Deleted the unused, deprecated `ssh_transfer` module and a stale `master.py.new` draft.

## [0.9.0] - 2026-07-24

A large reliability release. The incremental-backup engine has been re-architected around a
single, UUID-based notion of snapshot identity, and the retention/prune system has been
hardened against several ways it could delete the wrong backups. Enhanced backup
**verification** is the headline focus of the next release (0.9.1).

### Changed

#### Incremental backups now identify snapshots by their btrfs UUID, not their name

Deciding which existing backup a new incremental backup should build on ("the parent") used to
be done inconsistently — some code paths matched snapshots by name/timestamp, others by btrfs
UUID — which could pick a parent the destination does not actually have. btrfs then either
refused the transfer ("cannot find parent subvolume") or the tool silently fell back to
re-sending the whole subvolume as a full backup. Snapshot identity is now unified across the
whole tool onto one rule: a backup on the destination corresponds to a source snapshot when it
is the received copy of it (matched by btrfs `received_uuid` for btrfs targets, and by name for
raw stream targets). Concretely:

- A **re-created snapshot** (same name, new content/UUID) is no longer mistaken for the old one
  — it is correctly seen as new and backed up, and never used as an incorrect parent.
- **Restore** picks the incremental parent by the same correspondence, and **raw** backups now
  get proper incremental chains (with the parent recorded in the backup's metadata).
- **Snapper** backups use the same logic, so a snapper number reused after a prune no longer
  causes the wrong snapshot to be skipped or re-sent.
- Within a single run, a fresh batch of snapshots forms a tight incremental chain instead of
  every snapshot being sent in full.

### Fixed

#### Remote backups over SSH now work with a passphrase-protected key under sudo

Backups run as root (btrfs send/receive need it), and `sudo` clears `SSH_AUTH_SOCK`. If your
SSH key is passphrase-protected, the usable (decrypted) key lives only in your ssh-agent — so
without the agent, the remote server accepts your public key but the client can't sign, and
the backup fails with a confusing "Permission denied". btrfs-backup-ng now **auto-discovers
your ssh-agent socket** across common locations (`~/.ssh/agent/`, `/tmp/ssh-*`,
`/run/user/<uid>/…`, gpg/gcr, 1Password, Bitwarden), validating each is a socket you own, so a
plain `sudo btrfs-backup-ng run` just works in most setups. For unusual setups you can pin the
socket explicitly with a new `ssh_auth_sock` target option (or `BTRFS_BACKUP_SSH_AUTH_SOCK`
env var, or `--ssh-auth-sock` on restore/verify/estimate/snapper), and a preserved
`SSH_AUTH_SOCK` (via `sudo -E`) is honored. When authentication does fail, the error now spells
out exactly how to fix it for your situation. **SSH password authentication continues to work
unchanged** — the agent is only tried first, then it falls through cleanly to password (and a
dead/stale agent socket is never selected, so it can't get in the way).

#### Snapshots you still need are no longer deleted after an interrupted backup

When a backup transfer fails or is interrupted partway, btrfs-backup-ng marks the source
snapshot (and the parent it builds on) as "still needed" so cleanup won't remove it before
the backup can be retried. That mark was being written to disk but **never read back on the
next run**, so the next cleanup saw the snapshot as unneeded and could delete it — breaking
the incremental chain the unfinished backup depended on. The mark is now read back and
honored across runs, so a snapshot a pending or failed transfer needs survives cleanup
until the transfer actually completes.

Related hardening to the same lock file:

- **Cleanup now refuses to delete anything if the lock file is unreadable or corrupt**,
  with a clear message, rather than guessing everything is unneeded and pruning a snapshot
  it can no longer tell is protected.
- The lock file is now written **atomically and crash-safely** (temporary file, flush to
  disk, atomic rename, directory flush), so an interrupted write can't leave a half-written
  file that later reads as "nothing is protected."
- Updates to the lock file are **serialized**, so backing up to several targets at once (or
  two runs overlapping) can no longer clobber each other's marks.

#### Retention can no longer delete the wrong backups

Several ways the retention/prune system could delete backups you meant to keep have been fixed:

- A backup whose name can't be parsed as a timestamp, or that is dated in the future (from clock
  skew or a different timezone), can no longer take over the "always keep the newest backup" slot
  and cause your real newest backup to be deleted. Such backups are now kept and set aside, with a
  warning, instead of distorting the retention math.
- An invalid minimum-retention value (`min`) now fails loudly and deletes nothing, instead of
  silently falling back to "1 day" and pruning far more than intended. Invalid values are also
  rejected up front when the configuration is loaded.
- For **raw** (stream-file) backups, retention will never delete a parent stream that a kept
  incremental backup still depends on — deleting it would make the newer backup impossible to
  restore.
- **Weekly** retention now uses ISO week numbering, so a week that straddles a year boundary is
  counted as one week instead of being split into two (which kept one extra).
- `min = "1M"` / `"1y"` now mean one **calendar** month/year (not a flat 30/365 days), so the
  minimum-retention window lines up with the monthly/yearly buckets.

#### `prune` now confirms before deleting, and refuses a "keep only the latest" policy

Running `prune` interactively now shows what it will delete and asks for confirmation first (skip
it with `--yes`). Automated (non-interactive) runs of a normal policy still proceed without
prompting so scheduled jobs don't hang. A **degenerate policy that would keep only the latest
backup** (all time buckets set to 0 with a near-zero `min`) is now refused unless you pass
`--force`, even when non-interactive — so a mistyped or empty retention configuration can't
quietly wipe out your backup history.

#### Snapshots created in the same second now chain incrementally

Two snapshots taken within the same second (for example a fast pre/post pair) share a one-second
timestamp, and the transfer planner previously could not order them — so each was sent as a full
backup. A stable secondary ordering now lets the later one build incrementally on the earlier,
producing smaller, faster transfers.

## [0.8.5] - 2026-07-22

This release makes **raw backups first-class** — a raw backup now carries everything
needed to list, check, and restore it, and there are commands to manage raw backups
directly — and hardens reliability across the board, including a fix for **standard
btrfs restores**, which were broken.

### Security

#### An openssl cipher of "none" (or an AEAD mode) could write a plaintext raw backup labelled as encrypted

Continuing the plaintext-exposure class fixed in 0.8.4 (GHSA-vr25-6vrh-869j, CWE-311/312):
a raw target configured with `openssl_cipher = "none"` — or with an AEAD mode such as
`*-gcm` that `openssl enc` cannot actually use — would previously pass a syntactic check
and could write a stream that was **not encrypted** while the backup was recorded as
encrypted. The cipher is now validated by *meaning*, not just shape: `none`, AEAD modes,
and ciphers the local `openssl` does not support are rejected up front with a clear error,
at backup time and again at restore time. If you use raw-target encryption, verify your
existing backups are genuine ciphertext (see `raw verify` and, for remediation, `raw
encrypt`).

### Added

- **Raw backups are now self-describing and self-checking.** Every raw backup writes an
  authoritative sidecar (`.meta`) recording its compression, encryption, cipher, size,
  and a checksum of the exact bytes written — so a backup can be listed, integrity-checked,
  and restored without guessing from the filename. New backups need no manual backfill.
- **New `raw` command family** for managing raw backups directly:
  - `raw list` — list raw backups at a `raw://` or `raw+ssh://` target.
  - `raw verify` — recompute each backup's checksum and report ok / corrupt / error.
  - `raw backfill-metadata` — write authoritative sidecars for older sidecar-less streams.
  - `raw encrypt` — encrypt existing plaintext raw backups in place (remediation for the
    0.8.4 issue), with a live decrypt-to-identical proof before anything is removed, and
    honest documentation that a plain delete does not physically erase data on
    copy-on-write filesystems or SSDs.
- **Restore from a `raw+ssh://` backup** (streamed back over ssh; decrypt/decompress happen
  locally so secrets never leave the host), plus a preflight that checks the needed tools
  are installed before a transfer starts.
- `--no-check-space`, `--force`, and `--safety-margin` now actually take effect for `run`
  and `transfer` (previously parsed but ignored), so a conservative space estimate on a
  raw target can be overridden.

### Fixed

- **btrfs restore now works — local AND remote.** Restoring a native btrfs backup was
  broken (it failed immediately with an internal "source hasn't been set" error). Local
  btrfs restores — full and incremental — now work and are verified byte-identical, and
  restore from a *remote* `ssh://` btrfs source works too: the stream is read back over
  ssh, and full, `--all`, and incremental top-up restores were all verified byte-identical
  against a real remote btrfs host.
- **Transfers no longer hang on a failed or interrupted stream.** The send/receive
  supervisor could block for up to an hour when the receiving side exited early (e.g. the
  subvolume already exists, or the disk is full) and the sending side did not notice; it
  now terminates cleanly and reports the failure. Fixed for local btrfs, ssh, and raw.
- **Compressed raw backups are restorable.** Compression is recorded in the sidecar, so a
  compressed raw backup can be decompressed on restore instead of failing.
- A failed transfer can no longer report success, and a partial/incomplete backup is no
  longer published as complete or left behind to be mistaken for a good backup.
- A raw backup is verified against its recorded checksum before it is restored, so silent
  corruption is caught rather than written back.
- A raw backup that used an unknown compression or encryption method, or needs a tool that
  is not installed, now fails with a clear message instead of silently producing a corrupt
  restore or a raw traceback.
- A damaged or unreadable raw sidecar warns and falls back to the filename instead of being
  silently dropped, and one bad sidecar no longer hides the healthy backups beside it.
- A `raw+ssh://` target that cannot be reached is reported as an error, not as "no backups".
- **Every failure is delivered as a clear, plain-language message** with a suggested next
  step, and the tool no longer prints a raw Python traceback: unexpected errors are shown as
  one line (with `--debug` for the full trace), a same-second snapshot name collision is
  explained instead of surfacing btrfs's misleading "Read-only file system", and command
  failures carry the real reason.
- A per-target lock serializes concurrent raw operations (backup / prune / backfill /
  encrypt) on a local raw target so they cannot corrupt each other.

## [0.8.4] - 2026-07-19

### Security

#### CRITICAL: raw-target encryption was silently ignored — backups written in plaintext

A raw target (`raw://` or `raw+ssh://`) configured with `encrypt = "gpg"` or
`encrypt = "openssl_enc"` silently wrote **unencrypted** backups. The config
loader dropped the `encrypt` / `gpg_recipient` / `gpg_keyring` / `openssl_cipher`
settings, so the raw endpoint received no encryption method and produced plaintext
stream files — with no error and no warning. This affects all prior releases that
advertised raw-target encryption.

- **Impact:** anyone who configured GPG or OpenSSL encryption for a raw target has
  backups stored in cleartext, potentially on offsite or untrusted destinations.
- **Fix:** the loader now carries the encryption settings and threads them to the
  endpoint, and the entire path **fails closed** — if encryption is requested but
  cannot be applied, the backup aborts with an error instead of writing plaintext.
  Encryption is validated at config load (`encrypt = "gpg"` requires a
  `gpg_recipient`; encryption is rejected on non-raw targets). Verified end to end
  against real gpg and openssl: the output is genuine, decryptable ciphertext that
  contains no plaintext.
- **Action required — the fix protects future backups only.** It cannot
  retroactively encrypt, nor un-expose, backups already written in cleartext. If
  you used raw-target encryption:
  - Treat existing raw "encrypted" backups as **cleartext that may already have
    been exposed** — they may have been replicated, synced to cloud storage,
    snapshotted by the destination filesystem, or written to media that cannot be
    reliably wiped. At-rest re-encryption reduces future exposure but cannot undo
    prior exposure.
  - Where practical, **recreate the affected backups from source** with this
    version.
  - A utility to encrypt existing raw backups in place (and securely remove the
    plaintext) is planned for the next release, for cases where recreating from
    source is impractical — with the same caveat that prior exposure cannot be
    undone.

### Fixed

#### Failed transfers can no longer be reported as successful backups
- Transfer success is now determined by a verified result — every process must
  exit 0 and a post-completion check must confirm the received subvolume/stream —
  instead of by subvolume existence or a warn-only exit code. A failed or partial
  `btrfs send`/`receive` (SSH, raw, and chunked paths) is no longer reported as
  success with a zero exit code; the orchestration layer raises on any failure so
  `run`/`transfer`/`snapper backup`/the legacy path exit non-zero and notifications
  reflect the real outcome. Partial-subvolume cleanup on failure is gated so a good
  backup is never deleted on an inconclusive verification.

#### Failed transfers no longer poison future runs
- A killed or failed transfer left a partial subvolume (local/SSH/chunked) or raw
  stream file at the destination that the next run's skip-detection mistook for a
  completed backup, silently skipping the real transfer. Partials are now removed
  by their exact path, on the failure path only. The standard receive timeout was
  raised from 300s to match the 3600s send timeout so a legitimately slow receive
  is not killed into a partial.

#### timestamp_format honored across all commands
- The configured `timestamp_format` is now applied consistently everywhere a snapshot name is generated or parsed, completing the work started in 0.8.3:
  - **snapper backup** names (raw stream filenames and metadata sidecars) use the configured format on both entry paths (config-driven `run` and standalone `snapper backup`).
  - **verify** and **restore** direct mode parse custom-named snapshots instead of silently skipping them (`verify` could otherwise report "all verified" while skipping); restore threads the same resolved format into both the source and destination endpoints, so skip-existing and incremental-base detection work on re-restore.
  - **retention/prune** parse custom-format snapshot times, so custom-named snapshots are pruned instead of kept forever.
  - **estimate** direct mode, **snapper status** (backed-up/pending counts), and **snapper list** (previewed name) honor the format.
- New `--timestamp-format` flag on `snapper backup`/`list`/`status`, `verify`, `restore`, and `estimate`; otherwise the `[global] timestamp_format` is used.

### Added
- Mutation-verified enforcement tests that assert every command threads the configured `timestamp_format`, so a regression fails CI.

## [0.8.3] - 2026-07-18

### Added

- **Explicit empty `snapshot_prefix`** is now honored — set `snapshot_prefix = ""` for bare-timestamp snapshot names. An omitted/unset prefix still auto-derives from the volume path (`/home` → `home-`) as before. Pair an empty prefix with a strict `timestamp_format` and a dedicated `snapshot_dir` so unrelated subvolumes are not mistaken for snapshots.
  - *Migration note:* an existing config that sets `snapshot_prefix = ""` (rather than omitting the key) now yields bare-timestamp names instead of the previously auto-derived default. Omit the key to keep the derived prefix.

### Fixed

#### Snapper Backup to Remote and Raw Targets
- **`snapper backup` now honors `ssh://`, `raw://`, and `raw+ssh://` destinations** instead of always writing locally; snapper backups are routed through the endpoint layer like regular backups
- **Native snapper layout on remote btrfs targets** — each snapshot is received into `.snapshots/{num}/snapshot` alongside its `info.xml`; raw targets get a numbered stream plus a metadata sidecar

#### SSH Transfers
- **SSH config keys are preserved through endpoint construction** — a `ssh://user@host` username, `--ssh-sudo`, and `--ssh-key` are no longer dropped (the username previously fell back to `$SUDO_USER`)
- **Transfer verification checks the exact received subvolume path** (`btrfs subvolume show`) instead of a filesystem-wide name search, which previously reported good snapper backups as failed and deleted them, and could otherwise match a sibling snapshot
- **Endpoint construction no longer fails when `~/.ssh` does not exist** (fresh accounts, containers, CI) — the ControlMaster directory is created with its parents
- **`timestamp_format` is now honored** for backup naming (was silently ignored)

#### Other
- Raw send streams are written to the target file rather than the current directory
- Remote `raw+ssh` metadata sidecars are written correctly; snapper cleanup uses `btrfs subvolume delete` for read-only received subvolumes
- Removed stray terminal output (info.xml/metadata `tee` echo) and a dead receive-log diagnostic that logged a spurious warning after every successful transfer

## [0.8.2] - 2026-01-10

### Added

#### Raw Target Support
- **Raw targets** for writing btrfs send streams to files instead of `btrfs receive`
- Enables backups to non-btrfs filesystems (NFS, SMB, cloud storage)
- New URL schemes: `raw:///path` (local) and `raw+ssh://user@host/path` (remote via SSH)
- **Compression support**: gzip, pigz, zstd, lz4, xz, lzo, bzip2, pbzip2
- **Encryption options**:
  - GPG (public-key): `encrypt = "gpg"` with `gpg_recipient`
  - OpenSSL (symmetric): `encrypt = "openssl_enc"` with passphrase via `BTRFS_BACKUP_PASSPHRASE` or `BTRBK_PASSPHRASE` environment variable
- **Metadata sidecar files** (`.meta`) for tracking incremental chains and restore information
- **Restore from raw backups** back to btrfs filesystems
- **btrbk migration support**: `config import` now converts `raw_target_compress` and `raw_target_encrypt` settings
- **Doctor command integration**: checks for raw target tool availability (compression, GPG, OpenSSL)
- New `RawEndpoint` and `SSHRawEndpoint` classes in endpoint module
- New `RawTargetConfig` schema for TOML configuration

#### Snapper Integration
- **Full Snapper integration** for backing up and restoring Snapper-managed snapshots
- New `snapper` subcommand with dedicated operations:
  - `snapper detect` - Discover Snapper configurations on the system
  - `snapper list` - List snapshots for one or all Snapper configs
  - `snapper backup` - Back up snapshots to local or remote targets
  - `snapper restore` - Restore snapshots from backup locations
  - `snapper status` - Show backup status for Snapper configurations
  - `snapper generate-config` - Generate TOML configuration for Snapper volumes
- **Native Snapper directory layout** - Backups use `.snapshots/{num}/snapshot` + `info.xml` structure
- **Metadata preservation** - Snapper's `info.xml` is preserved in backups for proper restoration
- **Incremental transfers** - Both backup and restore operations use `btrfs send -p` for efficient delta transfers
- **Snapshot type filtering** - Back up specific types: `single` (timeline), `pre`, `post`
- **Minimum age filtering** - Skip snapshots younger than a specified age with `--min-age`
- **Rich progress bars** - Visual transfer progress for Snapper operations matching standard commands
- **Configuration file integration** - Snapper volumes can be defined in `config.toml` with `source = "snapper"`
- **Auto-detection in config wizard** - Interactive wizard now detects and offers Snapper configurations
- New `SnapperSourceConfig` schema for TOML configuration:
  - `config_name` - Snapper config name or "auto" to detect
  - `include_types` - Snapshot types to include
  - `exclude_cleanup` - Cleanup algorithms to skip
  - `min_age` - Minimum snapshot age before backup
- **Sudo-aware config paths** - Helper functions `get_user_home()`, `get_user_config_dir()`, and `get_default_config_path()` for correct XDG directory handling when running under sudo

#### Documentation
- New `examples/snapper.toml` example configuration
- Comprehensive Snapper integration section in README.md
- New man page `btrfs-backup-ng-snapper.1`

### Changed
- `btrfs-backup-ng run` now handles Snapper volumes when configured with `source = "snapper"`
- Config wizard shows Snapper volumes with `[snapper:name]` markers for easy identification
- `get_next_snapshot_number()` in scanner now scans filesystem directly for accuracy after restores
- **Default `min_age` changed from `"0"` to `"1h"`** for snapper sources to avoid backing up incomplete pre/post pairs
- Shell completions updated with all raw target compression methods (xz, bzip2, pbzip2, lzo)

### Fixed
- **Config wizard saves to sudo user's home** - When running under sudo, config files are now saved to the original user's XDG config directory instead of `/root`
- **Snapper min_age default** - Changed from `"0"` to `"1h"` to prevent backing up snapshots during active package operations

## [0.8.1] - 2026-01-06

### Added

#### System Diagnostics (Doctor Command)
- **`doctor` command** for comprehensive backup system health analysis
- Checks configuration validity, volume paths, target reachability, compression availability
- Detects snapshot health issues: orphaned snapshots, missing snapshots, broken parent chains
- Identifies stale locks from crashed processes with auto-fix capability
- Monitors system state: destination space, quota limits, systemd timer status, backup age
- **Auto-fix mode** (`--fix`) to resolve safe issues like stale locks and temp files
- **Interactive fix mode** (`--fix --interactive`) for confirmation before each fix
- JSON output (`--json`) for scripting and monitoring integration
- Category filtering (`--check config|snapshots|transfers|system`)
- Volume-specific checks (`--volume /path`)
- Exit codes: 0 (healthy), 1 (warnings), 2 (errors/critical)

#### Space-Aware Operations
- **Destination space checking** before backup transfers with `--check-space` flag on estimate command
- **btrfs quota (qgroup) awareness** - detects when quota limits are more restrictive than filesystem space
- **Safety margin** calculation (default 10%, minimum 100 MiB) to prevent transfers that would fill destinations
- **JSON output** includes complete space check details including quota information
- Pre-flight space verification in operations with clear insufficient space warnings

#### Subvolume Detection
- **`config detect`** command to scan for btrfs subvolumes system-wide
- Automatic categorization of subvolumes (recommended for backup, optional, excluded)
- Suggested snapshot prefixes based on mount paths
- JSON output mode for scripting (`--json`)
- Integration with interactive wizard (`--wizard`)

#### User-Friendly Filesystem Checks
- **Three-mode `--fs-checks` system**: `auto` (default), `strict`, `skip`
  - `auto`: Warns about issues but continues operation (user-friendly default)
  - `strict`: Errors out on filesystem check failures (original behavior)
  - `skip`: Bypasses all filesystem verification checks
- Backwards-compatible aliases: `--no-fs-checks` and `--skip-fs-checks` map to `skip` mode
- Applied consistently across all commands: estimate, verify, restore, run, transfer, legacy mode

#### Legacy Mode Enhancements
- Added `--no-check-space`, `--force`, `--safety-margin` options for space-aware operations
- Added `--fs-checks` option with auto/strict/skip modes
- Full parity with subcommand mode for new features

### Changed

- **Default `--fs-checks` mode changed from `strict` to `auto`** - operations now warn and continue instead of erroring on non-critical filesystem issues
- Reduced output noise: "Could not parse date from snapshot" messages moved from WARNING to DEBUG level
- Improved quota parsing using `btrfs qgroup show --raw` for accurate byte values

### Fixed

- Quota detection now correctly matches qgroups by path basename
- Fixed MagicMock issues in tests when fs_checks attribute wasn't explicitly set
- Improved path matching in qgroup output parsing for nested subvolumes

## [0.8.0] - 2026-01-04

### Added

#### Configuration System
- TOML configuration file support (`~/.config/btrfs-backup-ng/config.toml` or `/etc/btrfs-backup-ng/config.toml`)
- Interactive configuration wizard (`btrfs-backup-ng config init`)
- Configuration validation (`btrfs-backup-ng config validate`)
- Example config generation (`btrfs-backup-ng config generate`)
- btrbk configuration importer (`btrfs-backup-ng config import`)

#### Subcommand CLI
- Modern subcommand architecture replacing positional arguments
- `run` - Execute full backup workflow (snapshot + transfer + prune)
- `snapshot` - Create snapshots only
- `transfer` - Transfer existing snapshots to targets
- `prune` - Apply retention policies
- `list` - Show snapshots and backups across volumes
- `status` - Show job status and transaction history
- `restore` - Restore backups to local system (disaster recovery)
- `verify` - Multi-level backup integrity verification
- `estimate` - Estimate backup sizes before transfer
- `install` / `uninstall` - Systemd timer/service management
- Legacy CLI mode preserved for backward compatibility

#### Backup & Recovery
- Restore command with incremental chain resolution
- Interactive snapshot selection for restore
- Point-in-time restore (`--before` flag)
- Collision detection and handling for existing snapshots
- Restore lock management (`--status`, `--unlock`, `--cleanup`)
- Backup verification at multiple levels (metadata, stream, full restore test)
- Backup size estimation before transfers

#### Retention Policies
- Time-based retention (hourly, daily, weekly, monthly, yearly)
- Minimum retention period (`min` setting)
- Per-volume retention overrides
- Automatic preservation of snapshots needed for incremental chains

#### Transfer Features
- Stream compression (zstd, gzip, lz4, pigz, lzop)
- Bandwidth throttling (`--rate-limit`)
- Rich progress bars with speed, ETA, percentage
- Parallel volume and target execution

#### Automation
- Systemd timer/service generation
- Flexible scheduling (hourly, daily, or custom OnCalendar)
- Transaction logging (structured JSON)
- File logging support
- Email notifications on backup success/failure
- Webhook notifications

#### SSH Improvements
- Password authentication fallback with Paramiko
- Improved passwordless sudo detection
- Better diagnostics for SSH connection issues

#### Documentation & Quality
- Comprehensive man pages for all commands
- Shell completion scripts (bash, zsh, fish)
- CI/CD with GitHub Actions (test, lint, build)
- Automated PyPI publishing with trusted publisher
- Tier 2 integration tests for real btrfs operations

### Changed
- Minimum Python version is now 3.11
- Replaced embedded bash scripts with pure Python implementations
- Improved snapshot retention defaults for reliable incremental transfers

### Fixed
- Write permissions diagnostics false negatives
- Endpoint snapshot_folder default alignment with config schema
- Snapshot directory path handling and remount logic
- SSH URL format in btrbk import path conversion

## [0.6.8] - 2024-xx-xx

Previous release. See git history for details.

[0.8.2]: https://github.com/berrym/btrfs-backup-ng/compare/v0.8.1...v0.8.2
[0.8.1]: https://github.com/berrym/btrfs-backup-ng/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/berrym/btrfs-backup-ng/compare/v0.6.8...v0.8.0
[0.6.8]: https://github.com/berrym/btrfs-backup-ng/releases/tag/v0.6.8
