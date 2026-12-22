# Remote Locks

The words used here are defined in [the glossary](GLOSSARY.md).

Locks that outlive the process that took them, so a restore reading a snapshot
on a remote target cannot have that snapshot deleted out from under it by a
prune running somewhere else.

## The problem

A restore pins the snapshot it is reading. A prune consults those pins and skips
what is pinned. Both halves worked. They were looking at different things.

The pin lived in the restoring process's memory. A prune is usually a different
process — a cron job, a second terminal, a scheduler on another machine — and it
lists the target fresh. Every snapshot it sees therefore has an empty lock set,
including the one being read at that moment. The guard could not see the other
process, so it let the delete through, and `btrfs receive` failed partway with a
stream whose parent had vanished.

`restore --status` reported this state as:

```
This target does not persist locks.
```

Accurate, and no use to anyone. A backup tool that reports it cannot protect a
restore is not protecting the restore.

## Two kinds of lock

The distinction matters more than any other detail here.

**A snapshot pin is shared.** It says "someone is reading this; do not delete
it". Any number of restores and transfers may pin the same snapshot at once,
because two reads do not conflict, and it stays pinned until the last of them
lets go. This mirrors the in-memory contract exactly: `snapshot.locks` is a
*set* of lock ids, and the local lock file stores it as a list.

**A whole-target lock is exclusive.** It says "this target is being modified;
wait". A prune takes it. Only one holder at a time.

An early version of this made snapshot pins exclusive too. It looked correct in
isolation and was wrong: a second restore of the same snapshot failed against
the first, a concurrency regression the local path never had. If the two kinds
are ever collapsed again, that is the failure to expect.

## The approach

The lock is recorded on the target, beside the data it protects, so any process
that can reach the target can see it. There is no persistent connection to hold
an `flock` on, so the mechanism is built from POSIX operations that are already
atomic on the remote filesystem:

* **`mkdir` is atomic.** Exactly one of any number of racing creators wins; the
  rest get `EEXIST`. This is the whole mutual-exclusion primitive.
* **Removing one name succeeds once.** Of any number of processes that `rm`
  the same file, one succeeds and the rest are told it does not exist. An
  exclusive lock's holder record is a file named by that holder's own random
  token, so breaking a dead lock -- removing exactly that file -- can be won by
  one contender only, and can never remove a newer holder's record. See
  "Breaking a dead lock" below.

`mkdir` was verified against a real remote with 20 concurrent contenders: one
winner.

### Layout

```
<target>/.btrfs-backup-ng.locks/
    receiving-<dest>.lock/        EXCLUSIVE: the right to create one subvolume
        owner.<token>
        heartbeat
    target.lock/                  EXCLUSIVE: a whole-target lock
        owner.<token>             holder: operation, hostname, pid, token;
                                  its mtime is the holder's heartbeat
        heartbeat                 created first, exclusively: who made it
                                  owns the directory; refreshed beside the
                                  record for older versions
    snap-<name>.lock/             SHARED: a pin on one snapshot
        holders/
            restore_abc           one file per holder; its mtime is that
            transfer_9            holder's own heartbeat
        owed/
            raw____backup_far.<m> one file per target a source owes this
                                  snapshot to, and per machine that owes
                                  it; no heartbeat, never swept
```

The `snap-` prefix is what separates a pin on a snapshot from a lock on the
whole target. One constant drives it, so the writer, the delete guards and
`restore --status` cannot drift apart.

A local btrfs target keeps its pins in a lock file, not in this directory, and
a local endpoint that finds the directory where its lock file would be reads
its pins from the directory instead. Creating the directory for a receive lock
would therefore hide every pin an earlier run recorded in the file. A local
btrfs target's receive locks live in a store of their own:

```
<target>/.btrfs-backup-ng.receiving/
    receiving-<dest>.lock/        the same layout; the pins stay in the lock file
```

`ssh://` and raw targets have no lock-file mode to protect, so their receive
locks share the directory their pins already live in.

### Names on disk are encoded, identity is not

A lock's directory is named `<sanitised>-<digest>`, where the digest is of the
exact original name. The sanitised part keeps `ls` readable; the digest makes
the mapping injective.

That second half is not cosmetic. An earlier version replaced every unsafe
character with `_` and used the result as the identity, which broke twice:

* `restore:x/y` and `restore:x:y` became the same file, so one holder releasing
  removed the other's pin and the snapshot it protected became deletable while
  still in use.
* The writer stored a rewritten snapshot name while the guard looked its
  snapshots up by their real ones, so a snapshot whose name needed rewriting was
  pinned under a name nothing would ever ask for. The pin existed and was
  invisible.

The lock's real name therefore travels inside its payload, and the directory
name is treated as nothing more than a filesystem-safe address. Reads key off
the payload; the guard additionally matches the exact directory name, so a lock
whose payload cannot be parsed — the one case with no name to offer — still
blocks.

For the same reason the remote emits only names, never paths. It sent full paths
at first, split off a space-delimited line, so a target directory containing a
space produced a truncated path that the sweeper handed to `rm -f`: it deleted
something unrelated, reported success, and left the real holder in place. Paths
are rebuilt on this side from the root the manager already knows.

A holder writes and removes only its own file. That is what makes the pin
reference-counted without any counter: the snapshot is locked while any holder
file is fresh, one holder releasing cannot drop another's pin, and the empty
directories are tidied with `rmdir`, which fails harmlessly while anyone else is
still there. The last one out cleans up.

### Exclusive acquisition is one round trip

Try `mkdir`; if it fails, judge staleness; if stale, break it and try again.
This is deliberately a single script rather than a sequence of calls: split
across round trips, another contender can slip between the staleness check and
the break. The evaluation cannot be moved to the client for the same reason.

A `mkdir` that fails with no lock there to contend with -- a full or read-only
filesystem, a quota -- is reported as the lock not being creatable, with the
reason, never as another process holding it.

### Breaking a dead lock has one winner

An earlier version broke a dead lock by renaming its directory aside. The
rename moved whatever directory sat at the lock path by the time it ran, which
was not necessarily the one judged dead: a contender that judged the lock and
was descheduled before its `mv` could, once a faster one had broken it and
taken it afresh, rename THAT lock aside and take it too. Two winners, each told
it had broken a dead lock. With nothing injected, twelve contenders racing one
dead lock produced two to four winners in 35 of 40 runs, and six racing over
ssh against a real target produced two in 2 of 6.

The break now removes the one entry that identifies the instance judged dead:
its `owner.<token>` file. That name exists only in that instance, and removing
it succeeds for exactly one caller, so every other contender that judged the
same dead lock is told BUSY -- and one that judged an older instance cannot
touch a newer one's record. Only the winner goes on to remove the heartbeat,
`rmdir` the directory and `mkdir` it afresh. A lock left by an older version
(no owner file) is broken the same way through its `info.json`, which this
version never writes; an empty directory, through `rmdir`, which succeeds
only while it is empty.

For that to be one contender, one entry must identify the instance for every
lister. The winner removes the record first and the heartbeat after, so a
contender listing in between finds a directory holding only a heartbeat.
That shape is aged by the directory's mtime, which the record's removal has
just refreshed, and is reported BUSY. No live holder leaves that shape; a
release that died between its two removals does, with a directory mtime as
old as the death, and that one is broken through its heartbeat once it is
past the threshold. Through 0.10.0 the shape was aged by the heartbeat's own
mtime, so a contender in the breaker's gap took the same dead instance for a
second one and broke it too; the second `rmdir` could remove a claimant's
fresh, still-empty directory, a later claimant made the path again, the first
wrote its record into the second's directory, and the record count below
decided the round: one winner and a contender told the lock could not be
created, or none when both saw two records.

What remains of that class needs a crash first: an empty directory left by a
breaker or a release killed between its two last steps, judged dead by two
contenders in the same instant once it is past the threshold, with a
claimant's `mkdir` landing between their two `rmdir`s. The record count below
then gives one winner, or a round with none, never two.

Who owns the directory `mkdir` reported made is decided inside it, not by
`mkdir`'s answer. The claimant creates the `heartbeat` first, under `set -C`:
an exclusive create done by the shell itself, which succeeds for exactly one
caller per directory instance. A claimant refused there was told it made a
directory it did not; it writes nothing, removes nothing, and says BUSY. The
answer of `mkdir` is not to be trusted: the uutils coreutils `mkdir`, Ubuntu's
default from 25.10, exits 0 when a directory stands at the path by the time its
own call has failed with "File exists", so two contenders racing for the path a
break has just freed are both told they made it. Decided by their records
alone, both wrote one, both counted two, both withdrew, and the round had no
winner at all, never two; twelve contenders at one dead lock did that in one
job in five on the GitHub runners (#158). Decided by the heartbeat, one of them
holds it and the other is BUSY. The same step closes most of what the crash
above leaves: a directory holding a heartbeat is not empty, so a late `rmdir`
cannot remove it; only the one builtin step between `mkdir` and the create is
still open.

The owner then writes its record and checks that it is the only one in the
directory before it reports the lock as taken. The one interleaving the removal
cannot exclude -- an empty directory, judged dead, removed by a slow contender
in that step, just after another had re-created it -- ends with a record
written into a directory someone else created, or not written at all, and the
later claimant withdraws, taking its heartbeat with its record so nothing of
its stays. A claimant that withdraws tries once more from the first `mkdir`,
and reports BUSY only if that try withdraws too. Among clients that decide
ownership by the heartbeat, only the one that created it writes a record, so
two records in one directory, and the second try, need a 0.10.0 client in the
round, which writes its record without the heartbeat first; a claimant whose
empty directory was removed in that open step and not re-made is refused at the
create and loses the round while no one holds the lock. A breaker that
withdraws and wins on its second try still reports the lock as broken: the
break happened on the first. In a round with a 0.10.0 client, a withdrawing
claimant can take away the heartbeat that client then holds its lock without;
clients since 0.9.11 judge a lock by its record and are unaffected, and the
exposure of older ones is the one described below.

What remains is the assumption every lease rests on: a holder that stops
refreshing for longer than the threshold has lost its lock, even if it wakes
later still believing it holds it.

### Release removes only the holder's own lock

A holder releases by removing its own `owner.<token>` and, only if that
succeeded, the rest. A holder that was stalled past the threshold while its
lock was broken and re-taken used to delete its successor's lock on waking,
after which a third process could take it while the second still believed it
held it. Now it finds its own record gone, leaves the lock alone and says so.
Its heartbeat refreshes with `touch -c`, so it cannot recreate its record
inside the successor's lock either.

The same holds for what the lock protected. A receive lock is a lease: the
right it grants lasts only while the holder's record stands, and a holder that
was stalled past the threshold owns nothing under it once the record is gone,
whatever it believes. A snapper receive therefore asks the store whether its
lease still stands, its own record there and the only owner record,
immediately before it publishes the slot, before it abandons it, and before an
`ssh://` receive removes the partial a failed receive left. A holder whose
lease is gone publishes nothing, removes nothing and fails its own transfer
with the reason; what is in the slot is the successor's work. A lease the
store cannot confirm is refused the same way. Before 0.10.0 the lock was
enforced only at the door, and a stale-broken holder cleared or published its
successor's slot by path.

Shared pins need none of this. There is nothing to win, so acquiring one is a
single write with no contention to resolve.

### One window that had to be closed

Through 0.10.0, between the `mkdir` that won an exclusive lock and the `touch`
that wrote its first heartbeat, the heartbeat did not exist (it is now the first
thing a claimant creates). Ageing a missing file from epoch
zero makes that brand-new lock look infinitely old, so a contender arriving
inside the window judged it dead, broke it, and took a lock somebody already
held -- two winners. It surfaced as an intermittent failure of the one-winner
test and was then reproduced exactly by creating the directory without its
heartbeat.

The age now falls back to the lock directory's own mtime, which `mkdir` sets
atomically, so a lock taken microseconds ago cannot read as abandoned. The
inverse still holds: a genuinely old lock is still broken.

### Pins a source owes

A holder's record lives as long as its holder beats, which is right for a
restore and for a receive: when the process is gone, so is the reason. It is
wrong for the source of a backup. The pin on a snapshot whose transfer failed
exists for the next run, and the run that took it has ended by then.

On this machine that pin is a line in the lock file, which no process has to
keep alive. A volume on another host (`path = "ssh://..."`) has no lock file;
its pins are in the lock directory inside its snapshot directory, and the pin
a backup owes is a record of its own there, under `owed/` beside `holders/`:

* one file per snapshot and target, and a parent pin apart from the
  snapshot's own, so one target catching up releases nothing another target
  is still owed;
* one file per machine that owes it. Two machines may each back the volume
  up to a target of their own under the same path, and the one whose
  transfer completes removes its own record only;
* counted by every reader at any age, with no heartbeat to stop;
* never swept. It is removed by a run of the machine that owes it, once that
  run finds the snapshot at the target (a parent pin: at the start of that
  machine's next run), and by `doctor --fix` on that machine where the pin
  names a target the volume no longer has. `restore --status` lists it among
  the locks of backups; `restore --unlock` clears the pins of restores and
  leaves it.

The machine is known by its hostname when the pin is written. A machine that
is renamed afterwards no longer recognises the pins it owed under its old
name: its runs do not release them and its `doctor` reports them as another
machine's. They are then removed by hand on the volume's host, by deleting
that machine's file under
`<snapshot directory>/.btrfs-backup-ng.locks/snap-<snapshot>-*.lock/owed/`
(each file says in its `hostname` field who owes it); the file is the whole
pin.

`skip_remote_lock` on such a volume does not waive this pin. It is the one
thing that keeps a snapshot on the source until the target holds it, and a
snapshot is not sent without one.

Only the source of a backup writes one. An `ssh://` target's pins stay with
their holders, as before.

The lock store is written before the snapshot is taken: the snapshot's name is
made free, and the snapshot created, under an exclusive lock named `snapshot`
in the same store. A store that cannot be written therefore refuses the run
before anything is created, with the commands under [Taking a lock](#taking-a-lock);
a source is not backed up without pins. Where the snapshot directory is root's
and the lock directory in it has to be made by an administrator, any directory
that account owns will do, a subvolume included.

Two things this does not cover. A backup of the same volume started on that
host itself takes its snapshots under a file lock in the snapshot directory,
not under this one, and the two do not exclude each other: use one or the
other for a snapshot directory. And a version before this one reads `holders/`
alone: it does not see an owed pin and prunes the snapshot it keeps. Every
installation that prunes that snapshot directory, one on that host included,
has to be this version or a later one.

### Older versions on the same target

The lock layout changed in 0.9.11: an exclusive lock's holder record is now
`owner.<token>` where 0.9.10 and earlier wrote `info.json`. Lock names, their
encoding and the pin layout (`holders/`) did not change. While clients of both
versions use one target -- one machine upgraded before another -- this holds:

* **Mutual exclusion holds.** Every version takes a lock with `mkdir` of the
  same directory name, so a lock held by either kind of client refuses the
  other.
* **A live lock is judged live by both.** 0.9.11 refreshes the `heartbeat`
  file an older client ages a lock by, beside its own record, so an older
  client does not break a 0.9.11 lock that is still held.
* **Pins work across versions.** Their layout did not change, so a pin taken
  by either version blocks a deletion by either. An older client listing a
  0.9.11 exclusive lock sees an unknown holder (it looks for `info.json`),
  and still counts the lock as held.
* **What the older client does is not protected by this version's fixes.** An
  older client breaks a dead lock by renaming whatever directory sits at the
  path, so two contenders can still both win when one of them is an older
  client. An older holder that stalled past the threshold, whose lock was
  broken and taken by a 0.9.11 client, deletes the `heartbeat` file of that
  new lock when it releases; the new lock survives (its directory is not
  empty), but older clients then age it by its directory's mtime and may
  break it once that is past the threshold. An older client also counts a
  pin whose age it cannot read as dead.

The window lasts until every client that uses the target is upgraded; nothing
needs cleaning up afterwards. Leftover `.stale.*` directories an older client
left behind are not locks and are ignored.

### Staleness is judged from the target's clock

The holder refreshes its file every 30 seconds. Age is `remote_now -
remote_mtime`, both read **from the target**: the mtime of each record, and
for `now` the mtime of a probe file written into the store and removed again,
the same clock that stamped the records. No client clock is ever compared to a
remote one, and neither is the target's `date`: a store on a networked
filesystem is stamped by the file server's clock, not the host's, and before
0.10.0 a server clock running behind the host's `date` made a freshly
heartbeated lock read as stale and let the next contender break it. A probe
that cannot be written, because the store is read-only or its root is a
symbolic link, means the clock cannot be read, and every record is then held.

Listing emits those raw facts and does the arithmetic in Python. Conditional
logic in a script that must behave identically under bash, dash and busybox ash
is where this project has shipped bugs before, and listing — unlike acquisition
— has no race to lose, so there is nothing to gain by deciding on the far side.
A test runs the whole protocol under every POSIX shell present and requires the
results to match.

This is not hypothetical tidiness. The two machines used to develop this feature
disagreed by four seconds. With client-side arithmetic, two hosts would reach
different verdicts about the same lock, and the one with the fast clock would
break locks that were alive.

A lock whose heartbeat is older than 180 seconds is treated as a leftover from a
process that died: an exclusive lock is broken by the next contender, and a
stale holder file stops counting as a pin. A crashed restore therefore costs one
staleness window, not a permanent outage requiring manual cleanup.

Abandoned holder files are deleted only once they are past *twice* the
threshold. A live holder refreshes six times inside one threshold, so nothing
that far behind can still be alive — and deleting somebody's live pin is far
worse than leaving a small file lying around.

A holder whose age cannot be read -- no readable mtime, or no readable clock on
the target -- counts as HELD. It is listed, it blocks deletion, it is never
swept, and a warning says so. Counting it as dead, as an mtime read as 0 once
did, made the guard report a live pin as absent and let `restore --unlock`
sweep it. A lock directory that exists but cannot be listed is reported as an
error, never as a target with no pins.

An interrupted run does not wait for any of that:

* **Ctrl-C** is Python's own `KeyboardInterrupt`; no signal handler is
  involved. Every transfer's child processes run inside a scope nested within
  the locks and pins it holds, so as the interrupt unwinds, the scope stops
  those processes and waits for them first; then the partial subvolume the
  interrupted receive created is removed; and only then does each operation
  release its own locks. Whatever the unwind did not release, the
  exit releases. A transfer running on a worker thread is not interrupted by
  it, and keeps its locks until it finishes: a lock is never released while a
  stream is still being written under it. That in-flight transfer is the last
  thing the worker does: after Ctrl-C no worker starts a new transfer, target,
  prune or deletion, and a failed transfer is not retried.
* **SIGTERM and SIGHUP** (systemd stopping a run, a closed terminal) stop the
  run's child processes, then remove the partial subvolumes its unfinished
  receives created, then release its locks and pins, then close its ssh
  connections, and the process then dies of the signal. A second signal during
  that does not cut it short.
* **A signal that was set to be ignored stays ignored.** A run started under
  `nohup` keeps its locks, pins and connections through a hangup, and lets
  them go when it finishes.

A partial is removed only if this run created it: whatever was at the path
before the run started is left alone, as on every failure path. An ssh://
receive removes its partial while it still holds the receive lock on that
path, so no other transfer can have started creating it in the meantime.

Before 0.9.11 a SIGINT handler released every pin at once, before the
interrupted operation had unwound -- and while any other thread's transfer was
still writing. The stale window remains the backstop for what nothing can catch:
SIGKILL, a power cut, a severed network.

### The account's login shell

Every lock script reaches the target as one `sh -c '<script>'` on a command line
the account's LOGIN shell parses first. csh and tcsh treat a `!` followed by
anything but a blank, `=` or `(` as a history reference, even inside single
quotes, and fail the whole command before `sh` runs. No script this program
sends contains one; a digits check once written as `*[!0-9]*` made every lock
script fail for such an account.

### Receiving

A transfer holds the right to create one destination subvolume, named
`receiving-<path>`. Scoped per destination, not per target, and the reason is
measured rather than assumed:

| Two `btrfs receive` runs into one directory | Result on a real remote |
|---|---|
| different snapshot names | both succeed |
| the same snapshot name | one fails `creating subvolume ... failed: File exists` |

btrfs already handles the first case, so a whole-target lock would serialise
backups of `/`, `/home` and `/var` to a single destination for no safety gain.
What the lock adds is timing and attribution for the second case: the clash is
refused before the stream starts rather than after transferring the whole
snapshot, by a message naming the host and pid holding it, and it spans
machines.

```
Already being received by nas.example (pid 3412): /backups/home.20240115T120000
Refusing to start a second transfer to the same path -- both would create the
same subvolume, and the loser only finds out after transferring everything.
```

The lock is taken where the transaction is, in `core/operations.py`, not inside
the endpoint's transfer methods — those are the quoting and stream-contract
surface, exercised by unit tests that have no remote to talk to. One lock body
serves every transport, and each endpoint supplies only the store its locks
live in: a local btrfs target was the one destination with no receive lock at
all until 0.10.0, and two transfers of one snapshot into it both read "absent,
so ours", one committed a verified copy and the other's cleanup deleted it as
its own partial. The lock is held from before the probe that records
authorship through the commit and the cleanup of a failed transfer.

Two more things are held for the span of a receive. The destination's copy of
the parent an increment chains against is pinned on the destination, so a
prune there, from another process or another machine, cannot delete it
mid-send; the pin is released when the receive ends. And every deletion takes
the artifact's receive lock before touching it, so a prune that meets a
snapshot, a raw stream or a snapper slot being received reports it as `being
received by <holder>` and keeps it, never as a leftover it may remove.

A snapper receive clears an `.snapshots/<n>.incoming` left behind by an earlier
run before it opens the slot, and judges it by when it was last written,
against the store's clock and the stale threshold. One written within the
threshold may be a receive still arriving: the slot is refused, not cleared,
and the transfer fails with the reason; a run that is gone leaves it to age
past the threshold, and the next run removes it. An age that cannot be read
keeps the slot.

For snapper the same lock spans **both** halves of the transaction: the receive
into `.snapshots/<n>.incoming` and the rename that publishes it as
`.snapshots/<n>`. A second writer aiming at the same slot must be kept out for
both, or it can publish in between. It is re-entrant so the transfer beneath
finds it already held.

The snapper flow also repoints the endpoint at the `.incoming` directory while
receiving. `lock_root` pins where locks are written for that window, so the lock
is not created inside the slot about to be published and renamed into place
along with it — and it is restored afterwards, so an endpoint reused for another
target does not keep writing locks to the old one.

## What each side does

### Taking a lock

`Endpoint.set_lock` records the pin in memory *and* on the target. The in-memory
set is still maintained because the transfer and prune logic within a single run
reads it directly, and a remote round trip per query would turn a prune into a
conversation.

If the lock **cannot** be recorded, the operation stops by default. It does not
continue with a warning. Continuing would leave the restore running with no
protection at all while a prune elsewhere sees nothing holding the snapshot —
the exact failure this exists to prevent, with a log line where the protection
should be. The error names what to grant:

```
Could not lock root.20240115T120000 on this destination: ...
Refusing to continue unprotected: another process pruning this target would not
see the snapshot as in use and could delete it while it is being read. Make the
destination writable by the account running this, allow that account to elevate
for it, or pass --skip-remote-lock to proceed unprotected on purpose.
```

A destination that is root-owned on a host whose sudo rule allows `btrfs` alone
is the case to know. The lock store elevates with `sudo -n sh`, which that rule
refuses, so the store can be neither written plainly nor elevated for. The
refusal says so, with what sudo answered; it is not waited out and not reported
as contention. The way out that keeps the rule as it is:
make the lock directory once, as root on that host, and give it to the account
that connects:

```bash
mkdir /mnt/backups/.btrfs-backup-ng.locks    # unless it exists
chown -R backup /mnt/backups/.btrfs-backup-ng.locks
chmod 700 /mnt/backups/.btrfs-backup-ng.locks
```

Every lock and pin is then an ordinary file operation by that account, and
nothing is elevated for it, for as long as nothing running as root writes into
that directory: what root makes there is root's, and the refusal comes back for
it. The same refusal is given by a `raw+ssh://` target under `ssh_sudo` whose
sudo rule names file tools and not `sh`. Adding `sh` to the sudo rule works too, and is
full root on that host, which is why the README's rule leaves it out.

### `--skip-remote-lock`

One real setup is not served by that default: a destination the operator can
read but not write. No lock can be recorded there, and none is needed, because
nothing running as that account will be deleting from it either.

`--skip-remote-lock` is how the operator says so. It relaxes exactly one thing:
the abort above becomes a warning that states plainly that the run is
unprotected. It does **not** stop anything from *reading* locks. Every guard
still consults the target, so nothing begins reporting a target as unlocked
without having looked — the false all-clear this whole mechanism exists to
remove.

A target may also carry `skip_remote_lock` in its config, for a destination
that is permanently read-only. The flag wins when both are present.

Failing to *clear* a lock is not the same risk and is only reported: the
heartbeat stops, the lock goes stale, and the next contender breaks it.

### Deleting

Every remote delete path asks the target which snapshots are locked before
deleting anything, and skips those. The answer covers locks taken by any
process, which is the point. Every delete path, on every transport, also takes
the artifact's own receive lock before it touches the artifact, and before any
look at its path, since during a receive the path exists and is the partial. A
held lock is a skip, "being received by <holder>"; a lock that cannot be taken
fails that deletion rather than guessing, unless the operator passed
`--skip-remote-lock`. A snapper slot is asked one more question under that
lock: whether it still holds the copy the plan chose, by the `received_uuid`
the plan recorded for it. snapper reuses numbers, so a slot a run republished
between the plan and the delete is kept, and the pass says what changed.

Three outcomes, kept distinct because they demand different responses:

| Outcome | Meaning | Response |
|---|---|---|
| a set of locked names | the target answered | skip those, delete the rest |
| `RemoteLockBusy` | another process holds it | wait or come back later |
| `RemoteLockUnavailable` | the question could not be asked | delete nothing, say so |

The third is the one worth dwelling on. Neither available answer would be
honest. "Nothing is locked" prunes on an unanswered question and can delete the
snapshot someone is restoring. "Everything is locked" silently skips every
deletion, which is how retention stops running while the operator is told the
prune succeeded. So it raises, and each caller turns it into the report it
already has for a prune that could not run.

### Reporting

`restore --status` and `--unlock` go through `Endpoint._read_locks` and
`_release_locks`. Remote endpoints implement both against the target, so those
commands describe a remote target as accurately as a local one:

```
Active Locks:
----------------------------------------
  Restore locks (from restore operations):
    root.20240115T120000: session abc123
```

A lock whose `info.json` cannot be parsed is still reported, with the holder
shown as `unknown`. "Something holds this and we cannot say what" must never be
rounded down to "nothing holds this".

`--unlock` clears leftover snapshot pins. It decides which pins to clear from
the state it read, and releases exactly those, each by the holder record it was
found in: a pin taken after the read belongs to a restore that is running now,
and is kept, under `--unlock all` as well. Writing the read state back whole,
as the command once did, dropped such a pin along with the leftovers. Addressing
by record is also what lets `--unlock all` clear the one holder it cannot name,
the one whose payload is unreadable; addressed by id, that holder survived
forever and the only remedy was deleting files on the target by hand. A named
session leaves it in place.

It deliberately leaves whole-target locks alone: those belong to an operation
running right now, and the command exists to clear leftovers, not to interrupt
work in progress.

## Holder records beside a lock file

A local location keeps its pins in a lock file, a JSON ledger of
`{snapshot: {locks, parent_locks}}`. A pin there survives the process that took
it, on purpose: an interrupted backup keeps its pin so the source cannot prune a
snapshot a later run still has to send. Nothing in the file said who took a pin
or whether they were still there, so `doctor` could not tell a leftover from a
pin at work.

Since 0.9.16 every pin taken in a lock file also has a holder record beside the
file, in `<lock file>.holders`: the same record a directory store keeps, with
the lock's name, the lock id, hostname, pid and a heartbeat, written and
refreshed by the same machinery, with the same elevation. The file's format is
unchanged. The record is evidence, not protection: it outlives the process as
the pin does, its beat stops with the process, and a record that cannot be
written is a warning, never a failed pin. `restore --unlock` releases the
records of the pins it removes.

`doctor` joins the ledger with the records and reports each pin as held by a
live process, held by a process whose beat has stopped, or held with no record,
which a pin taken by an earlier version looks like. It fixes what it can
prove: an entry for a snapshot that no longer exists, an entry with nothing in
it, a restore pin or a parent pin whose holder is gone, and a dead record in a
directory store. It never touches a pin whose holder is alive, a pin with no
record, or a backup's own pin whose holder is gone, which is kept for the next
run to complete the transfer. `restore --status` shows the same evidence
beside each pin.

## Which targets persist locks

| Target | Persists | Where |
|---|---|---|
| local | yes | lock file beside the backups |
| `ssh://` | yes | lock directory on the remote target |
| `raw+ssh://` | yes | lock directory on the remote target |
| local `raw://` | yes | lock directory beside the streams |

A volume on another host keeps its pins in the lock directory inside its
snapshot directory on that host, the pins it owes as records of their own
(see "Pins a source owes").

`persists_locks` states this per endpoint, and a test asserts the flag cannot
drift from what `set_lock` actually does. Receive locks persist on every
target: in the lock directory for `ssh://` and raw targets, and in
`.btrfs-backup-ng.receiving` beside the lock file for a local one.

## Permissions

Locks live beside the data they protect, so the lock directory inherits that
directory's permissions. Backup destinations are commonly root-owned. The
unprivileged attempt is made first; if the lock directory cannot be created, the
same script is retried elevated.

The rule covers the whole of a lock's life, not the acquire alone. A record
the acquire wrote elevated is root-owned for as long as it exists, so a
heartbeat or a removal whose verdict says it could not write is run again
elevated with the same runner, and one that could write is not. A shared pin's
heartbeat runs the script that wrote its record, so a record removed from under
a live holder returns whole, directories included. Before 0.9.16 only the
acquire elevated: on a root-owned destination every pin and lock went stale
within the window while its holder was still at work, and stayed behind once
the holder was done.

A directory that cannot be created is reported as such and never as contention.
A bare `mkdir` failure looks exactly like losing a race, and reporting it that
way sends an operator hunting for a competing process that does not exist.

If neither attempt works, the operation stops with the message shown above
rather than proceeding unprotected.

## Tuning

| Setting | Default | Meaning |
|---|---|---|
| heartbeat interval | 30s | how often a holder refreshes its lock |
| stale threshold | 180s | age at which a lock is treated as abandoned |
| sweep threshold | 360s | age at which an abandoned holder file is deleted |

The threshold is six heartbeats. A holder has to miss six consecutive refreshes
before another process will break its lock, which tolerates transient network
trouble without leaving a dead lock in place for long.

## Verification

The protocol is exercised against a real filesystem rather than a mock of its
replies — a mock would pass whatever the protocol did. Unit tests run the real
scripts against a local sandbox; the properties below were also confirmed
between two physical machines, with the restore on one host and the prune on
another:

* two restores pin the same snapshot at once, both recorded, both reported
* a prune in a separate process cannot delete a snapshot a restore holds
* the same prune *does* delete an unlocked snapshot, so the refusal is specific
  rather than a prune that was broken
* the prune says which snapshots it skipped and why
* the pin survives one holder leaving and lifts only when the last one goes
* protection lifts when the restore releases
* a killed restore leaves a lock that the next contender breaks after the
  staleness window, rather than locking the target out permanently
* a third process reads the lock state correctly via `restore --status`
* an interrupted restore frees its pin as it exits rather than after the
  staleness window
* an abandoned pin stops blocking after that window and is then swept
