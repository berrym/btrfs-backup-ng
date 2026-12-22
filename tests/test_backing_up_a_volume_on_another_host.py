"""A volume on another host is snapshotted, sent and pruned on that host.

The run is driven from this machine and everything of the volume is asked of
its host: the snapshot is taken there, under the exclusive lock of the lock
store beside the snapshots, and the pins that keep a snapshot until every
target holds it are written to that store.

A pin a source owes outlives the process that took it. A record that lives
only as long as its holder beats is released when the run ends, and a run
that failed is the one whose snapshot must still be there for the next. So a
source's pin is written among the owed pins, which no age and no sweep
removes; it goes when the run that completes the transfer releases it, when
``doctor`` is told to remove one owed to a target that is no longer
configured, or by ``restore --unlock``.

The store's scripts are run here by ``sh`` against a directory, as its host
runs them.
"""

from __future__ import annotations

import getpass
import inspect
import os
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from btrfs_backup_ng import __util__
from btrfs_backup_ng.cli import common
from btrfs_backup_ng.cli import restore as restore_cli
from btrfs_backup_ng.config.schema import TargetConfig, VolumeConfig
from btrfs_backup_ng.core import doctor, remote_source
from btrfs_backup_ng.endpoint import ssh as ssh_module
from btrfs_backup_ng.endpoint.ssh import SSHEndpoint
from btrfs_backup_ng.sshutil import lock as lock_module
from btrfs_backup_ng.sshutil.lock import (
    HOLDERS_DIR_NAME,
    LOCK_DIR_NAME,
    OWED_DIR_NAME,
    RemoteLockBusy,
    RemoteLockManager,
    RemoteLockUnavailable,
    local_manager,
    read_persisted_locks,
    record_pin,
    release_persisted_locks,
)

FAR = "ssh://backup@far.example.net/srv/data"
TARGET = "raw:///backup/far"
REFUSAL = "sudo: a password is required\n"

not_root = pytest.mark.skipif(
    os.geteuid() == 0, reason="root may write where the account here may not"
)


def _sh(script):
    done = subprocess.run(["sh", "-c", script], capture_output=True, text=True)
    return done.returncode, done.stdout, done.stderr


def _refused(script):
    return 1, "", REFUSAL


def _remote(location: Path, hostname: str = "here") -> RemoteLockManager:
    return RemoteLockManager(
        _sh, str(location), hostname=hostname, run_elevated=_refused
    )


@pytest.fixture(params=["as a host runs it", "on this machine"])
def store(request, tmp_path):
    """The store of one location, through each of the two classes that keep
    it: the scripts alone, and the one that creates with descriptors."""
    location = tmp_path / "location"
    location.mkdir()
    if request.param == "on this machine":
        (location / LOCK_DIR_NAME).mkdir(mode=0o700)
        manager = local_manager(location)
    else:
        manager = _remote(location)
    yield manager, location
    _stop(manager)


def _stop(manager) -> None:
    """End the beats of what this manager still holds, without releasing."""
    for key in list(manager._held):
        manager._stop_heartbeat(key)


def _records(location: Path, kind: str) -> list[str]:
    return sorted(
        f"{record.parent.parent.name.rsplit('-', 1)[0]}/{record.name.rsplit('-', 1)[0]}"
        for record in (location / LOCK_DIR_NAME).glob(f"*.lock/{kind}/*")
    )


def _age(location: Path, seconds: int) -> None:
    """Every record in the store, last written ``seconds`` ago."""
    then = time.time() - seconds
    for record in (location / LOCK_DIR_NAME).glob("*.lock/*/*"):
        os.utime(record, (then, then))


class TestAPinThatIsOwed:
    def test_it_is_a_record_of_its_own_beside_the_holders(self, store):
        manager, location = store
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        assert _records(location, OWED_DIR_NAME) == ["snap-s1/raw____backup_far"]
        assert _records(location, HOLDERS_DIR_NAME) == []
        (holder,) = manager.live_locks()["snap-s1"]
        assert holder.durable is True and holder.lock_id == TARGET

    def test_no_age_ends_it_and_no_sweep_removes_it(self, store):
        """What separates it from a holder's record, which is dead once its
        holder has not beaten for long enough."""
        manager, location = store
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        manager.acquire_shared("snap-s2", "restore:a", "restore")
        _stop(manager)
        _age(location, 10 * 365 * 86400)
        live = manager.live_locks()
        assert sorted(live) == ["snap-s1"], live
        assert manager.sweep_dead_holders() == 1
        assert _records(location, OWED_DIR_NAME) == ["snap-s1/raw____backup_far"]
        assert _records(location, HOLDERS_DIR_NAME) == []
        assert sorted(manager.live_locks()) == ["snap-s1"]

    def test_it_is_not_released_when_the_process_ends(self, store, monkeypatch):
        """A holder's record is released at exit; an owed pin registers
        nothing to release."""
        manager, _location = store
        registered = []
        monkeypatch.setattr(
            lock_module, "_register_for_cleanup", lambda *a, **k: registered.append(a)
        )
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        assert registered == []
        manager.acquire_shared("snap-s1", "restore:a", "restore")
        assert len(registered) == 1

    def test_two_targets_owe_two_pins_and_each_releases_its_own(self, store):
        """Keyed by snapshot and target: one target catching up does not
        clear what another is still owed."""
        manager, location = store
        other = "raw:///backup/other"
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        manager.acquire_shared("snap-s1", other, other, durable=True)
        manager.release_shared("snap-s1", TARGET, durable=True)
        assert _records(location, OWED_DIR_NAME) == ["snap-s1/raw____backup_other"]
        (left,) = manager.live_locks()["snap-s1"]
        assert left.lock_id == other

    def test_a_parent_pin_is_kept_apart_from_the_snapshots_own(self, store):
        manager, location = store
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        manager.acquire_shared("snap-s1", f"p:{TARGET}", TARGET, durable=True)
        assert read_persisted_locks(manager) == {
            "s1": {"locks": [TARGET], "parent_locks": [TARGET]}
        }
        manager.release_shared("snap-s1", f"p:{TARGET}", durable=True)
        assert read_persisted_locks(manager) == {"s1": {"locks": [TARGET]}}
        assert _records(location, OWED_DIR_NAME) == ["snap-s1/raw____backup_far"]

    def test_releasing_the_holder_leaves_what_is_owed(self, store):
        """The two records of one pin are two files: the run that fails
        drops its holder and still owes the pin."""
        manager, location = store
        snapshot = SimpleNamespace(get_name=lambda: "s1")
        record_pin(manager, snapshot, TARGET, True, durable=True)
        assert _records(location, OWED_DIR_NAME) == ["snap-s1/raw____backup_far"]
        assert _records(location, HOLDERS_DIR_NAME) == ["snap-s1/raw____backup_far"]
        # One pin, however many records say so.
        assert read_persisted_locks(manager) == {"s1": {"locks": [TARGET]}}
        manager.release_shared("snap-s1", TARGET)
        assert read_persisted_locks(manager) == {"s1": {"locks": [TARGET]}}
        record_pin(manager, snapshot, TARGET, False, durable=True)
        assert read_persisted_locks(manager) == {}
        assert _records(location, OWED_DIR_NAME) == []

    def test_a_pin_that_is_not_owed_writes_no_owed_record(self, store):
        manager, location = store
        snapshot = SimpleNamespace(get_name=lambda: "s1")
        record_pin(manager, snapshot, "restore:a", True)
        assert _records(location, OWED_DIR_NAME) == []
        assert _records(location, HOLDERS_DIR_NAME) == ["snap-s1/restore_a"]

    def test_it_is_read_apart_from_the_holders(self, store):
        manager, _location = store
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        manager.acquire_shared("snap-s1", "restore:a", "restore")
        ((holder, age),) = manager.owed_records()["snap-s1"]
        assert holder.durable and holder.lock_id == TARGET and age is not None
        ((beating, _age_of),) = manager.shared_records()["snap-s1"]
        assert not beating.durable and beating.lock_id == "restore:a"

    def test_restore_unlock_leaves_it_and_a_release_by_record_removes_it(self, store):
        """``restore --unlock`` clears the pins of restores. A backup's pin
        is not one, under ``all`` or by its id; what releases a pin by its
        record (doctor, and the run that owes it) removes the owed record."""
        manager, location = store
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        manager.acquire_shared("snap-s1", f"p:{TARGET}", TARGET, durable=True)
        assert not restore_cli._cleared_by_unlock(TARGET, "all")
        assert not restore_cli._cleared_by_unlock(TARGET, TARGET)
        done = list(release_persisted_locks(manager, read_persisted_locks(manager)))
        assert done == [("s1", {"locks": [TARGET], "parent_locks": [TARGET]}, False)]
        assert read_persisted_locks(manager) == {}
        assert _records(location, OWED_DIR_NAME) == []

    def test_two_machines_owe_two_pins_to_targets_of_one_name(self, tmp_path):
        """Each has a target of its own at ``/mnt/backup``. The one whose
        transfer completes removes its own record and not the other's."""
        location = tmp_path / "location"
        location.mkdir()
        ours, theirs = _remote(location, "here"), _remote(location, "there")
        ours.acquire_shared("snap-s1", "/mnt/backup", "/mnt/backup", durable=True)
        theirs.acquire_shared("snap-s1", "/mnt/backup", "/mnt/backup", durable=True)
        assert len(list((location / LOCK_DIR_NAME).glob("*.lock/owed/*"))) == 2
        assert read_persisted_locks(ours) == {"s1": {"locks": ["/mnt/backup"]}}
        theirs.release_shared("snap-s1", "/mnt/backup", durable=True)
        ((left, _age_of),) = ours.owed_records()["snap-s1"]
        assert left.info["hostname"] == "here"
        assert ours.owes(left) and not theirs.owes(left)
        ours.release_shared("snap-s1", "/mnt/backup", durable=True)
        assert read_persisted_locks(theirs) == {}

    def test_it_is_written_first_and_removed_last(self):
        """So that there is no moment at which a pin that is owed is held
        by a beat alone."""
        calls = []

        class Recording:
            def holds_shared(self, name, lock_id):
                return False

            def acquire_shared(self, name, lock_id, operation="", durable=False):
                calls.append(("owed" if durable else "holder", "taken"))

            def acquire_shared_persistent(self, name, lock_id, operation=""):
                calls.append(("holder", "taken"))

            def release_shared(self, name, lock_id, durable=False):
                calls.append(("owed" if durable else "holder", "released"))

        snapshot = SimpleNamespace(get_name=lambda: "s1")
        record_pin(Recording(), snapshot, TARGET, True, durable=True)
        record_pin(Recording(), snapshot, TARGET, False, durable=True)
        assert calls == [
            ("owed", "taken"),
            ("holder", "taken"),
            ("holder", "released"),
            ("owed", "released"),
        ]

    def test_records_that_cannot_be_read_are_not_merged_into_one(self, store):
        manager, location = store
        manager.acquire_shared("snap-s1", "restore:a", "restore")
        manager.acquire_shared("snap-s1", "restore:b", "restore")
        _stop(manager)
        for record in (location / LOCK_DIR_NAME).glob("*.lock/holders/*"):
            record.write_text("")
        assert read_persisted_locks(manager) == {
            "s1": {"locks": ["unknown", "unknown"]}
        }
        ((_name, released, still),) = release_persisted_locks(
            manager, {"s1": {"locks": ["unknown"]}}
        )
        assert released == {"locks": ["unknown", "unknown"]} and still is False

    @not_root
    def test_a_pin_one_of_whose_records_stayed_is_not_among_the_released(
        self, tmp_path
    ):
        location = tmp_path / "location"
        location.mkdir()
        manager = _remote(location)
        snapshot = SimpleNamespace(get_name=lambda: "s1")
        record_pin(manager, snapshot, TARGET, True, durable=True)
        _stop(manager)
        owed = next((location / LOCK_DIR_NAME).glob("*.lock")) / OWED_DIR_NAME
        owed.chmod(0o555)
        try:
            results = []
            with pytest.raises(RemoteLockUnavailable, match="1 pin"):
                for item in release_persisted_locks(
                    manager, {"s1": {"locks": [TARGET]}}
                ):
                    results.append(item)
            assert results == [("s1", {}, True)]
            assert _records(location, HOLDERS_DIR_NAME) == []
        finally:
            owed.chmod(0o755)

    @not_root
    def test_one_that_could_not_be_removed_is_said_to_stay(self, tmp_path):
        location = tmp_path / "location"
        location.mkdir()
        manager = _remote(location)
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        owed = next((location / LOCK_DIR_NAME).glob("*.lock")) / OWED_DIR_NAME
        owed.chmod(0o555)
        try:
            (holder,) = manager.live_locks()["snap-s1"]
            why = manager.remove_record(holder)
            assert why and "sudo: a password is required" in why
            with pytest.raises(RemoteLockUnavailable, match="still held"):
                list(release_persisted_locks(manager, {"s1": {"locks": [TARGET]}}))
            assert _records(location, OWED_DIR_NAME) == ["snap-s1/raw____backup_far"]
        finally:
            owed.chmod(0o755)

    @not_root
    def test_a_source_whose_store_cannot_be_written_is_not_left_unpinned(
        self, tmp_path
    ):
        """A location that only reads degrades a restore's pin to a notice.
        The pin a source owes is not one that may be missing."""
        location = tmp_path / "location"
        location.mkdir()
        location.chmod(0o555)
        try:
            manager = _remote(location)
            manager.location_is_read_only = lambda: True
            snapshot = SimpleNamespace(get_name=lambda: "s1")
            record_pin(manager, snapshot, "restore:a", True, where="source")
            with pytest.raises(__util__.AbortError, match="Could not lock s1"):
                record_pin(
                    manager, snapshot, TARGET, True, where="source", durable=True
                )
            # Nor is it waived: it is what keeps the snapshot for the target.
            with pytest.raises(__util__.AbortError) as e:
                record_pin(
                    manager,
                    snapshot,
                    TARGET,
                    True,
                    where="source",
                    durable=True,
                    skip_remote_lock=True,
                )
            assert "it is not sent without one" in str(e.value)
            record_pin(
                manager,
                snapshot,
                "restore:b",
                True,
                where="source",
                skip_remote_lock=True,
            )
        finally:
            location.chmod(0o755)


def _volume(**kwargs) -> VolumeConfig:
    return VolumeConfig(path=FAR, snapshot_prefix="far-", **kwargs)


class _Manager:
    """The source's lock store as the snapshot step uses it."""

    def __init__(self, journal, *, refuse=None, busy=0):
        self.journal = journal
        self.refuse = refuse
        self.busy = busy

    def hold(self, name, operation):
        manager = self

        class Held:
            def __enter__(self):
                if manager.refuse is not None:
                    raise manager.refuse
                if manager.busy:
                    manager.busy -= 1
                    raise RemoteLockBusy("held", info={"hostname": "other", "pid": 7})
                manager.journal.append(("locked", name, operation))
                return "acquired"

            def __exit__(self, *exc):
                manager.journal.append(("released", name))
                return False

        return Held()


def _source(*, existing=(), sudo=True, manager=None, rc=0, stderr=b""):
    endpoint = SSHEndpoint.__new__(SSHEndpoint)
    endpoint.hostname = "far.example.net"
    endpoint.config = {
        "username": "backup",
        "ssh_sudo": sudo,
        "source": "/srv/data",
        "path": "/srv/data/.snapshots",
        "snap_prefix": "far-",
        "backup_source": True,
        "timestamp_format": "%Y%m%d-%H%M%S",
    }
    endpoint.journal = []
    endpoint.there = set(existing)
    endpoint._lock_manager = lambda: manager or _Manager(endpoint.journal)

    def run(command, **kwargs):
        command = [str(c) for c in command]
        if command[0] == "sh":
            asked = command[2].split("[ -d ", 1)[1].split(" ]", 1)[0].strip("'")
            endpoint.journal.append(("asked", Path(asked).name))
            verdict = "DIR" if Path(asked).name in endpoint.there else "MISSING"
            return SimpleNamespace(
                returncode=0, stdout=f"{verdict}\n".encode(), stderr=b""
            )
        endpoint.journal.append(("ran", command, sorted(kwargs)))
        if command[:3] == ["btrfs", "subvolume", "snapshot"]:
            if rc == 0:
                endpoint.there.add(Path(command[-1]).name)
            return SimpleNamespace(returncode=rc, stdout=b"", stderr=stderr)
        if command == ["sync"] and endpoint.sync_fails:
            raise subprocess.TimeoutExpired(command, 30)
        return SimpleNamespace(returncode=0, stdout=b"", stderr=b"")

    def elevated(command, max_retries=1, **kwargs):
        endpoint.journal.append(("elevated", max_retries))
        return run(command, **kwargs)

    endpoint.sync_fails = False

    endpoint._exec_remote_command = run
    endpoint._exec_remote_command_with_retry = elevated
    endpoint.add_snapshot = lambda snapshot: endpoint.journal.append(
        ("listed", snapshot.get_name())
    )
    return endpoint


@pytest.fixture
def now(monkeypatch):
    """One second, for every name rendered in a test."""
    moment = time.strptime("20260102-030405", "%Y%m%d-%H%M%S")
    monkeypatch.setattr(__util__.time, "localtime", lambda *a: moment)
    return "far-20260102-030405"


class TestTheSnapshotIsTakenOnItsHost:
    def test_btrfs_is_run_there_under_the_stores_lock(self, now):
        endpoint = _source()
        snapshot = endpoint.snapshot()
        assert snapshot.get_name() == now
        steps = [step[0] for step in endpoint.journal]
        # The name is looked for, and the snapshot made, inside the lock.
        assert steps == [
            "locked",
            "asked",
            "elevated",
            "ran",
            "listed",
            "ran",
            "released",
        ]
        assert endpoint.journal[0][1] == ssh_module.SNAPSHOT_NAME_LOCK
        assert endpoint.journal[1] == ("asked", now)
        # Once: a create whose answer was lost is not made a second time.
        assert endpoint.journal[2] == ("elevated", 0)
        assert endpoint.journal[3][1] == [
            "btrfs",
            "subvolume",
            "snapshot",
            "-r",
            "/srv/data",
            f"/srv/data/.snapshots/{now}",
        ]
        assert endpoint.journal[5][1] == ["sync"]

    def test_nothing_is_run_on_this_machine(self, now, monkeypatch):
        """The base step runs btrfs here, where the same path is another
        subvolume or nothing."""

        def forbidden(*a, **k):
            raise AssertionError("a command was run on this machine")

        monkeypatch.setattr(subprocess, "run", forbidden)
        monkeypatch.setattr(subprocess, "Popen", forbidden)
        monkeypatch.setattr(subprocess, "check_output", forbidden)
        assert _source().snapshot().get_name() == now

    def test_without_sudo_it_is_run_as_the_account(self, now):
        endpoint = _source(sudo=False)
        endpoint.snapshot()
        assert "elevated" not in [step[0] for step in endpoint.journal]

    def test_a_name_that_is_taken_gets_the_next_counter(self, now):
        """Allocated where the snapshots are, inside the lock."""
        endpoint = _source(existing={now, f"{now}_1"})
        snapshot = endpoint.snapshot()
        assert snapshot.get_name() == f"{now}_2"
        created = [s for s in endpoint.journal if s[0] == "ran"][0][1]
        assert created[-1] == f"/srv/data/.snapshots/{now}_2"
        steps = [step[0] for step in endpoint.journal]
        asked = [i for i, step in enumerate(steps) if step == "asked"]
        assert [endpoint.journal[i][1] for i in asked] == [now, f"{now}_1", f"{now}_2"]
        assert steps.index("locked") < asked[0] < asked[-1] < steps.index("ran")
        assert steps.index("ran") < steps.index("released")

    def test_a_sync_that_fails_is_no_failure_of_the_snapshot(self, now, monkeypatch):
        warned = []
        monkeypatch.setattr(
            ssh_module.logger, "warning", lambda text, *args: warned.append(text % args)
        )
        endpoint = _source()
        endpoint.sync_fails = True
        assert endpoint.snapshot().get_name() == now
        steps = [step[0] for step in endpoint.journal]
        assert "listed" in steps and steps[-1] == "released"
        assert len(warned) == 1 and "after the snapshot" in warned[0]

    def test_an_endpoint_without_a_volume_takes_none(self, now):
        endpoint = _source()
        endpoint.config["source"] = None
        with pytest.raises(ValueError, match="source hasn't been set"):
            endpoint.snapshot()
        assert endpoint.journal == []

    def test_a_store_that_cannot_be_written_stops_it_before_anything_is_made(self, now):
        journal: list = []
        refused = RemoteLockUnavailable("the lock directory cannot be written.")
        endpoint = _source(manager=_Manager(journal, refuse=refused))
        with pytest.raises(__util__.AbortError) as e:
            endpoint.snapshot()
        said = str(e.value)
        assert "No snapshot of /srv/data on far.example.net was created" in said
        assert "the lock directory cannot be written. The pins" in said
        assert "a snapshot that could not be pinned is not taken" in said
        assert not [step for step in endpoint.journal if step[0] == "ran"]

    def test_another_run_taking_one_is_waited_for(self, now, monkeypatch):
        monkeypatch.setattr(ssh_module.time, "sleep", lambda seconds: None)
        journal: list = []
        endpoint = _source(manager=_Manager(journal, busy=3))
        endpoint.journal = journal
        assert endpoint.snapshot().get_name() == now

    def test_and_not_for_ever(self, now, monkeypatch):
        monkeypatch.setattr(ssh_module.time, "sleep", lambda seconds: None)
        monkeypatch.setattr(ssh_module, "SNAPSHOT_LOCK_WAIT", 0.0)
        journal: list = []
        endpoint = _source(manager=_Manager(journal, busy=10**6))
        with pytest.raises(__util__.AbortError) as e:
            endpoint.snapshot()
        assert "Another run is taking a snapshot" in str(e.value)
        assert "other, pid 7" in str(e.value) and "No snapshot was created" in str(
            e.value
        )
        assert not [step for step in endpoint.journal if step[0] == "ran"]

    def test_btrfs_refusing_is_said_and_the_lock_let_go(self, now):
        endpoint = _source(rc=1, stderr=b"ERROR: cannot snapshot: Read-only\n")
        with pytest.raises(__util__.AbortError) as e:
            endpoint.snapshot()
        assert "was not created: btrfs exited 1. ERROR: cannot snapshot" in str(e.value)
        steps = [step[0] for step in endpoint.journal]
        assert steps[-1] == "released" and "listed" not in steps

    def test_a_name_that_cannot_be_looked_at_is_not_taken_for_free(self, now):
        """``btrfs subvolume snapshot`` onto a name that exists makes the
        snapshot inside it."""
        endpoint = _source()
        run = endpoint._exec_remote_command

        def unseen(command, **kwargs):
            if command[0] == "sh":
                return SimpleNamespace(returncode=255, stdout=b"", stderr=b"gone")
            return run(command, **kwargs)

        endpoint._exec_remote_command = unseen
        with pytest.raises(__util__.AbortError, match="Could not look at"):
            endpoint.snapshot()
        assert not [step for step in endpoint.journal if step[0] == "ran"]

    def test_the_source_of_a_backup_owes_its_pins(self, monkeypatch):
        seen = []
        monkeypatch.setattr(lock_module, "record_pin", lambda *a, **k: seen.append(k))
        snapshot = SimpleNamespace(locks=set(), parent_locks=set())
        endpoint = _source()
        endpoint.set_lock(snapshot, TARGET, True)
        assert seen[-1]["durable"] is True and seen[-1]["where"] == "source"
        # A target, and a source that is restored from, hold theirs only
        # while they run.
        endpoint.config["backup_source"] = False
        endpoint.config["source"] = "/srv/data"
        endpoint.set_lock(snapshot, "restore:a", True)
        assert seen[-1]["durable"] is False and seen[-1]["where"] == "destination"

    def test_a_listing_carries_the_pins_this_machine_owes(self, tmp_path):
        """What the run reconciles from. Without them every pin a failed run
        left stayed in the store: nothing that could release it saw it."""
        location = tmp_path / "location"
        location.mkdir()
        ours, theirs = _remote(location, "here"), _remote(location, "there")
        ours.acquire_shared("snap-far-1", TARGET, TARGET, durable=True)
        ours.acquire_shared("snap-far-1", f"p:{TARGET}", TARGET, durable=True)
        theirs.acquire_shared("snap-far-2", "/mnt/backup", "/mnt/backup", durable=True)
        ours.acquire_shared("snap-far-2", "restore:a", "restore")
        _stop(ours)
        endpoint = _source(manager=ours)
        listed = [
            SimpleNamespace(get_name=lambda n=n: n, locks=set(), parent_locks=set())
            for n in ("far-1", "far-2", "far-3")
        ]
        endpoint._load_owed_pins_into(listed)
        assert (listed[0].locks, listed[0].parent_locks) == ({TARGET}, {TARGET})
        # Another machine's pin is that machine's to release, and a restore
        # in progress is nothing a backup reconciles.
        assert (listed[1].locks, listed[1].parent_locks) == (set(), set())
        assert (listed[2].locks, listed[2].parent_locks) == (set(), set())
        # Both still keep their snapshots from a prune, which reads the store.
        assert sorted(ours.live_locks()) == ["snap-far-1", "snap-far-2"]

    def test_only_the_source_of_a_backup_lists_with_them(self):
        text = inspect.getsource(SSHEndpoint.list_snapshots)
        guarded = text.index('if self.config.get("backup_source"):')
        assert guarded < text.index("self._load_owed_pins_into(scoped)")
        assert text.count("_load_owed_pins_into") == 1

    def test_a_store_that_cannot_be_read_does_not_stop_the_listing(self, monkeypatch):
        warned = []
        monkeypatch.setattr(
            ssh_module.logger, "warning", lambda text, *args: warned.append(text % args)
        )

        def broken():
            raise RemoteLockUnavailable("the store is gone")

        endpoint = _source()
        endpoint._lock_manager = broken
        listed = [SimpleNamespace(get_name=lambda: "far-1", locks=set())]
        endpoint._load_owed_pins_into(listed)
        assert listed[0].locks == set()
        assert len(warned) == 1 and "could not be read" in warned[0]

    def test_no_test_file_is_put_among_its_snapshots(self):
        endpoint = _source()
        assert endpoint._no_write_test() is True
        endpoint.config["backup_source"] = False
        assert endpoint._no_write_test() is False
        endpoint.config["read_only"] = True
        assert endpoint._no_write_test() is True


class _Here:
    """A host that is this machine: its scripts run by ``sh``."""

    def __init__(self, *, sudo_sh=False, username="backup"):
        self.config = {"ssh_sudo": True, "username": username}
        self.sudo_sh = sudo_sh
        self.ran: list[list[str]] = []

    def subvolume_identity(self, path):
        return {"uuid": "u"}

    def _exec_remote_command(self, command, **kwargs):
        command = [str(c) for c in command]
        self.ran.append(command)
        if command[:3] == ["sudo", "-n", "sh"]:
            if self.sudo_sh:
                return SimpleNamespace(returncode=0, stdout=b"ELEVATED\n", stderr=b"")
            return SimpleNamespace(returncode=1, stdout=b"", stderr=REFUSAL.encode())
        done = subprocess.run(command, capture_output=True)
        return SimpleNamespace(
            returncode=done.returncode, stdout=done.stdout, stderr=done.stderr
        )

    _exec_remote_command_with_retry = _exec_remote_command


def _on(base: Path, snapshot_dir: str = ".snapshots") -> VolumeConfig:
    return VolumeConfig(
        path=f"ssh://backup@far{base}/data",
        snapshot_prefix="far-",
        snapshot_dir=snapshot_dir,
    )


class TestTheDirectoryItsSnapshotsGoInto:
    def test_it_is_made_below_the_volume(self, tmp_path):
        (tmp_path / "data").mkdir()
        volume = _on(tmp_path, "kept/snapshots")
        remote_source.ensure_snapshot_dir(_Here(), volume)
        made = tmp_path / "data" / "kept" / "snapshots"
        assert made.is_dir()
        assert (made.stat().st_mode & 0o777, made.parent.stat().st_mode & 0o777) == (
            0o700,
            0o700,
        )

    def test_one_that_is_there_is_left_as_it_is(self, tmp_path):
        there = tmp_path / "data" / ".snapshots"
        there.mkdir(parents=True)
        there.chmod(0o755)
        host = _Here()
        remote_source.ensure_snapshot_dir(host, _on(tmp_path))
        assert there.stat().st_mode & 0o777 == 0o755
        assert not [c for c in host.ran if "mkdir" in " ".join(c)]

    def test_below_an_absolute_snapshot_dir_only_the_volumes_own(self, tmp_path):
        (tmp_path / "data").mkdir()
        (tmp_path / "snaps").mkdir()
        volume = _on(tmp_path, str(tmp_path / "snaps"))
        remote_source.ensure_snapshot_dir(_Here(), volume)
        assert (tmp_path / "snaps" / "data").is_dir()

    def test_the_base_of_an_absolute_one_is_never_made(self, tmp_path):
        (tmp_path / "data").mkdir()
        volume = _on(tmp_path, str(tmp_path / "snaps"))
        with pytest.raises(__util__.AbortError, match="most likely not mounted"):
            remote_source.ensure_snapshot_dir(_Here(), volume)
        assert sorted(p.name for p in tmp_path.iterdir()) == ["data"]

    def test_it_is_not_made_through_a_link(self, tmp_path):
        (tmp_path / "data").mkdir()
        (tmp_path / "elsewhere").mkdir()
        (tmp_path / "data" / "kept").symlink_to(tmp_path / "elsewhere")
        with pytest.raises(__util__.AbortError, match="is a symbolic link"):
            remote_source.ensure_snapshot_dir(_Here(), _on(tmp_path, "kept/snaps"))
        assert list((tmp_path / "elsewhere").iterdir()) == []

    def test_another_run_making_it_first_is_not_a_refusal(self, tmp_path, monkeypatch):
        """Two runs that start together both find it missing. The one whose
        mkdir comes second finds it there."""
        import shutil

        real = shutil.which("mkdir")
        shim = tmp_path / "bin"
        shim.mkdir()
        (shim / "mkdir").write_text(f'#!/bin/sh\n{real} "$@"\nexit 1\n')
        (shim / "mkdir").chmod(0o755)
        (tmp_path / "data").mkdir()
        monkeypatch.setenv("PATH", f"{shim}:{os.environ['PATH']}")
        remote_source.ensure_snapshot_dir(_Here(), _on(tmp_path, "kept/snaps"))
        assert (tmp_path / "data" / "kept" / "snaps").is_dir()

    def test_a_link_put_there_after_the_look_is_not_gone_through(
        self, tmp_path, monkeypatch
    ):
        """The component is made by a mkdir that fails on anything that is
        there, and what is there afterwards has to be no link."""
        import shutil

        real, link = shutil.which("mkdir"), shutil.which("ln")
        shim = tmp_path / "bin"
        shim.mkdir()
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        (shim / "mkdir").write_text(
            "#!/bin/sh\n"
            "for last; do :; done\n"
            f'case "$last" in */kept) {link} -s {elsewhere} "$last";; esac\n'
            f'exec {real} "$@"\n'
        )
        (shim / "mkdir").chmod(0o755)
        (tmp_path / "data").mkdir()
        monkeypatch.setenv("PATH", f"{shim}:{os.environ['PATH']}")
        with pytest.raises(__util__.AbortError):
            remote_source.ensure_snapshot_dir(_Here(), _on(tmp_path, "kept/snaps"))
        assert (tmp_path / "data" / "kept").is_symlink()
        assert list(elsewhere.iterdir()) == []

    def test_one_that_does_not_lie_below_the_volume_is_not_made(self, tmp_path):
        (tmp_path / "data").mkdir()
        volume = _on(tmp_path, "../beside")
        with pytest.raises(__util__.AbortError, match="does not lie below"):
            remote_source.ensure_snapshot_dir(_Here(), volume)
        (problem,) = remote_source.readiness(_Here(), volume)
        assert "does not lie below" in problem
        assert sorted(p.name for p in tmp_path.iterdir()) == ["data"]

    def test_doctor_sees_the_link_a_run_would_refuse(self, tmp_path):
        (tmp_path / "data").mkdir()
        (tmp_path / "elsewhere").mkdir()
        (tmp_path / "data" / "kept").symlink_to(tmp_path / "elsewhere")
        (problem,) = remote_source.readiness(_Here(), _on(tmp_path, "kept/snaps"))
        assert "is not created through it" in problem

    @pytest.mark.parametrize("name", ["with space", "it's; $(touch x) `y`"])
    def test_a_name_a_shell_would_split_or_run(self, tmp_path, name):
        base = tmp_path / name
        (base / "data").mkdir(parents=True)
        remote_source.ensure_snapshot_dir(_Here(), _on(base))
        assert (base / "data" / ".snapshots").is_dir()
        assert sorted(p.name for p in tmp_path.iterdir()) == [name]

    @not_root
    def test_where_the_account_may_not_the_commands_are_named(self, tmp_path):
        """btrfs is what is elevated on the host, and a directory is not
        made with it."""
        (tmp_path / "data").mkdir()
        snaps = tmp_path / "snaps"
        snaps.mkdir()
        snaps.chmod(0o555)
        try:
            host = _Here()
            volume = _on(tmp_path, str(snaps))
            with pytest.raises(__util__.AbortError) as e:
                remote_source.ensure_snapshot_dir(host, volume)
            said, path, account = str(e.value), f"{snaps}/data", getpass.getuser()
            assert f"may not create it below {snaps}" in said
            # The account is the one the connection runs as, asked there.
            assert f"mkdir -p {path}; chown {account} {path}; chmod 700 {path}." in said
            assert "Nothing was created." in said
            assert not [c for c in host.ran if c[0] == "sudo"]
            assert list(snaps.iterdir()) == []
        finally:
            snaps.chmod(0o755)


class TestWhatDoctorAsksOfTheHost:
    def test_a_volume_that_can_be_backed_up(self, tmp_path):
        (tmp_path / "data" / ".snapshots").mkdir(parents=True)
        host = _Here()
        assert remote_source.readiness(host, _on(tmp_path)) == []
        assert sorted(p.name for p in (tmp_path / "data").iterdir()) == [".snapshots"]

    def test_one_never_backed_up_whose_directory_can_be_made(self, tmp_path):
        (tmp_path / "data").mkdir()
        assert remote_source.readiness(_Here(), _on(tmp_path, "kept/snaps")) == []
        assert list((tmp_path / "data").iterdir()) == []

    @not_root
    def test_one_whose_directory_cannot_be_made(self, tmp_path):
        (tmp_path / "data").mkdir()
        snaps = tmp_path / "snaps"
        snaps.mkdir()
        snaps.chmod(0o555)
        try:
            (problem,) = remote_source.readiness(_Here(), _on(tmp_path, str(snaps)))
            assert f"mkdir -p {snaps}/data; chown {getpass.getuser()} " in problem
        finally:
            snaps.chmod(0o755)

    @not_root
    def test_a_lock_store_nobody_may_write_is_a_backup_that_does_not_run(
        self, tmp_path
    ):
        there = tmp_path / "data" / ".snapshots"
        there.mkdir(parents=True)
        there.chmod(0o555)
        try:
            volume = _on(tmp_path)
            (problem,) = remote_source.readiness(_Here(), volume)
            store = f"{there}/{LOCK_DIR_NAME}"
            assert "would be refused before its snapshot is taken" in problem
            assert f"mkdir {store} (unless it exists)" in problem
            assert "sudo: a password is required" in problem
            # Where the store may elevate, it can write there.
            assert remote_source.readiness(_Here(sudo_sh=True), volume) == []
        finally:
            there.chmod(0o755)

    @not_root
    def test_a_lock_directory_given_to_the_account_is_enough(self, tmp_path):
        """What the refusal asks for: the directory is root's, the lock
        directory in it the account's."""
        there = tmp_path / "data" / ".snapshots"
        (there / LOCK_DIR_NAME).mkdir(parents=True)
        there.chmod(0o555)
        try:
            host = _Here()
            assert remote_source.readiness(host, _on(tmp_path)) == []
            assert not [c for c in host.ran if c[0] == "sudo"]
        finally:
            there.chmod(0o755)

    def test_something_else_under_the_stores_name(self, tmp_path):
        there = tmp_path / "data" / ".snapshots"
        there.mkdir(parents=True)
        (there / LOCK_DIR_NAME).write_text("")
        (problem,) = remote_source.readiness(_Here(), _on(tmp_path))
        assert "is not a directory" in problem

    def _doctor(self, volume, endpoint, present=True):
        checker = doctor.Doctor.__new__(doctor.Doctor)
        checker.config = SimpleNamespace(get_enabled_volumes=lambda: [volume])
        checker._remote_sources = {volume.path: (endpoint, present)}
        return checker

    def test_doctor_reports_what_would_refuse_it(self, tmp_path, monkeypatch):
        volume = _on(tmp_path)
        volume.targets = [TargetConfig(path="ssh://other/backup")]
        monkeypatch.setattr(
            remote_source, "readiness", lambda endpoint, v: ["the store is root's"]
        )
        found = self._doctor(volume, object())._check_volume_paths()
        assert [f.severity for f in found] == [doctor.DiagnosticSeverity.ERROR] * 2
        assert "is not supported yet" in found[0].message
        assert found[1].message == "the store is root's"
        monkeypatch.setattr(remote_source, "readiness", lambda endpoint, v: [])
        volume.targets = [TargetConfig(path="/backup")]
        (fine,) = self._doctor(volume, object())._check_volume_paths()
        assert fine.severity is doctor.DiagnosticSeverity.OK

    def test_a_host_that_cannot_be_asked_is_an_error_not_an_all_clear(
        self, tmp_path, monkeypatch
    ):
        volume = _on(tmp_path)

        def refused(v, kwargs, **more):
            raise __util__.AbortError("far is not reachable")

        monkeypatch.setattr(common, "open_remote_source", refused)
        checker = doctor.Doctor.__new__(doctor.Doctor)
        checker.config = SimpleNamespace(get_enabled_volumes=lambda: [volume])
        (found,) = checker._check_volume_paths()
        assert found.severity is doctor.DiagnosticSeverity.ERROR
        assert "could not be examined: far is not reachable" in found.message
        (locks,) = checker._check_stale_locks()
        assert locks.severity is doctor.DiagnosticSeverity.WARN
        assert "Could not examine the locks" in locks.message

    def test_it_is_opened_to_read_and_once(self, tmp_path, monkeypatch):
        volume = _on(tmp_path)
        opened = []

        def open_it(v, kwargs, **more):
            opened.append((v.path, kwargs, more))
            return object(), False

        monkeypatch.setattr(common, "open_remote_source", open_it)
        monkeypatch.setattr(remote_source, "readiness", lambda endpoint, v: [])
        checker = doctor.Doctor.__new__(doctor.Doctor)
        checker.config = SimpleNamespace(get_enabled_volumes=lambda: [volume])
        checker._check_volume_paths()
        # Never backed up: there is no store to examine yet.
        assert checker._check_stale_locks()[0].message == "No locks held"
        assert opened == [(volume.path, {"snap_prefix": "far-"}, {})]

    def test_a_pin_owed_to_a_target_no_longer_configured(self, tmp_path):
        location = tmp_path / "location"
        location.mkdir()
        manager = _remote(location)
        gone = "raw:///backup/gone"
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        manager.acquire_shared("snap-s1", f"p:{TARGET}", TARGET, durable=True)
        manager.acquire_shared("snap-s2", gone, gone, durable=True)
        manager.acquire_shared("snap-s2", f"p:{gone}", gone, durable=True)
        volume = _on(tmp_path)
        volume.targets = [TargetConfig(path=TARGET)]
        endpoint = SimpleNamespace(_lock_manager=lambda: manager)
        found = self._doctor(volume, endpoint)._check_stale_locks()
        kept = [f for f in found if not f.fixable]
        fixable = [f for f in found if f.fixable]
        assert len(kept) == 2 and len(fixable) == 2
        assert all(f.severity is doctor.DiagnosticSeverity.INFO for f in kept)
        assert all("s1" in f.message and TARGET in f.message for f in kept)
        assert all(
            f.severity is doctor.DiagnosticSeverity.WARN
            and "which is not a target of" in f.message
            and gone in f.message
            for f in fixable
        )
        for item in fixable:
            assert item.fix_action() is True
        assert read_persisted_locks(manager) == {
            "s1": {"locks": [TARGET], "parent_locks": [TARGET]}
        }

    @pytest.mark.parametrize(
        "configured, pinned",
        [
            ("raw:///backup/far/", "raw:///backup/far"),
            ("raw:///backup//far", "raw:///backup/far"),
            ("/backup/x/../far/", "/backup/far"),
        ],
    )
    def test_a_target_is_known_by_the_id_it_pins_under(
        self, tmp_path, configured, pinned
    ):
        """Not by the string in the file. Compared as written, a trailing
        slash made every pin of a failed transfer one to remove."""
        location = tmp_path / "location"
        location.mkdir()
        manager = _remote(location)
        manager.acquire_shared("snap-s1", pinned, pinned, durable=True)
        volume = _on(tmp_path)
        volume.targets = [TargetConfig(path=configured)]
        endpoint = SimpleNamespace(_lock_manager=lambda: manager)
        (found,) = self._doctor(volume, endpoint)._check_stale_locks()
        assert not found.fixable
        assert found.severity is doctor.DiagnosticSeverity.INFO

    def test_a_target_whose_id_is_not_known_makes_no_pin_removable(
        self, tmp_path, monkeypatch
    ):
        location = tmp_path / "location"
        location.mkdir()
        manager = _remote(location)
        manager.acquire_shared("snap-s1", "raw:///backup/gone", "x", durable=True)
        volume = _on(tmp_path)
        volume.targets = [TargetConfig(path=TARGET)]
        monkeypatch.setattr(doctor.Doctor, "_target_ids", staticmethod(lambda v: None))
        endpoint = SimpleNamespace(_lock_manager=lambda: manager)
        (found,) = self._doctor(volume, endpoint)._check_stale_locks()
        assert not found.fixable

    def test_another_machines_pin_is_shown_and_left(self, tmp_path):
        """Its targets are not this configuration's, and say nothing here."""
        location = tmp_path / "location"
        location.mkdir()
        _remote(location, "there").acquire_shared(
            "snap-s1", "/mnt/backup", "/mnt/backup", durable=True
        )
        volume = _on(tmp_path)
        volume.targets = [TargetConfig(path=TARGET)]
        endpoint = SimpleNamespace(_lock_manager=lambda: _remote(location, "here"))
        (found,) = self._doctor(volume, endpoint)._check_stale_locks()
        assert not found.fixable and "by a run on there" in found.message
        assert len(list((location / LOCK_DIR_NAME).glob("*.lock/owed/*"))) == 1

    def test_a_record_that_cannot_be_read_is_owed_and_left(self, tmp_path):
        location = tmp_path / "location"
        location.mkdir()
        manager = _remote(location)
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        (record,) = (location / LOCK_DIR_NAME).glob("*.lock/owed/*")
        record.write_text("")
        volume = _on(tmp_path)
        endpoint = SimpleNamespace(_lock_manager=lambda: manager)
        (found,) = self._doctor(volume, endpoint)._check_stale_locks()
        assert not found.fixable
        assert found.severity is doctor.DiagnosticSeverity.WARN
        assert "cannot be read" in found.message and record.exists()

    @not_root
    def test_a_fix_whose_record_stays_is_not_done(self, tmp_path):
        location = tmp_path / "location"
        location.mkdir()
        manager = _remote(location)
        manager.acquire_shared("snap-s1", TARGET, TARGET, durable=True)
        owed = next((location / LOCK_DIR_NAME).glob("*.lock")) / OWED_DIR_NAME
        owed.chmod(0o555)
        try:
            volume = _on(tmp_path)
            endpoint = SimpleNamespace(_lock_manager=lambda: manager)
            (found,) = self._doctor(volume, endpoint)._check_stale_locks()
            assert found.fixable and found.fix_action() is False
        finally:
            owed.chmod(0o755)


class TestOpeningIt:
    @pytest.fixture
    def opened(self, monkeypatch):
        seen: dict = {"made": 0}

        class Fake:
            def __init__(self, config):
                self.config = config

            def prepare(self):
                pass

        def choose(spec, config, source=False):
            seen.update(config=dict(config), source=source)
            return Fake(config)

        from btrfs_backup_ng import endpoint as endpoint_package

        monkeypatch.setattr(endpoint_package, "choose_endpoint", choose)
        monkeypatch.setattr(remote_source, "check", lambda e, v: None)
        monkeypatch.setattr(remote_source, "has_snapshot_dir", lambda e, v: False)
        monkeypatch.setattr(
            remote_source,
            "ensure_snapshot_dir",
            lambda e, v: seen.update(made=seen["made"] + 1),
        )
        return seen

    def test_to_read_it_nothing_is_written_or_made(self, opened):
        _endpoint, there = common.open_remote_source(_volume(), {})
        assert there is False and opened["made"] == 0
        assert opened["config"].get("read_only") is True
        assert "backup_source" not in opened["config"]

    def test_to_send_or_prune_it_is_the_source_of_a_backup(self, opened):
        _endpoint, there = common.open_remote_source(_volume(), {}, write=True)
        assert there is False and opened["made"] == 0
        assert opened["config"].get("backup_source") is True
        assert "read_only" not in opened["config"]

    def test_to_snapshot_it_its_directory_is_made(self, opened):
        _endpoint, there = common.open_remote_source(_volume(), {}, create=True)
        assert there is True and opened["made"] == 1
        assert opened["config"].get("backup_source") is True

    def test_a_real_endpoint_keeps_what_it_is(self, monkeypatch):
        monkeypatch.setattr(SSHEndpoint, "_get_ssh_password", lambda *a, **k: None)
        from btrfs_backup_ng import endpoint as endpoint_package

        built = endpoint_package.choose_endpoint(
            FAR,
            {
                "path": "/srv/data/.snapshots",
                "backup_source": True,
                "ssh_password_fallback": False,
            },
            source=True,
        )
        assert built.config["backup_source"] is True
        assert built._no_write_test() is True


class TestATargetOnAnotherHostToo:
    """The one pair not served: its stream would pass from one ssh
    connection into another through this machine."""

    @pytest.mark.parametrize(
        "target, served",
        [
            ("/backup/far", True),
            ("raw:///backup/far", True),
            ("raw+ssh://nas/backup/far", True),
            ("ssh://nas/backup/far", False),
        ],
    )
    def test_which_targets_are_served(self, target, served):
        volume = _volume()
        volume.targets = [TargetConfig(path=target)]
        said = remote_source.unserved_targets(volume)
        assert (said == []) is served
        if served:
            common.refuse_remote_to_remote(volume, volume.targets[0])
        else:
            assert target in said[0] and "is not supported yet" in said[0]
            with pytest.raises(__util__.AbortError, match="is not supported yet"):
                common.refuse_remote_to_remote(volume, volume.targets[0])

    def test_a_volume_on_this_machine_sends_anywhere(self):
        volume = VolumeConfig(path="/srv/data")
        volume.targets = [TargetConfig(path="ssh://nas/backup/far")]
        assert remote_source.unserved_targets(volume) == []
        common.refuse_remote_to_remote(volume, volume.targets[0])
