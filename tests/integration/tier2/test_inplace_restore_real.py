"""Tier 2: ``restore --volume PATH --in-place`` on real btrfs.

One volume, mounted by hand at a mount point of its own with options fstab
does not know, its snapshots in a subvolume outside it, a btrfs target and a
raw target. The command is run as a program each time: it moves itself into a
mount namespace of its own, and what it does to the mounts of everybody else
is read from the mount table this test sees.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from .conftest import requires_btrfs

pytestmark = [pytest.mark.tier2, requires_btrfs]

PREFIX = "home-"
WORKSPACE = ".btrfs-backup-ng.replaced"


#: Runs the command in this process with something happening at the chosen one
#: of the steps that change anything: a signal before or after it, or the step
#: failing.
DRIVER = """
import os, signal, sys
from btrfs_backup_ng.core import inplace, subvolumes
at, when = int(os.environ.get("BBNG_AT", 0)), os.environ.get("BBNG_WHEN")
signum, count = int(os.environ.get("BBNG_SIGNAL", 0)), 0

def wrapped(owner, name, counted=lambda *a: True):
    real = getattr(owner, name)
    def step(*args, **kwargs):
        global count
        if not counted(*args):
            return real(*args, **kwargs)
        count += 1
        if count != at:
            return real(*args, **kwargs)
        if when == "before":
            if not signum:
                raise OSError(28, "No space left on device")
            os.kill(os.getpid(), signum)
        try:
            return real(*args, **kwargs)
        finally:
            if when == "after":
                os.kill(os.getpid(), signum)
    setattr(owner, name, step)

if at:
    wrapped(inplace, "exchange")
    wrapped(inplace.InPlace, "_write")
    wrapped(inplace.Host, "run", lambda self, *c: c[0] in ("mount", "umount"))
    wrapped(subvolumes, "create_snapshot")
    wrapped(subvolumes, "delete_subvolume")
from btrfs_backup_ng.__main__ import main
try:
    code = main()
finally:
    print("STEPS", count, flush=True)
sys.exit(code)
"""


def _sh(*command: str, ok: bool = True) -> subprocess.CompletedProcess[str]:
    done = subprocess.run(command, capture_output=True, text=True)
    assert not ok or done.returncode == 0, f"{command}: {done.stdout}{done.stderr}"
    return done


def _device(mount_point: Path) -> str:
    return _sh("findmnt", "-n", "-o", "SOURCE", str(mount_point)).stdout.strip()


def _mounts(mount_point: Path) -> list[dict[str, str]]:
    """The lines of this process's mount table for ``mount_point``."""
    found = []
    with open("/proc/self/mountinfo") as table:
        for line in table:
            before, _, after = line.rstrip("\n").partition(" - ")
            fields, filesystem = before.split(" "), after.split(" ")
            if fields[4] == str(mount_point):
                found.append(
                    {
                        "root": fields[3],
                        "options": fields[5],
                        "type": filesystem[0],
                        "super": filesystem[2],
                    }
                )
    return found


def _but_number(options: str) -> list[str]:
    return [o for o in options.split(",") if not o.startswith("subvolid=")]


def _uuid(path: Path) -> str:
    show = _sh("btrfs", "subvolume", "show", str(path)).stdout
    return next(
        line.split(":", 1)[1].strip()
        for line in show.splitlines()
        if line.strip().startswith("UUID:")
    )


def _id(path: Path) -> int:
    return int(_sh("btrfs", "inspect-internal", "rootid", str(path)).stdout)


class _Rig:
    def __init__(self, source: Path, dest: Path, tmp_path: Path):
        self.top = source
        self.device = _device(source)
        self.home = tmp_path / "home"
        self.anchor = source / "anchor"
        self.history = self.anchor / "home"
        self.btrfs = dest / "btrfs"
        self.raw = dest / "raw"
        self.home.mkdir()
        self.btrfs.mkdir()
        self.raw.mkdir()
        _sh("btrfs", "subvolume", "create", str(source / "vol"))
        _sh("btrfs", "subvolume", "create", str(self.anchor))
        self.mount()
        self.config = tmp_path / "config.toml"
        self.write_config()
        runtime = tmp_path / "runtime"
        runtime.mkdir(mode=0o700)
        self.env = {**os.environ, "COLUMNS": "200", "XDG_RUNTIME_DIR": str(runtime)}

    def write_config(self, snapshot_dir: str | None = None, guard: bool = True):
        uuid = _uuid(self.anchor) if guard else None
        self.config.write_text(
            f'[global]\nsnapshot_dir = "{snapshot_dir or self.anchor}"\n'
            + (f'snapshot_dir_subvolume = "{uuid}"\n' if uuid else "")
            + ""
            '\n[global.retention]\nmin = "0s"\nkeep = 50\n'
            f'\n[[volumes]]\npath = "{self.home}"\nsnapshot_prefix = "{PREFIX}"\n'
            f'\n[[volumes.targets]]\npath = "{self.btrfs}"\n'
            f'\n[[volumes.targets]]\npath = "raw://{self.raw}"\n'
        )

    def mount(self, at: Path | None = None) -> None:
        _sh(
            "mount",
            "-o",
            "subvol=vol,noatime,compress=zstd:3",
            self.device,
            str(at or self.home),
        )

    def unmount_all(self) -> None:
        for _ in range(4):
            if _sh("umount", str(self.home), ok=False).returncode:
                break

    def command(self, *args: str, cwd: str = "/") -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "btrfs_backup_ng", "-c", str(self.config), *args],
            capture_output=True,
            text=True,
            env=self.env,
            cwd=cwd,
            timeout=300,
        )

    def driven(self, *args: str, env: dict) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-c", DRIVER, "-c", str(self.config)]
            + ["restore", "--volume", str(self.home), "--in-place", *args],
            capture_output=True,
            text=True,
            env={**self.env, **env},
            cwd="/",
            timeout=300,
        )

    def shows(self) -> str:
        """What the mount point shows: the volume as it was (``old``), the
        restored one (``new``), or nothing mounted (``unmounted``)."""
        mounted = [m for m in _mounts(self.home) if m["type"] == "btrfs"]
        if not mounted:
            return "unmounted"
        assert len(mounted) == 1 and mounted[0]["root"] == "/vol", mounted
        assert "noatime" in mounted[0]["options"]
        return "old" if (self.home / "after-the-backups").exists() else "new"

    def run(self) -> str:
        """One ``run``; the name of the snapshot it took."""
        before = set(self.names(self.history))
        time.sleep(1.1)  # names are to the second
        done = self.command("run")
        assert done.returncode == 0, done.stdout + done.stderr
        (name,) = set(self.names(self.history)) - before
        return name

    def in_place(self, *args: str, cwd: str = "/") -> subprocess.CompletedProcess[str]:
        return self.command(
            "restore", "--volume", str(self.home), "--in-place", *args, cwd=cwd
        )

    def names(self, directory: Path) -> list[str]:
        if not directory.is_dir():
            return []
        return sorted(p.name for p in directory.iterdir() if p.name.startswith(PREFIX))

    def kept(self) -> list[Path]:
        workspace = self.anchor / WORKSPACE
        if not workspace.is_dir():
            return []
        return sorted(p for p in workspace.iterdir() if p.is_dir())

    def journal(self) -> dict:
        return json.loads((self.anchor / WORKSPACE / "home.json").read_text())

    def parent_at_btrfs(self, name: str) -> str | None:
        show = _sh("btrfs", "subvolume", "show", str(self.btrfs / name)).stdout
        parent = next(
            line.split(":", 1)[1].strip()
            for line in show.splitlines()
            if line.strip().startswith("Parent UUID")
        )
        for copy in self.btrfs.iterdir():
            if copy.name.startswith(PREFIX) and _uuid(copy) == parent:
                return copy.name
        return None


@pytest.fixture
def rig(btrfs_source_and_dest, tmp_path):
    rig = _Rig(*btrfs_source_and_dest, tmp_path)
    try:
        yield rig
    finally:
        rig.unmount_all()


def _two_backups(rig: _Rig) -> tuple[str, str]:
    (rig.home / "first").write_text("one")
    s1 = rig.run()
    (rig.home / "first").write_text("changed")
    (rig.home / "second").write_text("two")
    s2 = rig.run()
    return s1, s2


def test_the_volume_is_replaced_and_everything_else_is_as_it_was(rig: _Rig):
    s1, s2 = _two_backups(rig)
    (rig.home / "after-the-backups").write_text("three")
    before = _mounts(rig.home)
    old = _id(rig.home)

    done = rig.in_place("--snapshot", s1)
    assert done.returncode == 0, done.stdout + done.stderr

    # The mount point shows the snapshot's content, writable, mounted as before.
    assert sorted(p.name for p in rig.home.iterdir()) == ["first"]
    assert (rig.home / "first").read_text() == "one"
    (rig.home / "writable").write_text("yes")
    now = _mounts(rig.home)
    assert [m["options"] for m in now] == [m["options"] for m in before]
    assert "noatime" in now[0]["options"]
    assert _but_number(now[0]["super"]) == _but_number(before[0]["super"])
    assert f"subvolid={_id(rig.home)}" in now[0]["super"]
    assert now[0]["root"] == "/vol"
    assert _id(rig.home) != old

    # The replaced volume is kept, complete, and is the very one.
    (kept,) = rig.kept()
    assert _id(kept) == old
    assert (kept / "after-the-backups").read_text() == "three"
    assert (kept / "first").read_text() == "changed"
    assert str(kept) in done.stdout
    assert not kept.name.startswith(PREFIX)
    assert os.stat(kept.parent).st_mode & 0o777 == 0o700

    # History is untouched, and nothing takes the kept one for a snapshot.
    assert rig.names(rig.history) == [s1, s2]
    listed = rig.command("list")
    assert listed.returncode == 0 and kept.name not in listed.stdout
    pruned = rig.command("prune")
    assert pruned.returncode == 0, pruned.stdout + pruned.stderr
    assert rig.kept() == [kept] and rig.names(rig.history) == [s1, s2]

    # The next backup is an increment on the snapshot the volume now comes from.
    s3 = rig.run()
    assert rig.parent_at_btrfs(s3) == s1
    assert rig.journal()["state"] == "done"


def _ready(rig: _Rig) -> tuple[str, str]:
    """Two backups, then something only the live volume has."""
    s1, s2 = _two_backups(rig)
    (rig.home / "after-the-backups").write_text("three")
    return s1, s2


def test_undo_puts_the_replaced_volume_back(rig: _Rig):
    s1, s2 = _ready(rig)
    old = _id(rig.home)
    assert rig.in_place("--snapshot", s1).returncode == 0
    restored = _id(rig.home)
    (rig.home / "made-after-the-restore").write_text("kept too")

    done = rig.in_place("--undo")
    assert done.returncode == 0, done.stdout + done.stderr
    assert rig.shows() == "old" and _id(rig.home) == old
    assert (rig.home / "first").read_text() == "changed"
    (kept,) = rig.kept()
    assert _id(kept) == restored
    assert (kept / "made-after-the-restore").read_text() == "kept too"
    assert str(kept) in done.stdout

    again = rig.in_place("--undo")
    assert again.returncode != 0 and "no in-place restore" in again.stderr
    assert rig.shows() == "old"
    # Backups go on from the history the volume has again.
    assert rig.parent_at_btrfs(rig.run()) == s2


@pytest.mark.parametrize("target", [0, 1], ids=["btrfs", "raw"])
def test_a_snapshot_the_volume_no_longer_has_is_brought_from_the_backup(
    rig: _Rig, target
):
    s1, s2 = _ready(rig)
    _sh("btrfs", "subvolume", "delete", str(rig.history / s1))

    done = rig.in_place("--snapshot", s1, "--target", str(target))
    assert done.returncode == 0, done.stdout + done.stderr
    assert rig.shows() == "new"
    assert sorted(p.name for p in rig.home.iterdir()) == ["first"]
    assert (rig.home / "first").read_text() == "one"
    # Only the one asked for was brought, and it is a copy of the backup's.
    assert rig.names(rig.history) == [s1, s2]
    show = _sh("btrfs", "subvolume", "show", str(rig.history / s1)).stdout
    assert "Flags: \t\t\treadonly" in show
    assert re.search(r"Received UUID:\s+[0-9a-f]{8}-", show)
    assert rig.parent_at_btrfs(rig.run()) == s1


def test_the_newest_is_taken_when_none_is_named_and_a_time_can_be_given(rig: _Rig):
    s1, s2 = _ready(rig)
    done = rig.in_place("--dry-run")
    assert done.returncode == 0 and s2 in done.stdout and "Dry run" in done.stdout
    assert rig.shows() == "old" and rig.kept() == []
    assert not (rig.anchor / WORKSPACE / "home.json").exists()

    done = rig.in_place()
    assert done.returncode == 0, done.stdout + done.stderr
    assert (rig.home / "second").read_text() == "two"
    assert not (rig.home / "after-the-backups").exists()


@pytest.mark.parametrize("how", ["working directory", "open file"])
def test_nothing_is_done_while_something_has_the_volume_open(rig: _Rig, how):
    s1, _s2 = _ready(rig)
    old = _id(rig.home)
    if how == "open file":
        holder = subprocess.Popen(["sleep", "300"], stdin=open(rig.home / "first"))
    else:
        holder = subprocess.Popen(["sleep", "300"], cwd=rig.home)
    try:
        done = rig.in_place("--snapshot", s1)
        assert done.returncode != 0, done.stdout
        assert f"{holder.pid} (sleep): {how}" in done.stderr, done.stderr
        assert "Nothing was changed" in done.stderr
        assert rig.shows() == "old" and _id(rig.home) == old
        assert rig.kept() == []
    finally:
        holder.kill()
        holder.wait()
    done = rig.in_place("--snapshot", s1)
    assert done.returncode == 0, done.stdout + done.stderr
    assert rig.shows() == "new"


def test_the_one_who_runs_it_from_inside_the_volume_is_told(rig: _Rig):
    s1, _s2 = _ready(rig)
    done = rig.in_place("--snapshot", s1, cwd=str(rig.home))
    assert done.returncode != 0
    assert "working directory" in done.stderr and "outside the volume" in done.stderr
    assert rig.shows() == "old"


def test_every_mount_of_the_volume_is_brought_along(rig: _Rig, tmp_path):
    s1, _s2 = _ready(rig)
    second = tmp_path / "second-mount"
    second.mkdir()
    _sh("mount", "-o", "subvol=vol,ro", rig.device, str(second))
    try:
        done = rig.in_place("--snapshot", s1)
        assert done.returncode == 0, done.stdout + done.stderr
        assert rig.shows() == "new"
        (again,) = _mounts(second)
        assert again["root"] == "/vol" and "ro" in again["options"].split(",")
        assert sorted(p.name for p in second.iterdir()) == ["first"]
        assert _id(second) == _id(rig.home)
    finally:
        _sh("umount", str(second), ok=False)


def test_refusals_that_leave_everything_as_it_was(rig: _Rig, tmp_path):
    s1, _s2 = _ready(rig)
    old = _id(rig.home)

    def refused(*args: str) -> str:
        done = rig.in_place(*args)
        assert done.returncode != 0, done.stdout
        assert rig.shows() == "old" and _id(rig.home) == old and rig.kept() == []
        return done.stderr

    # A subvolume inside the volume would not be in the restored one.
    _sh("btrfs", "subvolume", "create", str(rig.home / "nested"))
    said = refused("--snapshot", s1)
    assert str(rig.home / "nested") in said and "subvolumes inside it" in said
    _sh("btrfs", "subvolume", "delete", str(rig.home / "nested"))

    # Another filesystem mounted inside it would stay in the replaced one.
    (rig.home / "inner").mkdir()
    _sh("mount", "-t", "tmpfs", "none", str(rig.home / "inner"))
    try:
        assert str(rig.home / "inner") in refused("--snapshot", s1)
    finally:
        _sh("umount", str(rig.home / "inner"))
    (rig.home / "inner").rmdir()

    # A directory of the volume mounted by itself would go on showing the old.
    (rig.home / "part").mkdir()
    part = tmp_path / "part"
    part.mkdir()
    _sh("mount", "--bind", str(rig.home / "part"), str(part))
    try:
        assert str(part) in refused("--snapshot", s1)
    finally:
        _sh("umount", str(part))
    (rig.home / "part").rmdir()

    assert "not found" in refused("--snapshot", "home-19990101-000000")
    assert "opposites" in refused("--undo", "--resume")
    assert "to undo" in refused("--undo")
    assert "unfinished" in refused("--resume")
    assert "--to" in refused("--to", str(tmp_path / "elsewhere"))

    # Snapshots kept inside the volume would be replaced with it.
    rig.write_config(snapshot_dir=".snapshots", guard=False)
    assert "migrate-history" in refused("--snapshot", s1)
    rig.write_config(guard=False)
    assert "snapshot_dir_subvolume" in refused("--snapshot", s1)
    rig.write_config()

    done = rig.in_place("--snapshot", s1)
    assert done.returncode == 0, done.stdout + done.stderr


def test_without_the_flag_its_companions_are_refused(rig: _Rig):
    for flag in ("--undo", "--resume", "--no-space-check"):
        done = rig.command("restore", "--volume", str(rig.home), flag)
        assert done.returncode == 2 and "--in-place" in done.stdout + done.stderr


def test_a_volume_that_is_not_mounted_by_itself(rig: _Rig):
    """Reached only inside the mount of the subvolume above it."""
    rig.unmount_all()
    rig.home.rmdir()
    rig.home = rig.top / "vol"
    rig.history = rig.anchor / "vol"
    rig.write_config()
    (rig.home / "first").write_text("one")
    s1 = rig.run()
    (rig.home / "after-the-backups").write_text("three")
    old = _id(rig.home)

    holder = subprocess.Popen(["sleep", "300"], cwd=rig.home)
    try:
        done = rig.in_place("--snapshot", s1)
        assert done.returncode != 0 and f"{holder.pid} (sleep)" in done.stderr
        assert _id(rig.home) == old
    finally:
        holder.kill()
        holder.wait()

    caveat = "opened in the instant of the exchange"
    dry = rig.in_place("--snapshot", s1, "--dry-run")
    assert dry.returncode == 0 and caveat in " ".join(dry.stdout.split())
    assert _id(rig.home) == old

    done = rig.in_place("--snapshot", s1)
    assert done.returncode == 0, done.stdout + done.stderr
    assert caveat in " ".join((done.stdout + done.stderr).split())
    assert sorted(p.name for p in rig.home.iterdir()) == ["first"]
    (kept,) = [p for p in (rig.anchor / WORKSPACE).iterdir() if p.is_dir()]
    assert _id(kept) == old and (kept / "after-the-backups").exists()
    assert rig.in_place("--undo").returncode == 0
    assert _id(rig.home) == old


def test_space_that_is_not_there_is_refused_before_anything_is_sent(rig: _Rig):
    (rig.home / "big").write_bytes(os.urandom(8 * 1024 * 1024))
    s1 = rig.run()
    (rig.home / "after-the-backups").write_text("three")
    _sh("btrfs", "subvolume", "delete", str(rig.history / s1))
    _sh("btrfs", "filesystem", "sync", str(rig.top))
    filler = rig.top / "filler"
    free = shutil.disk_usage(rig.top).free
    with open(filler, "wb") as file:
        try:
            file.write(os.urandom(max(free - 60 * 1024 * 1024, 0)))
        except OSError:
            pass
    _sh("btrfs", "filesystem", "sync", str(rig.top))

    done = rig.in_place("--snapshot", s1)
    assert done.returncode != 0, done.stdout
    assert "not enough space" in done.stderr and "--no-space-check" in done.stderr
    assert rig.shows() == "old" and rig.names(rig.history) == []

    filler.unlink()
    _sh("btrfs", "filesystem", "sync", str(rig.top))
    done = rig.in_place("--snapshot", s1)
    assert done.returncode == 0, done.stdout + done.stderr


@pytest.mark.parametrize("recover", ["--resume", "--undo"])
@pytest.mark.parametrize(
    "signum",
    [signal.SIGKILL, signal.SIGINT, 0],
    ids=["killed", "interrupted", "failing"],
)
@pytest.mark.parametrize("when", ["before", "after"])
def test_interrupted_at_every_step(rig: _Rig, signum, when, recover):
    """Stopped at each change in turn. Both subvolumes are complete at every
    moment, the mount point never shows anything but one of them, and one
    command afterwards finishes the restore or takes it back."""
    if signum == 0 and when == "after":
        pytest.skip("a step that has been done cannot fail")
    s1, _s2 = _ready(rig)
    old = _id(rig.home)
    journal = rig.anchor / WORKSPACE / "home.json"

    at = 0
    while True:
        at += 1
        env = {"BBNG_AT": str(at), "BBNG_WHEN": when, "BBNG_SIGNAL": str(int(signum))}
        done = rig.driven("--snapshot", s1, env=env)
        said = done.stdout + done.stderr
        steps = re.search(r"^STEPS (\d+)$", done.stdout, re.M)
        if steps and int(steps[1]) < at:
            assert done.returncode == 0, said
            break
        assert at < 60
        if signum == 0:
            assert "Traceback" not in said, said
            assert "/run/btrfs-backup-ng/top" not in said, said

        # Wherever it stopped: the two are whole, under one name or the other.
        both = [rig.top / "vol", *rig.kept()]
        ids = {_id(p) for p in both}
        assert old in ids, f"step {at}: {said}"
        for path in both:
            if _id(path) == old:
                assert (path / "after-the-backups").read_text() == "three"
                assert (path / "first").read_text() == "changed"
            else:
                assert (path / "first").read_text() == "one"
        shown = rig.shows()
        state = json.loads(journal.read_text())["state"] if journal.exists() else None
        if shown != "unmounted":
            assert (shown == "old") == (_id(rig.home) == old), f"step {at}"
        if state in (None, "done"):
            assert shown == ("new" if state == "done" else "old"), f"step {at}: {said}"
        if state is None:
            assert rig.kept() == [], f"step {at}: left without a journal: {said}"

        # A new restore does not start on top of an unfinished one.
        if state not in (None, "done", "undone"):
            again = rig.in_place("--snapshot", s1)
            assert again.returncode != 0 and "--resume" in again.stderr, f"step {at}"

        if state not in (None, "done", "undone") or (state and recover == "--undo"):
            back = rig.in_place(recover)
            assert back.returncode == 0, f"step {at}: {back.stdout}{back.stderr}"
            if state == "preparing":
                # It had not got as far as the volume: either removes what
                # it had prepared.
                assert rig.shows() == "old" and rig.kept() == [], at
                assert not journal.exists(), at
            else:
                assert rig.shows() == ("new" if recover == "--resume" else "old"), at
        elif state is None:
            assert rig.shows() == "old"
        # Back to the start for the next step.
        if rig.shows() == "new":
            assert rig.in_place("--undo").returncode == 0, at
        assert rig.shows() == "old" and _id(rig.home) == old, at
        for kept in rig.kept():
            _sh("btrfs", "subvolume", "delete", str(kept))
        journal.unlink(missing_ok=True)
    assert at > 6, "the steps were seen"


def test_mounted_in_a_mount_namespace_that_does_not_follow_the_systems(rig: _Rig):
    """A container, or a service with mounts of its own: unmounting for the
    system does not unmount there, and what runs there would go on in the
    replaced volume. Found after the unmounting, refused, mounted again."""
    s1, _s2 = _ready(rig)
    old = _id(rig.home)
    held = subprocess.Popen(
        ["unshare", "--mount", "--propagation", "private", "sleep", "300"], cwd="/"
    )
    try:
        for _ in range(50):
            if os.readlink(f"/proc/{held.pid}/ns/mnt") != os.readlink(
                "/proc/self/ns/mnt"
            ):
                break
            time.sleep(0.1)
        refused = rig.in_place("--snapshot", s1)
        text = " ".join((refused.stdout + refused.stderr).split())
        assert refused.returncode != 0, text
        assert f"{rig.home} (process {held.pid} (" in text, text
        assert "Nothing was exchanged" in text
    finally:
        held.kill()
        held.wait()
    assert rig.shows() == "old" and _id(rig.home) == old and rig.kept() == []
    assert rig.in_place("--snapshot", s1).returncode == 0
    assert rig.shows() == "new"


def test_something_mounted_over_the_volume_is_not_unmounted_in_its_stead(rig: _Rig):
    s1, _s2 = _ready(rig)
    old = _id(rig.top / "vol")
    _sh("mount", "-t", "tmpfs", "tmpfs", str(rig.home))
    try:
        (rig.home / "in-memory").write_text("kept")
        refused = rig.in_place("--snapshot", s1)
        text = " ".join((refused.stdout + refused.stderr).split())
        # The path now leads to what is on top, and that is what is refused.
        assert refused.returncode != 0 and "Nothing was changed" in text, text
        assert (rig.home / "in-memory").read_text() == "kept"
        assert _id(rig.top / "vol") == old and rig.kept() == []
    finally:
        _sh("umount", str(rig.home))
    assert rig.shows() == "old"


def test_the_default_subvolume_is_not_replaced(rig: _Rig):
    """A mount that names no subvolume gets the default by its number."""
    s1, _s2 = _ready(rig)
    old = _id(rig.home)
    _sh("btrfs", "subvolume", "set-default", str(old), str(rig.top))
    try:
        refused = rig.in_place("--snapshot", s1)
        text = " ".join((refused.stdout + refused.stderr).split())
        assert refused.returncode != 0 and "set-default 5" in text, text
        assert rig.shows() == "old" and _id(rig.home) == old and rig.kept() == []
    finally:
        _sh("btrfs", "subvolume", "set-default", "5", str(rig.top))
    assert rig.in_place("--snapshot", s1).returncode == 0


def test_moving_snapshots_there_leaves_the_kept_volume_alone(rig: _Rig, tmp_path):
    """``migrate-history --to`` the directory that already keeps a replaced
    volume: it is not a snapshot to copy, to verify against or to remove."""
    s1, _s2 = _two_backups(rig)
    assert rig.in_place("--snapshot", s1).returncode == 0
    (kept,) = rig.kept()
    inside = _id(kept)

    # The same volume's snapshots, now kept inside it, moved out again.
    other = rig.top / "elsewhere"
    _sh("btrfs", "subvolume", "create", str(other))
    workspace = other / WORKSPACE
    workspace.mkdir(mode=0o700)
    os.rename(kept, workspace / kept.name)  # a subvolume keeps its number
    rig.write_config(snapshot_dir=".snapshots", guard=False)
    time.sleep(1.1)  # names are to the second
    taken = rig.command("snapshot")
    assert taken.returncode == 0, taken.stdout + taken.stderr
    (local,) = rig.names(rig.home / ".snapshots")
    moved = rig.command("migrate-history", str(rig.home), "--to", str(other))
    assert moved.returncode == 0, moved.stdout + moved.stderr
    assert kept.name not in moved.stdout + moved.stderr
    assert sorted(p.name for p in (other / "home").iterdir() if p.is_dir()) == [local]
    assert [_id(p) for p in workspace.iterdir() if p.is_dir()] == [inside]
    assert {WORKSPACE, "home"} <= {p.name for p in other.iterdir()}

    # Nor is it an original to remove once the configuration names the place.
    rig.config.write_text(
        rig.config.read_text().replace(
            'snapshot_dir = ".snapshots"',
            f'snapshot_dir = "{other}"\nsnapshot_dir_subvolume = "{_uuid(other)}"',
        )
    )
    removed = rig.command("migrate-history", str(rig.home), "--remove-originals")
    assert removed.returncode == 0, removed.stdout + removed.stderr
    assert rig.names(rig.home / ".snapshots") == []
    assert [_id(p) for p in workspace.iterdir() if p.is_dir()] == [inside]
    assert rig.command("list").returncode == 0


def _units(pattern: str) -> list[str]:
    listed = _sh(
        "systemctl", "list-units", "--all", "--plain", "--no-legend", pattern, ok=False
    )
    return [line.split()[0] for line in listed.stdout.splitlines() if line.strip()]


@pytest.mark.skipif(
    not shutil.which("systemd-mount")
    or subprocess.run(["systemctl", "is-system-running"], capture_output=True)
    .stdout.decode()
    .strip()
    not in ("running", "degraded"),
    reason="no systemd to mount on access",
)
def test_a_mount_point_systemd_mounts_on_access_is_refused(rig: _Rig):
    """Unmounted, it is mounted again by whoever looks at it, and after the
    exchange would show the replaced volume. Refused, with the unit named;
    nothing is stopped for the operator."""
    s1, _s2 = _two_backups(rig)
    rig.unmount_all()
    unit = _sh("systemd-escape", "--path", "--suffix=automount", str(rig.home))
    unit = unit.stdout.strip()
    try:
        _sh(
            "systemd-mount",
            "--automount=yes",
            "--collect",
            "-o",
            "subvol=vol,noatime",
            rig.device,
            str(rig.home),
        )
        assert (rig.home / "first").read_text() == "changed"  # mounted by looking
        old = _id(rig.home)

        refused = rig.in_place("--snapshot", s1)
        text = " ".join((refused.stdout + refused.stderr).split())
        assert refused.returncode != 0, text
        assert f"systemctl stop {shlex.quote(unit)}" in text
        assert "Nothing was changed" in text
        assert _id(rig.home) == old and rig.kept() == []
        assert unit in _units(unit), "the unit was stopped for the operator"
        assert [m["type"] for m in _mounts(rig.home)] == ["autofs", "btrfs"]
    finally:
        subprocess.run(["systemd-umount", str(rig.home)], capture_output=True)
        for one in _units(unit.removesuffix(".automount") + ".*"):
            subprocess.run(["systemctl", "stop", one], capture_output=True)
    assert _units(unit.removesuffix(".automount") + ".*") == []
    assert _mounts(rig.home) == []
