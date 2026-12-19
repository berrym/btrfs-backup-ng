"""Tier 2: ``migrate-history`` on real btrfs, through the command itself.

One volume with its snapshots inside it, an external subvolume to move them to,
a btrfs target and a raw target. The command runs as a process of its own, which
is also how it has to be killed. What is asserted is read from btrfs.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import shlex
import shutil
import signal
import struct
import subprocess
import sys
import time
from pathlib import Path
from uuid import UUID

import pytest

from btrfs_backup_ng.__util__ import subvolume_info
from btrfs_backup_ng.core.lineage import RECORD_NAME, HistoryRecord
from btrfs_backup_ng.core import migrate, subvolumes
from btrfs_backup_ng.core.migrate import WORKSPACE_NAME

from .conftest import create_snapshot, delete_subvolume, requires_btrfs, send_snapshot

pytestmark = [pytest.mark.tier2, requires_btrfs]

PREFIX = "vol-"
LOCKS = ".btrfs-backup-ng.locks"
PAYLOAD = 8 * 1024 * 1024
SMALL = 1024 * 1024

#: Runs the command in this process with something happening at the chosen one of
#: the steps that change anything: before or after it, a signal, or the step
#: failing. ``BBNG_HOOK`` is code to run first.
DRIVER = """
import fcntl, os, signal, subprocess, sys
from btrfs_backup_ng.core import migrate, subvolumes
at, when = int(os.environ.get("BBNG_AT", 0)), os.environ.get("BBNG_WHEN")
signum, count = int(os.environ.get("BBNG_SIGNAL", 0)), 0

def wrapped(module, name):
    real = getattr(module, name)
    def step(*args, **kwargs):
        global count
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
    setattr(module, name, step)

if at:
    for module, names in (
        (subvolumes, ("create_snapshot", "delete_subvolume", "set_read_only")),
        (os, ("mkdir", "rmdir", "rename", "replace", "fchown", "chown", "utime")),
    ):
        for name in names:
            wrapped(module, name)
    class Popen(subprocess.Popen):
        def __init__(self, *args, **kwargs):
            global count
            count += 1
            if count == at and when == "before":
                if not signum:
                    raise OSError(28, "No space left on device")
                os.kill(os.getpid(), signum)
            super().__init__(*args, **kwargs)
            if count == at and when == "after":
                os.kill(os.getpid(), signum)
    migrate.subprocess = type(sys)("subprocess")
    vars(migrate.subprocess).update(vars(subprocess), Popen=Popen)
exec(os.environ.get("BBNG_HOOK", ""))
from btrfs_backup_ng.__main__ import main
try:
    code = main()
finally:
    print("STEPS", count, flush=True)
sys.exit(code)
"""


def _btrfs(*args: object) -> str:
    return subprocess.run(
        ["btrfs", *map(str, args)], check=True, capture_output=True, text=True
    ).stdout


def _placeholders(root: Path) -> list[str]:
    fd = os.open(root, os.O_RDONLY)
    try:
        return subvolumes.placeholders(fd)
    finally:
        os.close(fd)


def _manifest(root: Path, without: list[str] = []) -> list[tuple]:
    out = []
    for path in sorted([root, *root.rglob("*")]):
        if str(path.relative_to(root)) in without:
            continue
        st = path.lstat()
        content = path.read_bytes() if path.is_file() and not path.is_symlink() else b""
        xattrs = {
            n: os.getxattr(path, n, follow_symlinks=False)
            for n in os.listxattr(path, follow_symlinks=False)
        }
        out.append(
            (str(path.relative_to(root)), st.st_mode, st.st_uid, st.st_gid)
            # The stub of a nested subvolume (inode 2) has no time of its own.
            + (
                st.st_ino != 2 and st.st_mtime_ns,
                st.st_nlink,
                content,
                sorted(xattrs.items()),
            )
        )
    return out


class _Rig:
    def __init__(self, source: Path, dest: Path, tmp_path: Path):
        self.fs = source
        self.live = source / "vol"
        self.old = self.live / ".snapshots"
        self.base = source / "anchor"
        self.new = self.base / "vol"
        self.btrfs = dest / "btrfs"
        self.raw = dest / "raw"
        self.btrfs.mkdir()
        self.raw.mkdir()
        _btrfs("subvolume", "create", self.live)
        _btrfs("subvolume", "create", self.base)
        self.tmp = tmp_path
        self.config = tmp_path / "config.toml"
        self.config.write_text(
            '# kept\n[global]\nsnapshot_dir = ".snapshots"\n'
            '\n[global.retention]\nmin = "0s"\nkeep = 50\n'
            f'\n[[volumes]]\npath = "{self.live}"  # the data\n'
            f'snapshot_prefix = "{PREFIX}"\n'
            f'\n[[volumes.targets]]\npath = "{self.btrfs}"\n'
            f'\n[[volumes.targets]]\npath = "raw://{self.raw}"\n'
        )
        self.env = {**os.environ, "COLUMNS": "200"}

    def command(self, *args: str, env: dict | None = None):
        return subprocess.run(
            [sys.executable, "-m", "btrfs_backup_ng", "-c", str(self.config), *args],
            capture_output=True,
            text=True,
            env={**self.env, **(env or {})},
            timeout=300,
        )

    def driven(self, *args: str, env: dict):
        return subprocess.run(
            [sys.executable, "-c", DRIVER, "-c", str(self.config), *args],
            capture_output=True,
            text=True,
            env={**self.env, **env},
            timeout=300,
        )

    @property
    def work(self) -> Path:
        return self.base / WORKSPACE_NAME

    def unfinished(self) -> list[str]:
        """What is in the root-only directory besides the ledgers."""
        if not self.work.is_dir():
            return []
        return [p.name for p in self.work.iterdir() if p.suffix != ".json"]

    def migrate(self, *args: str, ok: bool = True, env: dict | None = None) -> str:
        if env:
            done = self.driven("migrate-history", str(self.live), *args, env=env)
        else:
            done = self.command("migrate-history", str(self.live), *args)
        if ok is not None:
            assert (done.returncode == 0) is ok, done.stdout + done.stderr
        return done.stdout + done.stderr

    def to(self, *args: str, **kw) -> str:
        return self.migrate("--to", str(self.base), *args, **kw)

    def rewrite(self) -> None:
        (self.live / "payload.bin").write_bytes(os.urandom(PAYLOAD))

    def names(self, directory: Path) -> set[str]:
        if not directory.is_dir():
            return set()
        return {p.name for p in directory.iterdir() if p.name.startswith(PREFIX)}

    def run(self) -> str:
        where = self.new if str(self.base) in self.config.read_text() else self.old
        before = self.names(where)
        time.sleep(1.1)
        (self.live / "stamp").write_text(str(time.time()))
        done = self.command("run")
        assert done.returncode == 0, done.stdout + done.stderr
        (name,) = self.names(where) - before
        return name

    def history(self, count: int) -> list[str]:
        names = []
        for _ in range(count):
            self.rewrite()
            names.append(self.run())
        return names

    def raw_size(self, name: str) -> tuple[str | None, int]:
        (sidecar,) = self.raw.glob(f"{name}*.meta")
        stream = sidecar.with_name(sidecar.name.removesuffix(".meta"))
        return json.loads(sidecar.read_text()).get("parent_name"), stream.stat().st_size

    def assert_migrated(self, names: list[str], originals: bool = True) -> None:
        assert self.names(self.new) >= set(names)
        assert self.unfinished() == []
        held = self.work.stat()
        assert (held.st_uid, held.st_mode & 0o777) == (0, 0o700)
        record = HistoryRecord.read(self.new)
        for name in names:
            copy = subvolume_info(self.new / name)
            assert copy is not None and copy.read_only and copy.received_uuid
            assert copy.uuid in record.copies
            assert _placeholders(self.new / name) == []
            if originals:
                original = subvolume_info(self.old / name)
                assert original is not None and original.read_only
                assert copy.received_uuid == original.stream_uuid
                assert _manifest(self.new / name) == _manifest(
                    self.old / name, without=_placeholders(self.old / name)
                )


@pytest.fixture
def rig(btrfs_source_and_dest, tmp_path) -> _Rig:
    return _Rig(*btrfs_source_and_dest, tmp_path)


def test_the_whole_migration(rig: _Rig):
    (rig.live / "d").mkdir(mode=0o2750)
    os.chown(rig.live / "d", 1234, 99)
    (rig.live / "link").symlink_to("nowhere")
    (rig.live / "f").write_text("x")
    os.link(rig.live / "f", rig.live / "hard")
    os.setxattr(rig.live / "f", "user.k", b"v")
    names = rig.history(3)
    before = {n: subvolume_info(rig.old / n) for n in names}

    said = rig.to("--dry-run")
    assert all(n in said for n in names) and "nothing was changed" in said
    assert not rig.new.exists()

    refused = rig.migrate("--remove-originals", ok=False)
    assert "Nothing was deleted" in refused and rig.names(rig.old) == set(names)

    text = rig.config.read_text()
    said = rig.to()
    uuid = subvolume_info(rig.base).uuid  # type: ignore[union-attr]
    assert f'snapshot_dir = "{rig.base}"' in said
    assert f'snapshot_dir_subvolume = "{uuid}"' in said
    assert rig.config.read_text() == text, "printed, not written"
    rig.assert_migrated(names)
    assert {n: subvolume_info(rig.old / n) for n in names} == before

    # A backup before the switch leaves a snapshot behind; the rerun takes it.
    names.append(rig.run())
    said = rig.to("--update-config")
    assert "To copy: 1" in said
    rig.assert_migrated(names)
    assert rig.config.read_text() == text.replace(
        f'path = "{rig.live}"  # the data\n',
        f'path = "{rig.live}"  # the data\nsnapshot_dir = "{rig.base}"\n'
        f'snapshot_dir_subvolume = "{uuid}"\n',
    )

    after = rig.run()
    parent, size = rig.raw_size(after)
    assert (parent, size < SMALL) == (names[-1], True)

    assert "would delete" in rig.migrate("--remove-originals", "--dry-run")
    assert rig.names(rig.old) == set(names)
    rig.migrate("--remove-originals")
    assert rig.names(rig.old) == set()
    rig.assert_migrated(names, originals=False)
    assert rig.raw_size(rig.run())[1] < SMALL
    assert "No originals were found" in rig.migrate("--remove-originals")


def test_a_restored_copy_of_the_same_snapshot_is_not_built_on(rig: _Rig):
    """receive looks for the parent by received_uuid first."""
    (name,) = rig.history(1)
    elsewhere = rig.fs / "restored"
    elsewhere.mkdir()
    send_snapshot(rig.btrfs / name, elsewhere)
    rig.to()
    rig.assert_migrated([name])


def test_a_snapshot_that_was_received_keeps_its_identity(rig: _Rig):
    names = rig.history(2)
    delete_subvolume(rig.old / names[0])
    send_snapshot(rig.btrfs / names[0], rig.old)
    assert subvolume_info(rig.old / names[0]).received_uuid  # type: ignore[union-attr]
    rig.to("--update-config")
    rig.assert_migrated(names)
    assert rig.raw_size(rig.run())[1] < SMALL


def test_lineage_survives_the_originals(rig: _Rig):
    """After the originals are gone: a restore from a copy, then back again.
    What the last backup needs, which live subvolume s3 was taken from, is
    nowhere but in the record."""
    s1, _s2, s3 = rig.history(3)
    rig.to("--update-config")
    rig.migrate("--remove-originals")

    first = rig.live.with_name("first")
    rig.live.rename(first)
    create_snapshot(rig.new / s1, rig.live, readonly=False)
    s4 = rig.run()
    assert (rig.raw_size(s4)[0], rig.raw_size(s4)[1] < SMALL) == (s1, True)

    rig.live.rename(rig.live.with_name("abandoned"))
    first.rename(rig.live)
    s5 = rig.run()
    assert (rig.raw_size(s5)[0], rig.raw_size(s5)[1] < SMALL) == (s3, True)


@pytest.mark.parametrize(
    "signum", [signal.SIGKILL, signal.SIGTERM, signal.SIGINT, 0], ids=str
)
@pytest.mark.parametrize("when", ["before", "after"])
def test_interrupted_at_every_step(rig: _Rig, signum, when):
    """Stopped at each change in turn. The new directory never has anything but
    finished copies, the originals are untouched, whatever can clean up has, and
    the next run completes, as if nothing had happened."""
    if signum == 0 and when == "after":
        pytest.skip("a step that has been done cannot fail")
    names = rig.history(2)
    send_snapshot(rig.btrfs / names[1], rig.fs)  # and a restored copy about
    delete_subvolume(rig.old / names[0])
    (name,) = names[1:]
    os.chown(rig.old, 1234, 1234)
    (rig.old / LOCKS).write_text(json.dumps({name: {"locks": ["/mnt/owed"]}}))
    original = subvolume_info(rig.old / name)
    assert original and _placeholders(rig.old / name)

    at = 0
    while True:
        at += 1
        env = {"BBNG_AT": str(at), "BBNG_WHEN": when, "BBNG_SIGNAL": str(int(signum))}
        done = rig.driven(
            "migrate-history", str(rig.live), "--to", str(rig.base), env=env
        )
        said = done.stdout + done.stderr
        steps = re.search(r"^STEPS (\d+)$", done.stdout, re.M)
        if steps and int(steps[1]) < at:
            assert done.returncode == 0, said
            break
        assert at < 100
        assert done.returncode != 0 or signum == 0, f"step {at}: {said}"
        if signum == 0:
            assert "Traceback" not in said and "/run/btrfs-backup-ng/top" not in said
        assert subvolume_info(rig.old / name) == original
        appeared = rig.names(rig.new)
        for copy in appeared:
            info = subvolume_info(rig.new / copy)
            assert info and info.read_only and info.received_uuid == original.uuid, at
            assert _placeholders(rig.new / copy) == []
        if signum != signal.SIGKILL and "Cannot delete" not in said:
            assert rig.unfinished() in ([], ["vol.directory"]), f"step {at}: {said}"
        if rig.new.exists():
            assert rig.new.stat().st_uid == 1234, f"step {at}"
        rig.to()
        rig.assert_migrated([name])
        pins = json.loads((rig.new / LOCKS).read_text())
        assert pins == {name: {"locks": ["/mnt/owed"]}}, at
        delete_subvolume(rig.new / name)
        shutil.rmtree(rig.new)
        shutil.rmtree(rig.work)
    assert at > 20, "the steps were seen"


def test_sigterm_at_any_moment_blocks_nothing(rig: _Rig):
    """The process itself decides nothing here: the signal lands anywhere."""
    names = rig.history(3)
    for i in range(25):
        process = subprocess.Popen(
            [sys.executable, "-m", "btrfs_backup_ng", "-c", str(rig.config)]
            + ["migrate-history", str(rig.live), "--to", str(rig.base)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=rig.env,
        )
        time.sleep(0.25 + i * 0.03)
        process.terminate()
        process.wait(timeout=60)
        assert rig.unfinished() in ([], ["vol.directory"]), i
        for name in rig.names(rig.new):
            delete_subvolume(rig.new / name)
    rig.to()
    rig.assert_migrated(names)


@pytest.mark.parametrize("remove", [False, True])
def test_a_backup_is_restored_onto_the_same_filesystem(rig: _Rig, remove):
    """receive takes the migrated copy for the backup's parent. Were there still
    directories where nested snapshots had been, the increment that removes the
    directory around them would fail on it."""
    rig.history(3)
    rig.to("--update-config")
    if remove:
        rig.migrate("--remove-originals")
        shutil.rmtree(rig.old)
    last = rig.run()
    where = rig.fs / "restored"
    where.mkdir()
    done = rig.command(
        "restore", str(rig.btrfs), str(where), "--prefix", PREFIX, "--snapshot", last
    )
    assert done.returncode == 0, done.stdout + done.stderr
    # With the backup, not the source: btrfs send leaves a later time on the top
    # directory of a backup.
    assert _manifest(where / last) == _manifest(rig.btrfs / last)


def _set_received(path: Path, uuid: str) -> None:
    """Mark ``path`` as received from ``uuid`` and read-only, whatever it holds."""
    fd = os.open(path, os.O_RDONLY)
    try:
        raw = bytearray(struct.pack("=16s184s", UUID(uuid).bytes, b""))
        fcntl.ioctl(fd, 3 << 30 | 200 << 16 | 0x94 << 8 | 37, raw)
        subvolumes.set_read_only(fd)
    finally:
        os.close(fd)


@pytest.mark.parametrize(
    "change",
    [
        lambda p: (p / "payload.bin").write_bytes(b"other"),
        lambda p: (p / "payload.bin").chmod(0o600),
        lambda p: (p / "more").write_text(""),
        lambda p: os.utime(p / ".snapshots", (1, 1)),
        lambda p: os.utime(p, (1, 1)),
        lambda p: os.setxattr(p / ".snapshots", "user.x", b"y"),
    ],
)
def test_the_right_uuid_with_other_content_is_no_copy(rig: _Rig, change):
    names = rig.history(2)
    name = names[1]
    original = subvolume_info(rig.old / name)
    assert original and _placeholders(rig.old / name)
    rig.new.mkdir()
    create_snapshot(rig.old / name, rig.new / name, readonly=False)
    fd = os.open(rig.new / name, os.O_RDONLY)
    subvolumes.remove_placeholders(fd)
    os.close(fd)
    change(rig.new / name)
    _set_received(rig.new / name, original.uuid)
    assert "differs from the original" in rig.to(ok=False)
    assert "differs" in rig.migrate("--to", str(rig.base), "--dry-run", ok=False)
    assert rig.names(rig.new) == {name}


def test_a_copy_with_placeholders_is_no_copy(rig: _Rig):
    name = rig.history(2)[1]
    original = subvolume_info(rig.old / name)
    assert original
    rig.new.mkdir()
    create_snapshot(rig.old / name, rig.new / name, readonly=False)
    _set_received(rig.new / name, original.uuid)
    assert "where nested subvolumes were" in rig.to(ok=False)


def test_nothing_unrecognised_is_removed(rig: _Rig):
    (name,) = rig.history(1)
    rig.new.mkdir()
    for make in (
        lambda p: _btrfs("subvolume", "create", p),
        lambda p: create_snapshot(rig.live, p, readonly=True),
        lambda p: p.mkdir(),
        lambda p: p.symlink_to(rig.old / name),
    ):
        make(rig.new / name)
        said = rig.to(ok=False)
        assert str(rig.new / name) in said and "Nothing was changed" in said
        assert os.path.lexists(rig.new / name)
        if (rig.new / name).is_symlink():
            (rig.new / name).unlink()
        elif subvolume_info(rig.new / name):
            delete_subvolume(rig.new / name)
        else:
            (rig.new / name).rmdir()
    rig.work.mkdir(mode=0o700)
    for stray in (rig.work / "vol.temporary", rig.work / "vol.received" / "x"):
        stray.parent.mkdir(exist_ok=True)
        create_snapshot(rig.old / name, stray)
        assert "delete it yourself" in rig.to(ok=False)
        assert stray.exists()
        delete_subvolume(stray)


# ------------------------------------------- directories another user may write


def _plant_link(link: Path, target: Path) -> None:
    link.symlink_to(target)
    os.chown(link, 1234, 1234, follow_symlinks=False)


@pytest.fixture
def private(rig: _Rig) -> Path:
    """A snapshot only root can reach, named like one of the volume's."""
    vault = rig.fs / "vault"
    vault.mkdir(mode=0o700)
    _btrfs("subvolume", "create", vault / "data")
    (vault / "data" / "secret").write_text("secret")
    create_snapshot(vault / "data", vault / f"{PREFIX}20200101-000000")
    return vault / f"{PREFIX}20200101-000000"


def test_a_link_among_the_snapshots_is_refused(rig: _Rig, private: Path):
    names = rig.history(1)
    os.chown(rig.old, 1234, 1234)
    _plant_link(rig.old / private.name, private)
    said = rig.to(ok=False)
    assert "symbolic link" in said and not rig.new.exists()
    (rig.old / private.name).unlink()
    rig.to("--update-config")
    os.chown(rig.old, 0, 0)
    _plant_link(rig.old / private.name, private)
    assert "symbolic link" in rig.migrate("--remove-originals", ok=False)
    assert private.exists() and rig.names(rig.old) == {*names, private.name}


def test_a_record_cannot_direct_a_deletion(rig: _Rig, private: Path):
    """The record in the new directory is its owner's to write."""
    rig.history(1)
    os.chown(rig.old, 1234, 1234)
    rig.to("--update-config")
    info = subvolume_info(private)
    assert info
    planted = {
        "version": 1,
        "copies": {
            "x": {"name": private.name, "originals": [info.uuid], "parent_uuid": ""}
            | {"source_dir": str(private.parent)}
        },
        "pending": {
            "name": f"../../vault/{private.name}",
            "original_uuid": "x",
            "temporary_uuid": info.parent_uuid,
        },
    }
    (rig.new / RECORD_NAME).write_text(json.dumps(planted))
    rig.to()
    os.chown(rig.old, 0, 0)
    rig.migrate("--remove-originals")
    assert private.exists() and not (rig.new / private.name).exists()


def test_the_ledger_is_only_believed_where_only_root_writes(rig: _Rig):
    names = rig.history(1)
    rig.to("--update-config")
    for spoil, restore in (
        (lambda: os.chown(rig.work, 1234, 0), lambda: os.chown(rig.work, 0, 0)),
        (lambda: rig.work.chmod(0o755), lambda: rig.work.chmod(0o700)),
    ):
        spoil()
        assert "root's alone" in rig.migrate("--remove-originals", ok=False)
        assert "root's alone" in rig.to(ok=False)
        restore()
    ledger = rig.work / "vol.json"
    text = ledger.read_text()
    ledger.write_text("{}")
    assert "cannot be used" in rig.migrate("--remove-originals", ok=False)
    ledger.unlink()
    assert "nothing there says" in rig.migrate("--remove-originals", ok=False)
    assert rig.names(rig.old) == set(names)
    ledger.write_text(text)
    rig.work.rename(rig.base / "moved")
    rig.work.symlink_to(rig.base / "moved")
    assert "cannot be used" in rig.migrate("--remove-originals", ok=False)
    assert rig.names(rig.old) == set(names)


def test_one_original_the_ledger_does_not_have_keeps_them_all(rig: _Rig):
    """Its copy verifies. That is not enough: anyone who may write the new
    directory could have put one there."""
    names = rig.history(2)
    rig.to("--update-config")
    ledger = rig.work / "vol.json"
    text = ledger.read_text()
    data = json.loads(text)
    (uuid,) = [u for u, e in data["originals"].items() if e["name"] == names[0]]
    del data["originals"][uuid]
    ledger.write_text(json.dumps(data))
    said = rig.migrate("--remove-originals", ok=False)
    assert "does not say that it was copied" in said and names[0] in said
    ledger.write_text(text)

    # The same content and received_uuid in another subvolume is not that copy.
    create_snapshot(rig.new / names[0], rig.new / "other")
    delete_subvolume(rig.new / names[0])
    create_snapshot(rig.new / "other", rig.new / names[0])
    delete_subvolume(rig.new / "other")
    assert "does not say" in rig.migrate("--remove-originals", ok=False)
    assert rig.names(rig.old) == set(names)
    rig.to()
    rig.migrate("--remove-originals")
    assert rig.names(rig.old) == set()


def test_directories_that_are_links_are_refused(rig: _Rig, private: Path):
    rig.history(1)
    real = rig.live / "real"
    rig.old.rename(real)
    rig.old.symlink_to(real)
    assert "symbolic link" in rig.to(ok=False)
    rig.old.unlink()
    real.rename(rig.old)

    rig.new.symlink_to(private.parent)
    assert "symbolic link" in rig.to(ok=False)
    assert sorted(p.name for p in private.parent.iterdir()) == ["data", private.name]
    rig.new.unlink()

    rig.to("--update-config")
    rig.old.rename(real)
    rig.old.symlink_to(private.parent)
    assert "symbolic link" in rig.migrate("--remove-originals", ok=False)
    assert private.exists()


def test_the_snapshot_lock_is_not_followed(rig: _Rig):
    rig.history(1)
    precious = rig.tmp / "precious"
    precious.write_text("kept")
    lock = rig.old / ".btrfs-backup-ng.snapshot.lock"
    lock.unlink(missing_ok=True)
    lock.symlink_to(precious)
    assert "Cannot use" in rig.to(ok=False)
    assert precious.read_text() == "kept"


#: As uid 1234, which owns the directory: exchange two entries once the first
#: has been opened for the n-th time.
EXCHANGE = """
import ctypes, os, struct, sys
d, a, b, n = os.fsencode(sys.argv[1]), *map(os.fsencode, sys.argv[2:4]), int(sys.argv[4])
libc = ctypes.CDLL(None, use_errno=True)
watch = libc.inotify_init1(0)
assert libc.inotify_add_watch(watch, d, 0x20) >= 0
at = os.open(d, os.O_RDONLY)
os.setgid(1234); os.setuid(1234)  # the way here is closed to it, the directory is not
print("ready", flush=True)
seen = 0
while True:
    events, i = os.read(watch, 65536), 0
    while i < len(events):
        _, _, _, length = struct.unpack_from("iIII", events, i)
        name = events[i + 16 : i + 16 + length].rstrip(b"\\0")
        i += 16 + length
        seen += name == a
        if name == a and seen == n:
            print("exchanged", libc.renameat2(at, a, at, b, 2), flush=True)
"""


OPEN_TO = {
    "its owner": (lambda d: os.chown(d, 1234, 1234), "its owner, the user"),
    "its group": (lambda d: d.chmod(0o775), "the group root"),
    "everybody": (lambda d: d.chmod(0o757), "everybody"),
    "a user by ACL": (
        lambda d: subprocess.run(["setfacl", "-m", "u:4321:rwx", d], check=True),
        "the user with the number 4321, by its ACL",
    ),
    "a group by ACL": (
        lambda d: subprocess.run(["setfacl", "-m", "g:4321:rwx", d], check=True),
        "the group with the number 4321, by its ACL",
    ),
}


@pytest.mark.parametrize("who", OPEN_TO)
def test_nothing_is_deleted_where_others_can_rename(rig: _Rig, who):
    """Deleting by number is no protection on most kernels: they look the name
    up again. So the question is who can rename, and the answer is in the
    refusal, with the way out."""
    (name,) = rig.history(1)
    create_snapshot(rig.live, rig.old / "precious")
    rig.to("--update-config")
    opened, named = OPEN_TO[who]
    opened(rig.old)

    def there() -> dict[str, str]:
        found = {p.name: subvolume_info(p) for p in rig.old.iterdir() if p.is_dir()}
        return {info.uuid: n for n, info in found.items() if info}

    kept = there()
    for n in range(1, 4):
        attack = subprocess.Popen(
            [sys.executable, "-c", EXCHANGE, str(rig.old), name, "precious", str(n)],
            stdout=subprocess.PIPE,
            text=True,
        )
        try:
            assert attack.stdout and attack.stdout.readline() == "ready\n"
            said = rig.migrate("--remove-originals", ok=None)
        finally:
            attack.kill()
            attack.wait()
        assert "Nothing was deleted" in said and named in said, said
        assert set(there()) == set(kept)
    if there() != kept:  # exchanged by the last attack: as it was
        (rig.old / name).rename(rig.old / "x")
        (rig.old / "precious").rename(rig.old / name)
        (rig.old / "x").rename(rig.old / "precious")
    way_out = said[said.index("removed: ") + 9 :].splitlines()[0]
    assert str(rig.old) in way_out
    subprocess.run(way_out, shell=True, check=True)
    rig.migrate("--remove-originals")
    assert rig.names(rig.old) == set() and (rig.old / "precious").exists()


def test_an_acl_entry_its_mask_takes_the_right_from_does_not_count(rig: _Rig):
    rig.history(1)
    rig.to("--update-config")
    subprocess.run(["setfacl", "-m", "u:4321:rwx,m::r-x", rig.old], check=True)
    rig.migrate("--remove-originals")
    assert rig.names(rig.old) == set()


def test_a_directory_opened_to_others_after_the_first_look(rig: _Rig):
    names = rig.history(2)
    rig.to("--update-config")
    hook = (
        "import os\nfrom btrfs_backup_ng.core import migrate\n"
        "first = migrate.HistoryMigration.removable\n"
        "def then_opened(self):\n"
        "    found = first(self)\n"
        "    os.chown(self.sources[0].fd, 1234, -1)\n"
        "    return found\n"
        "migrate.HistoryMigration.removable = then_opened\n"
    )
    said = rig.migrate("--remove-originals", ok=False, env={"BBNG_HOOK": hook})
    assert "was kept" in said and "its owner" in said
    assert rig.names(rig.old) == set(names)


def test_an_exchange_while_copying_blocks_nothing(rig: _Rig, private: Path):
    """With a link to a snapshot only root can reach, and with another one."""
    (name,) = rig.history(1)
    create_snapshot(rig.live, rig.old / "other")
    link = rig.old / "link"
    _plant_link(link, private)
    os.chown(rig.old, 1234, 1234)
    infos = [subvolume_info(rig.old / n) for n in (name, "other")]
    uuids = {info.uuid for info in infos if info}
    exchanged = 0
    for second in ("link", "other"):
        for n in range(1, 9):
            attack = subprocess.Popen(
                [sys.executable, "-c", EXCHANGE, str(rig.old), name, second, str(n)],
                stdout=subprocess.PIPE,
                text=True,
            )
            assert attack.stdout and attack.stdout.readline() == "ready\n"
            rig.command("migrate-history", str(rig.live), "--to", str(rig.base))
            attack.kill()
            if "exchanged 0" in attack.stdout.read():
                exchanged += 1
                (rig.old / name).rename(rig.old / "kept")
                (rig.old / second).rename(rig.old / name)
                (rig.old / "kept").rename(rig.old / second)
            attack.wait()
            assert rig.unfinished() in ([], ["vol.directory"]), (second, n)
            if rig.names(rig.new):
                # Exchanged before it was first looked at: then the other one is
                # what had the name, and the copy is one of it.
                copy = subvolume_info(rig.new / name)
                assert copy and copy.received_uuid in uuids, (second, n)
                delete_subvolume(rig.new / name)
            rig.to()
            rig.assert_migrated([name])
            assert rig.names(rig.new) == {name}
            assert not (rig.new / name / "secret").exists()
            delete_subvolume(rig.new / name)
            shutil.rmtree(rig.new)
            shutil.rmtree(rig.work)
    assert exchanged >= 6, "the attack took place"


def test_the_comparison_is_of_what_was_opened(rig: _Rig):
    """Paths exchanged during it change nothing about its verdict."""
    names = rig.history(2)
    one, two = (rig.old / n for n in names)
    info = subvolume_info(one)
    other = subvolume_info(two)
    assert info and other
    fds = [os.open(p, os.O_RDONLY) for p in (one, two)]
    one.rename(rig.old / "x")
    two.rename(one)
    try:
        assert migrate._compared(info.tree_id, fds[0], {}) is None
        assert "differs" in str(migrate._compared(info.tree_id, fds[1], {}))
        assert "could not" in str(migrate._compared(5, fds[1], {}))
    finally:
        for fd in fds:
            os.close(fd)


def test_a_comparison_can_be_ended_to_delete_what_it_reads(rig: _Rig):
    """A large stream nobody reads to its end, as when a signal comes."""
    for i in range(3000):
        (rig.live / f"file{i}").write_text("")
    empty = rig.fs / "empty"
    _btrfs("subvolume", "create", empty)
    base = os.open(rig.base, os.O_RDONLY)
    work = migrate._Workspace(base, rig.base, rig.live)
    work.create()
    work.pending = migrate._Pending("b", "some uuid")
    create_snapshot(empty, rig.fs / "a")
    create_snapshot(rig.live, rig.work / work.temporary)
    a, b = subvolume_info(rig.fs / "a"), subvolumes.open_entry(work.fd, work.temporary)
    assert a
    migrate._Sender(b, a.tree_id)
    time.sleep(0.2)
    with pytest.raises(OSError):
        subvolumes.delete_subvolume(work.fd, work.temporary)
    work.clear()
    assert migrate._Sender.current is None and rig.unfinished() == []
    for fd in (b, base, work.fd):
        os.close(fd)


def test_an_older_kernel_deletes_nothing_by_name(rig: _Rig):
    names = rig.history(1)
    rig.to("--update-config")
    hook = (
        "def unknown(*a): raise OSError(25, 'Inappropriate ioctl for device')\n"
        "subvolumes._delete_by_id = unknown"
    )
    said = rig.migrate("--remove-originals", ok=False, env={"BBNG_HOOK": hook})
    assert "Linux 5.7" in said and rig.names(rig.old) == set(names)


def test_the_new_directory_is_no_more_open_than_the_old(rig: _Rig):
    """Under an ACL the group bits of the mode are its mask."""
    rig.history(1)
    rig.old.chmod(0o700)
    subprocess.run(["setfacl", "-m", "u:4321:rwx", str(rig.old)], check=True)
    rig.to()
    acls = [
        subprocess.run(
            ["getfacl", "-cpn", str(p)], capture_output=True, text=True
        ).stdout
        for p in (rig.old, rig.new)
    ]
    assert acls[0] == acls[1] and "user:4321:rwx" in acls[1]
    assert rig.old.stat().st_mode == rig.new.stat().st_mode


def test_no_acl_comes_from_the_place_itself(rig: _Rig):
    rig.history(1)
    for place in (rig.base, rig.tmp):
        subprocess.run(["setfacl", "-d", "-m", "u:4321:rwx", str(place)], check=True)
    rig.to("--update-config")
    for path in (rig.new, rig.config):
        out = subprocess.run(["getfacl", "-cpn", str(path)], capture_output=True)
        assert b"4321" not in out.stdout, path


def test_two_volumes_of_one_name_are_kept_apart(rig: _Rig):
    """Each in a configuration of its own, so neither file shows the other."""
    names = rig.history(1)
    rig.to()
    other = rig.fs / "x" / "vol"
    other.parent.mkdir()
    _btrfs("subvolume", "create", other)
    (other / ".snapshots").mkdir()
    create_snapshot(other, other / ".snapshots" / f"{PREFIX}20260101-000000")
    config = rig.tmp / "other.toml"
    config.write_text(rig.config.read_text().replace(str(rig.live), str(other)))
    for args in (["--to", str(rig.base)], ["--to", str(rig.base), "--update-config"]):
        done = subprocess.run(
            [sys.executable, "-m", "btrfs_backup_ng", "-c", str(config)]
            + ["migrate-history", str(other), *args],
            capture_output=True,
            text=True,
            env=rig.env,
        )
        assert done.returncode != 0
        assert "another volume with the same name" in done.stdout + done.stderr
    assert rig.names(rig.old) == rig.names(rig.new) == set(names)


def test_a_volume_of_that_name_that_never_was_copied_there(rig: _Rig):
    """Its snapshots have always been in the new place; no ledger says so."""
    names = rig.history(1)
    other = rig.fs / "x" / "vol"
    other.parent.mkdir()
    _btrfs("subvolume", "create", other)
    rig.new.mkdir()
    create_snapshot(other, rig.new / f"{PREFIX}20260101-000000")
    said = rig.to(ok=False)
    assert "may be another volume's" in said and f"{PREFIX}20260101-000000" in said
    assert not rig.work.exists() and rig.names(rig.old) == set(names)
    delete_subvolume(rig.new / f"{PREFIX}20260101-000000")

    # This volume's own are no reason: the directory was changed by hand.
    create_snapshot(rig.live, rig.new / f"{PREFIX}20270101-000000")
    rig.to()


def test_own_snapshots_in_the_new_place_are_recognised(rig: _Rig):
    """Without a ledger: by the volume, by what it was before a rollback, and by
    what they were made from."""
    rig.new.mkdir()
    names = [f"{PREFIX}2026010{i}-000000" for i in range(1, 5)]
    create_snapshot(rig.live, rig.new / names[0])
    create_snapshot(rig.live, rig.new / names[1])
    rig.to()
    rig.live.rename(rig.fs / "retired")
    create_snapshot(rig.new / names[1], rig.live, False)
    create_snapshot(rig.live, rig.new / names[2])
    shutil.rmtree(rig.work, ignore_errors=True)
    assert "may be another volume's" in rig.to(ok=False), (
        "what they were taken of is there"
    )
    delete_subvolume(rig.fs / "retired")
    rig.to()


@pytest.mark.parametrize("of", ["the live volume", "a snapshot"])
@pytest.mark.parametrize("migrated", [False, True])
def test_a_clone_is_another_volume(rig: _Rig, of, migrated):
    """By uuid it looks like the volume after a rollback."""
    (name,) = rig.history(1)
    if migrated:
        rig.to("--update-config")
        shutil.rmtree(rig.work)  # the ledger is lost
    else:
        rig.new.mkdir()
        create_snapshot(rig.live, rig.new / name)
    clone = rig.fs / "x" / "vol"
    clone.parent.mkdir()
    source = rig.live if of == "the live volume" else rig.new / name
    create_snapshot(source, clone, False)
    config = rig.tmp / "clone.toml"
    config.write_text(
        f'[[volumes]]\npath = "{clone}"\nsnapshot_prefix = "{PREFIX}"\n'
        f'[[volumes.targets]]\npath = "{rig.btrfs}"\n'
    )
    done = subprocess.run(
        [sys.executable, "-m", "btrfs_backup_ng", "-c", str(config)]
        + ["migrate-history", str(clone), "--to", str(rig.base), "--update-config"],
        capture_output=True,
        text=True,
        env=rig.env,
    )
    assert (
        done.returncode != 0 and "may be another volume's" in done.stdout + done.stderr
    )
    assert "anchor" not in config.read_text()


def test_a_clone_of_a_volume_that_was_rolled_back(rig: _Rig):
    """Nothing there was taken of a volume that still exists."""
    name = f"{PREFIX}20260101-000000"
    rig.new.mkdir()
    create_snapshot(rig.live, rig.new / name)
    delete_subvolume(rig.live)
    create_snapshot(rig.new / name, rig.live, False)
    other = rig.fs / "rolled-back"
    create_snapshot(rig.new / name, other, False)
    assert "may be another volume's" in rig.to(ok=False)
    delete_subvolume(other)
    rig.to()


def test_without_a_listing_nothing_is_assumed(rig: _Rig):
    rig.history(1)
    rig.new.mkdir()
    create_snapshot(rig.live, rig.new / f"{PREFIX}20260101-000000")
    hook = (
        "from btrfs_backup_ng.endpoint.common import Endpoint\n"
        "Endpoint.subvolume_parents = lambda self, path: {}"
    )
    said = rig.to(ok=False, env={"BBNG_HOOK": hook})
    assert "cannot be told" in said and not rig.work.exists()


def test_a_pin_taken_between_two_moves(rig: _Rig):
    """On a copy that is in use, and gone before the configuration changes."""
    (name,) = rig.history(1)
    rig.to("--update-config")
    second = rig.new
    _btrfs("subvolume", "create", rig.fs / "anchor2")
    rig.base = rig.fs / "anchor2"
    rig.to()
    pin = {name: {"locks": ["/mnt/owed"]}}
    _pin(second, pin)
    delete_subvolume(second / name)
    text = rig.config.read_text()
    rig.to("--update-config")
    assert _pinned(rig.base / "vol") == pin
    rig.config.write_text(text)
    _pin(rig.base / "vol", {})
    switched = text.replace(str(second.parent), str(rig.base))
    uuid = subvolume_info(rig.base)
    before = subvolume_info(second.parent)
    assert uuid and before
    rig.config.write_text(switched.replace(before.uuid, uuid.uuid))
    _pin(second, {name: {"locks": ["/mnt/owed", "/mnt/b"]}})
    assert "does not have that lock" in rig.migrate("--remove-originals", ok=False)


def test_a_copy_pruned_after_a_second_move_is_made_again(rig: _Rig):
    """The first original has placeholders and the second does not."""
    names = rig.history(3)
    rig.to("--update-config")
    last = _move_on(rig)
    delete_subvolume(last / names[2])
    rig.to()
    assert "To copy: 0" in rig.to()
    rig.migrate("--remove-originals")
    assert rig.names(rig.old) == rig.names(rig.new) == set()
    assert rig.names(last) == set(names)


def test_a_pin_of_a_copy_that_is_gone_moves_on(rig: _Rig):
    """Taken in the second place, so the first one never had it."""
    (name,) = rig.history(1)
    rig.to("--update-config")
    pin = {name: {"locks": ["/mnt/owed"]}}
    _pin(rig.new, pin)
    delete_subvolume(rig.new / name)
    assert _pinned(_move_on(rig)) == pin


def test_a_lost_ledger_can_be_started_again(rig: _Rig):
    """As the refusal says, also when an original is gone by now."""
    names = rig.history(3)
    rig.to("--update-config")
    delete_subvolume(rig.old / names[0])
    ledger = rig.work / "vol.json"
    ledger.write_text("{}")
    said = rig.migrate("--remove-originals", ok=False)
    assert "set snapshot_dir to where the originals are" in said
    rig.work.rename(rig.base / "aside")
    lines = rig.config.read_text().splitlines(keepends=True)
    rig.config.write_text(
        "".join(
            line
            for line in lines
            if not (line.startswith("snapshot_dir") and str(rig.base) in line)
            and not line.startswith("snapshot_dir_subvolume")
        )
    )
    assert "To copy: 0" in rig.to("--update-config")
    rig.migrate("--remove-originals")
    assert rig.names(rig.old) == set() and rig.names(rig.new) == set(names)


def test_a_signal_before_the_sender_started(rig: _Rig):
    rig.history(1)
    hook = (
        "import threading\n"
        "real = threading.Thread.start\n"
        "def start(self):\n"
        "    if migrate._Sender.current is not None:\n"
        "        os.kill(os.getpid(), 15)\n"
        "    real(self)\n"
        "threading.Thread.start = start"
    )
    rig.to(ok=False, env={"BBNG_HOOK": hook})
    assert rig.unfinished() == [] and rig.names(rig.new) == set()


def test_a_snapshot_with_a_subvolume_put_into_it(rig: _Rig):
    """No stream says that it is there."""
    names = rig.history(2)
    last = rig.old / names[1]
    _btrfs("property", "set", "-f", last, "ro", "false")
    _btrfs("subvolume", "create", last / ".snapshots" / "data")
    (last / ".snapshots" / "data" / "file").write_text("only here")
    _btrfs("property", "set", last, "ro", "true")
    said = rig.to(ok=False)
    assert ".snapshots/data" in said and str(last) in said and not rig.new.exists()
    last.rename(rig.old / "set-aside")
    rig.to("--update-config")
    rig.migrate("--remove-originals")
    assert (rig.old / "set-aside" / ".snapshots" / "data" / "file").exists()


def test_attributes_of_a_directory_that_held_a_subvolume(rig: _Rig):
    name = rig.history(2)[1]
    original = subvolume_info(rig.old / name)
    assert original
    rig.new.mkdir()
    create_snapshot(rig.old / name, rig.new / name, readonly=False)
    fd = os.open(rig.new / name, os.O_RDONLY)
    subvolumes.remove_placeholders(fd)
    os.close(fd)
    copied = rig.new / name / ".snapshots"
    held = (rig.old / name / ".snapshots").stat()
    subprocess.run(["chattr", "+d", str(copied)], check=True)
    os.utime(copied, ns=(held.st_atime_ns, held.st_mtime_ns))
    _set_received(rig.new / name, original.uuid)
    assert "lsattr" in rig.to(ok=False)


def test_an_immutable_directory_that_held_a_subvolume(rig: _Rig):
    rig.history(1)
    subprocess.run(["chattr", "+i", str(rig.live / ".snapshots")], check=True)
    create_snapshot(rig.live, rig.fs / "taken")
    subprocess.run(["chattr", "-i", str(rig.live / ".snapshots")], check=True)
    (rig.fs / "taken").rename(rig.fs / f"{PREFIX}20270101-000000")
    # Where the configuration looks: a read-only snapshot cannot be moved there.
    create_snapshot(
        rig.fs / f"{PREFIX}20270101-000000", rig.old / f"{PREFIX}20270101-000000"
    )
    said = rig.to(ok=False)
    assert "immutable" in said and "/.snapshots" in said and not rig.new.exists()


def test_the_top_level_itself_has_no_outside(rig: _Rig):
    rig.config.write_text(rig.config.read_text().replace(str(rig.live), str(rig.fs)))
    done = rig.command("migrate-history", str(rig.fs), "--to", str(rig.base))
    assert done.returncode != 0 and "top level" in done.stdout + done.stderr


def test_after_the_old_directory_was_deleted(rig: _Rig):
    names = rig.history(1)
    rig.to("--update-config")
    rig.migrate("--remove-originals")
    shutil.rmtree(rig.old)
    assert "does not exist" in rig.migrate("--remove-originals")
    assert "nothing to copy" in rig.to()
    assert rig.names(rig.new) == set(names)


def test_the_printed_command_works(rig: _Rig):
    rig.history(1)
    said = rig.to("--update-config")
    printed = re.search(r"btrfs-backup-ng (.* --remove-originals)", said)
    assert printed
    done = subprocess.run(
        [sys.executable, "-m", "btrfs_backup_ng", *shlex.split(printed[1])],
        capture_output=True,
        text=True,
        env=rig.env,
    )
    assert done.returncode == 0 and rig.names(rig.old) == set(), done.stderr


def test_a_lock_guard_that_is_held_is_not_waited_for(rig: _Rig):
    (name,) = rig.history(1)
    rig.new.mkdir()
    (rig.old / LOCKS).write_text(json.dumps({name: {"locks": ["/mnt/owed"]}}))
    with open(rig.new / f"{LOCKS}.guard", "w") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        hook = "migrate.SNAPSHOT_LOCK_WAIT_SECONDS = 0.5"
        began = time.monotonic()
        said = rig.to(ok=False, env={"BBNG_HOOK": hook})
    assert "being changed by another process" in said
    assert time.monotonic() - began < 10
    assert rig.names(rig.new) == set() and rig.unfinished() == []
    rig.to()
    assert json.loads((rig.new / LOCKS).read_text()) == {name: {"locks": ["/mnt/owed"]}}


def test_two_at_once(rig: _Rig):
    rig.history(1)
    rig.to()
    fd = os.open(rig.work, os.O_RDONLY)
    fcntl.flock(fd, fcntl.LOCK_EX)
    assert "Another migrate-history" in rig.to(ok=False)
    os.close(fd)
    rig.to()


def _pinned(directory: Path) -> dict:
    pins = json.loads((directory / LOCKS).read_text())
    return {n: {k: sorted(ids) for k, ids in p.items()} for n, p in pins.items()}


def _pin(directory: Path, pins: dict) -> None:
    """As the program does: every write is a new file."""
    (directory / "new").write_text(json.dumps(pins))
    (directory / "new").rename(directory / LOCKS)


#: Exchange two entries of the old directory when the original has been looked at
#: for the last time and is about to be deleted.
EXCHANGE_AT_LAST = """
import contextlib, ctypes, os
from btrfs_backup_ng.core import migrate
opened, remove = migrate.HistoryMigration._opened, migrate.HistoryMigration.remove
deleting = []

@contextlib.contextmanager
def exchanging(self, original):
    with opened(self, original) as fd:
        if deleting:
            at, name = original.source.fd, os.fsencode(original.name)
            assert ctypes.CDLL(None).renameat2(at, name, at, b"precious", 2) == 0
            print("exchanged", flush=True)
        yield fd

def removing(self, original):
    looked = self._held_back
    def last_look(original):
        found = looked(original)
        deleting.append(True)
        return found
    self._held_back = last_look
    remove(self, original)

migrate.HistoryMigration._opened = exchanging
migrate.HistoryMigration.remove = removing
"""


def test_exchanged_at_the_last_moment(rig: _Rig):
    """The one before races a real process, and can miss this moment."""
    (name,) = rig.history(1)
    create_snapshot(rig.live, rig.old / "precious")
    rig.to("--update-config")
    kept = subvolume_info(rig.old / "precious")
    said = rig.migrate("--remove-originals", env={"BBNG_HOOK": EXCHANGE_AT_LAST})
    assert said.count("exchanged") == 1
    assert kept and not (rig.old / "precious").exists()
    left = subvolume_info(rig.old / name)
    assert left and left.uuid == kept.uuid


def test_a_pin_is_carried_again_to_a_copy_put_there_by_hand(rig: _Rig):
    """It is not the one that was given the pin, so nothing was released."""
    (name,) = rig.history(1)
    pin = {name: {"locks": ["/mnt/owed"]}}
    _pin(rig.old, pin)
    rig.to("--update-config")
    create_snapshot(rig.new / name, rig.new / "other")
    delete_subvolume(rig.new / name)
    create_snapshot(rig.new / "other", rig.new / name)
    delete_subvolume(rig.new / "other")
    _pin(rig.new, {})
    rig.to()
    assert _pinned(rig.new) == pin


def test_a_pin_released_before_the_switch_is_released(rig: _Rig):
    (name,) = rig.history(1)
    _pin(rig.old, {name: {"locks": ["/mnt/a", "/mnt/b"]}})
    rig.to()
    assert _pinned(rig.new) == {name: {"locks": ["/mnt/a", "/mnt/b"]}}
    _pin(rig.old, {name: {"locks": ["/mnt/b", "/mnt/c"]}})
    rig.to()
    assert _pinned(rig.new) == {name: {"locks": ["/mnt/b", "/mnt/c"]}}


def test_a_pin_released_on_a_copy_stays_released(rig: _Rig):
    """Also when the history moves on from there."""
    (name,) = rig.history(1)
    _pin(rig.old, {name: {"locks": ["/mnt/a"]}})
    rig.to("--update-config")
    _pin(rig.new, {})
    rig.to()
    assert _pinned(rig.new) == {} and rig.names(rig.new) == {name}
    last = _move_on(rig)
    assert rig.names(last) == {name}
    assert not (last / LOCKS).exists() or _pinned(last) == {}


def _move_on(rig: _Rig) -> Path:
    _btrfs("subvolume", "create", rig.fs / "anchor2")
    rig.base = rig.fs / "anchor2"
    rig.to("--update-config")
    return rig.base / "vol"


@pytest.mark.parametrize("how", ["copy deleted", "locks deleted", "nothing"])
def test_a_pin_is_not_lost_when_the_history_moves_on(rig: _Rig, how):
    (name,) = rig.history(1)
    pin = {name: {"locks": ["/mnt/owed"]}}
    _pin(rig.old, pin)
    rig.to("--update-config")
    if how == "copy deleted":
        delete_subvolume(rig.new / name)
    elif how == "locks deleted":
        (rig.new / LOCKS).unlink()
    assert _pinned(_move_on(rig)) == pin


def test_the_old_directory_decides_until_the_switch(rig: _Rig):
    (name,) = rig.history(1)
    pin = {name: {"locks": ["/mnt/owed"]}}
    _pin(rig.old, pin)
    rig.to()
    _pin(rig.new, {})
    rig.to()
    assert _pinned(rig.new) == pin


def test_a_new_lock_file_is_not_the_one_that_got_the_pin(rig: _Rig):
    """Everything in the new place deleted, and a backup before the next copy."""
    (name,) = rig.history(1)
    pin = {name: {"locks": ["/mnt/owed"]}}
    _pin(rig.old, pin)
    rig.to("--update-config")
    delete_subvolume(rig.new / name)
    shutil.rmtree(rig.new)
    rig.run()
    _pin(rig.new, {})
    rig.to()
    assert _pinned(rig.new) == pin


@pytest.mark.parametrize("switched", [False, True])
def test_a_pin_is_carried_again_when_the_copies_start_over(rig: _Rig, switched):
    (name,) = rig.history(1)
    pin = {name: {"locks": ["/mnt/owed"]}}
    _pin(rig.old, pin)
    rig.to(*["--update-config"] * switched)
    delete_subvolume(rig.new / name)
    shutil.rmtree(rig.new)
    if switched:
        rig.new.mkdir()
    rig.to(*["--update-config"] * (not switched))
    assert _pinned(rig.new) == pin
    (rig.new / LOCKS).unlink()
    assert "does not have that lock" in rig.migrate("--remove-originals", ok=False)


def test_a_pin_taken_again_on_the_original_is_not_lost(rig: _Rig):
    (name,) = rig.history(1)
    pin = {name: {"locks": ["/mnt/a"]}}
    _pin(rig.old, pin)
    rig.to("--update-config")
    _pin(rig.new, {})
    _pin(rig.old, {})
    _pin(rig.old, pin)
    assert "does not have that lock" in rig.migrate("--remove-originals", ok=False)
    rig.to()
    assert _pinned(rig.new) == pin
    rig.migrate("--remove-originals")


# --------------------------------------------------------- layouts and changes


def test_the_parent_of_the_volume_is_not_outside_it(rig: _Rig):
    rig.history(1)
    said = rig.migrate("--to", str(rig.fs), ok=False)
    assert "inside the volume" in said
    assert not (rig.fs / WORKSPACE_NAME).exists()
    assert rig.names(rig.live) == set()


def test_something_mounted_over_the_new_directory(rig: _Rig):
    rig.history(1)
    rig.new.mkdir()
    subprocess.run(["mount", "-t", "tmpfs", "t", str(rig.new)], check=True)
    try:
        assert "mounted over it" in rig.to(ok=False)
    finally:
        subprocess.run(["umount", str(rig.new)], check=True)
    assert list(rig.new.iterdir()) == []


def test_after_the_volume_was_replaced_with_its_snapshot(rig: _Rig):
    """Its .snapshots then holds an empty directory for each one it had."""
    names = rig.history(3)
    rig.to("--update-config")
    rig.live.rename(rig.fs / "retired")
    create_snapshot(rig.fs / "retired" / ".snapshots" / names[2], rig.live, False)
    assert rig.names(rig.old), "the empty directories are there"
    assert "To copy: 0" in rig.to()
    assert "No originals were found" in rig.migrate("--remove-originals")
    assert rig.raw_size(rig.run())[1] < SMALL


def test_moving_on_keeps_track_of_the_first_originals(rig: _Rig):
    names = rig.history(2)
    rig.to("--update-config")
    first_base = rig.base
    _btrfs("subvolume", "create", rig.fs / "anchor2")
    rig.base = rig.fs / "anchor2"
    rig.to("--update-config")
    record = HistoryRecord.read(rig.base / "vol")
    assert all(len(entry.originals) == 2 for entry in record.copies.values())
    said = rig.migrate("--remove-originals")
    assert rig.names(rig.old) == rig.names(first_base / "vol") == set(), said
    assert rig.names(rig.base / "vol") == set(names)


def test_two_volumes_in_one_subvolume_do_not_meet(rig: _Rig):
    """The first is killed half-way; the second is none of its business."""
    names = rig.history(1)
    other = rig.fs / "srv"
    _btrfs("subvolume", "create", other)
    (other / ".snapshots").mkdir()
    create_snapshot(other, other / ".snapshots" / "srv-20260101-000000")
    rig.config.write_text(
        rig.config.read_text()
        + f'\n[[volumes]]\npath = "{other}"\nsnapshot_prefix = "srv-"\n'
        + f'[[volumes.targets]]\npath = "{rig.btrfs}"\n'
    )
    hook = "def die(*a): os.kill(os.getpid(), 9)\nmigrate._send_receive = die"
    rig.to(ok=False, env={"BBNG_HOOK": hook})
    assert "vol.temporary" in rig.unfinished()
    done = rig.command("migrate-history", str(other), "--to", str(rig.base))
    assert done.returncode == 0, done.stdout + done.stderr
    assert "vol.temporary" in rig.unfinished()
    rig.to()
    rig.assert_migrated(names)


def test_two_prefixes_of_one_volume(rig: _Rig):
    (name,) = rig.history(1)
    create_snapshot(rig.live, rig.old / "other-20260101-000000")
    entry = f'[[volumes]]\npath = "{rig.live}"\nsnapshot_prefix = "other-"\n'
    target = f'[[volumes.targets]]\npath = "{rig.btrfs}"\n'
    rig.config.write_text(rig.config.read_text() + entry + target)
    rig.to("--update-config")
    assert {p.name for p in rig.new.iterdir() if p.is_dir()} == {
        name,
        "other-20260101-000000",
    }
    assert rig.config.read_text().count(f'snapshot_dir = "{rig.base}"') == 2
    rig.migrate("--remove-originals")
    assert [p.name for p in rig.old.glob("[a-z]*")] == []


def test_a_volume_without_snapshots_yet(rig: _Rig):
    said = rig.to("--update-config")
    assert "To copy: 0" in said and f'snapshot_dir = "{rig.base}"' in said
    assert len(rig.history(1)) == 1
    assert len(rig.names(rig.new)) == 1


def test_an_edit_made_during_the_copying_is_kept(rig: _Rig):
    rig.history(1)
    hook = (
        "real = migrate._send_receive\n"
        "def edit(*a):\n"
        f"    open({str(rig.config)!r}, 'a').write('# added meanwhile\\n')\n"
        "    return real(*a)\n"
        "migrate._send_receive = edit"
    )
    rig.to("--update-config", env={"BBNG_HOOK": hook})
    text = rig.config.read_text()
    assert "# added meanwhile" in text and f'snapshot_dir = "{rig.base}"' in text


def test_what_btrfs_says_is_told_in_known_paths(rig: _Rig):
    """The mount the work goes through is private: nobody can look there."""
    rig.history(1)
    hook = (
        "real = migrate._send_receive\n"
        "migrate._send_receive = lambda p, s, d: real(p, s, d / 'gone')"
    )
    said = rig.to(ok=False, env={"BBNG_HOOK": hook})
    assert f"{rig.work}/vol.received/gone" in said, said
    assert "/run/btrfs-backup-ng" not in said
    assert rig.unfinished() == []


def test_a_lock_taken_during_the_removal_is_seen(rig: _Rig):
    names = rig.history(2)
    rig.to("--update-config")
    held = json.dumps({names[1]: {"locks": ["restore:1"]}})
    hook = (
        "real = migrate.HistoryMigration.remove\n"
        "def remove(self, original):\n"
        "    real(self, original)\n"
        f"    open({str(rig.old / LOCKS)!r}, 'w').write({held!r})\n"
        "migrate.HistoryMigration.remove = remove"
    )
    said = rig.migrate("--remove-originals", ok=False, env={"BBNG_HOOK": hook})
    assert "was kept" in said and rig.names(rig.old) == {names[1]}


def test_removal_needs_every_copy(rig: _Rig):
    names = rig.history(2)
    rig.to("--update-config")
    delete_subvolume(rig.new / names[0])
    said = rig.migrate("--remove-originals", ok=False)
    assert "Nothing was deleted" in said and names[0] in said
    assert rig.names(rig.old) == set(names)
    rig.to()
    rig.migrate("--remove-originals")
    assert rig.names(rig.old) == set()


def test_pins_are_carried_and_only_once(rig: _Rig):
    names = rig.history(2)
    locks = rig.old / ".btrfs-backup-ng.locks"
    locks.write_text(json.dumps({names[0]: {"locks": ["/mnt/owed"]}}))
    rig.to("--update-config")
    new = rig.new / ".btrfs-backup-ng.locks"
    assert json.loads(new.read_text()) == {names[0]: {"locks": ["/mnt/owed"]}}
    # Released by a later transfer: what the original still says is old news.
    new.write_text("{}")
    rig.to()
    assert json.loads(new.read_text()) == {}
    # Taken on the original since: not carried yet.
    locks.write_text(json.dumps({names[1]: {"locks": ["restore:1"]}}))
    assert "does not have that lock" in rig.migrate("--remove-originals", ok=False)
    rig.to()
    rig.migrate("--remove-originals")


def test_the_new_directory_belongs_to_the_user_of_the_old_one(rig: _Rig):
    names = rig.history(1)
    for path in [rig.old, *rig.old.glob(".btrfs*")]:
        os.chown(path, 1234, 1234)
    (rig.old / ".btrfs-backup-ng.locks").write_text(
        json.dumps({names[0]: {"locks": ["x"]}})
    )
    rig.to()
    owned = [rig.new, *(p for p in rig.new.iterdir() if p.name.startswith(".btrfs"))]
    assert rig.new / RECORD_NAME in owned and len(owned) >= 3
    assert {(p.name, p.stat().st_uid) for p in owned} == {(p.name, 1234) for p in owned}


def test_unfit_destinations(rig: _Rig, btrfs_source_and_dest):
    rig.history(1)

    def refused(to: Path) -> str:
        said = rig.migrate("--to", str(to), ok=False)
        assert rig.names(rig.old) and not (to / "vol").exists()
        return said

    plain = rig.fs / "plain"
    plain.mkdir()
    assert "not a btrfs subvolume" in refused(plain)
    assert "does not exist" in refused(rig.fs / "absent")
    inside = rig.live / "hist"
    _btrfs("subvolume", "create", inside)
    assert "inside the volume" in refused(inside)
    other = btrfs_source_and_dest[1] / "other"
    _btrfs("subvolume", "create", other)
    assert "not on the same btrfs filesystem" in refused(other)

    # The same nested subvolume, mounted where it looks outside.
    device = (
        subprocess.run(
            ["findmnt", "-no", "SOURCE", "-T", str(rig.fs)],
            capture_output=True,
            text=True,
        )
        .stdout.split("[")[0]
        .strip()
    )
    looks_outside = rig.tmp / "outside"
    looks_outside.mkdir()
    subprocess.run(
        ["mount", "-o", "subvol=/vol/hist", device, str(looks_outside)], check=True
    )
    try:
        assert "inside the volume" in refused(looks_outside)
    finally:
        subprocess.run(["umount", str(looks_outside)], check=True)


def test_separately_mounted_subvolumes_and_the_guard(rig: _Rig):
    """The ordinary layout: volume and anchor each mounted, no top level. The
    anchor goes away, and then the wrong one comes."""
    names = rig.history(2)
    device = (
        subprocess.run(
            ["findmnt", "-no", "SOURCE", "-T", str(rig.fs)],
            capture_output=True,
            text=True,
        )
        .stdout.split("[")[0]
        .strip()
    )
    mounts = [(rig.tmp / "m" / "vol", "vol"), (rig.tmp / "m" / "snaps", "anchor")]
    for where, subvol in mounts:
        where.mkdir(parents=True)
        subprocess.run(
            ["mount", "-o", f"subvol={subvol}", device, str(where)], check=True
        )
    live, base = (w for w, _ in mounts)
    try:
        rig.config.write_text(rig.config.read_text().replace(str(rig.live), str(live)))
        rig.live, rig.old = live, live / ".snapshots"
        rig.base, rig.new = base, base / "vol"
        rig.to("--update-config")
        rig.assert_migrated(names)
        assert rig.raw_size(rig.run())[1] < SMALL
        mounted = Path("/proc/self/mountinfo").read_text()
        assert "/run/btrfs-backup-ng/top-level" not in mounted
        names += sorted(rig.names(rig.new) - set(names))

        have = subvolume_info(rig.base).uuid  # type: ignore[union-attr]
        subprocess.run(["umount", str(base)], check=True)
        for args in (["run"], ["snapshot"], ["transfer"], ["status"], ["list"]):
            done = rig.command(*args)
            said = " ".join((done.stdout + done.stderr).split())
            assert done.returncode != 0 and "plain directory" in said, args
            if args[0] in ("status", "list"):
                assert f"Target: {rig.btrfs}" in said, "the targets are still shown"
        assert list(base.iterdir()) == []
        done = rig.command("config", "validate")
        said = " ".join((done.stdout + done.stderr).split())
        assert done.returncode != 0 and "plain directory" in said

        # Pruning the targets has nothing to do with where the source is.
        text = rig.config.read_text()
        rig.config.write_text(text.replace("keep = 50", "keep = 2"))
        before = len(rig.names(rig.btrfs))
        done = rig.command("prune", "--yes")
        assert done.returncode != 0 and len(rig.names(rig.btrfs)) == 2 < before
        rig.config.write_text(text)

        _btrfs("subvolume", "create", rig.fs / "wrong")
        wrong = subvolume_info(rig.fs / "wrong").uuid  # type: ignore[union-attr]
        subprocess.run(["mount", "-o", "subvol=wrong", device, str(base)], check=True)
        done = rig.command("run")
        said = " ".join((done.stdout + done.stderr).split())
        assert done.returncode != 0 and list(base.iterdir()) == []
        assert have in said and f'snapshot_dir_subvolume = "{wrong}"' in said
    finally:
        for where, _ in mounts:
            subprocess.run(["umount", str(where)], capture_output=True)


def test_a_full_filesystem_leaves_the_originals_and_no_wreckage(rig: _Rig):
    names = rig.history(2)
    for block in (1024 * 1024, 4096):
        try:
            with open(rig.live / f"fill{block}", "wb") as fill:
                while True:
                    fill.write(os.urandom(block))
                    fill.flush()
                    os.fsync(fill.fileno())
        except OSError:
            pass
    i = 0
    try:  # metadata too: names are stored inline
        while i < 200_000:
            (rig.live / f"{i:06d}{'x' * 200}").write_bytes(b"y" * 1500)
            i += 1
    except OSError:
        pass
    originals = {n: subvolume_info(rig.old / n) for n in names}
    done = rig.command("migrate-history", str(rig.live), "--to", str(rig.base))
    print(done.returncode, done.stdout, done.stderr)
    assert {n: subvolume_info(rig.old / n) for n in names} == originals
    for name in rig.names(rig.new) if rig.new.exists() else ():
        info = subvolume_info(rig.new / name)
        assert info and info.read_only and info.received_uuid
    for junk in rig.live.iterdir():
        if junk.name.startswith("fill") or junk.name.endswith("x"):
            junk.unlink()
    _btrfs("filesystem", "sync", rig.live)
    rig.to()
    rig.assert_migrated(names)
