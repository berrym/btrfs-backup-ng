"""Tier 2: the incremental parent after a restore, on real btrfs, through ``run``.

The unit suite decides the rule against written-down links; this proves the
links are what btrfs records, and what following them is worth. One volume, its
snapshots outside it, a btrfs target and a raw target. What each backup was sent
against is read from the target, not from the program: a received increment is
a snapshot of the parent it was applied onto, so its ``Parent UUID`` names the
parent's copy. What it cost is the size of the stream file the raw target holds.

The volume's payload is rewritten between snapshots, so a parent from the wrong
history means the whole payload again.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from btrfs_backup_ng.core import operations as ops
from btrfs_backup_ng.endpoint.local import LocalEndpoint

from .conftest import create_snapshot, delete_subvolume, requires_btrfs, send_snapshot

pytestmark = [pytest.mark.tier2, requires_btrfs]

PREFIX = "vol-"
PAYLOAD = 8 * 1024 * 1024
SMALL = 1024 * 1024


def _show(path: Path) -> dict[str, str]:
    out = subprocess.run(
        ["btrfs", "subvolume", "show", str(path)],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    fields: dict[str, str] = {}
    for line in out.splitlines():
        key, sep, value = line.strip().partition(":")
        if sep:
            fields[key.strip()] = value.strip()
    return fields


class _Rig:
    def __init__(self, source: Path, dest: Path, tmp_path: Path):
        self.live = source / "vol"
        self.snapshots = source / "anchor" / "vol"
        self.btrfs = dest / "btrfs"
        self.raw = dest / "raw"
        self.snapshots.mkdir(parents=True)
        self.btrfs.mkdir()
        self.raw.mkdir()
        subprocess.run(
            ["btrfs", "subvolume", "create", str(self.live)],
            check=True,
            capture_output=True,
        )
        self.config = tmp_path / "config.toml"
        self.config.write_text(
            f'[global]\nsnapshot_dir = "{self.snapshots.parent}"\n'
            '\n[global.retention]\nmin = "0s"\nkeep = 50\n'
            f'\n[[volumes]]\npath = "{self.live}"\nsnapshot_prefix = "{PREFIX}"\n'
            f'\n[[volumes.targets]]\npath = "{self.btrfs}"\n'
            f'\n[[volumes.targets]]\npath = "raw://{self.raw}"\n'
        )
        runtime = tmp_path / "runtime"
        runtime.mkdir(mode=0o700)
        self.env = {**os.environ, "COLUMNS": "200", "XDG_RUNTIME_DIR": str(runtime)}

    def rewrite(self) -> None:
        (self.live / "payload.bin").write_bytes(os.urandom(PAYLOAD))

    def run(self) -> str:
        """One ``run``; the name of the snapshot it took."""
        before = {p.name for p in self.snapshots.iterdir()}
        time.sleep(1.1)  # names are to the second
        (self.live / "stamp").write_text(str(time.time()))
        done = subprocess.run(
            [sys.executable, "-m", "btrfs_backup_ng", "-c", str(self.config), "run"],
            capture_output=True,
            text=True,
            env=self.env,
            timeout=300,
        )
        assert done.returncode == 0, done.stdout + done.stderr
        (name,) = {
            p.name for p in self.snapshots.iterdir() if p.name.startswith(PREFIX)
        } - before
        return name

    def restore_in_place(self, name: str, retired: str) -> None:
        """The live subvolume becomes a writable snapshot of ``name``."""
        self.live.rename(self.live.with_name(retired))
        create_snapshot(self.snapshots / name, self.live, readonly=False)

    def parent_at_btrfs(self, name: str) -> str | None:
        parent = _show(self.btrfs / name)["Parent UUID"]
        for copy in self.btrfs.iterdir():
            if copy.name.startswith(PREFIX) and _show(copy)["UUID"] == parent:
                return copy.name
        return None

    def at_raw(self, name: str) -> tuple[str | None, int]:
        """The recorded parent and the stream's size in bytes."""
        (sidecar,) = self.raw.glob(f"{name}*.meta")
        stream = sidecar.with_name(sidecar.name.removesuffix(".meta"))
        return json.loads(sidecar.read_text()).get("parent_name"), stream.stat().st_size

    def assert_sent_against(self, name: str, parent: str) -> None:
        assert self.parent_at_btrfs(name) == parent
        recorded, size = self.at_raw(name)
        assert recorded == parent
        assert size < SMALL, f"{name} carried {size} bytes against {parent}"


@pytest.fixture
def rig(btrfs_source_and_dest, tmp_path) -> _Rig:
    return _Rig(*btrfs_source_and_dest, tmp_path)


def test_backups_follow_the_live_subvolume_through_restore_and_rollback(
    rig: _Rig, btrfs_volume: Path
):
    rig.rewrite()
    s1 = rig.run()
    rig.rewrite()
    s2 = rig.run()
    assert rig.at_raw(s2)[1] > PAYLOAD, "s2 shares nothing with s1"

    # s1 was lost locally and comes back from the backup, then goes live.
    delete_subvolume(rig.snapshots / s1)
    send_snapshot(rig.btrfs / s1, rig.snapshots)
    rig.restore_in_place(s1, "retired")

    s3 = rig.run()
    rig.assert_sent_against(s3, s1)
    s4 = rig.run()
    rig.assert_sent_against(s4, s3)

    # The restore is undone: the first live subvolume again, whose last is s2.
    rig.live.rename(rig.live.with_name("abandoned"))
    rig.live.with_name("retired").rename(rig.live)
    s5 = rig.run()
    rig.assert_sent_against(s5, s2)

    # The btrfs target loses everything since the restore. One run sends it
    # again, each snapshot against its own history.
    for name in (s3, s4, s5):
        delete_subvolume(rig.btrfs / name)
    s6 = rig.run()
    chain = {n: rig.parent_at_btrfs(n) for n in (s3, s4, s5, s6)}
    assert chain == {s3: s1, s4: s3, s5: s2, s6: s5}

    # The forked raw history restores: s6 through s5, s2 and s1.
    target = btrfs_volume / "restored"
    target.mkdir()
    done = subprocess.run(
        [
            sys.executable,
            "-m",
            "btrfs_backup_ng",
            "restore",
            f"raw://{rig.raw}",
            str(target),
            "--prefix",
            PREFIX,
            "--snapshot",
            s6,
        ],
        capture_output=True,
        text=True,
        env=rig.env,
        timeout=300,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    for name in ("payload.bin", "stamp"):
        assert (target / s6 / name).read_bytes() == (
            rig.snapshots / s6 / name
        ).read_bytes()


def test_history_moved_by_send_and_receive_still_finds_the_origin(rig: _Rig):
    """Snapshots copied elsewhere on the filesystem keep their identity but no
    longer name the live subvolume. A backup after that is incremental against
    the newest, and one after restoring a copy is sent against that copy."""
    rig.rewrite()
    s1 = rig.run()
    rig.rewrite()
    s2 = rig.run()
    moved = rig.snapshots.with_name("moved")
    moved.mkdir()
    for name in (s1, s2):
        original = rig.snapshots / name
        base = create_snapshot(original, rig.live.with_name("base"))
        send_snapshot(original, moved, parent=base)
        delete_subvolume(base)
        delete_subvolume(original)
    rig.snapshots.rename(rig.snapshots.with_name("emptied"))
    moved.rename(rig.snapshots)

    s3 = rig.run()
    rig.assert_sent_against(s3, s2)

    rig.restore_in_place(s1, "retired")
    s4 = rig.run()
    rig.assert_sent_against(s4, s1)


def test_a_mirror_sends_onward_against_what_the_copy_was_built_on(btrfs_three_volumes):
    """The upstream was rolled back to its first snapshot, so the mirror's third
    copy and its second were both received onto its first. The second carries a
    rewritten payload; only the first is what the third was built on."""
    upstream, mirror, onward = btrfs_three_volumes
    live = upstream / "live"
    subprocess.run(
        ["btrfs", "subvolume", "create", str(live)], check=True, capture_output=True
    )
    s1, s2, s3 = (f"{PREFIX}2026010{n}-120000" for n in (1, 2, 3))
    (live / "payload.bin").write_bytes(os.urandom(PAYLOAD))
    create_snapshot(live, upstream / s1)
    (live / "payload.bin").write_bytes(os.urandom(PAYLOAD))
    create_snapshot(live, upstream / s2)
    rolled_back = create_snapshot(upstream / s1, upstream / "back", readonly=False)
    (rolled_back / "stamp").write_text("after the rollback")
    create_snapshot(rolled_back, upstream / s3)

    send_snapshot(upstream / s1, mirror)
    send_snapshot(upstream / s2, mirror, parent=upstream / s1)
    send_snapshot(upstream / s3, mirror, parent=upstream / s1)
    send_snapshot(mirror / s1, onward)
    send_snapshot(mirror / s2, onward, parent=mirror / s1)

    def endpoint(path: Path) -> LocalEndpoint:
        return LocalEndpoint(config={"path": str(path), "snap_prefix": PREFIX})

    result = ops.sync_snapshots(endpoint(mirror), endpoint(onward))
    assert result.transferred_count == 1
    assert _show(onward / s3)["Parent UUID"] == _show(onward / s1)["UUID"]
    assert (onward / s3 / "payload.bin").read_bytes() == (
        upstream / s3 / "payload.bin"
    ).read_bytes()
