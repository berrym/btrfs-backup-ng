"""Tier 2: a volume replaced by a snapshot of itself, snapshots inside it.

With the default ``snapshot_dir``, the snapshots are in the volume. A snapshot
of the volume has an empty directory where each of them was, so after the
volume is replaced by a writable snapshot of one of its snapshots, its
``.snapshots`` has such a directory under the name of every earlier one. The
runs after that go on: those directories are not snapshots.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from .conftest import create_snapshot, requires_btrfs

pytestmark = [pytest.mark.tier2, requires_btrfs]

PREFIX = "v-"


class _Rig:
    def __init__(self, source: Path, dest: Path, tmp_path: Path):
        self.live = source / "vol"
        self.target = dest / "t"
        self.target.mkdir()
        subprocess.run(
            ["btrfs", "subvolume", "create", str(self.live)],
            check=True,
            capture_output=True,
        )
        self.config = tmp_path / "config.toml"
        self.config.write_text(
            '[global.retention]\nmin = "0s"\nkeep = 50\n'
            f'\n[[volumes]]\npath = "{self.live}"\nsnapshot_prefix = "{PREFIX}"\n'
            f'\n[[volumes.targets]]\npath = "{self.target}"\n'
        )
        runtime = tmp_path / "runtime"
        runtime.mkdir(mode=0o700)
        self.env = {**os.environ, "COLUMNS": "200", "XDG_RUNTIME_DIR": str(runtime)}

    @property
    def snapshots(self) -> Path:
        return self.live / ".snapshots"

    def command(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "btrfs_backup_ng", "-c", str(self.config), *args],
            capture_output=True,
            text=True,
            env=self.env,
            timeout=300,
        )

    def run(self) -> subprocess.CompletedProcess[str]:
        time.sleep(1.1)  # names are to the second
        (self.live / "stamp").write_text(str(time.time()))
        return self.command("run")

    def names(self, directory: Path) -> list[str]:
        return sorted(p.name for p in directory.iterdir() if p.name.startswith(PREFIX))


@pytest.fixture
def rig(btrfs_source_and_dest, tmp_path) -> _Rig:
    return _Rig(*btrfs_source_and_dest, tmp_path)


def test_runs_go_on_after_the_volume_is_replaced_by_its_snapshot(rig: _Rig):
    for _ in range(3):
        done = rig.run()
        assert done.returncode == 0, done.stdout + done.stderr
    earlier = rig.names(rig.snapshots)
    assert len(earlier) == 3 and rig.names(rig.target) == earlier

    old = rig.live.with_name("old")
    rig.live.rename(old)
    create_snapshot(old / ".snapshots" / earlier[-1], rig.live, readonly=False)
    # What this is about: the two snapshots that were in the volume when the
    # newest one was taken are empty directories in the new volume.
    left = rig.names(rig.snapshots)
    assert left == earlier[:2]
    assert all((rig.snapshots / name).stat().st_ino == 2 for name in left)

    done = rig.run()
    assert done.returncode == 0, done.stdout + done.stderr
    (new,) = set(rig.names(rig.snapshots)) - set(left)
    assert (rig.snapshots / new).stat().st_ino == 256
    assert rig.names(rig.target) == [*earlier, new]

    # Told once what they are and how to be rid of them; they are not removed,
    # and not offered as snapshots.
    assert "rmdir" in done.stdout + done.stderr
    assert all((rig.snapshots / name).stat().st_ino == 2 for name in left)
    listed = rig.command("list")
    assert listed.returncode == 0, listed.stdout + listed.stderr
    assert new in listed.stdout
    for name in left:
        assert f"{rig.snapshots / name}" not in listed.stdout

    # Removed as the message says, nothing changes for the runs after.
    for name in left:
        (rig.snapshots / name).rmdir()
    done = rig.run()
    assert done.returncode == 0, done.stdout + done.stderr
    assert "rmdir" not in done.stdout + done.stderr
    assert len(rig.names(rig.target)) == 5
