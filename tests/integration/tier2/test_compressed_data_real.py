"""Tier 2: ``compressed_data`` end to end, where btrfs-progs and Linux can do it.

With the option on, ``btrfs send --compressed-data`` passes compressed extents
through as they are stored (send stream v2, ``encoded_write`` commands) instead
of decompressing them for the stream. Driven through the command line as an
operator would: ``run`` twice into a local target and a raw:// store, then
``restore`` from the store. What must hold:

- the local target receives the data compressed as it was at the source, on a
  filesystem mounted without any compression option of its own;
- the store holds v2 streams with encoded writes, the incremental one too;
- a restore of those streams gives back the data byte for byte, without the
  option, since a stored stream is what it is;
- with the option off, the stream is v1, carries no encoded write, and the
  copy lands uncompressed.

Needs root, btrfs and a btrfs-progs and Linux that can send stream v2; skips
otherwise (``test_compressed_data_old_progs_real`` covers the machines that
cannot).
"""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

from btrfs_backup_ng.core.compressed_send import (
    STREAM_HEADER_SIZE,
    local_host,
    send_problems,
    stream_header_is_v2,
)

from .conftest import requires_btrfs

pytestmark = [pytest.mark.tier2, requires_btrfs]

#: Compresses well, so zstd stores it compressed and the extents show it.
TEXT = b"the quick brown fox jumps over the lazy dog\n" * 24_000


def _can_send_v2() -> None:
    problems = send_problems(local_host())
    if problems:
        pytest.skip("; ".join(problems))


def _cli(*argv: str) -> subprocess.CompletedProcess:
    env = {**os.environ, "COLUMNS": "200"}
    env.pop("BTRFS_BACKUP_LOG_LEVEL", None)
    return subprocess.run(
        [sys.executable, "-m", "btrfs_backup_ng", *argv],
        capture_output=True,
        text=True,
        env=env,
        timeout=300,
    )


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _compressed_extents(path: Path) -> bool:
    """Whether ``path`` is stored in compressed extents: FIEMAP's "encoded"."""
    if shutil.which("filefrag") is None:
        pytest.skip("filefrag is not installed")
    said = subprocess.run(
        ["filefrag", "-v", str(path)], check=True, capture_output=True, text=True
    ).stdout
    return "encoded" in said


def _write(path: Path, data: bytes) -> None:
    """Write ``data`` and have it on disk: until writeback, btrfs has not
    compressed it, and FIEMAP says "delalloc", not "encoded"."""
    with path.open("wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())


def _stream_head(stream: Path) -> bytes:
    with stream.open("rb") as handle:
        return handle.read(STREAM_HEADER_SIZE)


def _dump(stream: Path) -> str:
    return subprocess.run(
        ["btrfs", "receive", "--dump", "-f", str(stream)],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def _volume(source: Path) -> Path:
    """A subvolume whose new files are stored zstd-compressed."""
    data = source / "vol"
    subprocess.run(
        ["btrfs", "subvolume", "create", str(data)], check=True, capture_output=True
    )
    subprocess.run(
        ["btrfs", "property", "set", str(data), "compression", "zstd"],
        check=True,
        capture_output=True,
    )
    return data


def _config(tmp_path: Path, data: Path, targets: list[str], *, compressed: bool):
    config = tmp_path / "config.toml"
    lines = [
        "[global]",
        'snapshot_dir = ".snapshots"',
        f"compressed_data = {'true' if compressed else 'false'}",
        "",
        "[global.retention]",
        'min = "all"',
        "",
        "[[volumes]]",
        f'path = "{data}"',
        'snapshot_prefix = "vol-"',
    ]
    for target in targets:
        lines += ["", "[[volumes.targets]]", f'path = "{target}"']
    config.write_text("\n".join(lines) + "\n")
    return config


def _run(config: Path) -> None:
    done = _cli("-c", str(config), "run")
    assert done.returncode == 0, done.stdout + done.stderr


def _backups(directory: Path) -> list[Path]:
    return sorted(p for p in directory.iterdir() if p.name.startswith("vol-"))


class TestACompressedBackupKeepsItsCompression:
    def test_run_twice_then_restore(self, btrfs_source_and_dest, tmp_path):
        _can_send_v2()
        source, dest = btrfs_source_and_dest
        data = _volume(source)
        _write(data / "first.txt", TEXT)
        assert _compressed_extents(data / "first.txt"), "the premise: stored compressed"
        local = dest / "local"
        local.mkdir()
        store = dest / "store"
        store.mkdir()
        config = _config(
            tmp_path, data, [str(local), f"raw://{store}"], compressed=True
        )

        _run(config)
        # A second snapshot, a second apart so the names differ, sent as an
        # increment on the first.
        time.sleep(1.1)
        _write(data / "second.txt", TEXT[::-1])
        _run(config)

        received = _backups(local)
        assert len(received) == 2, received
        newest = received[-1]
        for name in ("first.txt", "second.txt"):
            assert _digest(newest / name) == _digest(data / name)
            assert _compressed_extents(newest / name), (
                f"{name} was received uncompressed: the compressed data did not "
                "pass through"
            )

        streams = sorted(store.glob("vol-*.btrfs"))
        assert len(streams) == 2, list(store.iterdir())
        for stream in streams:
            assert stream_header_is_v2(_stream_head(stream)), stream.name
            assert "encoded_write" in _dump(stream), stream.name

        restore_to = source / "restored"
        restore_to.mkdir()
        restored = _cli("restore", f"raw://{store}", str(restore_to), "--all")
        assert restored.returncode == 0, restored.stdout + restored.stderr
        copies = _backups(restore_to)
        assert len(copies) == 2, list(restore_to.iterdir())
        # The full stream's copy, then the increment's: each as it was sent.
        assert _digest(copies[0] / "first.txt") == _digest(data / "first.txt")
        assert not (copies[0] / "second.txt").exists()
        for name in ("first.txt", "second.txt"):
            assert _digest(copies[-1] / name) == _digest(data / name)


class TestWithoutTheOptionNothingChanges:
    def test_a_v1_stream_and_uncompressed_copies(self, btrfs_source_and_dest, tmp_path):
        """The control for the cell above: the same data, sent the way it
        always was, is decompressed for the stream and lands uncompressed."""
        source, dest = btrfs_source_and_dest
        data = _volume(source)
        _write(data / "first.txt", TEXT)
        local = dest / "local"
        local.mkdir()
        store = dest / "store"
        store.mkdir()
        _run(_config(tmp_path, data, [str(local), f"raw://{store}"], compressed=False))

        (stream,) = store.glob("vol-*.btrfs")
        assert not stream_header_is_v2(_stream_head(stream))
        assert "encoded_write" not in _dump(stream)
        (copy,) = _backups(local)
        assert _digest(copy / "first.txt") == _digest(data / "first.txt")
        assert not _compressed_extents(copy / "first.txt")
