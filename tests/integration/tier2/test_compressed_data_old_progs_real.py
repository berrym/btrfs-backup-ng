"""Tier 2: ``compressed_data`` where the local btrfs-progs cannot do send stream v2.

btrfs-send(8): stream v2 "requires at least btrfs-progs 6.0 on both the sender
and receiver". On a machine whose btrfs-progs is older, a compressed send must
be refused BEFORE ``btrfs send`` runs, naming btrfs-progs and its version --
not left to btrfs's "unrecognized option '--compressed-data'", and never
silently sent uncompressed. The same transfer with the option off must
succeed: that is what tells a refusal for the option's sake from a broken
machine.

Skipped wherever the local btrfs-progs is 6.0 or newer: nothing to refuse there.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

from btrfs_backup_ng import __util__
from btrfs_backup_ng.core import operations as ops
from btrfs_backup_ng.core.compressed_send import (
    MIN_BTRFS_PROGS,
    describe,
    is_below,
    local_btrfs_progs_version,
)
from btrfs_backup_ng.endpoint.local import LocalEndpoint

from .conftest import create_snapshot, requires_btrfs

PREFIX = "home-"
FIRST = "home-20260101-120000"


def _endpoint(path: Path) -> LocalEndpoint:
    return LocalEndpoint(
        config={"path": str(path), "snap_prefix": PREFIX, "fs_checks": "skip"}
    )


def _listed(endpoint: LocalEndpoint, name: str):
    for snap in endpoint.list_snapshots(flush_cache=True):
        if snap.get_name() == name:
            return snap
    raise AssertionError(f"{name} is not listed at {endpoint.config['path']}")


def _original(source: Path) -> Path:
    data = source / "data"
    subprocess.run(
        ["btrfs", "subvolume", "create", str(data)], check=True, capture_output=True
    )
    (data / "file.txt").write_text("payload")
    return create_snapshot(data, source / FIRST, readonly=True)


def _old_local_progs() -> str:
    """The local btrfs-progs version, after skipping where it can do stream v2.

    Read from `btrfs --version` here, and required to agree with the product's
    reader: the premise a cell skips on does not rest on the code under test.
    """
    said = subprocess.run(
        ["btrfs", "--version"], check=True, capture_output=True, text=True
    ).stdout
    match = re.search(r"btrfs-progs\s+v(\d+(?:\.\d+)*)", said)
    assert match, said
    version = tuple(int(part) for part in match.group(1).split("."))
    assert version == local_btrfs_progs_version(), said
    if not is_below(version, MIN_BTRFS_PROGS):
        pytest.skip(
            f"local btrfs-progs {describe(version)} can send stream v2; "
            "nothing to refuse"
        )
    return describe(version)


@pytest.mark.tier2
@requires_btrfs
class TestCompressedDataOnOldLocalBtrfsProgs:
    def test_this_btrfs_cannot_send_compressed_data_at_all(self, btrfs_source_and_dest):
        """The premise, as btrfs itself states it."""
        _old_local_progs()
        source, _dest = btrfs_source_and_dest
        original = _original(source)
        btrfs = subprocess.run(
            ["btrfs", "send", "--compressed-data", str(original)],
            capture_output=True,
            text=True,
        )
        assert btrfs.returncode != 0
        assert "--compressed-data" in btrfs.stderr

    def test_a_compressed_send_is_refused_before_btrfs_runs(
        self, btrfs_source_and_dest, monkeypatch
    ):
        version = _old_local_progs()
        source, dest = btrfs_source_and_dest
        _original(source)
        src_ep = _endpoint(source)
        src_ep.config["compressed_data"] = True
        snapshot = _listed(src_ep, FIRST)
        dest_ep = _endpoint(dest)
        dest_ep.config["compressed_data"] = True

        def no_send(self, *args, **kwargs):
            raise AssertionError(
                "btrfs send was started although it cannot do stream v2"
            )

        monkeypatch.setattr(LocalEndpoint, "send", no_send)

        # An environment limit stops the run, as a destination that does not
        # exist does (core.operations._ensure_destination_exists): it holds for
        # every snapshot, so there is nothing to go on to. Not a failed
        # snapshot among others.
        with pytest.raises(__util__.AbortError) as refused:
            ops._execute_transfers(
                src_ep, dest_ep, [(snapshot, None)], {"check_space": False}
            )

        text = str(refused.value)
        lines = text.splitlines()
        assert lines[0] == "This transfer uses send stream v2, and a side cannot do it:"
        assert lines[-1] == (
            "Upgrade btrfs-progs (and, where it sends, Linux) on the named hosts, "
            "or turn compressed_data off."
        )
        assert (
            f"  - btrfs-progs {version} on this host cannot send with "
            f"--compressed-data: send stream v2 needs btrfs-progs "
            f"{describe(MIN_BTRFS_PROGS)} or newer on the sender."
        ) in lines
        # The receiver is this same machine, and is told the same about itself.
        assert (
            f"  - btrfs-progs {version} on this host cannot receive send stream "
            f"v2: it needs btrfs-progs {describe(MIN_BTRFS_PROGS)} or newer on "
            "the receiver."
        ) in lines
        assert "unrecognized option" not in text
        assert not (dest / FIRST).exists(), "something was received although refused"

    def test_the_same_transfer_without_the_option_succeeds(self, btrfs_source_and_dest):
        _old_local_progs()
        source, dest = btrfs_source_and_dest
        _original(source)
        src_ep = _endpoint(source)
        snapshot = _listed(src_ep, FIRST)
        dest_ep = _endpoint(dest)

        result = ops._execute_transfers(
            src_ep, dest_ep, [(snapshot, None)], {"check_space": False}
        )

        assert result.transferred_count == 1 and result.failed_count == 0
        assert (dest / FIRST / "file.txt").read_text() == "payload"
