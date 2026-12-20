"""A snapshot received from a raw target is cached as the destination lists it.

A raw target's snapshots carry no prefix: the name is all they have. After a
transfer the destination adds what it received to the listing it has cached,
and sorts. Added under the prefix of the endpoint it came from, a snapshot
restored from a raw target could not be compared with the ones the destination
already held, and a restore that had landed and been verified ended with
"prefixes don't match".
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from btrfs_backup_ng import __util__
from btrfs_backup_ng.endpoint.local import LocalEndpoint
from btrfs_backup_ng.endpoint.raw_metadata import RawSnapshot


def _destination(tmp_path: Path, prefix: str = "home-") -> LocalEndpoint:
    (tmp_path / f"{prefix}20260101-000000").mkdir()
    endpoint = LocalEndpoint(
        config={"path": str(tmp_path), "snap_prefix": prefix, "fs_checks": "skip"}
    )
    assert [s.get_name() for s in endpoint.list_snapshots()] == [
        f"{prefix}20260101-000000"
    ]
    return endpoint


def test_one_from_a_raw_target_sorts_among_the_destinations_own(tmp_path):
    endpoint = _destination(tmp_path)
    name = "home-20251231-000000"
    raw = RawSnapshot(
        name=name,
        stream_path=tmp_path / "raw" / f"{name}.btrfs",
        created=datetime(2025, 12, 31, tzinfo=timezone.utc),
    )
    assert raw.prefix == ""

    endpoint.add_snapshot(raw)

    listed = endpoint.list_snapshots()
    assert [s.get_name() for s in listed] == [name, "home-20260101-000000"]
    assert {s.prefix for s in listed} == {"home-"}
    assert all(str(s.get_path()) == str(tmp_path / s.get_name()) for s in listed)


def test_one_from_a_btrfs_endpoint_is_cached_as_before(tmp_path):
    endpoint = _destination(tmp_path)
    source = __util__.Snapshot(
        "/elsewhere", "home-", endpoint, name="home-20260102-000000"
    )

    endpoint.add_snapshot(source)

    listed = endpoint.list_snapshots()
    assert [s.get_name() for s in listed] == [
        "home-20260101-000000",
        "home-20260102-000000",
    ]
    assert {s.prefix for s in listed} == {"home-"}


def test_a_name_outside_the_destinations_prefix_keeps_its_own(tmp_path):
    """Nothing is renamed: a snapshot the listing would not show under this
    endpoint's prefix is not given it."""
    endpoint = LocalEndpoint(
        config={"path": str(tmp_path), "snap_prefix": "home-", "fs_checks": "skip"}
    )
    assert endpoint.list_snapshots() == []
    other = __util__.Snapshot(
        "/elsewhere", "root-", endpoint, name="root-20260102-000000"
    )

    endpoint.add_snapshot(other)

    (cached,) = endpoint.list_snapshots()
    assert (cached.get_name(), cached.prefix) == ("root-20260102-000000", "root-")
