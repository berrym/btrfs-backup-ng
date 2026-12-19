"""The empty directories a rollback leaves under the names of snapshots.

A snapshot does not contain the subvolumes nested in its source: it has an
empty directory, inode 2, where each was. With the snapshots inside the volume,
a volume replaced by a snapshot of itself has such a directory under the name
of every earlier snapshot. They are not snapshots, and are not listed as such.
"""

from __future__ import annotations

import logging
import os
import stat
from pathlib import Path

import pytest

from btrfs_backup_ng import __util__
from btrfs_backup_ng.core import subvolumes
from btrfs_backup_ng.endpoint.local import LocalEndpoint

FMT = "%Y%m%d-%H%M%S"


def _status(inode: int, mode: int = stat.S_IFDIR | 0o755) -> os.stat_result:
    return os.stat_result((mode, inode, 1, 1, 0, 0, 0, 0, 0, 0))


class TestIsPlaceholder:
    @pytest.fixture
    def looked_at(self, monkeypatch):
        """What lstat finds, and whether the place is on btrfs."""
        found = {"status": _status(2), "btrfs": True}

        def lstat(path):
            if isinstance(found["status"], Exception):
                raise found["status"]
            return found["status"]

        monkeypatch.setattr(__util__.os, "lstat", lstat)
        monkeypatch.setattr(__util__, "is_btrfs", lambda path: found["btrfs"])
        return found

    def test_an_empty_directory_with_the_number_is_one(self, looked_at):
        assert __util__.is_placeholder("/v/.snapshots/v-1")

    @pytest.mark.parametrize("inode", [__util__.SUBVOLUME_ROOT_INODE, 257, 1, 3])
    def test_any_other_directory_is_not(self, looked_at, inode):
        looked_at["status"] = _status(inode)
        assert not __util__.is_placeholder("/v/.snapshots/v-1")

    def test_the_number_on_another_filesystem_means_something_else(self, looked_at):
        looked_at["btrfs"] = False
        assert not __util__.is_placeholder("/mnt/ext4")

    def test_what_is_not_a_directory_is_not(self, looked_at):
        looked_at["status"] = _status(2, stat.S_IFLNK | 0o777)
        assert not __util__.is_placeholder("/v/.snapshots/v-1")

    def test_what_cannot_be_looked_at_is_not(self, looked_at):
        looked_at["status"] = PermissionError(13, "Permission denied")
        assert not __util__.is_placeholder("/v/.snapshots/v-1")

    def test_a_link_is_not_followed(self, tmp_path, monkeypatch):
        (tmp_path / "there").mkdir()
        (tmp_path / "link").symlink_to("there")
        seen = []
        real = os.lstat
        monkeypatch.setattr(
            __util__.os, "lstat", lambda path: seen.append(path) or real(path)
        )
        monkeypatch.setattr(__util__.os, "stat", lambda *a, **k: pytest.fail("stat"))
        assert not __util__.is_placeholder(tmp_path / "link")
        assert seen == [tmp_path / "link"]

    def test_there_is_one_number_for_it(self):
        assert (
            subvolumes._PLACEHOLDER_INODE == __util__.SUBVOLUME_PLACEHOLDER_INODE == 2
        )


class TestListing:
    @pytest.fixture
    def endpoint(self, tmp_path, monkeypatch):
        for name in ("v-20260101-000000", "v-20260102-000000", "v-20260103-000000"):
            (tmp_path / name).mkdir()
        monkeypatch.setattr(
            __util__,
            "is_placeholder",
            lambda path: Path(path).name == "v-20260102-000000",
        )
        return LocalEndpoint(
            config={
                "path": tmp_path,
                "source": "/v",
                "snap_prefix": "v-",
                "timestamp_format": FMT,
            }
        )

    def test_it_is_left_out_and_the_others_are_listed(self, endpoint):
        names = [s.get_name() for s in endpoint.list_snapshots()]
        assert names == ["v-20260101-000000", "v-20260103-000000"]

    def test_it_is_named_with_the_way_to_remove_it(self, endpoint, shared_log):
        endpoint.list_snapshots()
        (said,) = [m for m in shared_log.messages(logging.INFO) if "empty dir" in m]
        assert "v-20260102-000000" in said
        assert "v-20260101-000000" not in said
        assert "rmdir" in said

    def test_nothing_is_said_where_there_is_none(
        self, endpoint, shared_log, monkeypatch
    ):
        monkeypatch.setattr(__util__, "is_placeholder", lambda path: False)
        assert len(endpoint.list_snapshots()) == 3
        assert not [m for m in shared_log.messages() if "empty dir" in m]

    def test_it_is_not_removed(self, endpoint, tmp_path):
        endpoint.list_snapshots()
        assert (tmp_path / "v-20260102-000000").is_dir()
