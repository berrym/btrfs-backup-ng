"""``restore --volume PATH --in-place``: what it refuses and how it decides.

What it does to a real filesystem is in the tier 2 tests. Here are the parts
that read and decide: the mount table, the options a volume is mounted with
again, who has it open, the journal of an interrupted run, and each way the
exchange is given up with the volume left as it was.
"""

from __future__ import annotations

import json
from contextlib import contextmanager
import os
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from btrfs_backup_ng import __util__
from btrfs_backup_ng.cli import restore_inplace
from btrfs_backup_ng.cli.dispatcher import main
from btrfs_backup_ng.core import inplace
from btrfs_backup_ng.core import restore as core_restore
from btrfs_backup_ng.core.inplace import (
    AFTER,
    BEFORE,
    DONE,
    PREPARING,
    REPLACING,
    STAGED,
    UNDOING,
    UNDONE,
    InPlace,
    InPlaceRefused,
    Journal,
    Mount,
)
from btrfs_backup_ng.core.restore import RestoreError

TABLE = """\
28 1 0:25 /root / rw,relatime shared:1 - btrfs /dev/sda2 rw,seclabel,ssd,subvolid=257,subvol=/root
40 28 0:25 /home /home rw,noatime shared:20 - btrfs /dev/sda2 rw,seclabel,ssd,subvolid=258,subvol=/home
41 28 0:25 /snapshots /snapshots rw,relatime shared:21 - btrfs /dev/sda2 rw,seclabel,ssd,subvolid=259,subvol=/snapshots
50 28 0:40 / /mnt/a\\040b rw - ext4 /dev/sdb1 rw
60 28 0:50 / /boot rw - btrfs /dev/sdc1 rw,subvolid=5,subvol=/
bad line
"""


def _run(argv, capsys):
    rc = main(argv)
    captured = capsys.readouterr()
    return rc, " ".join((captured.out + captured.err).split())


class TestTheMountTable:
    def test_each_mount_with_both_kinds_of_options(self):
        mounts = inplace.parse_mountinfo(TABLE)
        assert [m.mount_point for m in mounts] == [
            "/",
            "/home",
            "/snapshots",
            "/mnt/a b",
            "/boot",
        ]
        home = mounts[1]
        assert (home.id, home.root, home.fs_type, home.source) == (
            "40",
            "/home",
            "btrfs",
            "/dev/sda2",
        )
        assert home.options == "rw,noatime"
        assert home.super_options == "rw,seclabel,ssd,subvolid=258,subvol=/home"

    def test_the_options_to_mount_it_again_leave_the_number_out(self):
        home = inplace.parse_mountinfo(TABLE)[1]
        options = inplace.remount_options(home, "/home").split(",")
        assert options[0] == "subvol=/home"
        assert not [o for o in options if o.startswith("subvolid=")]
        assert options.count("rw") == 1
        assert {"noatime", "seclabel", "ssd"} <= set(options)

    def test_a_read_only_mount_stays_read_only(self):
        mount = Mount(
            "1", "/v", "/m", "ro,relatime", "btrfs", "/dev/x", "rw,subvolid=9"
        )
        assert "ro" in inplace.remount_options(mount, "/v").split(",")


class TestTheNameOfAReplacedVolume:
    def test_it_says_when_and_which(self):
        assert (
            inplace.replaced_name("home", 0, ["home-", ""])
            == "replaced-19700101T000000Z-home"
        )

    @pytest.mark.parametrize("prefix", ["r", "replaced-", "replaced-1970"])
    def test_a_prefix_that_would_match_it_is_refused(self, prefix):
        with pytest.raises(InPlaceRefused, match="taken for a snapshot"):
            inplace.replaced_name("home", 0, ["home-", prefix])


class TestFstab:
    def _fstab(self, tmp_path, text):
        (tmp_path / "fstab").write_text(text)
        return tmp_path / "fstab"

    def test_an_entry_by_number_for_the_mount_point_is_found(self, tmp_path):
        fstab = self._fstab(
            tmp_path,
            "# /dev/x /home btrfs subvolid=258 0 0\n"
            "UUID=1 / btrfs subvol=/root,subvolid=257 0 0\n"
            "UUID=1 /home btrfs noatime,subvolid=258 0 0\n"
            "UUID=1 /data btrfs subvolid=300 0 0\n",
        )
        assert inplace.fstab_by_number({"/home"}, fstab) == [
            "UUID=1 /home btrfs noatime,subvolid=258 0 0"
        ]

    def test_an_entry_by_name_is_fine_and_no_fstab_is_no_entry(self, tmp_path):
        fstab = self._fstab(tmp_path, "UUID=1 /home btrfs subvol=/home 0 0\n")
        assert inplace.fstab_by_number({"/home"}, fstab) == []
        assert inplace.fstab_by_number({"/home"}, tmp_path / "none") == []

    def test_a_mount_point_with_a_space(self, tmp_path):
        fstab = self._fstab(tmp_path, "UUID=1 /my\\040home btrfs subvolid=9 0 0\n")
        assert len(inplace.fstab_by_number({"/my home"}, fstab)) == 1


class TestWhoHasItOpen:
    @pytest.fixture
    def proc(self, tmp_path):
        def process(pid, name, cwd, fds, exe="/usr/bin/x", maps=()):
            base = tmp_path / str(pid)
            (base / "fd").mkdir(parents=True)
            (base / "fdinfo").mkdir()
            (base / "comm").write_text(name + "\n")
            (base / "cwd").symlink_to(cwd)
            (base / "root").symlink_to("/")
            (base / "exe").symlink_to(exe)
            (base / "maps").write_text(
                "7f00-7f01 r--p 00000000 00:19 12                         /usr/lib/libc.so\n"
                "7f02-7f03 rw-p 00000000 00:00 0 \n"
                + "".join(f"7f04-7f05 r--s 00000000 00:19 13    {m}\n" for m in maps)
            )
            for number, (target, mount_id) in fds.items():
                (base / "fd" / str(number)).symlink_to(target)
                (base / "fdinfo" / str(number)).write_text(
                    f"pos:\t0\nflags:\t02\nmnt_id:\t{mount_id}\n"
                )

        process(100, "bash", "/home/user", {0: ("/dev/pts/1", "30")})
        process(200, "editor", "/", {3: ("/home/user/notes", "40")})
        process(300, "daemon", "/", {4: ("/deleted-name", "40")})
        process(400, "other", "/srv", {5: ("/homestead/file", "41")})
        process(500, "tool", "/", {}, exe="/home/user/bin/tool")
        process(600, "db", "/", {}, maps=["/home/user/my data.db", "/homestead/x"])
        (tmp_path / "self").mkdir()
        return str(tmp_path)

    def test_by_working_directory_by_path_and_by_mount(self, proc):
        found = inplace.holders({"40"}, ["/home"], proc)
        assert found == [
            "100 (bash): working directory",
            "200 (editor): open file /home/user/notes",
            "300 (daemon): open file /deleted-name",
            "500 (tool): the program it runs",
            "600 (db): mapped file /home/user/my data.db",
        ]

    def test_a_path_that_only_begins_the_same_is_not_inside(self, proc):
        assert inplace.holders(set(), ["/home"], proc) == [
            "100 (bash): working directory",
            "200 (editor): open file /home/user/notes",
            "500 (tool): the program it runs",
            "600 (db): mapped file /home/user/my data.db",
        ]

    def test_nobody(self, proc):
        assert inplace.holders({"99"}, ["/elsewhere"], proc) == []


class TestMountedWhereTheSystemsMountsDoNotReach:
    def test_each_other_mount_namespace_is_read_once(self, tmp_path):
        def process(pid, namespace, table):
            base = tmp_path / str(pid)
            (base / "ns").mkdir(parents=True)
            (base / "ns" / "mnt").symlink_to(f"mnt:[{namespace}]")
            (base / "mountinfo").write_text(table)
            (base / "comm").write_text(f"p{pid}\n")

        (tmp_path / "self" / "ns").mkdir(parents=True)
        (tmp_path / "self" / "ns" / "mnt").symlink_to("mnt:[1]")
        private = TABLE.replace(" /home /home ", " /home /data ")
        process(10, 1, TABLE)  # this process's own: it keeps a copy, and ends
        process(20, 2, TABLE.replace(" /home /home ", " /gone /gone "))
        process(30, 3, private)
        process(31, 3, private)
        (tmp_path / "40").mkdir()  # gone while it was read

        def of_volume(mounts):
            return [m for m in mounts if m.root == "/home"]

        assert inplace.mounted_elsewhere(of_volume, str(tmp_path)) == [
            "/data (process 30 (p30))"
        ]


class TestTheDefaultSubvolume:
    @pytest.mark.parametrize(
        "said,number",
        [
            ("ID 5 (FS_TREE)\n", 5),
            ("ID 258 gen 31 top level 5 path home\n", 258),
            ("", None),
            ("ERROR: not a btrfs filesystem\n", None),
        ],
    )
    def test_read_from_what_btrfs_says(self, monkeypatch, said, number):
        monkeypatch.setattr(
            inplace.subprocess,
            "run",
            lambda *a, **k: SimpleNamespace(returncode=0, stdout=said, stderr=""),
        )
        assert inplace.default_subvolume(Path("/top")) == number

    def test_a_failing_btrfs_says_nothing(self, monkeypatch):
        monkeypatch.setattr(
            inplace.subprocess,
            "run",
            lambda *a, **k: SimpleNamespace(returncode=1, stdout="ID 5 x", stderr=""),
        )
        assert inplace.default_subvolume(Path("/top")) is None


class _Host:
    """The mount table of everybody else, and what was asked of it."""

    def __init__(self, table: str = TABLE) -> None:
        self.table = table
        self.asked: list[tuple[str, ...]] = []
        self.failing: dict[tuple[str, str], str] = {}
        self.after: dict[tuple[str, str], str] = {}

    def run(self, *command: str):
        self.asked.append(command)
        key = (command[0], command[-1])
        if key in self.failing:
            return SimpleNamespace(returncode=32, stdout="", stderr=self.failing[key])
        if key in self.after:
            self.table = self.after[key]
        elif command[0] == "umount":
            self.table = "".join(
                line
                for line in self.table.splitlines(keepends=True)
                if f" {command[1]} " not in line
            )
        elif command[0] == "mount":
            self.table += (
                f"90 28 0:25 /home {command[-1]} rw,noatime - btrfs "
                "/dev/sda2 rw,subvolid=999,subvol=/home\n"
            )
        return SimpleNamespace(returncode=0, stdout=self.table, stderr="")

    mounts = inplace.Host.mounts


class _Top:
    root = Path("/top")

    def path(self, path):
        path = Path(path)
        if not str(path).startswith(("/home", "/snapshots")):
            raise __util__.AbortError(f"{path} is not on the same btrfs filesystem.")
        return self.root / str(path).lstrip("/")


@pytest.fixture
def work(monkeypatch, tmp_path):
    """A volume /home, its snapshots in /snapshots, on /dev/sda2; the two
    subvolumes are 258 (the volume) and 400 (the staged one)."""
    monkeypatch.setattr(
        __util__, "mount_holding", lambda p: ("/dev/sda2", "/snapshots", "btrfs")
    )
    monkeypatch.setattr(__util__, "filesystem_identity", lambda device: device)
    ids = {Path("/top/home"): 258, Path("/top/snapshots"): 259}

    def info(path):
        number = ids.get(Path(path))
        if number is None:
            return None
        return __util__.SubvolumeInfo(
            "u", parents.get(Path(path), ""), "", False, tree_id=number
        )

    parents: dict[Path, str] = {}
    monkeypatch.setattr(__util__, "subvolume_info", info)
    monkeypatch.setattr(inplace.subvolumes, "nested", lambda fd: ([], []))
    monkeypatch.setattr(inplace.os, "open", lambda *a, **k: -1)
    monkeypatch.setattr(inplace.os, "close", lambda fd: None)
    monkeypatch.setattr(inplace.os, "sync", lambda: None)
    monkeypatch.setattr(inplace, "holders", lambda ids, paths, proc="/proc": [])
    monkeypatch.setattr(inplace, "fstab_by_number", lambda points, fstab=None: [])
    monkeypatch.setattr(inplace, "automount_unit", lambda p: "home.automount")
    monkeypatch.setattr(inplace, "mounted_elsewhere", lambda of, proc="/proc": [])
    monkeypatch.setattr(inplace, "default_subvolume", lambda path: 5)
    work = InPlace(_Top(), _Host(), Path("/home"), Path("/snapshots"), ["home-"])
    work.ids, work.parents = ids, parents
    written: list[str] = []
    monkeypatch.setattr(InPlace, "_write", lambda self, j: written.append(j.state))
    work.written = written

    def exchange(one, other):
        ids[Path(one)], ids[Path(other)] = ids.get(Path(other)), ids.get(Path(one))

    monkeypatch.setattr(inplace, "exchange", exchange)
    return work


def _journal(work, state=STAGED) -> Journal:
    work.ids[work.workspace / "replaced-x-home"] = 400
    return Journal(
        volume="/home",
        subvolume="/home",
        name="replaced-x-home",
        live_id=258,
        staged_id=400,
        snapshot="home-1",
        snapshot_uuid="u",
        state=state,
    )


class TestWhatIsRefusedBeforeAnything:
    def test_a_volume_with_nothing_in_the_way(self, work):
        (mount,) = work.check()
        assert mount.mount_point == "/home" and work.host.asked == [
            ("cat", "/proc/self/mountinfo")
        ]

    def _refused(self, work, match):
        with pytest.raises(InPlaceRefused, match=match) as refusal:
            work.check()
        assert "Nothing was changed" in str(refusal.value)
        assert not [c for c in work.host.asked if c[0] in ("mount", "umount")]

    def test_the_running_system(self, work, monkeypatch):
        work = InPlace(_Top(), work.host, Path("/home"), Path("/snapshots"), [])
        work.host.table = TABLE.replace(" /root / ", " /home / ")
        self._refused(work, "holds the running system")

    def test_a_subvolume_the_running_system_is_inside(self, work):
        work.host.table = TABLE.replace(" /root / ", " /home/sub / ")
        self._refused(work, "holds the running system")

    def test_what_is_not_a_subvolume(self, work):
        del work.ids[Path("/top/home")]
        self._refused(work, "not a btrfs subvolume")

    def test_snapshots_kept_inside_the_volume(self, work):
        work.base_top = Path("/top/home/.snapshots")
        work.ids[work.base_top] = 300  # a subvolume of their own, but inside
        self._refused(work, "outside it")

    def test_a_snapshot_directory_that_is_not_a_subvolume(self, work):
        del work.ids[Path("/top/snapshots")]
        self._refused(work, "subvolume of their own")

    def test_an_automount(self, work):
        work.host.table += "70 28 0:60 / /home rw - autofs systemd-1 rw,fd=44\n"
        self._refused(work, "systemctl stop home.automount")

    def test_a_directory_of_it_mounted_by_itself(self, work):
        work.host.table += (
            "71 28 0:25 /home/user /mnt/u rw - btrfs /dev/sda2 rw,subvolid=258\n"
        )
        self._refused(work, "/mnt/u")

    def test_another_filesystem_mounted_inside(self, work):
        work.host.table += "72 40 0:70 / /home/user/usb rw - vfat /dev/sdd1 rw\n"
        self._refused(work, "/home/user/usb")

    def test_a_mount_inside_where_it_shows_through_the_top_level(self, work):
        work.host.table += (
            "73 28 0:25 / /mnt/top rw - btrfs /dev/sda2 rw,subvolid=5,subvol=/\n"
            "74 73 0:70 / /mnt/top/home/usb rw - vfat /dev/sdd1 rw\n"
        )
        self._refused(work, "/mnt/top/home/usb")

    def test_something_else_mounted_over_it(self, work):
        """``umount /home`` would take the one on top."""
        work.host.table += "76 40 0:80 / /home rw - tmpfs tmpfs rw\n"
        self._refused(work, r"/home \(tmpfs tmpfs\)")

    @pytest.mark.parametrize("default", [258, None])
    def test_the_default_subvolume_or_one_that_cannot_be_told(
        self, work, monkeypatch, default
    ):
        monkeypatch.setattr(inplace, "default_subvolume", lambda path: default)
        self._refused(work, "set-default 5")

    def test_fstab_by_number(self, work, monkeypatch):
        monkeypatch.setattr(
            inplace, "fstab_by_number", lambda points, fstab=None: ["UUID=1 /home"]
        )
        self._refused(work, "subvol=")

    def test_subvolumes_inside_it(self, work, monkeypatch):
        monkeypatch.setattr(inplace.subvolumes, "nested", lambda fd: ([], ["a/b"]))
        self._refused(work, "/home/a/b")

    def test_somebody_who_has_it_open(self, work, monkeypatch):
        seen = {}

        def holders(ids, paths, proc="/proc"):
            seen.update(ids=ids, paths=paths)
            return ["7 (vim): open file /home/x"]

        monkeypatch.setattr(inplace, "holders", holders)
        work.host.table += (
            "73 28 0:25 / /mnt/top rw - btrfs /dev/sda2 rw,subvolid=5,subvol=/\n"
        )
        self._refused(work, r"7 \(vim\)")
        assert seen == {"ids": {"40"}, "paths": ["/home", "/mnt/top/home"]}

    def test_a_filesystem_whose_mounts_cannot_be_told(self, work, monkeypatch):
        """Without this every other answer would be read off an empty list,
        and the volume exchanged while mounted."""
        monkeypatch.setattr(__util__, "filesystem_identity", lambda d: d + "?")
        self._refused(work, "could not be told")

    def test_a_same_named_subvolume_of_another_filesystem_is_not_it(self, work):
        work.host.table += "75 28 0:90 /home /other rw - btrfs /dev/sdz rw\n"
        assert [m.mount_point for m in work.check()] == ["/home"]

    def test_a_volume_on_another_filesystem_than_its_snapshots(self, work):
        work = InPlace(_Top(), work.host, Path("/srv"), Path("/snapshots"), [])
        with pytest.raises(InPlaceRefused, match="of its own filesystem"):
            work.check()


class TestTheExchange:
    def test_unmounted_exchanged_and_mounted_as_it_was(self, work):
        journal = _journal(work)
        outcome = work.replace(journal)
        changes = [c for c in work.host.asked if c[0] in ("mount", "umount")]
        assert changes == [
            ("umount", "/home"),
            (
                "mount",
                "-t",
                "btrfs",
                "-o",
                "subvol=/home,rw,seclabel,ssd,noatime",
                "/dev/sda2",
                "/home",
            ),
        ]
        assert work.where(journal) == AFTER
        assert work.written == [REPLACING, DONE]
        assert outcome.kept == Path(
            "/snapshots/.btrfs-backup-ng.replaced/replaced-x-home"
        )
        assert outcome.mounted == ["/home"]

    def test_what_cannot_be_unmounted_stops_it_with_everything_as_it_was(
        self, work, monkeypatch
    ):
        work.host.table += (
            "80 28 0:25 /home /mnt/second rw - btrfs /dev/sda2 rw,subvolid=258\n"
        )
        work.host.failing[("umount", "/home")] = "umount: /home: target is busy."
        monkeypatch.setattr(inplace, "holders", lambda *a, **k: [])
        journal = _journal(work)
        # holders() answers nobody at check time and somebody at the refusal
        answers = iter([[], ["9 (cp): open file /home/f"]])
        monkeypatch.setattr(inplace, "holders", lambda *a, **k: next(answers))
        with pytest.raises(InPlaceRefused, match="target is busy") as refusal:
            work.replace(journal)
        assert "9 (cp)" in str(refusal.value) and "unchanged" in str(refusal.value)
        changes = [c[0] + " " + c[-1] for c in work.host.asked if c[0] != "cat"]
        assert changes == ["umount /mnt/second", "umount /home", "mount /mnt/second"]
        assert work.where(journal) == BEFORE
        assert work.written == [REPLACING, STAGED]

    def test_mounted_again_by_somebody_in_between_stops_it(self, work):
        """What an automount does: the name is not exchanged under a mount."""
        work.host.after[("umount", "/home")] = TABLE.replace(" 40 ", " 41 ")
        journal = _journal(work)
        with pytest.raises(InPlaceRefused, match="mounted again at /home"):
            work.replace(journal)
        assert work.where(journal) == BEFORE
        assert work.written == [REPLACING, STAGED]

    def test_another_subvolume_under_the_name_is_exchanged_back(
        self, work, monkeypatch
    ):
        journal = _journal(work)
        real = inplace.exchange
        calls = []

        def exchange(one, other):
            if not calls:
                work.ids[Path(one)] = 777  # somebody renamed in between
            calls.append((one, other))
            real(one, other)

        monkeypatch.setattr(inplace, "exchange", exchange)
        with pytest.raises(InPlaceRefused, match="taken back"):
            work.replace(journal)
        assert len(calls) == 2, "exchanged, and exchanged back"
        assert work.ids[work.workspace / "replaced-x-home"] == 400
        assert [c[0] for c in work.host.asked if c[0] != "cat"] == ["umount", "mount"]
        # The volume is not the subvolume the journal knows: it is not written
        # down as untouched, and nothing more is done on its word.
        assert work.written == [REPLACING] and work.where(journal) is None

    def test_still_mounted_where_the_systems_mounts_do_not_reach(
        self, work, monkeypatch
    ):
        monkeypatch.setattr(
            inplace,
            "mounted_elsewhere",
            lambda of, proc="/proc": ["/data (process 9 (x))"],
        )
        journal = _journal(work)
        with pytest.raises(InPlaceRefused, match=r"/data \(process 9 \(x\)\)") as e:
            work.replace(journal)
        # What a killed run of this program leaves there goes away unaided.
        assert "ends by itself within a minute" in str(e.value)
        assert work.where(journal) == BEFORE
        assert [c[0] for c in work.host.asked if c[0] != "cat"] == ["umount", "mount"]
        assert work.written == [REPLACING, STAGED]

    def test_a_volume_that_cannot_be_unmounted_is_replaced_and_it_is_said(
        self, work, caplog
    ):
        """Reached only inside the mount above it: nothing is unmounted, so
        nothing would refuse a file opened in the instant of the exchange."""
        work.host.table = "".join(
            line for line in TABLE.splitlines(keepends=True) if " /home " not in line
        )
        journal = _journal(work)
        with caplog.at_level("WARNING"):
            work.replace(journal)
        assert work.where(journal) == AFTER
        assert not [c for c in work.host.asked if c[0] in ("umount", "mount")]
        assert any("instant of the exchange" in r.getMessage() for r in caplog.records)

    def test_a_volume_that_is_unmounted_first_has_no_such_caveat(self, work, caplog):
        with caplog.at_level("WARNING"):
            work.replace(_journal(work))
        assert not any(
            "instant of the exchange" in r.getMessage() for r in caplog.records
        )

    def test_interrupted_right_after_the_exchange_it_is_not_called_untouched(
        self, work, monkeypatch
    ):
        """The exchange is done and the interrupt arrives before it is
        checked. Written down as never exchanged, the journal would have the
        replaced volume forgotten, or the restored one removed by an undo."""

        def interrupted():
            raise KeyboardInterrupt

        monkeypatch.setattr(inplace.os, "sync", interrupted)
        journal = _journal(work)
        with pytest.raises(KeyboardInterrupt):
            work.replace(journal)
        assert work.where(journal) == AFTER
        assert work.written == [REPLACING] and journal.state == REPLACING
        assert [c[0] for c in work.host.asked if c[0] != "cat"] == ["umount", "mount"]

    def test_interrupted_while_unmounting_it_is_mounted_again(self, work, monkeypatch):
        run = work.host.run

        def interrupted(*command):
            done = run(*command)
            if command[0] == "umount":
                raise KeyboardInterrupt
            return done

        monkeypatch.setattr(work.host, "run", interrupted)
        journal = _journal(work)
        with pytest.raises(KeyboardInterrupt):
            work.replace(journal)
        assert [m.mount_point for m in work.volume_mounts(work.host.mounts())] == [
            "/home"
        ]
        assert work.where(journal) == BEFORE and work.written == [REPLACING, STAGED]

    def test_what_cannot_be_mounted_again_keeps_the_journal_that_says_where(
        self, work, monkeypatch
    ):
        work.host.after[("umount", "/home")] = TABLE.replace(" /home /home ", " /x /x ")
        work.host.failing[("mount", "/home")] = "mount: no"
        monkeypatch.setattr(
            inplace,
            "mounted_elsewhere",
            lambda of, proc="/proc": ["/data (process 9 (x))"],
        )
        journal = _journal(work)
        with pytest.raises(InPlaceRefused, match="process 9"):
            work.replace(journal)
        assert work.where(journal) == BEFORE
        assert work.written == [REPLACING], "written down as mounted and untouched"
        assert journal.mounts[0]["mount_point"] == "/home"

    def test_a_journal_that_cannot_be_written_stops_it_before_anything(
        self, work, monkeypatch
    ):
        def full(self, journal):
            raise OSError(28, "No space left on device")

        monkeypatch.setattr(InPlace, "_write", full)
        journal = _journal(work)
        with pytest.raises(OSError):
            work.replace(journal)
        assert [c[0] for c in work.host.asked if c[0] != "cat"] == []
        assert journal.state == STAGED and work.where(journal) == BEFORE

    def test_a_mount_that_fails_afterwards_says_how_to_go_on(self, work):
        work.host.failing[("mount", "/home")] = "mount: wrong fs type"
        journal = _journal(work)
        with pytest.raises(InPlaceRefused, match="--resume") as refusal:
            work.replace(journal)
        assert "--undo" in str(refusal.value) and "wrong fs type" in str(refusal.value)
        assert "mount -t btrfs -o subvol=/home" in str(refusal.value)
        assert work.where(journal) == AFTER, "the exchange stands"
        assert work.written == [REPLACING], "and is not recorded as finished"

    def test_it_does_not_start_from_subvolumes_it_does_not_know(self, work):
        journal = _journal(work)
        work.ids[Path("/top/home")] = 999
        with pytest.raises(InPlaceRefused, match="nothing is done by guessing"):
            work.replace(journal)
        assert work.host.asked == []


class TestGoingOnAndGoingBack:
    @pytest.fixture
    def journaled(self, work, monkeypatch):
        holder = {}
        monkeypatch.setattr(InPlace, "journal", lambda self: holder.get("journal"))
        discarded = []
        monkeypatch.setattr(
            InPlace, "discard", lambda self, j: discarded.append(j.name)
        )

        def given(state, exchanged=False, mounted=True):
            journal = _journal(work, state)
            journal.mounts = [
                {
                    "mount_point": "/home",
                    "source": "/dev/sda2",
                    "options": "subvol=/home",
                }
            ]
            if exchanged:
                inplace.exchange(work.live, work.workspace / journal.name)
            if not mounted:
                work.host.run("umount", "/home")
                work.host.asked.clear()
            holder["journal"] = journal
            return journal

        work.given, work.discarded = given, discarded
        return work

    def _changes(self, work):
        return [c[0] for c in work.host.asked if c[0] != "cat"]

    def test_resume_before_the_exchange_does_it(self, journaled):
        journal = journaled.given(REPLACING, mounted=False)
        journaled.resume()
        assert journaled.where(journal) == AFTER and journal.state == DONE
        assert self._changes(journaled) == ["mount"]

    def test_resume_mounts_what_the_stopped_run_had_unmounted_already(self, journaled):
        """Stopped between two unmounts: one mount is still there and the
        other is only in the journal."""
        journal = journaled.given(REPLACING)
        journal.mounts.append(
            {"mount_point": "/mnt/b", "source": "/dev/sda2", "options": "subvol=/home"}
        )
        outcome = journaled.resume()
        assert journaled.where(journal) == AFTER and journal.state == DONE
        assert sorted(outcome.mounted) == ["/home", "/mnt/b"]
        mounted = [c[-1] for c in journaled.host.asked if c[0] == "mount"]
        assert sorted(mounted) == ["/home", "/mnt/b"]

    def test_an_undo_long_after_mounts_only_what_is_mounted_now(self, journaled):
        journal = journaled.given(DONE, exchanged=True)
        journal.mounts.append(
            {
                "mount_point": "/mnt/old",
                "source": "/dev/sda2",
                "options": "subvol=/home",
            }
        )
        assert journaled.undo().mounted == ["/home"]

    def test_an_undo_interrupted_after_its_exchange_removes_nothing(
        self, journaled, monkeypatch
    ):
        """The restored volume has been the volume, and may hold what was
        written to it since: it is not 'what was prepared'."""
        journal = journaled.given(REPLACING, exchanged=True)

        def interrupted():
            raise KeyboardInterrupt

        monkeypatch.setattr(inplace.os, "sync", interrupted)
        with pytest.raises(KeyboardInterrupt):
            journaled.undo()
        assert journaled.where(journal) == BEFORE and journal.state == UNDOING
        monkeypatch.setattr(inplace.os, "sync", lambda: None)
        outcome = journaled.undo()
        assert journal.state == UNDONE and outcome.kept is not None
        assert journaled.discarded == []

    def test_resume_after_the_exchange_only_mounts(self, journaled):
        journal = journaled.given(REPLACING, exchanged=True, mounted=False)
        journaled.resume()
        assert journaled.where(journal) == AFTER and journal.state == DONE
        assert self._changes(journaled) == ["mount"]

    def test_resume_of_an_undo_goes_on_backwards(self, journaled):
        journal = journaled.given(UNDOING, exchanged=True)
        journaled.resume()
        assert journaled.where(journal) == BEFORE and journal.state == UNDONE

    @pytest.mark.parametrize("state", [DONE, UNDONE, None])
    def test_resume_of_nothing_unfinished_is_refused(self, journaled, state):
        if state:
            journaled.given(state, exchanged=state == DONE)
        with pytest.raises(InPlaceRefused, match="unfinished"):
            journaled.resume()
        assert journaled.host.asked == []

    def test_undo_of_a_finished_restore(self, journaled):
        journal = journaled.given(DONE, exchanged=True)
        outcome = journaled.undo()
        assert journaled.where(journal) == BEFORE and journal.state == UNDONE
        assert self._changes(journaled) == ["umount", "mount"]
        assert outcome.kept and journaled.discarded == []

    def test_undo_before_the_exchange_removes_what_was_prepared(self, journaled):
        journaled.given(REPLACING, mounted=False)
        outcome = journaled.undo()
        assert outcome.kept is None and journaled.discarded == ["replaced-x-home"]
        assert self._changes(journaled) == ["mount"], "and mounts the volume"

    def test_undo_between_the_exchange_and_the_mounting(self, journaled):
        journal = journaled.given(REPLACING, exchanged=True, mounted=False)
        journaled.undo()
        assert journaled.where(journal) == BEFORE and journal.state == UNDONE
        assert self._changes(journaled) == ["mount"]

    @pytest.mark.parametrize("state", [UNDONE, None])
    def test_undo_of_nothing_is_refused(self, journaled, state):
        if state:
            journaled.given(state)
        with pytest.raises(InPlaceRefused, match="to undo"):
            journaled.undo()

    @pytest.mark.parametrize("action", ["undo", "resume"])
    def test_neither_guesses_when_the_subvolumes_are_others(self, journaled, action):
        journaled.given(REPLACING, exchanged=True)
        journaled.ids[Path("/top/home")] = 999
        with pytest.raises(InPlaceRefused, match="guessing"):
            getattr(journaled, action)()
        assert journaled.host.asked == [] and journaled.discarded == []

    def test_an_undo_is_not_gone_on_with_by_guessing_either(self, journaled):
        journal = journaled.given(UNDOING, exchanged=True)
        journaled.ids[Path("/top/home")] = 999
        with pytest.raises(InPlaceRefused, match="guessing"):
            journaled.resume()
        assert journaled.host.asked == [] and journal.state == UNDOING

    def test_a_finished_restore_found_exchanged_back_is_not_undone_again(
        self, journaled
    ):
        journaled.given(DONE, exchanged=False)
        with pytest.raises(InPlaceRefused, match="guessing"):
            journaled.undo()

    def test_an_unmounted_volume_is_found_by_what_the_journal_says(self, journaled):
        journal = journaled.given(REPLACING, exchanged=True, mounted=False)
        journaled.live = None  # /home is an empty mount point now
        journaled.resume()
        assert journaled.live == Path("/top/home") and journal.state == DONE


class TestWhatIsPreparedAndRemoved:
    def test_only_a_read_only_snapshot_is_prepared_from(self, work, monkeypatch):
        made = []
        monkeypatch.setattr(inplace.subvolumes, "open_entry", lambda fd, name: -1)
        monkeypatch.setattr(
            __util__,
            "subvolume_info_at",
            lambda fd: __util__.SubvolumeInfo("u", "", "", False, tree_id=7),
        )
        monkeypatch.setattr(
            inplace.subvolumes, "create_snapshot", lambda *a, **k: made.append(a)
        )
        with pytest.raises(InPlaceRefused, match="not the read-only snapshot"):
            work.stage("home-1", "u", [])
        assert made == [] and work.written == []

    @pytest.fixture
    def staging(self, work, monkeypatch):
        order = []
        monkeypatch.setattr(inplace.subvolumes, "open_entry", lambda fd, name: -1)
        monkeypatch.setattr(
            __util__,
            "subvolume_info_at",
            lambda fd: __util__.SubvolumeInfo("copy", "", "ID", True, tree_id=7),
        )

        @contextmanager
        def workspace(self, *, create=False):
            yield -1

        monkeypatch.setattr(InPlace, "_workspace", workspace)
        monkeypatch.setattr(
            InPlace, "_write", lambda self, j: order.append((j.state, j.staged_id))
        )

        def create(copy_fd, fd, name, read_only):
            order.append("snapshot")
            work.ids[work.workspace / name] = 400
            work.parents[work.workspace / name] = "copy"

        monkeypatch.setattr(inplace.subvolumes, "create_snapshot", create)
        monkeypatch.setattr(
            inplace.subvolumes,
            "delete_subvolume",
            lambda fd, name: (
                order.append("deleted") or work.ids.pop(work.workspace / name)
            ),
        )
        monkeypatch.setattr(
            inplace.os, "unlink", lambda *a, **k: order.append("unlinked")
        )
        work.order = order
        return work

    def test_the_journal_is_written_before_the_snapshot_is_made(self, staging):
        journal = staging.stage("home-1", "ID", [])
        assert staging.order == [(PREPARING, 0), "snapshot", (STAGED, 400)]
        assert (journal.live_id, journal.staged_id) == (258, 400)
        assert journal.snapshot_uuid == "copy"

    def test_a_copy_with_another_identity_is_not_the_one_verified(self, staging):
        with pytest.raises(InPlaceRefused, match="not the read-only snapshot"):
            staging.stage("home-1", "OTHER", [])
        with pytest.raises(InPlaceRefused, match="not the read-only snapshot"):
            staging.stage("home-1", "", [])
        assert staging.order == []

    def test_stopped_after_the_snapshot_it_is_removed_with_its_journal(
        self, staging, monkeypatch
    ):
        real = __util__.subvolume_info

        def stopped(path):
            if "replaced-" in str(path) and "stop" not in staging.order:
                staging.order.append("stop")
                raise KeyboardInterrupt
            return real(path)

        monkeypatch.setattr(__util__, "subvolume_info", stopped)
        with pytest.raises(KeyboardInterrupt):
            staging.stage("home-1", "ID", [])
        assert staging.order == [
            (PREPARING, 0),
            "snapshot",
            "stop",
            "deleted",
            "unlinked",
        ]

    def _preparing(self, work):
        journal = _journal(work, PREPARING)
        journal.staged_id, journal.snapshot_uuid = 0, "copy"
        work.parents[work.workspace / journal.name] = "copy"
        return journal

    def test_what_a_killed_run_had_prepared_is_removed_by_either(self, staging):
        for action in ("undo", "resume"):
            journal = self._preparing(staging)
            staging.journal = lambda journal=journal: journal
            staging.order.clear()
            outcome = getattr(staging, action)()
            assert staging.order == ["deleted", "unlinked"] and outcome.kept is None

    def test_killed_before_the_snapshot_only_the_journal_goes(self, staging):
        journal = self._preparing(staging)
        del staging.ids[staging.workspace / journal.name]
        staging.journal = lambda: journal
        staging.undo()
        assert staging.order == ["unlinked"]

    @pytest.mark.parametrize("what", ["parent", "volume", "is the volume"])
    def test_nothing_is_removed_that_is_not_that_snapshot(self, staging, what):
        journal = self._preparing(staging)
        entry = staging.workspace / journal.name
        if what == "parent":
            staging.parents[entry] = "something else"
        elif what == "volume":
            staging.ids[Path("/top/home")] = 999
        else:
            staging.ids[entry] = 258
            journal.live_id = 258
        staging.journal = lambda: journal
        with pytest.raises(InPlaceRefused, match="guessing"):
            staging.undo()
        assert staging.order == []

    @pytest.fixture
    def removing(self, work, monkeypatch):
        removed = []

        @contextmanager
        def workspace(self, *, create=False):
            yield -1

        monkeypatch.setattr(InPlace, "_workspace", workspace)
        monkeypatch.setattr(
            inplace.subvolumes,
            "delete_subvolume",
            lambda fd, name: removed.append(name),
        )
        monkeypatch.setattr(
            inplace.os, "unlink", lambda *a, **k: removed.append("journal")
        )
        work.removed = removed
        return work

    def test_what_was_prepared_and_never_exchanged_is_removed(self, removing):
        removing.discard(_journal(removing))
        assert removing.removed == ["replaced-x-home", "journal"]

    def test_after_the_exchange_the_name_holds_the_volume_and_stays(self, removing):
        journal = _journal(removing)
        inplace.exchange(removing.live, removing.workspace / journal.name)
        removing.discard(journal)
        assert removing.removed == [], "the replaced volume, or the journal, went"

    def test_another_subvolume_under_the_name_stays(self, removing):
        journal = _journal(removing)
        removing.ids[removing.workspace / journal.name] = 555
        removing.discard(journal)
        assert removing.removed == []


class TestTheJournalFile:
    @pytest.fixture
    def real(self, tmp_path, monkeypatch):
        """A workspace in a real directory, taken for root's."""
        base = tmp_path / "snapshots"
        base.mkdir()
        monkeypatch.setattr(
            __util__, "mount_holding", lambda p: ("/dev/x", "/", "btrfs")
        )
        monkeypatch.setattr(__util__, "filesystem_identity", lambda device: device)
        fstat = os.fstat

        def rooted(fd):
            found = fstat(fd)
            return os.stat_result((found.st_mode, *found[1:4], 0, *found[5:]))

        monkeypatch.setattr(inplace.os, "fstat", rooted)
        top = SimpleNamespace(root=tmp_path, path=lambda p: Path(p))
        work = InPlace(top, _Host(), tmp_path / "home", base, [])
        work.dir = base / inplace.WORKSPACE_NAME
        return work

    def _stored(self, work, **changes):
        journal = Journal(
            volume=str(work.volume),
            subvolume="/home",
            name="replaced-x-home",
            live_id=1,
            staged_id=2,
            snapshot="s",
            snapshot_uuid="u",
        )
        data = {**journal.__dict__, **changes}
        work.dir.mkdir(mode=0o700, exist_ok=True)
        (work.dir / "home.json").write_text(json.dumps(data))

    def test_none_where_there_is_no_workspace_or_no_file(self, real):
        assert real.journal() is None
        real.dir.mkdir(mode=0o700)
        assert real.journal() is None and real.unfinished() is None

    def test_written_and_read_back(self, real):
        journal = Journal("%s" % real.volume, "/home", "n", 1, 2, "s", "u")
        real._write(journal)
        assert stat.S_IMODE(real.dir.stat().st_mode) == 0o700
        assert real.journal() == journal and real.unfinished() == journal

    @pytest.mark.parametrize(
        "changes",
        [
            {"version": 2},
            {"volume": "/other"},
            {"name": "../../etc"},
            {"name": "a/b"},
            {"name": ".."},
            {"subvolume": "/a/../b"},
            {"subvolume": "relative"},
            {"live_id": "1"},
            {"state": "finished"},
            {"mounts": [{"mount_point": "/home"}]},
            {"mounts": ["/home"]},
            {"unknown": 1},
        ],
        ids=str,
    )
    def test_one_that_does_not_describe_this_volume_is_not_acted_on(
        self, real, changes
    ):
        self._stored(real, **changes)
        with pytest.raises(InPlaceRefused, match="nothing is done without it"):
            real.journal()

    def test_one_that_is_not_json(self, real):
        real.dir.mkdir(mode=0o700)
        (real.dir / "home.json").write_text("{")
        with pytest.raises(InPlaceRefused, match="cannot be read"):
            real.unfinished()

    def test_a_workspace_others_can_write_is_not_believed(self, real):
        self._stored(real)
        real.dir.chmod(0o770)
        with pytest.raises(InPlaceRefused, match="not root's alone"):
            real.journal()

    def test_a_workspace_that_is_not_roots_is_not_believed(self, real, monkeypatch):
        self._stored(real)
        fstat = os.fstat

        def somebody(fd):
            found = fstat(fd)
            return os.stat_result((found.st_mode, *found[1:4], 1000, *found[5:]))

        monkeypatch.setattr(inplace.os, "fstat", somebody)
        with pytest.raises(InPlaceRefused, match="not root's alone"):
            real.journal()

    def test_a_link_in_its_place_is_not_followed(self, real, tmp_path):
        (tmp_path / "elsewhere").mkdir()
        real.dir.symlink_to(tmp_path / "elsewhere")
        with pytest.raises(InPlaceRefused, match="cannot be used"):
            real.journal()


class TestSpace:
    def _plan(self, *sizes):
        return [
            (SimpleNamespace(get_name=lambda i=i: f"s{i}", size=s), None)
            for i, s in enumerate(sizes)
        ]

    def _backup(self, bound="measurement"):
        return SimpleNamespace(
            measure_transfer_size=lambda snapshot, parent: (
                None
                if snapshot.size is None
                else SimpleNamespace(bytes=snapshot.size, bound=bound)
            )
        )

    def _local(self, available):
        from btrfs_backup_ng.core.space import SpaceInfo

        return SimpleNamespace(
            get_space_info=lambda: SpaceInfo(
                path="/snapshots",
                total_bytes=available * 2,
                used_bytes=available,
                available_bytes=available,
            )
        )

    GIB = 1024**3

    def test_what_fits_goes_on(self):
        plan = self._plan(self.GIB, self.GIB)
        restore_inplace._check_space(
            plan, self._backup(), self._local(4 * self.GIB), False
        )

    def test_what_does_not_fit_is_refused_and_every_snapshot_counts(self):
        plan = self._plan(self.GIB, self.GIB)
        with pytest.raises(RestoreError, match="not enough space"):
            restore_inplace._check_space(
                plan, self._backup(), self._local(int(1.5 * self.GIB)), False
            )

    @pytest.mark.parametrize("bound", ["lower", None])
    def test_what_nothing_measures_is_refused(self, bound):
        plan = self._plan(self.GIB if bound else None)
        with pytest.raises(RestoreError, match="could not be measured for s0"):
            restore_inplace._check_space(
                plan,
                self._backup(bound or "measurement"),
                self._local(self.GIB**2),
                False,
            )

    def test_the_override_goes_on_and_says_so(self, caplog):
        plan = self._plan(None)
        with caplog.at_level("WARNING"):
            restore_inplace._check_space(plan, self._backup(), self._local(1), True)
        assert any("--no-space-check" in r.getMessage() for r in caplog.records)

    def test_a_raw_stream_counts_by_its_size_only_when_it_is_the_data(self):
        def stream(**fields):
            return SimpleNamespace(stream_path="x", size=self.GIB, **fields)

        assert restore_inplace._size(stream(), None) == self.GIB
        assert restore_inplace._size(stream(compress="zstd"), None) is None
        assert restore_inplace._size(stream(encrypt="gpg"), None) is None


class TestTheCopyIsVerified:
    @pytest.fixture
    def history(self, tmp_path, monkeypatch):
        infos = {}
        monkeypatch.setattr(
            __util__,
            "subvolume_info",
            # as the real one, which follows a link to what it names
            lambda path: infos.get(Path(os.path.realpath(path)).name),
        )

        def there(name, uuid="", received="", read_only=True):
            (tmp_path / name).mkdir()
            infos[name] = __util__.SubvolumeInfo(uuid, "", received, read_only)

        return SimpleNamespace(path=tmp_path, there=there)

    def _chosen(self, identity="ID"):
        return SimpleNamespace(
            stream_uuid=identity,
            get_name=lambda: "home-1",
            get_path=lambda: Path("/backups/home-1"),
        )

    def test_a_received_copy_carrying_the_identity(self, history):
        history.there("home-1", uuid="x", received="ID")
        assert restore_inplace._verified(history.path, self._chosen()) == "home-1"

    def test_the_snapshot_the_backup_was_made_from(self, history):
        history.there("home-1", uuid="ID")
        assert restore_inplace._verified(history.path, self._chosen()) == "home-1"

    def test_one_under_the_name_with_another_identity_is_not_it(self, history):
        history.there("home-1", uuid="OTHER")
        assert restore_inplace._verified(history.path, self._chosen()) is None

    def test_a_writable_one_is_not_it(self, history):
        history.there("home-1", uuid="ID", read_only=False)
        assert restore_inplace._verified(history.path, self._chosen()) is None

    def test_a_backup_that_records_no_identity_verifies_nothing(self, history):
        history.there("home-1", uuid="")
        assert restore_inplace._verified(history.path, self._chosen("")) is None

    def test_a_link_under_the_name_is_not_followed(self, history, tmp_path):
        history.there("real", uuid="ID")
        (tmp_path / "home-1").symlink_to(tmp_path / "real")
        assert restore_inplace._verified(history.path, self._chosen()) == "real"
        os.rmdir(tmp_path / "real")
        assert restore_inplace._verified(history.path, self._chosen()) is None


class TestTheCommandLine:
    def _config(self, tmp_path, snapshot_dir=None):
        cfg = tmp_path / "c.toml"
        extra = f'snapshot_dir = "{snapshot_dir}"\n' if snapshot_dir else ""
        cfg.write_text(
            f'[[volumes]]\npath = "{tmp_path}/home"\n{extra}'
            f'[[volumes.targets]]\npath = "{tmp_path}/dst"\n'
        )
        return ["-c", str(cfg), "restore", "--volume", f"{tmp_path}/home"]

    def test_a_location_cannot_be_replaced_in_place(self, tmp_path, capsys):
        dest = tmp_path / "home"
        dest.mkdir()
        rc, text = _run(
            ["restore", "ssh://nobody@nowhere.invalid/b", str(dest), "--in-place"],
            capsys,
        )
        assert rc != 0 and "--volume PATH" in text and "Nothing was changed" in text
        assert list(dest.iterdir()) == []

    @pytest.mark.parametrize(
        "extra", [["--to", "/x"], ["--all"], ["--skip-verify"], ["--list"]], ids=str
    )
    def test_what_does_not_go_with_it(self, tmp_path, capsys, extra):
        rc, text = _run([*self._config(tmp_path), "--in-place", *extra], capsys)
        assert rc != 0 and f"{extra[0]} does not go with --in-place" in text

    def test_undo_and_resume_take_no_snapshot(self, tmp_path, capsys):
        argv = [*self._config(tmp_path), "--in-place", "--undo", "--snapshot", "s"]
        rc, text = _run(argv, capsys)
        assert rc != 0 and "take no snapshot" in text

    def test_it_needs_root_and_says_how(self, tmp_path, capsys, monkeypatch):
        monkeypatch.setattr(restore_inplace.os, "geteuid", lambda: 1000)
        rc, text = _run([*self._config(tmp_path), "--in-place"], capsys)
        assert rc != 0 and "needs root" in text and "sudo" in text

    @pytest.mark.parametrize("snapshot_dir", [None, ".snapshots", "/snapshots"])
    def test_snapshots_kept_inside_or_unguarded_are_refused(
        self, tmp_path, capsys, monkeypatch, snapshot_dir
    ):
        monkeypatch.setattr(restore_inplace.os, "geteuid", lambda: 0)
        rc, text = _run([*self._config(tmp_path, snapshot_dir), "--in-place"], capsys)
        assert rc != 0 and "migrate-history" in text
        assert "snapshot_dir_subvolume" in text and "Nothing was changed" in text

    def test_a_volume_that_is_not_configured(self, tmp_path, capsys):
        argv = self._config(tmp_path)[:3] + ["--volume", "/nowhere", "--in-place"]
        rc, text = _run(argv, capsys)
        assert rc != 0 and "not in the configuration" in text

    @pytest.mark.parametrize("flag", ["--undo", "--resume", "--no-space-check"])
    def test_its_companions_mean_nothing_without_it(self, tmp_path, capsys, flag):
        rc, text = _run([*self._config(tmp_path), flag], capsys)
        assert rc == 2 and "goes with --in-place" in text

    def test_the_help_says_what_it_does(self, capsys):
        with pytest.raises(SystemExit):
            main(["restore", "--help"])
        out = " ".join(capsys.readouterr().out.split())
        at = out.index("--in-place ")
        assert "replace the volume" in out[at : at + 400]
        assert "Not implemented" not in out
        for flag in ("--undo", "--resume", "--no-space-check"):
            assert flag in out


class TestOnlyWhatWasAskedFor:
    """``restore_snapshots(only_selected=True)``: nothing a btrfs backup's
    order alone puts before the selection, and the hook before any transfer."""

    @pytest.fixture
    def planned(self, monkeypatch):
        seen = {}

        def plan(snapshots, view, **kwargs):
            seen.update(kwargs)
            return [(kwargs["only"][0], None)]

        monkeypatch.setattr(core_restore, "plan_transfer_sequence", plan)
        monkeypatch.setattr(
            core_restore,
            "PlainLayout",
            lambda endpoint, session: SimpleNamespace(
                destination_view=endpoint, collisions=lambda plan: []
            ),
        )
        return seen

    def _endpoints(self, raw=False):
        snapshot = SimpleNamespace(get_name=lambda: "s1", time_obj=None)
        cls = type("Backup", (object,), {})
        if raw:
            from btrfs_backup_ng.endpoint.raw import RawEndpoint

            cls = type("Backup", (RawEndpoint,), {"__init__": lambda self: None})
        backup = cls()
        backup.list_snapshots = lambda: [snapshot]
        backup.config = {"snap_prefix": "", "path": "/b"}
        local = SimpleNamespace(
            config={"path": "/l"}, list_snapshots=lambda flush_cache=False: []
        )
        return backup, local, snapshot

    @pytest.mark.parametrize("raw", [False, True])
    def test_a_raw_backup_keeps_its_chain_and_a_btrfs_one_does_not(self, planned, raw):
        backup, local, snapshot = self._endpoints(raw)
        selected, hooked = [], []
        core_restore.restore_snapshots(
            backup,
            local,
            dry_run=True,
            only_selected=True,
            before_transfer=hooked.append,
            selected=selected,
        )
        assert (planned["source_endpoint"] is backup) is raw
        assert selected == [snapshot]
        assert hooked == [[(snapshot, None)]], "asked in a dry run too"

    def test_as_before_without_it(self, planned):
        backup, local, _snapshot = self._endpoints()
        core_restore.restore_snapshots(backup, local, dry_run=True)
        assert planned["source_endpoint"] is backup

    def test_a_refusal_from_the_hook_stops_before_any_transfer(self, planned):
        backup, local, _snapshot = self._endpoints()

        def refuse(plan):
            raise RestoreError("no room")

        with pytest.raises(RestoreError, match="no room"):
            core_restore.restore_snapshots(
                backup, local, only_selected=True, before_transfer=refuse
            )
