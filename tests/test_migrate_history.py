"""``migrate-history`` and ``snapshot_dir_subvolume``, without btrfs.

What needs a filesystem is in ``integration/tier2/test_migrate_history_real.py``.
Here: which directory the check accepts, what the configuration may say, what
the record does to the links between snapshots, what the command refuses before
it touches anything, and the edit it makes to the configuration file.
"""

from __future__ import annotations

import ast
import errno
import importlib
import io
import json
import os
import stat
import struct
import tomllib
import types
from pathlib import Path
from unittest.mock import MagicMock
from uuid import UUID

import pytest

import btrfs_backup_ng
from btrfs_backup_ng import __util__
from btrfs_backup_ng.__util__ import SubvolumeInfo, snapshot_dir_mismatch
from btrfs_backup_ng.cli import migrate_history
from btrfs_backup_ng.cli.common import create_snapshot_dir, resolve_snapshot_dir
from btrfs_backup_ng.cli.dispatcher import create_subcommand_parser
from btrfs_backup_ng.config import ConfigError, load_config
from btrfs_backup_ng.core import lineage, migrate, subvolumes, toplevel
from btrfs_backup_ng.core.lineage import (
    RECORD_NAME,
    HistoryRecord,
    HistoryRecordError,
    MigratedSnapshot,
)
from btrfs_backup_ng.core.migrate import MigrationRefused

RIGHT = "8ed242d9-c759-8e43-8ff2-166731697e63"
WRONG = "67b2016a-be86-f84b-b9e8-eb3927936ab9"


def _info(uuid: str, parent="", received="", read_only=False) -> SubvolumeInfo:
    return SubvolumeInfo(uuid, parent, received, read_only)


# ------------------------------------------------------------------ the check


@pytest.fixture(autouse=True)
def _fstab(tmp_path, monkeypatch):
    """Never the host's."""
    table = tmp_path / "no-fstab"
    monkeypatch.setattr(__util__, "FSTAB_FILE", str(table))
    return table


@pytest.fixture
def found(monkeypatch):
    """What is at the snapshot_dir: set ``found.is_`` to it."""

    class Found:
        is_: object = None

    def subvolume_info(path):
        if isinstance(Found.is_, OSError):
            raise Found.is_
        return Found.is_

    monkeypatch.setattr(__util__, "subvolume_info", subvolume_info)
    return Found


def test_the_right_subvolume_passes(found, tmp_path):
    found.is_ = _info(RIGHT)
    assert snapshot_dir_mismatch(tmp_path / "home", tmp_path, RIGHT) is None


def test_the_wrong_one_is_refused_with_both_uuids_and_the_line(found, tmp_path):
    found.is_ = _info(WRONG)
    said = snapshot_dir_mismatch(tmp_path / "home", tmp_path, RIGHT)
    assert said is not None and RIGHT in said
    assert said.endswith(f'snapshot_dir_subvolume = "{WRONG}"')


def test_a_bare_mount_point_is_refused(found, tmp_path):
    said = snapshot_dir_mismatch(tmp_path / "home", tmp_path, RIGHT)
    assert said is not None and "plain directory" in said and "mount" in said


def test_a_question_that_cannot_be_asked_is_not_a_pass(found, tmp_path):
    found.is_ = PermissionError(13, "Permission denied")
    said = snapshot_dir_mismatch(tmp_path / "home", tmp_path, RIGHT)
    assert said is not None and "Permission denied" in said


@pytest.mark.parametrize("inode, asked", [(256, True), (257, False), (2, False)])
def test_only_the_root_of_a_subvolume_is_one(tmp_path, monkeypatch, inode, asked):
    """The kernel answers for any directory, with the subvolume it is in."""
    calls = []

    def ioctl(fd, number, raw):
        calls.append(number)
        raw[288:296] = (1).to_bytes(8, "little")
        raw[296:312] = UUID(RIGHT).bytes
        raw[312:328] = UUID(WRONG).bytes
        raw[328:344] = UUID(int=7).bytes

    real = os.fstat
    monkeypatch.setattr(
        __util__.os,
        "fstat",
        lambda fd: types.SimpleNamespace(st_ino=inode, st_mode=real(fd).st_mode),
    )
    monkeypatch.setattr(__util__.fcntl, "ioctl", ioctl)
    monkeypatch.setattr(__util__.platform, "machine", lambda: "x86_64")
    got = __util__.subvolume_info(tmp_path)
    if asked:
        assert got == _info(RIGHT, WRONG, str(UUID(int=7)), True)
        assert calls == [0x81F8943C]
    else:
        assert got is None and not calls


@pytest.mark.parametrize(
    "machine, read, write",
    [("x86_64", 0x81F8943C, 0x50009417), ("ppc64le", 0x41F8943C, 0x90009417)],
)
def test_ioctl_numbers(monkeypatch, machine, read, write):
    monkeypatch.setattr(__util__.platform, "machine", lambda: machine)
    assert __util__.btrfs_ioctl_number(60, 504, read=True) == read
    assert __util__.btrfs_ioctl_number(23, 4096) == write


def test_the_last_mount_on_a_mount_point_counts(tmp_path, monkeypatch):
    """An automount is the autofs and, over it, what it mounted."""
    table = [("systemd-1", str(tmp_path), "autofs"), ("/dev/x", str(tmp_path), "btrfs")]
    monkeypatch.setattr(__util__, "iter_mounts", lambda: iter(table))
    assert __util__.mount_holding(tmp_path / "below") == table[1]


@pytest.mark.parametrize(
    "fstab, mounted, refused",
    [
        ("LABEL=x {base} btrfs defaults 0 0", "/", "{base}"),
        ("LABEL=x\t{base}\tbtrfs\tdefaults\t0\t0", "/", "{base}"),
        ("LABEL=x {base} btrfs defaults 0 0", "{base}", None),
        ("LABEL=x {top} btrfs defaults 0 0", "/", "{top}"),
        ("LABEL=x {top} btrfs defaults 0 0", "{top}", None),
        ("a {top} btrfs x 0 0\nb {base} btrfs x 0 0", "{top}", "{base}"),
        ("a {base}/below btrfs x 0 0", "/", None),
        ("a {base}-other btrfs x 0 0", "/", None),
        ("# LABEL=x {base} btrfs x 0 0\n#a {base} btrfs x 0 0", "/", None),
        ("LABEL=s none swap sw 0 0\n\nUUID=r / btrfs x 0 0", "/", None),
    ],
)
def test_without_a_uuid_fstab_is_asked(tmp_path, monkeypatch, fstab, mounted, refused):
    top = tmp_path / "top"
    base = top / "base"
    base.mkdir(parents=True)
    names = {"top": top, "base": base}
    table = tmp_path / "fstab"
    table.write_text(fstab.format(**names) + "\n")
    monkeypatch.setattr(__util__, "FSTAB_FILE", str(table))
    monkeypatch.setattr(
        __util__, "mount_holding", lambda p: ("d", mounted.format(**names), "btrfs")
    )
    said = snapshot_dir_mismatch(base)
    if refused is None:
        assert said is None
    else:
        assert said is not None
        assert said.endswith(f"mount {refused.format(**names)}")


def test_fstab_is_read_as_it_is(tmp_path, monkeypatch):
    """Through a link, with a doubled slash, and past a comment in latin-1."""
    real = tmp_path / "var-home"
    (real / "snaps").mkdir(parents=True)
    (tmp_path / "link").symlink_to(real)
    table = tmp_path / "fstab"
    monkeypatch.setattr(__util__, "FSTAB_FILE", str(table))
    monkeypatch.setattr(__util__, "mount_holding", lambda p: ("d", "/", "btrfs"))
    for written in (f"{tmp_path}/link/snaps", f"/{tmp_path}//var-home/snaps/"):
        table.write_bytes(b"# caf\xe9\n" + f"a {written} btrfs x 0 0\n".encode())
        said = snapshot_dir_mismatch(real / "snaps")
        assert said is not None and said.endswith(f"mount {real / 'snaps'}"), written


def test_a_network_mount_point_is_not_looked_at(tmp_path, monkeypatch):
    table = tmp_path / "fstab"
    table.write_text("srv:/x /net/gone nfs x 0 0\n")
    monkeypatch.setattr(__util__, "FSTAB_FILE", str(table))
    real = Path.resolve

    def resolve(self, *args, **kwargs):
        assert not str(self).startswith("/net"), "it can hang"
        return real(self, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", resolve)
    assert snapshot_dir_mismatch(tmp_path) is None


@pytest.mark.parametrize("configured", [".snapshots", "../beside", "{tmp}/base"])
@pytest.mark.parametrize("resolve", [resolve_snapshot_dir, create_snapshot_dir])
def test_the_directory_itself_can_be_the_unmounted_one(
    tmp_path, monkeypatch, _fstab, configured, resolve
):
    """Relative to the volume, beside it, and below the right absolute base."""
    source = tmp_path / "home"
    for d in (source / ".snapshots", tmp_path / "beside", tmp_path / "base" / "home"):
        d.mkdir(parents=True)
    configured = configured.format(tmp=tmp_path)
    there = resolve(configured, source)
    _fstab.write_text(f"a {there} btrfs x 0 0\n")
    monkeypatch.setattr(__util__, "mount_holding", lambda p: ("d", "/", "btrfs"))
    monkeypatch.setattr(__util__, "subvolume_info", lambda p: _info(RIGHT))
    with pytest.raises(__util__.AbortError, match=f"mount {there}"):
        resolve(configured, source)
    if os.path.isabs(configured):
        with pytest.raises(__util__.AbortError, match=f"mount {there}"):
            resolve(configured, source, subvolume=RIGHT)
    said = __util__.snapshot_dir_problems(configured, source)
    assert len(said) == 1 and f"mount {there}" in said[0], "validate agrees with run"


def test_the_right_uuid_settles_what_fstab_says_of_the_base(
    tmp_path, monkeypatch, found, _fstab
):
    """It is there, however it came to be: a bind mount, a nested subvolume."""
    _fstab.write_text(f"a {tmp_path} btrfs x 0 0\n")
    monkeypatch.setattr(__util__, "mount_holding", lambda p: ("d", "/", "btrfs"))
    found.is_ = _info(RIGHT)
    assert snapshot_dir_mismatch(tmp_path / "home", tmp_path, RIGHT) is None
    assert snapshot_dir_mismatch(tmp_path / "home", tmp_path) is not None


def test_validate_reports_the_check(tmp_path, found):
    (tmp_path / "home").mkdir()
    said = __util__.snapshot_dir_problems(str(tmp_path), tmp_path / "home", RIGHT)
    assert len(said) == 1 and "plain directory" in said[0]


def test_an_escaped_mount_point_and_a_missing_fstab(tmp_path, monkeypatch):
    base = tmp_path / "my snaps"
    base.mkdir()
    table = tmp_path / "fstab"
    monkeypatch.setattr(__util__, "FSTAB_FILE", str(table))
    monkeypatch.setattr(__util__, "mount_holding", lambda p: ("d", "/", "btrfs"))
    assert snapshot_dir_mismatch(base) is None
    table.write_text(f"a {str(base).replace(' ', chr(92) + '040')} btrfs x 0 0\n")
    said = snapshot_dir_mismatch(base)
    assert said is not None and said.endswith(f"mount '{base}'")


@pytest.mark.parametrize("resolve", [resolve_snapshot_dir, create_snapshot_dir])
def test_readers_and_writers_both_check(found, tmp_path, resolve):
    source, base = tmp_path / "home", tmp_path / "snaps"
    source.mkdir()
    base.mkdir()
    with pytest.raises(__util__.AbortError, match="plain directory"):
        resolve(str(base), source, subvolume=RIGHT)
    assert list(base.iterdir()) == []
    found.is_ = _info(RIGHT)
    assert resolve(str(base), source, subvolume=RIGHT) == base / "home"


def _calls(*names: str):
    for path in Path(btrfs_backup_ng.__file__).parent.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call):
                name = getattr(node.func, "id", getattr(node.func, "attr", None))
                if name in names:
                    yield f"{path.name}:{node.lineno}", node


def test_every_command_passes_the_configured_uuid():
    """One that does not would list, send or prune an unmounted directory."""
    keywords = {
        "resolve_snapshot_dir": "subvolume",
        "create_snapshot_dir": "subvolume",
        "backup_volume_problems": "snapshot_dir_subvolume",
    }
    calls = list(_calls(*keywords))
    assert len(calls) >= 12
    for where, call in calls:
        name = getattr(call.func, "id", getattr(call.func, "attr", None))
        passed = {k.arg: ast.unparse(k.value) for k in call.keywords}
        value = passed.get(keywords[name], "")
        assert value.endswith(("snapshot_dir_subvolume", "subvolume")), where


# --------------------------------------------- a volume whose place is refused


@pytest.fixture
def refused(tmp_path, monkeypatch, found):
    """One volume on a bare mount point, and one target with five backups."""
    from btrfs_backup_ng.cli import list_cmd, prune, status, transfer

    (tmp_path / "home").mkdir()
    (tmp_path / "snaps").mkdir()
    config = tmp_path / "c.toml"
    config.write_text(
        f'[[volumes]]\npath = "{tmp_path / "home"}"\nsnapshot_prefix = "h-"\n'
        f'snapshot_dir = "{tmp_path / "snaps"}"\nsnapshot_dir_subvolume = "{RIGHT}"\n'
        '[[volumes.targets]]\npath = "/backup"\n'
    )
    target = MagicMock()
    target.list_snapshots.return_value = [
        MagicMock(get_name=lambda n=n: f"h-{n}") for n in range(5)
    ]
    for module in (list_cmd, prune, status, transfer):
        monkeypatch.setattr(module.endpoint, "choose_endpoint", lambda *a, **k: target)
    planned = []
    monkeypatch.setattr(prune, "assert_target_mounted", lambda *a: None)
    monkeypatch.setattr(
        prune,
        "plan_endpoint_retention",
        lambda e, *a: planned.append(e) or ([], []),
    )
    args = types.SimpleNamespace(config=str(config), json=False, yes=True)
    return types.SimpleNamespace(args=args, target=target, planned=planned)


def _said(capsys, caplog) -> str:
    out = capsys.readouterr()
    return " ".join((out.out + out.err + caplog.text).split())


@pytest.mark.parametrize("name", ["list_cmd", "status", "transfer", "prune"])
def test_a_refused_volume_is_a_failure_that_says_why(refused, capsys, caplog, name):
    module = importlib.import_module(f"btrfs_backup_ng.cli.{name}")
    execute = getattr(module, f"execute_{name.removesuffix('_cmd')}")
    assert execute(refused.args) == 1
    said = _said(capsys, caplog)
    assert "plain directory" in said and RIGHT in said
    assert "successfully" not in said and "All systems operational" not in said
    if name in ("list_cmd", "status"):
        assert "/backup" in said and refused.target.list_snapshots.called
    if name == "prune":
        assert refused.planned == [refused.target], "the target is still pruned"


@pytest.mark.parametrize("name", ["run", "snapshot", "transfer"])
def test_a_dry_run_says_what_the_run_would_say(refused, capsys, caplog, name):
    refused.args.dry_run = True
    module = importlib.import_module(f"btrfs_backup_ng.cli.{name}")
    assert getattr(module, f"execute_{name}")(refused.args) == 0
    said = _said(capsys, caplog)
    assert "WOULD BE REFUSED" in said and "plain directory" in said and RIGHT in said


# ---------------------------------------------------------- the configuration


def _config(tmp_path, glob="", volume=""):
    path = tmp_path / "config.toml"
    path.write_text(
        f'[global]\n{glob}\n[[volumes]]\npath = "/home"\n{volume}\n'
        '[[volumes.targets]]\npath = "/backup"\n'
    )
    return load_config(path)[0].volumes[0]


@pytest.mark.parametrize(
    "glob, volume, expected",
    [
        ("", "", (".snapshots", None)),
        (f'snapshot_dir = "/g"\nsnapshot_dir_subvolume = "{RIGHT}"', "", ("/g", RIGHT)),
        (
            f'snapshot_dir = "/g"\nsnapshot_dir_subvolume = "{RIGHT}"',
            'snapshot_dir = "/v"',
            ("/v", None),
        ),
        (
            f'snapshot_dir = "/g"\nsnapshot_dir_subvolume = "{RIGHT}"',
            'snapshot_dir = ".in"',
            (".in", None),
        ),
        (
            'snapshot_dir = "/g"',
            f'snapshot_dir_subvolume = "{RIGHT.upper()}"',
            ("/g", RIGHT),
        ),
    ],
)
def test_which_uuid_a_volume_gets(tmp_path, glob, volume, expected):
    got = _config(tmp_path, glob, volume)
    assert (got.snapshot_dir, got.snapshot_dir_subvolume) == expected


@pytest.mark.parametrize("value", ["true", "1", '""', '"home"', '"8ed242d9"'])
@pytest.mark.parametrize("where", ["glob", "volume"])
def test_only_a_uuid_is_accepted(tmp_path, where, value):
    text = f'snapshot_dir = "/s"\nsnapshot_dir_subvolume = {value}'
    with pytest.raises(ConfigError, match="must be the UUID"):
        _config(tmp_path, **{where: text})


@pytest.mark.parametrize("where", ["glob", "volume"])
def test_a_uuid_needs_an_absolute_snapshot_dir(tmp_path, where):
    with pytest.raises(ConfigError, match="relative to the volume"):
        _config(tmp_path, **{where: f'snapshot_dir_subvolume = "{RIGHT}"'})


# ----------------------------------------------------------------- the record


def _entry(*originals: str, parent: str) -> MigratedSnapshot:
    return MigratedSnapshot("s", list(originals), parent)


def test_a_copy_stands_where_its_original_stood():
    """live was restored from s1; s2 was taken from live, s1 from before."""
    record = HistoryRecord(
        copies={
            "copy1": _entry("s1", parent="before"),
            "copy2": _entry("s2", parent="live"),
        }
    )
    listed = {"copy1": "tmp1", "copy2": "tmp2", "live": "s1", "other": "x"}
    assert record.apply(listed) == {
        "copy1": "before",
        "copy2": "live",
        "live": "copy1",
        "other": "x",
    }
    assert listed["live"] == "s1", "the listing is not changed"


def test_a_copy_of_a_copy_answers_for_every_uuid_it_had():
    record = HistoryRecord(copies={"c2": _entry("s1", "c1", parent="before")})
    assert record.apply({"c2": "t", "a": "s1", "b": "c1"}) == {
        "c2": "before",
        "a": "c2",
        "b": "c2",
    }


def test_an_entry_whose_copy_is_gone_says_nothing():
    record = HistoryRecord(copies={"gone": _entry("s1", parent="before")})
    assert record.apply({"live": "s1"}) == {"live": "s1"}


def test_the_record_round_trips_and_belongs_to_the_owner(tmp_path):
    record = HistoryRecord(
        copies={"c": MigratedSnapshot("n", ["o"], "p")},
    )
    record.write(tmp_path, (os.getuid(), os.getgid()))
    assert HistoryRecord.read(tmp_path) == record
    assert [p.name for p in tmp_path.iterdir()] == [RECORD_NAME]


def _record(**changed) -> dict:
    entry = {"name": "n", "originals": ["o"], "parent_uuid": "p", **changed}
    return {"version": 1, "copies": {"c": entry}}


@pytest.mark.parametrize(
    "text",
    [
        "",
        "not json",
        "[]",
        "{}",
        json.dumps({"version": 2, "copies": {}}),
        json.dumps({"version": 1, "copies": []}),
        json.dumps({"version": 1, "copies": {"c": {"name": "n"}}}),
        json.dumps({"version": 1, "copies": {"c": 3}}),
        json.dumps(_record(originals=None)),
        json.dumps(_record(originals="abc")),
        json.dumps(_record(originals=[1])),
        json.dumps(_record(originals=[["x"]])),
        json.dumps(_record(parent_uuid=None)),
        json.dumps(_record(parent_uuid=["x"])),
        json.dumps(_record(name=3)),
        "[" * 100_000,
    ],
)
def test_a_record_that_cannot_be_used_is_a_hint_lost(tmp_path, caplog, text):
    (tmp_path / RECORD_NAME).write_text(text)
    with pytest.raises(HistoryRecordError):
        HistoryRecord.read(tmp_path)
    assert HistoryRecord.load(tmp_path) == HistoryRecord()
    assert "may be larger" in caplog.text


def test_a_link_is_not_followed(tmp_path):
    (tmp_path / "elsewhere").write_text(json.dumps({"version": 1, "copies": {}}))
    (tmp_path / RECORD_NAME).symlink_to(tmp_path / "elsewhere")
    with pytest.raises(HistoryRecordError):
        HistoryRecord.read(tmp_path)


# ------------------------------------------------------------ the send stream


def _stream(*commands) -> bytes:
    out = migrate._STREAM_MAGIC + b"\x01\0\0\0"
    for command in commands:
        number, data = command if isinstance(command, tuple) else (command, b"abc")
        out += migrate._STREAM_COMMAND.pack(len(data), number, 0) + data
    return out


def _times(path: str, mtime: int) -> tuple[int, bytes]:
    attributes = [(15, path.encode()), (10, struct.pack("<QI", *divmod(mtime, 10**9)))]
    return 20, b"".join(struct.pack("<HH", k, len(v)) + v for k, v in attributes)


@pytest.mark.parametrize(
    "raw, differs",
    [
        (_stream(2, 21), False),
        (_stream(2, _times("d", 5_000_000_007), 21), False),
        (_stream(2, _times("d", 5_000_000_008), 21), True),
        (_stream(2, _times("e", 5_000_000_007), 21), True),
        (_stream(2, _times("", 5_000_000_007), 21), True),
        (_stream(2, 20, 21), True),
        (_stream(2, _times("d", 5_000_000_007), 15, 21), True),
        (_stream(2, 18, 21), True),
        (_stream(2, 2, 21), True),
        (_stream(1, 21), True),
        (_stream(2), None),
        (_stream(2, 21)[:-1], None),
        (b"", None),
        (b"something else entirely", None),
    ],
)
def test_what_a_stream_says(raw, differs):
    touched = {"d": 5_000_000_007}
    assert migrate._stream_difference(io.BytesIO(raw), touched) is differs


def test_no_placeholders_no_allowance():
    stream = io.BytesIO(_stream(2, _times("d", 1), 21))
    assert migrate._stream_difference(stream, {}) is True


@pytest.mark.parametrize(
    "original, copy, reason",
    [
        (_info("o", read_only=True), None, "not a btrfs subvolume"),
        (_info("o", read_only=True), _info("c", "t", "o"), "writable"),
        (_info("o", read_only=True), _info("c", "t", "", True), "not set"),
        (_info("o", "p", "r", True), _info("c", "t", "o", True), "known by r"),
    ],
)
def test_what_is_not_a_copy_before_btrfs_is_asked(monkeypatch, original, copy, reason):
    monkeypatch.setattr(__util__, "subvolume_info_at", lambda fd: copy)
    said = migrate.difference(original, 3, 4)
    assert said is not None and reason in said


@pytest.mark.parametrize("name", ["", ".", "..", "a/b", "/a", "a\0b", "x" * 5000])
def test_only_one_name_in_one_directory(tmp_path, name):
    for call in (
        lambda: subvolumes.delete_subvolume(0, name),
        lambda: subvolumes.create_snapshot(0, 0, name, read_only=True),
        lambda: subvolumes.open_entry(0, name),
    ):
        with pytest.raises(ValueError):
            call()


# ---------------------------------------------------------------- the command


@pytest.fixture
def command(tmp_path, monkeypatch):
    """The command with the filesystem out of reach: reaching for it fails."""
    home = tmp_path / "home"
    home.mkdir()
    config = tmp_path / "config.toml"
    config.write_text(
        f'[[volumes]]\npath = "{home}"\n\n[[volumes.targets]]\npath = "/b"\n'
    )
    monkeypatch.setattr(migrate_history.os, "geteuid", lambda: 0)

    def reached(*a, **k):
        raise AssertionError("got as far as mounting")

    monkeypatch.setattr(migrate_history, "mounted_top_level", reached)

    def run(*args: str, volume=None, text=None):
        if text is not None:
            config.write_text(text.format(home=home, tmp=tmp_path))
        parsed = create_subcommand_parser().parse_args(
            ["-c", str(config), "migrate-history", str(volume or home), *args]
        )
        return migrate_history.execute_migrate_history(parsed)

    run.home, run.config, run.tmp = home, config, tmp_path  # type: ignore[attr-defined]
    return run


VOLUME = '[[volumes]]\npath = "{home}"\n'
TARGET = '[[volumes.targets]]\npath = "/b"\n'


@pytest.mark.parametrize(
    "args, text, reason",
    [
        (["--to", "rel"], None, "not an absolute path"),
        (["--to", "/no/such/place"], None, "btrfs subvolume create"),
        (["--remove-originals"], None, "Nothing was deleted"),
        (
            ["--remove-originals"],
            VOLUME + 'snapshot_dir = "{tmp}"\n' + TARGET,
            "snapshot_dir_subvolume",
        ),
        (["--remove-originals", "--update-config"], None, "goes with --to"),
        (["--to", "/"], VOLUME + 'source = "snapper"\n' + TARGET, "snapper's"),
        (
            ["--to", "{tmp}"],
            VOLUME
            + TARGET
            + '[[volumes]]\npath = "{tmp}/b/home"\nsnapshot_prefix = "x-"\n'
            + 'snapshot_dir = "{tmp}"\n'
            + TARGET.replace("/b", "/c"),
            "must not share a directory",
        ),
    ],
)
def test_refused_before_anything_is_touched(command, args, text, reason):
    (command.tmp / "b" / "home").mkdir(parents=True)
    args = [a.format(tmp=command.tmp) for a in args]
    with pytest.raises(MigrationRefused, match=reason):
        command(*args, text=text)


def test_a_volume_that_is_not_configured(command):
    with pytest.raises(MigrationRefused, match=str(command.home)):
        command("--to", str(command.tmp), volume="/srv")


def test_the_running_root(command):
    with pytest.raises(MigrationRefused, match="running root"):
        command("--to", "/x", volume="/", text='[[volumes]]\npath = "/"\n' + TARGET)


def test_root_is_needed_and_the_config_named(command, monkeypatch):
    monkeypatch.setattr(migrate_history.os, "geteuid", lambda: 1000)
    with pytest.raises(MigrationRefused, match=f"-c {command.config}"):
        command("--to", str(command.tmp))


@pytest.mark.parametrize("link", [".snapshots", "deep/er"])
def test_a_linked_snapshot_dir(command, link):
    (command.tmp / "elsewhere" / "er").mkdir(parents=True)
    (command.home / link.split("/")[0]).symlink_to(command.tmp / "elsewhere")
    text = VOLUME + f'snapshot_dir = "{link}"\n' + TARGET
    with pytest.raises(MigrationRefused, match="symbolic link"):
        command("--to", str(command.tmp), text=text)


@pytest.mark.parametrize("args", [[], ["--to", "/x", "--remove-originals"]])
def test_copying_and_removing_are_two_commands(args, capsys):
    with pytest.raises(SystemExit):
        create_subcommand_parser().parse_args(["migrate-history", "/home", *args])


# ------------------------------------------------------ editing the configuration

LINES = {"snapshot_dir": '/s "q"', "snapshot_dir_subvolume": RIGHT}
NEW = f'snapshot_dir = "/s \\"q\\""\nsnapshot_dir_subvolume = "{RIGHT}"\n'


def _edit(tmp_path, text: str) -> str:
    path = tmp_path / "config.toml"
    path.write_bytes(text.encode())
    return migrate_history._edited_config(path, {"/home"}, LINES)


@pytest.mark.parametrize(
    "before, after",
    [
        (
            '# c\n[[volumes]]\npath = "/home" # x\nenabled = true\n',
            f'# c\n[[volumes]]\npath = "/home" # x\n{NEW}enabled = true\n',
        ),
        (
            '[[volumes]]\nsnapshot_dir = ".snapshots" # old\npath = "/home"\n',
            '[[volumes]]\nsnapshot_dir = "/s \\"q\\"" # old\npath = "/home"\n'
            f'snapshot_dir_subvolume = "{RIGHT}"\n',
        ),
        (
            '[[volumes]]\npath = "/srv"\n[volumes.retention]\nmin = "1d"\n'
            '[[volumes]]\npath = "/home"',
            '[[volumes]]\npath = "/srv"\n[volumes.retention]\nmin = "1d"\n'
            f'[[volumes]]\npath = "/home"\n{NEW}',
        ),
        (
            "[[volumes]]\n  path = '/home'\n\tsnapshot_dir='.s'#x\n",
            "[[volumes]]\n  path = '/home'\n"
            f'  snapshot_dir_subvolume = "{RIGHT}"\n'
            '\tsnapshot_dir="/s \\"q\\""#x\n',
        ),
        (
            '[[volumes]]\npath = "/home"\n[[volumes]]\npath = "/home"\n',
            f'[[volumes]]\npath = "/home"\n{NEW}' * 2,
        ),
        (
            '[[volumes]]\r\npath = "/home"\r\n',
            '[[volumes]]\r\npath = "/home"\r\n' + NEW.replace("\n", "\r\n"),
        ),
    ],
)
def test_two_lines_change_and_nothing_else(tmp_path, before, after):
    edited = _edit(tmp_path, before)
    assert edited == after
    assert tomllib.loads(edited)["volumes"][-1]["snapshot_dir"] == LINES["snapshot_dir"]


@pytest.mark.parametrize(
    "text",
    [
        'volumes = [{ path = "/home" }]\n',
        '[[volumes]]\npath = "/srv"\n',
        '[[volumes]]\npath = "/home"\nsource = "snapper"\n',
        '[[volumes]]\npath = "/home"\nsnapshot_dir = """\n/multi"""\n',
        '[[volumes]]\npath = "/home"\n"snapshot_dir" = "/x"\n',
        '[global]\nx = """\n[[volumes]]\n"""\n[[volumes]]\npath = "/home"\n',
    ],
)
def test_what_cannot_be_edited_with_certainty_is_refused(tmp_path, text):
    with pytest.raises(MigrationRefused, match="Change the lines"):
        _edit(tmp_path, text)
    assert (tmp_path / "config.toml").read_text() == text


def test_a_linked_configuration_is_refused(tmp_path):
    real = tmp_path / "real.toml"
    real.write_text('[[volumes]]\npath = "/home"\n')
    link = tmp_path / "link.toml"
    link.symlink_to(real)
    with pytest.raises(MigrationRefused, match="symbolic link"):
        migrate_history._edited_config(link, {"/home"}, LINES)


def test_the_file_keeps_its_mode_and_owner(tmp_path, monkeypatch):
    path = tmp_path / "config.toml"
    path.write_text("old")
    path.chmod(0o640)
    mine = tmp_path / "config.toml.tmp"
    mine.write_text("somebody's own")
    given = []
    monkeypatch.setattr(migrate_history.os, "fchown", lambda fd, *a: given.append(a))
    assert migrate_history._replace_config(path, b"old", "new")
    assert (path.read_text(), path.stat().st_mode & 0o777) == ("new", 0o640)
    assert given == [(os.getuid(), os.getgid())]
    assert sorted(p.name for p in tmp_path.glob("c*")) == [path.name, mine.name]


def test_nothing_is_changed_by_path_once_it_is_in_place(tmp_path, monkeypatch):
    """Somebody else's directory: by then the path can be a link to anything."""
    path, victim = tmp_path / "config.toml", tmp_path / "victim"
    path.write_text("old")
    path.chmod(0o666)
    victim.write_text("")
    victim.chmod(0o600)
    real = os.replace

    def replace(a, b):
        real(a, b)
        path.unlink()
        path.symlink_to(victim)

    monkeypatch.setattr(__util__.os, "replace", replace)
    assert migrate_history._replace_config(path, b"old", "new")
    assert victim.stat().st_mode & 0o777 == 0o600


def test_an_edit_saved_at_the_last_moment_is_kept(tmp_path, monkeypatch):
    path = tmp_path / "config.toml"
    path.write_text('[[volumes]]\npath = "/home"\n')
    real, edits = os.fsync, []

    def fsync(fd):
        if not edits:
            edits.append(1)
            path.write_text("# mine\n" + path.read_text())
        real(fd)

    monkeypatch.setattr(__util__.os, "fsync", fsync)
    migrate_history._update_config(path, {"/home"}, LINES)
    text = path.read_text()
    assert text.startswith("# mine\n") and RIGHT in text
    assert [p.name for p in tmp_path.glob("config*")] == ["config.toml"]


def test_an_acl_of_the_file_is_kept(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text("old")
    # user::rw-, user:4321:r--, group::---, mask::r--, other::---
    entries = [(1, 6, -1), (2, 4, 4321), (4, 0, -1), (16, 4, -1), (32, 0, -1)]
    acl = struct.pack("<I", 2) + b"".join(
        struct.pack("<HHI", tag, perm, who & 0xFFFFFFFF) for tag, perm, who in entries
    )
    try:
        os.setxattr(path, "system.posix_acl_access", acl)
    except OSError:
        pytest.skip("no ACLs here")
    assert migrate_history._replace_config(path, b"old", "new")
    assert os.getxattr(path, "system.posix_acl_access") == acl


def test_a_record_too_large_to_be_one_is_not_read(tmp_path, monkeypatch):
    monkeypatch.setattr(lineage, "_RECORD_LIMIT", 100)
    (tmp_path / RECORD_NAME).write_text(json.dumps(_record(name="x" * 200)))
    with pytest.raises(HistoryRecordError, match="too large"):
        HistoryRecord.read(tmp_path)
    assert HistoryRecord.load(tmp_path).copies == {}


def test_a_device_the_mount_table_only_calls_root(tmp_path, monkeypatch):
    mount = toplevel._Mount("/", "/", "btrfs", "/dev/root-of-nothing")

    def ioctl(fd, number, raw):
        assert number == 0x8400941F
        raw[16:32] = UUID(RIGHT).bytes

    monkeypatch.setattr(toplevel.fcntl, "ioctl", ioctl)
    assert toplevel._source(mount, tmp_path) == f"UUID={RIGHT}"
    there = toplevel._Mount("/", "/", "btrfs", str(tmp_path))
    assert toplevel._source(there, tmp_path) == str(tmp_path)


# ------------------------------------------- who else can rename in a directory


def _acl(*entries: tuple[int, int, int]) -> bytes:
    return b"\x02\0\0\0" + b"".join(struct.pack("<HHI", *entry) for entry in entries)


class TestWhoElseCanRename:
    """Deleting a snapshot is safe only where nobody else can rename one."""

    @pytest.fixture
    def directory(self, tmp_path, monkeypatch):
        fd = os.open(tmp_path, os.O_RDONLY)
        state = {"uid": 0, "mode": 0o755, "acl": None}
        real = os.fstat(fd)

        def fstat(_fd):
            values = list(real)
            values[0] = stat.S_IFDIR | state["mode"]
            values[4] = state["uid"]
            values[5] = 0
            return os.stat_result(values)

        def getxattr(_fd, _name):
            if state["acl"] is None:
                raise OSError(errno.ENODATA, "no ACL")
            return state["acl"]

        monkeypatch.setattr(migrate.os, "fstat", fstat)
        monkeypatch.setattr(migrate.os, "getxattr", getxattr)
        yield fd, state
        os.close(fd)

    def test_root_s_own_directory_is_nobody_else_s(self, directory):
        fd, _state = directory
        assert migrate.other_writers(fd) == []
        assert migrate._root_only(fd, Path("/d")) is None

    def test_an_owner_counts_whatever_the_mode_says(self, directory):
        fd, state = directory
        state.update(uid=os.getuid() or 65534, mode=0o500)
        (who,) = migrate.other_writers(fd)
        assert who.startswith("its owner, the user")
        assert "chown root /d && chmod go-w /d" in str(
            migrate._root_only(fd, Path("/d"))
        )

    @pytest.mark.parametrize(
        "mode, who", [(0o775, ["the group root"]), (0o757, ["everybody"])]
    )
    def test_the_mode(self, directory, mode, who):
        fd, state = directory
        state["mode"] = mode
        assert migrate.other_writers(fd) == who
        said = str(migrate._root_only(fd, Path("/a dir")))
        assert said.endswith("chmod go-w '/a dir'") and "chown" not in said

    def test_an_acl_names_who_and_its_mask_decides(self, directory):
        fd, state = directory
        entries = [(1, 7, 0), (2, 7, 4321), (2, 7, 0), (4, 5, 0), (8, 6, 4322)]
        state.update(mode=0o775, acl=_acl(*entries, (16, 7, 0), (32, 5, 0)))
        assert migrate.other_writers(fd) == [
            "the user with the number 4321, by its ACL",
            "the group with the number 4322, by its ACL",
        ]
        assert "setfacl -b /d && chmod go-w /d" in str(
            migrate._root_only(fd, Path("/d"))
        )
        state.update(mode=0o755, acl=_acl(*entries, (16, 5, 0), (32, 5, 0)))
        assert migrate.other_writers(fd) == []
        state["acl"] = _acl((1, 7, 0), (4, 7, 0), (16, 7, 0), (32, 5, 0))
        assert migrate.other_writers(fd) == ["the group root"]

    @pytest.mark.parametrize("acl", [b"\x02\0\0\0\x01", b"\x03\0\0\0" + b"\0" * 8])
    def test_an_acl_that_cannot_be_read_is_somebody_s(self, directory, acl):
        fd, state = directory
        state["acl"] = acl
        assert migrate.other_writers(fd) == [
            "whoever its ACL names, which cannot be read"
        ]

    def test_another_error_reading_the_acl_is_not_an_answer(
        self, directory, monkeypatch
    ):
        fd, _state = directory

        def denied(_fd, _name):
            raise OSError(errno.EIO, "broken")

        monkeypatch.setattr(migrate.os, "getxattr", denied)
        with pytest.raises(OSError):
            migrate.other_writers(fd)
