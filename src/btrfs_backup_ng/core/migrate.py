"""Copy a volume's snapshots out of the volume, and remove the originals.

A snapshot directory inside the volume goes wherever the volume goes: replace
the live subvolume with a restored one and its history leaves with the old one.
A read-only snapshot cannot be moved to another subvolume, so it is copied. The
copy shares every extent with the original, costs metadata only, and keeps the
identity a backup is matched by: ``received_uuid``, so a target that holds the
original's backup holds the copy's.

How one is made. All of it happens in a directory only root can enter, and the
result appears in the new snapshot directory in one step, complete:

1. A writable snapshot of the original, the temporary one. The empty
   directories that stand where nested subvolumes were are removed from it, and
   it is set read-only. ``btrfs send`` leaves those directories out, so no
   backup has them; a copy that did would be taken by ``btrfs receive`` for the
   same thing as the backup, and a later increment that removes the directory
   around one fails on it.
2. The original is sent against the temporary snapshot, which makes an empty
   increment, and received. It is not sent against itself: ``btrfs receive``
   looks for the parent by ``received_uuid`` first, and would build on any other
   copy of the same snapshot on the filesystem, such as one that was restored.
   Nothing but the temporary snapshot has the temporary snapshot's uuid.
3. What was received is compared with the original.
4. A read-only snapshot of it, which keeps ``received_uuid``, is made in the new
   directory.

Originals are never written to. The directories snapshots are kept in may belong
to another user, so nothing found in them is an authority: what may be deleted is
written down in the root-only directory (``_Workspace``). What is compared and
what is deleted is named by an open descriptor and the subvolume's number, never
by a name somebody could give to something else in between.
"""

from __future__ import annotations

import errno
import fcntl
import grp
import json
import logging
import os
import pwd
import shlex
import stat
import struct
import subprocess
import tempfile
import threading
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any

import filelock

from .. import __util__, lifecycle
from ..endpoint.local import LocalEndpoint
from . import subvolumes
from .lineage import HistoryRecord, MigratedSnapshot
from .toplevel import TopLevel

logger = logging.getLogger(__name__)

#: In the snapshot_dir itself, not in a volume's directory below it, so that no
#: listing of snapshots ever meets it.
WORKSPACE_NAME = ".btrfs-backup-ng.migrate"
LEDGER_VERSION = 1

#: How long to wait for a snapshot being taken in the old directory.
SNAPSHOT_LOCK_WAIT_SECONDS = 10.0
SNAPSHOT_LOCK_NAME = ".btrfs-backup-ng.snapshot.lock"

_STREAM_MAGIC = b"btrfs-stream\0"
_STREAM_COMMAND = struct.Struct("<IHI")
_STREAM_ATTRIBUTE = struct.Struct("<HH")
_STREAM_TIME = struct.Struct("<QI")
_COMMAND_SNAPSHOT = 2
_COMMAND_UTIMES = 20
_COMMAND_END = 21
_ATTRIBUTE_MTIME = 10
_ATTRIBUTE_PATH = 15

_ACL_USER, _ACL_GROUP_OWNER, _ACL_GROUP, _ACL_MASK = 2, 4, 8, 16


class MigrationRefused(__util__.AbortError):
    """The migration cannot be done as asked; nothing was changed."""


@contextmanager
def _doing(what: str) -> Iterator[None]:
    """Report an ``OSError`` as the failure of ``what``."""
    try:
        yield
    except OSError as e:
        raise __util__.AbortError(f"Cannot {what}: {e.strerror or e}") from e


def copy_acls(from_fd: int, to_fd: int) -> None:
    """Give one open file the POSIX ACLs of another, and only those: a new file
    can have got one from its directory. Before its mode is set, which would
    open it to whoever that one names."""
    for name in ("system.posix_acl_access", "system.posix_acl_default"):
        try:
            value = os.getxattr(from_fd, name)
        except OSError as e:
            if e.errno not in (errno.ENODATA, errno.EOPNOTSUPP):
                raise
            try:
                os.removexattr(to_fd, name)
            except OSError as e:
                if e.errno not in (errno.ENODATA, errno.EOPNOTSUPP):
                    raise
        else:
            os.setxattr(to_fd, name, value)


def _named(kind: str, number: int) -> str:
    try:
        if kind == "user":
            return f"the user {pwd.getpwuid(number).pw_name}"
        return f"the group {grp.getgrgid(number).gr_name}"
    except KeyError:
        return f"the {kind} with the number {number}"


def other_writers(fd: int) -> list[str]:
    """Who besides root can rename what is in the directory open at ``fd``.

    Its owner counts whatever the mode says, being able to change that. So does
    every group, root's too: who is in it is not this command's to know.
    """
    status = os.fstat(fd)
    who = []
    if status.st_uid != 0:
        who.append(f"its owner, {_named('user', status.st_uid)}")
    try:
        acl = os.getxattr(fd, "system.posix_acl_access")
    except OSError as e:
        if e.errno not in (errno.ENODATA, errno.EOPNOTSUPP):
            raise
        acl = b""
    entries = [struct.unpack_from("<HHI", acl, at) for at in range(4, len(acl) - 7, 8)]
    if len(acl) % 8 != 4 * bool(acl) or (acl and acl[:4] != b"\x02\0\0\0"):
        who.append("whoever its ACL names, which cannot be read")
        entries = []
    # With an ACL the group bits of the mode are its mask, and its entries say
    # who the mask is for.
    mask = next((perm for tag, perm, _ in entries if tag == _ACL_MASK), 7)
    if not entries and status.st_mode & stat.S_IWGRP:
        who.append(_named("group", status.st_gid))
    for tag, perm, number in entries:
        if not perm & mask & 2:
            continue
        if tag == _ACL_USER and number != 0:
            who.append(f"{_named('user', number)}, by its ACL")
        elif tag == _ACL_GROUP_OWNER:
            who.append(_named("group", status.st_gid))
        elif tag == _ACL_GROUP:
            who.append(f"{_named('group', number)}, by its ACL")
    if status.st_mode & stat.S_IWOTH:
        who.append("everybody")
    return who


def _root_only(fd: int, shown: Path) -> str | None:
    """Why nothing may be deleted in the directory, or None.

    A subvolume is deleted by its number, and most kernels look up the name
    that number has and delete whatever has the name a moment later; Linux
    7.3 as released still does. Whoever can rename in the directory can make
    that another snapshot.
    """
    who = other_writers(fd)
    if not who:
        return None
    path = shlex.quote(str(shown))
    commands = [f"chown root {path}"] * (os.fstat(fd).st_uid != 0)
    if any("ACL" in one for one in who):
        commands.append(f"setfacl -b {path}")
    commands.append(f"chmod go-w {path}")
    return (
        f"{shown} can be changed by {'; '.join(who)}. Whoever can rename a "
        "snapshot there while another is being deleted can have a different one "
        "deleted in its place, so the directory has to be root's alone while "
        f"the originals are removed: {' && '.join(commands)}"
    )


def refuse_links(start: Path, below: str) -> None:
    """Refuse when a component of ``below``, looked up from ``start``, is a
    symbolic link: whoever may write the directory it is in chose where it goes."""
    at = str(start)
    for part in Path(below).parts:
        at = os.path.join(at, part)
        if os.path.islink(at):
            raise MigrationRefused(
                f"{at} is a symbolic link to {os.readlink(at)}. Snapshots are "
                "copied and deleted by root, and only where they are kept by a "
                "directory of their own. Set snapshot_dir to the directory "
                "itself. Nothing was changed."
            )


# ------------------------------------------------------------- the comparison


def _stream_difference(stream: Any, touched: Mapping[str, int]) -> bool | None:
    """Whether a send stream changes anything: False for one that does not, True
    for one that does, None for one that breaks off.

    ``touched`` are the directories that held placeholders, with their
    modification times. Leaving those out changes the directory's size, which a
    stream can only report by setting its times again; to the times it has, that
    is no change. The same command for anything else is one.
    """
    header = stream.read(len(_STREAM_MAGIC) + 4)
    if not header.startswith(_STREAM_MAGIC):
        return None
    first = True
    while True:
        head = stream.read(_STREAM_COMMAND.size)
        if len(head) < _STREAM_COMMAND.size:
            return None
        length, command, _crc = _STREAM_COMMAND.unpack(head)
        if first != (command == _COMMAND_SNAPSHOT) or length > 1 << 24:
            return True
        data = stream.read(length)
        if len(data) < length:
            return None
        first = False
        if command == _COMMAND_END:
            return False
        if command == _COMMAND_UTIMES:
            path, mtime = _touched_path(data)
            if path is None or mtime is None or touched.get(path) != mtime:
                return True
        elif command != _COMMAND_SNAPSHOT:
            return True


def _touched_path(data: bytes) -> tuple[str | None, int | None]:
    path, mtime, at = None, None, 0
    while at + _STREAM_ATTRIBUTE.size <= len(data):
        kind, length = _STREAM_ATTRIBUTE.unpack_from(data, at)
        at += _STREAM_ATTRIBUTE.size
        value = data[at : at + length]
        at += length
        if kind == _ATTRIBUTE_PATH:
            path = os.fsdecode(value)
        elif kind == _ATTRIBUTE_MTIME and length == _STREAM_TIME.size:
            seconds, nanoseconds = _STREAM_TIME.unpack(value)
            if seconds >= 1 << 63:
                seconds -= 1 << 64
            mtime = seconds * 1_000_000_000 + nanoseconds
    return path, mtime


def difference(ours: __util__.SubvolumeInfo, original_fd: int, fd: int) -> str | None:
    """Why the subvolume at ``fd`` does not stand for the original at
    ``original_fd``, or None when it does.

    Read-only, the identity a backup of the original is matched by, no
    placeholder of a nested subvolume, and no difference btrfs can see: the send
    stream from one to the other changes nothing. That compares the trees, so
    files, extents, owners, modes, times, xattrs and ACLs. The data behind the
    extents is not read; it is the same blocks.

    ``ours`` is what btrfs says of the original.
    """
    theirs = __util__.subvolume_info_at(fd)
    if theirs is None:
        return "it is not a btrfs subvolume"
    if not theirs.read_only:
        return "it is writable"
    if theirs.received_uuid != ours.stream_uuid:
        return (
            f"its received_uuid is {theirs.received_uuid or 'not set'}, and the "
            f"original's backups are known by {ours.stream_uuid}"
        )
    left = subvolumes.placeholders(fd)
    if left:
        return (
            "it has empty directories where nested subvolumes were, which no "
            f"backup has: {', '.join(left[:3])}"
        )
    touched: dict[str, int] = {}
    for parent in {os.path.dirname(p) for p in subvolumes.placeholders(original_fd)}:
        # Beside the times, the stream would say nothing of these.
        with _directory(original_fd, parent) as there, _directory(fd, parent) as here:
            if subvolumes.inode_flags(there) != subvolumes.inode_flags(here):
                return (
                    f"the attributes (lsattr) of its directory {parent or '/'} differ"
                )
            touched[parent] = os.fstat(there).st_mtime_ns
    return _compared(ours.tree_id, fd, touched)


@contextmanager
def _directory(fd: int, below: str) -> Iterator[int]:
    """A directory inside a snapshot, which nobody can change."""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    at = os.open(below or ".", flags, dir_fd=fd)
    try:
        yield at
    finally:
        os.close(at)


class _Sender:
    """The kernel writing a send stream, in a thread: it writes for as long as
    the call lasts, and somebody has to read.

    A subvolume cannot be deleted while it is being sent, so whatever wants to
    delete one, also in a signal handler, has to end this first: ``stop_current``.
    """

    current: _Sender | None = None

    def __init__(self, fd: int, parent_id: int, *, data: bool = False) -> None:
        self.error: OSError | None = None
        self.reading, self._writing = os.pipe()
        self._thread = threading.Thread(
            target=self._send, args=(fd, parent_id, data), daemon=True
        )
        _Sender.current = self
        self._thread.start()

    def _send(self, fd: int, parent_id: int, data: bool) -> None:
        try:
            subvolumes.send_changes(fd, parent_id, self._writing, data=data)
        except OSError as e:
            self.error = e
        finally:
            os.close(self._writing)

    def close_reading(self) -> None:
        reading, self.reading = self.reading, -1
        if reading >= 0:
            os.close(reading)

    def stop(self) -> None:
        """With the reading end closed, the call ends early."""
        self.close_reading()
        if self._thread.ident is not None:  # a signal can come before it starts
            self._thread.join()
        _Sender.current = None

    @classmethod
    def stop_current(cls) -> None:
        if cls.current is not None:
            cls.current.stop()


def _compared(original_id: int, fd: int, touched: Mapping[str, int]) -> str | None:
    sender = _Sender(fd, original_id)
    try:
        with os.fdopen(sender.reading, "rb", closefd=False) as stream:
            differs = _stream_difference(stream, touched)
    finally:
        sender.stop()
    if differs:
        return "its content or metadata differs from the original"
    if differs is False and sender.error is None:
        return None
    why = sender.error.strerror if sender.error else "the comparison ended early"
    return f"btrfs could not compare them: {why}"


# --------------------------------------------------------- what only root says


@dataclass
class LedgerEntry:
    """One original that was copied. ``copy`` is the copy's uuid, "" until it
    exists.

    ``pins`` are the locks the original had when they were last carried over, in
    the lock file's shape, and ``locks_seen`` which state the files were in.
    Once the configuration names the new place, a run releases the copy's and
    never looks at the old file again, so what is still in that may be released.
    """

    name: str
    directory: str
    copy: str = ""
    pins: dict[str, list[str]] = field(default_factory=dict)
    locks_seen: str = ""


@dataclass
class _Pending:
    """The copy being made, written down before it starts."""

    name: str
    original_uuid: str


class _Workspace:
    """``DIR/.btrfs-backup-ng.migrate``: root's own, closed to everyone else.

    Per volume it holds the ledger, ``NAME.json``, and while a copy is being made
    the temporary snapshot and what is being received. An original may only be
    deleted when the ledger has it, and an unfinished copy only exists here.
    """

    def __init__(
        self, base_fd: int, base: Path, volume: Path, *, exclusive: bool = True
    ) -> None:
        self._base_fd = base_fd
        self.shown = base / WORKSPACE_NAME
        self._exclusive = exclusive
        self.volume = str(volume)
        #: The volume the ledger is about; another one can have the same name.
        self.ledger_of = self.volume
        #: Whether there is a ledger: this volume was copied here before.
        self.found = False
        self._file = f"{volume.name}.json"
        self.temporary = f"{volume.name}.temporary"
        self.received = f"{volume.name}.received"
        self.directory = f"{volume.name}.directory"
        self.originals: dict[str, LedgerEntry] = {}
        self.pending: _Pending | None = None
        self.fd = -1
        with suppress(FileNotFoundError):
            self._open()

    def _open(self) -> None:
        try:
            fd = subvolumes.open_entry(self._base_fd, WORKSPACE_NAME)
        except FileNotFoundError:
            raise
        except OSError as e:
            raise self._not_ours(e.strerror or str(e)) from e
        held = os.fstat(fd)
        if held.st_uid != 0 or held.st_mode & 0o077:
            os.close(fd)
            raise self._not_ours("it is not root's alone (owner root, mode 0700)")
        self.fd = fd
        if self._exclusive:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as e:
                raise MigrationRefused(
                    f"Another migrate-history is working in {self.shown}. Run "
                    "this again when it is done. Nothing was changed."
                ) from e
        self._read()

    def _not_ours(self, why: str) -> MigrationRefused:
        return MigrationRefused(
            f"{self.shown} cannot be used: {why}. It says what migrate-history "
            "may delete, so nothing is deleted on its word. To start a new one, move "
            "it away, set snapshot_dir to where the originals are and run this "
            "with --to: copies that are there already are compared, not made "
            "again. Nothing was changed."
        )

    def create(self) -> None:
        if self.fd < 0:
            with _doing(f"make {self.shown}"), suppress(FileExistsError):
                os.mkdir(WORKSPACE_NAME, 0o700, dir_fd=self._base_fd)
            earlier = self.originals
            self._open()
            self.originals = {**earlier, **self.originals}

    def _read(self) -> None:
        try:
            fd = os.open(self._file, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=self.fd)
        except FileNotFoundError:
            return
        except OSError as e:
            raise self._not_ours(f"{self._file}: {e.strerror or e}") from e
        try:
            with os.fdopen(fd, encoding="utf-8") as handle:
                data = json.load(handle)
            if data["version"] != LEDGER_VERSION:
                raise ValueError(f"version {data['version']!r} is not known")
            self.ledger_of = str(data["volume"])
            pending = data["pending"]
            self.pending = _Pending(**pending) if pending else None
            self.originals = {
                str(uuid): LedgerEntry(**entry)
                for uuid, entry in data["originals"].items()
            }
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
            raise self._not_ours(f"{self._file}: {e}") from e
        self.found = True
        if self._exclusive and self.ledger_of != self.volume:
            raise MigrationRefused(
                f"{self.shown.parent / Path(self.volume).name} has the snapshots "
                f"of another volume with the same name, {self.ledger_of}. Those "
                f"of {self.volume} would be mixed with them. Use another "
                "subvolume with --to. If it is the same volume and its path "
                f"changed, change the path in {self.shown / self._file}, in "
                '"volume" and in every "directory". Nothing was changed.'
            )

    def write(self, *, finished: bool = False) -> None:
        pending = None if finished else self.pending
        data = {
            "version": LEDGER_VERSION,
            "volume": self.volume,
            "pending": asdict(pending) if pending else None,
            "originals": {u: asdict(e) for u, e in self.originals.items()},
        }
        with _doing(f"write {self.shown / self._file}"):
            __util__.atomic_write_bytes(
                f"/proc/self/fd/{self.fd}/{self._file}", json.dumps(data, indent=2)
            )

    def clear(self) -> None:
        """Delete what an unfinished copy left: the one that is written down."""
        _Sender.stop_current()
        received = None
        with suppress(FileNotFoundError):
            received = subvolumes.open_entry(self.fd, self.received)
        try:
            found = [(self.fd, self.temporary)] if self._has(self.temporary) else []
            if received is not None:
                found += [(received, name) for name in sorted(os.listdir(received))]
            # What is received has the name the original had at that moment, and
            # the owner of its directory can rename it. Nobody else writes here.
            if found and self.pending is None:
                strange = ", ".join(name for _fd, name in found)
                raise MigrationRefused(
                    f"{self.shown} holds {strange}, and it is not "
                    "written down there that this command was making it. Look at "
                    "it and delete it yourself, then run this again."
                )
            for fd, name in found:
                with _doing(f"delete the unfinished copy of {name}"):
                    subvolumes.delete_subvolume(fd, name)
        finally:
            if received is not None:
                os.close(received)
        if received is not None:
            with _doing(f"delete {self.shown / self.received}"):
                os.rmdir(self.received, dir_fd=self.fd)
        if self.pending is not None:
            try:
                self.write(finished=True)
            except __util__.AbortError as e:
                # What it named is gone, which is what the next run will find.
                logger.warning("%s", e)
            self.pending = None

    def _has(self, name: str) -> bool:
        try:
            os.stat(name, dir_fd=self.fd, follow_symlinks=False)
        except FileNotFoundError:
            return False
        return True


# -------------------------------------------------------------- the migration


@dataclass(frozen=True)
class _Source:
    """A directory being left: as the user knows it, below the top level, and
    open."""

    shown: Path
    at: Path
    fd: int


@dataclass(frozen=True)
class Original:
    """One snapshot to migrate, with what it was when it was found."""

    name: str
    source: _Source
    info: __util__.SubvolumeInfo
    #: Whether it has the empty directories a copy must not have.
    placeholders: bool = False

    @property
    def shown(self) -> Path:
        return self.source.shown / self.name

    @property
    def at(self) -> Path:
        return self.source.at / self.name


@dataclass
class Plan:
    """What a migration would do, decided before anything is changed."""

    to_copy: list[Original] = field(default_factory=list)
    present: list[Original] = field(default_factory=list)
    unfinished: str | None = None

    @property
    def names(self) -> list[str]:
        return list(dict.fromkeys(o.name for o in [*self.present, *self.to_copy]))


class HistoryMigration:
    """The snapshots of one volume, on their way to ``base/<source name>``."""

    def __init__(
        self,
        top: TopLevel,
        volume: Path,
        prefixes: list[str],
        timestamp_format: str,
        base: Path,
        configured: list[Path],
    ) -> None:
        self._configured = configured
        self.top = top
        self.volume = volume
        self.prefixes = prefixes
        self.timestamp_format = timestamp_format
        self.base = base
        self.directory = base / volume.name
        self._fds: list[int] = []
        self._new_fd = -1
        self.base_at = self._checked_base()
        self._base_fd = self._kept(os.open(self.base_at, os.O_RDONLY | os.O_DIRECTORY))
        self._check_directory()
        self.absent: list[Path] = []
        self._earlier: dict[str, LedgerEntry] = {}
        self._found: list[Original] = []
        self.work = _Workspace(self._base_fd, base, volume)
        self._read_earlier_ledgers(configured)
        self.sources = self._open_sources(configured)

    def close(self) -> None:
        for fd in [*self._fds, self.work.fd]:
            if fd >= 0:
                os.close(fd)
        self._fds = []
        self.work.fd = -1

    def _kept(self, fd: int) -> int:
        self._fds.append(fd)
        return fd

    def in_user_terms(self, message: str) -> str:
        """``message`` with the paths below the private mount as the user knows
        them; nobody else can look at the ones it names."""
        places = {source.at: source.shown for source in self.sources}
        places[self.base_at] = self.base
        for at, known in sorted(places.items(), key=lambda p: -len(str(p[0]))):
            message = message.replace(str(at), str(known))
        return message

    # ------------------------------------------------------------- deciding

    def _checked_base(self) -> Path:
        """The destination's place below the top level, if it is a fit one."""
        with _doing(f"read the subvolume {self.base}"):
            info = __util__.subvolume_info(self.base)
        if info is None:
            raise MigrationRefused(
                f"{self.base} is not a btrfs subvolume. A plain directory is "
                "also what an unmounted mount point is. If the subvolume exists, "
                "mount it there; if not, make one outside the volume with "
                "`btrfs subvolume create`, on the same filesystem, and mount it."
            )
        if info.read_only:
            raise MigrationRefused(f"{self.base} is a read-only subvolume.")
        self.base_uuid = info.uuid
        base_at, volume_at = self.top.path(self.base), self.top.path(self.volume)
        if volume_at == self.top.root:
            raise MigrationRefused(
                f"{self.volume} is the top level of its filesystem, which holds "
                "every subvolume there is. No place on the filesystem is outside "
                "it, so its snapshots cannot be moved out of it."
            )
        for place in (base_at, base_at / self.volume.name):
            if place == volume_at or place.is_relative_to(volume_at):
                raise MigrationRefused(
                    f"With --to {self.base} the snapshots would be kept in "
                    f"{self.base / self.volume.name}, inside the volume "
                    f"{self.volume}, and go wherever it goes. Use a subvolume "
                    "beside the volume that is not its parent, such as one made "
                    "with `btrfs subvolume create` next to it."
                )
        return base_at

    def _check_directory(self) -> None:
        """The new directory, when it is there, must be the one in ``base``."""
        refuse_links(self.base, self.directory.name)
        there = os.path.lexists(self._new_at)
        if not there and not os.path.lexists(self.directory):
            return
        seen = None
        with suppress(__util__.AbortError):  # on another filesystem altogether
            seen = self.top.path(self.directory)
        if not there or seen != self._new_at:
            raise MigrationRefused(
                f"{self.directory} is not simply a directory in {self.base}: "
                "something else is there, or mounted over it, and would hide the "
                "copies. Unmount or move it, or use another subvolume. Nothing "
                "was changed."
            )
        self._new_fd = self._kept(
            subvolumes.open_entry(self._base_fd, self.directory.name)
        )

    @property
    def _new_at(self) -> Path:
        return self.base_at / self.directory.name

    def _read_earlier_ledgers(self, configured: list[Path]) -> None:
        """Moving on from a place that was moved to before: what the ledger there
        says of the first originals holds for the next copies as well."""
        for directory in configured:
            if directory == self.directory or not directory.parent.is_dir():
                continue
            fd = os.open(self.top.path(directory.parent), os.O_RDONLY | os.O_DIRECTORY)
            try:
                earlier = _Workspace(fd, directory.parent, self.volume, exclusive=False)
                if earlier.ledger_of != str(self.volume):
                    earlier.originals = {}
                for uuid, entry in earlier.originals.items():
                    if uuid not in self.work.originals:
                        self._earlier[uuid] = entry
                        self.work.originals[uuid] = LedgerEntry(
                            entry.name, entry.directory
                        )
                if earlier.fd >= 0:
                    os.close(earlier.fd)
            finally:
                os.close(fd)

    def _open_sources(self, configured: list[Path]) -> list[_Source]:
        """The directories being left: where the configuration keeps snapshots,
        and where the ledger says earlier copies came from."""
        known = [Path(e.directory) for e in self.work.originals.values()]
        found = []
        for directory in dict.fromkeys([*configured, *known]):
            if directory == self.directory:
                continue
            problem = __util__.snapshot_dir_mismatch(directory)
            if problem is not None:
                raise MigrationRefused(f"{problem} Nothing was changed.")
            if not os.path.lexists(directory):
                if directory in known:
                    self.absent.append(directory)
                continue
            if os.path.realpath(directory) != str(directory):
                raise MigrationRefused(
                    f"{directory}, where snapshots were kept, is now reached "
                    f"through a symbolic link, at {os.path.realpath(directory)}. "
                    "Put the directory back or remove the link. Nothing was "
                    "changed."
                )
            at = self.top.path(directory)
            with _doing(f"open {directory}"):
                fd = self._kept(
                    os.open(at, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                )
            found.append(_Source(directory, at, fd))
        return found

    def _endpoint(self, directory: Path, prefix: str) -> LocalEndpoint:
        return LocalEndpoint(
            config={
                "snap_prefix": prefix,
                "timestamp_format": self.timestamp_format,
                "source": self.volume,
                "path": directory,
            }
        )

    def _names(self, directory: Path) -> list[str]:
        """This volume's snapshots in ``directory``, by name, oldest first."""
        return list(
            dict.fromkeys(
                snapshot.get_name()
                for prefix in self.prefixes
                for snapshot in self._endpoint(directory, prefix).list_snapshots()
            )
        )

    def originals(self) -> list[Original]:
        """Every snapshot of this volume still in a directory being left."""
        found, unfit = [], []
        for source in self.sources:
            for name in self._names(source.shown):
                shown = source.shown / name
                try:
                    name.encode()
                    held = os.stat(name, dir_fd=source.fd, follow_symlinks=False)
                    if held.st_ino == 2:
                        # The volume was replaced with one of its snapshots,
                        # and this is where the snapshot was in there.
                        continue
                    fd = subvolumes.open_entry(source.fd, name)
                except FileNotFoundError:
                    continue
                except UnicodeEncodeError:
                    unfit.append(f"{str(shown)!r} is not a name in UTF-8")
                    continue
                except OSError as e:
                    link = os.path.islink(source.at / name)
                    unfit.append(
                        f"{shown} is a symbolic link"
                        if link
                        else f"{shown}: {e.strerror or e}"
                    )
                    continue
                try:
                    with _doing(f"read the subvolume {shown}"):
                        info = __util__.subvolume_info_at(fd)
                        were, are = subvolumes.nested(fd) if info else ([], [])
                        why = self._unfit(info, fd, were, are)
                finally:
                    os.close(fd)
                if why is not None or info is None:
                    unfit.append(f"{shown} {why}")
                else:
                    found.append(Original(name, source, info, bool(were)))
        if unfit:
            raise MigrationRefused(
                "These are named like snapshots of this volume and cannot be "
                "copied as such: "
                + "; ".join(unfit)
                + ". Rename, move or delete them, then run this again. Nothing "
                "was changed."
            )
        self._found = found
        return found

    @staticmethod
    def _unfit(
        info: __util__.SubvolumeInfo | None, fd: int, were: list[str], are: list[str]
    ) -> str | None:
        """Why this is not a snapshot that a copy can stand for, or None."""
        if info is None:
            return "is a plain directory"
        if not info.read_only:
            return "is writable"
        if are:
            return (
                f"has the subvolume {are[0]} in it, which was put there later and "
                "which no copy and no backup of it has"
            )
        for parent in {os.path.dirname(path) for path in were}:
            with _directory(fd, parent) as at:
                if subvolumes.inode_flags(at) & subvolumes.UNCHANGEABLE:
                    return (
                        f"has an immutable or append-only directory, /{parent}, "
                        "that held a nested subvolume; the empty directory left in "
                        "its place cannot be removed from a copy"
                    )
        return None

    def plan(self) -> Plan:
        """What there is to do. Raises ``MigrationRefused``, with every reason,
        when anything already in the new directory is in the way."""
        plan, blocked = Plan(), []
        if self.work.pending is not None:
            plan.unfinished = self.work.pending.name
        identities: dict[str, Original] = {}
        originals = self.originals()
        for original in originals:
            other = identities.setdefault(original.name, original)
            if other.info.stream_uuid != original.info.stream_uuid:
                blocked.append(f"{other.shown} and {original.shown} are not the same")
                continue
            problem = self._problem_with_copy(original)
            if problem is None:
                plan.present.append(original)
            elif problem == "":
                plan.to_copy.append(original)
            else:
                blocked.append(f"{self.directory / original.name}: {problem}")
        if blocked:
            raise MigrationRefused(
                "The new directory cannot hold these under their names, and an "
                "unfinished copy is never left there, so this is something else: "
                + "; ".join(blocked)
                + ". Look at it and move or delete it yourself, then run this "
                "again. Nothing was changed."
            )
        foreign = self._foreign(originals)
        if foreign:
            raise MigrationRefused(
                f"{self.directory} has snapshots with this volume's prefix that "
                f"may be another volume's: {', '.join(foreign)}. Another "
                "configuration may keep them there, and retention would treat "
                "both volumes' snapshots as one history. Use another subvolume "
                "with --to. If they are this volume's, rename them, run this again, "
                "and give them their names back. Nothing was changed."
            )
        return plan

    def _foreign(self, originals: list[Original]) -> list[str]:
        """Snapshots in the new directory that are somebody else's, when nothing
        says that this volume was ever copied there. Another configuration can
        keep those of a volume with the same name in it. Each would delete the
        other's by its retention."""
        if self._new_fd < 0 or self.work.found:
            return []
        there: dict[str, __util__.SubvolumeInfo] = {}
        for name in self._names(self.directory):
            with suppress(OSError):
                fd = subvolumes.open_entry(self._new_fd, name)
                try:
                    info = __util__.subvolume_info_at(fd)
                finally:
                    os.close(fd)
                if info:
                    there[name] = info
        if not there:
            return []
        live = __util__.subvolume_info(self.volume)
        known = {live.uuid} if live else set()
        for original in originals:
            info = original.info
            known |= {info.uuid, info.stream_uuid, info.parent_uuid}

        # What each was taken of, through the copying of an earlier migration
        # too. When that is another subvolume and still there, they are its own.
        # That this volume was made from one of them does not change it: so is a
        # clone, and after a rollback the volume before it is usually gone.
        parents = self._endpoint(self.directory, "").subvolume_parents(
            str(self.directory / next(iter(there)))
        )
        snapshots = {info.uuid for info in there.values()}
        if not parents:
            raise __util__.AbortError(
                f"{self.directory} has snapshots already, and whose they are cannot "
                "be told: `btrfs subvolume list` failed. Nothing was changed."
            )
        others = set(parents) - known - snapshots
        # Another volume can have been made from them, too: rolled back, with the
        # one before gone, or a clone. Which of the two they belong to is open,
        # except for what was taken of this one.
        cloned = {parents[uuid] for uuid in others} & snapshots
        theirs = [
            name
            for name, info in there.items()
            if (parent := parents.get(info.uuid)) in others
            or (cloned and not (live and parent == live.uuid))
        ]
        if theirs:
            return theirs

        # Otherwise whatever is related to one of ours is ours: the volume was
        # another subvolume before every rollback. So are copies whose ledger
        # was lost, which the history record has.
        if live:
            known.add(live.parent_uuid)
        known |= set(HistoryRecord.load(f"/proc/self/fd/{self._new_fd}").copies)
        known.discard("")
        strange = {
            name: {info.uuid, info.parent_uuid, info.received_uuid} - {""}
            for name, info in there.items()
        }
        while related := [name for name, uuids in strange.items() if uuids & known]:
            for name in related:
                known |= strange.pop(name)
        return list(strange)

    def _problem_with_copy(self, original: Original) -> str | None:
        """None for a verified copy in the new directory, "" for none at all,
        and otherwise why what is there is not one."""
        try:
            if self._new_fd < 0:
                return ""
            fd = subvolumes.open_entry(self._new_fd, original.name)
        except FileNotFoundError:
            return ""
        except OSError as e:
            return f"{e.strerror or e}"
        try:
            return self._difference(original, fd)
        finally:
            os.close(fd)

    def _difference(self, original: Original, fd: int) -> str | None:
        with self._opened(original) as original_fd:
            with _doing(f"compare {original.shown} with its copy"):
                return difference(original.info, original_fd, fd)

    @contextmanager
    def _opened(self, original: Original) -> Iterator[int]:
        """The original, still the subvolume it was when it was found."""
        with _doing(f"open {original.shown}"):
            fd = subvolumes.open_entry(original.source.fd, original.name)
        try:
            if __util__.subvolume_info_at(fd) != original.info:
                raise __util__.AbortError(
                    f"{original.shown} was replaced while this command was running."
                )
            yield fd
        finally:
            os.close(fd)

    # -------------------------------------------------------------- copying

    def prepare(self) -> None:
        """Make the root-only directory and the volume's directory in the new
        place, the latter for the user who owns the old one: the backups that use
        it need not run as root."""
        self.work.create()
        self.work.clear()
        if self._new_fd < 0:
            with suppress(FileNotFoundError):
                os.rmdir(self.work.directory, dir_fd=self.work.fd)
            with _doing(f"make {self.directory}"):
                os.mkdir(self.work.directory, 0o700, dir_fd=self.work.fd)
                fd = self._kept(
                    subvolumes.open_entry(self.work.fd, self.work.directory)
                )
                if self.sources:
                    model = os.fstat(self.sources[0].fd)
                    os.fchown(fd, model.st_uid, model.st_gid)
                    # With one, the group's bits are its mask, not the group's.
                    copy_acls(self.sources[0].fd, fd)
                    os.fchmod(fd, stat.S_IMODE(model.st_mode))
                # Complete when it appears: a directory left to root by a crash
                # in between would shut the user's backups out for good.
                os.rename(
                    self.work.directory,
                    self.directory.name,
                    src_dir_fd=self.work.fd,
                    dst_dir_fd=self._base_fd,
                )
            self._new_fd = fd
        held = os.fstat(self._new_fd)
        self._owner = (held.st_uid, held.st_gid)
        self.record = HistoryRecord.load(f"/proc/self/fd/{self._new_fd}")

    def copy_all(self, plan: Plan, report: Any) -> None:
        """Make every copy of ``plan`` and carry the pins; each is verified
        before the next begins, and what is done stays done."""
        for original in plan.present:
            self._adopt(original)
        # Of one that is there twice, after an earlier move, the copy is made from
        # the one that is a copy itself. It then differs in nothing from that,
        # and from the first one only where that has placeholders.
        order = {name: at for at, name in enumerate(plan.names)}
        for original in sorted(
            plan.to_copy, key=lambda o: (order[o.name], o.placeholders)
        ):
            if lifecycle.stopped_before(f"the copy of {original.name}"):
                raise KeyboardInterrupt
            with self._no_snapshot_being_taken(original.source):
                if self._problem_with_copy(original) is None:
                    # Copied just now, from another of the old directories.
                    self._adopt(original)
                    continue
                self._copy(original)
            report(original)

    @contextmanager
    def _no_snapshot_being_taken(self, source: _Source) -> Iterator[None]:
        lock = source.shown / SNAPSHOT_LOCK_NAME
        try:
            fd = os.open(
                SNAPSHOT_LOCK_NAME, os.O_RDWR | os.O_NOFOLLOW, dir_fd=source.fd
            )
        except FileNotFoundError:
            yield
            return
        except OSError as e:
            raise __util__.AbortError(f"Cannot use {lock}: {e.strerror or e}") from e
        try:
            deadline = time.monotonic() + SNAPSHOT_LOCK_WAIT_SECONDS
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError as e:
                    if time.monotonic() > deadline:
                        raise __util__.AbortError(
                            f"A snapshot is being taken in {source.shown} (lock "
                            f"{lock}). Run this again when it is done; what was "
                            "copied is kept."
                        ) from e
                    time.sleep(0.1)
            yield
        finally:
            os.close(fd)

    def _copy(self, original: Original) -> None:
        work = self.work
        work.pending = _Pending(original.name, original.info.uuid)
        # Also when the process is ended by a signal, which unwinds nothing.
        lifecycle.register(self, work.clear, lifecycle.STAGE_PARTIALS)
        try:
            work.write()
            with self._received(original) as fd:
                # Before the copy is there to be used: a crash after this leaves
                # nothing a later run could have released one of them from.
                entry = replace(self._entry(original), copy="")
                self._carry_pins(original, entry)
                work.originals[original.info.uuid] = entry
                work.write()
                with _doing(f"make {self.directory / original.name}"):
                    subvolumes.create_snapshot(
                        fd, self._new_fd, original.name, read_only=True
                    )
            self._adopt(original)
        finally:
            try:
                work.clear()
            except KeyboardInterrupt:
                # It was to stop the copying, and this is part of stopping.
                work.clear()
                raise
            finally:
                # The mount it works through ends with this command.
                lifecycle.unregister(self)

    @contextmanager
    def _received(self, original: Original) -> Iterator[int]:
        """The original's verified copy in the root-only directory."""
        work = self.work
        with self._opened(original) as source_fd, _doing(f"copy {original.shown}"):
            subvolumes.create_snapshot(
                source_fd, work.fd, work.temporary, read_only=False
            )
            fd = subvolumes.open_entry(work.fd, work.temporary)
            try:
                subvolumes.remove_placeholders(fd)
                subvolumes.set_read_only(fd)
                temporary = __util__.subvolume_info_at(fd)
            finally:
                os.close(fd)
            assert temporary is not None
            os.mkdir(work.received, 0o700, dir_fd=work.fd)
            try:
                _send_receive(
                    temporary.tree_id,
                    source_fd,
                    self.base_at / WORKSPACE_NAME / work.received,
                )
            except __util__.AbortError as e:
                raise __util__.AbortError(
                    f"Copying {original.shown} failed: {e}. The original was not "
                    "touched."
                ) from e
        with _doing(f"open the copy of {original.shown}"):
            received = subvolumes.open_entry(work.fd, work.received)
            try:
                # By whatever name: see _Workspace.clear.
                (name,) = os.listdir(received)
                fd = subvolumes.open_entry(received, name)
            finally:
                os.close(received)
        try:
            problem = self._difference(original, fd)
            if problem is not None:
                raise __util__.AbortError(
                    f"The copy of {original.shown} is not the same snapshot: "
                    f"{problem}. It was discarded, and the original was not touched."
                )
            yield fd
        finally:
            os.close(fd)

    def _adopt(self, original: Original) -> None:
        """Enter a verified copy in the ledger and the record, with any pin the
        original got since."""
        uuid = self._copy_info(original).uuid
        entry = self._entry(original)
        self._carry_pins(original, entry)
        entry.copy = uuid
        self.work.originals[original.info.uuid] = entry
        self.work.write()

        if uuid not in self.record.copies:
            earlier = HistoryRecord.load(f"/proc/self/fd/{original.source.fd}")
            known = earlier.copies.get(original.info.uuid)
            self.record.copies[uuid] = MigratedSnapshot(
                name=original.name,
                originals=[*(known.originals if known else []), original.info.uuid],
                parent_uuid=known.parent_uuid if known else original.info.parent_uuid,
            )
        elif original.info.uuid not in self.record.copies[uuid].originals:
            self.record.copies[uuid].originals.append(original.info.uuid)
        self.record.write(f"/proc/self/fd/{self._new_fd}", self._owner)

    def _entry(self, original: Original) -> LedgerEntry:
        return self.work.originals.get(original.info.uuid) or LedgerEntry(
            original.name, str(original.source.shown)
        )

    def _copy_info(self, original: Original) -> __util__.SubvolumeInfo:
        with _doing(f"open {self.directory / original.name}"):
            fd = subvolumes.open_entry(self._new_fd, original.name)
            try:
                info = __util__.subvolume_info_at(fd)
            finally:
                os.close(fd)
        if info is None:
            raise __util__.AbortError(
                f"{self.directory / original.name} was replaced while this command "
                "was running."
            )
        return info

    def _pins(self, directory: Path, name: str) -> dict[str, list[str]]:
        return self._endpoint(directory, self.prefixes[0])._read_locks().get(name, {})

    def _locks_state(self, original: Original) -> str:
        """Which state the lock files that count for ``original`` are in: every
        write of one makes a new file. Those that are not there are left out."""
        states = []
        for source in self._owing(original):
            name = self._endpoint(source.shown, "")._get_lock_file_path().name
            with suppress(FileNotFoundError):
                held = os.stat(name, dir_fd=source.fd, follow_symlinks=False)
                state = f"{held.st_ino}:{held.st_mtime_ns}:{held.st_size}"
                states.append(f"{source.shown} {state}")
        return " | ".join(sorted(states)) or "none"

    def _carry_pins(self, original: Original, entry: LedgerEntry) -> None:
        """Give the copy the pins of the original, unless they were released.

        As long as the configuration names the old directory, that one decides:
        the copy gets what is there, and a pin that was carried and is gone there
        was released. Afterwards the copy's own locks decide (``_carried``).
        """
        state = self._locks_state(original)
        old_decides = (
            original.source.shown in self._configured
            and self.directory not in self._configured
        )
        pins: dict[str, list[str]] = {}
        if not old_decides and self._carried(original, entry, state):
            return
        if not self._carried_before(original, state):
            pins = self._pins_owed(original)
        released: dict[str, list[str]] = {}
        if state != "none" and old_decides:
            released = {
                key: [i for i in ids if i not in pins.get(key, [])]
                for key, ids in entry.pins.items()
            }
        if any(pins.values()) or any(released.values()):
            self._change_pins(original.name, pins, released)
        entry.pins = {key: list(ids) for key, ids in pins.items()}
        entry.locks_seen = state

    def _owing(self, original: Original) -> list[_Source]:
        """The directories whose lock files count for ``original``: its own, and
        any that does not have a snapshot of its name any more. One that has it
        is asked for itself."""
        having = {o.source.fd for o in self._found if o.name == original.name}
        return [s for s in self.sources if s == original.source or s.fd not in having]

    def _pins_owed(self, original: Original) -> dict[str, list[str]]:
        pins: dict[str, list[str]] = {}
        for source in self._owing(original):
            for key, ids in self._pins(source.shown, original.name).items():
                pins[key] = list(dict.fromkeys([*pins.get(key, []), *ids]))
        return pins

    def _carried(self, original: Original, entry: LedgerEntry, state: str) -> bool:
        """Whether the old lock file, in ``state``, says nothing the copy does
        not know. A pin that is still in it was released only if the very copy
        that was given it is there without it. With another copy in its place,
        or something written to either file that cannot be accounted for, it is
        not known, and a pin too many only costs space."""
        return (
            entry.locks_seen == state
            and bool(entry.copy)
            and entry.copy == self._copy_uuid(original.name)
            and self._has_locks(self._new_fd, entry)
        )

    def _carried_before(self, original: Original, state: str) -> bool:
        """The same of the place this volume was moved to before. That copy is
        an original by now, and the pins come from it."""
        entry = self._earlier.get(original.info.uuid)
        if entry is None or entry.locks_seen != state:
            return False
        return any(
            other.info.uuid == entry.copy and self._has_locks(other.source.fd, entry)
            for other in self._found
        )

    def _has_locks(self, directory_fd: int, entry: LedgerEntry) -> bool:
        """Whether the file the pins were put into is there, if there were any."""
        name = self._endpoint(self.directory, "")._get_lock_file_path().name
        try:
            os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        except FileNotFoundError:
            return not any(entry.pins.values())
        return True

    def _copy_uuid(self, name: str) -> str | None:
        try:
            fd = subvolumes.open_entry(self._new_fd, name)
        except OSError:
            return None
        try:
            info = __util__.subvolume_info_at(fd)
        finally:
            os.close(fd)
        return info.uuid if info else None

    def _change_pins(
        self, name: str, add: dict[str, list[str]], remove: dict[str, list[str]]
    ) -> None:
        endpoint = self._endpoint(self.directory, self.prefixes[0])
        try:
            endpoint._update_lock_entry(
                name,
                lambda now: {
                    key: [
                        i
                        for i in dict.fromkeys([*now.get(key, []), *add.get(key, [])])
                        if i not in remove.get(key, [])
                    ]
                    for key in {*now, *add}
                },
                timeout=SNAPSHOT_LOCK_WAIT_SECONDS,
            )
        except filelock.Timeout as e:
            raise __util__.AbortError(
                f"The locks in {self.directory} are being changed by another "
                f"process for more than {SNAPSHOT_LOCK_WAIT_SECONDS:.0f} seconds "
                f"({e.lock_file}). Run this again when it is done; what was copied "
                "is kept."
            ) from e
        # The lock file and its mutex were just written by root.
        lock_file = endpoint._get_lock_file_path().name
        for written in (lock_file, f"{lock_file}.guard"):
            self._give_to_owner(written)

    def _give_to_owner(self, name: str) -> None:
        """Hand a file root made in the new directory to the directory's owner,
        and only such a file: not one that was put in its place, or that has
        another name somewhere else."""
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
        with suppress(OSError):
            fd = os.open(name, flags, dir_fd=self._new_fd)
            try:
                held = os.fstat(fd)
                if stat.S_ISREG(held.st_mode) and held.st_uid == 0:
                    if held.st_nlink == 1:
                        os.fchown(fd, *self._owner)
            finally:
                os.close(fd)

    # ------------------------------------------------------------- removing

    def removable(self) -> list[Original]:
        """The originals that can go: all of them, or ``MigrationRefused``."""
        if self.sources and not subvolumes.can_delete_by_id(self._base_fd):
            raise MigrationRefused(
                "This kernel cannot delete a subvolume by its number, which Linux "
                "5.7 and later can. By name, another one could be deleted in its "
                "place. Nothing was deleted. Delete the originals with `btrfs subvolume "
                "delete`, or run this with a later kernel."
            )
        for source in self.sources:
            if (open_to := _root_only(source.fd, source.shown)) is not None:
                raise MigrationRefused(f"Nothing was deleted: {open_to}")
        never: list[Original] = []
        gone: list[Original] = []
        reasons: list[str] = []
        originals = self.originals()
        for original in originals:
            entry = self.work.originals.get(original.info.uuid)
            problem = self._problem_with_copy(original)
            if problem == "":
                (gone if entry and entry.copy else never).append(original)
            elif problem is not None:
                reasons.append(f"{original.shown}: its copy: {problem}")
            else:
                held = self._held_back(original)
                if held is not None:
                    reasons.append(f"{original.shown}: {held}")
        if never:
            reasons.append("not copied yet: " + ", ".join(str(o.shown) for o in never))
        if gone:
            reasons.append(
                "copied, and the copy has been deleted since, by retention or by "
                "hand: "
                + ", ".join(str(o.shown) for o in gone)
                + ". To let these originals go too: btrfs subvolume delete "
                + " ".join(shlex.quote(str(o.shown)) for o in gone)
            )
        if reasons:
            raise MigrationRefused(
                "Nothing was deleted: not every original has a verified copy in "
                f"{self.directory}. " + " | ".join(reasons)
            )
        return originals

    def _held_back(self, original: Original) -> str | None:
        """Why an original with a verified copy still has to stay, or None."""
        entry = self.work.originals.get(original.info.uuid)
        if entry is None or entry.copy != self._copy_info(original).uuid:
            return (
                f"{self.work.shown} does not say that it was copied; run the "
                "migration again"
            )
        if self._carried(original, entry, self._locks_state(original)):
            return None
        theirs = self._pins(self.directory, original.name)
        if any(
            set(ids) - set(theirs.get(key, []))
            for key, ids in self._pins_owed(original).items()
        ):
            return (
                "a transfer or restore holds it and the copy does not have that "
                "lock; run the migration again"
            )
        return None

    def remove(self, original: Original) -> None:
        """Delete one original, having looked at it and its copy once more."""
        # First: who cannot rename there now cannot make themselves able to.
        problem = _root_only(original.source.fd, original.source.shown)
        if problem is None:
            problem = self._problem_with_copy(original)
        if problem is None:
            problem = self._held_back(original)
        if problem is not None:
            raise __util__.AbortError(
                f"{original.shown} was kept: {problem or 'its copy is gone'}"
            )
        with self._opened(original), _doing(f"delete {original.shown}"):
            subvolumes.delete_by_id(original.source.fd, original.info.tree_id)

    def left_behind(self) -> list[Path]:
        """Subvolumes in the old directories that are not this volume's."""
        found = []
        for source in self.sources:
            ours = set(self._names(source.shown))
            for name in sorted(os.listdir(source.fd)):
                if name in ours:
                    continue
                with suppress(OSError):
                    fd = subvolumes.open_entry(source.fd, name)
                    try:
                        if __util__.subvolume_info_at(fd) is not None:
                            found.append(source.shown / name)
                    finally:
                        os.close(fd)
        return found


def _send_receive(parent_id: int, fd: int, directory: Path) -> None:
    """The empty increment from the subvolume ``parent_id`` to the one open at
    ``fd``, received in ``directory``."""
    with tempfile.TemporaryFile() as errors:
        sender = _Sender(fd, parent_id, data=True)
        try:
            with lifecycle.process_scope():
                receive = lifecycle.track(
                    subprocess.Popen(
                        ["btrfs", "receive", str(directory)],
                        stdin=sender.reading,
                        stdout=subprocess.DEVNULL,
                        stderr=errors,
                    )
                )
                # Only btrfs receive reads, so that its end is the sender's too.
                sender.close_reading()
                status = receive.wait()
        finally:
            sender.stop()
        errors.seek(0)
        said = errors.read().decode(errors="replace").strip().splitlines()
    why = [line for line in said if "ERROR" in line] or said
    if sender.error is not None:
        why.append(f"btrfs send: {sender.error.strerror}")
    if status or sender.error is not None:
        raise __util__.AbortError("; ".join(why) or f"btrfs receive: {status}")
