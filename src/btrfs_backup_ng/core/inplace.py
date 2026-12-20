"""Replace a volume by a restored snapshot, in its place.

The snapshot is first delivered and verified beside the volume's other
snapshots, which are kept outside the volume. A writable snapshot of that copy
is then exchanged with the volume in one rename: the volume's name never
stands for nothing, and the subvolume that was replaced is kept, complete,
under ``DIR/.btrfs-backup-ng.replaced``. Nothing is deleted. Going back is the
same exchange again.

A mounted subvolume keeps showing the old one after the exchange, and so does
every open file. So the volume is unmounted first, for everybody, and mounted
again afterwards with the options it had. This process works through a mount
of the filesystem's top level in a mount namespace of its own
(``core.toplevel``); the mounts of everybody else are read and changed by
commands that enter the namespace it left.
"""

from __future__ import annotations

import ctypes
import errno
import json
import logging
import os
import shlex
import subprocess
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, field
from pathlib import Path

from .. import __util__
from . import subvolumes
from .toplevel import TopLevel

logger = logging.getLogger(__name__)

WORKSPACE_NAME = ".btrfs-backup-ng.replaced"
JOURNAL_VERSION = 1
FSTAB = "/etc/fstab"
_RENAME_EXCHANGE = 2
_AT_FDCWD = -100

#: Where a run stopped, by what is found under the two names.
BEFORE, AFTER = "before", "after"


class InPlaceRefused(__util__.AbortError):
    """The volume cannot be replaced as asked."""


@dataclass(frozen=True)
class Mount:
    """One line of a mount table."""

    id: str
    root: str
    mount_point: str
    options: str
    fs_type: str
    source: str
    super_options: str


def parse_mountinfo(text: str) -> list[Mount]:
    """The mounts of a ``/proc/<pid>/mountinfo``, in the order they were made."""
    mounts = []
    for line in text.splitlines():
        before, separator, after = line.partition(" - ")
        fields, filesystem = before.split(" "), after.split(" ")
        if not separator or len(fields) < 6 or len(filesystem) < 3:
            continue
        mounts.append(
            Mount(
                id=fields[0],
                root=__util__.unescape_mount_field(fields[3]),
                mount_point=__util__.unescape_mount_field(fields[4]),
                options=fields[5],
                fs_type=filesystem[0],
                source=__util__.unescape_mount_field(filesystem[1]),
                super_options=filesystem[2],
            )
        )
    return mounts


class Host:
    """The mount namespace this process left: where everybody else's mounts are.

    ``fd`` is a descriptor on that namespace. Each command enters it before it
    runs, so what it unmounts is unmounted for everybody, and a refusal it gets
    is the one everybody would get.
    """

    def __init__(self, fd: int) -> None:
        self.fd = fd

    def run(self, *command: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["nsenter", f"--mount=/proc/self/fd/{self.fd}", "--", *command],
            capture_output=True,
            text=True,
            errors="surrogateescape",
            pass_fds=(self.fd,),
        )

    def mounts(self) -> list[Mount]:
        done = self.run("cat", "/proc/self/mountinfo")
        if done.returncode:
            raise InPlaceRefused(
                "The mount table of the system cannot be read: "
                f"{done.stderr.strip() or done.returncode}. Nothing was changed."
            )
        return parse_mountinfo(done.stdout)


def remount_options(mount: Mount, subvolume: str) -> str:
    """The options that mount ``subvolume`` as ``mount`` was mounted.

    The number of the subvolume is left out: it names the one being replaced.
    """
    kept = [
        option
        for option in (*mount.super_options.split(","), *mount.options.split(","))
        if option and not option.startswith(("subvolid=", "subvol="))
    ]
    return ",".join(dict.fromkeys([f"subvol={subvolume}", *kept]))


def automount_unit(mount_point: str) -> str:
    """The name of the systemd unit that mounts ``mount_point`` on access."""
    done = subprocess.run(
        ["systemd-escape", "--path", "--suffix=automount", mount_point],
        capture_output=True,
        text=True,
    )
    if done.returncode == 0 and done.stdout.strip():
        return done.stdout.strip()
    return f"the automount unit of {mount_point}"


def fstab_by_number(
    mount_points: set[str], fstab: str | Path | None = None
) -> list[str]:
    """The entries of fstab that mount one of ``mount_points`` by the number of
    a subvolume. After the exchange that number is the replaced one's."""
    found = []
    try:
        with open(fstab or FSTAB, encoding="utf-8", errors="surrogateescape") as file:
            lines = file.read().splitlines()
    except FileNotFoundError:
        return []
    for line in lines:
        fields = line.split()
        if len(fields) < 4 or fields[0].startswith("#"):
            continue
        where = __util__.unescape_mount_field(fields[1])
        if where.rstrip("/") in mount_points or where in mount_points:
            if any(o.startswith("subvolid=") for o in fields[3].split(",")):
                found.append(line.strip())
    return found


def holders(mount_ids: set[str], paths: list[str], proc: str = "/proc") -> list[str]:
    """The processes that have the volume open: a working or root directory
    below one of ``paths``, or an open file on one of the mounts or below one
    of the paths. Each as ``pid (name): what``."""

    def below(target: str) -> bool:
        return any(target == p or target.startswith(p.rstrip("/") + "/") for p in paths)

    found = []
    for pid in sorted(filter(str.isdigit, os.listdir(proc)), key=int):
        why = []
        for link in ("cwd", "root"):
            with suppress(OSError):
                if below(os.readlink(f"{proc}/{pid}/{link}")):
                    why.append("working directory" if link == "cwd" else "root")
        with suppress(OSError):
            if below(os.readlink(f"{proc}/{pid}/exe")):
                why.append("the program it runs")
        with suppress(OSError):
            for fd in os.listdir(f"{proc}/{pid}/fd"):
                with suppress(OSError):
                    target = os.readlink(f"{proc}/{pid}/fd/{fd}")
                    if below(target) or _mount_id(proc, pid, fd) in mount_ids:
                        why.append(f"open file {target}")
        with suppress(OSError), open(f"{proc}/{pid}/maps") as maps:
            # A file stays mapped after its descriptor is closed.
            for line in maps:
                fields = line.rstrip("\n").split(" ", 5)
                if len(fields) == 6 and below(fields[5].lstrip(" ")):
                    why.append(f"mapped file {fields[5].lstrip(' ')}")
        if why:
            name = "?"
            with suppress(OSError), open(f"{proc}/{pid}/comm") as comm:
                name = comm.read().strip()
            shown = "; ".join(dict.fromkeys(why[:4]))
            more = f"; and {len(why) - 4} more" if len(why) > 4 else ""
            found.append(f"{pid} ({name}): {shown}{more}")
    return found


def mounted_elsewhere(
    of_volume: Callable[[list[Mount]], list[Mount]], proc: str = "/proc"
) -> list[str]:
    """Where the volume is mounted in mount namespaces other than this
    process's own, each once: ``mount point (process pid (name))``.

    A service or a container has a mount table of its own. Unmounting the
    volume for the system also unmounts it there, unless something in there
    has it open or the namespace does not follow the system's: what runs
    there would then go on in the replaced volume.
    """
    seen = set()
    with suppress(OSError):
        seen.add(os.readlink(f"{proc}/self/ns/mnt"))
    found: list[str] = []
    for pid in sorted(filter(str.isdigit, os.listdir(proc)), key=int):
        try:
            namespace = os.readlink(f"{proc}/{pid}/ns/mnt")
            if namespace in seen:
                continue
            seen.add(namespace)
            with open(f"{proc}/{pid}/mountinfo", errors="surrogateescape") as file:
                mounts = of_volume(parse_mountinfo(file.read()))
        except OSError:
            continue
        name = "?"
        with suppress(OSError), open(f"{proc}/{pid}/comm") as comm:
            name = comm.read().strip()
        found.extend(f"{m.mount_point} (process {pid} ({name}))" for m in mounts)
    return found


def default_subvolume(path: Path) -> int | None:
    """The number of the subvolume a mount of the filesystem gets when it
    names none; None when btrfs does not say."""
    done = subprocess.run(
        ["btrfs", "subvolume", "get-default", str(path)],
        capture_output=True,
        text=True,
    )
    fields = done.stdout.split()
    if done.returncode or len(fields) < 2 or fields[0] != "ID":
        return None
    return int(fields[1]) if fields[1].isdigit() else None


def _mount_id(proc: str, pid: str, fd: str) -> str | None:
    with open(f"{proc}/{pid}/fdinfo/{fd}") as info:
        for line in info:
            if line.startswith("mnt_id:"):
                return line.split()[1]
    return None


def replaced_name(volume_name: str, now: float, prefixes: list[str]) -> str:
    """The name the replaced subvolume is kept under.

    It begins with no snapshot prefix of the configuration, so nothing that
    looks for snapshots by their names finds it.
    """
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(now))
    name = f"replaced-{stamp}-{volume_name}"
    for prefix in prefixes:
        if prefix and name.startswith(prefix):
            raise InPlaceRefused(
                f"The snapshot prefix {prefix!r} is how the name of a replaced "
                f"volume begins ({name}), which would then be taken for a "
                "snapshot. Nothing was changed."
            )
    return name


def exchange(one: Path, other: Path) -> None:
    """Exchange two names in one step: neither is ever missing."""
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.renameat2(
        _AT_FDCWD, os.fsencode(one), _AT_FDCWD, os.fsencode(other), _RENAME_EXCHANGE
    ):
        number = ctypes.get_errno()
        raise OSError(number, os.strerror(number), str(one))


@dataclass
class Journal:
    """What one replacement set out to do. ``state`` is the step it was about
    to take when last written; the subvolumes found under the two names say
    whether the exchange itself happened."""

    volume: str
    subvolume: str
    name: str
    live_id: int
    staged_id: int
    snapshot: str
    snapshot_uuid: str
    mounts: list[dict[str, str]] = field(default_factory=list)
    state: str = "staged"
    started: str = ""
    version: int = JOURNAL_VERSION


#: ``state``: the staged subvolume is being made, and its number is not known
#: yet; it exists and nothing else was done; the volume is being replaced; it
#: is replaced; the replacement is being taken back; it is taken back.
PREPARING, STAGED, REPLACING, DONE, UNDOING, UNDONE = (
    "preparing",
    "staged",
    "replacing",
    "done",
    "undoing",
    "undone",
)


@dataclass(frozen=True)
class Outcome:
    """What was done, for the report."""

    snapshot: str
    #: Where the subvolume that is not the volume now is kept; None when the
    #: staged one was removed and nothing else had happened.
    kept: Path | None
    mounted: list[str]


class InPlace:
    """One volume, its snapshots outside it, and the place replaced ones go."""

    def __init__(
        self,
        top: TopLevel,
        host: Host,
        volume: Path,
        base: Path,
        prefixes: list[str],
    ) -> None:
        self.top, self.host = top, host
        self.volume, self.base = volume, base
        self.history = base / volume.name
        self.prefixes = prefixes
        try:
            self.base_top = top.path(base)
        except __util__.AbortError as e:
            raise InPlaceRefused(f"{e} Nothing was changed.") from e
        held = __util__.mount_holding(base)
        self._filesystem = __util__.filesystem_identity(held[0]) if held else ""
        self.live: Path | None
        try:
            self.live = top.path(volume)
        except __util__.AbortError:
            # Not on this filesystem as it is mounted now. An interrupted
            # replacement leaves the volume unmounted; its journal says where
            # the subvolume is.
            self.live = None

    # -- what is there ---------------------------------------------------

    @property
    def shown_workspace(self) -> Path:
        return self.base / WORKSPACE_NAME

    @property
    def workspace(self) -> Path:
        return self.base_top / WORKSPACE_NAME

    @property
    def subvolume(self) -> str:
        """The volume's path below the top level of the filesystem."""
        return "/" + str(self._live().relative_to(self.top.root))

    def _live(self) -> Path:
        if self.live is None:
            raise InPlaceRefused(
                f"{self.volume} is not on the filesystem of {self.base}, where "
                "its snapshots are kept; a snapshot can only replace a volume "
                "of its own filesystem. Nothing was changed."
            )
        return self.live

    def _journal_file(self) -> str:
        return f"{self.volume.name}.json"

    def _id_at(self, path: Path) -> int | None:
        try:
            info = __util__.subvolume_info(path)
        except OSError:
            return None
        return info.tree_id if info else None

    def _filesystem_mounts(self, mounts: list[Mount]) -> list[Mount]:
        """The mounts of this filesystem among ``mounts``."""
        return [
            m
            for m in mounts
            if m.fs_type == "btrfs"
            and __util__.filesystem_identity(m.source) == self._filesystem
        ]

    def _inside(self, root: str) -> bool:
        return root.startswith(self.subvolume.rstrip("/") + "/")

    def volume_mounts(self, mounts: list[Mount]) -> list[Mount]:
        """Where the volume itself is mounted."""
        return [m for m in self._filesystem_mounts(mounts) if m.root == self.subvolume]

    def _views(self, mounts: list[Mount]) -> list[str]:
        """Every path the volume can be reached by: its mounts, and where it
        shows inside a mount of a subvolume above it."""
        paths = []
        for mount in self._filesystem_mounts(mounts):
            root = mount.root.rstrip("/")
            if mount.root == self.subvolume:
                paths.append(mount.mount_point)
            elif self.subvolume.startswith(root + "/"):
                paths.append(
                    mount.mount_point.rstrip("/") + self.subvolume[len(root) :]
                )
        return list(dict.fromkeys(paths))

    # -- refusals --------------------------------------------------------

    def check(self) -> list[Mount]:
        """Refuse what cannot be replaced; the volume's mounts otherwise.

        Changes nothing. Asked before anything is transferred, and again
        immediately before the volume is unmounted.
        """
        nothing = "Nothing was changed."
        live = self._live()
        info = None
        with suppress(OSError):
            info = __util__.subvolume_info(live)
        if info is None:
            raise InPlaceRefused(
                f"{self.volume} is not a btrfs subvolume, so there is nothing "
                f"to exchange it with. {nothing}"
            )
        if "," in self.subvolume:
            raise InPlaceRefused(
                f"The subvolume {self.subvolume} has a comma in its path, which "
                f"a mount option cannot name. {nothing}"
            )
        inside = self.base_top == live or self.base_top.is_relative_to(live)
        if inside or __util__.subvolume_info(self.base_top) is None:
            raise InPlaceRefused(
                f"The snapshots of {self.volume} have to be kept outside it, in "
                f"a subvolume of their own, and snapshot_dir is {self.base}. "
                "`btrfs-backup-ng migrate-history` moves them and prints the "
                f"two settings. {nothing}"
            )
        mounts = self.host.mounts()
        ours = self._filesystem_mounts(mounts)
        if not any(self.base.is_relative_to(m.mount_point) for m in ours):
            # Every answer below is read off these mounts. If the one that
            # holds the snapshots is not among them, the mounts of the volume
            # would not be found either, and it would be exchanged while
            # mounted.
            raise InPlaceRefused(
                f"The mounts of the filesystem of {self.base} could not be "
                f"told from the others in the mount table. {nothing}"
            )
        for mount in ours:
            if mount.mount_point == "/" and (
                mount.root == self.subvolume or self._inside(mount.root)
            ):
                raise InPlaceRefused(
                    f"{self.volume} holds the running system. It can only be "
                    f"replaced from a rescue system. {nothing}"
                )
        at = self.volume_mounts(mounts)
        points = {m.mount_point for m in at}
        partly = [m.mount_point for m in ours if self._inside(m.root)]
        if partly:
            raise InPlaceRefused(
                f"A directory of {self.volume} is mounted by itself at "
                f"{', '.join(partly)}, and would go on showing the replaced "
                f"volume. Unmount it first. {nothing}"
            )
        for mount in mounts:
            if mount.fs_type == "autofs" and mount.mount_point in points:
                unit = automount_unit(mount.mount_point)
                raise InPlaceRefused(
                    f"{mount.mount_point} is mounted on access by systemd "
                    f"({unit}). Once unmounted it is mounted again by whoever "
                    "looks at it, and then shows the replaced volume. Stop the "
                    "unit for the time of the restore: systemctl stop "
                    f"{shlex.quote(unit)}. {nothing}"
                )
        over = [
            f"{m.mount_point} ({m.fs_type} {m.source})"
            for m in mounts
            if m.mount_point in points and m not in at and m.fs_type != "autofs"
        ]
        if over:
            raise InPlaceRefused(
                f"Something else is mounted where {self.volume} is: "
                f"{', '.join(over)}. Unmounting there would take the wrong "
                f"one. Unmount it first. {nothing}"
            )
        if default_subvolume(self.top.root) in (None, info.tree_id):
            raise InPlaceRefused(
                f"{self.volume} is the default subvolume of its filesystem, or "
                "which one is could not be told. A mount that names no "
                "subvolume gets the default by its number, which after the "
                "restore is the replaced one's. Make the top level the default "
                f"(btrfs subvolume set-default 5 {shlex.quote(str(self.volume))}) "
                f"and mount the volume by subvol=. {nothing}"
            )
        views = self._views(mounts)
        below = [
            m.mount_point
            for m in mounts
            if any(m.mount_point.startswith(v.rstrip("/") + "/") for v in views)
        ]
        if below:
            raise InPlaceRefused(
                f"Other filesystems are mounted inside {self.volume}: "
                f"{', '.join(dict.fromkeys(below))}. They would be left in the "
                f"replaced volume. Unmount them first. {nothing}"
            )
        by_number = fstab_by_number(points)
        if by_number:
            raise InPlaceRefused(
                f"/etc/fstab mounts {self.volume} by the number of its "
                "subvolume, which after the restore is the replaced one's: "
                f"{'; '.join(by_number)}. Name it by subvol= instead. {nothing}"
            )
        fd = os.open(live, os.O_RDONLY | os.O_DIRECTORY | os.O_NOATIME)
        try:
            nested = subvolumes.nested(fd)[1]
        finally:
            os.close(fd)
        if nested:
            shown = ", ".join(str(self.volume / n) for n in nested[:20])
            more = f" and {len(nested) - 20} more" if len(nested) > 20 else ""
            raise InPlaceRefused(
                f"{self.volume} has subvolumes inside it, which a snapshot does "
                f"not contain and the restored volume would not have: {shown}"
                f"{more}. Move them out of the volume first. {nothing}"
            )
        busy = holders({m.id for m in at}, views)
        if busy:
            raise InPlaceRefused(self._busy(busy, nothing))
        return at

    def _busy(self, busy: list[str], ending: str) -> str:
        listed = "\n".join(f"  {one}" for one in busy[:30])
        more = f"\n  and {len(busy) - 30} more" if len(busy) > 30 else ""
        return (
            f"{self.volume} is in use. What has it open would go on working in "
            f"the replaced volume:\n{listed}{more}\nEnd these, and run this "
            f"from a directory outside the volume. {ending}"
        )

    # -- the workspace and the journal -------------------------------------

    @contextmanager
    def _workspace(self, *, create: bool = False) -> Iterator[int]:
        base_fd = os.open(self.base_top, os.O_RDONLY | os.O_DIRECTORY)
        try:
            if create:
                with suppress(FileExistsError):
                    os.mkdir(WORKSPACE_NAME, 0o700, dir_fd=base_fd)
            try:
                fd = subvolumes.open_entry(base_fd, WORKSPACE_NAME)
            except OSError as e:
                raise InPlaceRefused(
                    f"{self.shown_workspace} cannot be used: "
                    f"{e.strerror or e}. Nothing was changed."
                ) from e
        finally:
            os.close(base_fd)
        try:
            held = os.fstat(fd)
            if held.st_uid != 0 or held.st_mode & 0o077:
                raise InPlaceRefused(
                    f"{self.shown_workspace} is not root's alone (owner root, "
                    "mode 0700). Replaced volumes are kept in it, and it says "
                    "what an interrupted restore was doing, so nothing is done "
                    "on its word. Nothing was changed."
                )
            yield fd
        finally:
            os.close(fd)

    def journal(self) -> Journal | None:
        """What the last replacement of this volume recorded, if anything."""
        try:
            with self._workspace() as fd:
                with open(f"/proc/self/fd/{fd}/{self._journal_file()}") as file:
                    data = json.load(file)
        except FileNotFoundError:
            return None
        except InPlaceRefused as e:
            if isinstance(e.__cause__, FileNotFoundError):
                return None
            raise
        except (OSError, ValueError) as e:
            raise self._unreadable(str(e)) from e
        try:
            if data["version"] != JOURNAL_VERSION:
                raise ValueError(f"version {data['version']}")
            journal = Journal(**data)
            if not (
                isinstance(journal.live_id, int)
                and isinstance(journal.staged_id, int)
                and isinstance(journal.name, str)
                and journal.name == os.path.basename(journal.name)
                and journal.name not in ("", ".", "..")
                and isinstance(journal.subvolume, str)
                and journal.subvolume.startswith("/")
                and ".." not in journal.subvolume.split("/")
                and journal.volume == str(self.volume)
                and journal.state in _STATES
                and all(
                    isinstance(m, dict)
                    and all(isinstance(m.get(k), str) for k in _MOUNT_KEYS)
                    for m in journal.mounts
                )
            ):
                raise ValueError("it does not describe this volume")
        except (KeyError, TypeError, ValueError) as e:
            raise self._unreadable(str(e)) from e
        return journal

    def _unreadable(self, why: str) -> InPlaceRefused:
        return InPlaceRefused(
            f"{self.shown_workspace / self._journal_file()} cannot be read "
            f"({why}). It says what the last in-place restore of {self.volume} "
            "did, and nothing is done without it. Look at the subvolumes in "
            f"{self.shown_workspace}; move the file away to start a new "
            "restore. Nothing was changed."
        )

    def _write(self, journal: Journal) -> None:
        with self._workspace(create=True) as fd:
            __util__.atomic_write_bytes(
                f"/proc/self/fd/{fd}/{self._journal_file()}",
                json.dumps(asdict(journal), indent=2),
            )

    def _adopt(self, journal: Journal) -> None:
        """Work on the subvolume the journal names, which an interrupted
        replacement may have left unmounted."""
        named = self.top.root / journal.subvolume.lstrip("/")
        if self.live is not None and self.live != named:
            if __util__.subvolume_info(self.live) is not None:
                raise InPlaceRefused(
                    f"The last in-place restore of {self.volume} was of the "
                    f"subvolume {journal.subvolume}, and {self.volume} is "
                    f"{self.subvolume} now. Nothing was changed."
                )
        self.live = named

    def where(self, journal: Journal) -> str | None:
        """``BEFORE`` the exchange, ``AFTER`` it, or None when the subvolumes
        found are not the two the journal names."""
        found = (
            self._id_at(self._live()),
            self._id_at(self.workspace / journal.name),
        )
        if found == (journal.live_id, journal.staged_id):
            return BEFORE
        if found == (journal.staged_id, journal.live_id):
            return AFTER
        return None

    def _diverged(self, journal: Journal) -> InPlaceRefused:
        return InPlaceRefused(
            f"The last in-place restore of {self.volume} recorded the "
            f"subvolumes {journal.live_id} (the volume) and {journal.staged_id} "
            "(the restored one), and they are not both where it left them: "
            f"{self.volume} is {self._id_at(self._live())}, "
            f"{self.shown_workspace / journal.name} is "
            f"{self._id_at(self.workspace / journal.name)}. Something else has "
            "moved them since, and nothing is done by guessing. Look at the "
            f"subvolumes in {self.shown_workspace}; move "
            f"{self._journal_file()} away from there to start a new restore. "
            "Nothing was changed."
        )

    def unfinished(self) -> Journal | None:
        """The journal of a replacement that neither finished nor was undone."""
        journal = self.journal()
        if journal is None or journal.state in (DONE, UNDONE):
            return None
        return journal

    # -- staging -----------------------------------------------------------

    def stage(self, snapshot: str, identity: str, mounts: list[Mount]) -> Journal:
        """Make the subvolume that will be the volume: a writable snapshot of
        the verified copy ``snapshot``, which carries ``identity``. The volume
        is not touched.

        The journal is written first, so that a snapshot made by a run that
        was stopped right after is known for what it is.
        """
        name = replaced_name(self.volume.name, time.time(), self.prefixes)
        live = __util__.subvolume_info(self._live())
        journal: Journal | None = None
        try:
            history_fd = os.open(
                self.base_top / self.volume.name, os.O_RDONLY | os.O_DIRECTORY
            )
            try:
                copy_fd = subvolumes.open_entry(history_fd, snapshot)
            finally:
                os.close(history_fd)
            try:
                copy = __util__.subvolume_info_at(copy_fd)
                if copy is None or not copy.read_only or copy.stream_uuid != identity:
                    raise InPlaceRefused(
                        f"{self.history / snapshot} is not the read-only "
                        "snapshot that was verified. Nothing was changed."
                    )
                if live is None:
                    raise InPlaceRefused(
                        f"{self.volume} is not a subvolume. Nothing was changed."
                    )
                journal = Journal(
                    volume=str(self.volume),
                    subvolume=self.subvolume,
                    name=name,
                    live_id=live.tree_id,
                    staged_id=0,
                    snapshot=snapshot,
                    snapshot_uuid=copy.uuid,
                    mounts=self._recorded(mounts),
                    state=PREPARING,
                    started=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                )
                self._write(journal)
                with self._workspace() as fd:
                    subvolumes.create_snapshot(copy_fd, fd, name, read_only=False)
            finally:
                os.close(copy_fd)
            staged = __util__.subvolume_info(self.workspace / name)
            if staged is None:
                raise OSError(errno.ENOENT, "it is not there afterwards")
            journal.staged_id, journal.state = staged.tree_id, STAGED
            self._write(journal)
        except BaseException as e:
            if journal is not None:
                try:
                    self.abandon(journal)
                except (OSError, InPlaceRefused) as left:
                    logger.error("What was prepared could not be removed: %s", left)
            if not isinstance(e, OSError):
                raise
            raise InPlaceRefused(
                f"A writable snapshot of {self.history / snapshot} could not be "
                f"made in {self.shown_workspace}: {e.strerror or e}. The volume "
                "is unchanged."
            ) from e
        return journal

    def abandon(self, journal: Journal) -> Outcome:
        """Remove what a run that got no further than preparing left: the
        snapshot it made, if it got to make it, and its journal.

        The number of that snapshot was never written down. It is removed as
        a snapshot of the copy the journal names, under the name the journal
        reserved before it was made, while the volume is the one it was.
        """
        if self._id_at(self._live()) != journal.live_id:
            raise self._diverged(journal)
        with self._workspace() as fd:
            found = None
            with suppress(OSError):
                found = __util__.subvolume_info(self.workspace / journal.name)
            if found is not None:
                if (
                    not journal.snapshot_uuid
                    or found.parent_uuid != journal.snapshot_uuid
                    or found.tree_id == journal.live_id
                ):
                    raise self._diverged(journal)
                subvolumes.delete_subvolume(fd, journal.name)
            with suppress(FileNotFoundError):
                os.unlink(self._journal_file(), dir_fd=fd)
        return Outcome(journal.snapshot, None, [])

    def _recorded(self, mounts: list[Mount]) -> list[dict[str, str]]:
        return [
            {
                "mount_point": m.mount_point,
                "source": m.source,
                "options": remount_options(m, self.subvolume),
            }
            for m in mounts
        ]

    def discard(self, journal: Journal) -> None:
        """Remove the staged subvolume of a replacement that did not happen.

        It is this command's own, a snapshot nobody has seen; it is removed
        only as the very subvolume the journal names, from root's directory,
        and only while the volume is the one the journal names too. After an
        exchange the name holds the volume that was replaced: neither it nor
        the journal that says so is touched.
        """
        if self.where(journal) != BEFORE:
            return
        with self._workspace() as fd:
            subvolumes.delete_subvolume(fd, journal.name)
            with suppress(FileNotFoundError):
                os.unlink(self._journal_file(), dir_fd=fd)

    # -- the exchange --------------------------------------------------------

    def _unmount(self, mounts: list[Mount]) -> None:
        """Unmount the volume for everybody. What stops it is raised; the
        caller mounts again what was unmounted until then."""
        for mount in reversed(mounts):
            done = self.host.run("umount", mount.mount_point)
            if not done.returncode:
                continue
            said = done.stderr.strip() or f"exit status {done.returncode}"
            ending = "The volume is unchanged, and is mounted again as it was."
            busy = holders({m.id for m in mounts}, [m.mount_point for m in mounts])
            raise InPlaceRefused(
                f"{mount.mount_point} could not be unmounted: {said}. "
                + (self._busy(busy, ending) if busy else ending)
            )

    def _mount(self, recorded: list[dict[str, str]]) -> list[str]:
        """Mount what was recorded; what could not be, as messages."""
        failed = []
        for mount in recorded:
            command = [
                "mount",
                "-t",
                "btrfs",
                "-o",
                mount["options"],
                mount["source"],
                mount["mount_point"],
            ]
            done = self.host.run(*command)
            if done.returncode:
                failed.append(
                    f"{mount['mount_point']}: "
                    f"{done.stderr.strip() or done.returncode} ({shlex.join(command)})"
                )
        return failed

    def _of_volume(self, mounts: list[Mount]) -> list[Mount]:
        """The mounts of the volume, or of a directory of it, among ``mounts``."""
        return [
            m
            for m in self._filesystem_mounts(mounts)
            if m.root == self.subvolume or self._inside(m.root)
        ]

    def _mounted_now(self) -> list[str]:
        return [m.mount_point for m in self._of_volume(self.host.mounts())]

    def _missing(self, journal: Journal) -> list[dict[str, str]]:
        there = set(self._mounted_now())
        return [m for m in journal.mounts if m["mount_point"] not in there]

    def _exchange(self, journal: Journal, expected: str) -> None:
        """Exchange the two names, and take it back if what is found afterwards
        is not the two subvolumes of the journal the other way round."""
        exchange(self._live(), self.workspace / journal.name)
        os.sync()
        if self.where(journal) != expected:
            exchange(self._live(), self.workspace / journal.name)
            os.sync()
            raise InPlaceRefused(
                "A subvolume other than the one checked was found under the "
                f"name of {self.volume} or of the restored one at the moment of "
                "the exchange. The exchange was taken back."
            )

    def _swap(
        self, journal: Journal, expected: str, intent: str, earlier: str
    ) -> list[str]:
        """Unmount, exchange, mount. The mount points mounted afterwards.

        ``intent`` is written down first. Whatever stops this before the
        exchange leaves the volume mounted as it was and the journal at
        ``earlier``.
        """
        mounts = self.check()
        now = self._recorded(mounts)
        if journal.state in (REPLACING, UNDOING):
            # Going on with a run that was stopped: what it had unmounted
            # already is mounted nowhere now, and is only in its journal.
            points = {m["mount_point"] for m in now}
            now += [m for m in journal.mounts if m["mount_point"] not in points]
        if not now:
            logger.warning(
                "%s is not mounted by itself and cannot be unmounted: a file "
                "opened in the instant of the exchange stays with the replaced "
                "volume.",
                self.volume,
            )
        journal.mounts = now
        journal.state = intent
        try:
            self._write(journal)
            self._unmount(mounts)
            again = self._mounted_now()
            if again:
                raise InPlaceRefused(
                    f"{self.volume} was mounted again at {', '.join(again)} "
                    "while it was being replaced, and would go on showing "
                    "the volume as it was. Nothing was exchanged."
                )
            elsewhere = mounted_elsewhere(self._of_volume)
            if elsewhere:
                raise InPlaceRefused(
                    f"{self.volume} is still mounted where the system's mounts "
                    f"do not reach: {', '.join(elsewhere[:20])}. What runs "
                    "there would go on in the replaced volume. End it first. "
                    "An ssh connection that an interrupted run of this program "
                    "left behind ends by itself within a minute. Nothing was "
                    "exchanged."
                )
            self._exchange(journal, expected)
        except BaseException:
            self._stopped(journal, BEFORE if expected == AFTER else AFTER, earlier)
            raise
        return self._mount_all(journal)

    def _stopped(self, journal: Journal, start: str, earlier: str) -> None:
        """Leave things in order after whatever stopped an exchange.

        What is found under the two names decides, not where it stopped: an
        interrupt can arrive right after the exchange itself. The journal goes
        back to ``earlier`` only when the volume is the one it was and is
        mounted everywhere it was. Otherwise it stays as written, and
        ``--resume`` and ``--undo`` go on from it.
        """
        where = self.where(journal)
        try:
            problems = self._mount(self._missing(journal))
        except InPlaceRefused as e:
            problems = [str(e)]
        for problem in problems:
            logger.error("Could not mount again: %s", problem)
        if where != start or problems:
            logger.error(
                "The in-place restore of %s was stopped part way. Finish it "
                "with `--in-place --resume`, or go back with `--in-place "
                "--undo`.",
                self.volume,
            )
            return
        journal.state = earlier
        try:
            self._write(journal)
        except OSError as e:
            logger.error("The journal could not be written: %s", e)

    def _mount_all(self, journal: Journal) -> list[str]:
        failed = self._mount(self._missing(journal))
        if failed:
            raise InPlaceRefused(
                f"{self.volume} could not be mounted again:\n"
                + "\n".join(f"  {one}" for one in failed)
                + "\nMount it with the command shown and run this again with "
                "`--in-place --resume`, or go back with `--in-place --undo`."
            )
        return [m["mount_point"] for m in journal.mounts]

    def _finish(self, journal: Journal, state: str, mounted: list[str]) -> Outcome:
        journal.state = state
        self._write(journal)
        return Outcome(journal.snapshot, self.shown_workspace / journal.name, mounted)

    def replace(self, journal: Journal) -> Outcome:
        """Put the staged subvolume in the volume's place."""
        if self.where(journal) != BEFORE:
            raise self._diverged(journal)
        return self._finish(
            journal, DONE, self._swap(journal, AFTER, REPLACING, STAGED)
        )

    def resume(self) -> Outcome:
        """Finish what the journal records, in the direction it was going."""
        journal = self.unfinished()
        if journal is None:
            raise InPlaceRefused(
                f"No in-place restore of {self.volume} is unfinished. Nothing "
                "was changed."
            )
        self._adopt(journal)
        if journal.state == PREPARING:
            return self.abandon(journal)
        where = self.where(journal)
        if where is None:
            raise self._diverged(journal)
        if journal.state == UNDOING:
            return self._take_back(journal, where)
        if where == BEFORE:
            return self.replace(journal)
        return self._finish(journal, DONE, self._mount_all(journal))

    def undo(self) -> Outcome:
        """Take the last replacement back, from wherever it got to."""
        journal = self.journal()
        if journal is None or journal.state == UNDONE:
            raise InPlaceRefused(
                f"There is no in-place restore of {self.volume} to undo. Nothing "
                "was changed."
            )
        self._adopt(journal)
        if journal.state == PREPARING:
            return self.abandon(journal)
        where = self.where(journal)
        if where is None or (journal.state == DONE and where == BEFORE):
            raise self._diverged(journal)
        return self._take_back(journal, where)

    def _take_back(self, journal: Journal, where: str) -> Outcome:
        if where == AFTER:
            mounted = self._swap(journal, BEFORE, UNDOING, journal.state)
            return self._finish(journal, UNDONE, mounted)
        mounted = self._mount_all(journal)
        if journal.state == UNDOING:
            return self._finish(journal, UNDONE, mounted)
        # The exchange never happened: only the staged subvolume is there.
        self.discard(journal)
        return Outcome(journal.snapshot, None, mounted)

    def kept(self) -> list[Path]:
        """The subvolumes in the workspace, as the user reaches them."""
        try:
            with self._workspace() as fd:
                names = sorted(
                    entry.name
                    for entry in os.scandir(f"/proc/self/fd/{fd}")
                    if entry.is_dir(follow_symlinks=False)
                )
        except InPlaceRefused as e:
            if isinstance(e.__cause__, FileNotFoundError):
                return []
            raise
        return [self.shown_workspace / name for name in names]


_MOUNT_KEYS = ("mount_point", "source", "options")
_STATES = (PREPARING, STAGED, REPLACING, DONE, UNDOING, UNDONE)
