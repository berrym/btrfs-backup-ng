"""The whole btrfs filesystem of a path, through a mount nobody else can see.

``btrfs send -p`` and ``btrfs receive`` find a parent by its path below the
mount they were given, so two subvolumes mounted separately cannot be copied
between ("parent subvol is not reachable from inside the root subvol"). The top
level, ``subvolid=5``, reaches every subvolume at once. It is mounted in a mount
namespace of this process's own, so it is never visible to anything else and is
gone when the process ends, however it ends. What is written through it is
written to the filesystem, and shows through every other mount of it.
"""

from __future__ import annotations

import ctypes
import fcntl
import logging
import os
import stat
import subprocess
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from .. import __util__

logger = logging.getLogger(__name__)

MOUNTINFO_FILE = "/proc/self/mountinfo"
MOUNT_POINT = Path("/run/btrfs-backup-ng/top-level")
_CLONE_NEWNS = 0x00020000


@dataclass(frozen=True)
class _Mount:
    root: str
    mount_point: str
    fs_type: str
    device: str


def _mounts() -> Iterator[_Mount]:
    with open(MOUNTINFO_FILE, encoding="utf-8", errors="surrogateescape") as handle:
        for line in handle:
            before, _, after = line.rstrip("\n").partition(" - ")
            fields, filesystem = before.split(" "), after.split(" ")
            if len(fields) < 6 or len(filesystem) < 2:
                continue
            yield _Mount(
                root=__util__.unescape_mount_field(fields[3]),
                mount_point=__util__.unescape_mount_field(fields[4]),
                fs_type=filesystem[0],
                device=__util__.unescape_mount_field(filesystem[1]),
            )


def _mount_of(path: Path) -> _Mount:
    """The mount holding ``path``. Of two on one mount point the later hides
    the earlier."""
    best: _Mount | None = None
    for mount in _mounts():
        if path == Path(mount.mount_point) or path.is_relative_to(mount.mount_point):
            if best is None or len(mount.mount_point) >= len(best.mount_point):
                best = mount
    if best is None:
        raise __util__.AbortError(f"{path} is on no mounted filesystem.")
    return best


@dataclass(frozen=True)
class TopLevel:
    """A filesystem's top level, mounted at ``root``."""

    root: Path
    #: A descriptor on the mount namespace this process was in before it made
    #: its own: where the mounts of everybody else are. -1 when there is none.
    host: int = -1

    def path(self, path: str | Path) -> Path:
        """Where ``path`` is below the top level.

        The answer is checked to be the same file, so a path on another
        filesystem, or one hidden by a mount this did not foresee, is refused
        and never mistaken for something else.
        """
        resolved = Path(path).resolve()
        mount = _mount_of(resolved)
        below = resolved.relative_to(mount.mount_point)
        found = self.root / mount.root.lstrip("/") / below
        try:
            same = os.path.samestat(os.stat(resolved), os.stat(found))
        except OSError:
            same = False
        if not same:
            raise __util__.AbortError(
                f"{path} is not on the same btrfs filesystem. A snapshot's data "
                "can only be shared within one filesystem."
            )
        return found


@contextmanager
def mounted_top_level(path: str | Path) -> Iterator[TopLevel]:
    """Mount the top level of the btrfs filesystem holding ``path``, privately.

    Moves this process into a mount namespace of its own for good; needs root.
    """
    mount = _mount_of(Path(path).resolve())
    if mount.fs_type != "btrfs":
        raise __util__.AbortError(
            f"{path} is on {mount.fs_type}, not on a btrfs filesystem."
        )
    host = os.open("/proc/self/ns/mnt", os.O_RDONLY | os.O_CLOEXEC)
    try:
        _enter_private_namespace()
        _make_mount_point()
        _mount(
            "-t", "btrfs", "-o", "subvolid=5", _source(mount, path), str(MOUNT_POINT)
        )
    except BaseException:
        os.close(host)
        raise
    try:
        yield TopLevel(MOUNT_POINT, host)
    finally:
        os.close(host)
        done = subprocess.run(
            ["umount", str(MOUNT_POINT)], capture_output=True, text=True
        )
        if done.returncode:
            # Nothing is left behind: the mount ends with this process.
            logger.debug("umount %s: %s", MOUNT_POINT, done.stderr.strip())


def _source(mount: _Mount, path: str | Path) -> str:
    """What to mount: the device, or the filesystem's uuid where the mount table
    names one that is not there, as /dev/root of a system without an initramfs."""
    if os.path.exists(mount.device):
        return mount.device
    raw = bytearray(1024)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.ioctl(fd, __util__.btrfs_ioctl_number(31, len(raw), read=True), raw)
    except OSError as e:
        raise __util__.AbortError(
            f"The device of {path}, {mount.device}, does not exist, and the "
            f"filesystem cannot be identified: {e.strerror or e}"
        ) from e
    finally:
        os.close(fd)
    return f"UUID={uuid.UUID(bytes=bytes(raw[16:32]))}"


def _enter_private_namespace() -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.unshare(_CLONE_NEWNS) != 0:
        reason = os.strerror(ctypes.get_errno())
        raise __util__.AbortError(
            f"Cannot make a private mount namespace: {reason}. This needs root, "
            "outside a container that forbids mounting."
        )
    _mount("--make-rprivate", "/")


def _make_mount_point() -> None:
    MOUNT_POINT.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    MOUNT_POINT.mkdir(mode=0o700, exist_ok=True)
    found = os.lstat(MOUNT_POINT)
    if not stat.S_ISDIR(found.st_mode) or found.st_uid != 0:
        raise __util__.AbortError(
            f"{MOUNT_POINT} is not a directory owned by root; not mounting there."
        )


def _mount(*args: str) -> None:
    done = subprocess.run(["mount", *args], capture_output=True, text=True)
    if done.returncode:
        raise __util__.AbortError(
            "Cannot mount the top level of the filesystem. `mount "
            f"{' '.join(args)}` said: {done.stderr.strip() or done.returncode}. "
            "Nothing was changed."
        )
