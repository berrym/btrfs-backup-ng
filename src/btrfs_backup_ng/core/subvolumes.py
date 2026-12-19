"""Creating and deleting subvolumes by directory descriptor.

``btrfs subvolume`` takes paths and resolves them, so a directory that another
account may write can send a root command somewhere else: a symbolic link put
there is followed, also by a deletion. The kernel's own interface takes a
descriptor on the parent directory and one name in it. Nothing is resolved, a
link at that name is not a subvolume and is refused, and the call is done when
it returns: there is no child process that could finish the work after this one
has been told to stop and has cleaned up.

One name in one directory is still a name. Where somebody else may write the
directory, the subvolume that was looked at can be exchanged for another before
it is deleted, so there it goes by number: ``delete_by_id``.
"""

from __future__ import annotations

import errno
import fcntl
import os
import struct
import sys

from .. import __util__

_READ_ONLY = 1 << 1
_ARGS_SIZE = 4096
_PLACEHOLDER_INODE = __util__.SUBVOLUME_PLACEHOLDER_INODE
_SPEC_BY_ID = 1 << 4
_NO_FILE_DATA = 1 << 0
#: FS_APPEND_FL and FS_IMMUTABLE_FL: nothing in such a directory can be removed.
UNCHANGEABLE = 0x20 | 0x10


def create_snapshot(source_fd: int, dir_fd: int, name: str, *, read_only: bool) -> None:
    """Snapshot the subvolume open at ``source_fd`` as ``name`` in ``dir_fd``."""
    args = struct.pack(
        "=qQQ32s4040s",
        source_fd,
        0,
        _READ_ONLY if read_only else 0,
        b"",
        _checked(name, 4039),
    )
    fcntl.ioctl(dir_fd, __util__.btrfs_ioctl_number(23, _ARGS_SIZE), bytearray(args))


def delete_subvolume(dir_fd: int, name: str) -> None:
    """Delete the subvolume ``name`` in ``dir_fd``, a directory nobody else may
    write; anything that is not a subvolume is refused."""
    args = struct.pack("=q4088s", 0, _checked(name, 4087))
    fcntl.ioctl(dir_fd, __util__.btrfs_ioctl_number(15, _ARGS_SIZE), bytearray(args))


def delete_by_id(fd: int, tree_id: int) -> None:
    """Delete the subvolume numbered ``tree_id`` on the filesystem ``fd`` is on,
    wherever it is by now. Linux 5.7 and later; see ``can_delete_by_id``."""
    if tree_id < __util__.SUBVOLUME_ROOT_INODE:
        raise ValueError(f"not the number of a subvolume: {tree_id}")
    _delete_by_id(fd, tree_id)


def can_delete_by_id(fd: int) -> bool:
    """Whether the kernel has the call. Asked for number 0, which no subvolume
    has: a kernel that knows the call says the number is wrong."""
    try:
        _delete_by_id(fd, 0)
    except OSError as e:
        return e.errno == errno.EINVAL
    return False


def _delete_by_id(fd: int, tree_id: int) -> None:
    args = struct.pack("=qQQ32sQ4032s", 0, 0, _SPEC_BY_ID, b"", tree_id, b"")
    fcntl.ioctl(fd, __util__.btrfs_ioctl_number(63, _ARGS_SIZE), bytearray(args))


def send_changes(fd: int, parent_id: int, to: int, *, data: bool) -> None:
    """Write to ``to`` the send stream that makes the subvolume ``parent_id`` into
    the one open at ``fd``. Both must be read-only. Without ``data`` it says which
    file data differs and leaves that out.

    ``btrfs send`` does the same by path. Here neither can be anything but what
    the caller has looked at.
    """
    flags = 0 if data else _NO_FILE_DATA
    args = struct.pack("=qQQQQI28s", to, 0, 0, parent_id, flags, 0, b"")
    fcntl.ioctl(fd, __util__.btrfs_ioctl_number(38, len(args)), bytearray(args))


def inode_flags(fd: int) -> int:
    """What ``lsattr`` shows of an open file. A send stream does not have it."""
    raw = bytearray(8)
    fcntl.ioctl(fd, __util__.btrfs_ioctl_number(1, 8, read=True, magic=0x66), raw)
    return int.from_bytes(raw[:4], sys.byteorder)


def set_read_only(fd: int) -> None:
    fcntl.ioctl(fd, __util__.btrfs_ioctl_number(26, 8), struct.pack("=Q", _READ_ONLY))


def _checked(name: str, limit: int) -> bytes:
    raw = os.fsencode(name)
    if (
        not raw
        or b"/" in raw
        or b"\0" in raw
        or name in (".", "..")
        or len(raw) > limit
    ):
        raise ValueError(f"not the name of one directory entry: {name!r}")
    return raw


def open_entry(dir_fd: int, name: str) -> int:
    """A descriptor on the directory ``name`` in ``dir_fd``, never through a
    link. Raises ``OSError``: ``ELOOP`` for a link."""
    _checked(name, 4087)
    return __util__.open_directory_nofollow(name, dir_fd=dir_fd)


def placeholders(fd: int) -> list[str]:
    """Where nested subvolumes were, as paths below the subvolume at ``fd``."""
    return nested(fd)[0]


def nested(fd: int) -> tuple[list[str], list[str]]:
    """Where nested subvolumes were, and where there are some, as paths below
    the subvolume at ``fd``.

    A snapshot does not contain the subvolumes nested in its source. It has an
    empty directory in the place of each, inode 2, which ``btrfs send`` leaves
    out. It leaves out a subvolume as well, so one that was put into the snapshot
    later is not in a copy of it. Reading leaves no access time behind.
    """
    found: list[str] = []
    subvolumes: list[str] = []
    todo = [""]
    while todo:
        directory = todo.pop()
        at = os.open(
            directory or ".",
            os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NOATIME | os.O_CLOEXEC,
            dir_fd=fd,
        )
        try:
            with os.scandir(at) as entries:
                for entry in entries:
                    if not entry.is_dir(follow_symlinks=False):
                        continue
                    below = f"{directory}/{entry.name}" if directory else entry.name
                    inode = entry.stat(follow_symlinks=False).st_ino
                    if inode == _PLACEHOLDER_INODE:
                        found.append(below)
                    elif inode == __util__.SUBVOLUME_ROOT_INODE:
                        subvolumes.append(below)
                    else:
                        todo.append(below)
        finally:
            os.close(at)
    return sorted(found), sorted(subvolumes)


def remove_placeholders(fd: int) -> None:
    """Remove them from the writable subvolume at ``fd``. That changes the times
    of the directories they were in; the increment sent on top sets them again."""
    for path in placeholders(fd):
        os.rmdir(path, dir_fd=fd)
