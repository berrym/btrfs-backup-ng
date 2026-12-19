"""What ``btrfs send --compressed-data`` needs of the machines it runs on.

``btrfs-send(8)``: stream v2, which the option implies, "requires at least
btrfs-progs 6.0 on both the sender and receiver and at least Linux 6.0 on the
sender"; a receiver whose kernel has no encoded writes decompresses the data
instead, which works. A transfer is refused before a byte moves for the two
requirements and advised about for the third, the side named with its version.
"""

from __future__ import annotations

import functools
import logging
import os
import re
import struct
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass

logger = logging.getLogger(__name__)

#: One parsed version, or None where it could not be read.
Version = tuple[int, ...] | None

MIN_BTRFS_PROGS: tuple[int, ...] = (6, 0)
MIN_KERNEL: tuple[int, ...] = (6, 0)
#: Linux through which a receiver writes the data as stored (the
#: BTRFS_IOC_ENCODED_WRITE ioctl, ``btrfs-send(8)``); below it the receiver
#: decompresses it, which works.
ENCODED_WRITE_KERNEL: tuple[int, ...] = (6, 0)

#: The option, as ``btrfs send`` takes it and ``Endpoint.send_flags`` carries it.
COMPRESSED_DATA_FLAG = "--compressed-data"

#: ``struct btrfs_stream_header``: the magic with its terminating NUL, then a
#: little-endian 32-bit version.
STREAM_MAGIC = b"btrfs-stream\0"
STREAM_HEADER_SIZE = len(STREAM_MAGIC) + 4

#: Where ``btrfs`` lives on a distribution that keeps it out of a login user's
#: PATH (openSUSE: /usr/sbin). A remote's ``btrfs receive`` runs under sudo,
#: whose secure_path has these; the question about its version is asked without
#: sudo, so it adds them to its own PATH.
SBIN_DIRS: tuple[str, ...] = ("/usr/local/sbin", "/usr/sbin", "/sbin")


@dataclass(frozen=True)
class BtrfsHost:
    """A machine that runs ``btrfs send`` or ``btrfs receive``, as stream v2 needs
    it described.

    ``where`` names it in a message (``this host``, ``bbng@nas``); ``progs`` is
    its btrfs-progs version and ``kernel`` its release as ``uname -r`` prints
    it, each None where it could not be read, which is below every requirement.
    """

    where: str
    progs: Version
    kernel: str | None


def stream_header_is_v2(header: bytes) -> bool:
    """Whether a stream's first ``STREAM_HEADER_SIZE`` bytes say version 2 or
    newer; False for anything shorter or without the magic."""
    return (
        len(header) == STREAM_HEADER_SIZE
        and header.startswith(STREAM_MAGIC)
        and struct.unpack_from("<I", header, len(STREAM_MAGIC))[0] >= 2
    )


def parse_btrfs_progs_version(text: str) -> Version:
    """``(5, 16, 2)`` for ``btrfs-progs v5.16.2``; None where there is no such line."""
    match = re.search(r"btrfs-progs\s+v(\d+(?:\.\d+)*)", text)
    if match is None:
        return None
    return tuple(int(part) for part in match.group(1).split("."))


def parse_kernel_release(release: str) -> Version:
    """``(6, 8, 0)`` for ``6.8.0-149-generic``; None for something unparsable."""
    match = re.match(r"\s*(\d+)\.(\d+)(?:\.(\d+))?", release)
    if match is None:
        return None
    return tuple(int(part) for part in match.groups("0"))


def is_below(version: Version, minimum: Sequence[int]) -> bool:
    """Whether ``version`` is lower than ``minimum``; an unreadable version is."""
    if version is None:
        return True
    found = tuple(version)
    found += (0,) * max(0, len(minimum) - len(found))
    return found[: len(minimum)] < tuple(minimum)


def describe(version: Version) -> str:
    """``"5.16.2"``; for None, that it could not be read."""
    if version is None:
        return "an unreadable version"
    return ".".join(str(part) for part in version)


def local_btrfs_progs_version() -> Version:
    """This machine's btrfs-progs, as ``btrfs --version`` reports it here."""
    try:
        result = subprocess.run(
            ["btrfs", "--version"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        logger.debug("btrfs --version could not be run here: %s", e)
        return None
    if result.returncode != 0:
        logger.debug(
            "btrfs --version exited %d here: %s",
            result.returncode,
            result.stderr.strip(),
        )
        return None
    return parse_btrfs_progs_version(result.stdout + result.stderr)


def local_kernel_release() -> str:
    """This machine's kernel release, as ``uname -r`` prints it."""
    return os.uname().release


@functools.cache
def local_host() -> BtrfsHost:
    """This machine, read once per process.

    It does not change while a run goes on, and a snapper chain builds a new
    source endpoint for every snapshot, so a per-endpoint answer would ask
    ``btrfs --version`` once per snapshot.
    """
    return BtrfsHost(
        where="this host",
        progs=local_btrfs_progs_version(),
        kernel=local_kernel_release(),
    )


def host_question() -> str:
    """The shell script a remote answers ``read_host_answer`` with: its kernel
    release on the first line, then what ``btrfs --version`` printed.

    One round trip for both, unprivileged, with ``SBIN_DIRS`` added to the
    login PATH so the btrfs that sudo would run is found where that PATH leaves
    it out. A btrfs that is not there still leaves the kernel line.
    """
    path = ":".join(SBIN_DIRS)
    return f'PATH="$PATH:{path}"; uname -r; btrfs --version 2>&1'


def read_host_answer(text: str, *, where: str) -> BtrfsHost:
    """The host ``host_question``'s output describes; what it lacks is None."""
    lines = text.splitlines()
    kernel = lines[0].strip() if lines else ""
    return BtrfsHost(
        where=where,
        progs=parse_btrfs_progs_version(text),
        kernel=kernel if parse_kernel_release(kernel) is not None else None,
    )


def send_problems(host: BtrfsHost) -> list[str]:
    """What the side that runs ``btrfs send`` lacks, one line each; none when it lacks nothing."""
    problems: list[str] = []
    minimum = f"btrfs-progs {describe(MIN_BTRFS_PROGS)} or newer on the sender"
    if is_below(host.progs, MIN_BTRFS_PROGS):
        problems.append(
            f"The btrfs-progs version on {host.where} could not be read; sending "
            f"with --compressed-data needs {minimum}."
            if host.progs is None
            else f"btrfs-progs {describe(host.progs)} on {host.where} cannot send "
            f"with --compressed-data: send stream v2 needs {minimum}."
        )
    release = parse_kernel_release(host.kernel or "")
    minimum = f"Linux {describe(MIN_KERNEL)} or newer on the sender"
    if release is None:
        problems.append(
            f"The kernel release on {host.where} could not be read; sending with "
            f"--compressed-data needs {minimum}."
        )
    elif is_below(release, MIN_KERNEL):
        problems.append(
            f"Linux {host.kernel} on {host.where} cannot send with "
            f"--compressed-data: send stream v2 needs {minimum}."
        )
    return problems


def receive_problems(host: BtrfsHost) -> list[str]:
    """What a side that runs ``btrfs receive`` lacks; none when it lacks nothing."""
    if not is_below(host.progs, MIN_BTRFS_PROGS):
        return []
    minimum = f"btrfs-progs {describe(MIN_BTRFS_PROGS)} or newer on the receiver"
    if host.progs is None:
        return [
            f"The btrfs-progs version on {host.where} could not be read; receiving "
            f"send stream v2 needs {minimum}."
        ]
    return [
        f"btrfs-progs {describe(host.progs)} on {host.where} cannot receive send "
        f"stream v2: it needs {minimum}."
    ]


def receive_kernel_advisory(host: BtrfsHost) -> str | None:
    """A receiver that will decompress the data instead of writing it as stored.

    Said, not refused: the result is the same data, written uncompressed.
    """
    consequence = (
        "btrfs receive there will decompress the stream's compressed data and "
        "write it uncompressed."
    )
    floor = f"Linux {describe(ENCODED_WRITE_KERNEL)}"
    release = parse_kernel_release(host.kernel or "")
    if release is None:
        return (
            f"The kernel release on {host.where} could not be read; if it is older "
            f"than {floor}, {consequence}"
        )
    if not is_below(release, ENCODED_WRITE_KERNEL):
        return None
    return (
        f"Linux {host.kernel} on {host.where} has no encoded writes ({floor} or "
        f"newer): {consequence}"
    )
