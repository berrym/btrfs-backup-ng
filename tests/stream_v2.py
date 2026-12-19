"""What the tests of ``compressed_data`` build their cases from.

Endpoints with nothing but a configuration, a configuration file with a
``[global]`` table of the test's choosing, machines of a given btrfs-progs and
kernel, and the first bytes of real send streams. Shared by the tests of the
setting's reach, of where the flag goes, of the stream v2 check and of how a
stored stream is judged.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any, TypeVar

from btrfs_backup_ng.core.compressed_send import (
    MIN_BTRFS_PROGS,
    MIN_KERNEL,
    BtrfsHost,
)
from btrfs_backup_ng.endpoint.common import Endpoint

FLAG = "--compressed-data"

#: The first 24 bytes of REAL streams, as `btrfs send` of btrfs-progs 7.1 wrote
#: them on Fedora 45: v1 and v2 differ in one byte, the version, which follows
#: the magic WITH its terminating NUL (13 bytes). Read at offset 12 instead, a
#: v1 stream says 256 -- which is "v2 or newer".
V1_HEAD = bytes.fromhex(
    "62 74 72 66 73 2d 73 74 72 65 61 6d 00 01 00 00 00 28 00 00 00 01 00 59"
)
V2_HEAD = bytes.fromhex(
    "62 74 72 66 73 2d 73 74 72 65 61 6d 00 02 00 00 00 28 00 00 00 01 00 59"
)


def shown(version) -> str:
    """A version as the product prints it in its messages: ``"6.0"``."""
    return ".".join(str(part) for part in version)


PROGS_MINIMUM = f"btrfs-progs {shown(MIN_BTRFS_PROGS)} or newer"
KERNEL_MINIMUM = f"Linux {shown(MIN_KERNEL)} or newer"
OLD_PROGS = (MIN_BTRFS_PROGS[0] - 1, 16, 2)
OLD_KERNEL = f"{MIN_KERNEL[0] - 1}.15.0-1112-kvm"
NEW_KERNEL = f"{shown(MIN_KERNEL)}.0"


def machine(progs, kernel, where: str = "this host") -> BtrfsHost:
    return BtrfsHost(where=where, progs=progs, kernel=kernel)


E = TypeVar("E", bound=Endpoint)


def bare_endpoint(cls: type[E] = Endpoint, **config: Any) -> E:
    """An instance of ``cls`` without running its ``__init__``: only ``config``.

    Generic in ``cls``, so a test that passes ``SSHEndpoint`` may then set
    what only ``SSHEndpoint`` has.
    """
    endpoint = cls.__new__(cls)
    endpoint.config = config
    return endpoint


def answering(monkeypatch, endpoint: E, host: BtrfsHost | None) -> E:
    """Make ``endpoint`` describe the machine it runs btrfs on as ``host``."""
    monkeypatch.setattr(endpoint, "stream_v2_host", lambda: host, raising=False)
    return endpoint


def snapshot_at(path, endpoint=None) -> SimpleNamespace:
    return SimpleNamespace(get_path=lambda: str(path), endpoint=endpoint)


def config_file(tmp_path: Path, global_lines: str) -> Path:
    """A configuration with ``global_lines`` under ``[global]`` and one volume."""
    path = tmp_path / "config.toml"
    source = tmp_path / "source"
    source.mkdir(exist_ok=True)
    path.write_text(
        f'[global]\n{global_lines}\n[[volumes]]\npath = "{source}"\n'
        f'[[volumes.targets]]\npath = "{tmp_path}/destination"\n'
    )
    return path
