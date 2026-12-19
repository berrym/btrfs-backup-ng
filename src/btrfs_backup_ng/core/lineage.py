"""Where migrated snapshots came from: the record ``migrate-history`` keeps.

A snapshot copied to another directory is a new subvolume. btrfs records what
it was made from during the copying, and the links the transfer planner follows
(``core.planning``) end there: which live subvolume the original was taken from
is lost with the original. The record keeps exactly that, in one file beside the
copies, and ``Endpoint.subvolume_parents`` lays it over what btrfs lists.

It is a hint and never an authority. The planner only uses the links to choose
between parents that are all valid, so a record that is missing, damaged or out
of date costs transferred bytes and nothing else. An entry counts only while the
copy it describes is in the live listing, by uuid, so one left behind by a
pruned or replaced snapshot says nothing.
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .. import __util__

logger = logging.getLogger(__name__)

RECORD_NAME = ".btrfs-backup-ng.history.json"
RECORD_VERSION = 1
#: Far above any real record (a few hundred bytes per snapshot). The file is its
#: directory's owner's, and root reads it.
_RECORD_LIMIT = 16 << 20


class HistoryRecordError(__util__.AbortError):
    """The record is there and cannot be read for what it says."""


@dataclass
class MigratedSnapshot:
    """One verified copy.

    ``originals`` are the uuids this snapshot had before, the oldest first: more
    than one once a history has been moved twice. ``parent_uuid`` is what the
    first original was taken from.
    """

    name: str
    originals: list[str]
    parent_uuid: str

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not isinstance(self.parent_uuid, str):
            raise TypeError("name and parent_uuid must be strings")
        if not isinstance(self.originals, list) or not all(
            isinstance(uuid, str) for uuid in self.originals
        ):
            raise TypeError("originals must be a list of strings")


@dataclass
class HistoryRecord:
    """The record of one snapshot directory, keyed by the copy's uuid.

    It lies with the snapshots and belongs to whoever owns the directory, so
    nothing may be deleted on its word. ``migrate-history`` keeps what it needs
    for that where only root can write (``core.migrate``).
    """

    copies: dict[str, MigratedSnapshot] = field(default_factory=dict)

    @classmethod
    def read(cls, directory: str | Path) -> HistoryRecord:
        """The record in ``directory``; empty when there is none. Raises
        ``HistoryRecordError`` when there is one that cannot be used."""
        path = Path(directory) / RECORD_NAME
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, encoding="utf-8") as handle:
                text = handle.read(_RECORD_LIMIT + 1)
            if len(text) > _RECORD_LIMIT:
                raise ValueError("it is too large to be one")
            data = json.loads(text)
            if data["version"] != RECORD_VERSION:
                raise ValueError(f"version {data['version']!r} is not known")
            return cls(
                copies={
                    str(uuid): MigratedSnapshot(**entry)
                    for uuid, entry in data["copies"].items()
                }
            )
        except FileNotFoundError:
            return cls()
        except (
            OSError,
            ValueError,
            KeyError,
            TypeError,
            AttributeError,
            RecursionError,
        ) as e:
            raise HistoryRecordError(
                f"Cannot read the history record {path}: {e}"
            ) from e

    @classmethod
    def load(cls, directory: str | Path) -> HistoryRecord:
        """``read`` for a reader to whom the record is only a hint: anything
        that cannot be read is an empty record."""
        try:
            return cls.read(directory)
        except HistoryRecordError as e:
            logger.warning(
                "%s. The next backups may be larger than they need to be.", e
            )
            return cls()

    def write(self, directory: str | Path, owner: tuple[int, int]) -> None:
        """Replace the record in ``directory`` in one step, owned by ``owner``."""
        path = Path(directory) / RECORD_NAME
        data: dict[str, Any] = {
            "version": RECORD_VERSION,
            "copies": {uuid: asdict(entry) for uuid, entry in self.copies.items()},
        }
        try:
            __util__.atomic_write_bytes(
                path,
                json.dumps(data, indent=2) + "\n",
                before_replace=lambda fd: os.fchown(fd, *owner),
            )
        except OSError as e:
            raise __util__.AbortError(
                f"Cannot write the history record {path}: {e.strerror or e}"
            ) from e

    def apply(self, parents: Mapping[str, str]) -> dict[str, str]:
        """``parents``, the ``{uuid: parent_uuid}`` btrfs lists, with every copy
        standing where its original stood: it has the original's parent, and
        what was made from the original was made from the copy."""
        known = {u: entry for u, entry in self.copies.items() if u in parents}
        stands_for = {
            original: copy
            for copy, entry in known.items()
            for original in entry.originals
        }
        merged = dict(parents)
        merged.update({copy: entry.parent_uuid for copy, entry in known.items()})
        return {uuid: stands_for.get(parent, parent) for uuid, parent in merged.items()}
