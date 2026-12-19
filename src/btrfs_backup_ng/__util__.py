"""btrfs-backup-ng: btrfs_backup_ng/__util__.py
Common utility code shared between modules.
"""

import contextlib
import fcntl
import functools
import json
import errno
import os
from collections.abc import Iterator
import stat as stat_module
import platform
import re
import shlex
import shutil
import struct
import subprocess
import time
import uuid as uuid_module
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from .__logger__ import logger

__all__ = [
    "AbortError",
    "SnapshotTransferError",
    "InsufficientSpaceError",
    "Snapshot",
    "exec_subprocess",
    "log_heading",
    "date_to_str",
    "str_to_date",
    "is_btrfs",
    "is_placeholder",
    "is_subvolume",
    "is_mounted",
    "get_mount_info",
    "read_locks",
    "write_locks",
    "atomic_write_bytes",
    "delete_subvolume",
    "DATE_FORMAT",
    "MOUNTS_FILE",
    "infer_snapshot_prefix",
    "indistinguishable_period",
    "derive_snapshot_time",
    "parse_snapshot_time",
]

DATE_FORMAT = "%Y%m%d-%H%M%S"
MOUNTS_FILE = "/proc/mounts"
FSTAB_FILE = "/etc/fstab"


class AbortError(Exception):
    """Exception where btrfs-backup-ng should abort."""


class SnapshotTransferError(AbortError):
    """Error when transferring a snapshot."""


class ReceivingLockBusy(AbortError):
    """Another process holds the receiving lock on a destination artifact.

    Raised by ``sshutil.lock.hold_receiving_lock`` for a transfer, which it
    stops, and for a deletion, which skips the artifact instead; the message
    is the transfer's, so the holder and the artifact travel as attributes
    for the deletion to word its own.
    """

    def __init__(self, destination: str, holder: str, message: str) -> None:
        super().__init__(message)
        self.destination = destination
        self.holder = holder


class ReceiveLeaseLost(SnapshotTransferError):
    """This run's receiving lock on a slot no longer stands in the store.

    A holder stalled past the stale threshold has had its lock broken and
    taken by another run; what is in the slot now is that run's work. Raised
    where this run was about to publish or remove the slot, which it refuses
    to do (``core.operations._require_slot_lease``). A transfer failure like
    any other: the run exits non-zero and nothing chained on it is started.
    """


class InsufficientSpaceError(AbortError):
    """Destination has insufficient space for the transfer.

    Raised when pre-flight space checks determine that the destination
    does not have enough available space (including safety margin) to
    complete the backup operation.
    """


def _endpoint_timestamp_format(endpoint: Any) -> str:
    """Return the timestamp format configured on an endpoint, or the default."""
    config = getattr(endpoint, "config", None)
    if isinstance(config, dict):
        fmt = config.get("timestamp_format")
        if fmt:
            return fmt
    return DATE_FORMAT


#: A trailing ``_N`` in a snapshot name -- btrbk's collision counter. Bounded
#: at 9 digits so a pathological name cannot allocate a huge int; anything
#: longer is treated as not-an-ordinal.
_TRAILING_ORDINAL_RE = re.compile(r"_(\d{1,9})$")


def _name_ordinal(name: str) -> int:
    """The numeric value of a trailing ``_N`` in a snapshot name, else 0.

    ORDERING metadata only, never identity: two snapshots sharing a timestamp
    sort by it, so ``X_2`` precedes ``X_10`` where the bare name string would
    order them the other way round. The value is DERIVED from the name on each
    comparison; nothing stores it. Callers pass the part of the name that
    FOLLOWS the timestamp's own digits -- see ``collision_counter``.
    """
    match = _TRAILING_ORDINAL_RE.search(name)
    return int(match.group(1)) if match else 0


def collision_counter(
    time_string: str, time_obj: time.struct_time | None, parsed_as_written: bool
) -> int:
    """The collision counter a snapshot's timestamp part carries, else 0.

    ``time_string`` is the name with the prefix removed, and the other two are
    what ``derive_snapshot_time`` returned for it. A counter exists only when
    the string parsed, and did so NOT as written but once its trailing ``_N``
    was removed -- that ``_N`` is the counter. A string that did not parse at
    all has no timestamp to collide with and no counter. A
    string that parsed as written ends in its own digits (``%H``, ``%S``,
    ``%Y%m%d`` under a prefix ending in ``_``), and reading those as a counter
    made a bare name sort NEWER than its ``_1``, ``_2`` siblings on a timestamp
    tie: the last snapshot created was the one retention deleted. Measured
    with ``home_`` + ``%Y%m%d`` (counter 20260923 vs 1 and 2) and with
    ``%Y%m%d_%H`` under a 15-minute timer (counter 14 vs 1, 2, 3).
    """
    if time_obj is None or parsed_as_written:
        return 0
    return _name_ordinal(time_string)


@functools.total_ordering
class Snapshot:
    """A snapshot whose identity is its NAME, observed once and never recomputed.

    A listing constructs this with the on-disk name it OBSERVED; the creation
    path renders the name exactly once, in ``__init__``, from the endpoint's
    configured timestamp_format. Either way ``get_name()``/``get_path()``
    always resolve to the entry the snapshot came from -- prune deletes and
    lock keys go through them, so a name that parses but does not re-render
    identically (strptime accepts single-digit fields the format would pad)
    must never be rebuilt from its timestamp. ``time_obj`` is a derived
    attribute for ordering and retention math, not a source of the name.
    """

    def __init__(
        self,
        location: str | Path,
        prefix: str,
        endpoint: Any,
        time_obj: time.struct_time | None = None,
        name: str | None = None,
    ) -> None:
        self.location = Path(location)
        self.prefix = prefix
        self.endpoint = endpoint
        if time_obj is None and name is None:
            # The creation path defaults to "now". localtime() directly, NOT
            # str_to_date(): that round-trips through DATE_FORMAT, and strptime
            # returns tm_gmtoff=None / tm_isdst=-1, so a snapshot created under
            # a timestamp_format containing %z was named without its offset and
            # the tool could then not resolve its own path. The round trip's
            # stated purpose was to drop sub-second precision, which
            # struct_time cannot hold in the first place.
            #
            # A listing that passes an observed NAME passes the time it derived
            # from that name -- or None when the name yields none. "Now" is
            # never invented for an observed snapshot: a fictitious age would
            # feed ordering and retention a fact the filesystem does not hold.
            time_obj = time.localtime()
        self.time_obj = time_obj
        if name is None:
            # The creation path: render the name ONCE, here, under the
            # endpoint's configured timestamp_format. From this point the name
            # is a fact about the snapshot, never a function of its attributes;
            # every listing passes the observed on-disk string instead.
            name = prefix + date_to_str(
                time_obj, fmt=_endpoint_timestamp_format(endpoint)
            )
        self.name = name
        # Set by listings: True when this name would have been INVISIBLE to
        # releases that required a plain timestamp parse -- a trailing _N, or
        # no derivable timestamp at all. The listing announces such snapshots
        # and prune marks them, because the first run that can see one is also
        # the first run that could delete it.
        self.newly_visible = False
        self.locks: set = set()
        self.parent_locks: set = set()
        # btrfs subvolume identity, populated best-effort at enumeration.
        # ``uuid`` is this snapshot's own UUID; ``received_uuid`` is set on a subvolume
        # produced by ``btrfs receive`` and equals the source subvolume's UUID -- the
        # correspondence btrfs incremental send/receive actually uses. Empty when it
        # could not be read (non-root, non-btrfs, older btrfs-progs). NOT part
        # of identity: __eq__ is name-based, __lt__ time-then-name.
        self.uuid = ""
        self.received_uuid = ""

    @property
    def stream_uuid(self) -> str:
        """The uuid a ``btrfs send`` of this subvolume carries: ``received_uuid``
        when set, else its own ``uuid``.

        ``btrfs send`` emits a subvolume's received_uuid in place of its uuid
        when it has one, and ``btrfs receive`` records whatever the stream
        carried as the new copy's received_uuid. Identity therefore propagates
        along a whole chain of send/receive: a copy of a copy of O still has
        received_uuid == O.uuid, not the uuid of the copy it was sent from.
        This is the value every correspondence comparison uses (a candidate
        corresponds when ``candidate.received_uuid == source.stream_uuid``);
        comparing against ``uuid`` alone matched only the first hop. Empty
        when identity could not be read, which callers treat as "unknown",
        never as a match.
        """
        return self.received_uuid or self.uuid

    def __eq__(self, other: object) -> bool:
        # Identity is the NAME -- the one fact a comparison shares with the
        # filesystem. Duck-typed via get_name(), mirroring RawSnapshot.__eq__,
        # so a raw backup equals the btrfs snapshot it came from. Two snapshots
        # sharing a timestamp but not a name (a trailing _N, a foreign spelling)
        # are DIFFERENT snapshots and no longer collide in presence checks,
        # dedup, or lock keys. NotImplemented, not AttributeError, for anything
        # without get_name(): Python then falls back to identity, so
        # `snapshot == None` is False rather than a crash -- the documented
        # contract every caller assumes.
        other_get_name = getattr(other, "get_name", None)
        if other_get_name is None:
            return NotImplemented
        return self.name == other_get_name()

    def __lt__(self, other: "Snapshot") -> bool:
        if self.prefix != other.prefix:
            msg = f"prefixes don't match: {self.prefix} vs {other.prefix}"
            raise NotImplementedError(
                msg,
            )
        other_time = getattr(other, "time_obj", None)
        if self.time_obj is not None and other_time is not None:
            if self.time_obj != other_time:
                return self.time_obj < other_time
        elif (self.time_obj is None) != (other_time is None):
            # A snapshot with no derivable time sorts AFTER every timestamped
            # one. Unknown age is never treated as old: "oldest" is where
            # count-based deletion slices from, and a decision that needs age
            # must partition these out explicitly rather than rely on order.
            return other_time is None
        # Same timestamp: break the tie so ordering is total and deterministic
        # -- find_parent must never pick one of two same-second snapshots
        # arbitrarily. A trailing _N (btrbk's collision counter) orders
        # numerically, so X_2 precedes X_10; any other difference falls back
        # to the name string. Ordering metadata only -- the counter is derived
        # from the name, never stored on the snapshot, and only a name that did
        # not parse as written carries one (``collision_counter``).
        self_name = self.get_name()
        other_name = other.get_name()
        return (self.collision_counter(), self_name) < (
            other.collision_counter(),
            other_name,
        )

    def collision_counter(self) -> int:
        """The ``_N`` this snapshot's name carries beyond its timestamp, else 0.

        Derived from the name the way the listing dates it: the part after
        the prefix, under the endpoint's ``timestamp_format`` and the default,
        as written first and then with one trailing ``_N`` removed. Only a
        name that parsed the second way carries a counter.
        """
        time_string = self.name[len(self.prefix) :] if self.prefix else self.name
        config = getattr(self.endpoint, "config", None)
        fmt = config.get("timestamp_format") if isinstance(config, dict) else None
        time_obj, as_written = derive_snapshot_time(time_string, fmt)
        return collision_counter(time_string, time_obj, as_written)

    def __repr__(self) -> str:
        return self.get_name()

    def get_name(self) -> str:
        """Return the snapshot's name: observed at listing, or rendered once
        at creation. Never recomputed -- prune deletes by the path built from
        this, so it must be the string the filesystem actually holds."""
        return self.name

    def get_path(self) -> Path:
        """Return full path to a snapshot."""
        return self.location / self.get_name()

    def find_parent(self, present_snapshots: list["Snapshot"]) -> "Snapshot | None":
        """Returns object from ``present_snapshot`` most suitable for being
        used as a parent for transferring this one or ``None``,
        if none found.
        """
        if self in present_snapshots:
            # snapshot already transferred (name identity -- works whether or
            # not either side carries a timestamp)
            return None
        if self.time_obj is None:
            # No derivable time means no honest claim about which present
            # snapshot is older: no parent, full send -- which always works.
            logger.debug(
                "find_parent(%s): the name yields no timestamp; "
                "sending in full rather than guessing at a parent.",
                self.get_name(),
            )
            return None
        candidates = [
            p for p in present_snapshots if getattr(p, "time_obj", None) is not None
        ]
        if len(candidates) != len(present_snapshots):
            logger.debug(
                "find_parent(%s): ignoring %d present snapshot(s) with no "
                "derivable timestamp as parent candidates.",
                self.get_name(),
                len(present_snapshots) - len(candidates),
            )
        for present_snapshot in reversed(candidates):
            if present_snapshot < self:
                return present_snapshot
        # no snapshot older than snapshot is present ...
        if candidates:
            # ... hence we choose the oldest one present as parent
            return candidates[0]

        return None


def _listed_uuid(value: str) -> str:
    """A uuid as ``btrfs`` printed it, or "" for one that is not set.

    btrfs-progs prints an unset uuid as ``-``; the field itself is sixteen zero
    bytes, so an all-zero uuid is unset too and never names a subvolume.
    """
    return value if value.strip("0-") else ""


def parse_subvolume_list(output: str) -> list[dict[str, str]]:
    """Parse ``btrfs subvolume list`` output into per-subvolume identity.

    Returns a list of dicts ``{'name', 'uuid', 'received_uuid', 'parent_uuid',
    'path'}``; a uuid the command was not asked for (``-u``, ``-R``, ``-q``) or that is
    not set (``-``, or all zeros) is an empty string. Parsed token-wise (locating the
    ``uuid`` / ``received_uuid`` / ``parent_uuid`` / ``path`` markers) rather than by
    fixed column position, so it tolerates btrfs-progs version differences in column
    ordering and spacing. ``name`` is the final path component (the on-disk snapshot
    name). Unparseable lines are skipped.
    """
    entries = []
    for line in output.splitlines():
        tokens = line.split()
        if not tokens:
            continue
        uuid = received_uuid = parent_uuid = path = ""
        i = 0
        while i < len(tokens):
            tok = tokens[i]
            if tok == "uuid" and i + 1 < len(tokens):
                uuid = tokens[i + 1]
                i += 2
                continue
            if tok == "received_uuid" and i + 1 < len(tokens):
                received_uuid = tokens[i + 1]
                i += 2
                continue
            if tok == "parent_uuid" and i + 1 < len(tokens):
                parent_uuid = tokens[i + 1]
                i += 2
                continue
            if tok == "path" and i + 1 < len(tokens):
                # ``path`` is always the terminal field of a ``btrfs subvolume list`` line,
                # so the remainder is the path (which may legitimately contain spaces). Any
                # uuid/received_uuid always precede it and have already been captured.
                path = " ".join(tokens[i + 1 :])
                break
            i += 1
        if not path:
            continue
        entries.append(
            {
                "name": path.rsplit("/", 1)[-1],
                "uuid": _listed_uuid(uuid),
                "received_uuid": _listed_uuid(received_uuid),
                "parent_uuid": _listed_uuid(parent_uuid),
                "path": path,
            }
        )
    return entries


def parse_subvolume_show(output: str) -> dict[str, str]:
    """Parse ``btrfs subvolume show <path>`` output for a subvolume's identity.

    Returns ``{'uuid': ..., 'received_uuid': ...}`` (empty strings when a field is unset
    ``-`` or absent). ``Received UUID`` is matched exactly so it is never confused with the
    plain ``UUID`` line, and ``Parent UUID`` is ignored. Unlike ``subvolume list``, ``show``
    targets one exact path, so the identity is unambiguous even when the subvolume lives
    under a mounted (non-filesystem-root) subvolume."""
    uuid = received_uuid = ""
    for line in output.splitlines():
        stripped = line.strip()
        if stripped.startswith("Received UUID:"):
            v = stripped.split(":", 1)[1].strip()
            received_uuid = "" if v == "-" else v
        elif stripped.startswith("UUID:"):
            v = stripped.split(":", 1)[1].strip()
            uuid = "" if v == "-" else v
    return {"uuid": uuid, "received_uuid": received_uuid}


def exec_subprocess(
    command: list[str], method: str = "check_output", **kwargs: Any
) -> Any:
    """Executes ``getattr(subprocess, method)(cmd, **kwargs)`` and takes
    care of proper logging and error handling. ``AbortError`` is raised
    in case of a ``subprocess.CalledProcessError``.
    """
    logger.debug("Executing: %s", command)
    m = getattr(subprocess, method)

    # Ensure environment is set up correctly
    if "env" not in kwargs:
        kwargs["env"] = os.environ.copy()

    # Ensure all command arguments are strings
    command = [str(arg) for arg in command]

    try:
        result = m(command, **kwargs)
        if method == "Popen":
            # A process left running for the caller -- the local endpoint's
            # `btrfs send` or `btrfs receive` -- belongs to the caller's
            # process scope, which stops it before the caller's locks are
            # released if the caller fails (see btrfs_backup_ng.lifecycle).
            from .lifecycle import track

            track(result)
        return result
    except FileNotFoundError as e:
        # Handle case where command is not found
        logger.error("Command not found: %s", command[0])
        logger.error("PATH: %s", kwargs["env"].get("PATH", "Not set"))
        logger.error("Working directory: %s", os.getcwd())

        # Try to locate the command in the system path
        if command and "/" not in command[0]:
            logger.info("Attempting to find command '%s' in PATH", command[0])
            try:
                # Try to find the executable in PATH with 'which' command
                which_result = subprocess.run(
                    ["which", command[0]], capture_output=True, text=True, check=False
                )
                if which_result.returncode == 0:
                    full_path = which_result.stdout.strip()
                    logger.info("Found command at: %s", full_path)
                    # Replace command with full path and retry
                    command[0] = full_path
                    logger.info("Retrying with full path: %s", command)
                    result = m(command, **kwargs)
                    if method == "Popen":
                        from .lifecycle import track

                        track(result)
                    return result
                else:
                    logger.error("Command '%s' not found in PATH", command[0])
            except Exception as find_e:
                logger.error("Error finding command: %s", find_e)

        # If all else fails, raise the original error
        logger.error("Cannot execute command: %s", e)
        raise AbortError(f"Command not found: {command[0]}") from e
    except subprocess.CalledProcessError as e:
        logger.error("Error on command: %s\nCaught: %s", command, e)
        # Give the AbortError a real message. A bare ``raise AbortError from e`` left
        # it empty, so callers logged garbled lines like "Failed to create snapshot: "
        # with no reason. Include the command's exit status and its stderr when it was
        # captured so the failure is self-explanatory.
        stderr = e.stderr
        if isinstance(stderr, bytes):
            stderr = stderr.decode("utf-8", "replace")
        detail = (stderr or "").strip()
        cmd_name = str(command[0]) if command else "command"
        if detail:
            raise AbortError(
                f"{cmd_name} failed (exit {e.returncode}): {detail}"
            ) from e
        raise AbortError(f"{cmd_name} failed with exit status {e.returncode}") from e
    except Exception as e:
        logger.error("Unexpected error executing command: %s\nError: %s", command, e)
        raise AbortError(f"Error executing {command[0]}: {e}") from e


def log_heading(caption: str) -> str:
    """Formatted heading for logging output sections."""
    return f"{f'--[ {caption} ]':-<50}"


#: A host this project will hand to ssh. Deliberately narrower than DNS: an
#: allow-list of what a hostname, IPv4 literal or bracketed IPv6 literal may
#: contain, with an optional user, because everything outside it is either
#: meaningless to ssh or dangerous.
_SSH_HOST_RE = re.compile(
    r"^(?:[A-Za-z0-9_][A-Za-z0-9_.\-]*@)?"
    r"(?:\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9](?:[A-Za-z0-9.\-]*[A-Za-z0-9])?)$"
)


# TOML basic strings must escape the backslash, the double quote, and every C0
# control character plus DEL (TOML 1.0, "Basic strings"). Tab is legal raw but is
# escaped here too, so the output is readable.
_TOML_SIMPLE_ESCAPES = {
    "\\": "\\\\",
    '"': '\\"',
    "\b": "\\b",
    "\t": "\\t",
    "\n": "\\n",
    "\f": "\\f",
    "\r": "\\r",
}


def toml_str(value: str) -> str:
    """Return ``value`` as a quoted, escaped TOML basic string.

    THE canonical way this project turns a Python string into TOML. Config
    generators interpolated values straight into ``f'key = "{value}"'``, which
    fails two ways on a path a user can legitimately have. A double quote ends
    the string early and the file will not parse -- loud, at least. A backslash
    is worse: ``/mnt/a\\backup`` emits ``"/mnt/a\\backup"``, TOML reads ``\\b`` as
    a backspace, and the config loads CLEANLY pointing at ``/mnt/a\\x08ackup``.
    A backup tool then snapshots and prunes a directory the operator never named.

    Escaping every character TOML requires makes the round trip lossless, so a
    generated config means what the source it was converted from meant.
    """
    out: list[str] = []
    for char in str(value):
        escape = _TOML_SIMPLE_ESCAPES.get(char)
        if escape is not None:
            out.append(escape)
        elif char < " " or char == "\x7f":
            out.append(f"\\u{ord(char):04X}")
        else:
            out.append(char)
    return '"' + "".join(out) + '"'


_TOML_BARE_KEY = re.compile(r"[A-Za-z0-9_-]+")


def toml_key(key: str) -> str:
    """A TOML key: bare when TOML allows it, a quoted basic string otherwise."""
    return key if _TOML_BARE_KEY.fullmatch(key) else toml_str(key)


def toml_value(value: Any) -> str:
    """One TOML value: a string (through ``toml_str``), a boolean, an integer,
    a float, or an array of those. Anything else raises ``TypeError`` rather
    than being written as something the loader would read differently."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise TypeError(f"not a finite TOML float: {value!r}")
        return repr(value)
    if isinstance(value, str):
        return toml_str(value)
    if isinstance(value, list) and not any(isinstance(v, dict) for v in value):
        return "[" + ", ".join(toml_value(v) for v in value) + "]"
    raise TypeError(f"cannot write {type(value).__name__} as a TOML value: {value!r}")


def dump_toml(data: dict, header: str = "") -> str:
    """Write a parsed TOML document back out, losslessly for what the loader reads.

    ``tomllib.loads(dump_toml(d)) == d`` for every document made of tables,
    arrays of tables, strings, booleans, integers, finite floats and arrays of
    those -- the shapes a configuration here uses. Within each table the
    key/value pairs come first, then its sub-tables, then its arrays of tables,
    which is the order TOML requires for them to belong to the table above
    them. Comments are not part of the parsed data and are not reproduced;
    ``header`` is written first, verbatim.
    """
    lines: list[str] = header.splitlines() if header else []

    def is_table_array(value: Any) -> bool:
        return (
            isinstance(value, list)
            and bool(value)
            and all(isinstance(v, dict) for v in value)
        )

    def emit(path: str, table: dict) -> None:
        for key, value in table.items():
            if not isinstance(value, dict) and not is_table_array(value):
                lines.append(f"{toml_key(key)} = {toml_value(value)}")
        for key, value in table.items():
            if isinstance(value, dict):
                name = f"{path}{toml_key(key)}"
                lines.extend(["", f"[{name}]"])
                emit(f"{name}.", value)
        for key, value in table.items():
            if is_table_array(value):
                name = f"{path}{toml_key(key)}"
                for item in value:
                    lines.extend(["", f"[[{name}]]"])
                    emit(f"{name}.", item)

    emit("", data)
    return "\n".join(lines).lstrip("\n") + "\n"


def validated_ssh_host(host: str, *, username: str | None = None) -> str:
    """Return ``host`` (or ``user@host``) after checking ssh can be given it.

    The host reached two kinds of harm unvalidated:

    * **The shell.** ``_do_shell_pipeline_transfer`` joins its ssh arguments into
      ONE string and runs it with ``shell=True``, quoting the ControlPath and the
      remote command but not the host -- so a host containing ``;`` ran a command
      on the machine doing the backup, which is running ``btrfs send``, typically
      as root.
    * **ssh's own option parser.** A host beginning with ``-`` is read as an
      option however it is quoted, so ``-oProxyCommand=...`` runs a command even
      on the argv paths, where no shell is involved.

    Validated once, where the endpoint is built, so every present and future call
    site is covered. A check at the config-import boundary alone would leave a
    hand-written config, a wizard entry and the direct CLI forms unprotected.
    """
    candidate = f"{username}@{host}" if username else host
    if not host or not _SSH_HOST_RE.fullmatch(candidate):
        raise ValueError(
            f"{candidate!r} is not a usable ssh host: expected [user@]host where "
            f"host is a hostname, an IPv4 address, or a bracketed IPv6 address"
        )
    return candidate


def date_to_str(
    timestamp: time.struct_time | None = None, fmt: str | None = None
) -> str:
    """Convert date format to string.

    ``%z`` is rendered here rather than by ``time.strftime``, which takes the
    offset from ``tm_zone`` -- a field ``time.strptime`` leaves as None. So a
    name that CARRIED an offset lost it on re-render: parsing
    ``20260919T011855-0400`` gives ``tm_gmtoff=-14400`` but ``tm_zone=None``,
    and strftime returned ``20260919T011855``. Since ``Snapshot.get_name()``
    regenerates the on-disk name through here and ``get_path()`` builds a path
    from it, every caller that resolves a path from a Snapshot -- delete, lock,
    send, verify -- was pointed at a name that does not exist. Reachable from a
    shipped feature: ``config import`` emits ``%Y%m%dT%H%M%S%z`` for btrbk's
    ``long-iso``.

    ``%Z`` (the zone NAME) is deliberately left to strftime: it has no
    equivalent in ``tm_gmtoff`` and inventing one would be worse than omitting
    it.
    """
    if timestamp is None:
        timestamp = time.localtime()
    if fmt is None:
        fmt = DATE_FORMAT
    offset = getattr(timestamp, "tm_gmtoff", None)
    if "%z" in fmt and offset is not None:
        try:
            aware = datetime(*timestamp[:6], tzinfo=timezone(timedelta(seconds=offset)))
        except (ValueError, TypeError, OverflowError):
            # datetime rejects a leap second (tm_sec == 60) where strftime
            # accepts it. Naming a snapshot is too central to fail over
            # rendering an offset, so fall back rather than refuse to name it.
            # A struct_time malformed beyond that is NOT rescued here -- the
            # fallback rejects it too (measured) -- but the stdlib does not
            # produce one.
            return time.strftime(fmt, timestamp)
        return aware.strftime(fmt)
    return time.strftime(fmt, timestamp)


def str_to_date(
    time_string: str | None = None, fmt: str | None = None
) -> time.struct_time:
    """Convert date string to date object."""
    if time_string is None:
        # we don't simply return time.localtime() because this would have
        # a higher precision than the result converted from string
        time_string = date_to_str()
    if fmt is None:
        fmt = DATE_FORMAT
    return time.strptime(time_string, fmt)


def parse_snapshot_time(
    time_string: str, preferred_fmt: str | None = None
) -> tuple[time.struct_time, str]:
    """Parse a snapshot timestamp into a ``(time_obj, matched_fmt)`` pair.

    ``preferred_fmt`` (a configured ``timestamp_format``) is tried first when
    given, then the built-in ``DATE_FORMAT`` is tried as a fallback so snapshots
    created under a previous format stay readable after the format changes.
    ``matched_fmt`` is the format that actually parsed the string. Nothing may
    regenerate a name from it -- names are observed and remembered
    (``Snapshot.name``) -- but a caller can still use it to report WHICH format
    matched. Raises ``ValueError`` if no candidate format matches.
    """
    formats = []
    if preferred_fmt:
        formats.append(preferred_fmt)
    if DATE_FORMAT not in formats:
        formats.append(DATE_FORMAT)
    last_error = None
    for fmt in formats:
        try:
            return time.strptime(time_string, fmt), fmt
        except ValueError as e:
            last_error = e
    raise last_error or ValueError(f"unparseable snapshot timestamp: {time_string!r}")


def derive_snapshot_time(
    time_string: str, preferred_fmt: str | None = None
) -> tuple[time.struct_time | None, bool]:
    """Best-effort timestamp DERIVATION from an observed name's timestamp part.

    Returns ``(time_obj, parsed_as_written)``. ``time_obj`` is None when no
    timestamp can be derived -- never an exception, because under the
    remembered-name contract an unparseable name is a fact about a snapshot,
    not an error. ``parsed_as_written`` is True only when the string parsed
    without help; False means the snapshot was invisible to releases that
    required a plain parse (callers mark it ``newly_visible``).

    The string is tried AS WRITTEN first (``parse_snapshot_time``: the
    configured format, then the default), and only then with one trailing
    ``_N`` stripped -- btrbk's collision counter, which it appends whenever a
    timestamp recurs under a coarse format (its daily ``short`` format plus an
    hourly schedule makes such names the norm, not the exception). With
    today's two candidate formats the two orderings agree on every input
    (measured; a stripped base can only match a date-only format, which can
    only arrive as ``preferred_fmt``, in which case the full string does not
    parse either) -- the as-written-first order is kept because it FAILS SAFE
    if a date-only candidate is ever added: ``20260904_120000`` must stay
    noon-with-no-ordinal, never midnight-with-ordinal-120000.
    """
    try:
        time_obj, _ = parse_snapshot_time(time_string, preferred_fmt)
        return time_obj, True
    except ValueError:
        pass
    match = _TRAILING_ORDINAL_RE.search(time_string)
    if match:
        try:
            time_obj, _ = parse_snapshot_time(
                time_string[: match.start()], preferred_fmt
            )
            return time_obj, False
        except ValueError:
            pass
    return None, False


def infer_snapshot_prefix(name: str, preferred_fmt: str | None = None) -> str | None:
    """Return the snapshot prefix ``name`` would need to parse, or None.

    A snapshot name is ``<prefix><timestamp>``, and every listing filters on the
    prefix then requires the remainder to parse as a timestamp. When an operator
    supplies the wrong prefix -- or none -- every real snapshot is silently
    discarded and the location reports as empty. Recovering the prefix from the
    names actually present turns that dead end into an instruction.

    Splits are tried left to right, so the FIRST match is the one with the
    longest timestamp, which is the intended reading: ``home-20260818-021031``
    yields ``home-`` rather than a longer prefix and a shorter, coincidental
    timestamp. Returns None when no split parses under any candidate format.
    """
    for i in range(len(name) + 1):
        try:
            parse_snapshot_time(name[i:], preferred_fmt)
        except (ValueError, TypeError):
            continue
        return name[:i]
    return None


def indistinguishable_period(fmt: str) -> str | None:
    """Return the widest period within which ``fmt`` renders identical names, or None.

    Decides which diagnosis a snapshot-name collision gets. Under a
    seconds-resolving format a collision means two requests in the same second
    (or the repeated hour of a daylight-saving fall-back), and "wait a second
    and retry" is real advice. Under a coarser format the format itself cannot
    name a second snapshot within its period, and that advice cannot work --
    the previous message gave it anyway, so a user with
    ``timestamp_format = "%Y%m%d"`` got one snapshot per day and a misdiagnosis
    on every later run.

    The format is probed with real instants rather than inspected as a string:
    two moments are rendered and compared, so every strftime directive -- and
    any literal text -- is judged by what it actually produces. Probes render
    with ``time.gmtime`` on a fixed epoch, so the verdict cannot depend on the
    machine's timezone or clock. The base instant sits mid-period (12:30:30 on
    January 15th): a probe step from a boundary would roll the next field over
    and misread the resolution (from 12:30:59, one second later is 12:31:00,
    which a minute-coarse format renders differently -- it would look
    seconds-fine).

    Returns ``None`` when instants one second apart render differently (the
    format resolves seconds); otherwise ``"minute"``, ``"hour"`` or ``"day"``
    -- the period whose instants all share one rendering, named by the first
    probe step that renders differently -- or ``"more than a day"`` when even
    day-apart instants share a name.
    """
    base = 979561830  # 2001-01-15T12:30:30Z
    reference = time.strftime(fmt, time.gmtime(base))
    for period, step in (
        ("second", 1),
        ("minute", 60),
        ("hour", 3600),
        ("day", 86400),
    ):
        if time.strftime(fmt, time.gmtime(base + step)) != reference:
            return None if period == "second" else period
    return "more than a day"


def unescape_mount_field(field: str) -> str:
    """Decode the octal escapes the kernel writes into ``/proc/mounts``.

    Every path field there is escaped: space becomes ``\\040``, tab ``\\011``,
    newline ``\\012`` and backslash ``\\134``. Comparing an undecoded field
    against a real path therefore fails for any mount point containing one of
    them -- and on a systemd desktop that is the norm rather than an edge case.
    udisks2 mounts removable drives at ``/run/media/<user>/<Volume Label>``, and
    volume labels routinely contain spaces, so the single most common external
    drive layout could not be matched at all.

    Only well-formed three-digit octal escapes are decoded; anything else is left
    alone, so a literal backslash in a name survives unharmed.
    """
    if "\\" not in field:
        return field
    out: list[str] = []
    i = 0
    while i < len(field):
        if field[i] == "\\" and len(field) - i >= 4:
            digits = field[i + 1 : i + 4]
            if len(digits) == 3 and all(c in "01234567" for c in digits):
                out.append(chr(int(digits, 8)))
                i += 4
                continue
        out.append(field[i])
        i += 1
    return "".join(out)


def iter_mounts(mounts_file: str | None = None) -> Iterator[tuple[str, str, str]]:
    """Yield ``(device, mount_point, fs_type)`` for each mount, paths DECODED.

    THE single reader of the mount table. Four separate parsers used to split the
    line by hand and compare the raw field, so every one of them was blind to a
    mount point containing a space -- including ``is_btrfs``, which would report
    a btrfs drive as not-btrfs purely because of its volume label.
    """
    path = mounts_file or MOUNTS_FILE
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            parts = line.split(" ")
            if len(parts) < 3:
                continue
            yield (
                unescape_mount_field(parts[0]),
                unescape_mount_field(parts[1]),
                parts[2],
            )


def mount_holding(path: str | Path) -> tuple[str, str, str] | None:
    """``(device, mount_point, fs_type)`` of the mount whose tree holds ``path``:
    the longest mount point that is the path or an ancestor of it, or None
    when the mount table names none (a path outside every mount). Of several
    mounts on one mount point the last one hides the others, as btrfs hides the
    autofs that mounted it."""
    path = Path(path).resolve()
    best: tuple[str, str, str] | None = None
    for device, mount_point, fs_type in iter_mounts():
        prefix = Path(mount_point)
        if path == prefix or path.is_relative_to(prefix):
            if best is None or len(mount_point) >= len(best[1]):
                best = (device, mount_point, fs_type)
    logger.debug("Mount holding %s: %s", path, best)
    return best


def is_btrfs(path: str | Path) -> bool:
    """Checks whether path is inside a btrfs file system."""
    mount = mount_holding(path)
    return mount is not None and mount[2] == "btrfs"


#: Where the kernel lists each mounted btrfs filesystem by its UUID, with a
#: ``devices/`` entry per member device; readable by anyone.
SYSFS_BTRFS = Path("/sys/fs/btrfs")
#: Where udev names every filesystem by UUID.
DISK_BY_UUID = Path("/dev/disk/by-uuid")


def filesystem_identity(device: str) -> str:
    """What identifies the filesystem on ``device``, as the mount table names it.

    A mounted btrfs is known by the UUID under ``SYSFS_BTRFS`` that lists the
    device among its members, so a multi-device filesystem mounted through
    any of them is one filesystem; any other filesystem by the UUID
    ``DISK_BY_UUID`` links to the device; and failing both, by the device.
    """
    target = os.path.realpath(device)
    name = Path(target).name
    try:
        for fs in SYSFS_BTRFS.iterdir():
            if (fs / "devices" / name).exists():
                return f"btrfs:{fs.name}"
    except OSError:
        pass
    try:
        for link in DISK_BY_UUID.iterdir():
            try:
                if os.path.realpath(link) == target:
                    return f"UUID={link.name}"
            except OSError:
                continue
    except OSError:
        pass
    return device


#: The root directory of every btrfs subvolume has this inode number, and no
#: other directory on btrfs does; reading it needs no privilege.
SUBVOLUME_ROOT_INODE = 256


def is_subvolume(path: str | Path) -> bool:
    """Checks whether the given path is a btrfs subvolume.

    Args:
        path: Path to check

    Returns:
        True if path is a btrfs subvolume, False otherwise
    """
    path = Path(path).resolve()
    if not path.exists():
        return False
    if not is_btrfs(path):
        return False
    logger.debug("Checking for btrfs subvolume: %s", path)
    st = path.stat()
    result = st.st_ino == SUBVOLUME_ROOT_INODE
    logger.debug("  -> Inode is %d, result is %r", st.st_ino, result)
    return result


#: A snapshot does not contain the subvolumes nested in its source. It has an
#: empty directory with this inode number in the place of each, and no other
#: directory on btrfs has that number.
SUBVOLUME_PLACEHOLDER_INODE = 2


def is_placeholder(path: str | Path) -> bool:
    """Whether ``path`` is the empty directory that a snapshot has where a
    subvolume was nested in its source. Never through a link."""
    try:
        st = os.lstat(path)
    except OSError:
        return False
    return (
        stat_module.S_ISDIR(st.st_mode)
        and st.st_ino == SUBVOLUME_PLACEHOLDER_INODE
        and is_btrfs(path)
    )


@dataclass(frozen=True)
class SubvolumeInfo:
    """What btrfs records about one subvolume. A uuid that is not set is ""."""

    uuid: str
    parent_uuid: str
    received_uuid: str
    read_only: bool
    #: Its number on this filesystem, never used again for another.
    tree_id: int = 0

    @property
    def stream_uuid(self) -> str:
        """The uuid a ``btrfs send`` of it carries, and a receive records."""
        return self.received_uuid or self.uuid


#: ``struct btrfs_ioctl_get_subvol_info_args`` up to ``received_uuid``, and its
#: whole size: treeid, name, parent_id, dirid, generation, flags, three uuids.
_SUBVOL_INFO = struct.Struct("=Q256sQQQQ16s16s16s")
_SUBVOL_INFO_SIZE = 504
_ROOT_READ_ONLY = 1


def btrfs_ioctl_number(
    number: int, size: int, *, read: bool = False, magic: int = 0x94
) -> int:
    """The request number of btrfs ioctl ``number``, which reads or writes
    ``size`` bytes. The direction bits differ by architecture. ``magic`` is
    btrfs's own letter, or that of the calls all filesystems share."""
    if platform.machine().startswith(("ppc", "mips", "sparc", "alpha")):
        direction = 2 << 29 if read else 4 << 29
    else:
        direction = 2 << 30 if read else 1 << 30
    return direction | size << 16 | magic << 8 | number


def subvolume_info(path: str | Path) -> SubvolumeInfo | None:
    """The identity of the subvolume rooted at ``path``; None when ``path`` is a
    directory inside a subvolume, or not on btrfs at all. Follows a symbolic
    link; ``subvolume_info_at`` is for where one must not be."""
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        return subvolume_info_at(fd)
    finally:
        os.close(fd)


def subvolume_info_at(fd: int) -> SubvolumeInfo | None:
    """``subvolume_info`` of an open directory.

    Asked of the kernel (``BTRFS_IOC_GET_SUBVOL_INFO``, 4.18 and later), not of
    ``btrfs subvolume show``: it needs no privilege beyond opening the
    directory, so a backup that does not run as root can check it too. The
    kernel also says whether this is btrfs, which the mount table only says of
    a path. Raises ``OSError`` when the question could not be asked.
    """
    if os.fstat(fd).st_ino != SUBVOLUME_ROOT_INODE:
        return None
    raw = bytearray(_SUBVOL_INFO_SIZE)
    try:
        fcntl.ioctl(fd, btrfs_ioctl_number(60, _SUBVOL_INFO_SIZE, read=True), raw)
    except OSError as e:
        if e.errno == errno.ENOTTY and not is_btrfs(f"/proc/self/fd/{fd}"):
            return None
        raise
    tree_id, *_, flags, own, parent, received = _SUBVOL_INFO.unpack_from(raw)
    return SubvolumeInfo(
        uuid=_uuid_text(own),
        parent_uuid=_uuid_text(parent),
        received_uuid=_uuid_text(received),
        read_only=bool(flags & _ROOT_READ_ONLY),
        tree_id=tree_id,
    )


def _uuid_text(raw: bytes) -> str:
    return str(uuid_module.UUID(bytes=raw)) if any(raw) else ""


def snapshot_dir_mismatch(
    directory: str | Path, base: str | Path | None = None, subvolume: str | None = None
) -> str | None:
    """Why ``directory``, where a volume's snapshots go, is not the place the
    configuration means, or None. ``base`` is an absolute snapshot_dir as it is
    configured, above ``directory``.

    A mount point is there whether or not anything is mounted on it. A btrfs
    snapshot only has to share a filesystem with its source, so snapshots
    written to the bare directory succeed, on the wrong subvolume, and every
    earlier snapshot appears to be gone: the next backup is a full one.

    With ``subvolume``, the uuid given as ``snapshot_dir_subvolume``, ``base``
    must be the root of that very subvolume. Being the root of SOME subvolume is
    not enough: another one may be mounted there, and the mount point can be a
    subvolume itself. Apart from that, the one thing that can be known is asked:
    whether fstab mounts something at or above ``directory`` that is not mounted
    now. That holds for a relative snapshot_dir too, and for the volume's own
    directory below an absolute one: either can be a mount point.
    """
    if base is not None and subvolume:
        problem = _wrong_subvolume(base, subvolume)
        if problem is not None:
            return problem
    missing = _unmounted_fstab_mount_point(directory)
    if missing is None or (
        # What the uuid has settled: the right subvolume is there, however it
        # came to be mounted.
        base is not None and subvolume and Path(base).resolve().is_relative_to(missing)
    ):
        return None
    return (
        f"snapshot_dir {directory} is on {missing}, which /etc/fstab mounts and "
        "which is not mounted now. Snapshots would be written to the directory "
        f"underneath it. Mount it: mount {shlex.quote(missing)}"
    )


def _wrong_subvolume(base: str | Path, subvolume: str) -> str | None:
    line = "snapshot_dir_subvolume = "
    try:
        info = subvolume_info(base)
    except OSError as e:
        return (
            f"snapshot_dir {base} could not be checked against {line}"
            f'"{subvolume}": {e.strerror or e}. Snapshots are only written '
            "where the check passes."
        )
    if info is None:
        return (
            f"snapshot_dir {base} is a plain directory, not the subvolume "
            f"{subvolume} that snapshot_dir_subvolume names. It is most likely "
            f"not mounted: mount it (mount {shlex.quote(str(base))}, if it is "
            "in /etc/fstab)."
        )
    if info.uuid != subvolume:
        return (
            f"snapshot_dir {base} is subvolume {info.uuid}, and the "
            f"configuration expects {subvolume}. Another subvolume is mounted "
            "there, or the right one is not mounted. Mount the right one; if "
            "the subvolume was replaced on purpose, change the line to: "
            f'{line}"{info.uuid}"'
        )
    return None


#: The fstab types whose mount points are resolved. A snapshot_dir is on btrfs,
#: and looking at a mount point of a network filesystem can hang.
_RESOLVED_FSTAB_TYPES = frozenset({"btrfs", "auto", "none"})


def _unmounted_fstab_mount_point(path: str | Path) -> str | None:
    """The deepest fstab mount point at or above ``path`` with nothing mounted
    on it, or None. An fstab that cannot be read names none."""
    resolved = Path(path).resolve()
    deepest: Path | None = None
    try:
        with open(FSTAB_FILE, encoding="utf-8", errors="surrogateescape") as handle:
            for line in handle:
                fields = line.split()
                if len(fields) < 3 or fields[0].startswith("#"):
                    continue
                if not fields[1].startswith("/"):
                    continue
                point = Path(os.path.normpath(unescape_mount_field(fields[1])))
                if fields[2] in _RESOLVED_FSTAB_TYPES:
                    point = point.resolve()
                if resolved == point or resolved.is_relative_to(point):
                    if deepest is None or len(point.parts) > len(deepest.parts):
                        deepest = point
    except OSError as e:
        logger.debug("Could not read %s: %s", FSTAB_FILE, e)
        return None
    if deepest is None:
        return None
    holder = mount_holding(resolved)
    if holder is None or len(Path(holder[1]).parts) >= len(deepest.parts):
        return None
    return str(deepest)


class SourceProbeError(Exception):
    """The filesystem holding a backup source could not be determined."""


def backup_source_problems(path: str | Path, *, snapper: bool = False) -> list[str]:
    """Why ``path`` cannot be backed up as a volume's source, in plain words.

    The one answer to "can this volume be backed up from here", shared by
    ``config validate`` and ``doctor``. Each used to ask only whether the path
    exists, is a directory and is on btrfs, so both called a plain directory on
    btrfs usable -- and ``btrfs subvolume snapshot`` refuses anything that is
    not a subvolume.

    Local and unprivileged: a stat and the mount table. An empty list means
    nothing here says the source cannot work. A path this account cannot read
    is reported as such, not as missing. A failure to read the mount table
    raises ``SourceProbeError``, and each caller decides what it means:
    ``validate`` treats it as no verdict, ``doctor`` reports the check as
    failed. A relative path is reported as the absolute path it names.

    ``snapper``: the volume's snapshots are taken by snapper, not by
    btrfs-backup-ng. Its path is never snapshotted by ``run`` -- with
    ``config_name = "auto"`` any path at or below a snapper subvolume selects
    that config -- so a snapper source is not required to be a subvolume root;
    it is checked as far as being a readable directory on btrfs.
    """
    source = Path(os.path.abspath(path))
    try:
        st = os.stat(source)
    except PermissionError:
        return [
            f"Source {source} cannot be checked from this account: permission "
            "is denied on it or on a directory above it. Check it as the user "
            "that runs the backups, usually root."
        ]
    except (FileNotFoundError, NotADirectoryError):
        return [f"Source {source} does not exist."]
    except OSError as e:
        return [f"Source {source} cannot be checked: {e.strerror or e}."]

    if not stat_module.S_ISDIR(st.st_mode):
        return [f"Source {source} is not a directory."]

    try:
        on_btrfs = is_btrfs(source)
    except Exception as e:
        raise SourceProbeError(
            f"the filesystem of {source} could not be determined: {e}"
        ) from e
    if not on_btrfs:
        return [f"Source {source} is not on a btrfs filesystem."]

    if snapper or st.st_ino == SUBVOLUME_ROOT_INODE:
        return []

    holder = _containing_subvolume(source, st.st_dev)
    make_one = "(`btrfs subvolume create`, then move the data into it)"
    if holder is not None:
        return [
            f"Source {source} is a directory inside the btrfs subvolume "
            f"{holder}, not a subvolume itself, and btrfs can snapshot only a "
            f"subvolume. Point the volume at {holder}, or make {source} a "
            f"subvolume of its own {make_one}."
        ]
    return [
        f"Source {source} is a directory, not a btrfs subvolume, and btrfs can "
        "snapshot only a subvolume. Point the volume at the subvolume that "
        f"holds it, or make it a subvolume of its own {make_one}."
    ]


def snapshot_dir_problems(
    configured: str, source: str | Path, subvolume: str | None = None
) -> list[str]:
    """Why ``run`` would refuse the ``snapshot_dir`` of the native volume at
    ``source``, in plain words.

    A relative snapshot_dir under the source is created by ``run`` below the
    source; the one thing wrong with it can be an unmounted mount point. An
    absolute one, or a relative one that climbs out of the source, must be
    there already -- ``run`` refuses to create a
    base, since an absent base once put the snapshots on the root filesystem
    -- must be a directory this account can read, and must be on the same
    btrfs filesystem as the source, since ``btrfs subvolume snapshot`` cannot
    cross filesystems, and must be the one the configuration means
    (``snapshot_dir_mismatch``; ``subvolume`` is the volume's
    ``snapshot_dir_subvolume``). ``config validate`` and ``doctor`` did not
    ask, so a config that fails either way passed both and failed at the first
    run.

    Asked after the source passed its own check, so its filesystem is known.
    Whether two mounts are one filesystem is decided from the mount table's
    device for each, as ``filesystem_identity`` names it: ``statvfs`` cannot
    say, because btrfs gives every subvolume its own ``f_fsid``.
    """
    source = Path(os.path.abspath(source))
    configured_path = Path(configured)
    if configured_path.is_absolute():
        base = configured_path
    else:
        full = (source / configured_path).resolve()
        if full == source.resolve() or full.is_relative_to(source.resolve()):
            mismatch = snapshot_dir_mismatch(full)
            return [] if mismatch is None else [mismatch]
        base = full
    try:
        st = os.stat(base)
    except PermissionError:
        return [
            f"snapshot_dir {base} cannot be checked from this account: permission "
            "is denied on it or on a directory above it. Check it as the user "
            "that runs the backups, usually root."
        ]
    except (FileNotFoundError, NotADirectoryError):
        return [
            missing_backup_location_message("snapshot_dir", base)
            + " `run` refuses to create it."
        ]
    except OSError as e:
        return [f"snapshot_dir {base} cannot be checked: {e.strerror or e}."]
    if not stat_module.S_ISDIR(st.st_mode):
        return [f"snapshot_dir {base} is not a directory."]
    if configured_path.is_absolute():
        mismatch = snapshot_dir_mismatch(base / source.resolve().name, base, subvolume)
    else:
        mismatch = snapshot_dir_mismatch(base)
    if mismatch is not None:
        return [mismatch]
    holder = mount_holding(base)
    if holder is None or holder[2] != "btrfs":
        return [
            f"snapshot_dir {base} is not on a btrfs filesystem, and a btrfs "
            "snapshot can only be made on the filesystem holding its source. "
            "Point snapshot_dir at a directory on the source's filesystem."
        ]
    source_holder = mount_holding(source)
    if source_holder is None:
        return []
    if filesystem_identity(holder[0]) != filesystem_identity(source_holder[0]):
        return [
            f"snapshot_dir {base} is on a different filesystem ({holder[0]}) from "
            f"the source {source} ({source_holder[0]}), and a btrfs snapshot cannot "
            "cross filesystems. Point snapshot_dir at a directory on the source's "
            "filesystem."
        ]
    return []


def backup_volume_problems(
    path: str | Path,
    *,
    snapper: bool = False,
    snapper_config_name: str | None = None,
    snapshot_dir: str | None = None,
    snapshot_dir_subvolume: str | None = None,
) -> list[str]:
    """Why this volume cannot be backed up from here: the one question
    ``config validate`` and ``doctor`` ask, so the two can never disagree.

    The source first (``backup_source_problems``); a source with a problem
    ends it, since the other answers presume a usable source. Then, for a
    snapper volume, whether ``run`` could find its snapper config
    (``snapper_config_problems``), and for a native one, whether ``run``
    would accept its ``snapshot_dir`` (``snapshot_dir_problems``); a snapper
    volume's snapshot_dir is never read by ``run`` and is not checked.
    """
    problems = backup_source_problems(path, snapper=snapper)
    if problems:
        return problems
    if snapper:
        from .snapper.scanner import snapper_config_problems

        return snapper_config_problems(path, snapper_config_name or "auto")
    if snapshot_dir is not None:
        return snapshot_dir_problems(snapshot_dir, path, snapshot_dir_subvolume)
    return []


def _containing_subvolume(path: Path, device: int) -> Path | None:
    """The subvolume whose tree holds the directory ``path``, if it can be read.

    Every directory in one subvolume shares that subvolume's device number, and
    its root is the nearest ancestor with the subvolume root inode. Crossing to
    another device means a mount boundary was passed without finding it.
    """
    for parent in path.resolve().parents:
        try:
            st = os.stat(parent)
        except OSError:
            return None
        if st.st_dev != device:
            return None
        if st.st_ino == SUBVOLUME_ROOT_INODE:
            return parent
    return None


def delete_subvolume(path: str | Path) -> None:
    """Delete a btrfs subvolume.

    Args:
        path: Path to the subvolume to delete

    Raises:
        AbortError: If deletion fails
    """
    path = Path(path).resolve()
    logger.debug("Deleting btrfs subvolume: %s", path)
    if not is_subvolume(path):
        raise AbortError(f"Path is not a subvolume: {path}")
    exec_subprocess(["btrfs", "subvolume", "delete", str(path)])
    logger.debug("  -> Subvolume deleted successfully")


def is_mounted(path: str | Path) -> bool:
    """Check if path is an active mount point.

    This verifies that a filesystem is actually mounted at the given path,
    which is useful for detecting when an external drive or network share
    is not connected.

    Args:
        path: Path to check

    Returns:
        True if path is an active mount point, False otherwise
    """
    path = Path(path).resolve()
    logger.debug("Checking if path is a mount point: %s", path)

    for _device, mount_point, _fs_type in iter_mounts():
        if Path(mount_point).resolve() == path:
            logger.debug("  -> Path is an active mount point")
            return True

    logger.debug("  -> Path is NOT a mount point")
    return False


def get_mount_info(path: str | Path) -> dict[str, str] | None:
    """Get mount information for the filesystem containing path.

    Args:
        path: Path to check

    Returns:
        Dict with 'mount_point', 'fs_type', 'device', or None if not found
    """
    path = Path(path).resolve()
    logger.debug("Getting mount info for: %s", path)
    best_match = None
    best_match_len = 0

    for device, mount_point, fs_type in iter_mounts():
        mount_path = Path(mount_point)
        if path == mount_path or path.is_relative_to(mount_path):
            if len(str(mount_point)) > best_match_len:
                best_match_len = len(str(mount_point))
                best_match = {
                    "mount_point": mount_point,
                    "fs_type": fs_type,
                    "device": device,
                }

    if best_match:
        logger.debug("  -> Mount info: %s", best_match)
    else:
        logger.debug("  -> No mount info found")
    return best_match


#: ``renameat2(2)`` flag: fail with EEXIST instead of replacing the target.
_RENAME_NOREPLACE = 1
_AT_FDCWD = -100
#: ``renameat2`` syscall numbers where libc has no wrapper (musl before 1.2.4).
_SYS_RENAMEAT2 = {"x86_64": 316, "aarch64": 276, "i686": 353, "i386": 353}


def rename_noreplace(src: str | Path, dst: str | Path) -> None:
    """``rename(2)`` that can never replace anything: atomic, and
    ``FileExistsError`` when ``dst`` exists, whatever it is.

    ``os.rename``/``os.replace`` replace an EMPTY directory at ``dst`` on
    Linux, so "check that dst is absent, then rename" has a window in which
    a directory made by someone else -- snapper creating ``.snapshots/N``
    and about to fill it -- is silently taken over. ``renameat2`` with
    ``RENAME_NOREPLACE`` moves the check into the kernel. btrfs, ext4, xfs
    and tmpfs all support it (kernel 3.15+); a filesystem that does not
    answers EINVAL, and this raises ``OSError`` with that reason rather than
    falling back to a rename that could clobber -- the caller decides what
    "cannot publish without replacing" means, and here it means refusing.

    Linux only, like everything that receives a btrfs stream: glibc has the
    wrapper since 2.28; without it the raw syscall is used on the
    architectures listed above, and elsewhere this raises ``OSError`` saying
    so instead of guessing a syscall number.
    """
    import ctypes
    import platform

    libc = ctypes.CDLL(None, use_errno=True)
    src_b = os.fsencode(str(src))
    dst_b = os.fsencode(str(dst))
    wrapper = getattr(libc, "renameat2", None)
    if wrapper is not None:
        rc = wrapper(_AT_FDCWD, src_b, _AT_FDCWD, dst_b, _RENAME_NOREPLACE)
    else:
        number = _SYS_RENAMEAT2.get(platform.machine())
        if number is None:
            raise OSError(
                errno.ENOSYS,
                f"no renameat2 on this platform ({platform.machine()}); a rename "
                f"that cannot replace an existing entry is not available",
            )
        rc = libc.syscall(number, _AT_FDCWD, src_b, _AT_FDCWD, dst_b, _RENAME_NOREPLACE)
    if rc == 0:
        return
    err = ctypes.get_errno()
    if err == errno.EEXIST:
        raise FileExistsError(err, os.strerror(err), str(dst))
    if err in (errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP):
        raise OSError(
            err,
            f"the filesystem holding {dst} does not support a rename that cannot "
            f"replace an existing entry (renameat2 RENAME_NOREPLACE: "
            f"{os.strerror(err)})",
        )
    raise OSError(err, os.strerror(err), str(dst))


def atomic_write_bytes(
    path: str | Path,
    data: bytes | str,
    *,
    mode: int = 0o600,
    fsync: bool = True,
    suffix: str = ".tmp",
    before_replace: Callable[[int], None] | None = None,
) -> None:
    """Crash-atomically replace ``path`` with ``data``.

    Writes a sibling temp file (in the SAME directory, so ``os.replace`` is a
    same-filesystem rename and can never fail with ``EXDEV``), fsyncs it, atomically
    renames it over the target, then fsyncs the parent directory so the rename itself
    survives a power loss. A crash at any point leaves either the OLD complete file or
    the NEW complete file -- never a half-written / truncated one. This is the single
    atomic-write primitive shared by lock files, raw ``.meta`` sidecars, operation
    state, and transfer manifests: a torn state/manifest would break resume and a
    torn lock file would be misread as "no locks" and let retention prune a locked
    snapshot.

    The temp is opened ``O_CREAT|O_EXCL|O_NOFOLLOW`` at ``mode``: ``O_NOFOLLOW`` refuses
    a symlink planted at the temp path (defense when writing into a directory that may
    hold untrusted content, e.g. a raw target walked as root), ``O_EXCL`` refuses a
    pre-existing temp, and any stale temp left by a prior crash is unlinked first (the
    temp name is a fixed ``<name>.tmp`` sibling, so it is reclaimed rather than left to
    accumulate). Callers writing the SAME target concurrently must serialize themselves
    (the lock writer does, via its FileLock); the atomic replace still guarantees no
    torn file even if such a race occurs.

    ``before_replace`` is given the descriptor of the complete temp just before the
    rename: the place to set its owner and mode, which by path afterwards would be set
    on whatever is at the path by then. An ``OSError`` from it leaves the target alone.
    ``suffix`` names the temp where ``<name>.tmp`` could be somebody's own file.

    ``data`` may be ``str`` (encoded UTF-8) or ``bytes``. Raises ``OSError`` on any
    failure, after removing the temp; the target file is left untouched. Set
    ``fsync=False`` only where durability is not required (e.g. throwaway test dirs) --
    the atomic replace still holds, only the power-loss durability guarantee is dropped.
    """
    path = Path(path)
    if isinstance(data, str):
        data = data.encode("utf-8")
    tmp = path.with_name(path.name + suffix)
    try:
        # Clear a leftover temp from a prior crash so the O_EXCL create below succeeds.
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        fd = os.open(
            str(tmp),
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            mode,
        )
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            if fsync:
                os.fsync(f.fileno())
            if before_replace is not None:
                before_replace(f.fileno())
        os.replace(str(tmp), str(path))
        # fsync the parent directory: the content fsync above does not guarantee the new
        # directory entry (the rename) survives a crash, and a lost rename would silently
        # revert to the old file.
        if fsync:
            with contextlib.suppress(OSError):
                dfd = os.open(str(path.parent), os.O_RDONLY)
                try:
                    os.fsync(dfd)
                finally:
                    os.close(dfd)
    except OSError:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def local_elevation_problem() -> str | None:
    """Why this process could not escalate a local command, or None.

    btrfs needs root. Not running as root, the product escalates through
    sudo; without a sudo to run, as in a container or a minimal install, it
    cannot. Asked once at the start of a run and by doctor, and by
    ``sudo_argv`` at every site, so the answer is the same everywhere.
    """
    if os.geteuid() == 0 or shutil.which("sudo") is not None:
        return None
    return (
        "This needs root for btrfs, and sudo is not installed, so it cannot ask "
        "for it. Run this command as root, or install sudo and grant this user "
        "sudo for /usr/bin/btrfs."
    )


def sudo_argv(*, allow_prompt: bool = False) -> list[str]:
    """The prefix that escalates a local command: nothing as root, otherwise
    ``sudo -n``, or plain ``sudo`` where a prompt is acceptable.

    The one place a local command decides how to escalate. Raises AbortError,
    with ``local_elevation_problem``'s message, when escalation is needed and
    there is no sudo to do it: before this, each site built its own prefix and
    a missing sudo surfaced as "[Errno 2] No such file or directory: 'sudo'",
    as the shell's "sudo: not found", or as nothing at all.
    """
    if os.geteuid() == 0:
        return []
    problem = local_elevation_problem()
    if problem is not None:
        raise AbortError(problem)
    return ["sudo"] if allow_prompt else ["sudo", "-n"]


def _privileged_fs(
    direct: Callable[[], Any],
    argv: list[str],
    *,
    action: str,
    path: str | Path,
    stdin_bytes: bytes | None = None,
    allow_prompt: bool = False,
    refuse_symlink: bool = False,
) -> Any:
    """Perform a filesystem operation directly, elevating only if that fails.

    Try the plain operation FIRST, whatever our uid. "Not root, therefore must
    sudo" is wrong twice over: it shells out for a path the running user already
    owns, and under the sudoers policy this project documents -- NOPASSWD limited
    to ``/usr/bin/btrfs`` -- that shell-out is REFUSED, because mkdir, tee and
    chmod are not btrfs. Measured on a real host: `sudo -n btrfs` allowed,
    `sudo -n mkdir` answered "a password is required", and a restore into a
    destination the user could have written directly died on the mkdir.

    Elevation is the fallback for a path we genuinely cannot write, not the
    default. Running as root skips the fallback entirely: root failing to write
    is a real filesystem error and escalating it would only obscure that.

    When both routes fail the raised ``PermissionError`` says what was attempted,
    what sudo said, and what would make it work -- as opposed to a bare
    ``CalledProcessError`` repr naming an argv the operator never typed.

    ``allow_prompt`` decides whether the fallback may ask for a password. It
    defaults to False -- ``sudo -n`` -- because most callers run headless, where
    an interactive sudo does not ask anyone anything, it just hangs. Foreground
    commands where a person is already waiting (a restore) pass True, so a user
    with full sudo is prompted exactly as they were before rather than being told
    to start over as root.
    """
    # The DIRECT route no longer needs this: it opens O_NOFOLLOW, so the kernel
    # refuses a symlink as part of the operation and there is no window at all.
    #
    # This check exists for the ELEVATED route, which shells out to `sudo tee` /
    # `sudo chmod` -- separate processes that follow links and cannot be handed
    # an already-opened descriptor, since the whole reason we are escalating is
    # that this user could not open it. That check is therefore BEST EFFORT: it
    # closes the common case (a link already sitting there) and narrows, but
    # cannot close, a link swapped in after the check and before sudo runs.
    # Refusing early also means the usual outcome is a clear error rather than a
    # root-privileged write to someone else's file.
    if refuse_symlink and os.path.islink(path):
        raise PermissionError(
            f"Refusing to {action} {path}: it is a symbolic link pointing at "
            f"{os.path.realpath(path)}, and following it would write somewhere "
            f"this command was not asked to touch. Remove or replace the link, "
            f"or point this at a real path."
        )

    try:
        return direct()
    except OSError as direct_error:
        if os.geteuid() == 0:
            raise
        # Escalate only when the direct attempt was refused for PERMISSION
        # reasons. `except (PermissionError, OSError)` is just `except OSError`,
        # so every failure retried itself as root: a full filesystem, a
        # mistyped path, a file where a directory belongs. None of those are
        # fixed by being root, and retrying them there is how an unrelated
        # error turns into a root-privileged write -- ENOSPC in particular
        # would succeed by eating the reserved blocks a normal user is
        # correctly denied.
        if direct_error.errno not in (errno.EACCES, errno.EPERM):
            raise
        first_error = direct_error

    reason = getattr(first_error, "strerror", None) or str(first_error)
    try:
        sudo = sudo_argv(allow_prompt=allow_prompt)
    except AbortError as e:
        raise PermissionError(f"Cannot {action} {path}: {reason}. {e}") from None
    proc = subprocess.run(
        [*sudo, *argv],
        input=stdin_bytes,
        capture_output=True,
    )
    if proc.returncode == 0:
        return None

    stderr_lines = (proc.stderr or b"").decode(errors="replace").strip().splitlines()
    detail = stderr_lines[-1] if stderr_lines else f"sudo exited {proc.returncode}"
    raise PermissionError(
        f"Cannot {action} {path}: {reason}. Elevation was refused as well "
        f"({detail}). Either run this command as root, or give {_current_user()} "
        f"write access to {Path(path).parent}. Note that the sudoers rule this "
        f"project documents grants NOPASSWD for /usr/bin/btrfs only, which does "
        f"not cover {argv[0]}."
    )


def _current_user() -> str:
    """The running user's name, for error messages; the uid if it has no name."""
    try:
        import pwd

        return pwd.getpwuid(os.geteuid()).pw_name
    except Exception:
        return f"uid {os.geteuid()}"


def missing_backup_location_message(what: str, path: str | Path) -> str:
    """The one diagnosis for a backup location that is not there.

    A backup location -- a source, a target, a snapshot base, however it was
    given -- is a statement that something is there, not a request to make
    it (#102). The likely causes need different remedies, so every refusal
    names them all and says that nothing was created.
    """
    return (
        f"{what} {path} does not exist. btrfs-backup-ng does not create a "
        f"backup location: if it lives on a removable or network filesystem, "
        f"it is most likely not mounted. Mount it, check the path for a typo, "
        f"or create the directory yourself. Nothing was created."
    )


def create_below(
    base: str | Path,
    *parts: str,
    mode: int | None = None,
    what: str = "Directory",
) -> Path:
    """Create ``base/parts...`` one component at a time, never ``base`` itself.

    This is the only way a directory under a backup location may be created.
    ``base`` -- the source, the target, the snapshot base -- must already
    exist, whoever named it and however; each
    component under it is created with a plain ``mkdir`` -- no ``parents`` --
    so the call is structurally unable to invent an ancestor. If the base
    vanishes between the check and the mkdir (a drive unmounted mid-run), the
    kernel refuses the first component and that refusal is reported as the
    missing base, not repaired by rebuilding the tree on whatever filesystem
    is underneath.

    ``parts`` are relative; a component may contain ``/`` and is split. An
    absolute or ``..`` component is a programming error, not a path to create.
    Returns the leaf.
    """
    base_path = Path(base)
    if not base_path.is_dir():
        raise AbortError(missing_backup_location_message(what, base_path))
    components = [c for part in parts for c in str(part).split("/") if c]
    if any(c == ".." for c in components) or any(
        str(part).startswith("/") for part in parts
    ):
        raise ValueError(f"create_below: {parts!r} must be relative to {base_path}")
    current = base_path
    for component in components:
        current = current / component
        try:
            if mode is None:
                current.mkdir(exist_ok=True)
            else:
                current.mkdir(mode=mode, exist_ok=True)
        except FileNotFoundError as e:
            # The base (or a component just created) is gone: the filesystem
            # holding it went away. Rebuilding it here is exactly the
            # defect this primitive exists to make impossible.
            raise AbortError(missing_backup_location_message(what, base_path)) from e
        except FileExistsError as e:
            raise AbortError(
                f"Cannot create {current}: the path exists but is not a directory."
            ) from e
    return current


def open_directory_nofollow(
    name: str, *, dir_fd: int | None = None, create: bool = False, mode: int = 0o755
) -> int:
    """A descriptor on the directory ``name``, looked up relative to ``dir_fd``
    without following a symbolic link at ``name``.

    The descriptor-relative counterpart of ``create_below`` for a directory
    whose parent another account may be able to write: a lock store, and the
    lock and holder directories under it. A path-based ``mkdir`` or
    ``is_dir`` on such a directory follows a symlink planted at any component
    and builds or writes the tree wherever the link points -- a lock
    silently defeated, root-owned files created at a path the planter chose.
    Resolving each component against the descriptor of the one above with
    ``O_NOFOLLOW|O_DIRECTORY`` moves the check into the kernel's own lookup:
    a symlink fails the open with ``ELOOP`` and nothing is created through
    it, and there is no window between deciding a component is a real
    directory and using it, because what is used is the descriptor, not the
    name.

    With ``create`` the directory is made first when absent (``mkdirat``,
    which is atomic and never follows a link at ``name``); one that already
    exists is opened as it is. ``mode`` is capped at ``0o755`` whatever the
    caller passes: a directory writable by its group or by everyone is what
    the lock store refuses to use (see ``sshutil.lock``), so none is ever
    created that way here.

    Raises ``OSError``: ``ELOOP`` for a symlink at ``name`` -- Linux reports
    a link met under ``O_DIRECTORY|O_NOFOLLOW`` as ``ENOTDIR``, so that
    answer is told apart from a plain file by an ``lstat`` of the name,
    which is safe after the open has already refused -- ``ENOTDIR`` for a
    file there, and whatever the kernel says otherwise.
    """
    if create:
        with contextlib.suppress(FileExistsError):
            os.mkdir(name, mode & 0o755, dir_fd=dir_fd)
    try:
        return os.open(
            name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dir_fd
        )
    except NotADirectoryError as e:
        is_link = False
        with contextlib.suppress(OSError):
            is_link = stat_module.S_ISLNK(
                os.stat(name, dir_fd=dir_fd, follow_symlinks=False).st_mode
            )
        if is_link:
            raise OSError(errno.ELOOP, os.strerror(errno.ELOOP), name) from None
        raise e


def open_regular_nofollow(
    name: str, *, dir_fd: int | None = None, exclusive: bool = False, mode: int = 0o600
) -> int:
    """A write descriptor on the regular file ``name``, relative to ``dir_fd``,
    created at ``mode`` when absent, refusing anything planted in its place.

    ``O_NOFOLLOW`` refuses a symlink (``ELOOP``), so a link planted at the
    name cannot turn the write into a truncation of whatever it points at.
    ``O_NONBLOCK`` makes a FIFO with no reader fail at once (``ENXIO``)
    instead of blocking the open forever, and what did open is then checked
    to be a regular file, because a FIFO that happened to have a reader, a
    device or a socket must not be written as if it were a record; such a
    file is refused with ``EEXIST``, the same answer ``O_EXCL`` gives for
    anything in the way. With ``exclusive`` the file must not exist at all
    (``O_EXCL``), which is how a record named by a fresh random token is
    created; without it an existing regular file is opened for rewriting and
    the caller truncates it -- the shape of a record its holder refreshes in
    place. The descriptor is returned in blocking mode.
    """
    flags = os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
    if exclusive:
        flags |= os.O_EXCL
    fd = os.open(name, flags, mode, dir_fd=dir_fd)
    try:
        if not stat_module.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(errno.EEXIST, "not a regular file", name)
        os.set_blocking(fd, True)
    except BaseException:
        os.close(fd)
        raise
    return fd


def listdir_current(dir_fd: int) -> list[str]:
    """The names in the directory ``dir_fd`` as they exist now, including an
    entry created through this very descriptor, or by another writer, since it
    was opened.

    ``os.listdir(fd)`` reads the directory through the descriptor's own
    position, and on btrfs (since kernel 6.6) that descriptor holds a snapshot
    of the directory index taken when it was opened, so a reader always
    terminates: an entry created afterwards -- the record a holder has just
    written through the same ``fd``, or one a concurrent holder added -- is
    invisible until the position is rewound. On tmpfs, where the suite runs,
    the first listing already reflects it, which is why a store exercised only
    on ``/tmp`` never shows the gap and the suite stayed green. Seeking to the
    start refreshes the snapshot (``btrfs_dir_llseek``), so the listing that
    follows is of the directory's current contents on every filesystem. A lock
    store cannot tell whether its own record is the only owner of a lock --
    cannot be a lock at all -- unless this listing sees the records written
    concurrently with it on the btrfs target the tool exists to back up.
    """
    with contextlib.suppress(OSError):
        os.lseek(dir_fd, 0, os.SEEK_SET)
    return os.listdir(dir_fd)


def privileged_mkdir(
    path: str | Path,
    *,
    parents: bool = True,
    exist_ok: bool = True,
    allow_prompt: bool = False,
) -> None:
    """Create ``path``, elevating only if the direct mkdir is refused."""
    path = Path(path)
    return _privileged_fs(
        lambda: path.mkdir(parents=parents, exist_ok=exist_ok),
        ["mkdir", "-p", str(path)] if parents else ["mkdir", str(path)],
        action="create directory",
        path=path,
        allow_prompt=allow_prompt,
    )


def privileged_write_bytes(
    path: str | Path, data: bytes | str, *, allow_prompt: bool = False
) -> None:
    """Write ``data`` to ``path``, elevating only if the direct write is refused."""
    path = Path(path)
    if isinstance(data, str):
        data = data.encode("utf-8")

    def _direct():
        # O_NOFOLLOW makes the kernel do the symlink check AS PART OF the open,
        # so there is no window between deciding the path is safe and using it.
        # `Path.write_bytes` follows links, which left a race the separate
        # islink() guard could only narrow, never close.
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            os.ftruncate(fd, 0)
            os.write(fd, data)
        finally:
            os.close(fd)

    return _privileged_fs(
        _direct,
        ["tee", str(path)],
        action="write",
        path=path,
        stdin_bytes=data,
        allow_prompt=allow_prompt,
        refuse_symlink=True,
    )


def _chmod_nofollow(path: Path, mode: int) -> None:
    """chmod without following a symlink, atomically.

    `Path.chmod` follows links, so a separate islink() check leaves a window in
    which the path can be replaced. Opening O_NOFOLLOW and using fchmod moves the
    check into the kernel: if it is a link the open fails outright and nothing is
    changed.
    """
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fchmod(fd, mode)
    finally:
        os.close(fd)


def privileged_chmod(
    path: str | Path, mode: int, *, allow_prompt: bool = False
) -> None:
    """chmod ``path``, elevating only if the direct chmod is refused."""
    path = Path(path)
    return _privileged_fs(
        lambda: _chmod_nofollow(path, mode),
        ["chmod", format(mode, "o"), str(path)],
        action="set permissions on",
        path=path,
        allow_prompt=allow_prompt,
        refuse_symlink=True,
    )


def privileged_rmtree(path: str | Path, *, allow_prompt: bool = False) -> None:
    """Remove ``path`` recursively, elevating only if the direct remove fails.

    Best-effort by nature -- every caller is already cleaning up after a failure
    -- so callers keep their own guard around it rather than this swallowing the
    error and reporting a cleanup that did not happen.
    """

    path = Path(path)
    return _privileged_fs(
        lambda: shutil.rmtree(path),
        ["rm", "-rf", str(path)],
        action="remove",
        path=path,
        allow_prompt=allow_prompt,
    )


def read_locks(s: str) -> dict[str, Any]:
    """Reads locks from lock file content given as string.
    Returns ``{'snap_name': {'locks': ['lock', ...], ...}, 'parent_locks': ['lock', ...]}``.
    If format is invalid, ``ValueError`` is raised.
    """
    s = s.strip()
    if not s:
        return {}

    try:
        content = json.loads(s)
        assert isinstance(content, dict)
        for snapshot_name, snapshot_entry in content.items():
            assert isinstance(snapshot_name, str)
            assert isinstance(snapshot_entry, dict)
            for lock_type, locks in dict(snapshot_entry).items():
                assert lock_type in {"locks", "parent_locks"}
                assert isinstance(locks, list)
                for lock in locks:
                    assert isinstance(lock, str)
                # eliminate multiple occurrences of locks
                snapshot_entry[lock_type] = list(set(locks))
    except (AssertionError, json.JSONDecodeError) as e:
        logger.error("Lock file couldn't be parsed: %s", e)
        msg = "invalid lock file format"
        raise ValueError(msg) from e

    return content


def write_locks(lock_dict: dict[str, Any]) -> str:
    """Converts ``lock_dict`` back to the string readable by ``read_locks``."""
    return json.dumps(lock_dict, indent=4)


def open_failure_reason(e: OSError) -> str:
    """A plain-language reason opening a path failed, for a user-facing message.

    Translates the errno so a regular user sees why the file could not be opened
    and what to check, instead of a bare ``[Errno NN]`` repr (whose default text
    is sometimes misleading -- e.g. ELOOP prints 'Too many levels of symbolic
    links' for a single planted symlink). Used by every O_NOFOLLOW open, which is
    what surfaces ELOOP for a planted symlink.
    """
    reasons = {
        errno.ELOOP: "it is a symlink (refused for safety)",
        errno.EISDIR: "it is a directory, not a file",
        errno.ENXIO: "it is a FIFO/special file with no reader (refused)",
        errno.EACCES: (
            "permission denied -- check the directory's ownership and permissions"
        ),
        errno.EPERM: (
            "operation not permitted -- check the directory's ownership and permissions"
        ),
        errno.EROFS: "the filesystem is read-only",
        errno.ENOTDIR: "a parent path component is not a directory",
    }
    if e.errno is None:
        return str(e)
    return reasons.get(e.errno, str(e))


@contextlib.contextmanager
def exclusive_lock(lockfile: Path, *, timeout: float, subject: str) -> Any:
    """Hold an exclusive ``flock`` on ``lockfile``, or fail in a bounded way.

    The one implementation of "only one of these at a time", so a second caller
    cannot arrive with a weaker version of the same idea. ``subject`` names what
    is being locked and appears in every message ("raw target /mnt/x", "this
    run"), which is the only thing that differs between callers.

    A bounded-blocking wait: it retries for up to ``timeout`` seconds so
    legitimate contention SERIALISES rather than fails, then raises RuntimeError.
    The lock is released when the fd closes and is auto-released if the process
    dies, so it can never go stale.

    Failure posture -- every one of these raises RuntimeError with a plain
    reason rather than escaping as an uncaught OSError, so a hostile or
    mis-created lock file degrades to the same bounded failure as ordinary
    contention instead of crashing (or hanging) the caller:

      * ``O_NOFOLLOW`` refuses a planted symlink, which could otherwise redirect
        an often-root open somewhere else entirely;
      * ``O_NONBLOCK`` makes a planted FIFO return ENXIO at once instead of
        blocking the open forever waiting for a reader -- without it a single
        FIFO wedges every run silently, which is a permanent denial of service;
      * anything that opens but is not a REGULAR file (a FIFO that happened to
        have a reader, a device, a socket) is refused after an fstat, because it
        must not be trusted to coordinate anything;
      * an errno other than EAGAIN/EWOULDBLOCK from ``flock`` (ENOLCK on a
        filesystem that cannot lock, say) will never clear, so it fails at once
        rather than polling for the full timeout and calling it "busy".
    """
    try:
        fd = os.open(
            lockfile,
            os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK,
            0o600,
        )
    except OSError as e:
        raise RuntimeError(
            f"{subject}: cannot acquire its lock file {lockfile} -- "
            f"{open_failure_reason(e)}. The directory must not be writable by "
            "untrusted users."
        ) from e
    try:
        is_regular = stat_module.S_ISREG(os.fstat(fd).st_mode)
    except OSError as e:
        os.close(fd)
        raise RuntimeError(
            f"{subject}: cannot stat its lock file {lockfile} -- "
            f"{open_failure_reason(e)}"
        ) from e
    if not is_regular:
        os.close(fd)
        raise RuntimeError(
            f"{subject}: lock file {lockfile} is not a regular file (a FIFO, "
            "device, or socket may have been planted); refusing to use it"
        )
    deadline = time.monotonic() + max(0.0, timeout)
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError as e:
                if e.errno not in (errno.EAGAIN, errno.EWOULDBLOCK):
                    raise RuntimeError(
                        f"{subject}: cannot lock {lockfile} ({e}); the filesystem "
                        "may not support flock"
                    ) from e
                if time.monotonic() >= deadline:
                    raise RuntimeError(
                        f"{subject} is busy (another operation holds the lock); "
                        "retry when it finishes"
                    ) from None
                time.sleep(0.2)
        yield
    finally:
        os.close(fd)  # releases the flock


def process_io_bytes(pid: int) -> int | None:
    """Bytes this process has read plus written, from ``/proc/<pid>/io``.

    Used to tell a SLOW transfer from a STUCK one. A wall-clock limit cannot:
    it fires on a healthy first sync of a large subvolume over a slow link, and
    waits the full hour on a pipe that died in the first minute.

    Returns None when the number cannot be had, which is not an error and must
    not be treated as "no bytes moved":

    * not Linux, or no procfs;
    * the process has already exited;
    * **the process belongs to another user.** The local ``btrfs send`` runs
      under sudo, so its io file is root-owned and unreadable to us. The ssh
      process is ours and readable, which is enough -- bytes leaving on the
      socket is the same evidence.

    Counting rchar+wchar rather than read_bytes/write_bytes deliberately: the
    latter count actual block-device traffic, so a transfer served entirely from
    page cache would look stalled while moving at full speed.
    """
    try:
        with open(f"/proc/{pid}/io", encoding="ascii") as handle:
            total = 0
            found = False
            for line in handle:
                key, _, value = line.partition(":")
                if key in ("rchar", "wchar"):
                    total += int(value.strip())
                    found = True
            return total if found else None
    except (OSError, ValueError):
        return None


def any_bytes_moved(pids: list[int]) -> int | None:
    """Total io across ``pids``, ignoring the ones that cannot be read.

    None means NOTHING in the set could be measured -- the caller must then
    disable stall detection rather than conclude the transfer is stuck, and say
    so, because silently degrading a safety check to a false positive would kill
    healthy transfers.
    """
    total = 0
    measured = False
    for pid in pids:
        value = process_io_bytes(pid)
        if value is not None:
            total += value
            measured = True
    return total if measured else None
