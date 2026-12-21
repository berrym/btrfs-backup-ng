"""A volume on another host: what is asked of that host before it is read.

A volume whose path is ``ssh://[user@]host[:port]/path`` is a subvolume on
that host, and its snapshots are there too. Nothing about it can be learnt
from this machine's filesystem: a path that exists here as well (``/home``)
is another subvolume, and a check that passed on it would have checked the
wrong thing. Every question is therefore put to the host, through the ssh
endpoint that will also list and send.

``btrfs`` is the one program the endpoint elevates (``ssh_sudo``), which is
what the documented sudoers rule grants. The questions here are asked with
that and with what an ordinary user may run, and an answer that could not be
had is reported as that, never as "nothing there".
"""

from __future__ import annotations

import posixpath
import shlex
import subprocess
from typing import Any

from .. import __util__

__all__ = ["check", "has_snapshot_dir", "host_of", "is_remote", "refusal"]

#: What can be done with a volume on another host, for the refusals.
READABLE = "`list` and `status` read it"


def is_remote(volume: Any) -> bool:
    """Whether ``volume`` is on another host.

    ``is True``, not truthiness: a volume handed in by a caller that does not
    know the attribute (an older configuration object, a double) is a volume
    on this machine, as every volume was before there was anything else.
    """
    return getattr(volume, "is_remote", False) is True


def host_of(volume: Any) -> str:
    """The host as ssh is given it: ``user@host`` or ``host``."""
    return volume.scheme.ssh_destination or str(volume.path)


def refusal(volume: Any, what: str) -> str:
    """Why ``what`` is not done for a volume on another host."""
    return (
        f"{volume.path} is a volume on another host, and {what} works on "
        f"this machine's filesystem only. {READABLE}. Nothing was changed."
    )


def _text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value or ""


def check(endpoint: Any, volume: Any) -> None:
    """Refuse a volume that is not what the configuration says it is.

    The volume must be a subvolume on its host. With ``snapshot_dir_subvolume``
    set, the absolute ``snapshot_dir`` must be the subvolume with that uuid:
    the snapshots of a subvolume that is not mounted read as gone, exactly as
    on this machine.
    """
    host = host_of(volume)
    source = volume.remote_path
    if endpoint.subvolume_identity(source) is None:
        hint = (
            ""
            if endpoint.config.get("ssh_sudo")
            else " If reading it needs root there, set ssh_sudo = true on the volume."
        )
        raise __util__.AbortError(
            f"{source} on {host} is not a btrfs subvolume, or could not be "
            f"read.{hint} Nothing was changed."
        )
    wanted = volume.snapshot_dir_subvolume
    if not wanted:
        return
    base = posixpath.normpath(volume.snapshot_dir)
    identity = endpoint.subvolume_identity(base)
    found = (identity or {}).get("uuid")
    if found != wanted:
        seen = (
            f"the subvolume there has the UUID {found}"
            if found
            else "no subvolume could be read there"
        )
        raise __util__.AbortError(
            f"snapshot_dir {base} on {host} is not the subvolume the "
            f"configuration names (snapshot_dir_subvolume = {wanted}): {seen}. "
            "It is most likely not mounted. Nothing was changed."
        )


def _state(endpoint: Any, volume: Any, path: str) -> str:
    """What ``path`` is on the volume's host: ``DIR``, ``OTHER`` or ``MISSING``.

    ``MISSING`` only when it is known to be absent. A path that cannot be
    looked at, and a check that did not run, are refused: either would
    otherwise read as a volume without snapshots.
    """
    host = host_of(volume)
    quoted = shlex.quote(path)
    parent = shlex.quote(posixpath.dirname(path) or "/")
    script = (
        f"if [ -d {quoted} ]; then echo DIR; "
        f"elif [ -e {quoted} ] || [ -L {quoted} ]; then echo OTHER; "
        f"elif [ -r {parent} ] && [ -x {parent} ]; then echo MISSING; "
        "else echo UNKNOWN; fi"
    )
    result = endpoint._exec_remote_command(
        ["sh", "-c", script],
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    words = _text(result.stdout).split()
    verdict = words[-1] if words else ""
    if result.returncode != 0 or verdict not in ("DIR", "OTHER", "MISSING", "UNKNOWN"):
        raise __util__.AbortError(
            f"Could not look at {path} on {host}: the check exited "
            f"{result.returncode}. {_text(result.stderr).strip()}".strip()
        )
    if verdict != "UNKNOWN":
        return verdict
    # Not visible to this user. btrfs, elevated as the volume says, can still
    # say whether a path is on a btrfs filesystem: only something that exists
    # has an answer, and btrfs says in its own words when nothing does.
    probe = ["btrfs", "inspect-internal", "rootid", path]
    kwargs = {"check": False, "stdout": subprocess.PIPE, "stderr": subprocess.PIPE}
    elevated = bool(endpoint.config.get("ssh_sudo"))
    if elevated:
        seen = endpoint._exec_remote_command_with_retry(probe, max_retries=2, **kwargs)
    else:
        seen = endpoint._exec_remote_command(probe, **kwargs)
    if seen.returncode == 0:
        return "DIR"
    said = _text(seen.stderr).strip()
    if (
        seen.returncode == 1
        and "cannot access" in said
        and "No such file or directory" in said
    ):
        # ENOENT is an answer whoever asks: every directory above was walked.
        return "MISSING"
    if elevated:
        # sudo that asks for a password, a connection that dropped: a probe
        # that did not run is not a directory that is absent.
        raise __util__.AbortError(
            f"Could not look at {path} on {host}: the check exited "
            f"{seen.returncode}. {said}".strip()
        )
    raise __util__.AbortError(
        f"{path} on {host} cannot be looked at by the user this connects as, "
        "so whether it holds snapshots is not known. If reading it needs root "
        "there, set ssh_sudo = true on the volume."
    )


def has_snapshot_dir(endpoint: Any, volume: Any) -> bool:
    """Whether the directory the volume's snapshots are in exists on its host.

    False only when it is known to be absent, which for a volume that has
    never been backed up is no error. The base of an absolute ``snapshot_dir``
    must be there, as on this machine: a base that is missing is a filesystem
    that is not mounted or a typo, and the snapshots are not gone.
    """
    host = host_of(volume)
    path = volume.remote_snapshot_dir()
    if posixpath.isabs(volume.snapshot_dir):
        base = posixpath.normpath(volume.snapshot_dir)
        if _state(endpoint, volume, base) != "DIR":
            raise __util__.AbortError(
                f"snapshot_dir {base} on {host} is not a directory there. It is "
                "most likely not mounted, or the path has a typo. The snapshots "
                f"of {volume.path} are expected in {path}. Nothing was created."
            )
    state = _state(endpoint, volume, path)
    if state == "OTHER":
        raise __util__.AbortError(
            f"{path} on {host} is not a directory. It is where the snapshots "
            f"of {volume.path} are expected."
        )
    return state == "DIR"
