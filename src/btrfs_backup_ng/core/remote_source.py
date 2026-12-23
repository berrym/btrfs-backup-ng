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
from functools import partial
import subprocess
from typing import Any, Callable, Optional

from .. import __util__
from ..__logger__ import logger

__all__ = [
    "check",
    "ensure_snapshot_dir",
    "has_snapshot_dir",
    "host_of",
    "is_remote",
    "readiness",
    "refusal",
    "state_of",
    "relay_problems",
    "relayed_targets",
]

#: What can be done with a volume on another host, for the refusals.
SERVED = (
    "`run`, `snapshot`, `transfer`, `prune`, `estimate`, `list` and `status` "
    "work on it over ssh"
)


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
        f"this machine's filesystem only. {SERVED}. Nothing was changed."
    )


def relayed_targets(volume: Any) -> list[Any]:
    """The volume's targets whose stream passes from one host to another
    through this machine: the ``ssh://`` targets of a volume on another
    host."""
    from .target import TargetKind, parse_target

    if not is_remote(volume):
        return []
    return [
        target
        for target in getattr(volume, "targets", None) or []
        if parse_target(target.path).kind is TargetKind.SSH
    ]


def _asks_for_a_password(endpoint: Any) -> bool:
    """Whether `sudo btrfs` on the endpoint's host asks for a password.

    Asked with the command the documented sudoers rule grants, and only
    where the endpoint elevates at all. True only where sudo itself says so:
    a host that could not be reached, or has no sudo, did not ask for a
    password, and is refused by whatever opens it for the transfer, in its
    own words.
    """
    if not endpoint.config.get("ssh_sudo"):
        return False
    done = endpoint._exec_remote_command(
        # In the words this reads: sudo answers in the language of the
        # account it is asked from.
        ["env", "LC_ALL=C", "sudo", "-n", "btrfs", "--version"],
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if done.returncode == 0:
        return False
    said = _text(getattr(done, "stderr", b"")).lower()
    return "password is required" in said or "terminal is required" in said


def _close(endpoint: Any) -> None:
    """End the connection of an endpoint opened to be asked a question."""
    manager = getattr(endpoint, "ssh_manager", None)
    if manager is None:
        return
    try:
        manager.stop_master()
    except Exception as e:  # noqa: BLE001 - nothing depends on it
        logger.debug("Could not close the connection to %s: %s", endpoint, e)


def _lacks(endpoint: Any, program: str) -> bool:
    """Whether the host says the program is not installed. Its answer is
    read, not a status: a shell gives 1 or 127 for a program it does not
    find, and a host that could not be asked gives a status too."""
    found = f"command -v {shlex.quote(program)} >/dev/null 2>&1"
    done = endpoint._exec_remote_command(
        ["sh", "-c", f"{found} && echo found || echo lacking"],
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    return _text(getattr(done, "stdout", b"")).strip() == "lacking"


def relay_problems(
    endpoint: Any,
    volume: Any,
    method_of: Callable[[Any], Optional[str]],
    open_target: Callable[[Any], Any],
) -> dict[str, str]:
    """Why a target on another host would be refused for a volume on another
    host, by the target's path. Asked before a snapshot is taken.

    The stream of such a pair is sent by the volume's host and received by
    the target's, and this machine passes it on. Neither end may ask for a
    sudo password: the one route that supplies one builds its send on this
    machine. A compressed stream is compressed on the volume's host, so the
    compressor has to be there.

    ``method_of`` gives a target's compression, ``open_target`` an endpoint
    on it, which is prepared, asked one question and closed. A target that
    cannot be opened is not a refusal of this kind: opening it for the
    transfer reports that, for that target alone.
    """
    from ..endpoint.ssh import relay_needs_passwordless_sudo
    from .transfer import COMPRESSION_PROGRAMS

    targets = relayed_targets(volume)
    if not targets:
        return {}
    host = host_of(volume)

    def of_the_source(question: Callable[[], bool]) -> bool:
        try:
            return question()
        except Exception as e:  # noqa: BLE001 - reported by the transfer
            logger.debug("Could not ask %s: %s", host, e)
            return False

    source_asks = of_the_source(lambda: _asks_for_a_password(endpoint))
    found: dict[str, str] = {}
    for target in targets:
        if source_asks:
            found[target.path] = relay_needs_passwordless_sudo(host)
            continue
        method = method_of(target) or "none"
        program = (
            COMPRESSION_PROGRAMS[method]["check"]
            if method in COMPRESSION_PROGRAMS
            else None
        )
        if program and of_the_source(partial(_lacks, endpoint, str(program))):
            found[target.path] = (
                f"compress = {method!r} for {target.path} needs {program} on "
                f"{host}: a stream that goes from one host to another is "
                f"compressed where it is sent, and {program} is not installed "
                "there. Install it, or transfer to this target uncompressed. "
                "Nothing was transferred."
            )
            continue
        far = None
        try:
            # Prepared, so that it connects as the transfer will: with the
            # agent, the key and the password fallback of its configuration.
            far = open_target(target)
            far.prepare()
            if _asks_for_a_password(far):
                found[target.path] = relay_needs_passwordless_sudo(far.hostname)
        except Exception as e:  # noqa: BLE001 - reported when it is opened
            # Not this refusal, and not the volume's: the target fails as any
            # target that cannot be opened does, when it is opened.
            logger.debug("Could not ask %s about sudo: %s", target.path, e)
        finally:
            _close(far)
    return found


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
    return state_of(endpoint, host_of(volume), path)


def state_of(endpoint: Any, host: str, path: str) -> str:
    """What ``path`` is on ``host``: ``DIR``, ``OTHER`` or ``MISSING``.

    ``MISSING`` only when it is known to be absent. A path that cannot be
    looked at, and a check that did not run, are refused: either would
    otherwise read as a volume without snapshots, or as a name that is free
    for a new one.
    """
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


def ensure_snapshot_dir(endpoint: Any, volume: Any) -> None:
    """Make the directory the volume's snapshots go into, where that is
    making one directory below something that is there.

    The rule of this machine, asked of the host: the volume, and the base of
    an absolute ``snapshot_dir``, are locations and are never created; what
    lies below them is, one component at a time and none through a link.
    It is made by the account that connects, with ``mkdir``: btrfs is the one
    program elevated on that host, and a directory is not made with it.
    Where that account may not write below the volume, the refusal names the
    commands that make the directory once and give it to the account, which
    is also what lets it keep the lock store there.
    """
    if has_snapshot_dir(endpoint, volume):
        return
    host = host_of(volume)
    path = volume.remote_snapshot_dir()
    base = _base_of(volume)
    below = posixpath.relpath(path, base)
    if below.startswith(".."):
        raise __util__.AbortError(
            f"{path} on {host}, where the snapshots of {volume.path} are "
            f"expected, does not exist and does not lie below {base}, so it "
            "is not created. Nothing was created."
        )
    steps = []
    current = base
    for component in below.split("/"):
        current = posixpath.join(current, component)
        quoted = shlex.quote(current)
        steps.append(
            f"if [ -L {quoted} ]; then echo LINK; exit 0; fi; "
            # Another run may make it between the look and the mkdir: one
            # that is there afterwards, and no link, was not refused.
            f"if [ ! -d {quoted} ]; then mkdir -m 700 {quoted} 2>/dev/null "
            f"|| {{ [ -d {quoted} ] && [ ! -L {quoted} ]; }} "
            "|| { echo REFUSED; exit 0; }; fi; "
        )
    result = endpoint._exec_remote_command(
        ["sh", "-c", "".join(steps) + "echo MADE"],
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    words = _text(result.stdout).split()
    verdict = words[-1] if words else ""
    if result.returncode == 0 and verdict == "MADE":
        return
    if result.returncode == 0 and verdict == "LINK":
        raise __util__.AbortError(
            f"A component of {path} on {host} is a symbolic link, and the "
            "snapshot directory is not created through one. Nothing was "
            "created."
        )
    if result.returncode != 0 or verdict != "REFUSED":
        raise __util__.AbortError(
            f"Could not create {path} on {host}: the attempt exited "
            f"{result.returncode}. {_text(result.stderr).strip()}".strip()
        )
    raise __util__.AbortError(_not_creatable(endpoint, volume, base))


def _not_creatable(endpoint: Any, volume: Any, base: str) -> str:
    """The snapshot directory is missing and the account may not make it."""
    host = host_of(volume)
    path = volume.remote_snapshot_dir()
    quoted = shlex.quote(path)
    return (
        f"The snapshot directory {path} on {host} does not exist, and the "
        f"account that connects may not create it below {base}. Only btrfs "
        f"is elevated on that host, and a directory is not made with it. "
        f"Create it once, as root on that host: mkdir -p {quoted}; "
        f"chown {shlex.quote(_account(endpoint))} {quoted}; chmod 700 {quoted}. "
        "Nothing was created."
    )


def _account(endpoint: Any) -> str:
    """The account the connection runs as, asked of the host: a URL without
    a user leaves it to ssh, and the command an administrator is given has
    to name it."""
    try:
        done = endpoint._exec_remote_command(
            ["id", "-un"], check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        words = _text(done.stdout).split()
        if done.returncode == 0 and len(words) == 1:
            return words[0]
    except Exception:  # noqa: BLE001 - the name configured is the next best
        pass
    return str(endpoint.config.get("username") or "ACCOUNT")


def _base_of(volume: Any) -> str:
    """What the snapshot directory is created below, and is never created."""
    if posixpath.isabs(volume.snapshot_dir):
        return posixpath.normpath(volume.snapshot_dir)
    return str(volume.remote_path)


def readiness(endpoint: Any, volume: Any) -> list[str]:
    """What would refuse a backup of this volume, as far as it can be found
    without making a directory or a snapshot on its host: for ``doctor``.

    Two things are asked, both of which a backup needs before it creates a
    snapshot. Whether the snapshot directory is there or may be made by the
    account that connects; and whether that account may write the lock store
    in it, or the store may do so elevated (it elevates with ``sudo -n sh``,
    which a rule for btrfs alone refuses). A snapshot that cannot be pinned
    is not taken, so a store that cannot be written is a backup that does
    not run, and it is better said here than found by the timer.

    Whether the store may elevate is found by asking sudo, which records a
    refusal in the host's log; it is asked only where the account cannot
    write by itself. What the store checks when it writes (who owns the
    lock directory, who else may write it) is not repeated here.
    """
    from ..sshutil.lock import LOCK_DIR_NAME, elevation_refused_message

    host = host_of(volume)
    path = volume.remote_snapshot_dir()
    base = _base_of(volume)
    capture: dict[str, Any] = {
        "check": False,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
    }

    def ask(script: str) -> tuple[int, str, str]:
        done = endpoint._exec_remote_command(["sh", "-c", script], **capture)
        words = _text(done.stdout).split()
        return done.returncode, words[-1] if words else "", _text(done.stderr)

    if not has_snapshot_dir(endpoint, volume):
        if posixpath.relpath(path, base).startswith(".."):
            return [
                f"{path} on {host}, where the snapshots of {volume.path} are "
                f"expected, does not exist and does not lie below {base}, so "
                "it is not created."
            ]
        # The nearest directory that is there decides whether the rest can
        # be made below it.
        nearest = posixpath.dirname(path)
        while nearest != base and state_of(endpoint, host, nearest) == "MISSING":
            nearest = posixpath.dirname(nearest)
        quoted = shlex.quote(nearest)
        rc, verdict, err = ask(
            f"if [ -L {quoted} ]; then echo LINK; "
            f"elif [ ! -d {quoted} ]; then echo OTHER; "
            f"elif [ -w {quoted} ] && [ -x {quoted} ]; then echo YES; "
            "else echo NO; fi"
        )
        if nearest != base and rc == 0 and verdict in ("LINK", "OTHER"):
            return [
                f"{nearest} on {host} is not a directory of its own (a link, "
                f"or something else under that name), and {path} is not "
                "created through it."
            ]
        if rc != 0 or verdict not in ("YES", "NO"):
            return [
                f"Could not look at {nearest} on {host}: the check exited "
                f"{rc}. {err.strip()}".strip()
            ]
        return [] if verdict == "YES" else [_not_creatable(endpoint, volume, base)]

    store = posixpath.join(path, LOCK_DIR_NAME)
    quoted_dir, quoted_store = shlex.quote(path), shlex.quote(store)
    rc, verdict, err = ask(
        f"if [ -L {quoted_store} ]; then echo OTHER; "
        f"elif [ -d {quoted_store} ]; then "
        f"if [ -w {quoted_store} ] && [ -x {quoted_store} ]; then echo YES; "
        "else echo NO; fi; "
        f"elif [ -e {quoted_store} ]; then echo OTHER; "
        f"elif [ -w {quoted_dir} ] && [ -x {quoted_dir} ]; then echo YES; "
        "else echo NO; fi"
    )
    if rc != 0 or verdict not in ("YES", "NO", "OTHER"):
        return [
            f"Could not look at the lock store {store} on {host}: the check "
            f"exited {rc}. {err.strip()}".strip()
        ]
    if verdict == "YES":
        return []
    if verdict == "OTHER":
        return [
            f"{store} on {host} is not a directory. It is where the locks of "
            f"the snapshots of {volume.path} are kept, and no snapshot is "
            "taken that cannot be pinned there."
        ]
    done = endpoint._exec_remote_command(
        ["sudo", "-n", "sh", "-c", "echo ELEVATED"], **capture
    )
    if done.returncode == 0 and "ELEVATED" in _text(done.stdout).split():
        return []
    said = elevation_refused_message(store, done.returncode, _text(done.stderr))
    return [
        f"A backup of {volume.path} would be refused before its snapshot is "
        f"taken: on {host}, {said}."
    ]
