"""Shared CLI utilities and argument parsers."""

import argparse
import logging
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .. import __util__
from ..core import remote_source
from ..core.target import parse_target

if TYPE_CHECKING:
    from ..config import Config

logger = logging.getLogger(__name__)


# Filesystems that live in RAM. Naming one in require_mount is always a mistake:
# they are mounted whether or not any drive is attached, so the check can never
# fail, and a backup written to one disappears at reboot after consuming memory.
_MEMORY_BACKED_FILESYSTEMS = frozenset(
    {"tmpfs", "ramfs", "devtmpfs", "proc", "sysfs", "devpts", "cgroup", "cgroup2"}
)


def assert_target_mounted(target_path: str, require_mount: bool | str = True) -> None:
    """Enforce ``require_mount`` for a target. Raises AbortError if unsatisfied.

    THE single mount-check path. It lived in ``cli/transfer.py`` while ``cli/run.py``
    carried two inline copies of its own, and the copies disagreed with it: they
    tested the scheme with ``path.startswith(("ssh://", "raw://", "raw+ssh://"))``,
    which put ``raw://`` on the exempt list. So ``run`` -- the primary command --
    silently skipped the check for a raw target, and a user who set
    ``require_mount = true`` on an unmounted USB raw target got no protection at
    all while being given no indication of it.

    Separate from any command so it can be exercised directly: the inline version
    sat behind a real btrfs source with real snapshots, so nothing tested it and it
    was wrong in both directions.

    Remote targets are exempt -- the README scopes require_mount to local ones, and
    a local mount table says nothing about a remote filesystem.

    ``require_mount`` may be a bool or a mount point:

    ``True``
        the target itself must be a mount point. Unchanged, and unusable when
        several machines back up into subdirectories of one drive -- with the
        drive at /mnt/backup, a target of /mnt/backup/box1 can never satisfy it,
        because is_mounted compares for equality.

    a path
        THAT path must be a mount point, and the target must live at or under it.

    Both halves of the string form are required. Asserting only that
    /mnt/backup is mounted, while writing to /somewhere/else, would pass a check
    that protects nothing -- the point is to prevent a write landing on the root
    filesystem when a specific drive is absent, so the drive being checked has to
    be the drive being written to.
    """
    if not require_mount:
        return

    scheme = parse_target(target_path)
    if scheme.is_remote:
        return

    # Fail CLOSED. Gating on supports_mount_check alone let an unclassifiable
    # target skip the guard entirely -- `raw://mnt/usb/backups` is UNSUPPORTED,
    # yet choose_endpoint happily builds an endpoint writing to /usb/backups. The
    # old code refused it (for the wrong reason); skipping the check would write
    # the backup to the root filesystem and then prune the source as though it
    # had succeeded, which is the exact accident require_mount exists to prevent.
    # supports_mount_check is true only for LOCAL and RAW, and neither can carry
    # an empty path, so this covers the Path("") -> Path(".") hazard as well.
    if not scheme.supports_mount_check:
        raise __util__.AbortError(
            f"Target {target_path} requires a mount check but its path cannot "
            f"be determined" + (f": {scheme.reason}" if scheme.reason else ".")
        )

    # The filesystem path, not the URI. This branch also covers raw:// now: an
    # unmounted USB raw target is exactly the case require_mount exists for, and
    # Path("raw:///mnt/usb") could never be a mount point, so the check aborted
    # every raw transfer instead of guarding it.
    resolved = Path(scheme.path).resolve()

    if isinstance(require_mount, str):
        expected = Path(require_mount).resolve()

        # Vacuity is decided HERE, after resolve(), because that is where the
        # value acquires its meaning. The loader also refuses this, but only the
        # gate sees the resolved path: "/.", "/..", "/mnt/.." and any number of
        # other spellings all resolve to "/", and a lexical check on the raw
        # string lets every one of them through. Root is always mounted and every
        # path is under it, so such a value passes unconditionally -- a check that
        # reports success while protecting nothing, which is the same failure the
        # containment test below refuses from the other direction.
        #
        # Checking here also covers a TargetConfig built in code, which never
        # passes through the loader at all.
        if expected == Path("/"):
            raise __util__.AbortError(
                f"require_mount = {require_mount!r} resolves to / , which would "
                f"always pass: the root filesystem is always mounted and every "
                f"target is under it, so the check would protect nothing. Name "
                f"the mount point the target actually lives under, or use true to "
                f"require the target itself to be a mount point."
            )

        if not resolved.is_relative_to(expected):
            raise __util__.AbortError(
                f"Target {target_path} is not inside {require_mount}, which "
                f"require_mount says must be mounted. As written the check would "
                f"confirm a drive that this target is not written to, so it would "
                f"report success while protecting nothing. Point require_mount at "
                f"the mount the target lives under, or set it to true to require "
                f"the target itself to be a mount point."
            )
        if not __util__.is_mounted(expected):
            raise __util__.AbortError(
                f"{require_mount} is not mounted, so {target_path} cannot be "
                f"written to the drive it names. Ensure the drive is connected "
                f"and mounted, or set require_mount = false."
            )

        # A memory-backed filesystem is never the drive an operator means, and
        # naming one produces a check that always passes. This is not academic:
        # /run is tmpfs and always mounted, and udisks2 mounts removable drives
        # under /run/media/<user>/<label> -- so require_mount = "/run" confirms a
        # filesystem that is present precisely when the drive is ABSENT, and the
        # backup is written into RAM. The containment test cannot catch it,
        # because the target genuinely is under /run.
        info = __util__.get_mount_info(expected)
        fs_type = (info or {}).get("fs_type", "")
        if fs_type in _MEMORY_BACKED_FILESYSTEMS:
            raise __util__.AbortError(
                f"require_mount names {require_mount}, which is a {fs_type} "
                f"filesystem held in memory, not the drive you mean. It is always "
                f"mounted, so the check would always pass -- and with the drive "
                f"absent the backup would be written into RAM. Name the mount "
                f"point of the drive itself, such as "
                f"/run/media/<user>/<volume-label>."
            )

        logger.debug("Mount check passed for %s (under %s)", target_path, expected)
        return

    if not __util__.is_mounted(resolved):
        # Say which case this is. `require_mount = true` requires the TARGET to be
        # a mount point, so a subdirectory of a correctly-connected drive fails
        # here -- and the generic message then tells the operator to connect a
        # drive that is already connected, or to switch the safety check off.
        # That is the most likely thing to be read after an upgrade, because
        # raw:// targets were exempt from this check before and are not now.
        mounted_ancestor = next(
            (
                str(parent)
                for parent in resolved.parents
                if parent != Path("/") and __util__.is_mounted(parent)
            ),
            None,
        )
        if mounted_ancestor:
            raise __util__.AbortError(
                f"Target {target_path} is not itself a mount point, which is what "
                f"require_mount = true asks for. {mounted_ancestor} IS mounted, "
                f"and the target is inside it -- if that is the drive you mean, "
                f'use require_mount = "{mounted_ancestor}" instead, which checks '
                f"that drive and allows the target to be a subdirectory of it."
            )
        raise __util__.AbortError(
            f"Target {target_path} is not mounted. "
            f"Ensure the drive is connected and mounted, or set require_mount = false."
        )
    logger.debug("Mount check passed for %s", target_path)


def report_transfer_outcome(
    log: logging.Logger, target_path: str, transferred_count: int, indent: str = ""
) -> None:
    """Say what a target's successful transfer did, in one voice for every
    command and both pipelines.

    An empty plan is a destination that already holds every snapshot, not a
    delivery of nothing: the two are told apart here so that no caller says
    "Transferred 0 snapshot(s)" where another says "already up to date".
    """
    if transferred_count == 0:
        log.info("%s%s is already up to date", indent, target_path)
    else:
        log.info(
            "%sTransferred %d snapshot(s) to %s", indent, transferred_count, target_path
        )


def report_transfer_failure(
    log: logging.Logger, target_path: str, exc: BaseException, indent: str = ""
) -> None:
    """Say how a target's transfer failed, reading the outcome the transfer
    attached to its exception (``operations._raise_transfer_failures``) so a
    run that delivered three of five snapshots is reported as one, and a run
    that delivered nothing is not.
    """
    if isinstance(exc, __util__.AbortError):
        partial = getattr(exc, "result", None)
        if partial is not None and getattr(partial, "transferred", None):
            log.error(
                "%sTransfer to %s aborted after %d of %d snapshot(s): %s",
                indent,
                target_path,
                partial.transferred_count,
                partial.attempted,
                exc,
            )
        else:
            log.error("%sTransfer to %s aborted: %s", indent, target_path, exc)
    else:
        log.error("%sTransfer to %s failed: %s", indent, target_path, exc)


def report_optional_target_skipped(
    log: logging.Logger, target_path: str, exc: BaseException, indent: str = ""
) -> None:
    """A target declared ``optional`` could not be prepared: reported, and
    counted by no caller, which is what the option promises."""
    log.warning("%sSkipping optional target %s: %s", indent, target_path, exc)


def report_no_transfers_ran(
    log: logging.Logger, skipped: int, indent: str = ""
) -> None:
    """Say that a run reached no target because every one was declared
    optional and every one was away: a success that moved nothing, told apart
    from a run whose targets were all up to date."""
    log.warning(
        "%sNo transfers ran: all %d target(s) were skipped as optional", indent, skipped
    )


def report_prepare_failure(
    log: logging.Logger, target_path: str, exc: BaseException, indent: str = ""
) -> None:
    """A target that is not optional could not be prepared: a failure, said
    before anything was sent."""
    log.error("%sFailed to prepare destination %s: %s", indent, target_path, exc)


def space_options_from_args(args: argparse.Namespace) -> dict[str, Any]:
    """Space-check transfer options derived from the parsed CLI flags.

    Without threading these, ``--no-check-space``/``--force``/``--safety-margin`` are
    dead flags: ``send_snapshot`` defaults ``check_space=True`` and ``force=False``, so
    the destination space preflight always runs and can never be bypassed -- which bites
    hardest on raw targets, whose size estimate is conservative and can refuse a
    transfer that would actually fit. Merge the result into the transfer ``options``
    dict so the flags take effect (the default -- no flags -- reproduces today's
    always-check behavior)."""
    opts: dict[str, Any] = {
        "check_space": not getattr(args, "no_check_space", False),
        "force": getattr(args, "force", False),
    }
    margin = getattr(args, "safety_margin", None)
    if margin is not None:
        opts["safety_margin"] = margin
    return opts


def is_interactive() -> bool:
    """Check if we're running in an interactive terminal.

    Returns True if stdout is a TTY, which typically means
    a human is watching and progress bars are appropriate.

    Returns:
        True if running interactively
    """
    return sys.stdout.isatty()


def should_show_progress(args: argparse.Namespace) -> bool:
    """Determine if progress bars should be shown.

    Logic:
    - If --progress is set, always show
    - If --no-progress is set, never show
    - Otherwise, auto-detect based on TTY

    Args:
        args: Parsed command line arguments

    Returns:
        True if progress should be shown
    """
    # Explicit flags take precedence
    if getattr(args, "progress", False):
        return True
    if getattr(args, "no_progress", False):
        return False

    # Quiet mode implies no progress
    if getattr(args, "quiet", False):
        return False

    # Auto-detect based on TTY
    return is_interactive()


def add_progress_args(parser: argparse.ArgumentParser) -> None:
    """Add progress-related arguments to a parser."""
    group = parser.add_argument_group("Progress options")
    mutex = group.add_mutually_exclusive_group()
    mutex.add_argument(
        "--progress",
        action="store_true",
        help="Show progress bars (default when running in terminal)",
    )
    mutex.add_argument(
        "--no-progress",
        action="store_true",
        help="Disable progress bars (default when not in terminal)",
    )


def create_global_parser() -> argparse.ArgumentParser:
    """Create a parser with global options that can be used as a parent."""
    parser = argparse.ArgumentParser(add_help=False)
    add_verbosity_args(parser)
    return parser


def add_verbosity_args(parser: argparse.ArgumentParser) -> None:
    """Add verbosity-related arguments to a parser."""
    group = parser.add_argument_group("Output options")
    group.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Enable verbose output",
    )
    group.add_argument(
        "-q",
        "--quiet",
        action="store_true",
        help="Suppress non-essential output",
    )
    group.add_argument(
        "--debug",
        action="store_true",
        help="Enable debug output",
    )
    group.add_argument(
        "--btrfs-debug",
        action="store_true",
        help="Run btrfs send and receive with -vv and log every line they print, "
        "one per file operation; implies --debug. Same as [global] btrfs_debug",
    )


def add_compressed_data_arg(parser: argparse.ArgumentParser) -> None:
    """Add ``--compressed-data`` to a parser: one spelling for every parser
    that carries the global flags."""
    group = parser.add_argument_group("Transfer options")
    group.add_argument(
        "--compressed-data",
        action="store_true",
        help="Run btrfs send with --compressed-data: data that is compressed on "
        "the filesystem is sent as stored, in send stream v2. Needs btrfs-progs "
        "6.0 or later on every sender and receiver and Linux 6.0 or later on "
        "the sender; checked before anything is sent. Same as "
        "[global] compressed_data",
    )


def get_log_level(args: argparse.Namespace) -> str:
    """Determine the console log level from the command line.

    The command line decides first; without a flag the environment's
    ``BTRFS_BACKUP_LOG_LEVEL`` decides; without that, INFO. The
    configuration's ``quiet`` / ``verbose`` / ``btrfs_debug`` are applied
    afterwards by ``apply_config_verbosity``, once the configuration is
    read, and they win over the environment but not over a flag
    (``config_log_level``). So: flags, then configuration, then environment,
    then the default.

    Args:
        args: Parsed command line arguments

    Returns:
        Log level string (DEBUG, INFO, WARNING, ERROR)
    """
    # --btrfs-debug implies --debug: its lines are logged at DEBUG, so at any
    # other level they would be produced and dropped and the option would do
    # nothing visible -- which is what it did for years with stderr at DEVNULL.
    if getattr(args, "debug", False) or getattr(args, "btrfs_debug", False):
        return "DEBUG"
    elif getattr(args, "quiet", False):
        return "WARNING"
    elif getattr(args, "verbose", False):
        return "DEBUG"
    from ..__logger__ import environment_log_level

    return environment_log_level() or "INFO"


def add_fs_checks_args(parser: argparse.ArgumentParser) -> None:
    """Add filesystem check arguments to a parser.

    Adds --fs-checks with choices (auto, strict, skip) and --no-fs-checks
    as a convenience alias for --fs-checks=skip.
    """
    group = parser.add_argument_group("Filesystem check options")
    group.add_argument(
        "--fs-checks",
        choices=["auto", "strict", "skip"],
        default="auto",
        help="Filesystem verification mode: 'auto' (warn and continue), "
        "'strict' (error on failure), 'skip' (no checks). Default: auto",
    )
    group.add_argument(
        "--no-fs-checks",
        action="store_const",
        const="skip",
        dest="fs_checks",
        help="Skip btrfs subvolume verification (alias for --fs-checks=skip)",
    )


def add_ssh_hostkey_arg(parser: argparse.ArgumentParser) -> None:
    """Add the ``--ssh-host-key-policy`` argument to an ssh-capable parser.

    ``default=None`` so that an unset flag never overrides a config-file setting -- the
    handler only threads it into endpoint kwargs when the operator passed it explicitly.
    """
    parser.add_argument(
        "--ssh-host-key-policy",
        choices=["accept-new", "strict"],
        default=None,
        help="SSH host-key verification for this run: 'accept-new' (trust first contact, "
        "reject a changed key) or 'strict' (known_hosts-only, reject an unknown host). "
        "Overrides the target config.",
    )


def add_remote_lock_arg(parser: argparse.ArgumentParser) -> None:
    """Add ``--skip-remote-lock`` to a parser that touches a remote target.

    Locking is the default and a target that cannot record a lock stops the
    operation, because continuing would run it unprotected while a prune
    elsewhere is free to delete what is being read.

    That default is wrong for one real setup: a destination the operator can
    read but not write, where no lock can be recorded and none is needed
    because nothing here will be deleting either. This flag is how that
    operator says so explicitly. It is deliberately not a config-file default
    for a whole site -- the risk is per-run and should be visible in the
    command that takes it.

    ``default=None`` so an unset flag never overrides a target's own setting.
    """
    parser.add_argument(
        "--skip-remote-lock",
        action="store_true",
        default=None,
        help="Proceed even if a lock cannot be recorded on the remote target. "
        "Only safe when nothing else can prune this target during the run.",
    )


def get_fs_checks_mode(args: argparse.Namespace) -> str:
    """Get the filesystem checks mode from parsed arguments.

    Args:
        args: Parsed command line arguments

    Returns:
        One of "auto", "strict", or "skip"
    """
    return getattr(args, "fs_checks", "auto") or "auto"


def btrfs_debug_enabled(args: argparse.Namespace | None, config=None) -> bool:
    """Whether btrfs send and receive run with -vv and their output is logged.

    On when the command line says ``--btrfs-debug`` or the configuration says
    ``[global] btrfs_debug = true``. The ONE place the answer comes from: every
    command that builds endpoint kwargs asks here, so the modern CLI cannot go
    back to hard-coding False the way nine of them did while legacy mode had
    the option to itself.
    """
    if args is not None and getattr(args, "btrfs_debug", False):
        return True
    global_config = getattr(config, "global_config", None)
    return bool(getattr(global_config, "btrfs_debug", False))


def compressed_data_enabled(args: argparse.Namespace | None, config=None) -> bool:
    """Whether every ``btrfs send`` runs with ``--compressed-data``: the one
    answer for every command, from the flag or from ``[global]
    compressed_data``.

    A command that holds no ``Config`` passes what ``apply_configured_verbosity``
    read for it; passing nothing means "no configuration".
    """
    if args is not None and getattr(args, "compressed_data", False):
        return True
    return bool(
        getattr(getattr(config, "global_config", None), "compressed_data", False)
    )


def config_log_level(args: argparse.Namespace | None, config=None) -> str | None:
    """The console level the configuration asks for, or None to leave it be.

    The command line decides first: any of ``--debug``, ``--btrfs-debug``,
    ``-q`` or ``-v`` means the operator chose for this run, and the
    configuration is not consulted. Otherwise ``[global]`` decides, in the order
    the flags use: ``btrfs_debug`` (its lines are logged at DEBUG, so it is
    only visible there), then ``quiet``, then ``verbose``.
    """
    if args is not None and any(
        getattr(args, flag, False)
        for flag in ("debug", "btrfs_debug", "quiet", "verbose")
    ):
        return None
    global_config = getattr(config, "global_config", None)
    if global_config is None:
        return None
    if getattr(global_config, "btrfs_debug", False):
        return "DEBUG"
    if getattr(global_config, "quiet", False):
        return "WARNING"
    if getattr(global_config, "verbose", False):
        return "DEBUG"
    return None


def apply_config_verbosity(args: argparse.Namespace | None, config=None) -> None:
    """Apply ``[global] quiet`` / ``verbose`` / ``btrfs_debug`` to the console.

    Called by every command right after it loads its configuration. The logger
    is created from the command line before the configuration exists, so
    without this the three settings were parsed and never read. Only the
    console changes; a configured ``log_file`` keeps its own level.
    """
    level = config_log_level(args, config)
    if level is not None:
        from ..__logger__ import set_console_level

        set_console_level(level)


def load_configured(
    config_path: str | None = None, *, quiet: bool = False
) -> "Config | None":
    """The configuration a command that takes a location (``restore``,
    ``verify``, ``snapper``) reads for its ``[global]`` settings, or None.

    Best-effort: no configuration is None, and one that is missing or does not
    load is None too -- a convenience lookup must not be the reason a restore
    cannot start. That is said at WARNING, since the settings it holds are then
    not applied, and ``compressed_data`` is one that decides what is sent.
    ``quiet`` says it at DEBUG instead, for a second lookup of a configuration
    the command has already reported on (``apply_configured_verbosity``).
    """
    from ..config import ConfigError, find_config_file, load_config

    try:
        path = find_config_file(config_path)
        if path is None:
            return None
        config, _warnings = load_config(path)
        return config
    except (ConfigError, OSError) as e:
        logger.log(
            logging.DEBUG if quiet else logging.WARNING,
            "Configuration not read, its settings not applied: %s",
            e,
        )
        return None


def apply_configured_verbosity(
    args: argparse.Namespace | None, *, default_locations: bool = False
) -> "Config | None":
    """Apply ``[global] quiet`` / ``verbose`` / ``btrfs_debug`` for a command
    that reads the configuration without keeping it, and return what was read.

    The direct-mode commands -- ``restore`` on a location, ``verify``,
    ``estimate`` on paths, ``snapper list/backup/status`` -- read the
    configuration for a ``timestamp_format`` or a target's ssh options and
    let it go, so ``apply_config_verbosity`` had no object to be given and
    those commands were the exception to "every command that reads a
    configuration applies them". This finds and loads the configuration the
    same way they do (the operator's ``-c``, else the default locations) and
    applies it. A configuration that is missing or does not load changes
    nothing here, as those commands already tolerate that, and is said once,
    here (``load_configured``). The command uses what is returned for its
    other ``[global]`` settings rather than reading the file again.

    ``default_locations`` reads the default locations alone, for a command
    whose ``config`` is not a configuration file: ``snapper``'s is a snapper
    config name (``snapper backup root``, ``snapper list -c root``), and the
    global ``-c`` does not reach its subcommands
    (``_keep_global_options_across_subcommands`` in ``cli.dispatcher``). Read
    as a path, ``root`` is a configuration file that is not there.
    """
    path = None if default_locations else getattr(args, "config", None)
    config = load_configured(path)
    if config is not None:
        apply_config_verbosity(args, config)
    return config


def get_timestamp_format(config=None) -> str:
    """Return the configured snapshot ``timestamp_format`` or the built-in default.

    Endpoints consume this through their config dict so snapshot naming and
    parsing honor the user's ``[global] timestamp_format``. When no config (or
    no global section) is available, the built-in ``DATE_FORMAT`` is used.

    Args:
        config: A loaded ``Config`` object, or ``None``.

    Returns:
        A strftime format string.
    """
    global_config = getattr(config, "global_config", None)
    fmt = getattr(global_config, "timestamp_format", None)
    return fmt or __util__.DATE_FORMAT


def resolve_timestamp_format(
    explicit: str | None = None, config_path: str | None = None
) -> str:
    """Resolve the snapshot timestamp_format for direct-mode commands.

    ``verify`` and ``restore`` operate on a location argument and may have no
    config object, so without this they parse snapshot names with only the
    default format and silently skip custom-named snapshots. An explicit
    ``--timestamp-format`` wins; otherwise honor ``[global] timestamp_format``
    from the config; else the built-in default.

    ``config_path`` is the operator's ``-c``. It used to be ignored: the lookup
    passed None and DISCOVERED a config from the default locations instead, so a
    timestamp_format set in the file actually named on the command line was
    silently replaced by the default. A pool named under that format then parsed
    as nothing, and `restore` reported the location as holding no snapshots --
    while advising a prefix that did not exist. That is the wrong answer to give
    anyone, and `restore` is the command people run when something has already
    gone wrong.
    """
    if explicit:
        return explicit
    try:
        from ..config import find_config_file, load_config

        path = find_config_file(config_path)
        if path is not None:
            config, _ = load_config(path)
            return get_timestamp_format(config)
    except Exception:
        pass
    return __util__.DATE_FORMAT


def thread_raw_encryption(kwargs: dict, target) -> None:
    """Copy a target's raw-encryption settings into an endpoint config dict.

    Ensures ``choose_endpoint`` can pass encrypt/gpg_recipient/gpg_keyring/
    openssl_cipher to a raw endpoint. Without this the fields are dropped and a
    raw target configured for encryption writes plaintext. The values are passed
    to ``choose_endpoint`` for every target but only applied when building a raw
    endpoint (non-raw endpoints drop them via the base config whitelist), so this
    is harmless for ssh/local btrfs targets. Pair with
    ``endpoint.assert_encryption_applied`` after building the endpoint for a
    fail-closed guarantee.
    """
    kwargs["encrypt"] = getattr(target, "encrypt", "none")
    kwargs["gpg_recipient"] = getattr(target, "gpg_recipient", None)
    kwargs["gpg_keyring"] = getattr(target, "gpg_keyring", None)
    kwargs["openssl_cipher"] = getattr(target, "openssl_cipher", None)


def thread_ssh_target_config(kwargs: dict, target) -> None:
    """Copy a target's SSH connection settings into an endpoint config dict.

    The single source of truth for turning a ``TargetConfig``'s ``ssh_*`` fields
    into the keys ``choose_endpoint`` / the endpoints consume. Previously each CLI
    command (run, transfer, prune, status, list, estimate) threaded these inline
    and INCONSISTENTLY:

    * ``ssh_port`` was dropped everywhere -- a non-default ``ssh_port`` in the
      config never reached ``ssh -p`` (the endpoint fell back to 22), so a target
      on a non-standard port silently failed to connect.
    * ``prune``/``status``/``list`` set only sudo/host-key-policy/password-fallback
      and dropped ``ssh_key``/``ssh_auth_sock`` entirely, so those read-only remote
      operations could not authenticate with a configured key file.
    * The identity file must be threaded under BOTH names: the btrfs ``SSHEndpoint``
      reads ``ssh_identity_file`` while the ``SSHRawEndpoint`` (raw+ssh) reads
      ``ssh_key``. Some sites set only one, so a raw+ssh target with a configured
      key silently used the default identity.

    Threading the full set here, once, fixes all three classes at every call site.
    ``port`` is always set; ``choose_endpoint`` gives a URL-embedded port
    (``ssh://host:2222/``) precedence over it, so this is the target-level default,
    not an override. Harmless for local targets (dropped by the base config
    whitelist).
    """
    kwargs["port"] = getattr(target, "ssh_port", 22)
    kwargs["ssh_sudo"] = getattr(target, "ssh_sudo", False)
    kwargs["skip_remote_lock"] = getattr(target, "skip_remote_lock", False)
    kwargs["ssh_host_key_policy"] = getattr(target, "ssh_host_key_policy", "accept-new")
    kwargs["ssh_password_fallback"] = getattr(target, "ssh_password_auth", True)
    ssh_key = getattr(target, "ssh_key", None)
    if ssh_key:
        # SSHEndpoint reads ssh_identity_file; SSHRawEndpoint reads ssh_key.
        kwargs["ssh_identity_file"] = ssh_key
        kwargs["ssh_key"] = ssh_key
    ssh_auth_sock = getattr(target, "ssh_auth_sock", None)
    if ssh_auth_sock:
        kwargs["ssh_auth_sock"] = ssh_auth_sock


def local_volume_path(volume, what: str) -> Path:
    """The volume's path on this machine, for a command that works here.

    The one place a volume's path becomes a local ``Path``. A volume on
    another host is refused: resolved here, its URL is a relative path that
    does not exist, and its path alone (``/home``) names another subvolume, the
    one this machine has there.
    """
    if remote_source.is_remote(volume):
        raise __util__.AbortError(remote_source.refusal(volume, what))
    return Path(volume.path).resolve()


def dry_run_snapshot_dir_problems(volume, what: str) -> list[str]:
    """What a dry run says would refuse this volume's source.

    A volume on another host is not examined: a dry run opens no connection.
    Which of its targets are not served is known without one, and is said
    beside the targets (``core.remote_source.unserved_targets``).
    """
    if remote_source.is_remote(volume):
        return []
    return __util__.snapshot_dir_problems(
        volume.snapshot_dir,
        Path(volume.path).resolve(),
        volume.snapshot_dir_subvolume,
    )


def open_remote_source(
    volume, endpoint_kwargs: dict, *, write: bool = False, create: bool = False
) -> tuple[Any, bool]:
    """The endpoint on a remote volume's snapshots, and whether there are any.

    For a volume whose path is ``ssh://``: connected, the volume established
    as a subvolume on its host and its snapshot directory as the one the
    configuration names (``core.remote_source.check``). The second value is
    False when the directory is not there yet, which a volume that was never
    backed up is allowed; listing it would fail instead of finding nothing.

    As it is, for the commands that read: nothing is written on the host.
    ``write`` opens the source of a backup instead, whose pins are owed
    beyond this process and whose snapshots may be created and deleted.
    ``create`` also makes the snapshot directory where it may be made
    (``core.remote_source.ensure_snapshot_dir``), for the commands that take
    a snapshot.
    """
    from .. import endpoint

    kwargs = dict(endpoint_kwargs)
    kwargs["path"] = volume.remote_snapshot_dir()
    kwargs["snapshot_folder"] = kwargs["path"]
    kwargs["backup_source" if write or create else "read_only"] = True
    thread_ssh_target_config(kwargs, volume)
    source_endpoint = endpoint.choose_endpoint(volume.path, kwargs, source=True)
    source_endpoint.prepare()
    remote_source.check(source_endpoint, volume)
    if create:
        remote_source.ensure_snapshot_dir(source_endpoint, volume)
        return source_endpoint, True
    return source_endpoint, remote_source.has_snapshot_dir(source_endpoint, volume)


def refuse_remote_to_remote(volume, target) -> None:
    """Refuse a target on another host for a volume on another host.

    The stream of such a pair has to pass through this machine from one ssh
    connection into another, which is not built yet. A local btrfs target,
    ``raw://`` and ``raw+ssh://`` are served. Raised per target, so the
    volume's other targets are still served.
    """
    from ..core.target import TargetKind

    if not remote_source.is_remote(volume):
        return
    if parse_target(target.path).kind is TargetKind.SSH:
        raise __util__.AbortError(remote_source.target_refusal(volume, target.path))


def snapper_destination_options(
    config,
    target,
    compress_override: str | None = None,
    *,
    compressed_data: bool = False,
) -> dict[str, Any]:
    """The endpoint options for a snapper volume's destination ``target``.

    One builder for every command that opens a snapper destination -- ``run``
    to transfer and prune, ``prune`` to prune -- so they open the same endpoint
    with the same connection, encryption and compression settings and see the
    same backups. A snapper destination has no snapshot prefix (its backups are
    numbered slots), and the transfer stall timeout is a global setting that
    the per-target helpers do not thread.

    ``compressed_data`` reaches the send through the destination: the transfer
    layer builds the sending source from it (``_create_snapper_snapshot_wrapper``).
    """
    options: dict[str, Any] = {
        "path": target.path,
        "snap_prefix": "",
        "timestamp_format": get_timestamp_format(config),
        "transfer_stall_timeout": config.global_config.transfer_stall_timeout,
        "compressed_data": compressed_data,
    }
    thread_ssh_target_config(options, target)
    thread_raw_encryption(options, target)
    thread_raw_compression(options, target, compress_override)
    return options


def thread_raw_compression(kwargs: dict, target, override: str | None = None) -> None:
    """Thread the EFFECTIVE compression into an endpoint config dict.

    The mirror of ``thread_raw_encryption`` for compression. Without this, a raw
    target's ``compress`` is dropped from the endpoint config and instead applied
    by the generic *transfer layer* -- which is invisible to the raw ``.meta``
    sidecar, so the sidecar records ``compress: null`` while the stream is actually
    compressed. Restore then does not decompress and the backup is UNRESTORABLE.
    Threading it here makes the raw endpoint own compression (in its own
    ``send|compress|encrypt>file`` pipeline) and RECORD it in the sidecar, so
    restore can reverse it. ``send_snapshot`` separately suppresses the
    transfer-layer stage for raw destinations so the stream is never
    double-compressed.

    The effective value is the CLI ``--compress`` ``override`` if given, else the
    target's configured ``compress`` -- the SAME expression the transfer options
    use -- so a ``--compress`` override actually compresses a raw target (not just
    non-raw ones) instead of being silently dropped. Harmless for non-raw targets
    (dropped by the base config whitelist). After threading, feed the resulting
    ``kwargs["compress"]`` to ``endpoint.assert_compression_applied`` so the guard
    checks the effective value that was requested, not a possibly-different config
    value (otherwise the guard is tautological and cannot catch a dropped override).
    """
    kwargs["compress"] = override or getattr(target, "compress", None)


def resolve_snapshot_dir(
    configured: str, source_path: Path, *, subvolume: str | None = None
) -> Path:
    """Return the directory snapshots are stored in, refusing an absent base.

    ``snapshot_dir`` may be relative to the source (the ``.snapshots`` default)
    or an absolute path somewhere else, which is how an operator moves snapshots
    off the root filesystem onto a bigger disk. The absolute form is the one
    that bites: the whole tree was created with ``parents=True``, so when that
    disk was not mounted the snapshots were written to the root filesystem
    instead -- and they SUCCEED there, because a btrfs snapshot only needs to
    share a filesystem with its source, which on a btrfs root it does. The
    operator moved snapshots away from root precisely to stop filling it, and
    an unmounted disk quietly put them back.

    So an absolute base must already exist. The per-source directory BELOW it is
    still created, which keeps first use working on a mounted disk. A relative
    snapshot_dir is unaffected: it resolves under the source, which the endpoint
    has already established is there.

    A mount point with nothing mounted on it exists, and passes that. So the
    directory, relative or absolute, must also be the place the configuration
    means (``__util__.snapshot_dir_mismatch``). ``subvolume`` is the volume's
    ``snapshot_dir_subvolume``; every caller passes it, the readers too, since
    the snapshots of an unmounted subvolume read as gone.
    """
    configured_path = Path(configured)
    if not configured_path.is_absolute():
        full = (source_path / configured_path).resolve()
        problem = __util__.snapshot_dir_mismatch(full)
        if problem is not None:
            raise __util__.AbortError(f"{problem} Nothing was created.")
        return full

    if not configured_path.is_dir():
        # The one diagnosis every missing backup location gets, plus the
        # consequence particular to this one: a btrfs snapshot only has to
        # share a filesystem with its source, so a base built on the root
        # filesystem would take the snapshots there and report success.
        raise __util__.AbortError(
            __util__.missing_backup_location_message("snapshot_dir", configured_path)
            + " Snapshots would otherwise be written to the filesystem holding "
            "the source."
        )
    full = (configured_path / source_path.name).resolve()
    problem = __util__.snapshot_dir_mismatch(full, configured_path, subvolume)
    if problem is not None:
        raise __util__.AbortError(f"{problem} Nothing was created.")
    return full


def create_snapshot_dir(
    configured: str, source_path: Path, *, subvolume: str | None = None
) -> Path:
    """Resolve the snapshot directory and create what may be created below it.

    The commands that WRITE snapshots (run, snapshot) go through this; the ones
    that only read go through resolve_snapshot_dir. Two backup locations are
    involved and both must already exist: the source volume, and for an
    absolute snapshot_dir its base. Only what lies BELOW a base is created,
    one component at a time (``__util__.create_below``), so nothing here can
    build a missing base.

    The order matters. The directory used to be created with ``parents=True``
    before anyone had looked at the source, so a volume whose path was not
    there -- an unmounted data disk, a typo in ``path`` -- had its snapshot
    tree built on the root filesystem first, and from then on the source
    EXISTED as a plain directory, which is what every later check saw.
    """
    if not source_path.is_dir():
        raise __util__.AbortError(
            __util__.missing_backup_location_message("Source volume", source_path)
        )
    full = resolve_snapshot_dir(configured, source_path, subvolume=subvolume)
    configured_path = Path(configured)
    if configured_path.is_absolute():
        # resolve_snapshot_dir has established the base; the per-source
        # directory is the one component below it.
        __util__.create_below(
            configured_path, source_path.name, mode=0o700, what="snapshot_dir"
        )
        return full
    base = source_path.resolve()
    if full == base or full.is_relative_to(base):
        __util__.create_below(
            base, str(full.relative_to(base)), mode=0o700, what="Source volume"
        )
        return full
    # A relative snapshot_dir that climbs out of the source ("../snapshots")
    # names a place outside the one base that was verified, so it is treated
    # exactly like an absolute one: it must be there already.
    if not full.is_dir():
        raise __util__.AbortError(
            __util__.missing_backup_location_message("snapshot_dir", full)
        )
    return full
