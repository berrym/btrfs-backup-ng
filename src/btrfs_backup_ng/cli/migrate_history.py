"""migrate-history command: move a volume's snapshots out of the volume."""

import argparse
import logging
import os
import re
import shlex
import stat
import tomllib
from contextlib import closing
from pathlib import Path

from .. import __util__
from ..__logger__ import create_logger
from ..config import Config, ConfigError, find_config_file, load_config
from ..config.schema import VolumeConfig
from ..core import remote_source
from ..core.migrate import (
    HistoryMigration,
    MigrationRefused,
    Plan,
    copy_acls,
    refuse_links,
)
from ..core.toplevel import mounted_top_level
from .common import (
    apply_config_verbosity,
    get_log_level,
    get_timestamp_format,
    resolve_snapshot_dir,
)
from .run import _run_lock

logger = logging.getLogger(__name__)


def execute_migrate_history(args: argparse.Namespace) -> int:
    """Execute the migrate-history command.

    Returns:
        0 when what was asked is done (or would be, with --dry-run), 1 when it
        was refused or failed. Every refusal says what it found and what to do.
    """
    create_logger(False, level=get_log_level(args))
    removing = bool(args.remove_originals)
    if removing and args.update_config:
        raise MigrationRefused(
            "--update-config goes with --to. The originals are only removed once "
            "the configuration already names the new place."
        )
    found = find_config_file(getattr(args, "config", None))
    if found is None:
        raise MigrationRefused(
            "No configuration file found. The snapshots to move are the ones a "
            "configured volume keeps; name the file with -c FILE."
        )
    config_path = Path(found)
    try:
        config, _warnings = load_config(config_path)
    except ConfigError as e:
        raise MigrationRefused(f"Cannot use {config_path}: {e}") from e
    apply_config_verbosity(args, config)

    volumes = _configured_volumes(config, args.volume)
    if os.geteuid() != 0:
        raise MigrationRefused(
            "This needs root: it mounts the top level of the filesystem. Run the "
            f"same command with sudo, adding -c {shlex.quote(str(config_path))} if "
            "root would not find that file by itself."
        )
    source = Path(volumes[0].path).resolve()
    configured = [_configured_dir(volume, source) for volume in volumes]
    base = _destination(args.to, volumes, removing)
    _refuse_a_shared_directory(config, source, base / source.name)

    try:
        with _run_lock(config_path), mounted_top_level(source) as top:
            with closing(
                HistoryMigration(
                    top,
                    source,
                    list(dict.fromkeys(v.snapshot_prefix for v in volumes)),
                    get_timestamp_format(config),
                    base,
                    configured,
                )
            ) as migration:
                if not (migration.sources or migration.absent) and (
                    removing or migration.directory in configured
                ):
                    raise MigrationRefused(
                        f"There is nothing to move: snapshot_dir already is "
                        f"{base}, and nothing there says that snapshots of "
                        f"{volumes[0].path} were copied from anywhere else. If "
                        "there are older ones elsewhere, set snapshot_dir back "
                        "to that directory, run this again with --to, and then "
                        "change it. Nothing was changed."
                    )
                try:
                    if removing:
                        return _remove(migration, args.dry_run)
                    return _copy(migration, volumes, config_path, args)
                except __util__.AbortError as e:
                    raise type(e)(migration.in_user_terms(str(e))) from e
    except RuntimeError as e:
        # The run lock: a backup with this configuration is in progress.
        raise MigrationRefused(str(e)) from e


def _configured_volumes(config: Config, path: str) -> list[VolumeConfig]:
    """Every entry for this volume: one path can be listed more than once, each
    with a snapshot_prefix of its own."""
    wanted = os.path.realpath(path)
    found = [
        v
        for v in config.volumes
        if v.path == path or os.path.realpath(v.path) == wanted
    ]
    if not found:
        raise MigrationRefused(
            f"Volume {path} is not in the configuration. Its volumes are: "
            + (", ".join(v.path for v in config.volumes) or "none")
        )
    for volume in found:
        if remote_source.is_remote(volume):
            raise MigrationRefused(remote_source.refusal(volume, "`migrate-history`"))
    native = [v for v in found if not v.is_snapper_source()]
    if not native:
        raise MigrationRefused(
            f"The snapshots of {path} are snapper's, and stay where "
            "snapper keeps them. Nothing to migrate."
        )
    if wanted == "/":
        raise MigrationRefused(
            "The running root is not supported: its snapshots are moved to let "
            "the volume be replaced in place, and / cannot be."
        )
    if not os.path.isdir(wanted):
        raise MigrationRefused(
            __util__.missing_backup_location_message("Source volume", path)
        )
    return native


def _configured_dir(volume: VolumeConfig, source: Path) -> Path:
    directory = resolve_snapshot_dir(
        volume.snapshot_dir, source, subvolume=volume.snapshot_dir_subvolume
    )
    if os.path.isabs(volume.snapshot_dir):
        refuse_links(Path(volume.snapshot_dir), source.name)
    else:
        refuse_links(source, volume.snapshot_dir)
    return directory


def _destination(to: str | None, volumes: list[VolumeConfig], removing: bool) -> Path:
    """The new snapshot_dir: as given, or, for the removal, as configured."""
    if removing:
        for volume in volumes:
            if not os.path.isabs(volume.snapshot_dir) or (
                not volume.snapshot_dir_subvolume
            ):
                raise MigrationRefused(
                    f"The configuration keeps the snapshots of {volume.path} in "
                    f"{volume.snapshot_dir!r}, without a snapshot_dir_subvolume. "
                    "Nothing was deleted. Copy them first (migrate-history "
                    f"{shlex.quote(volume.path)} --to DIR), and set snapshot_dir "
                    "and snapshot_dir_subvolume to what it prints."
                )
        places = {str(Path(volume.snapshot_dir).resolve()) for volume in volumes}
        if len(places) > 1:
            raise MigrationRefused(
                f"The entries for {volumes[0].path} keep their snapshots in "
                f"different places: {', '.join(sorted(places))}. Nothing was "
                "deleted. Give them the same snapshot_dir first."
            )
        return Path(places.pop())
    assert to is not None
    if not os.path.isabs(to):
        raise MigrationRefused(
            f"--to {to} is not an absolute path, and snapshot_dir has to be one "
            "to name a place outside the volume."
        )
    if not os.path.isdir(to):
        raise MigrationRefused(
            __util__.missing_backup_location_message("--to", to)
            + " It has to be a btrfs subvolume outside the volume, on the same "
            "filesystem: make one with `btrfs subvolume create`."
        )
    return Path(to).resolve()


def _refuse_a_shared_directory(config: Config, volume: Path, directory: Path) -> None:
    """Two volumes called the same would keep their snapshots in one directory."""
    for other in config.volumes:
        if remote_source.is_remote(other):
            # Its directory is on its host, whatever it is called.
            continue
        theirs = Path(other.snapshot_dir)
        source = Path(other.path).resolve()
        if source == volume or other.is_snapper_source():
            continue
        if theirs.is_absolute():
            used = theirs.resolve() / source.name
        else:
            used = (source / theirs).resolve()
        if used == directory:
            raise MigrationRefused(
                f"Volume {other.path} keeps its snapshots in {directory} too. "
                "Two volumes must not share a directory: each would list, send "
                "and prune the other's. Use another subvolume for one of them."
            )


def _copy(
    migration: HistoryMigration,
    volumes: list[VolumeConfig],
    config_path: Path,
    args: argparse.Namespace,
) -> int:
    plan = migration.plan()
    _show(plan, migration)
    path = volumes[0].path
    lines = {
        "snapshot_dir": str(migration.base),
        "snapshot_dir_subvolume": migration.base_uuid,
    }
    switched = all(
        getattr(volume, key) == value
        for volume in volumes
        for key, value in lines.items()
    )
    if args.dry_run:
        if not switched:
            _show_lines(volumes, config_path, lines, "would then be")
        print("Dry run: nothing was changed.")
        return 0

    paths = {volume.path for volume in volumes}
    update = args.update_config and not switched
    if update:
        # Before anything is copied: an edit that cannot be made is known now.
        _edited_config(config_path, paths, lines)
    if plan.names or plan.unfinished:
        migration.prepare()
        migration.copy_all(plan, lambda o: print(f"  copied {o.name}", flush=True))
    if plan.names:
        print(
            f"{len(plan.names)} snapshot(s) are in {migration.directory}, each "
            "verified against its original. No original was changed."
        )
    else:
        print("There was nothing to copy.")
    if update:
        try:
            # From the file as it is now: the copying may have taken a while.
            _update_config(config_path, paths, lines)
        except __util__.AbortError as e:
            print(f"{config_path} was not updated: {e}")
            _show_lines(volumes, config_path, lines, "now has to be")
            return 1
        print(f"Updated {config_path}:")
        _print_lines(lines)
    elif not switched:
        _show_lines(volumes, config_path, lines, "now has to be")
        print(
            "Until then backups go on using the old directory. If one runs before "
            "the change, run this command again to pick up its snapshot."
        )
    if plan.names:
        # A file that was named has to be named again.
        named = f"-c {shlex.quote(str(config_path))} " if args.config else ""
        print(
            "When a backup has succeeded with the new place: btrfs-backup-ng "
            f"{named}migrate-history {shlex.quote(path)} --remove-originals"
        )
    return 0


def _show(plan: Plan, migration: HistoryMigration) -> None:
    sources = ", ".join(str(source.shown) for source in migration.sources)
    if migration.absent:
        gone = ", ".join(map(str, migration.absent))
        sources = f"{sources + '; ' if sources else ''}{gone} (no longer there)"
    print(f"From: {sources or 'nowhere; there are no snapshots yet'}")
    print(f"To:   {migration.directory} (subvolume {migration.base_uuid})")
    print(f"Already there and verified: {len({o.name for o in plan.present})}")
    if plan.unfinished:
        print(f"Left unfinished by an earlier run, to be redone: {plan.unfinished}")
    names = list(dict.fromkeys(o.name for o in plan.to_copy))
    print(f"To copy: {len(names)}")
    for name in names:
        print(f"  {name}")


def _show_lines(
    volumes: list[VolumeConfig], config_path: Path, lines: dict[str, str], how: str
) -> None:
    tables = "table" if len(volumes) == 1 else f"tables ({len(volumes)})"
    print(f"In {config_path}, the [[volumes]] {tables} of {volumes[0].path} {how}:")
    _print_lines(lines)


def _print_lines(lines: dict[str, str]) -> None:
    for key, value in lines.items():
        print(f"  {key} = {__util__.toml_str(value)}")


def _remove(migration: HistoryMigration, dry_run: bool) -> int:
    originals = migration.removable()
    if not originals:
        print(
            "No originals were found in "
            + ", ".join(
                [str(source.shown) for source in migration.sources]
                + [f"{path}, which does not exist" for path in migration.absent]
            )
            + ". Nothing was deleted."
        )
    for original in originals:
        if dry_run:
            print(f"  would delete {original.shown}")
        else:
            migration.remove(original)
            print(f"  deleted {original.shown}")
    if originals and not dry_run:
        print(f"{len(originals)} original(s) deleted; their copies are verified.")
    others = migration.left_behind()
    if others:
        print(
            "Not snapshots of this volume under its snapshot_prefix, and not "
            "touched: " + ", ".join(map(str, others))
        )
    if dry_run:
        print("Dry run: nothing was changed.")
    return 0


# ------------------------------------------------------- the configuration file

_TABLE = re.compile(r"\s*\[")
_VOLUMES_HEADER = re.compile(r"\s*\[\[\s*(?:volumes|\"volumes\"|'volumes')\s*\]\]")
#: ``key = "value"``, and what is around it. A value that is not one plain string
#: on one line is not matched, and the edit is then refused.
_STRING_LINE = re.compile(
    r"""(?P<before>\s*(?P<key>[A-Za-z0-9_-]+)\s*=\s*)
        (?:"(?:[^"\\]|\\.)*"|'[^']*')(?=[^"']|\Z)
        (?P<after>.*)""",
    re.VERBOSE | re.DOTALL,
)


def _edited_config(path: Path, volumes: set[str], lines: dict[str, str]) -> str:
    """The configuration file with ``lines`` set in the table of every entry of
    the volume and not one other character changed.

    The edit is by line, and judged by its meaning: the result must parse to
    the old document with exactly those values set, or it is not made. That
    covers whatever a line-by-line reading gets wrong.
    """

    def refusal(why: object) -> MigrationRefused:
        return MigrationRefused(
            f"--update-config cannot edit {path}: {why}. Change the lines "
            "yourself; without --update-config this command prints them."
        )

    if path.is_symlink():
        raise refusal(f"it is a symbolic link to {os.path.realpath(path)}")
    try:
        text = path.read_bytes().decode("utf-8")
        wanted = tomllib.loads(text)
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as e:
        raise refusal(e) from e
    entries = [
        i
        for i, v in enumerate(wanted.get("volumes", []))
        if v.get("path") in volumes and v.get("source", "native") != "snapper"
    ]
    if not entries:
        raise refusal(f"{', '.join(sorted(volumes))} is not in it any more")
    edited: str | None = text
    for index in entries:
        wanted["volumes"][index].update(lines)
        edited = _with_lines(edited, index, lines) if edited is not None else None
    try:
        right = edited is not None and tomllib.loads(edited) == wanted
    except tomllib.TOMLDecodeError:
        right = False
    if not right or edited is None:
        raise refusal("the volume's table is not written in a way it can follow")
    return edited


def _with_lines(text: str, index: int, lines: dict[str, str]) -> str | None:
    rows = text.splitlines(keepends=True)
    headers = [i for i, row in enumerate(rows) if _VOLUMES_HEADER.match(row)]
    if index >= len(headers) or not rows[headers[index]].endswith("\n"):
        return None
    start = headers[index] + 1
    end = next((i for i in range(start, len(rows)) if _TABLE.match(rows[i])), len(rows))
    newline = "\r\n" if rows[headers[index]].endswith("\r\n") else "\n"
    new = {key: __util__.toml_str(value) for key, value in lines.items()}
    table: list[str] = []
    at, indent = 0, ""
    for row in rows[start:end]:
        found = _STRING_LINE.fullmatch(row)
        if found and found["key"] in new:
            row = f"{found['before']}{new.pop(found['key'])}{found['after']}"
        table.append(row)
        if found and found["key"] == "path":
            at, indent = len(table), row[: len(row) - len(row.lstrip())]
    if at and not table[at - 1].endswith("\n"):
        table[at - 1] += newline
    table[at:at] = [f"{indent}{key} = {value}{newline}" for key, value in new.items()]
    return "".join([*rows[:start], *table, *rows[end:]])


def _update_config(path: Path, volumes: set[str], lines: dict[str, str]) -> None:
    """Make the edit in the file as it is now, in one step, with the owner, mode
    and ACL it has. Another edit saved meanwhile is kept: this one is then made
    again, on top of it."""
    for _ in range(5):
        before = _read_config(path)
        if _replace_config(path, before, _edited_config(path, volumes, lines)):
            return
    raise __util__.AbortError("it is being changed by something else all the time")


def _replace_config(path: Path, before: bytes, text: str) -> bool:
    """Put ``text`` in the place of ``before``; False when the file does not
    hold that any more. The file may be in a directory of its owner's, so
    everything is done to the new file by descriptor before it is there."""

    class Changed(OSError):
        pass

    def prepare(new: int) -> None:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
        with os.fdopen(os.open(path, flags), "rb") as old:
            held = os.fstat(old.fileno())
            os.fchown(new, held.st_uid, held.st_gid)
            copy_acls(old.fileno(), new)
            os.fchmod(new, stat.S_IMODE(held.st_mode) & 0o777)
            os.fsync(new)
            if old.read() != before:
                raise Changed

    try:
        __util__.atomic_write_bytes(
            path,
            text,
            suffix=f".btrfs-backup-ng.{os.getpid()}.tmp",
            before_replace=prepare,
        )
    except Changed:
        return False
    except OSError as e:
        raise __util__.AbortError(e.strerror or str(e)) from e
    return True


def _read_config(path: Path) -> bytes:
    try:
        return path.read_bytes()
    except OSError as e:
        raise __util__.AbortError(e.strerror or str(e)) from e
