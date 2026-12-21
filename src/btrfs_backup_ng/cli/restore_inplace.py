"""``restore --volume PATH --in-place``: replace a volume by a restored snapshot.

The snapshot is restored into the volume's own snapshot directory, which has
to be outside the volume, like any other restore into a directory. Only when
the copy there is verified to be the backup's is the volume touched; see
``core.inplace`` for how.
"""

from __future__ import annotations

import argparse
import logging
import os
import shlex
from contextlib import ExitStack
from pathlib import Path
from typing import Any

from .. import __util__
from ..config import Config, ConfigError, find_config_file, load_config
from ..config.schema import VolumeConfig
from ..core import remote_source
from ..core.inplace import DONE, STAGED, Host, InPlace, InPlaceRefused, Outcome
from ..core.layout import received_name_of
from ..core.restore import RestoreError, _select_targets, restore_snapshots
from ..core.space import check_space_availability, format_space_check
from ..core.toplevel import mounted_top_level
from .common import (
    apply_config_verbosity,
    btrfs_debug_enabled,
    get_timestamp_format,
    resolve_snapshot_dir,
    should_show_progress,
)
from .run import _run_lock

logger = logging.getLogger(__name__)

NOTHING = "Nothing was changed."


def execute_in_place(args: argparse.Namespace) -> int:
    """Replace the volume, finish a replacement, or take one back.

    Returns 0 when what was asked is done, or would be with --dry-run. Every
    refusal is raised as ``InPlaceRefused`` and says what it found.
    """
    undo, resume = bool(args.undo), bool(args.resume)
    if undo and resume:
        raise InPlaceRefused(f"--undo and --resume are opposites. {NOTHING}")
    if not getattr(args, "volume", None):
        raise InPlaceRefused(
            "--in-place replaces a configured volume: name it with --volume "
            "PATH. Its snapshot directory and its backups are read from the "
            f"configuration. {NOTHING}"
        )
    for flag, name in (
        ("to", "--to"),
        ("all", "--all"),
        ("skip_verify", "--skip-verify"),
        ("list", "--list"),
    ):
        if getattr(args, flag, None):
            raise InPlaceRefused(
                f"{name} does not go with --in-place: one snapshot, verified, "
                f"takes the volume's place. {NOTHING}"
            )
    if (undo or resume) and (args.snapshot or args.before or args.interactive):
        raise InPlaceRefused(
            "--undo and --resume work on the last in-place restore of the "
            f"volume, and take no snapshot. {NOTHING}"
        )
    found = find_config_file(getattr(args, "config", None))
    if found is None:
        raise InPlaceRefused(
            f"No configuration file found; name it with -c FILE. {NOTHING}"
        )
    config_path = Path(found)
    try:
        config, _warnings = load_config(config_path)
    except ConfigError as e:
        raise InPlaceRefused(f"Cannot use {config_path}: {e}") from e
    apply_config_verbosity(args, config)
    volume = _volume(config, args.volume)
    if os.geteuid() != 0:
        raise InPlaceRefused(
            "This needs root: it unmounts the volume and mounts the top level "
            "of the filesystem. Run the same command with sudo, adding -c "
            f"{shlex.quote(str(config_path))} if root would not find that file "
            f"by itself. {NOTHING}"
        )
    source = Path(os.path.abspath(volume.path))
    base = Path(volume.snapshot_dir)
    if not base.is_absolute() or not volume.snapshot_dir_subvolume:
        raise InPlaceRefused(
            f"The snapshots of {volume.path} are kept inside it "
            f"(snapshot_dir = {volume.snapshot_dir!r}), and would be replaced "
            "with it. `btrfs-backup-ng migrate-history "
            f"{shlex.quote(volume.path)} --to DIR` moves them to a subvolume "
            "outside the volume and prints the two settings, snapshot_dir and "
            f"snapshot_dir_subvolume. {NOTHING}"
        )
    history = resolve_snapshot_dir(
        volume.snapshot_dir, source, subvolume=volume.snapshot_dir_subvolume
    )
    prefixes = [v.snapshot_prefix for v in config.volumes]

    with ExitStack() as stack:
        try:
            stack.enter_context(_run_lock(config_path))
        except RuntimeError as e:
            # A backup with this configuration is in progress.
            raise InPlaceRefused(f"{e} {NOTHING}") from e
        top = stack.enter_context(mounted_top_level(base))
        work = InPlace(top, Host(top.host), source, base, prefixes)
        if undo:
            return _report_undo(work.undo(), work)
        if resume:
            outcome = work.resume()
            after = work.journal()
            if after is not None and after.state == DONE:
                return _report(outcome, work)
            # What was unfinished was an undo, or had not got as far as the
            # volume.
            return _report_undo(outcome, work)
        return _replace(args, work, volume, history, get_timestamp_format(config))


def _volume(config: Config, path: str) -> VolumeConfig:
    wanted = os.path.realpath(path)
    found = [
        v
        for v in config.get_enabled_volumes()
        if v.path == path or os.path.realpath(v.path) == wanted
    ]
    if not found:
        raise InPlaceRefused(
            f"Volume {path} is not in the configuration. Its volumes are: "
            + (", ".join(v.path for v in config.get_enabled_volumes()) or "none")
            + f". {NOTHING}"
        )
    for volume in found:
        if remote_source.is_remote(volume):
            raise InPlaceRefused(remote_source.refusal(volume, "`restore --in-place`"))
    if any(v.is_snapper_source() for v in found):
        raise InPlaceRefused(
            f"{path} is managed by snapper, which has its own rollback. {NOTHING}"
        )
    if wanted == "/":
        raise InPlaceRefused(
            f"The running root can only be replaced from a rescue system. {NOTHING}"
        )
    if len({(v.snapshot_dir, v.snapshot_dir_subvolume) for v in found}) > 1:
        raise InPlaceRefused(
            f"{path} is in the configuration more than once, with different "
            f"snapshot directories. {NOTHING}"
        )
    return found[0]


def _replace(
    args: argparse.Namespace,
    work: InPlace,
    volume: VolumeConfig,
    history: Path,
    timestamp_format: str | None,
) -> int:
    unfinished = work.unfinished()
    if unfinished is not None:
        raise InPlaceRefused(
            f"An in-place restore of {volume.path} to {unfinished.snapshot}, "
            f"started {unfinished.started}, did not finish. Finish it with "
            "`--in-place --resume`, or take it back with `--in-place --undo`. "
            f"{NOTHING}"
        )
    mounts = work.check()
    dry_run = bool(getattr(args, "dry_run", False))
    name, identity = _deliver(args, volume, history, timestamp_format, dry_run)
    if dry_run:
        where = ", ".join(m.mount_point for m in mounts)
        how = (
            f"(mounted {where}) would be unmounted, exchanged with a writable "
            f"snapshot of {history / name}, and mounted again"
            if mounts
            else "is not mounted by itself and cannot be unmounted: it would "
            f"be exchanged with a writable snapshot of {history / name} as it "
            "is, and a file opened in the instant of the exchange would stay "
            "with the replaced volume"
        )
        print(
            f"Dry run: {volume.path} {how}. The volume as it is would be kept "
            f"in {work.shown_workspace}. {NOTHING}"
        )
        return 0
    journal = work.stage(name, identity, mounts)
    try:
        outcome = work.replace(journal)
    except BaseException:
        if journal.state == STAGED:
            # Nothing was exchanged: the staged snapshot is all there is.
            try:
                work.discard(journal)
            except OSError as e:
                logger.error("Could not remove the staged snapshot: %s", e)
        raise
    return _report(outcome, work)


def _deliver(
    args: argparse.Namespace,
    volume: VolumeConfig,
    history: Path,
    timestamp_format: str | None,
    dry_run: bool,
) -> tuple[str, str]:
    """Restore the chosen snapshot into ``history``; its name there and the
    identity the backup records for it, having verified the copy carries it."""
    from .restore import (
        _interactive_select,
        _parse_datetime,
        _prepare_backup_endpoint,
        _prepare_local_endpoint,
    )

    index = getattr(args, "target", None) or 0
    if not volume.targets or not 0 <= index < len(volume.targets):
        raise InPlaceRefused(
            f"{volume.path} has no backup target number {index}. {NOTHING}"
        )
    target = volume.targets[index]
    args.source = target.path
    if target.ssh_sudo:
        args.ssh_sudo = True
    if target.ssh_key and not getattr(args, "ssh_key", None):
        args.ssh_key = target.ssh_key
    if not getattr(args, "ssh_host_key_policy", None):
        args.ssh_host_key_policy = target.ssh_host_key_policy
    if getattr(args, "prefix", None) is None:
        args.prefix = volume.snapshot_prefix
    compress = getattr(args, "compress", None) or (
        target.compress if target.compress != "none" else None
    )
    backup = _prepare_backup_endpoint(args, target.path)
    local = _prepare_local_endpoint(
        history,
        timestamp_format,
        snap_prefix=args.prefix or "",
        btrfs_debug=btrfs_debug_enabled(args),
    )
    before = None
    if getattr(args, "before", None):
        try:
            before = _parse_datetime(args.before)
        except ValueError as e:
            raise InPlaceRefused(f"Invalid date: {e}. {NOTHING}") from e
    name = getattr(args, "snapshot", None)
    if getattr(args, "interactive", False):
        name = _interactive_select(backup)
        if name is None:
            raise InPlaceRefused(f"No snapshot was chosen. {NOTHING}")

    def space(plan: list[tuple[Any, Any]]) -> None:
        _check_space(plan, backup, local, bool(args.no_space_check))

    listed = backup.list_snapshots()
    if listed:
        # The snapshot itself may still be among the volume's own: the one the
        # backup was made from, or a copy an earlier restore brought.
        try:
            (wanted,) = _select_targets(listed, name, before, False)
        except RestoreError as e:
            raise InPlaceRefused(f"{e} {NOTHING}") from e
        here = _verified(history, wanted)
        if here is not None:
            logger.info(
                "%s is among the snapshots of the volume already; nothing is "
                "transferred.",
                here,
            )
            return here, wanted.stream_uuid
        name = wanted.get_name()

    selected: list[Any] = []
    try:
        stats = restore_snapshots(
            backup_endpoint=backup,
            local_endpoint=local,
            snapshot_name=name,
            before_time=None if listed else before,
            no_incremental=bool(getattr(args, "no_incremental", False)),
            options={
                "compress": compress or "none",
                "rate_limit": getattr(args, "rate_limit", None) or target.rate_limit,
                "show_progress": should_show_progress(args),
            },
            dry_run=dry_run,
            only_selected=True,
            before_transfer=space,
            selected=selected,
        )
    except RestoreError as e:
        raise InPlaceRefused(f"{e} The volume is unchanged.") from e
    if stats["failed"] or len(selected) != 1:
        raise InPlaceRefused(
            "The snapshot could not be restored"
            + (": " + "; ".join(stats["errors"]) if stats["errors"] else "")
            + ". The volume is unchanged."
        )
    chosen = selected[0]
    if dry_run:
        return received_name_of(chosen), ""
    here = _verified(history, chosen)
    if here is None:
        raise InPlaceRefused(
            f"Nothing in {history} could be verified to be "
            f"{chosen.get_name()} of the backup: a read-only snapshot that "
            "carries the identity the backup records for it. A volume is only "
            "replaced by a verified copy. The volume is unchanged."
        )
    return here, chosen.stream_uuid


def _verified(history: Path, chosen: Any) -> str | None:
    """The name in ``history`` of the snapshot ``chosen`` is a backup of, or a
    copy of: read-only, and carrying the identity the backup records. None
    when there is none, or the backup records no identity."""
    identity = getattr(chosen, "stream_uuid", "") or ""
    if not identity:
        return None
    try:
        names = [received_name_of(chosen), *sorted(os.listdir(history))]
    except OSError:
        return None
    for name in dict.fromkeys(names):
        try:
            if os.path.islink(history / name):
                continue
            info = __util__.subvolume_info(history / name)
        except OSError:
            continue
        if info is not None and info.read_only and info.stream_uuid == identity:
            return name
    return None


def _check_space(
    plan: list[tuple[Any, Any]], backup: Any, local: Any, override: bool
) -> None:
    """Refuse a plan that does not fit, or whose size nothing says.

    Each snapshot is counted in full, also one sent as an increment: what an
    increment carries is not measured, and the whole is what it cannot exceed.
    A raw backup records the size of its stream, which is the size of the data
    only when the stream is neither compressed nor encrypted.
    """
    total, unknown = 0, []
    for snapshot, _parent in plan:
        size = _size(snapshot, backup)
        if size:
            total += size
        else:
            unknown.append(snapshot.get_name())
    problem = None
    if unknown:
        problem = (
            "The space the restore needs could not be measured for "
            f"{', '.join(unknown)}."
        )
    else:
        check = check_space_availability(local.get_space_info(), total)
        if not check.sufficient:
            problem = (
                "There is not enough space for the restore:\n"
                + format_space_check(check)
            )
    if problem is None:
        return
    if override:
        logger.warning(
            "%s Going on because of --no-space-check. A filesystem that fills "
            "up during the restore also fails what is being written to the "
            "volume at that time.",
            problem,
        )
        return
    raise RestoreError(
        f"{problem} A filesystem that fills up during the restore also fails "
        "what is written to the volume itself, so this is refused; "
        "--no-space-check goes on regardless."
    )


def _size(snapshot: Any, backup: Any) -> int | None:
    """The bytes ``snapshot`` takes when restored in full, or None."""
    if hasattr(snapshot, "stream_path"):
        plain = not getattr(snapshot, "compress", None) and not getattr(
            snapshot, "encrypt", None
        )
        return getattr(snapshot, "size", None) if plain else None
    measured = backup.measure_transfer_size(snapshot, None)
    if measured is None or measured.bound == "lower":
        return None
    return int(measured.bytes)


def _report(outcome: Outcome, work: InPlace) -> int:
    mounted = ", ".join(outcome.mounted) or "not mounted by itself, as before"
    print(
        f"{work.volume} is now a writable snapshot of {outcome.snapshot} "
        f"({mounted}).\n"
        f"The volume it replaced is kept, complete, at {outcome.kept}.\n"
        f"To go back to it: btrfs-backup-ng restore --volume "
        f"{shlex.quote(str(work.volume))} --in-place --undo\n"
        f"To free its space once it is not needed: btrfs subvolume delete "
        f"{shlex.quote(str(outcome.kept))}"
    )
    _others(work, outcome.kept)
    return 0


def _report_undo(outcome: Outcome, work: InPlace) -> int:
    if outcome.kept is None:
        print(
            f"The in-place restore of {work.volume} to {outcome.snapshot} had "
            "not replaced the volume. What it had prepared is removed; the "
            "volume is as it was."
        )
    else:
        print(
            f"{work.volume} is the volume it was before the restore to "
            f"{outcome.snapshot}.\n"
            f"The restored one is kept at {outcome.kept}; to free its space: "
            f"btrfs subvolume delete {shlex.quote(str(outcome.kept))}"
        )
    _others(work, outcome.kept)
    return 0


def _others(work: InPlace, shown: Path | None) -> None:
    others = [str(p) for p in work.kept() if p != shown]
    if others:
        print(f"Also in {work.shown_workspace}: {', '.join(others)}")
