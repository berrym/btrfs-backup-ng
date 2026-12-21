"""Prune command: Apply retention policies."""

import argparse
import logging
import subprocess
import sys
import time
from datetime import datetime, timedelta
from typing import Any, Literal

from .. import __util__, endpoint, lifecycle
from ..core import remote_source
from ..__logger__ import add_file_handler, create_logger
from ..config import Config, ConfigError, find_config_file, load_config
from ..notifications import (
    EmailConfig,
    WebhookConfig,
    create_prune_event,
    send_notifications,
)
from ..notifications import (
    NotificationConfig as NotifConfig,
)
from ..retention import (
    RetentionError,
    apply_retention,
    keeps_everything,
    parse_duration,
)
from .common import (
    apply_config_verbosity,
    btrfs_debug_enabled,
    local_volume_path,
    resolve_snapshot_dir,
    assert_target_mounted,
    get_log_level,
    get_timestamp_format,
    report_optional_target_skipped,
    snapper_destination_options,
    thread_ssh_target_config,
)

logger = logging.getLogger(__name__)


def is_degenerate_policy(retention: Any) -> bool:
    """A retention policy that would keep only the LATEST snapshot: no periodic buckets AND a
    near-zero ``min`` (<= 1 day). Such a policy is almost always a misconfiguration (fat-fingered
    or all-zeroed config) that would prune essentially all history, so both the ``prune`` command
    and the ``run`` pipeline refuse it (``prune`` unless ``--force``; ``run`` always, since an
    intentional degenerate prune is an explicit ``prune --force``). A legitimate short-window
    policy (e.g. ``min="30d"`` with zeroed buckets) is NOT degenerate -- it keeps a time window."""
    # A count policy keeps a definite number of snapshots, so it is a real policy
    # even with every bucket at zero -- refusing it would block exactly the
    # configuration the count form exists for.
    if getattr(retention, "keep", 0) > 0:
        return False
    # min = "all" keeps every snapshot: the opposite of degenerate.
    if keeps_everything(retention.min):
        return False
    if any(
        c > 0
        for c in (
            retention.hourly,
            retention.daily,
            retention.weekly,
            retention.monthly,
            retention.yearly,
        )
    ):
        return False
    try:
        return parse_duration(retention.min) <= timedelta(days=1)
    except ValueError:
        return False  # invalid min is rejected at config load / fails closed in apply_retention


def plan_endpoint_retention(
    endpoint_obj: Any, retention: Any, prefix: str, timestamp_format: str | None
) -> tuple[list, list]:
    """The shared, deterministic retention PLAN for one endpoint: list its snapshots, apply the
    time-based policy, then protect incremental parents. Returns ``(to_keep, to_delete)``. Raises
    ``RetentionError`` on an invalid ``min`` (fail-closed -- the caller prunes nothing and errors).
    Both the ``prune`` command and the ``run`` pipeline use this, so they can never diverge."""
    snapshots = endpoint_obj.list_snapshots()
    if not snapshots:
        return [], []
    to_keep, to_delete = plan_retention_of(
        snapshots, retention, prefix, timestamp_format
    )
    # Never prune a snapshot a kept one still needs as an incremental parent (no-op for btrfs;
    # protects raw stream chains from becoming unrestorable).
    return endpoint_obj.protect_incremental_parents(to_keep, to_delete)


def plan_retention_of(
    snapshots: list, retention: Any, prefix: str, timestamp_format: str | None
) -> tuple[list, list]:
    """The time-based policy applied to ``snapshots``: ``(to_keep, to_delete)``.

    The one place the retention decision for a set of prefix-named snapshots is
    made: ``plan_endpoint_retention`` asks it about an endpoint's listing, and
    ``run`` asks it, before sending, about a target's listing plus what it is
    about to send -- so what ``run`` leaves out of a catch-up is exactly what
    its own prune would delete."""
    return apply_retention(
        snapshots,
        retention,
        get_name=lambda s: s.get_name(),
        prefix=prefix,
        timestamp_format=timestamp_format,
    )


def snapper_backup_timestamp(backup: dict) -> Any:
    """The creation time of a snapper DESTINATION backup, or None if unknown.

    Snapper backups are numbered slots -- ``.snapshots/558`` -- so there is no
    timestamp in the name to parse. The date lives in the slot's ``info.xml``
    (or, for raw targets, in the sidecar), which the enumeration has already
    read into ``metadata``.

    None means the same thing an unparseable name means to ``apply_retention``:
    quarantine the backup and keep it. A backup whose date cannot be established
    must never be selected for deletion.
    """
    metadata = backup.get("metadata")
    date = getattr(metadata, "date", None)
    return date if isinstance(date, datetime) else None


def plan_snapper_retention(
    backup_path: str,
    retention: Any,
    endpoint_options: dict | None = None,
    now: Any = None,
) -> tuple[list, list]:
    """The retention PLAN for snapper backups at one destination: ``(keep, delete)``.

    The snapper twin of ``plan_endpoint_retention``, and deliberately built on the
    same ``apply_retention`` engine so the two can never drift on what "keep 7
    daily" means. Two things differ, and only two:

    * Enumeration goes through ``list_snapper_backups``, the same scheme-aware
      function ``snapper restore --list`` uses, so what retention reasons about
      is exactly what a restore would find -- local, ssh://, raw:// and
      raw+ssh:// alike.
    * Timestamps come from ``info.xml`` rather than the name, because the name is
      a slot number. Without that, every backup fails name parsing, is
      quarantined, and is kept -- retention would report success having deleted
      nothing, which is a worse answer than not running.

    This plans only. Nothing here deletes, and the caller decides what to do with
    the plan.

    Raises ``RetentionError`` on an invalid ``min`` (fail-closed: the caller
    prunes nothing), and propagates an enumeration failure rather than treating a
    location it could not read as an empty one.
    """
    from ..core.restore import list_snapper_backups

    backups = list_snapper_backups(backup_path, endpoint_options)
    if not backups:
        return [], []
    backups = with_slot_identities(backup_path, backups, endpoint_options)
    return plan_snapper_retention_of(backups, retention, now=now)


def _snapper_endpoint(backup_path: str, endpoint_options: dict | None) -> Any:
    """The endpoint a snapper destination is planned and pruned through: one
    construction, so the identity read for the plan and the one read at the
    delete come from the same place, with the same privilege."""
    from ..endpoint import choose_endpoint

    config: dict[str, Any] = {"path": backup_path, "snap_prefix": ""}
    if endpoint_options:
        config.update(endpoint_options)
    return choose_endpoint(backup_path, config)


def with_slot_identities(
    backup_path: str, backups: list, endpoint_options: dict | None = None
) -> list:
    """The backups with each btrfs slot's ``received_uuid`` recorded: the
    identity of the copy the slot holds as the plan is made.

    A snapper slot is named by its number, and snapper reuses numbers. A plan
    that names a slot therefore does not name a backup: between the plan and
    the delete a run can republish the slot with a new copy, and a delete by
    number would remove the new copy believing it the old one. So the plan
    records what the slot held when it chose it, and the delete asks again
    (``delete_snapper_backups``). The identity is the ``received_uuid`` the
    copy carries, read in one pass over the slots, the pass the backup
    direction uses to match slots to source snapshots. A slot the pass could
    not read records no identity, and the delete keeps it, saying so. A pass
    that failed raises, so the plan fails and nothing is pruned, rather than
    planning deletions it could not confirm.

    Raw targets are returned as they are: a raw snapper backup is deleted by
    its stream name, which carries the date and no recycled number can reuse.
    """
    from ..core import operations as _ops
    from ..core.target import parse_target

    if not backups or parse_target(backup_path).is_raw:
        return backups
    identities = {
        slot.number: slot.received_uuid
        for slot in _ops._enumerate_snapper_btrfs_backups(
            _snapper_endpoint(backup_path, endpoint_options)
        )
    }
    identified = []
    for backup in backups:
        received = identities.get(int(str(backup.get("number"))), "")
        identified.append({**backup, "received_uuid": received} if received else backup)
    return identified


def _occupant_differs(endpoint_obj: Any, slot_dir: str, backup: dict) -> str:
    """Why a slot must be kept, or ``""`` when it still holds the copy the plan
    chose. Asked under the slot's receiving lock, immediately before the
    delete, so nothing can republish the slot between the answer and the act.

    The plan recorded the copy's ``received_uuid`` (``with_slot_identities``);
    the slot's subvolume is asked for its own through the endpoint's one
    identity probe. A plan that recorded none, or a slot that cannot answer
    now, is kept: "the same backup" is the one answer that must not be
    invented."""
    planned = str(backup.get("received_uuid") or "")
    if not planned:
        return (
            "the identity of its occupant was not read when the plan was made, "
            "so it cannot be told from a backup published into the slot since"
        )
    identity = endpoint_obj.subvolume_identity(f"{slot_dir}/snapshot")
    if identity is None:
        return (
            "the identity of its occupant cannot be read now, so it cannot be "
            f"confirmed as the backup the plan chose (received_uuid {planned})"
        )
    current = str(identity.get("received_uuid") or "")
    if current != planned:
        return (
            "its occupant changed since the plan was made: the plan chose "
            f"received_uuid {planned}, the slot now holds "
            f"{current or 'a subvolume with no received_uuid'}"
        )
    return ""


def _snapper_item_name(item: Any) -> str:
    """How a snapper item is named to the retention engine: a destination
    backup (a dict from ``list_snapper_backups``) by its slot, a source
    snapshot not yet transferred (a ``SnapperSnapshot``) by its number."""
    if isinstance(item, dict):
        return f"slot {item.get('number')}"
    return f"source snapshot {getattr(item, 'number', '?')}"


def _snapper_item_timestamp(item: Any) -> Any:
    """A destination backup's date from its info.xml; a source snapshot's
    from snapper. None when unknown, which the engine quarantines and keeps."""
    if isinstance(item, dict):
        return snapper_backup_timestamp(item)
    date = getattr(item, "date", None)
    return date if isinstance(date, datetime) else None


def _snapper_item_order(item: Any) -> int:
    """A snapper item's creation order: its snapper number, which snapper
    hands out in creation order. Two backups or snapshots taken within one
    second share a date, and this is what orders them."""
    number = (
        item.get("number") if isinstance(item, dict) else getattr(item, "number", 0)
    )
    try:
        return int(str(number))
    except (TypeError, ValueError):
        return 0


def plan_snapper_retention_of(
    items: list, retention: Any, now: Any = None
) -> tuple[list, list]:
    """The snapper retention decision over ``items``: ``(keep, delete)``.

    ``items`` are destination backups (``list_snapper_backups`` dicts), or
    those plus source snapshots the destination does not hold yet. The one
    place the decision is made: ``plan_snapper_retention`` asks it about a
    destination's enumeration, and ``run`` asks it, before sending, about the
    destination's backups plus the snapshots it is missing -- so what ``run``
    leaves out of a snapper catch-up is exactly what its own prune would
    delete a moment later.
    """
    return apply_retention(
        items,
        retention,
        get_name=_snapper_item_name,
        now=now,
        get_timestamp=_snapper_item_timestamp,
        get_order=_snapper_item_order,
    )


def _delete_snapper_slot_btrfs(endpoint: Any, slot_dir: str, remote: bool) -> None:
    """Remove one ``.snapshots/{n}`` slot from a btrfs destination.

    Two artifacts, two privilege regimes, and the order matters:

    1. ``btrfs subvolume delete {slot}/snapshot`` reclaims the SPACE, which is
       the entire point of retention. btrfs is the one binary the documented
       sudoers elevates, so this works even against a root-owned destination.
    2. Removing the slot directory (which holds info.xml) is NOT a btrfs
       operation, so ``--ssh-sudo`` does not cover it and ``sudo rm`` is refused
       under the documented policy -- measured. It succeeds when the connecting
       user owns the slot, which is the normal case.

    The subvolume goes first: if step 1 fails there is still data in the slot and
    removing info.xml would strand it. If step 2 fails after step 1 succeeded,
    the space is already reclaimed and an empty slot directory remains -- that is
    reported, not raised, because a leftover directory is litter while a failed
    retention is a full disk. The enumeration skips a slot with no published
    snapshot, so the leftover cannot present as a restorable backup.
    """
    subvolume = f"{slot_dir}/snapshot"
    if remote:
        result = endpoint._exec_remote_command(
            ["btrfs", "subvolume", "delete", subvolume],
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if result.returncode != 0:
            stderr = (result.stderr or b"").decode(errors="replace").strip()
            raise RetentionError(f"could not delete {subvolume}: {stderr}")
        cleanup = endpoint._exec_remote_command(
            ["rm", "-rf", slot_dir],
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if cleanup.returncode != 0:
            stderr = (cleanup.stderr or b"").decode(errors="replace").strip()
            logger.warning(
                "Deleted the backup at %s but could not remove the now-empty slot "
                "directory (%s). The space is reclaimed; the empty directory "
                "remains and is ignored by enumeration. Removing it needs write "
                "access to the parent -- --ssh-sudo elevates only btrfs.",
                subvolume,
                stderr or f"rm exited {cleanup.returncode}",
            )
        return

    try:
        argv = [*__util__.sudo_argv(), "btrfs", "subvolume", "delete", subvolume]
    except __util__.AbortError as e:
        raise RetentionError(f"could not delete {subvolume}: {e}") from None
    result = subprocess.run(argv, capture_output=True)
    if result.returncode != 0:
        stderr = (result.stderr or b"").decode(errors="replace").strip()
        raise RetentionError(f"could not delete {subvolume}: {stderr}")
    try:
        __util__.privileged_rmtree(slot_dir)
    except Exception as e:  # noqa: BLE001 - the space is already reclaimed
        logger.warning(
            "Deleted the backup at %s but could not remove the now-empty slot "
            "directory: %s. The space is reclaimed and enumeration ignores the "
            "leftover.",
            subvolume,
            e,
        )


def delete_snapper_backups(
    backup_path: str, backups: list, endpoint_options: dict | None = None
) -> tuple[int, list[str]]:
    """Delete snapper destination backups. Returns ``(deleted_count, errors)``.

    The snapper twin of ``execute_retention_deletes``, and like it a per-backup
    failure is recorded rather than raised, so one bad delete does not abort the
    rest of the pass.

    Raw targets are routed through ``RawEndpoint.delete_snapshots``, deliberately
    rather than removing files here: that path already holds the per-target lock
    (so a delete cannot race a concurrent backup) and enforces the chain guard
    that refuses to orphan an incremental child. A second implementation would
    have neither. btrfs targets have no such existing primitive, which is what
    ``_delete_snapper_slot_btrfs`` supplies.
    """
    if not backups:
        return 0, []

    from ..core import operations as _ops
    from ..core.target import TargetKind, parse_target

    scheme = parse_target(backup_path)
    endpoint_obj = _snapper_endpoint(backup_path, endpoint_options)

    deleted = 0
    errors: list[str] = []

    if scheme.is_raw:
        by_name = {s.get_name(): s for s in endpoint_obj.list_snapshots()}
        wanted = []
        for backup in backups:
            name = backup.get("backup_name")
            if name in by_name:
                wanted.append(by_name[name])
            else:
                errors.append(
                    f"Delete slot {backup.get('number')}: no raw stream named "
                    f"{name!r} at the destination"
                )
        if wanted and lifecycle.stopped_before(
            f"the deletion of {len(wanted)} snapper backup(s) at {backup_path}"
        ):
            errors.append(
                f"Delete {', '.join(s.get_name() for s in wanted)}: "
                f"{lifecycle.NOT_STARTED}"
            )
        elif wanted:
            try:
                outcome = endpoint_obj.delete_snapshots(
                    wanted, delete_session={s.get_name() for s in wanted}
                )
                # `deleted += len(wanted)` credited the whole batch to the mere
                # absence of an exception, and the raw delete path does not raise:
                # a chain-guarded stream, an already-absent file and a busy target
                # were all counted as deletions.
                deleted += outcome.deleted_count
                for snapshot, reason in outcome.failed:
                    errors.append(f"Delete {snapshot.get_name()}: {reason}")
                for snapshot, reason in outcome.skipped:
                    logger.info("  Kept %s: %s", snapshot.get_name(), reason)
            except Exception as e:  # noqa: BLE001 - record, do not abort
                errors.append(f"Delete raw snapper backups: {e}")
        return deleted, errors

    base = str(endpoint_obj.config["path"]).rstrip("/")
    remote = scheme.kind is TargetKind.SSH
    # A snapper restore pins the backup it reads, and a snapper backup pins the
    # parent slot its incremental receive chains against -- both on this
    # location, under the slot's name (``snapshot-<n>``), in the location's
    # lock store. This deletion is not the endpoint's guarded one -- it removes
    # slot directories, not prefix-named snapshots -- so it asks the store
    # itself, at delete time, and skips what is pinned, naming the holders. A
    # store that cannot be read deletes nothing: "no pins" is the one answer
    # that must not be invented.
    try:
        pinned = {
            name: sorted(
                str(holder)
                for holder in list(entry.get("locks") or [])
                + list(entry.get("parent_locks") or [])
            )
            for name, entry in endpoint_obj._read_locks().items()
            if entry.get("locks") or entry.get("parent_locks")
        }
    except Exception as e:  # noqa: BLE001 - fail closed, with the reason
        errors.append(
            f"Not deleting any snapper backup at {backup_path}: the lock store "
            f"could not be read ({e}), so it is not known whether a restore is "
            f"reading one of them"
        )
        return 0, errors
    for position, backup in enumerate(backups):
        number = backup.get("number")
        # After Ctrl-C a worker begins no further deletion.
        if lifecycle.stopped_before(
            f"the deletion of snapper slot {number} at {backup_path}",
            later=len(backups) - position - 1,
        ):
            rest = ", ".join(str(b.get("number")) for b in backups[position:])
            errors.append(f"Delete slot(s) {rest}: {lifecycle.NOT_STARTED}")
            break
        slot_name = f"snapshot-{number}"
        if slot_name in pinned:
            logger.info(
                "  Kept slot %s at %s: pinned by %s",
                number,
                backup_path,
                ", ".join(pinned[slot_name]),
            )
            continue
        slot_dir = f"{base}/.snapshots/{number}"
        # The slot's receiving lock: a run holds it from the moment it opens
        # the slot until the publish has renamed it into place, so a slot a
        # run is filling right now is kept rather than deleted out from under
        # it -- both sides used to report success, and the destination held
        # neither backup. Keyed on the slot directory, as the run keys it.
        # Under that lock the slot is asked whether it still holds the copy
        # the plan chose: snapper reuses numbers, and a run that finished
        # between the plan and this delete may have republished the slot.
        try:
            with _ops._receiving_lock(endpoint_obj, slot_dir, base):
                kept_because = _occupant_differs(endpoint_obj, slot_dir, backup)
                if kept_because:
                    logger.info(
                        "  Kept slot %s at %s: %s", number, backup_path, kept_because
                    )
                    continue
                _delete_snapper_slot_btrfs(endpoint_obj, slot_dir, remote)
            deleted += 1
        except __util__.ReceivingLockBusy as e:
            logger.info(
                "  Kept slot %s at %s: being received by %s",
                number,
                backup_path,
                e.holder,
            )
        except Exception as e:  # noqa: BLE001 - record and continue
            errors.append(f"Delete slot {number}: {e}")
    return deleted, errors


def format_snapper_retention_plan(
    backup_path: str, to_keep: list, to_delete: list
) -> str:
    """Render a snapper retention plan for a human, newest first.

    Reports the KEEP side too, not only the deletions. A plan that lists what it
    would remove and stays silent about what survives cannot be checked by the
    person approving it.
    """
    lines = [f"Snapper retention plan for {backup_path}:", ""]

    def render(title: str, backups: list) -> None:
        lines.append(f"  {title}: {len(backups)}")
        for backup in sorted(
            backups,
            key=lambda b: snapper_backup_timestamp(b) or datetime.min,
            reverse=True,
        ):
            stamp = snapper_backup_timestamp(backup)
            when = stamp.strftime("%Y-%m-%d %H:%M:%S") if stamp else "date unknown"
            metadata = backup.get("metadata")
            description = getattr(metadata, "description", "") or ""
            suffix = f"  {description}" if description else ""
            lines.append(f"    slot {backup.get('number')}  {when}{suffix}")
        lines.append("")

    render("Keep", to_keep)
    render("Would delete", to_delete)
    return "\n".join(lines).rstrip() + "\n"


def execute_retention_deletes(
    endpoint_obj: Any, to_delete: list
) -> tuple[int, list[str]]:
    """Delete ``to_delete`` on one endpoint, passing the full batch as the delete-session (so the
    chain guard never mistakes a whole-chain delete for orphaning). Returns
    ``(deleted_count, error_messages)`` -- a per-snapshot failure is recorded, not raised, so one
    bad delete does not abort the rest.

    The count comes from the endpoint's ``DeletionResult``, not from how many calls
    returned. ``deleted += 1`` after a call that did not throw counted every
    outcome as a deletion, and no delete path raises: an unreadable lock file, a
    locked snapshot, a busy raw target, a refused remote sudo and a plain
    ``btrfs subvolume delete`` failure all scored as pruned. A pass that removed
    nothing reported "Deleted N snapshot(s)" and exited 0.

    A skip is not an error. Refusing to delete a snapshot a restore is reading, or
    one another stream still needs as its incremental parent, is the guard doing
    its job; those are reported and do not fail the run.
    """
    if not to_delete:
        return 0, []
    delete_session = {s.get_name() for s in to_delete}
    deleted = 0
    errors: list[str] = []
    for position, snap in enumerate(to_delete):
        # After Ctrl-C a worker begins no further deletion.
        if lifecycle.stopped_before(
            f"the deletion of {snap.get_name()}", later=len(to_delete) - position - 1
        ):
            rest = ", ".join(s.get_name() for s in to_delete[position:])
            errors.append(f"Delete {rest}: {lifecycle.NOT_STARTED}")
            break
        try:
            outcome = endpoint_obj.delete_snapshots(
                [snap], delete_session=delete_session
            )
        except Exception as e:  # noqa: BLE001 - record and continue
            errors.append(f"Delete {snap.get_name()}: {e}")
            continue
        deleted += outcome.deleted_count
        for snapshot in outcome.deleted:
            # Named individually when earlier releases could not list it: a
            # count alone reads the same whether this week's snapshots died or
            # a foreign pool that had been invisible for months did.
            if getattr(snapshot, "newly_visible", False):
                logger.info(
                    "  Deleted %s -- not visible to earlier btrfs-backup-ng "
                    "releases; this may be the first run able to see or "
                    "delete it.",
                    snapshot.get_name(),
                )
        for snapshot, reason in outcome.failed:
            errors.append(f"Delete {snapshot.get_name()}: {reason}")
        for snapshot, reason in outcome.skipped:
            logger.info("  Kept %s: %s", snapshot.get_name(), reason)
    return deleted, errors


class PlannedDeletes:
    """One endpoint's share of a prune plan: what would be deleted there, how
    each item is shown, and how to carry the deletion out.

    The plan pass collects these without touching anything, the command shows
    them all and confirms once, and only then executes each. Native
    destinations hold snapshots (deleted through their endpoint); a snapper
    destination holds numbered slots (deleted through ``delete_snapper_backups``,
    the function ``run`` prunes with). Both are shown and executed the same
    way, so a snapper destination cannot be left out of the plan again.
    """

    def __init__(self, label: str, items: list, names: list[str], execute):
        self.label = label
        self.items = items
        self.names = names
        self._execute = execute

    def execute(self) -> tuple[int, list[str]]:
        return self._execute()


def planned_endpoint_deletes(
    endpoint_obj: Any, to_delete: list, label: str
) -> PlannedDeletes:
    return PlannedDeletes(
        label,
        to_delete,
        [snap.get_name() + newly_visible_mark(snap) for snap in to_delete],
        lambda: execute_retention_deletes(endpoint_obj, to_delete),
    )


def planned_snapper_deletes(
    backup_path: str, to_delete: list, endpoint_options: dict, label: str
) -> PlannedDeletes:
    def name(backup: dict) -> str:
        stamp = snapper_backup_timestamp(backup)
        when = stamp.strftime("%Y-%m-%d %H:%M:%S") if stamp else "date unknown"
        return f"slot {backup.get('number')} ({when})"

    return PlannedDeletes(
        label,
        to_delete,
        [name(backup) for backup in to_delete],
        lambda: delete_snapper_backups(backup_path, to_delete, endpoint_options),
    )


def newly_visible_mark(snap: Any) -> str:
    """The marker a deletion surface appends to a snapshot earlier releases
    could not list. Until this release such a snapshot was invisible to every
    listing, so an operator may have had it for months without the tool ever
    showing it -- and the first prune that can see it is exactly the wrong
    moment to find out. Empty for ordinarily-visible snapshots."""
    if getattr(snap, "newly_visible", False):
        return " [not visible to earlier releases]"
    return ""


def _log_retention(label: str, retention: Any) -> None:
    """Log one endpoint's resolved policy.

    A count-based policy has no meaningful bucket values, so printing the buckets
    for one reports a policy the endpoint is not being pruned under.
    """
    if getattr(retention, "keep", 0) > 0:
        logger.info(
            "%s: keep=%d (at least), min=%s", label, retention.keep, retention.min
        )
    else:
        logger.info(
            "%s: min=%s, hourly=%d, daily=%d, weekly=%d, monthly=%d, yearly=%d",
            label,
            retention.min,
            retention.hourly,
            retention.daily,
            retention.weekly,
            retention.monthly,
            retention.yearly,
        )


def _refuse_degenerate(
    label: str, retention: Any, force: bool, error_messages: list[str]
) -> bool:
    """Return True if this endpoint must not be pruned under ``retention``.

    The guardrail is per endpoint rather than per volume: the policies now differ
    between the source and each target, so a degenerate one must stop that
    endpoint alone instead of cancelling the whole volume.
    """
    if not is_degenerate_policy(retention) or force:
        return False
    logger.error(
        "  Refusing to prune %s: retention keeps ONLY the latest snapshot "
        "(all buckets 0, no keep count, min=%s). Re-run with --force if this is "
        "intended.",
        label,
        retention.min,
    )
    error_messages.append(f"Refused (degenerate policy, no --force): {label}")
    return True


def execute_prune(args: argparse.Namespace) -> int:
    """Execute the prune command.

    Applies time-based retention policies to clean up old snapshots and backups.

    Args:
        args: Parsed command line arguments

    Returns:
        Exit code
    """
    log_level = get_log_level(args)
    create_logger(False, level=log_level)

    # Find and load config
    try:
        config_path = find_config_file(getattr(args, "config", None))
        if config_path is None:
            print("No configuration file found.")
            print("Create one with: btrfs-backup-ng config init")
            return 1

        logger.info("Loading configuration from: %s", config_path)
        config, warnings = load_config(config_path)

    except ConfigError as e:
        logger.error("Configuration error: %s", e)
        return 1

    # Enable file logging if configured
    if config.global_config.log_file:
        add_file_handler(config.global_config.log_file)

    # Emitted AFTER the file handler is installed. Logged before it, these
    # went to the console only -- an operator running from cron or systemd
    # with log_file set had a log that silently omitted every config
    # warning, which is the one place they would look afterwards.
    apply_config_verbosity(args, config)
    for warning in warnings:
        logger.warning("Config: %s", warning)

    volumes = config.get_enabled_volumes()

    if not volumes:
        logger.error("No volumes configured")
        return 1

    dry_run = getattr(args, "dry_run", False)
    if dry_run:
        logger.info("Dry run mode - showing what would be deleted")

    start_time = time.time()
    logger.info(__util__.log_heading(f"Pruning snapshots at {time.ctime()}"))

    total_deleted = 0
    total_kept = 0
    volumes_processed = 0
    volumes_failed = 0
    error_messages: list[str] = []
    force = getattr(args, "force", False)
    # PLAN pass: collect every deletion WITHOUT touching anything, so the whole
    # prune is shown and confirmed once before any delete happens.
    plan: list[PlannedDeletes] = []

    for volume in volumes:
        logger.info("Volume: %s", volume.path)
        volume_had_errors = False
        volumes_processed += 1

        if remote_source.is_remote(volume):
            # Refused whole, before anything of it is opened. Its targets are
            # pruned by this same command, so going on to them would delete
            # backups under a message that says nothing was changed.
            said = remote_source.refusal(volume, "`prune`")
            logger.error("  %s", said)
            error_messages.append(f"Source {volume.path}: {said}")
            volumes_failed += 1
            continue

        if volume.is_snapper_source():
            # A snapper volume's destinations hold numbered slots, not
            # prefix-named snapshots: the native listing below finds nothing
            # there and reported "Keeping 0, deleting 0" while `run` pruned the
            # same destination. Its source is snapper's own timeline, which
            # snapper's cleanup manages and this tool never prunes -- as `run`.
            kept, failed = _plan_snapper_volume(
                volume, config, force, plan, error_messages
            )
            total_kept += kept
            if failed:
                volumes_failed += 1
            continue

        # Retention is resolved per endpoint, the same way the run pipeline
        # resolves it: source_retention for the source, each target's own policy
        # for that target. Resolving a single policy per volume here made `prune`
        # delete snapshots that `run` keeps, from the same config and with no
        # warning -- the two commands share plan_endpoint_retention precisely so
        # they cannot disagree about what a policy means.
        source_retention = config.get_source_retention(volume)
        _log_retention("  Retention (source)", source_retention)

        # Degenerate-policy guardrail: refuse to prune an endpoint whose policy keeps only the
        # latest snapshot, unless --force -- enforced even non-interactively (the fat-fingered-
        # config-nukes-all-history backstop). Does not change pruning semantics, only gates them.
        source_refused = _refuse_degenerate(
            f"source {volume.path}", source_retention, force, error_messages
        )

        # Build endpoint kwargs
        endpoint_kwargs = {
            "snap_prefix": volume.snapshot_prefix,
            "convert_rw": False,
            "subvolume_sync": False,
            "btrfs_debug": btrfs_debug_enabled(args, config),
            "fs_checks": "auto",
            "timestamp_format": get_timestamp_format(config),
        }

        prefix = volume.snapshot_prefix

        # A refused source policy stops the source only. The targets below have
        # their own policies and are still pruned under them.
        if source_refused:
            volume_had_errors = True
        else:
            # Prune source snapshots
            try:
                source_path = local_volume_path(volume, "`prune`")

                # ONE resolution for every command (resolve_snapshot_dir), so
                # this command reads exactly the directory run/snapshot write. A
                # missing absolute base is refused there with the mount diagnosis
                # instead of the generic warning below.
                # A refusal fails the source only, below: the targets have
                # nothing to do with it and are still pruned.
                full_snapshot_dir = resolve_snapshot_dir(
                    volume.snapshot_dir,
                    source_path,
                    subvolume=volume.snapshot_dir_subvolume,
                )

                if not full_snapshot_dir.exists():
                    # Skip the SOURCE only. `continue` here skipped this
                    # volume's TARGETS as well, so a volume whose snapshot
                    # directory had been removed left its backups unpruned
                    # forever while `prune` still reported success.
                    logger.info("  No snapshot directory found; skipping source")
                else:
                    source_kwargs = dict(endpoint_kwargs)
                    source_kwargs["path"] = full_snapshot_dir
                    source_kwargs["snapshot_folder"] = str(full_snapshot_dir)

                    source_endpoint = endpoint.choose_endpoint(
                        str(source_path),
                        source_kwargs,
                        source=True,
                    )
                    source_endpoint.prepare()

                    to_keep, to_delete = plan_endpoint_retention(
                        source_endpoint,
                        source_retention,
                        prefix,
                        get_timestamp_format(config),
                    )
                    logger.info(
                        "  Keeping %d, deleting %d", len(to_keep), len(to_delete)
                    )
                    total_kept += len(to_keep)
                    if to_delete:
                        plan.append(
                            planned_endpoint_deletes(
                                source_endpoint, to_delete, f"source {volume.path}"
                            )
                        )

            except Exception as e:
                logger.error("  Error pruning source: %s", e)
                error_messages.append(f"Source {volume.path}: {e}")
                volume_had_errors = True

        # Prune target backups
        for target in volume.targets:
            target_retention = config.get_target_retention(volume, target)
            _log_retention(f"    Retention (target {target.path})", target_retention)
            if _refuse_degenerate(
                f"target {target.path}", target_retention, force, error_messages
            ):
                volume_had_errors = True
                continue
            try:
                # The same mount gate the other commands use. Without it `prune`
                # was the one command that would happily operate on the empty
                # mount-point directory of an absent drive -- listing the real
                # backups as gone and, on a target whose policy is count-based,
                # deleting whatever a previous unguarded run had written to the
                # root filesystem there. A refused target is skipped, not fatal:
                # the other targets and the source still prune.
                assert_target_mounted(target.path, target.require_mount)

                dest_kwargs = dict(endpoint_kwargs)
                thread_ssh_target_config(dest_kwargs, target)

                dest_endpoint = endpoint.choose_endpoint(
                    target.path,
                    dest_kwargs,
                    source=False,
                )
                dest_endpoint.prepare()

                to_keep, to_delete = plan_endpoint_retention(
                    dest_endpoint,
                    target_retention,
                    prefix,
                    get_timestamp_format(config),
                )
                logger.info("    Keeping %d, deleting %d", len(to_keep), len(to_delete))
                total_kept += len(to_keep)
                if to_delete:
                    plan.append(
                        planned_endpoint_deletes(
                            dest_endpoint, to_delete, f"target {target.path}"
                        )
                    )

            except Exception as e:
                if getattr(target, "optional", False):
                    # Declared as allowed to be absent; an unreachable optional
                    # target is not a prune failure. Its backups are simply not
                    # pruned this time, which is the safe direction.
                    report_optional_target_skipped(logger, target.path, e, indent="  ")
                    continue
                logger.error("  Error pruning target %s: %s", target.path, e)
                error_messages.append(f"Target {target.path}: {e}")
                volume_had_errors = True

        # Track volume failure
        if volume_had_errors:
            volumes_failed += 1

    # ---- AGGREGATE + CONFIRM + EXECUTE ----
    total_to_delete = sum(len(planned.items) for planned in plan)
    if dry_run:
        for planned in plan:
            for name in planned.names:
                logger.info("  Would delete (%s): %s", planned.label, name)
        total_deleted = total_to_delete
    elif total_to_delete == 0:
        logger.info("Nothing to prune")
    else:
        # A single confirmation before ANY deletion. An interactive TTY prompts unless --yes;
        # a non-interactive run (cron) proceeds without prompting -- a degenerate policy was
        # already refused above unless --force, so cron cannot silently mass-delete.
        proceed = getattr(args, "yes", False) or not sys.stdin.isatty()
        if not proceed:
            print(f"About to delete {total_to_delete} snapshot(s)/backup(s):")
            for planned in plan:
                print(f"  {planned.label} -- {len(planned.items)}:")
                for name in planned.names:
                    print(f"    - {name}")
            print(f"Proceed with deleting {total_to_delete}? [y/N] ", end="")
            proceed = input().strip().lower() in ("y", "yes")
        if not proceed:
            logger.info("Aborted; nothing deleted.")
        else:
            for planned in plan:
                deleted, errs = planned.execute()
                total_deleted += deleted
                logger.info("  Deleted %d (%s)", deleted, planned.label)
                for err in errs:
                    logger.error("  %s", err)
                error_messages.extend(errs)

    end_time = time.time()
    duration = end_time - start_time
    logger.info(__util__.log_heading(f"Finished at {time.ctime()}"))

    if dry_run:
        logger.info("Dry run: would delete %d, keep %d", total_deleted, total_kept)
    else:
        logger.info("Deleted %d snapshot(s), kept %d", total_deleted, total_kept)

    # Send notifications if configured (not for dry runs)
    if not dry_run:
        _send_prune_notifications(
            config,
            volumes_processed=volumes_processed,
            volumes_failed=volumes_failed,
            snapshots_pruned=total_deleted,
            duration_seconds=duration,
            errors=error_messages,
        )

    if error_messages:
        logger.warning("Encountered %d error(s)", len(error_messages))
        return 1

    return 0


def _plan_snapper_volume(
    volume: Any,
    config: Config,
    force: bool,
    plan: list[PlannedDeletes],
    error_messages: list[str],
) -> tuple[int, bool]:
    """Plan the prune of a snapper volume's destinations. Returns
    ``(kept, had_errors)``.

    The same decision `run` makes after transferring (``plan_snapper_retention``
    with the destination opened through ``snapper_destination_options``), and
    the same deletion (``delete_snapper_backups``), so the two commands cannot
    disagree about a snapper destination. The source is snapper's timeline and
    is not pruned, as in `run`.
    """
    logger.info("  Source: snapper (its timeline is managed by snapper, not pruned)")
    kept = 0
    had_errors = False
    for target in volume.targets:
        target_retention = config.get_target_retention(volume, target)
        _log_retention(f"    Retention (target {target.path})", target_retention)
        if _refuse_degenerate(
            f"target {target.path}", target_retention, force, error_messages
        ):
            had_errors = True
            continue
        try:
            assert_target_mounted(target.path, target.require_mount)
            options = snapper_destination_options(config, target)
            to_keep, to_delete = plan_snapper_retention(
                target.path, target_retention, options
            )
            logger.info("    Keeping %d, deleting %d", len(to_keep), len(to_delete))
            kept += len(to_keep)
            if to_delete:
                logger.debug(
                    "%s", format_snapper_retention_plan(target.path, to_keep, to_delete)
                )
                plan.append(
                    planned_snapper_deletes(
                        target.path, to_delete, options, f"target {target.path}"
                    )
                )
        except Exception as e:  # noqa: BLE001 - one target must not abort the rest
            if getattr(target, "optional", False):
                report_optional_target_skipped(logger, target.path, e, indent="  ")
                continue
            # An enumeration that failed is not an empty destination: nothing
            # is planned there, and the command fails rather than reporting a
            # clean prune.
            logger.error("  Error pruning target %s: %s", target.path, e)
            error_messages.append(f"Target {target.path}: {e}")
            had_errors = True
    return kept, had_errors


def _send_prune_notifications(
    config: Config,
    volumes_processed: int,
    volumes_failed: int,
    snapshots_pruned: int,
    duration_seconds: float,
    errors: list[str],
) -> None:
    """Send prune completion notifications if configured."""
    notif_config = config.global_config.notifications
    if not notif_config.is_enabled():
        return

    # Determine overall status.
    #
    # `volumes_failed` counts only volumes that failed while being PLANNED. A
    # deletion that fails during execution is recorded in `errors` and makes the
    # command exit 1, but it never touches that counter -- so a prune in which
    # every deletion failed used to notify "success" while exiting non-zero. The
    # notification is what an unattended operator actually sees, so it must not
    # be the more optimistic of the two.
    status: Literal["success", "failure", "partial"]
    if volumes_failed == 0 and not errors:
        status = "success"
    elif volumes_processed > 0 and volumes_failed == volumes_processed:
        status = "failure"
    else:
        status = "partial"

    # Create notification event
    event = create_prune_event(
        status=status,
        volumes_processed=volumes_processed,
        volumes_failed=volumes_failed,
        snapshots_pruned=snapshots_pruned,
        duration_seconds=duration_seconds,
        errors=errors,
    )

    # Convert config schema to notification module types
    email_config = EmailConfig(
        enabled=notif_config.email.enabled,
        smtp_host=notif_config.email.smtp_host,
        smtp_port=notif_config.email.smtp_port,
        smtp_user=notif_config.email.smtp_user,
        smtp_password=notif_config.email.smtp_password,
        smtp_tls=notif_config.email.smtp_tls,
        from_addr=notif_config.email.from_addr,
        to_addrs=notif_config.email.to_addrs,
        on_success=notif_config.email.on_success,
        on_failure=notif_config.email.on_failure,
        timeout=notif_config.email.timeout,
    )

    webhook_config = WebhookConfig(
        enabled=notif_config.webhook.enabled,
        url=notif_config.webhook.url,
        method=notif_config.webhook.method,
        headers=notif_config.webhook.headers,
        on_success=notif_config.webhook.on_success,
        on_failure=notif_config.webhook.on_failure,
        timeout=notif_config.webhook.timeout,
    )

    notif = NotifConfig(email=email_config, webhook=webhook_config)

    # Send notifications
    results = send_notifications(notif, event)

    for method, success in results.items():
        if success:
            logger.info("Sent %s notification", method)
        else:
            logger.warning("Failed to send %s notification", method)
