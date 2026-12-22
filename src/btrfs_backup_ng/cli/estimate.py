"""Estimate command: Calculate backup transfer sizes before execution.

Provides pre-transfer size estimates to help with:
- Bandwidth planning
- Time estimation
- Verification of expected transfers
- Space availability checking (with --check-space)
"""

import argparse
import json
import logging
from pathlib import Path
from typing import Any

from .. import __util__, endpoint
from ..__logger__ import create_logger
from ..config import ConfigError, find_config_file, load_config
from ..core.estimate import (
    TransferEstimate,
    estimate_transfer,
    format_size,
    print_estimate,
)
from ..core import remote_source
from ..core.target import TargetKind, parse_target
from ..core.space import (
    DEFAULT_SAFETY_MARGIN_PERCENT,
    SpaceCheck,
    check_space_availability,
    format_space_check,
)
from .common import (
    apply_config_verbosity,
    apply_configured_verbosity,
    local_volume_path,
    open_remote_source,
    resolve_snapshot_dir,
    get_fs_checks_mode,
    get_log_level,
    get_timestamp_format,
    resolve_timestamp_format,
    thread_ssh_target_config,
)

logger = logging.getLogger(__name__)


def execute_estimate(args: argparse.Namespace) -> int:
    """Execute the estimate command.

    Calculates and displays estimated transfer sizes for backup operations.

    Args:
        args: Parsed command line arguments

    Returns:
        Exit status: 0 when the estimate is complete (every snapshot that
        would transfer has a size, and with --check-space the destination
        has room); 1 when nothing ran (no config, no such volume, an
        endpoint that could not be opened, the estimate raised); 2 when the
        estimate ran but is not a measurement (a snapshot without a size, or
        a space check that could not be made); 3 when the space check ran on
        measured sizes and the destination is short. See EXIT_INCOMPLETE and
        EXIT_INSUFFICIENT.
    """
    log_level = get_log_level(args)
    create_logger(False, level=log_level)

    # Determine mode: config-driven or direct path
    volume_path = getattr(args, "volume", None)
    source = getattr(args, "source", None)
    destination = getattr(args, "destination", None)

    if volume_path:
        return _estimate_from_config(args, volume_path)
    elif source and destination:
        return _estimate_direct(args, source, destination)
    else:
        print(
            "Error: Specify either --volume (config-driven) or source and destination paths"
        )
        print("Usage:")
        print("  btrfs-backup-ng estimate <source> <destination>")
        print("  btrfs-backup-ng estimate --volume /home")
        return 1


def _estimate_from_config(args: argparse.Namespace, volume_path: str) -> int:
    """Estimate transfer sizes using configuration file.

    Args:
        args: Command arguments
        volume_path: Path of volume from config (e.g., /home)

    Returns:
        Exit code
    """
    # Load config
    config_path = getattr(args, "config", None)
    try:
        if config_path:
            config, _warnings = load_config(config_path)
        else:
            found_path = find_config_file()
            if not found_path:
                print("Error: No configuration file found")
                print("Use --config to specify a config file")
                return 1
            config, _warnings = load_config(found_path)
    except ConfigError as e:
        logger.error("Failed to load config: %s", e)
        return 1

    apply_config_verbosity(args, config)
    # Find volume
    volume = None
    for vol in config.get_enabled_volumes():
        if vol.path == volume_path:
            volume = vol
            break

    if not volume:
        print(f"Error: Volume '{volume_path}' not found in configuration")
        print("Available volumes:")
        for vol in config.get_enabled_volumes():
            print(f"  {vol.path}")
        return 1

    if not volume.targets:
        print(f"Error: Volume '{volume_path}' has no backup targets configured")
        return 1

    # Get target index
    target_idx = getattr(args, "target", None) or 0
    if target_idx < 0 or target_idx >= len(volume.targets):
        print(f"Error: Invalid target index {target_idx}")
        return 1

    target = volume.targets[target_idx]
    json_output = getattr(args, "json", False)

    # Prepare source endpoint. The one command whose job is to PREDICT a
    # transfer must read exactly the directory the transfer will. This joined
    # by hand, and pathlib resolves `source / absolute` to the absolute RIGHT
    # operand -- so with an absolute snapshot_dir the estimate enumerated the
    # BASE directory while the transfer reads <base>/<source name>. Measured
    # on one config: `list` showed 2 source snapshots where `estimate`
    # reported snapshot_count 0 and 0 bytes.
    source_options = {
        "snap_prefix": volume.snapshot_prefix,
        "fs_checks": "auto",
        "timestamp_format": get_timestamp_format(config),
    }
    try:
        if remote_source.is_remote(volume):
            # Read where it is, and nothing written there. A volume that was
            # never backed up has no snapshot directory yet, and so nothing
            # to estimate; listing a directory that is not there would fail
            # instead of finding nothing.
            if parse_target(target.path).kind is TargetKind.SSH:
                raise __util__.AbortError(
                    remote_source.target_refusal(volume, target.path)
                )
            try:
                source_ep, present = open_remote_source(volume, source_options)
            except __util__.AbortError:
                raise
            except Exception as e:
                logger.error("Failed to prepare source endpoint: %s", e)
                return 1
            shown = f"{remote_source.host_of(volume)}:{volume.remote_snapshot_dir()}"
            if not present:
                raise __util__.AbortError(
                    f"{volume.remote_snapshot_dir()} on "
                    f"{remote_source.host_of(volume)}, where the snapshots of "
                    f"{volume.path} are expected, does not exist: there is "
                    "nothing to estimate."
                )
        else:
            source_path = local_volume_path(volume, "`estimate --volume`")
            snapshot_dir = resolve_snapshot_dir(
                volume.snapshot_dir,
                source_path,
                subvolume=volume.snapshot_dir_subvolume,
            )
            shown = str(snapshot_dir)
    except __util__.AbortError as e:
        logger.error("%s", e)
        return 1

    try:
        if not remote_source.is_remote(volume):
            source_ep = endpoint.choose_endpoint(
                str(snapshot_dir),
                {"path": snapshot_dir, **source_options},
                source=True,
            )
            source_ep.prepare()
    except Exception as e:
        logger.error("Failed to prepare source endpoint: %s", e)
        return 1

    # Prepare destination endpoint
    try:
        dest_kwargs: dict[str, Any] = {
            "snap_prefix": volume.snapshot_prefix,
            "fs_checks": "auto",
            "timestamp_format": get_timestamp_format(config),
        }
        thread_ssh_target_config(dest_kwargs, target)

        dest_ep = endpoint.choose_endpoint(
            target.path,
            dest_kwargs,
            source=False,
        )
        dest_ep.prepare()
    except Exception as e:
        logger.error("Failed to prepare destination endpoint: %s", e)
        return 1

    # Run estimation
    try:
        estimate = estimate_transfer(source_ep, dest_ep)
    except Exception as e:
        logger.error("Estimation failed: %s", e)
        return 1

    # Output results. The status says what the words say: 0 only for a
    # complete estimate that fits, so a script need not parse the output.
    if json_output:
        return _print_json(estimate, shown, target.path, dest_ep, args)
    print_estimate(estimate, shown, target.path)
    return _print_space_check(args, dest_ep, estimate)


def _estimate_direct(args: argparse.Namespace, source: str, destination: str) -> int:
    """Estimate transfer sizes for direct source/destination paths.

    Args:
        args: Command arguments
        source: Source path
        destination: Destination path

    Returns:
        Exit code
    """
    json_output = getattr(args, "json", False)
    prefix = getattr(args, "prefix", "") or ""
    ssh_sudo = getattr(args, "ssh_sudo", False)
    ssh_key = getattr(args, "ssh_key", None)
    ssh_auth_sock = getattr(args, "ssh_auth_sock", None)

    # Prepare source endpoint
    fs_checks_mode = get_fs_checks_mode(args)
    # The configuration this mode reads for its timestamp_format also says how
    # loud the console is.
    apply_configured_verbosity(args)
    # Thread timestamp_format so custom-named snapshots are counted, not skipped
    # (which would undercount and hide an existing incremental parent).
    ts_fmt = resolve_timestamp_format(
        getattr(args, "timestamp_format", None), getattr(args, "config", None)
    )

    try:
        source_kwargs = {
            "snap_prefix": prefix,
            "fs_checks": fs_checks_mode,
            "timestamp_format": ts_fmt,
        }
        if source.startswith("ssh://"):
            # The estimate's source is the directory holding the snapshots,
            # on whichever host. choose_endpoint keeps an ssh:// source's URL
            # path under "source", the subvolume a legacy run would snapshot,
            # and left "path", which the listing reads, unset: every estimate
            # of a remote source failed to list it. The ssh options given for
            # the destination apply to the source host as well, which has to
            # list and measure its snapshots as root.
            source_kwargs["path"] = parse_target(source).path
            if getattr(args, "ssh_host_key_policy", None):
                source_kwargs["ssh_host_key_policy"] = args.ssh_host_key_policy
            if ssh_sudo:
                source_kwargs["ssh_sudo"] = True
            if ssh_key:
                source_kwargs["ssh_identity_file"] = ssh_key
            if ssh_auth_sock:
                source_kwargs["ssh_auth_sock"] = ssh_auth_sock
        else:
            source_kwargs["path"] = Path(source).resolve()

        source_ep = endpoint.choose_endpoint(
            source,
            source_kwargs,
            source=True,
        )
        source_ep.prepare()
    except Exception as e:
        logger.error("Failed to prepare source endpoint: %s", e)
        return 1

    # Prepare destination endpoint
    try:
        dest_kwargs = {
            "snap_prefix": prefix,
            "fs_checks": fs_checks_mode,
            "timestamp_format": ts_fmt,
        }
        if getattr(args, "ssh_host_key_policy", None):
            dest_kwargs["ssh_host_key_policy"] = args.ssh_host_key_policy
        if ssh_sudo:
            dest_kwargs["ssh_sudo"] = True
        if ssh_key:
            dest_kwargs["ssh_identity_file"] = ssh_key
        if ssh_auth_sock:
            dest_kwargs["ssh_auth_sock"] = ssh_auth_sock
        if not destination.startswith("ssh://"):
            dest_kwargs["path"] = Path(destination).resolve()

        dest_ep = endpoint.choose_endpoint(
            destination,
            dest_kwargs,
            source=False,
        )
        dest_ep.prepare()
    except Exception as e:
        logger.error("Failed to prepare destination endpoint: %s", e)
        return 1

    # Run estimation
    try:
        estimate = estimate_transfer(source_ep, dest_ep)
    except Exception as e:
        logger.error("Estimation failed: %s", e)
        return 1

    # Output results. The status says what the words say: 0 only for a
    # complete estimate that fits, so a script need not parse the output.
    if json_output:
        return _print_json(estimate, source, destination, dest_ep, args)
    print_estimate(estimate, source, destination)
    return _print_space_check(args, dest_ep, estimate)


#: The estimate ran but is not a measurement: a snapshot that would transfer
#: has no size, or --check-space could not be made. The convention `config
#: validate` set for "ran, but cannot answer"; 1 stays for nothing having run.
EXIT_INCOMPLETE = 2
#: --check-space ran on measured sizes and the destination is short.
EXIT_INSUFFICIENT = 3


def _exit_status(
    estimate: TransferEstimate,
    space_check: SpaceCheck | None,
    *,
    check_failed: bool,
) -> int:
    """The command's exit status, from what was measured and what was checked.

    Every snapshot that would transfer must have a size, or the total is a
    partial sum and nothing about it is a measurement. A requested check that
    could not be made is the same case. A check that was made and found the
    destination short is its own status, so a guard script reads 0 as "fits"
    without parsing the output. The command returned 0 for all of these.
    """
    if estimate.unmeasured_count or check_failed:
        return EXIT_INCOMPLETE
    if space_check is not None and not space_check.sufficient:
        return EXIT_INSUFFICIENT
    return 0


def _print_space_check(
    args: argparse.Namespace,
    dest_ep: Any,
    estimate: TransferEstimate,
) -> int:
    """Print space availability check if requested; return the exit status.

    Args:
        args: Command arguments (check for --check-space flag)
        dest_ep: Destination endpoint
        estimate: Transfer estimate with size information
    """
    if not getattr(args, "check_space", False):
        return _exit_status(estimate, None, check_failed=False)

    if estimate.total_incremental_size == 0:
        # A zero total is not self-explanatory: a snapshot whose size could not
        # be determined contributes nothing, so "nothing to transfer" and
        # "nothing could be measured" reach this line identically. Saying the
        # former when it is the latter skips the check exactly when the numbers
        # behind it are missing.
        if estimate.unmeasured_count:
            print(
                f"\nCannot check space: the size of {estimate.unmeasured_count} "
                f"snapshot(s) could not be determined, so the total is not a "
                f"measurement of what would transfer. Space was NOT verified."
            )
            return EXIT_INCOMPLETE
        print("\nNo data to transfer - skipping space check.")
        return 0

    safety_margin = getattr(args, "safety_margin", DEFAULT_SAFETY_MARGIN_PERCENT)

    try:
        space_info = dest_ep.get_space_info()
        space_check = check_space_availability(
            space_info,
            estimate.total_incremental_size,
            safety_margin_percent=safety_margin,
            estimate_bound=estimate.total_bound,
        )
        print()
        print(format_space_check(space_check))
    except Exception as e:
        logger.warning("Could not check destination space: %s", e)
        print(f"\nWarning: Could not check destination space: {e}")
        return _exit_status(estimate, None, check_failed=True)
    if estimate.unmeasured_count:
        # A partial total was checked: some of what would transfer is not in
        # it, so the verdict above is not about the whole transfer.
        print(
            f"The size of {estimate.unmeasured_count} snapshot(s) could not be "
            f"determined, so the total checked is a partial sum. Space was NOT "
            f"verified."
        )
    return _exit_status(estimate, space_check, check_failed=False)


def _print_json(
    estimate: TransferEstimate,
    source: str,
    destination: str,
    dest_ep: Any = None,
    args: argparse.Namespace | None = None,
) -> int:
    """Print estimate as JSON; return the exit status.

    Args:
        estimate: The transfer estimate
        source: Source path for display
        destination: Destination path for display
        dest_ep: Optional destination endpoint for space checking
        args: Optional command arguments
    """
    data: dict[str, Any] = {
        "source": source,
        "destination": destination,
        "snapshot_count": estimate.snapshot_count,
        "new_snapshot_count": estimate.new_snapshot_count,
        "skipped_count": estimate.skipped_count,
        "total_transfer_bytes": estimate.total_incremental_size,
        "total_transfer_human": format_size(estimate.total_incremental_size),
        # A consumer scripting against this must be able to tell a measurement
        # from a floor; the human output says so in words, and dropping it here
        # would leave the machine-readable form the more misleading of the two.
        "total_transfer_is_lower_bound": estimate.total_is_lower_bound,
        # The mirror image: a full size that only `du` could measure counts
        # sparse-file holes and shared data in full, so the total is a ceiling.
        "total_transfer_is_upper_bound": estimate.total_is_upper_bound,
        # Snapshots that would transfer and have no size at all. Above zero the
        # totals are partial sums and the command exits 2.
        "unmeasured_count": estimate.unmeasured_count,
        "total_full_bytes": estimate.total_full_size,
        "total_full_human": format_size(estimate.total_full_size),
        "estimation_time_seconds": round(estimate.estimation_time, 2),
        "snapshots": [],
    }

    for snap in estimate.snapshots:
        snap_data = {
            "name": snap.name,
            "full_size_bytes": snap.full_size,
            "full_size_human": format_size(snap.full_size),
            "is_incremental": snap.is_incremental,
            "method": snap.method,
        }
        if snap.is_incremental:
            snap_data["incremental_size_bytes"] = snap.incremental_size
            snap_data["incremental_size_human"] = format_size(snap.incremental_size)
            snap_data["parent"] = snap.parent_name

        data["snapshots"].append(snap_data)

    # Add space check if requested
    space_check: SpaceCheck | None = None
    check_failed = False
    if args and getattr(args, "check_space", False) and dest_ep:
        safety_margin = getattr(args, "safety_margin", DEFAULT_SAFETY_MARGIN_PERCENT)
        try:
            space_info = dest_ep.get_space_info()
            space_check = check_space_availability(
                space_info,
                estimate.total_incremental_size,
                safety_margin_percent=safety_margin,
                estimate_bound=estimate.total_bound,
            )
            data["space_check"] = {
                "path": space_info.path,
                "total_bytes": space_info.total_bytes,
                "total_human": format_size(space_info.total_bytes),
                "available_bytes": space_info.available_bytes,
                "available_human": format_size(space_info.available_bytes),
                "quota_enabled": space_info.quota_enabled,
                "quota_limit_bytes": space_info.quota_limit,
                "quota_used_bytes": space_info.quota_used,
                "effective_available_bytes": space_check.effective_limit,
                "effective_available_human": format_size(space_check.effective_limit),
                "required_with_margin_bytes": space_check.required_with_margin,
                "required_with_margin_human": format_size(
                    space_check.required_with_margin
                ),
                "safety_margin_percent": space_check.safety_margin_percent,
                "sufficient": space_check.sufficient,
                "available_after_bytes": space_check.available_after,
                "available_after_human": format_size(space_check.available_after),
                "source": space_info.source,
            }
            if space_check.warning_message:
                data["space_check"]["warning"] = space_check.warning_message
        except Exception as e:
            data["space_check"] = {
                "error": str(e),
                "sufficient": None,
            }
            space_check = None
            check_failed = True

    print(json.dumps(data, indent=2))
    return _exit_status(estimate, space_check, check_failed=check_failed)
