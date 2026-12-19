"""Snapper integration CLI commands.

This module provides CLI commands for discovering, listing, and backing up
snapper-managed snapshots.
"""

import argparse
import json
import logging
from pathlib import Path
from typing import Any, cast

from ..__logger__ import create_logger
from ..snapper import SnapperScanner
from ..snapper.scanner import SnapperNotFoundError
from .common import (
    apply_configured_verbosity,
    btrfs_debug_enabled,
    compressed_data_enabled,
    get_log_level,
    load_configured,
    resolve_timestamp_format,
)

logger = logging.getLogger(__name__)


def execute_snapper(args: argparse.Namespace) -> int:
    """Execute snapper subcommand.

    Args:
        args: Parsed arguments

    Returns:
        Exit code
    """
    if not args.snapper_action:
        print("No snapper action specified. Use 'snapper --help' for usage.")
        return 1

    handlers = {
        "detect": _handle_detect,
        "list": _handle_list,
        "backup": _handle_backup,
        "status": _handle_status,
        "restore": _handle_restore,
        "generate-config": _handle_generate_config,
    }

    handler = handlers.get(args.snapper_action)
    if handler:
        return handler(args)
    else:
        print(f"Unknown snapper action: {args.snapper_action}")
        return 1


def _handle_detect(args: argparse.Namespace) -> int:
    """Handle 'snapper detect' command."""
    try:
        scanner = SnapperScanner()
        configs = scanner.list_configs()
    except SnapperNotFoundError as e:
        if args.json:
            print(json.dumps({"error": str(e), "configs": []}))
        else:
            print(f"Snapper not found: {e}")
        return 1

    if args.json:
        result = {
            "configs": [
                {
                    "name": c.name,
                    "subvolume": str(c.subvolume),
                    "fstype": c.fstype,
                    "valid": c.is_valid(),
                    "snapshots_dir": str(c.snapshots_dir),
                }
                for c in configs
            ]
        }
        print(json.dumps(result, indent=2))
    else:
        if not configs:
            print("No snapper configurations found.")
            return 0

        print(f"Found {len(configs)} snapper configuration(s):\n")
        for config in configs:
            status = "OK" if config.is_valid() else "INVALID"
            print(f"  {config.name}:")
            print(f"    Subvolume:     {config.subvolume}")
            print(f"    Snapshots dir: {config.snapshots_dir}")
            print(f"    Status:        {status}")
            if config.allow_users:
                print(f"    Allowed users: {', '.join(config.allow_users)}")
            print()

    return 0


def _handle_list(args: argparse.Namespace) -> int:
    """Handle 'snapper list' command."""
    # -c names a snapper config here, not a configuration file.
    apply_configured_verbosity(args, default_locations=True)
    try:
        scanner = SnapperScanner()
    except SnapperNotFoundError as e:
        if args.json:
            print(json.dumps({"error": str(e)}))
        else:
            print(f"Snapper not found: {e}")
        return 1

    # Determine which configs to list
    if args.config:
        config = scanner.get_config(args.config)
        if config is None:
            if args.json:
                print(json.dumps({"error": f"Config not found: {args.config}"}))
            else:
                print(f"Snapper config not found: {args.config}")
            return 1
        configs = [config]
    else:
        try:
            configs = scanner.list_configs()
        except SnapperNotFoundError:
            configs = []

    if not configs:
        if args.json:
            print(json.dumps({"configs": []}))
        else:
            print("No snapper configurations found.")
        return 0

    # Get type filter
    include_types = args.type if args.type else None

    # Backup names honor --timestamp-format (else [global] config) so the
    # displayed name matches what a backup would write on disk.
    backup_fmt = resolve_timestamp_format(
        getattr(args, "timestamp_format", None), getattr(args, "config", None)
    )

    all_data: list[dict[str, Any]] = []

    for config in configs:
        try:
            snapshots = scanner.get_snapshots(config, include_types=include_types)
        except Exception as e:
            logger.warning("Failed to get snapshots for %s: %s", config.name, e)
            snapshots = []

        config_data = {
            "name": config.name,
            "subvolume": str(config.subvolume),
            "snapshots": [
                {
                    "number": s.number,
                    "type": s.snapshot_type,
                    "date": s.date.isoformat(),
                    "description": s.description,
                    "cleanup": s.cleanup,
                    "pre_num": s.pre_num,
                    "backup_name": s.get_backup_name(backup_fmt),
                }
                for s in snapshots
            ],
        }
        all_data.append(config_data)

    if args.json:
        print(json.dumps({"configs": all_data}, indent=2))
    else:
        for config_data in all_data:
            print(f"Config: {config_data['name']} ({config_data['subvolume']})")
            print("-" * 60)

            if not config_data["snapshots"]:
                print("  No snapshots found.")
            else:
                # Table header
                print(f"  {'NUM':>6}  {'TYPE':<6}  {'DATE':<19}  {'DESCRIPTION'}")
                print(f"  {'-' * 6}  {'-' * 6}  {'-' * 19}  {'-' * 20}")

                snapshots_list = cast(list[dict[str, Any]], config_data["snapshots"])
                for snap in snapshots_list:
                    date_val = str(snap["date"])
                    date_str = date_val[:19].replace("T", " ")
                    desc_val = snap["description"]
                    desc = str(desc_val)[:30] if desc_val else ""
                    print(
                        f"  {snap['number']:>6}  {snap['type']:<6}  {date_str}  {desc}"
                    )

            print()

    return 0


def _handle_backup(args: argparse.Namespace) -> int:
    """Handle 'snapper backup' command."""
    from ..core.operations import (
        get_snapper_snapshots_for_backup,
        send_snapper_snapshot,
        sync_snapper_snapshots,
    )

    # Set up Rich logging like other commands
    log_level = get_log_level(args)
    create_logger(False, level=log_level)
    # CONFIG names a snapper config here, not a configuration file.
    configured = apply_configured_verbosity(args, default_locations=True)

    try:
        scanner = SnapperScanner()
    except SnapperNotFoundError as e:
        logger.error("Snapper not found: %s", e)
        return 1

    # Validate config exists
    config = scanner.get_config(args.config)
    if config is None:
        logger.error("Snapper config not found: %s", args.config)
        return 1

    # Destination path
    # Backup layout: {target}/.snapshots/{num}/snapshot
    target_path = args.target

    # Route the destination through the endpoint layer so ssh:// and raw
    # targets are parsed correctly instead of being treated as local paths.
    from ..endpoint import choose_endpoint

    endpoint_config: dict[str, Any] = {
        "path": target_path,
        "snap_prefix": "",
        # Honor --timestamp-format, else [global] config, else the default.
        "timestamp_format": resolve_timestamp_format(
            getattr(args, "timestamp_format", None),
            getattr(args, "config", None),
        ),
        "compressed_data": compressed_data_enabled(args, configured),
    }
    # Thread SSH options so ssh:// (remote btrfs receive) and raw+ssh:// targets
    # honor --ssh-sudo / --ssh-key.
    if getattr(args, "ssh_sudo", False):
        endpoint_config["ssh_sudo"] = True
    if getattr(args, "ssh_key", None):
        endpoint_config["ssh_identity_file"] = args.ssh_key
        endpoint_config["ssh_key"] = args.ssh_key
    if getattr(args, "ssh_auth_sock", None):
        endpoint_config["ssh_auth_sock"] = args.ssh_auth_sock
    if getattr(args, "ssh_host_key_policy", None):
        endpoint_config["ssh_host_key_policy"] = args.ssh_host_key_policy
    # Encryption for raw targets. Threaded from the CLI flags; fail closed below so
    # this path can never silently write plaintext when encryption was requested.
    encrypt = getattr(args, "encrypt", None) or "none"
    if encrypt != "none":
        endpoint_config["encrypt"] = encrypt
        endpoint_config["gpg_recipient"] = getattr(args, "gpg_recipient", None)
        endpoint_config["gpg_keyring"] = getattr(args, "gpg_keyring", None)
        endpoint_config["openssl_cipher"] = getattr(args, "openssl_cipher", None)
    # Compression for raw targets must be owned by the raw endpoint (recorded in the
    # sidecar so restore can reverse it), not the transfer layer -- else the backup
    # is unrestorable. Thread it here; send_snapshot suppresses the transfer-layer
    # stage for raw so it is not double-compressed.
    compress = getattr(args, "compress", None) or "none"
    if compress != "none":
        endpoint_config["compress"] = compress
    destination_endpoint = choose_endpoint(target_path, endpoint_config)
    from ..endpoint import assert_compression_applied, assert_encryption_applied

    assert_encryption_applied(encrypt, destination_endpoint)
    assert_compression_applied(compress, destination_endpoint)

    # Determine if this is a local or remote transfer
    is_remote = getattr(destination_endpoint, "_is_remote", False)

    # Build transfer options
    # For local transfers: no compression (Rich progress bar)
    # For remote transfers: use zstd compression
    options = {
        "show_progress": True,
        "compress": getattr(args, "compress", None)
        or ("zstd" if is_remote else "none"),
        "rate_limit": getattr(args, "rate_limit", None),
    }

    # Get type filter
    include_types = args.type if args.type else ["single", "pre", "post"]

    # If specific snapshot requested
    if args.snapshot:
        snapshot = scanner.get_snapshot(config, args.snapshot)
        if snapshot is None:
            logger.error(
                "Snapshot %s not found in config %s", args.snapshot, args.config
            )
            return 1

        if args.dry_run:
            logger.info("Would backup snapshot %d", snapshot.number)
            return 0

        try:
            # Decide skip + parent by CORRESPONDENCE (received_uuid for btrfs, name for raw)
            # via the shared planner -- the same authority as a full sync, so a recycled
            # snapper number is handled correctly and raw gets incrementals.
            from ..core.operations import (
                _create_snapper_snapshot_wrapper,
                _snapper_dest_view,
            )
            from ..core.planning import plan_transfer_sequence

            all_snaps = scanner.get_snapshots(config)
            wrappers = [
                _create_snapper_snapshot_wrapper(s, destination_endpoint)
                for s in all_snaps
            ]
            by_name = {w.get_name(): s for w, s in zip(wrappers, all_snaps)}
            target_wrapper = next(
                (w for w, s in zip(wrappers, all_snaps) if s.number == snapshot.number),
                None,
            )
            if target_wrapper is None:  # target not in the scan; wrap it directly
                target_wrapper = _create_snapper_snapshot_wrapper(
                    snapshot, destination_endpoint
                )
                wrappers.append(target_wrapper)
                by_name[target_wrapper.get_name()] = snapshot

            dest_view = _snapper_dest_view(destination_endpoint)
            plan = plan_transfer_sequence(
                wrappers,
                dest_view,
                only=target_wrapper,
                lineage=target_wrapper.endpoint.subvolume_parents,
            )
            if not plan:
                logger.info(
                    "Snapshot %d already backed up at destination", snapshot.number
                )
                return 0

            parent_w = plan[0][1]
            parent = by_name.get(parent_w.get_name()) if parent_w else None
            if parent is not None:
                logger.debug("Found parent snapshot %d for incremental", parent.number)

            send_snapper_snapshot(
                snapshot,
                destination_endpoint,
                parent_snapper_snapshot=parent,
                options=options,
            )
            return 0
        except Exception as e:
            logger.error("Failed to backup snapshot: %s", e)
            return 1

    # Otherwise, sync all eligible snapshots
    if args.dry_run:
        snapshots = get_snapper_snapshots_for_backup(
            scanner,
            args.config,
            include_types=include_types,
            min_age=args.min_age,
        )
        logger.info("Would backup %d snapshot(s):", len(snapshots))
        for snap in snapshots:
            logger.info("  %d", snap.number)
        return 0

    try:
        # Create a simple snapper config object for filtering
        class SnapperFilterConfig:
            def __init__(self):
                self.include_types = include_types
                self.exclude_cleanup = []
                self.min_age = args.min_age

        sync_snapper_snapshots(
            scanner,
            args.config,
            destination_endpoint,
            snapper_config=SnapperFilterConfig(),
            options=options,
        )
        return 0
    except Exception as e:
        logger.error("Backup failed: %s", e)
        logger.exception("Backup failed")
        return 1


def _handle_status(args: argparse.Namespace) -> int:
    """Handle 'snapper status' command."""
    from ..core.operations import _list_snapper_backups_at_destination
    from ..endpoint import choose_endpoint

    # -c names a snapper config here, not a configuration file.
    apply_configured_verbosity(args, default_locations=True)
    try:
        scanner = SnapperScanner()
    except SnapperNotFoundError as e:
        if args.json:
            print(json.dumps({"error": str(e)}))
        else:
            print(f"Snapper not found: {e}")
        return 1

    # Determine which configs to check
    if args.config:
        config = scanner.get_config(args.config)
        if config is None:
            if args.json:
                print(json.dumps({"error": f"Config not found: {args.config}"}))
            else:
                print(f"Snapper config not found: {args.config}")
            return 1
        configs = [config]
    else:
        try:
            configs = scanner.list_configs()
        except SnapperNotFoundError:
            configs = []

    if not configs:
        if args.json:
            print(json.dumps({"configs": []}))
        else:
            print("No snapper configurations found.")
        return 0

    # If target specified, check backup status there
    if args.target:
        # Resolve the format the same way `snapper backup` does, so the local
        # names we recompute match the on-disk backup filenames (else the
        # backed-up/pending counts are wrong under a custom timestamp_format).
        status_fmt = resolve_timestamp_format(
            getattr(args, "timestamp_format", None), getattr(args, "config", None)
        )
        try:
            endpoint_config = {
                "path": args.target,
                "snap_prefix": "",
                "timestamp_format": status_fmt,
            }
            endpoint = choose_endpoint(endpoint_config["path"], endpoint_config)
            backed_up = _list_snapper_backups_at_destination(endpoint)
        except Exception as e:
            if args.json:
                print(json.dumps({"error": f"Cannot access target: {e}"}))
            else:
                print(f"Cannot access target: {e}")
            return 1

        status_data = []
        for config in configs:
            try:
                snapshots = scanner.get_snapshots(config)
            except Exception:
                snapshots = []

            # Count backed up vs not backed up
            snapshot_names = {s.get_backup_name(status_fmt) for s in snapshots}
            backed_up_count = len(snapshot_names & backed_up)
            not_backed_up = len(snapshot_names) - backed_up_count

            status_data.append(
                {
                    "config": config.name,
                    "total_snapshots": len(snapshots),
                    "backed_up": backed_up_count,
                    "pending": not_backed_up,
                }
            )

        if args.json:
            print(json.dumps({"target": args.target, "status": status_data}, indent=2))
        else:
            print(f"Backup status at {args.target}:\n")
            for status in status_data:
                print(f"  {status['config']}:")
                print(f"    Total snapshots: {status['total_snapshots']}")
                print(f"    Backed up:       {status['backed_up']}")
                print(f"    Pending:         {status['pending']}")
                print()

    else:
        # Just show local snapshot counts
        status_data = []
        for config in configs:
            try:
                snapshots = scanner.get_snapshots(config)
            except Exception:
                snapshots = []

            # Count by type
            by_type: dict[str, int] = {}
            for s in snapshots:
                by_type[s.snapshot_type] = by_type.get(s.snapshot_type, 0) + 1

            status_data.append(
                {
                    "config": config.name,
                    "subvolume": str(config.subvolume),
                    "total_snapshots": len(snapshots),
                    "by_type": by_type,
                }
            )

        if args.json:
            print(json.dumps({"status": status_data}, indent=2))
        else:
            print("Snapper snapshot status:\n")
            for status in status_data:
                print(f"  {status['config']} ({status['subvolume']}):")
                print(f"    Total snapshots: {status['total_snapshots']}")
                by_type_dict = status["by_type"]
                if by_type_dict and isinstance(by_type_dict, dict):
                    for snap_type, count in sorted(by_type_dict.items()):
                        print(f"      {snap_type}: {count}")
                print()

    return 0


def _backup_date_matches(backup: dict, date_filter: str) -> bool:
    """True if the backup's snapper date starts with date_filter (prefix match).

    A prefix lets "2024-01-01" match any time that day, and a full
    "2024-01-01 12:00:00" match exactly -- the same format shown in --list.
    """
    meta = backup.get("metadata")
    if meta is None or getattr(meta, "date", None) is None:
        return False
    # Accept an ISO-8601 'T' separator (what datetime.isoformat() emits, and the
    # intuitive form to type) even though str(meta.date) is space-separated.
    if len(date_filter) > 10 and date_filter[10] == "T":
        date_filter = date_filter[:10] + " " + date_filter[11:]
    return str(meta.date).startswith(date_filter)


def _backup_recency_key(backup: dict) -> tuple[str, str]:
    """Sort key for choosing the newest of a colliding snapper number.

    Newest snapper date wins; backup_name breaks a same-date tie for determinism.
    """
    meta = backup.get("metadata")
    date = str(meta.date) if meta and getattr(meta, "date", None) else ""
    return (date, backup.get("backup_name") or "")


def _handle_restore(args: argparse.Namespace) -> int:
    """Handle 'snapper restore' command."""
    from ..core.restore import (
        list_snapper_backups,
        restore_snapper_snapshots,
    )

    # The [global] settings this command uses, read from the default locations:
    # CONFIG names a snapper config here, not a configuration file. With --json,
    # read before the console logger is set up: it writes to stdout, where the
    # listing goes, so a configuration that could not be read is said elsewhere.
    log_level = get_log_level(args)
    if getattr(args, "json", False):
        configured = load_configured(None)
        create_logger(False, level=log_level)
    else:
        create_logger(False, level=log_level)
        configured = apply_configured_verbosity(args, default_locations=True)

    source_path = args.source

    # Thread SSH options so a raw+ssh:// source written with --ssh-sudo (root-owned
    # remote dir/streams) is READ BACK with the same options -- else the remote
    # ls/cat run without sudo and the backups enumerate as empty (mirrors how the
    # backup path builds its endpoint config).
    endpoint_options: dict[str, Any] = {}
    if getattr(args, "ssh_sudo", False):
        endpoint_options["ssh_sudo"] = True
    # The restore pins the backup on its location for the duration; a location
    # the operator can read but not write says so with --skip-remote-lock.
    if getattr(args, "skip_remote_lock", None):
        endpoint_options["skip_remote_lock"] = True
    # -vv on the remote or local `btrfs send` and on the `btrfs receive` into
    # the slot, with every line they print logged.
    if btrfs_debug_enabled(args):
        endpoint_options["btrfs_debug"] = True
    # The send that reads the location back.
    if compressed_data_enabled(args, configured):
        endpoint_options["compressed_data"] = True
    if getattr(args, "ssh_key", None):
        endpoint_options["ssh_identity_file"] = args.ssh_key
        endpoint_options["ssh_key"] = args.ssh_key
    if getattr(args, "ssh_auth_sock", None):
        endpoint_options["ssh_auth_sock"] = args.ssh_auth_sock
    if getattr(args, "ssh_host_key_policy", None):
        endpoint_options["ssh_host_key_policy"] = args.ssh_host_key_policy
    # Decryption settings for an encrypted raw snapper backup. Threaded only when
    # supplied so the sidecar-recorded cipher stays authoritative; carried through
    # _restore_endpoint_config into the raw endpoint that decodes the stream.
    if getattr(args, "gpg_keyring", None):
        endpoint_options["gpg_keyring"] = args.gpg_keyring
    if getattr(args, "openssl_cipher", None):
        endpoint_options["openssl_cipher"] = args.openssl_cipher

    # List mode - show available backups
    if args.list:
        try:
            backups = list_snapper_backups(source_path, endpoint_options)
        except Exception as e:
            if args.json:
                print(json.dumps({"error": str(e)}))
            else:
                logger.error("Failed to list backups: %s", e)
            return 1

        if args.json:
            result = {
                "source": source_path,
                "backups": [
                    {
                        "number": b["number"],
                        "type": b["metadata"].type if b.get("metadata") else None,
                        "date": str(b["metadata"].date) if b.get("metadata") else None,
                        "description": b["metadata"].description
                        if b.get("metadata")
                        else None,
                        # backup_name is the unique identity for raw backups (None for
                        # btrfs) -- pass it to --backup-name to restore an exact copy.
                        "backup_name": b.get("backup_name"),
                    }
                    for b in backups
                ],
            }
            print(json.dumps(result, indent=2))
        else:
            if not backups:
                logger.info("No snapper backups found at %s", source_path)
                return 0

            # A NAME column is only meaningful for raw targets (btrfs uses the number,
            # which is unique there); show it only when at least one backup has a name.
            has_names = any(b.get("backup_name") for b in backups)
            logger.info("Snapper backups at %s:", source_path)
            print()
            if has_names:
                print(
                    f"  {'NUM':>6}  {'TYPE':<6}  {'DATE':<19}  {'DESCRIPTION':<30}  NAME"
                )
                print(f"  {'-' * 6}  {'-' * 6}  {'-' * 19}  {'-' * 30}  {'-' * 24}")
            else:
                print(f"  {'NUM':>6}  {'TYPE':<6}  {'DATE':<19}  {'DESCRIPTION'}")
                print(f"  {'-' * 6}  {'-' * 6}  {'-' * 19}  {'-' * 30}")

            for b in backups:
                meta = b.get("metadata")
                snap_type = meta.type if meta else "?"
                date = str(meta.date)[:19] if meta and meta.date else "?"
                desc = (meta.description or "")[:30] if meta else ""
                if has_names:
                    # NAME is untruncated so it can be copied into --backup-name.
                    name = b.get("backup_name") or ""
                    print(
                        f"  {b['number']:>6}  {snap_type:<6}  {date}  {desc:<30}  {name}"
                    )
                else:
                    print(f"  {b['number']:>6}  {snap_type:<6}  {date}  {desc}")

            print(f"\nTotal: {len(backups)} backup(s)")
            if has_names:
                print(
                    "\nTip: when a snapper number was reused, restore a specific copy "
                    "with --backup-name <NAME> or --snapshot <NUM> --date <DATE>."
                )

        return 0

    # CONFIG is optional only in --list mode (listing just reads the source). For an
    # actual restore it names the local config to restore INTO, so require it here.
    if not args.config:
        logger.error(
            "CONFIG is required to restore (it is only optional with --list). "
            "Example: btrfs-backup-ng snapper restore %s root --snapshot NUM",
            source_path,
        )
        return 1

    # Validate local snapper config exists
    try:
        scanner = SnapperScanner()
        local_config = scanner.get_config(args.config)
        if local_config is None:
            logger.error("Local snapper config not found: %s", args.config)
            return 1
    except SnapperNotFoundError as e:
        logger.error("Snapper not found: %s", e)
        return 1

    # Determine what to restore
    snapshot_numbers = args.snapshot if args.snapshot else None
    backup_names = getattr(args, "backup_name", None) or None
    restore_all = getattr(args, "all", False)
    date_filter = getattr(args, "date", None)

    if not snapshot_numbers and not backup_names and not restore_all:
        if date_filter:
            # --date is a narrowing FILTER, not a selector -- point the user there
            # instead of the generic message (they likely expected --date to select).
            logger.error(
                "--date only narrows a selection; combine it with --snapshot NUM, "
                "--backup-name NAME, or --all (e.g. --all --date %s).",
                date_filter,
            )
        else:
            logger.error(
                "Specify --snapshot NUM, --backup-name NAME, or --all to restore "
                "snapshots."
            )
        logger.info("Use --list to see available backups.")
        return 1

    # Get available backups
    try:
        backups = list_snapper_backups(source_path, endpoint_options)
    except Exception as e:
        logger.error("Failed to list backups: %s", e)
        return 1

    if not backups:
        logger.error("No backups found at %s", source_path)
        return 1

    # A --date refinement narrows the candidate pool BEFORE selection, so
    # `--snapshot N --date D` picks the D-dated copy of N rather than the newest.
    candidates = backups
    if date_filter:
        candidates = [b for b in backups if _backup_date_matches(b, date_filter)]
        if not candidates:
            logger.error(
                "No backups match --date %s (expected a YYYY-MM-DD[ HH:MM:SS] prefix; "
                "see --list for exact dates).",
                date_filter,
            )
            return 1

    # Build the selection.
    #   --backup-name : EXACT identity, restored as-is (no dedup).
    #   --snapshot    : by number; on a reused-number collision, restore the NEWEST
    #                   and warn -- --backup-name/--date reach an older one.
    #   --all         : everything (after any --date filter).
    to_restore: list[dict] = []
    seen: set = set()

    def _add(b: dict) -> None:
        key = b.get("backup_name") or ("num", b["number"])
        if key not in seen:
            seen.add(key)
            to_restore.append(b)

    if restore_all:
        for b in candidates:
            _add(b)

    if backup_names:
        for name in backup_names:
            matches = [b for b in candidates if b.get("backup_name") == name]
            if not matches:
                logger.error(
                    "Backup name %r not found at %s%s",
                    name,
                    source_path,
                    f" matching --date {date_filter}" if date_filter else "",
                )
                return 1
            for b in matches:
                _add(b)

    # --all already added every candidate, so an explicit --snapshot adds nothing --
    # skip it to avoid a FALSE "restoring the newest, older unreachable" warning when
    # the older copy is in fact already being restored under --all.
    if snapshot_numbers and not restore_all:
        for num in snapshot_numbers:
            matches = [b for b in candidates if b["number"] == num]
            if not matches:
                logger.error(
                    "Snapshot number %d not found at %s%s",
                    num,
                    source_path,
                    f" matching --date {date_filter}" if date_filter else "",
                )
                return 1
            if len(matches) > 1:
                # Reused number: newest wins, warn with an actionable path.
                matches.sort(key=_backup_recency_key, reverse=True)
                chosen = matches[0]
                logger.warning(
                    "Multiple backups share number %d; restoring the newest (%s). "
                    "Use --backup-name or --date to restore an older copy.",
                    num,
                    chosen.get("backup_name") or chosen["number"],
                )
                _add(chosen)
            else:
                _add(matches[0])

    if not to_restore:
        logger.error("None of the requested snapshots found in backup")
        return 1

    # Sort by number (oldest first for proper incremental chain)
    to_restore.sort(key=lambda b: b["number"])

    logger.info("Will restore %d snapshot(s)", len(to_restore))

    # Build transfer options
    options = {
        "show_progress": True,
    }

    # One transfer through the engine for the whole selection: the planner
    # chooses each increment's parent from what the LOCAL config already
    # holds, by identity, and the executor lands every copy in the next free
    # slot. What was selected is restored exactly as selected.
    try:
        stats = restore_snapper_snapshots(
            backup_path=source_path,
            backups=backups,
            selected=to_restore,
            snapper_config_name=args.config,
            options=options,
            dry_run=args.dry_run,
            endpoint_options=endpoint_options,
        )
    except Exception as e:
        logger.error("Failed to restore: %s", e)
        return 1

    restored_count = stats["restored"]
    failed_count = stats["failed"]

    # Summary
    logger.info("")
    logger.info("Restore complete:")
    logger.info("  Restored: %d", restored_count)
    logger.info("  Failed: %d", failed_count)

    # snapperd caches its snapshot list, so a slot created out-of-band (here, not via
    # `snapper create`) is not visible to `snapper diff`/`undochange`/etc. until the
    # daemon reloads. Measured: `snapper list` does NOT make it reload (the slot stays
    # absent across repeated lists); restarting snapperd does, and so does a reboot.
    if restored_count > 0 and not args.dry_run:
        logger.info("")
        logger.info(
            "Note: restart snapper's daemon ('systemctl restart snapperd', as root) "
            "or reboot so it sees the restored snapshot(s) in config %s before "
            "'snapper diff'/'undochange'/rollback; 'snapper list' alone does not "
            "make it look again.",
            args.config,
        )

    return 1 if failed_count > 0 else 0


def _handle_generate_config(args: argparse.Namespace) -> int:
    """Handle 'snapper generate-config' command.

    Generates TOML configuration for snapper-managed volumes.
    """
    try:
        scanner = SnapperScanner()
        all_configs = scanner.list_configs()
    except SnapperNotFoundError as e:
        if args.json:
            print(json.dumps({"error": str(e)}))
        else:
            print(f"Snapper not found: {e}")
        return 1

    if not all_configs:
        if args.json:
            print(json.dumps({"error": "No snapper configurations found"}))
        else:
            print("No snapper configurations found.")
        return 1

    # Filter configs if specific ones requested
    if args.config:
        configs = [c for c in all_configs if c.name in args.config]
        missing = set(args.config) - {c.name for c in configs}
        if missing:
            print(f"Warning: Config(s) not found: {', '.join(missing)}")
    else:
        configs = all_configs

    if not configs:
        print("No matching snapper configurations.")
        return 1

    # Get snapshot types (default to single)
    include_types = args.type if args.type else ["single"]

    # Build volume configs
    volumes_data: list[dict[str, Any]] = []
    for config in configs:
        volume: dict[str, Any] = {
            "path": str(config.subvolume),
            "source": "snapper",
            "snapper": {
                "config_name": config.name,
                "include_types": include_types,
                "min_age": args.min_age,
            },
        }

        # Add target if specified
        if args.target:
            # For snapper backups, the target should include a subdirectory
            # for the snapper config to keep backups organized
            target_path = args.target
            if not target_path.endswith(f"/{config.name}"):
                target_path = f"{target_path.rstrip('/')}/{config.name}"
            target = {"path": target_path}
            if args.target.startswith("ssh://") and args.ssh_sudo:
                target["ssh_sudo"] = True
            volume["targets"] = [target]

        volumes_data.append(volume)

    # JSON output
    if args.json:
        print(json.dumps({"volumes": volumes_data}, indent=2))
        return 0

    # Generate TOML
    toml_lines = _generate_snapper_toml(volumes_data, args.target)
    toml_content = "\n".join(toml_lines)

    # Append mode
    if args.append:
        return _append_to_config(args.append, toml_content)

    # Write to file
    if args.output:
        try:
            output_path = Path(args.output).expanduser()
            output_path.parent.mkdir(parents=True, exist_ok=True)
            output_path.write_text(toml_content)
            print(f"Configuration written to: {output_path}")
            return 0
        except OSError as e:
            print(f"Error writing file: {e}")
            return 1

    # Print to stdout
    print(toml_content)
    return 0


def _generate_snapper_toml(
    volumes_data: list[dict[str, Any]], target: str | None
) -> list[str]:
    """Generate TOML lines for snapper volume configs.

    Args:
        volumes_data: List of volume configuration dictionaries
        target: Optional default target path

    Returns:
        List of TOML lines
    """
    lines = [
        "# Snapper volume configuration",
        "# Generated by: btrfs-backup-ng snapper generate-config",
        "#",
        "# These volumes use snapper as the snapshot source.",
        "# Snapshots are discovered from snapper rather than managed directly.",
        "# Backups use snapper's native directory layout: .snapshots/{num}/snapshot",
        "",
    ]

    for volume in volumes_data:
        lines.append("[[volumes]]")
        lines.append(f'path = "{volume["path"]}"')
        lines.append(f'source = "{volume["source"]}"')
        lines.append("")

        # Snapper section
        snapper = volume["snapper"]
        lines.append("[volumes.snapper]")
        lines.append(f'config_name = "{snapper["config_name"]}"')

        types_str = ", ".join(f'"{t}"' for t in snapper["include_types"])
        lines.append(f"include_types = [{types_str}]")
        lines.append(f'min_age = "{snapper["min_age"]}"')
        lines.append("")

        # Target section
        if "targets" in volume:
            for tgt in volume["targets"]:
                lines.append("[[volumes.targets]]")
                lines.append(f'path = "{tgt["path"]}"')
                if tgt.get("ssh_sudo"):
                    lines.append("ssh_sudo = true")
                lines.append("")
        elif target is None:
            # Add placeholder target
            lines.append("# [[volumes.targets]]")
            lines.append('# path = "/mnt/backup/{config_name}"')
            lines.append("# ssh_sudo = false")
            lines.append("")

    return lines


def _append_to_config(config_path: str, new_content: str) -> int:
    """Append snapper volume config to existing TOML file.

    Args:
        config_path: Path to existing config file
        new_content: TOML content to append

    Returns:
        Exit code
    """
    try:
        path = Path(config_path).expanduser()

        if not path.exists():
            print(f"Config file not found: {path}")
            print("Use -o/--output to create a new file instead.")
            return 1

        existing = path.read_text()

        # Check if file already has snapper volumes
        if 'source = "snapper"' in existing:
            print("Warning: Config already contains snapper volumes.")
            try:
                response = input("Append anyway? [y/N]: ").strip().lower()
                if response not in ("y", "yes"):
                    print("Aborted.")
                    return 1
            except (EOFError, KeyboardInterrupt):
                print("\nAborted.")
                return 1

        # Append with separator
        separator = "\n\n# --- Snapper volumes (auto-generated) ---\n\n"
        new_file_content = existing.rstrip() + separator + new_content

        path.write_text(new_file_content)
        print(f"Appended snapper config to: {path}")
        return 0

    except OSError as e:
        print(f"Error updating config file: {e}")
        return 1
