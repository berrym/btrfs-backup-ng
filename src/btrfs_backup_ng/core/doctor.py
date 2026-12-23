"""Diagnostic engine for btrfs-backup-ng.

Provides comprehensive health checking and diagnostics for the backup system,
including configuration validation, snapshot integrity, transfer state, and
system health monitoring.
"""

import getpass
import logging
import os
import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Callable

from . import remote_source
from .target import TargetKind, TargetScheme, parse_target

from .. import __util__

logger = logging.getLogger(__name__)


def _ts_to_epoch(ts: Any) -> float:
    """Coerce a transaction ``timestamp`` field to an epoch float.

    The transaction log writes ``timestamp`` as an ISO-8601 STRING
    (``datetime.now(timezone.utc).isoformat()``), but the age/recent-failure
    checks compare it against ``time.time()``. Treating the string as a number
    raised a ``TypeError`` (``str >= float`` / ``float - str``) that the
    surrounding ``except`` swallowed -- silently disabling those checks. Parse the
    ISO string (also accepting a bare epoch number for forward/backward
    compatibility); an unparseable value sorts as oldest (0.0)."""
    if isinstance(ts, (int, float)):
        return float(ts)
    if isinstance(ts, str) and ts:
        from datetime import datetime

        try:
            return datetime.fromisoformat(ts).timestamp()
        except ValueError:
            return 0.0
    return 0.0


def _sweep_action(manager: Any, holder: Any) -> Callable[[], bool]:
    """A fix that removes one holder record by the record it was found in."""

    def fix() -> bool:
        return bool(manager.release_holder(holder))

    return fix


class DiagnosticSeverity(Enum):
    """Severity level for diagnostic findings."""

    OK = "ok"  # Check passed
    INFO = "info"  # Informational, not a problem
    WARN = "warn"  # Warning, may need attention
    ERROR = "error"  # Error, requires attention
    CRITICAL = "critical"  # Critical, backup system may be non-functional


class DiagnosticCategory(Enum):
    """Category of diagnostic check."""

    CONFIG = "config"
    SNAPSHOTS = "snapshots"
    TRANSFERS = "transfers"
    SYSTEM = "system"


@dataclass
class DiagnosticFinding:
    """A single diagnostic finding."""

    category: DiagnosticCategory
    severity: DiagnosticSeverity
    check_name: str
    message: str
    details: dict[str, Any] = field(default_factory=dict)
    fixable: bool = False
    fix_description: str | None = None
    # Note: fix_action is set dynamically, not stored in dataclass

    def __post_init__(self) -> None:
        """Initialize non-dataclass attributes."""
        self._fix_action: Callable[[], bool] | None = None

    @property
    def fix_action(self) -> Callable[[], bool] | None:
        """Get the fix action callable."""
        return self._fix_action

    @fix_action.setter
    def fix_action(self, value: Callable[[], bool] | None) -> None:
        """Set the fix action callable."""
        self._fix_action = value

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for JSON serialization."""
        result: dict[str, Any] = {
            "category": self.category.value,
            "severity": self.severity.value,
            "check": self.check_name,
            "message": self.message,
            "fixable": self.fixable,
        }
        if self.details:
            result["details"] = self.details
        if self.fix_description:
            result["fix_description"] = self.fix_description
        return result


@dataclass
class DiagnosticReport:
    """Complete diagnostic report."""

    started_at: float = field(default_factory=time.time)
    completed_at: float = 0.0
    findings: list[DiagnosticFinding] = field(default_factory=list)
    categories_checked: set[DiagnosticCategory] = field(default_factory=set)
    config_path: str | None = None

    @property
    def ok_count(self) -> int:
        """Count of OK findings."""
        return sum(1 for f in self.findings if f.severity == DiagnosticSeverity.OK)

    @property
    def info_count(self) -> int:
        """Count of INFO findings."""
        return sum(1 for f in self.findings if f.severity == DiagnosticSeverity.INFO)

    @property
    def warn_count(self) -> int:
        """Count of WARN findings."""
        return sum(1 for f in self.findings if f.severity == DiagnosticSeverity.WARN)

    @property
    def error_count(self) -> int:
        """Count of ERROR and CRITICAL findings."""
        return sum(
            1
            for f in self.findings
            if f.severity in (DiagnosticSeverity.ERROR, DiagnosticSeverity.CRITICAL)
        )

    @property
    def fixable_count(self) -> int:
        """Count of fixable findings."""
        return sum(1 for f in self.findings if f.fixable)

    @property
    def has_critical(self) -> bool:
        """Check if any critical findings exist."""
        return any(f.severity == DiagnosticSeverity.CRITICAL for f in self.findings)

    @property
    def exit_code(self) -> int:
        """Return appropriate exit code: 0=healthy, 1=warnings, 2=errors."""
        if self.has_critical or self.error_count > 0:
            return 2
        elif self.warn_count > 0:
            return 1
        return 0

    @property
    def duration(self) -> float:
        """Duration of diagnostic run in seconds."""
        if self.completed_at:
            return self.completed_at - self.started_at
        return time.time() - self.started_at

    def add_finding(self, finding: DiagnosticFinding) -> None:
        """Add a finding to the report."""
        self.findings.append(finding)

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for JSON serialization."""
        from datetime import datetime, timezone

        return {
            "timestamp": datetime.fromtimestamp(
                self.started_at, tz=timezone.utc
            ).isoformat(),
            "duration_seconds": round(self.duration, 2),
            "config_path": self.config_path,
            "categories_checked": [c.value for c in self.categories_checked],
            "summary": {
                "ok": self.ok_count,
                "info": self.info_count,
                "warnings": self.warn_count,
                "errors": self.error_count,
                "fixable": self.fixable_count,
            },
            "findings": [f.to_dict() for f in self.findings],
        }


@dataclass
class FixResult:
    """Result of attempting to fix an issue."""

    finding: DiagnosticFinding
    success: bool
    message: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class DiagnosticCheck:
    """Definition of a diagnostic check."""

    name: str
    category: DiagnosticCategory
    description: str
    check_func: Callable[[], list[DiagnosticFinding]]
    enabled: bool = True


class Doctor:
    """Diagnostic engine for btrfs-backup-ng.

    Runs comprehensive health checks on the backup system and reports
    findings with optional auto-fix capabilities.
    """

    def __init__(
        self,
        config: Any | None = None,
        config_path: Path | str | None = None,
        config_warnings: list[str] | None = None,
    ):
        """Initialize the diagnostic engine.

        Args:
            config: Loaded configuration object (optional)
            config_path: Path to configuration file (optional)
            config_warnings: Warnings the CALLER collected when IT loaded the
                config. Required whenever ``config`` is supplied: the load in
                ``_check_config_valid`` is skipped in that case, so warnings
                gathered outside never became findings and the summary reported
                none for a config the loader had complained about.
        """
        self.config = config
        self.config_path = Path(config_path) if config_path else None
        self.config_warnings = list(config_warnings or [])
        self._checks: list[DiagnosticCheck] = []
        self._register_all_checks()

    def _register_check(self, check: DiagnosticCheck) -> None:
        """Register a diagnostic check."""
        self._checks.append(check)

    def _register_all_checks(self) -> None:
        """Register all diagnostic checks."""
        # Configuration checks
        self._register_check(
            DiagnosticCheck(
                name="local_privilege",
                category=DiagnosticCategory.SYSTEM,
                description="This machine can run btrfs as root",
                check_func=self._check_local_privilege,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="config_exists",
                category=DiagnosticCategory.CONFIG,
                description="Configuration file exists and is readable",
                check_func=self._check_config_exists,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="config_valid",
                category=DiagnosticCategory.CONFIG,
                description="Configuration file is valid",
                check_func=self._check_config_valid,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="volume_paths",
                category=DiagnosticCategory.CONFIG,
                description="Volume paths exist and are btrfs subvolumes",
                check_func=self._check_volume_paths,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="target_reachability",
                category=DiagnosticCategory.CONFIG,
                description="Backup targets are reachable",
                check_func=self._check_target_reachability,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="compression_programs",
                category=DiagnosticCategory.CONFIG,
                description="Compression programs are available",
                check_func=self._check_compression_programs,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="stream_v2_support",
                category=DiagnosticCategory.CONFIG,
                description="Every side can do send stream v2 (compressed_data)",
                check_func=self._check_stream_v2_support,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="raw_target_tools",
                category=DiagnosticCategory.CONFIG,
                description="Raw target tools (GPG, compression) are available",
                check_func=self._check_raw_target_tools,
            )
        )

        # Snapshot health checks
        self._register_check(
            DiagnosticCheck(
                name="snapshot_parent_chains",
                category=DiagnosticCategory.SNAPSHOTS,
                description="Snapshot parent chains are intact",
                check_func=self._check_parent_chains,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="snapshot_dates",
                category=DiagnosticCategory.SNAPSHOTS,
                description="Snapshot dates are parseable",
                check_func=self._check_snapshot_dates,
            )
        )

        # Transfer/operation checks
        self._register_check(
            DiagnosticCheck(
                name="stale_locks",
                category=DiagnosticCategory.TRANSFERS,
                description="No stale locks from crashed operations",
                check_func=self._check_stale_locks,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="recent_failures",
                category=DiagnosticCategory.TRANSFERS,
                description="No recent operation failures",
                check_func=self._check_recent_failures,
            )
        )

        # System state checks
        self._register_check(
            DiagnosticCheck(
                name="destination_space",
                category=DiagnosticCategory.SYSTEM,
                description="Destination has sufficient space",
                check_func=self._check_destination_space,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="systemd_timer",
                category=DiagnosticCategory.SYSTEM,
                description="Systemd timer is active",
                check_func=self._check_systemd_timer,
            )
        )
        self._register_check(
            DiagnosticCheck(
                name="last_backup_age",
                category=DiagnosticCategory.SYSTEM,
                description="Last backup is recent",
                check_func=self._check_last_backup_age,
            )
        )

    def run_diagnostics(
        self,
        categories: set[DiagnosticCategory] | None = None,
        volume_filter: str | None = None,
        on_progress: Callable[[str, int, int], None] | None = None,
    ) -> DiagnosticReport:
        """Run all or selected diagnostic checks.

        Args:
            categories: Set of categories to check (None = all)
            volume_filter: Only check specific volume path
            on_progress: Progress callback (check_name, current, total)

        Returns:
            DiagnosticReport with all findings
        """
        report = DiagnosticReport()
        report.config_path = str(self.config_path) if self.config_path else None

        # Store volume filter for use by checks
        self._volume_filter = volume_filter

        # Filter checks by category
        checks_to_run = [
            c
            for c in self._checks
            if c.enabled and (categories is None or c.category in categories)
        ]

        # Track categories being checked
        report.categories_checked = {c.category for c in checks_to_run}

        # Run each check
        for i, check in enumerate(checks_to_run):
            if on_progress:
                on_progress(check.name, i + 1, len(checks_to_run))

            logger.debug("Running check: %s", check.name)
            try:
                findings = check.check_func()
                for finding in findings:
                    report.add_finding(finding)
            except Exception as e:
                # Check itself failed - report as error
                logger.error("Check %s failed: %s", check.name, e)
                report.add_finding(
                    DiagnosticFinding(
                        category=check.category,
                        severity=DiagnosticSeverity.ERROR,
                        check_name=check.name,
                        message=f"Check failed: {e}",
                        details={"exception": str(e)},
                    )
                )

        report.completed_at = time.time()
        return report

    def apply_fixes(
        self,
        report: DiagnosticReport,
        interactive: bool = False,
    ) -> list[FixResult]:
        """Apply fixes for fixable findings.

        Args:
            report: Diagnostic report with findings
            interactive: Prompt for confirmation before each fix

        Returns:
            List of fix results
        """
        results: list[FixResult] = []

        fixable = [f for f in report.findings if f.fixable and f.fix_action]

        for finding in fixable:
            if interactive:
                # Would need to prompt user - for now skip in non-interactive
                logger.info(
                    "Skipping fix for %s (interactive mode not implemented)",
                    finding.check_name,
                )
                continue

            logger.info("Applying fix for: %s", finding.message)
            try:
                if finding.fix_action:
                    success = finding.fix_action()
                    results.append(
                        FixResult(
                            finding=finding,
                            success=success,
                            message="Fix applied successfully"
                            if success
                            else "Fix failed",
                        )
                    )
            except Exception as e:
                logger.error("Fix failed: %s", e)
                results.append(
                    FixResult(
                        finding=finding,
                        success=False,
                        message=f"Fix failed: {e}",
                        details={"exception": str(e)},
                    )
                )

        return results

    # =========================================================================
    # Configuration Checks
    # =========================================================================

    def _check_config_exists(self) -> list[DiagnosticFinding]:
        """Check that config file exists and is readable."""
        findings: list[DiagnosticFinding] = []

        if not self.config_path:
            # Try to find config
            from ..config import find_config_file

            found = find_config_file()
            if found:
                self.config_path = Path(found)
            else:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.ERROR,
                        check_name="config_exists",
                        message="No configuration file found",
                        details={
                            "hint": "Create one with: btrfs-backup-ng config init"
                        },
                    )
                )
                return findings

        if not self.config_path.exists():
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.ERROR,
                    check_name="config_exists",
                    message=f"Configuration file not found: {self.config_path}",
                )
            )
        elif not os.access(self.config_path, os.R_OK):
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.ERROR,
                    check_name="config_exists",
                    message=f"Configuration file not readable: {self.config_path}",
                )
            )
        else:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.OK,
                    check_name="config_exists",
                    message="Configuration file exists and is readable",
                    details={"path": str(self.config_path)},
                )
            )

        return findings

    def _check_config_valid(self) -> list[DiagnosticFinding]:
        """Check that configuration is valid."""
        findings: list[DiagnosticFinding] = []

        if not self.config_path or not self.config_path.exists():
            # Already reported by config_exists check
            return findings

        # Warnings from a config the CALLER loaded. Emitted here so they are
        # counted and displayed like any other finding. `doctor` is the command
        # an operator runs precisely when something looks wrong, so a summary
        # saying zero warnings for a config the loader complained about is the
        # worst available answer.
        for warning in self.config_warnings:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.WARN,
                    check_name="config_valid",
                    message=f"Configuration warning: {warning}",
                )
            )

        if self.config is None:
            # Try to load config
            from ..config import ConfigError, load_config

            try:
                self.config, warnings = load_config(self.config_path)
                for warning in warnings:
                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.CONFIG,
                            severity=DiagnosticSeverity.WARN,
                            check_name="config_valid",
                            message=f"Configuration warning: {warning}",
                        )
                    )
            except ConfigError as e:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.ERROR,
                        check_name="config_valid",
                        message=f"Configuration error: {e}",
                    )
                )
                return findings

        # Config loaded successfully
        volumes = self.config.get_enabled_volumes() if self.config else []
        declared = list(self.config.volumes) if self.config else []
        if not volumes:
            # A valid configuration that backs up NOTHING is the one verdict
            # doctor must not bless: `run` and `prune` operate only on
            # enabled volumes, so an unattended machine with this config
            # performs no backups while doctor said all-clear.
            if declared:
                message = (
                    f"Configuration is valid, but all {len(declared)} "
                    "volume(s) are disabled: `run` will back up NOTHING. "
                    "Enable at least one volume (only `snapshot` and "
                    "`transfer` accept --volume overrides; `run` and "
                    "`prune` do not)."
                )
            else:
                message = (
                    "Configuration is valid, but declares no volumes: "
                    "`run` will back up NOTHING. Add a [[volumes]] entry."
                )
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.WARN,
                    check_name="config_valid",
                    message=message,
                    details={"declared": len(declared), "enabled": 0},
                )
            )
            return findings
        findings.append(
            DiagnosticFinding(
                category=DiagnosticCategory.CONFIG,
                severity=DiagnosticSeverity.OK,
                check_name="config_valid",
                message="Configuration is valid",
                details={"volumes": len(volumes)},
            )
        )

        return findings

    def _check_volume_paths(self) -> list[DiagnosticFinding]:
        """Check that each volume could be backed up from here: its source,
        and the snapper config or snapshot_dir ``run`` would use."""
        findings: list[DiagnosticFinding] = []

        if not self.config:
            return findings

        from ..__util__ import backup_volume_problems

        volumes = self.config.get_enabled_volumes()
        volume_filter = getattr(self, "_volume_filter", None)

        for volume in volumes:
            if volume_filter and volume.path != volume_filter:
                continue

            # The same question `config validate` asks, so the two can never
            # disagree. Exists-and-on-btrfs used to be reported "valid" here,
            # for a plain directory btrfs refuses to snapshot, and the snapper
            # config and snapshot_dir were not asked about at all.
            if remote_source.is_remote(volume):
                # A path on another host. Asked of this machine it would be
                # reported missing, or found as another subvolume; it is
                # asked of its host.
                findings.extend(self._remote_volume_findings(volume))
                continue
            snapper_source = volume.snapper
            problems = backup_volume_problems(
                volume.path,
                snapper=volume.is_snapper_source(),
                snapper_config_name=(
                    snapper_source.config_name if snapper_source else None
                ),
                snapshot_dir=volume.snapshot_dir,
                snapshot_dir_subvolume=volume.snapshot_dir_subvolume,
            )
            for problem in problems:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.ERROR,
                        check_name="volume_paths",
                        message=problem,
                        details={"path": volume.path},
                    )
                )
            if not problems:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.OK,
                        check_name="volume_paths",
                        message=f"Volume path valid: {volume.path}",
                        details={"path": volume.path},
                    )
                )

        return findings

    def _check_target_reachability(self) -> list[DiagnosticFinding]:
        """Check that backup targets are reachable."""
        findings: list[DiagnosticFinding] = []

        if not self.config:
            return findings

        volumes = self.config.get_enabled_volumes()
        volume_filter = getattr(self, "_volume_filter", None)
        checked_targets: set[str] = set()

        for volume in volumes:
            if volume_filter and volume.path != volume_filter:
                continue

            for target in volume.targets:
                # Skip if already checked this target
                if target.path in checked_targets:
                    continue
                checked_targets.add(target.path)

                scheme = parse_target(target.path)

                if scheme.is_remote:
                    # Reached over SSH, so a filesystem call cannot inspect it.
                    # startswith("ssh://") missed raw+ssh:// and sent it here.
                    findings.extend(self._check_ssh_target(target, scheme))
                elif scheme.kind is TargetKind.UNSUPPORTED or not scheme.path:
                    # No usable filesystem path. Both branches must be caught
                    # here or Path("") becomes Path(".") -- which always exists,
                    # so an unusable target (shell://, whose path is empty and
                    # which choose_endpoint cannot even construct) would be
                    # reported healthy.
                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.CONFIG,
                            severity=DiagnosticSeverity.ERROR,
                            check_name="target_reachability",
                            message=f"Target path is not usable: {target.path}",
                            details={
                                "error": scheme.reason
                                or f"{scheme.kind.value} targets have no inspectable path"
                            },
                        )
                    )
                else:
                    # Local target. Check the filesystem PATH, not the URI: a
                    # raw:// target reported "does not exist" for a directory
                    # that was plainly there, because Path() was handed the URI.
                    target_path = Path(scheme.path)
                    if not target_path.exists():
                        findings.append(
                            DiagnosticFinding(
                                category=DiagnosticCategory.CONFIG,
                                severity=DiagnosticSeverity.ERROR,
                                check_name="target_reachability",
                                message=f"Target path does not exist: {target.path}",
                            )
                        )
                    else:
                        findings.append(
                            DiagnosticFinding(
                                category=DiagnosticCategory.CONFIG,
                                severity=DiagnosticSeverity.OK,
                                check_name="target_reachability",
                                message=f"Target reachable: {target.path}",
                            )
                        )

        return findings

    def _check_ssh_target(
        self, target: Any, scheme: TargetScheme | None = None
    ) -> list[DiagnosticFinding]:
        """Check SSH target connectivity.

        Two bugs made this report an error for every remote target, healthy or
        not. It passed the whole URI where ``test_ssh_connection`` expects a
        host, so the probe ran ``ssh ssh://user@host:/backups echo ...`` and
        failed; and it branched on ``isinstance(result, dict)`` while that
        function returns ``bool``, so a successful probe fell through to the
        final "check failed" branch. Measured: the full URI returns False and
        ``user@host`` returns True, and ``isinstance(True, dict)`` is False --
        so a reachable, working target was always reported unreachable.
        """
        findings: list[DiagnosticFinding] = []
        scheme = scheme or parse_target(target.path)
        destination = scheme.ssh_destination

        if not destination:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.ERROR,
                    check_name="target_reachability",
                    message=f"Could not determine a host for: {target.path}",
                )
            )
            return findings

        try:
            from ..sshutil.diagnose import test_ssh_connection

            reachable = test_ssh_connection(
                destination,
                scheme.port or getattr(target, "ssh_port", None),
                getattr(target, "ssh_key", None),
            )
            if reachable:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.OK,
                        check_name="target_reachability",
                        message=f"SSH target reachable: {target.path}",
                    )
                )
            else:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.ERROR,
                        check_name="target_reachability",
                        # The target as configured, so that two targets on the
                        # same host stay distinguishable; the probed destination
                        # goes in details.
                        message=f"SSH target unreachable: {target.path}",
                        details={
                            "probed": destination,
                            "hint": "check the host is up, the key is accepted, "
                            "and the destination is spelled as "
                            "ssh://user@host:/path",
                        },
                    )
                )
        except ImportError:
            # SSH diagnostics not available
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.INFO,
                    check_name="target_reachability",
                    message=f"SSH check skipped (diagnostics unavailable): {target.path}",
                )
            )
        except Exception as e:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.ERROR,
                    check_name="target_reachability",
                    message=f"SSH connection failed: {target.path}",
                    details={"error": str(e)},
                )
            )

        return findings

    def _check_remote_decompressor(
        self, method: str, program: str, remote_methods: dict[str, list[Any]]
    ) -> list[DiagnosticFinding]:
        """Is the decompressor present on the hosts that must run it?

        Reporting only the local side is the failure this whole area keeps
        producing: a check that could not see the thing it was judging, reported
        as a clean result. If the remote cannot be probed, that is said plainly
        rather than counted as a pass.
        """
        findings: list[DiagnosticFinding] = []
        for target in remote_methods.get(method, []):
            scheme = parse_target(target.path)
            destination = scheme.ssh_destination
            if not destination:
                continue
            try:
                from ..sshutil.diagnose import check_remote_program

                ok, detail = check_remote_program(
                    destination,
                    program,
                    scheme.port or getattr(target, "ssh_port", None),
                    getattr(target, "ssh_key", None),
                )
            except Exception as e:  # noqa: BLE001 - inability to check is not a pass
                ok, detail = None, str(e)

            if ok is None:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.WARN,
                        check_name="compression_programs",
                        message=(
                            f"Could not check for {program} on {destination}: "
                            f"the remote must decompress this stream"
                        ),
                        details={"hint": detail},
                    )
                )
            elif ok:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.OK,
                        check_name="compression_programs",
                        message=f"{program} present on {destination} (decompresses)",
                    )
                )
            else:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.ERROR,
                        check_name="compression_programs",
                        message=(
                            f"{program} is NOT installed on {destination}, which "
                            f"has to decompress this stream"
                        ),
                        details={
                            "hint": (
                                f"Install {program} on {destination}, or set "
                                f'compress = "none" for {target.path}. The '
                                f"transfer would otherwise fail at receive time."
                            )
                        },
                    )
                )
        return findings

    def _check_stream_v2_support(self) -> list[DiagnosticFinding]:
        """With ``compressed_data`` on, can every side do send stream v2?

        The question a transfer asks before a byte moves
        (``core.operations._require_stream_v2_support``), asked of every
        configured side at once: this host, which sends, receives into local
        targets and restores raw streams, and each ssh:// target, which
        receives. A raw target only stores the stream. A remote that cannot be
        asked is said to be unchecked, not counted as a pass.
        """
        from .compressed_send import describe, local_host, send_problems

        findings: list[DiagnosticFinding] = []
        if not self.config or not getattr(
            self.config.global_config, "compressed_data", False
        ):
            return findings

        remedy = (
            "Upgrade btrfs-progs on the named host (and Linux, where it sends), "
            "or set [global] compressed_data = false. Until then every transfer "
            "is refused before anything is sent."
        )
        here = local_host()
        problems = send_problems(here)
        for problem in problems:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.ERROR,
                    check_name="stream_v2_support",
                    message=problem,
                    details={"hint": remedy},
                )
            )
        if not problems:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.OK,
                    check_name="stream_v2_support",
                    message=(
                        f"This host can send stream v2: btrfs-progs "
                        f"{describe(here.progs)}, Linux {here.kernel}"
                    ),
                )
            )

        volume_filter = getattr(self, "_volume_filter", None)
        asked: set[str] = set()
        for volume in self.config.get_enabled_volumes():
            if volume_filter and volume.path != volume_filter:
                continue
            for target in volume.targets:
                try:
                    scheme = parse_target(target.path)
                except Exception:  # noqa: BLE001 - reported by target_reachability
                    continue
                destination = scheme.ssh_destination
                if scheme.kind is not TargetKind.SSH or not destination:
                    continue
                if destination in asked:
                    continue
                asked.add(destination)
                findings.extend(
                    self._stream_v2_findings_for(
                        destination,
                        scheme.port or getattr(target, "ssh_port", None),
                        getattr(target, "ssh_key", None),
                        remedy,
                    )
                )
        return findings

    def _stream_v2_findings_for(
        self,
        destination: str,
        port: int | None,
        identity_file: str | None,
        remedy: str,
    ) -> list[DiagnosticFinding]:
        """What one ssh:// target says about receiving stream v2."""
        from .compressed_send import (
            describe,
            receive_kernel_advisory,
            receive_problems,
        )

        try:
            from ..sshutil.diagnose import remote_btrfs_host

            host, reason = remote_btrfs_host(destination, port, identity_file)
        except Exception as e:  # noqa: BLE001 - inability to check is not a pass
            host, reason = None, str(e)
        if host is None:
            return [
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.WARN,
                    check_name="stream_v2_support",
                    message=(
                        f"Could not ask {destination} for its btrfs-progs "
                        f"version: compressed_data needs 6.0 or newer there"
                    ),
                    details={"hint": reason},
                )
            ]
        findings = [
            DiagnosticFinding(
                category=DiagnosticCategory.CONFIG,
                severity=DiagnosticSeverity.ERROR,
                check_name="stream_v2_support",
                message=problem,
                details={"hint": remedy},
            )
            for problem in receive_problems(host)
        ]
        advisory = receive_kernel_advisory(host)
        if advisory is not None:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.WARN,
                    check_name="stream_v2_support",
                    message=advisory,
                )
            )
        if not findings:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.OK,
                    check_name="stream_v2_support",
                    message=(
                        f"{destination} can receive stream v2: btrfs-progs "
                        f"{describe(host.progs)}"
                    ),
                )
            )
        return findings

    def _check_compression_programs(self) -> list[DiagnosticFinding]:
        """Check that compression programs are available."""
        import shutil

        findings: list[DiagnosticFinding] = []

        if not self.config:
            return findings

        # Collect all compression methods used, and note which of them have to
        # exist on a REMOTE host as well. Stream compression over ssh:// runs the
        # compressor here and the DEcompressor there, so a purely local check
        # reports "available" for a program the receiving side does not have --
        # the transfer then fails at receive time, after the data has moved.
        compression_methods: set[str] = set()
        remote_methods: dict[str, list[Any]] = {}
        if hasattr(self.config.global_config, "compress") and getattr(
            self.config.global_config, "compress", None
        ):
            compression_methods.add(getattr(self.config.global_config, "compress"))

        for volume in self.config.get_enabled_volumes():
            for target in volume.targets:
                if hasattr(target, "compress") and target.compress:
                    compression_methods.add(target.compress)
                    if target.compress != "none":
                        try:
                            target_scheme = parse_target(target.path)
                        except Exception:  # noqa: BLE001 - reported elsewhere
                            continue
                        if target_scheme.ssh_destination:
                            remote_methods.setdefault(target.compress, []).append(
                                target
                            )

        # Check each compression program
        # Derived from the one compression table rather than restated here. The
        # hardcoded map named only five methods, so anything else fell back to
        # using the METHOD name as the program name -- and `lzo` is a format
        # whose binary is `lzop`. doctor therefore looked for a command named
        # "lzo", never found it, and reported a missing program for a method
        # that works perfectly well.
        from ..core.compression import COMPRESSION_METHODS

        program_map = {
            name: entry["program"] for name, entry in COMPRESSION_METHODS.items()
        }

        for method in compression_methods:
            if method == "none":
                continue

            program = program_map.get(method, method)
            if shutil.which(program):
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.OK,
                        check_name="compression_programs",
                        message=f"Compression program available: {program}",
                    )
                )
            else:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.CONFIG,
                        severity=DiagnosticSeverity.WARN,
                        check_name="compression_programs",
                        message=f"Compression program not found: {program}",
                        details={
                            "hint": f"Install {program} or change compression method"
                        },
                    )
                )

            findings.extend(
                self._check_remote_decompressor(method, program, remote_methods)
            )

        if not compression_methods or compression_methods == {"none"}:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.OK,
                    check_name="compression_programs",
                    message="No compression configured",
                )
            )

        return findings

    def _check_raw_target_tools(self) -> list[DiagnosticFinding]:
        """Check that tools required for raw targets are available."""
        import shutil
        import subprocess

        findings: list[DiagnosticFinding] = []

        if not self.config:
            return findings

        # Collect raw target requirements from config
        raw_targets: list[dict[str, Any]] = []
        for volume in self.config.get_enabled_volumes():
            for target in volume.targets:
                path = getattr(target, "path", "")
                if path.startswith("raw://") or path.startswith("raw+ssh://"):
                    raw_targets.append(
                        {
                            "path": path,
                            "compress": getattr(target, "compress", None),
                            "encrypt": getattr(target, "encrypt", None),
                            "gpg_recipient": getattr(target, "gpg_recipient", None),
                        }
                    )

        if not raw_targets:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.CONFIG,
                    severity=DiagnosticSeverity.OK,
                    check_name="raw_target_tools",
                    message="No raw targets configured",
                )
            )
            return findings

        # Compression tool mapping for raw targets
        from ..endpoint.raw_metadata import COMPRESSION_CONFIG

        checked_tools: set[str] = set()

        for target in raw_targets:
            compress = target.get("compress")
            encrypt = target.get("encrypt")
            gpg_recipient = target.get("gpg_recipient")

            # Check compression tool
            if compress and compress != "none" and compress not in checked_tools:
                checked_tools.add(compress)
                config = COMPRESSION_CONFIG.get(compress, {})
                cmd = config.get("compress_cmd", [])
                tool = cmd[0] if cmd else compress

                if shutil.which(tool):
                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.CONFIG,
                            severity=DiagnosticSeverity.OK,
                            check_name="raw_target_tools",
                            message=f"Raw compression tool available: {tool}",
                        )
                    )
                else:
                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.CONFIG,
                            severity=DiagnosticSeverity.ERROR,
                            check_name="raw_target_tools",
                            message=f"Raw compression tool not found: {tool}",
                            details={
                                "target": target.get("path"),
                                "hint": f"Install {tool} package",
                            },
                        )
                    )

            # Check GPG
            if encrypt == "gpg" and "gpg" not in checked_tools:
                checked_tools.add("gpg")
                if shutil.which("gpg"):
                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.CONFIG,
                            severity=DiagnosticSeverity.OK,
                            check_name="raw_target_tools",
                            message="GPG encryption tool available",
                        )
                    )

                    # Check if recipient key exists
                    if gpg_recipient:
                        try:
                            result = subprocess.run(
                                ["gpg", "--list-keys", gpg_recipient],
                                capture_output=True,
                                timeout=10,
                            )
                            if result.returncode == 0:
                                findings.append(
                                    DiagnosticFinding(
                                        category=DiagnosticCategory.CONFIG,
                                        severity=DiagnosticSeverity.OK,
                                        check_name="raw_target_tools",
                                        message=f"GPG key found for: {gpg_recipient}",
                                    )
                                )
                            else:
                                findings.append(
                                    DiagnosticFinding(
                                        category=DiagnosticCategory.CONFIG,
                                        severity=DiagnosticSeverity.ERROR,
                                        check_name="raw_target_tools",
                                        message=f"GPG key not found: {gpg_recipient}",
                                        details={
                                            "hint": "Import the public key: gpg --import <keyfile>",
                                        },
                                    )
                                )
                        except (subprocess.TimeoutExpired, OSError) as e:
                            findings.append(
                                DiagnosticFinding(
                                    category=DiagnosticCategory.CONFIG,
                                    severity=DiagnosticSeverity.WARN,
                                    check_name="raw_target_tools",
                                    message=f"Could not verify GPG key: {e}",
                                )
                            )
                else:
                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.CONFIG,
                            severity=DiagnosticSeverity.ERROR,
                            check_name="raw_target_tools",
                            message="GPG not found (required for encrypted raw targets)",
                            details={"hint": "Install gnupg package"},
                        )
                    )

            # Check OpenSSL
            if encrypt == "openssl_enc" and "openssl" not in checked_tools:
                checked_tools.add("openssl")
                if shutil.which("openssl"):
                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.CONFIG,
                            severity=DiagnosticSeverity.OK,
                            check_name="raw_target_tools",
                            message="OpenSSL encryption tool available",
                        )
                    )
                    # Check for passphrase environment variable
                    import os

                    if not (
                        os.environ.get("BTRFS_BACKUP_PASSPHRASE")
                        or os.environ.get("BTRBK_PASSPHRASE")
                    ):
                        findings.append(
                            DiagnosticFinding(
                                category=DiagnosticCategory.CONFIG,
                                severity=DiagnosticSeverity.WARN,
                                check_name="raw_target_tools",
                                message="OpenSSL passphrase not set in environment",
                                details={
                                    "hint": "Set BTRFS_BACKUP_PASSPHRASE or BTRBK_PASSPHRASE environment variable",
                                },
                            )
                        )
                else:
                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.CONFIG,
                            severity=DiagnosticSeverity.ERROR,
                            check_name="raw_target_tools",
                            message="OpenSSL not found (required for openssl_enc encryption)",
                            details={"hint": "Install openssl package"},
                        )
                    )

        return findings

    # =========================================================================
    # Snapshot Health Checks
    # =========================================================================

    def _check_parent_chains(self) -> list[DiagnosticFinding]:
        """Check that snapshot parent chains are intact."""
        findings: list[DiagnosticFinding] = []

        if not self.config:
            return findings

        # NOT IMPLEMENTED -- and it says so. This reported OK, which told an
        # operator their parent chains were verified intact when nothing had
        # looked at them. `doctor` exists to be believed; a green line for a check
        # that is a comment is the worst thing it can print.
        #
        # INFO rather than OK: visible in the output, distinct from a check that
        # actually passed, and it leaves the exit code alone, because "not
        # checked" is a gap in coverage rather than a fault in the system.
        findings.append(
            DiagnosticFinding(
                category=DiagnosticCategory.SNAPSHOTS,
                severity=DiagnosticSeverity.INFO,
                check_name="snapshot_parent_chains",
                message=(
                    "Parent chain integrity was NOT checked -- this check is not "
                    "implemented yet (it needs endpoint access and a snapshot "
                    "listing)"
                ),
                details={"implemented": False},
            )
        )

        return findings

    def _check_snapshot_dates(self) -> list[DiagnosticFinding]:
        """Check that snapshot dates are parseable."""
        findings: list[DiagnosticFinding] = []

        if not self.config:
            return findings

        # NOT IMPLEMENTED -- see _check_parent_chains for the reasoning. Same
        # defect, same fix: say that nothing was checked instead of reporting a
        # pass nobody earned.
        findings.append(
            DiagnosticFinding(
                category=DiagnosticCategory.SNAPSHOTS,
                severity=DiagnosticSeverity.INFO,
                check_name="snapshot_dates",
                message=(
                    "Snapshot timestamps were NOT checked -- this check is not "
                    "implemented yet (it needs endpoint access and a snapshot "
                    "listing)"
                ),
                details={"implemented": False},
            )
        )

        return findings

    # =========================================================================
    # Transfer/Operation Checks
    # =========================================================================

    def _remote_source(self, volume: Any) -> tuple[Any, bool]:
        """The endpoint on a remote volume's snapshots, opened once for every
        check that asks its host, and whether its snapshot directory is
        there. Read only: nothing is written on the host. A refusal is
        remembered with it, so each check reports the same one.
        """
        from ..cli.common import open_remote_source

        opened: dict[str, Any] = self.__dict__.setdefault("_remote_sources", {})
        if volume.path not in opened:
            try:
                opened[volume.path] = open_remote_source(
                    volume, {"snap_prefix": volume.snapshot_prefix}
                )
            except Exception as e:  # noqa: BLE001 - reported as a finding
                opened[volume.path] = e
        found = opened[volume.path]
        if isinstance(found, Exception):
            raise found
        return found

    def _remote_volume_findings(self, volume: Any) -> list[DiagnosticFinding]:
        """Whether a volume on another host could be backed up: what `run`
        would refuse it for, asked of its host without changing anything
        there, and the targets it has that are not served."""

        def finding(severity: DiagnosticSeverity, message: str) -> DiagnosticFinding:
            return DiagnosticFinding(
                category=DiagnosticCategory.CONFIG,
                severity=severity,
                check_name="volume_paths",
                message=message,
                details={"path": volume.path},
            )

        problems = list(remote_source.unserved_targets(volume))
        try:
            endpoint, _present = self._remote_source(volume)
            problems += remote_source.readiness(endpoint, volume)
        except Exception as e:  # noqa: BLE001 - reported as a finding
            problems.append(f"Volume {volume.path} could not be examined: {e}")
        if not problems:
            return [finding(DiagnosticSeverity.OK, f"Volume path valid: {volume.path}")]
        return [finding(DiagnosticSeverity.ERROR, problem) for problem in problems]

    def _remote_source_lock_findings(self, volume: Any) -> list[DiagnosticFinding]:
        """The lock store beside a remote volume's snapshots: the pins its
        backups owe, and the records of what is running.

        An owed pin keeps a snapshot until the target it names holds it, and
        the run that sends it there is what releases it. One that names a
        target the volume no longer has is owed to nothing: no run will
        complete it, and the snapshot it holds is never pruned. That one is
        offered for removal, by the record it was found in.
        """
        from ..sshutil.lock import SNAPSHOT_LOCK_PREFIX

        def finding(
            severity: DiagnosticSeverity, message: str, details: dict[str, Any]
        ) -> DiagnosticFinding:
            return DiagnosticFinding(
                category=DiagnosticCategory.TRANSFERS,
                severity=severity,
                check_name="stale_locks",
                message=message,
                details={"path": volume.path, **details},
            )

        try:
            endpoint, present = self._remote_source(volume)
            if not present:
                return []
            manager = endpoint._lock_manager()
            owed = manager.owed_records()
        except Exception as e:  # noqa: BLE001 - reported as a finding
            return [
                finding(
                    DiagnosticSeverity.WARN,
                    f"Could not examine the locks of {volume.path}: {e}",
                    {"error": str(e)},
                )
            ]
        location = f"{remote_source.host_of(volume)}:{volume.remote_snapshot_dir()}"
        configured = self._target_ids(volume)
        findings: list[DiagnosticFinding] = []
        for lock_name, items in sorted(owed.items()):
            name = lock_name.removeprefix(SNAPSHOT_LOCK_PREFIX)
            for holder, age in items:
                by = holder.info.get("hostname") or "an unknown machine"
                details: dict[str, Any] = {
                    "location": location,
                    "snapshot": name,
                    "lock_id": holder.lock_id,
                    "hostname": holder.info.get("hostname"),
                    "age": age,
                }
                if holder.lock_id is None:
                    # By where it lies it is owed; to what, nothing says.
                    findings.append(
                        finding(
                            DiagnosticSeverity.WARN,
                            f"A pin is owed on {name} at {location} by a record "
                            "that cannot be read; the snapshot is kept, and "
                            "the record is left as it is",
                            details,
                        )
                    )
                    continue
                parent = holder.lock_id.startswith("p:")
                target = holder.lock_id.removeprefix("p:")
                kind = "Parent pin" if parent else "Pin"
                details["target"] = target
                if not manager.owes(holder):
                    findings.append(
                        finding(
                            DiagnosticSeverity.INFO,
                            f"{kind} owed on {name} at {location} to "
                            f"{target!r} by a run on {by}; that machine's "
                            "runs release it",
                            details,
                        )
                    )
                elif configured is not None and target not in configured:
                    item = finding(
                        DiagnosticSeverity.WARN,
                        f"{kind} owed on {name} at {location} to {target!r}, "
                        f"which is not a target of {volume.path}; no run will "
                        "complete it, and the snapshot is kept until it is "
                        "removed",
                        details,
                    )
                    item.fixable = True
                    item.fix_description = "Remove the owed pin"
                    item.fix_action = _sweep_action(manager, holder)
                    findings.append(item)
                elif parent:
                    findings.append(
                        finding(
                            DiagnosticSeverity.INFO,
                            f"Parent pin owed on {name} at {location} to "
                            f"{target!r}; the next run releases it",
                            details,
                        )
                    )
                else:
                    findings.append(
                        finding(
                            DiagnosticSeverity.INFO,
                            f"Pin owed on {name} at {location} to {target!r}; "
                            "kept until a run finds the snapshot at that "
                            "target",
                            details,
                        )
                    )
        return findings + self._lock_store_findings(location, manager)

    @staticmethod
    def _target_ids(volume: Any) -> set[str] | None:
        """The id each of the volume's targets pins under: what a run writes
        into the pin, which is the endpoint's own and not the configured
        string (a trailing slash, a port, a path with ``..`` in it differ).
        ``None`` when any could not be worked out: a pin is then compared
        with nothing, and none is called owed to a target that is gone.
        """
        from ..cli.common import thread_ssh_target_config
        from ..endpoint import choose_endpoint

        ids: set[str] = set()
        for target in getattr(volume, "targets", None) or ():
            try:
                kwargs: dict[str, Any] = {"snap_prefix": volume.snapshot_prefix}
                thread_ssh_target_config(kwargs, target)
                ids.add(
                    str(choose_endpoint(target.path, kwargs, source=False).get_id())
                )
            except Exception as e:  # noqa: BLE001 - nothing is removed for it
                logger.debug("No id for target %s: %s", target.path, e)
                return None
        return ids

    def _source_lock_findings(
        self, volume: Any
    ) -> tuple[list[DiagnosticFinding], bool]:
        """The locks beside a local volume's snapshots, and whether they could
        be examined."""
        from ..__util__ import AbortError
        from ..cli.common import resolve_snapshot_dir
        from ..sshutil.lock import LOCK_DIR_NAME

        try:
            snapshot_dir = resolve_snapshot_dir(
                volume.snapshot_dir,
                Path(volume.path),
                subvolume=volume.snapshot_dir_subvolume,
            )
        except AbortError as e:
            # An absolute snapshot_dir whose base is not there. The volume
            # check reports the base; this one says the locks could not be
            # examined, which "No locks held" would have hidden.
            return [
                DiagnosticFinding(
                    category=DiagnosticCategory.TRANSFERS,
                    severity=DiagnosticSeverity.WARN,
                    check_name="stale_locks",
                    message=f"Could not examine the locks of {volume.path}: {e}",
                    details={"path": volume.path, "error": str(e)},
                )
            ], False
        lock_path = snapshot_dir / LOCK_DIR_NAME
        if lock_path.is_dir():
            return self._lock_store_findings(str(snapshot_dir)), True
        if lock_path.exists():
            return self._lock_file_findings(snapshot_dir, lock_path), True
        return [], True

    def _check_stale_locks(self) -> list[DiagnosticFinding]:
        """Report every pin held at each volume's snapshot directory and at
        each target's lock store, say who holds it, and offer the fixes that
        can be proven.

        The lock file is read where ``run`` writes it, through the same
        resolver: under the source for a relative ``snapshot_dir``, and at
        ``<base>/<source name>`` for an absolute one. The check used to look
        at the base alone, found no file there, and reported "No locks held"
        for every volume with an absolute ``snapshot_dir``.

        A pin in the file is the protection and survives its process. Who
        took it, and whether they are still there, is read from the holder
        records beside the file (``sshutil.lock.holders_beside``): the same
        record a directory store keeps, with hostname, pid and a heartbeat.
        From that evidence each pin is one of: held by a live process; held
        by a process whose beat has stopped; held with no record, which a
        pin taken by an earlier version or by a process that could not write
        one looks like. The fixes, each with its proof:

        * an entry for a snapshot that no longer exists is removed, since
          nothing can use it and nothing will ever release it;
        * an entry with nothing in it is removed;
        * a restore pin whose holder's beat has stopped is removed with its
          record, since a restore pin has no life after its process;
        * a parent pin whose holder's beat has stopped is removed, since the
          next run's reconcile releases every parent pin anyway;
        * a dead record in a directory store, where the record is the pin,
          is swept by the store's own rule.

        Never touched: a pin whose holder is alive; a pin with no record,
        since no evidence is not evidence of abandonment; a backup's own pin
        whose holder is gone, which is kept for the next run to complete the
        transfer. Every removal goes through the guarded by-change writer.
        The former verdict looked for a pid in the lock id, which no id this
        project writes carries, and the fix it offered could not run.
        """
        findings: list[DiagnosticFinding] = []
        if not self.config:
            return findings

        volumes = self.config.get_enabled_volumes()
        volume_filter = getattr(self, "_volume_filter", None)
        seen_targets: set[str] = set()

        for volume in volumes:
            if volume_filter and volume.path != volume_filter:
                continue
            if remote_source.is_remote(volume):
                # Its locks are on its host, in the store beside its
                # snapshots. Its targets' stores are examined below as any.
                findings.extend(self._remote_source_lock_findings(volume))
            else:
                found, examined = self._source_lock_findings(volume)
                findings.extend(found)
                if not examined:
                    continue
            for target in getattr(volume, "targets", None) or ():
                path = getattr(target, "path", None)
                if not path or path in seen_targets:
                    continue
                seen_targets.add(path)
                findings.extend(self._target_store_findings(target))

        if not findings:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.TRANSFERS,
                    severity=DiagnosticSeverity.OK,
                    check_name="stale_locks",
                    message="No locks held",
                    details={"locks_examined": 0},
                )
            )
        return findings

    @staticmethod
    def _holder_words(holder: Any, age: Any) -> str:
        """``pid N on HOST, beat Ns ago`` as the record says it."""
        who = f"pid {holder.info.get('pid', '?')} on {holder.info.get('hostname', '?')}"
        if age is None:
            return f"{who}, age of the record unknown"
        return f"{who}, beat {age}s ago"

    def _lock_file_findings(
        self, snapshot_dir: Path, lock_file: Path
    ) -> list[DiagnosticFinding]:
        """The pins a lock file lists, joined with the records beside it."""
        from ..__util__ import read_locks
        from ..endpoint.local import LocalEndpoint
        from ..sshutil.lock import (
            DEFAULT_STALE_AFTER,
            SNAPSHOT_LOCK_PREFIX,
            holders_beside,
            holders_dir_name,
        )

        findings: list[DiagnosticFinding] = []
        try:
            locks = read_locks(lock_file.read_text())
        except Exception as e:  # noqa: BLE001 - reported as a finding
            # An unreadable lock file is precisely the state that silently
            # stops retention; it must never read as "No locks held".
            logger.warning("Could not check locks at %s: %s", lock_file, e)
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.TRANSFERS,
                    severity=DiagnosticSeverity.WARN,
                    check_name="stale_locks",
                    message=f"Could not read the lock file {lock_file}: {e}",
                    details={"lock_file": str(lock_file), "error": str(e)},
                )
            )
            return findings
        if not locks:
            return findings

        manager = holders_beside(lock_file)
        records: dict[str, list[tuple[Any, Any]]] = {}
        if (snapshot_dir / holders_dir_name(lock_file.name)).is_dir():
            try:
                records = manager.shared_records()
            except Exception as e:  # noqa: BLE001 - reported, pins still listed
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.TRANSFERS,
                        severity=DiagnosticSeverity.WARN,
                        check_name="stale_locks",
                        message=(
                            f"Could not read the holder records beside {lock_file}: "
                            f"{e}; the pins are listed without their holders"
                        ),
                        details={"lock_file": str(lock_file), "error": str(e)},
                    )
                )
        endpoint = LocalEndpoint(config={"path": snapshot_dir, "snap_prefix": ""})

        def record_of(name: str, holder_id: str) -> tuple[Any, Any] | None:
            for holder, age in records.get(f"{SNAPSHOT_LOCK_PREFIX}{name}", []):
                if holder.lock_id == holder_id:
                    return holder, age
            return None

        def remove_entry(name: str) -> Callable[[], bool]:
            def fix() -> bool:
                endpoint._update_lock_entry(name, lambda entry: {})
                gone = [
                    bool(manager.release_holder(holder))
                    for holder, _age in records.get(f"{SNAPSHOT_LOCK_PREFIX}{name}", [])
                ]
                return all(gone)

            return fix

        def remove_pin(name: str, key: str, lock_id: str) -> Callable[[], bool]:
            def fix() -> bool:
                def change(entry: dict) -> dict:
                    entry[key] = [x for x in entry.get(key, []) if x != lock_id]
                    return entry

                endpoint._update_lock_entry(name, change)
                found = record_of(
                    name, f"p:{lock_id}" if key == "parent_locks" else lock_id
                )
                if found is not None:
                    return bool(manager.release_holder(found[0]))
                return True

            return fix

        def finding(
            severity: DiagnosticSeverity,
            message: str,
            details: dict,
            fix: Callable[[], bool] | None = None,
            fix_description: str = "",
        ) -> DiagnosticFinding:
            item = DiagnosticFinding(
                category=DiagnosticCategory.TRANSFERS,
                severity=severity,
                check_name="stale_locks",
                message=message,
                details={"lock_file": str(lock_file), **details},
                fixable=fix is not None,
                fix_description=fix_description,
            )
            if fix is not None:
                item.fix_action = fix
            return item

        pinned: set[tuple[str, str]] = set()
        for name, entry in locks.items():
            pins = [
                (key, str(lock_id))
                for key in ("locks", "parent_locks")
                for lock_id in entry.get(key, [])
            ]
            if not pins:
                findings.append(
                    finding(
                        DiagnosticSeverity.WARN,
                        f"The lock file has an entry for {name} that holds nothing",
                        {"snapshot": name},
                        remove_entry(name),
                        "Remove the empty entry",
                    )
                )
                continue
            if not (snapshot_dir / name).exists():
                pinned.update(
                    (name, f"p:{i}" if k == "parent_locks" else i) for k, i in pins
                )
                findings.append(
                    finding(
                        DiagnosticSeverity.WARN,
                        f"Lock(s) held on {name} by "
                        f"{', '.join(repr(i) for _k, i in pins)}, but {name} no "
                        "longer exists; nothing can use the pin and nothing will "
                        "release it",
                        {"snapshot": name, "lock_ids": [i for _k, i in pins]},
                        remove_entry(name),
                        "Remove the entry of the deleted snapshot",
                    )
                )
                continue
            for key, lock_id in pins:
                holder_id = f"p:{lock_id}" if key == "parent_locks" else lock_id
                pinned.add((name, holder_id))
                kind = (
                    "restore pin"
                    if lock_id.startswith("restore:")
                    else "parent pin"
                    if key == "parent_locks"
                    else "pin"
                )
                details = {"snapshot": name, "lock_id": lock_id, "kind": kind}
                found = record_of(name, holder_id)
                if found is None:
                    hint = (
                        "; clear it with restore --unlock once it is known to be "
                        "a leftover"
                        if kind == "restore pin"
                        else ""
                    )
                    findings.append(
                        finding(
                            DiagnosticSeverity.INFO,
                            f"{kind.capitalize()} held on {name} by {lock_id!r}; "
                            "no holder record says whether its holder is still "
                            f"running{hint}",
                            details,
                        )
                    )
                    continue
                holder, age = found
                words = self._holder_words(holder, age)
                details.update(
                    {
                        "pid": holder.info.get("pid"),
                        "hostname": holder.info.get("hostname"),
                        "age": age,
                    }
                )
                if age is None or age <= DEFAULT_STALE_AFTER:
                    findings.append(
                        finding(
                            DiagnosticSeverity.INFO,
                            f"{kind.capitalize()} held on {name} by {lock_id!r}: "
                            f"{words}",
                            details,
                        )
                    )
                elif kind == "restore pin":
                    findings.append(
                        finding(
                            DiagnosticSeverity.WARN,
                            f"Restore pin held on {name} by {lock_id!r} whose "
                            f"holder is gone ({words}); a restore pin has no life "
                            "after its process",
                            details,
                            remove_pin(name, key, lock_id),
                            "Remove the restore pin and its record",
                        )
                    )
                elif kind == "parent pin":
                    findings.append(
                        finding(
                            DiagnosticSeverity.WARN,
                            f"Parent pin held on {name} by {lock_id!r} whose "
                            f"holder is gone ({words}); the next run releases "
                            "it, and so can this",
                            details,
                            remove_pin(name, key, lock_id),
                            "Remove the parent pin and its record",
                        )
                    )
                else:
                    findings.append(
                        finding(
                            DiagnosticSeverity.INFO,
                            f"Pin held on {name} by {lock_id!r} by a run that has "
                            f"ended ({words}); kept until the next run completes "
                            "the transfer to that destination",
                            details,
                        )
                    )
        for lock_name, items in records.items():
            name = lock_name[len(SNAPSHOT_LOCK_PREFIX) :]
            for holder, age in items:
                if (name, holder.lock_id or "") in pinned:
                    continue
                words = self._holder_words(holder, age)
                details = {
                    "snapshot": name,
                    "lock_id": holder.lock_id,
                    "pid": holder.info.get("pid"),
                    "hostname": holder.info.get("hostname"),
                    "age": age,
                }
                if age is not None and age > DEFAULT_STALE_AFTER:
                    findings.append(
                        finding(
                            DiagnosticSeverity.WARN,
                            f"A holder record on {name} by {holder.lock_id!r} "
                            f"outlived its pin ({words})",
                            details,
                            _sweep_action(manager, holder),
                            "Remove the record",
                        )
                    )
                else:
                    findings.append(
                        finding(
                            DiagnosticSeverity.INFO,
                            f"A holder record on {name} by {holder.lock_id!r} has "
                            f"no pin in the lock file ({words})",
                            details,
                        )
                    )
        return findings

    def _lock_store_findings(
        self, location: str, manager: Any = None
    ) -> list[DiagnosticFinding]:
        """The records of a directory store, where the record is the pin: a
        dead one is swept by the store's own rule."""
        from ..sshutil.lock import DEFAULT_STALE_AFTER, local_manager

        findings: list[DiagnosticFinding] = []
        manager = manager if manager is not None else local_manager(location)
        try:
            records = manager.shared_records()
        except Exception as e:  # noqa: BLE001 - reported as a finding
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.TRANSFERS,
                    severity=DiagnosticSeverity.WARN,
                    check_name="stale_locks",
                    message=f"Could not examine the lock store at {location}: {e}",
                    details={"location": location, "error": str(e)},
                )
            )
            return findings
        for lock_name, items in records.items():
            for holder, age in items:
                words = self._holder_words(holder, age)
                details = {
                    "location": location,
                    "lock": lock_name,
                    "lock_id": holder.lock_id,
                    "pid": holder.info.get("pid"),
                    "hostname": holder.info.get("hostname"),
                    "age": age,
                }
                if age is not None and age > DEFAULT_STALE_AFTER:
                    item = DiagnosticFinding(
                        category=DiagnosticCategory.TRANSFERS,
                        severity=DiagnosticSeverity.WARN,
                        check_name="stale_locks",
                        message=(
                            f"Pin {lock_name!r} at {location} held by "
                            f"{holder.lock_id!r} whose holder is gone ({words})"
                        ),
                        details=details,
                        fixable=True,
                        fix_description="Sweep the dead record",
                    )
                    item.fix_action = _sweep_action(manager, holder)
                    findings.append(item)
                else:
                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.TRANSFERS,
                            severity=DiagnosticSeverity.INFO,
                            check_name="stale_locks",
                            message=(
                                f"Pin {lock_name!r} at {location} held by "
                                f"{holder.lock_id!r}: {words}"
                            ),
                            details=details,
                        )
                    )
        return findings

    def _target_store_findings(self, target: Any) -> list[DiagnosticFinding]:
        """A target's lock store, local or reached over ssh."""
        from ..sshutil.lock import LOCK_DIR_NAME

        scheme = parse_target(target.path)
        if scheme.is_remote:
            try:
                from ..cli.common import thread_ssh_target_config
                from ..endpoint import choose_endpoint

                kwargs: dict[str, Any] = {"snap_prefix": ""}
                thread_ssh_target_config(kwargs, target)
                endpoint = choose_endpoint(target.path, kwargs, source=False)
                manager = endpoint._lock_manager()
            except Exception as e:  # noqa: BLE001 - reported as a finding
                return [
                    DiagnosticFinding(
                        category=DiagnosticCategory.TRANSFERS,
                        severity=DiagnosticSeverity.WARN,
                        check_name="stale_locks",
                        message=f"Could not examine the lock store at {target.path}: {e}",
                        details={"location": target.path, "error": str(e)},
                    )
                ]
            return self._lock_store_findings(target.path, manager)
        if scheme.kind is TargetKind.UNSUPPORTED or not scheme.path:
            return []
        if not (Path(scheme.path) / LOCK_DIR_NAME).is_dir():
            return []
        return self._lock_store_findings(scheme.path)

    def _check_recent_failures(self) -> list[DiagnosticFinding]:
        """Check transaction log for recent failures."""
        findings: list[DiagnosticFinding] = []

        if not self.config:
            return findings

        # Check if transaction logging is enabled
        log_file = self.config.global_config.transaction_log
        if not log_file:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.TRANSFERS,
                    severity=DiagnosticSeverity.INFO,
                    check_name="recent_failures",
                    message="Transaction logging not enabled",
                    details={"hint": "Enable with transaction_log in config"},
                )
            )
            return findings

        log_path = Path(log_file)
        if not log_path.exists():
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.TRANSFERS,
                    severity=DiagnosticSeverity.OK,
                    check_name="recent_failures",
                    message="No transaction history yet",
                )
            )
            return findings

        try:
            from ..transaction import read_transaction_log

            # Check last 24 hours
            since = time.time() - (24 * 60 * 60)
            all_transactions = read_transaction_log(log_path)

            # Filter to last 24 hours. timestamp is an ISO-8601 string; coerce it
            # to epoch before comparing (a raw compare raised TypeError -> the check
            # silently no-op'd).
            transactions = [
                t for t in all_transactions if _ts_to_epoch(t.get("timestamp")) >= since
            ]

            failed = [t for t in transactions if t.get("status") == "failed"]
            successful = [t for t in transactions if t.get("status") == "completed"]
            # The logger writes THREE statuses. TransactionContext.__enter__ emits
            # "started", and a run killed part-way through leaves that record with
            # no completed/failed partner. Such a transaction was in neither list
            # above, so a log full of half-finished runs reported OK.
            started = [t for t in transactions if t.get("status") == "started"]
            finished = {
                t.get("snapshot") for t in transactions if t.get("status") != "started"
            }
            unfinished = [t for t in started if t.get("snapshot") not in finished]

            if unfinished:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.TRANSFERS,
                        severity=DiagnosticSeverity.WARN,
                        check_name="recent_failures",
                        message=(
                            f"{len(unfinished)} operation(s) started in the last "
                            "24h and never finished"
                        ),
                        details={
                            "unfinished_count": len(unfinished),
                            "actions": [
                                t.get("action", "unknown") for t in unfinished[:3]
                            ],
                        },
                    )
                )

            if failed:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.TRANSFERS,
                        severity=DiagnosticSeverity.WARN,
                        check_name="recent_failures",
                        message=f"{len(failed)} failed operation(s) in last 24h",
                        details={
                            "failed_count": len(failed),
                            "successful_count": len(successful),
                            "recent_errors": [
                                f.get("error", "Unknown") for f in failed[:3]
                            ],
                        },
                    )
                )
            elif not transactions:
                # "All 0 operation(s) successful in last 24h" is a green line for
                # a backup system that has not run. For a tool whose whole job is
                # to run on a timer, nothing having happened is the finding.
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.TRANSFERS,
                        severity=DiagnosticSeverity.WARN,
                        check_name="recent_failures",
                        message="No operations recorded in the last 24h",
                        details={"log": str(log_path)},
                    )
                )
            elif not unfinished:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.TRANSFERS,
                        severity=DiagnosticSeverity.OK,
                        check_name="recent_failures",
                        message=f"All {len(successful)} operation(s) successful in last 24h",
                    )
                )

        except Exception as e:
            logger.warning("Could not read transaction log: %s", e)
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.TRANSFERS,
                    severity=DiagnosticSeverity.WARN,
                    check_name="recent_failures",
                    message=f"Could not read transaction log: {e}",
                )
            )

        return findings

    # =========================================================================
    # System State Checks
    # =========================================================================

    def _check_destination_space(self) -> list[DiagnosticFinding]:
        """Check space availability at destinations."""
        findings: list[DiagnosticFinding] = []

        if not self.config:
            return findings

        from ..core.estimate import format_size

        volumes = self.config.get_enabled_volumes()
        volume_filter = getattr(self, "_volume_filter", None)
        checked_targets: set[str] = set()

        for volume in volumes:
            if volume_filter and volume.path != volume_filter:
                continue

            for target in volume.targets:
                if target.path in checked_targets:
                    continue
                checked_targets.add(target.path)

                scheme = parse_target(target.path)
                if scheme.is_remote:
                    # Skip remote targets - a space check requires a connection.
                    # startswith("ssh://") let raw+ssh:// through to the local
                    # branch below, where Path() was handed a URI.
                    continue
                if scheme.kind is TargetKind.UNSUPPORTED or not scheme.path:
                    # Same hazard as above: Path("") is ".", so a shell:// target
                    # would have the CHECKOUT's free space reported as its own.
                    continue

                # The filesystem path, not the URI: a raw:// target checked
                # Path("raw:///mnt/x"), which never exists, so its space was
                # silently never checked at all.
                target_path = Path(scheme.path)
                if not target_path.exists():
                    continue

                try:
                    from ..core.space import get_space_info

                    space = get_space_info(str(target_path))
                    percent_free = (
                        space.available_bytes / space.total_bytes * 100
                        if space.total_bytes > 0
                        else 0
                    )

                    if percent_free < 5:
                        severity = DiagnosticSeverity.ERROR
                        msg = f"Critical: {target.path} only {percent_free:.1f}% free"
                    elif percent_free < 20:
                        severity = DiagnosticSeverity.WARN
                        msg = f"Low space: {target.path} {percent_free:.1f}% free"
                    else:
                        severity = DiagnosticSeverity.OK
                        msg = f"Space OK: {target.path} {percent_free:.1f}% free"

                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.SYSTEM,
                            severity=severity,
                            check_name="destination_space",
                            message=msg,
                            details={
                                "path": target.path,
                                "available": format_size(space.available_bytes),
                                "total": format_size(space.total_bytes),
                                "percent_free": round(percent_free, 1),
                            },
                        )
                    )

                except Exception as e:
                    logger.warning("Could not check space for %s: %s", target.path, e)

        if not findings:
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.SYSTEM,
                    severity=DiagnosticSeverity.OK,
                    check_name="destination_space",
                    message="No local destinations to check",
                )
            )

        return findings

    def _check_local_privilege(self) -> list[DiagnosticFinding]:
        """Whether btrfs can be run as root here: as root, or through sudo.

        Every local snapshot, send, receive and delete needs it. A machine that
        is not root and has no sudo cannot do any of them, and used to find out
        at the first btrfs command, with "No such file or directory: 'sudo'".
        """
        import subprocess

        if os.geteuid() == 0:
            return [
                DiagnosticFinding(
                    category=DiagnosticCategory.SYSTEM,
                    severity=DiagnosticSeverity.OK,
                    check_name="local_privilege",
                    message="Running as root",
                )
            ]
        problem = __util__.local_elevation_problem()
        if problem:
            return [
                DiagnosticFinding(
                    category=DiagnosticCategory.SYSTEM,
                    severity=DiagnosticSeverity.ERROR,
                    check_name="local_privilege",
                    message="Not root, and sudo is not installed",
                    details={"hint": problem},
                )
            ]
        try:
            probe = subprocess.run(
                ["sudo", "-n", "btrfs", "--version"],
                capture_output=True,
                text=True,
                timeout=10,
            )
            passwordless = probe.returncode == 0
        except (subprocess.TimeoutExpired, OSError):
            passwordless = False
        if passwordless:
            message = "sudo runs btrfs without a password"
            severity = DiagnosticSeverity.OK
            details: dict[str, Any] = {}
        else:
            message = "sudo will ask for a password to run btrfs"
            severity = DiagnosticSeverity.INFO
            details = {
                "hint": (
                    "Unattended runs need a rule such as "
                    f"'{getpass.getuser()} ALL=(ALL) NOPASSWD: /usr/bin/btrfs' "
                    "in /etc/sudoers.d/, or must run as root."
                )
            }
        return [
            DiagnosticFinding(
                category=DiagnosticCategory.SYSTEM,
                severity=severity,
                check_name="local_privilege",
                message=message,
                details=details,
            )
        ]

    def _check_systemd_timer(self) -> list[DiagnosticFinding]:
        """Check if systemd timer is active."""
        import subprocess

        findings: list[DiagnosticFinding] = []

        try:
            username = getpass.getuser()
        except Exception:
            username = None

        timer_names = [
            "btrfs-backup-ng.timer",
            f"btrfs-backup-ng-{username}.timer" if username else None,
        ]

        for timer_name in timer_names:
            if not timer_name:
                continue

            try:
                result = subprocess.run(
                    ["systemctl", "is-active", timer_name],
                    capture_output=True,
                    text=True,
                    timeout=5,
                )

                if result.returncode == 0 and result.stdout.strip() == "active":
                    # Get next trigger time
                    next_result = subprocess.run(
                        [
                            "systemctl",
                            "show",
                            timer_name,
                            "--property=NextElapseUSecRealtime",
                        ],
                        capture_output=True,
                        text=True,
                        timeout=5,
                    )
                    next_time = next_result.stdout.strip().split("=", 1)[-1]

                    findings.append(
                        DiagnosticFinding(
                            category=DiagnosticCategory.SYSTEM,
                            severity=DiagnosticSeverity.OK,
                            check_name="systemd_timer",
                            message=f"Timer {timer_name} is active",
                            details={"timer": timer_name, "next": next_time},
                        )
                    )
                    return findings  # Found active timer

            except (subprocess.TimeoutExpired, FileNotFoundError, OSError):
                pass

        # No active timer found
        findings.append(
            DiagnosticFinding(
                category=DiagnosticCategory.SYSTEM,
                severity=DiagnosticSeverity.INFO,
                check_name="systemd_timer",
                message="No systemd timer installed",
                details={"hint": "Install with: btrfs-backup-ng install --timer daily"},
            )
        )

        return findings

    def _check_last_backup_age(self) -> list[DiagnosticFinding]:
        """Check how old the last successful backup is."""
        findings: list[DiagnosticFinding] = []

        if not self.config:
            return findings

        log_file = self.config.global_config.transaction_log
        if not log_file or not Path(log_file).exists():
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.SYSTEM,
                    severity=DiagnosticSeverity.INFO,
                    check_name="last_backup_age",
                    message="Cannot determine last backup (no transaction log)",
                )
            )
            return findings

        try:
            from ..transaction import read_transaction_log

            transactions = read_transaction_log(Path(log_file))
            completed = [
                t
                for t in transactions
                if t.get("status") == "completed" and t.get("action") == "transfer"
            ]

            if not completed:
                findings.append(
                    DiagnosticFinding(
                        category=DiagnosticCategory.SYSTEM,
                        severity=DiagnosticSeverity.WARN,
                        check_name="last_backup_age",
                        message="No successful backups in transaction log",
                    )
                )
                return findings

            # Find most recent. timestamp is an ISO-8601 string; coerce to epoch
            # (a raw ``float - str`` raised TypeError -> the age check silently
            # produced a confusing "could not determine backup age" warning).
            latest = max(completed, key=lambda t: _ts_to_epoch(t.get("timestamp")))
            age_seconds = time.time() - _ts_to_epoch(latest.get("timestamp"))
            age_hours = age_seconds / 3600

            if age_hours > 48:
                severity = DiagnosticSeverity.WARN
                msg = f"Last backup was {age_hours:.1f} hours ago"
            elif age_hours > 24:
                severity = DiagnosticSeverity.INFO
                msg = f"Last backup was {age_hours:.1f} hours ago"
            else:
                severity = DiagnosticSeverity.OK
                msg = f"Last backup was {age_hours:.1f} hours ago"

            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.SYSTEM,
                    severity=severity,
                    check_name="last_backup_age",
                    message=msg,
                    details={
                        "age_hours": round(age_hours, 1),
                        "snapshot": latest.get("snapshot"),
                    },
                )
            )

        except Exception as e:
            logger.warning("Could not check backup age: %s", e)
            findings.append(
                DiagnosticFinding(
                    category=DiagnosticCategory.SYSTEM,
                    severity=DiagnosticSeverity.WARN,
                    check_name="last_backup_age",
                    message=f"Could not determine backup age: {e}",
                )
            )

        return findings
