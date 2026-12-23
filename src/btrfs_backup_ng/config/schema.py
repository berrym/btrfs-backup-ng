"""Configuration schema definitions using dataclasses.

Defines the structure for TOML configuration with sensible defaults.
"""

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from ..core.target import TargetScheme


@dataclass
class EmailNotificationConfig:
    """Email notification configuration.

    Attributes:
        enabled: Whether email notifications are enabled
        smtp_host: SMTP server hostname
        smtp_port: SMTP server port (465 for SSL, 587 for STARTTLS, 25 for plain)
        smtp_user: SMTP authentication username (optional)
        smtp_password: SMTP authentication password (optional)
        smtp_tls: TLS mode: "ssl" (implicit), "starttls" (explicit), or "none"
        from_addr: Sender email address
        to_addrs: List of recipient email addresses
        on_success: Send notification on successful backup
        on_failure: Send notification on failed backup
        timeout: SMTP connection and socket timeout in seconds
    """

    enabled: bool = False
    smtp_host: str = "localhost"
    smtp_port: int = 25
    smtp_user: Optional[str] = None
    smtp_password: Optional[str] = None
    smtp_tls: str = "none"
    from_addr: str = "btrfs-backup-ng@localhost"
    to_addrs: list[str] = field(default_factory=list)
    on_success: bool = False
    on_failure: bool = True
    #: Matches WebhookNotificationConfig.timeout. smtplib defaults to
    #: socket._GLOBAL_DEFAULT_TIMEOUT, i.e. the process-wide default, which is
    #: None -- block forever. Notifications are sent AFTER the backup finishes,
    #: from inside `run`, so one unreachable or silently-dropping SMTP host left
    #: that process blocked indefinitely; under a systemd Type=oneshot unit there
    #: is no start timeout, so the unit stayed in `activating` and every later
    #: timer fire was skipped. A successful backup, then silence.
    timeout: int = 30


@dataclass
class WebhookNotificationConfig:
    """Webhook notification configuration.

    Attributes:
        enabled: Whether webhook notifications are enabled
        url: Webhook URL to POST to
        method: HTTP method (POST or PUT)
        headers: Additional headers to send
        on_success: Send notification on successful backup
        on_failure: Send notification on failed backup
        timeout: Request timeout in seconds
    """

    enabled: bool = False
    url: Optional[str] = None
    method: str = "POST"
    headers: dict[str, str] = field(default_factory=dict)
    on_success: bool = False
    on_failure: bool = True
    timeout: int = 30


@dataclass
class NotificationConfig:
    """Combined notification configuration.

    Attributes:
        email: Email notification settings
        webhook: Webhook notification settings
    """

    email: EmailNotificationConfig = field(default_factory=EmailNotificationConfig)
    webhook: WebhookNotificationConfig = field(
        default_factory=WebhookNotificationConfig
    )

    def is_enabled(self) -> bool:
        """Check if any notification method is enabled."""
        return self.email.enabled or self.webhook.enabled


@dataclass
class RetentionConfig:
    """Retention policy configuration.

    Attributes:
        min: Minimum retention period (e.g., "1d", "2h", "30m"): nothing
            younger than this is deleted, whatever the buckets say. ``"all"``
            keeps every snapshot in the scope for ever (btrbk's
            ``*_preserve_min all``, its default): retention then deletes
            nothing there, and the bucket counts and ``keep`` cannot select
            anything to delete.
        hourly: Number of hourly snapshots to keep
        daily: Number of daily snapshots to keep
        weekly: Number of weekly snapshots to keep
        monthly: Number of monthly snapshots to keep
        yearly: Number of yearly snapshots to keep
        keep: Count-based retention -- keep exactly the N most recent snapshots.
            When set (> 0) it REPLACES the time buckets for that scope rather than
            combining with them. The original btrfs-backup had this as
            --num-snapshots/--num-backups and the subcommand CLI dropped it; a
            drive that is only connected occasionally prunes strangely by time,
            and "keep the last N" is what people mean there.
    """

    min: str = "1d"
    hourly: int = 24
    daily: int = 7
    weekly: int = 4
    monthly: int = 12
    yearly: int = 0
    # 0 = unset: use the time buckets above. > 0 = keep exactly that many, newest
    # first, and ignore the buckets.
    keep: int = 0
    # The keys this scope's config block actually wrote. A narrower scope inherits
    # every key it did NOT write from the scope above it; without this record a
    # block naming one key silently reset the rest to the defaults below, so
    # `[volumes.retention] daily = 7` discarded a global `min = "2d"` and replaced
    # it with `1d`.
    #
    # None means "not recorded" and every key counts as written -- the whole-object
    # replacement this had before. That is the right answer for a RetentionConfig
    # built in code, which states a complete policy on purpose; only the loader
    # knows which keys a FILE actually named.
    explicit: frozenset[str] | None = None

    RETENTION_KEYS = ("min", "hourly", "daily", "weekly", "monthly", "yearly", "keep")

    def inherited_from(self, parent: "RetentionConfig") -> "RetentionConfig":
        """This scope resolved against ``parent``: parent's values, ours on top.

        Only the keys this block actually wrote override the parent. Resolution
        chains global -> volume -> (source_retention | target retention), so a
        narrow scope can adjust one key without restating the policy.
        """
        written = (
            set(self.RETENTION_KEYS) if self.explicit is None else set(self.explicit)
        )
        merged = {
            key: getattr(self if key in written else parent, key)
            for key in self.RETENTION_KEYS
        }
        inherited = written | (
            set(parent.RETENTION_KEYS)
            if parent.explicit is None
            else set(parent.explicit)
        )
        return RetentionConfig(**merged, explicit=frozenset(inherited))


@dataclass
class SnapperSourceConfig:
    """Snapper source configuration.

    When a volume uses snapper as its snapshot source, this configures
    how snapper snapshots are discovered and filtered.

    Attributes:
        config_name: Snapper config name (e.g., 'root', 'home') or 'auto' to detect
        include_types: Snapshot types to include ('single', 'pre', 'post')
        exclude_cleanup: Cleanup algorithms to exclude (e.g., 'number' for transient)
        min_age: Minimum age before backing up (e.g., '1h', '30m') to avoid
                 backing up incomplete pre/post pairs
    """

    config_name: str = "auto"
    include_types: list[str] = field(default_factory=lambda: ["single", "pre", "post"])
    exclude_cleanup: list[str] = field(default_factory=list)
    min_age: str = "1h"


@dataclass
class TargetConfig:
    """Backup target configuration.

    Attributes:
        path: Target path (local path or ssh://user@host:/path)
        ssh_sudo: Whether to use sudo on remote SSH targets
        ssh_port: SSH port for remote targets
        ssh_key: Path to SSH private key
        ssh_auth_sock: Explicit ssh-agent socket path (overrides auto-discovery; useful
            under sudo where SSH_AUTH_SOCK is stripped and the key is passphrase-protected)
        ssh_password_auth: Allow password authentication fallback
        skip_remote_lock: Proceed even when a lock cannot be recorded on this
            target. For a destination that can be read but not written, where no
            lock can be taken and none is needed because nothing running as this
            account will delete from it either. It relaxes only that failure --
            locks are still READ, so nothing reports the target as unlocked
            without having looked.
        compress: Compression algorithm for transfers (none, gzip, zstd, lz4)
        rate_limit: Bandwidth limit for transfers (e.g., "10M", "1G", "500K")
        require_mount: Require a mount before writing (safety check for external
            drives). True means the target itself must be a mount point; a path
            means that path must be mounted and the target must live under it
        optional: This target is allowed to be unavailable. A target that cannot
            be prepared -- an external drive that is not connected, a host that is
            down -- is reported and skipped instead of failing the run, and does
            not hold back source retention
        encrypt: Encryption method for raw targets only (none, gpg, openssl_enc)
        gpg_recipient: GPG key recipient (required when encrypt=gpg)
        gpg_keyring: Optional path to a GPG keyring file
        openssl_cipher: OpenSSL cipher for encrypt=openssl_enc (default aes-256-cbc)
    """

    path: str
    ssh_sudo: bool = False
    ssh_port: int = 22
    ssh_key: Optional[str] = None
    ssh_auth_sock: Optional[str] = None
    ssh_password_auth: bool = True
    skip_remote_lock: bool = False
    # Host-key verification policy: "accept-new" (default; trust-on-first-use, reject a
    # changed key) or "strict" (known_hosts-only, reject an unknown host).
    ssh_host_key_policy: str = "accept-new"
    compress: str = "none"
    rate_limit: Optional[str] = None
    # bool | str: True requires the target itself to be a mount point; a path
    # requires THAT path to be mounted with the target at or under it, which is
    # the many-boxes-into-one-drive case (issue #100).
    require_mount: bool | str = False
    # A target that is EXPECTED to be absent sometimes: a drive connected once a
    # month, a laptop that is not always up. Without this, the only honest choices
    # were to fail every run the drive is away, or to let a genuinely broken target
    # pass unnoticed. It also releases source retention: the source stops pruning
    # while a REQUIRED target is missing, because that target is still owed those
    # snapshots, and an optional target is by definition not something the run
    # waits for. Applies to preparing the target, not to a transfer that started
    # and then failed -- that is a real error either way.
    optional: bool = False
    # This target's own retention, overriding the volume's and the global one.
    # A rarely-connected archive and an always-on space-limited disk want
    # different policies; before this they were forced to share one.
    retention: Optional["RetentionConfig"] = None
    # Encryption applies only to raw (raw:// / raw+ssh://) targets. The loader
    # rejects these on non-raw targets so a misplaced setting fails loudly rather
    # than being silently ignored (which would write plaintext).
    encrypt: str = "none"
    gpg_recipient: Optional[str] = None
    gpg_keyring: Optional[str] = None
    openssl_cipher: Optional[str] = None


@dataclass
class RawTargetConfig:
    """Raw file target configuration for non-btrfs destinations.

    Raw targets write btrfs send streams directly to files instead of using
    'btrfs receive'. This enables backups to non-btrfs filesystems (NFS, SMB,
    cloud storage) with optional compression and GPG encryption.

    Compatible with btrbk's "raw target" feature for migration.

    Attributes:
        path: Output directory for stream files (local path or ssh://user@host:/path)
        compress: Compression algorithm (gzip, zstd, lz4, xz, lzo, pigz, pbzip2, or none)
        encrypt: Encryption method (gpg or none)
        gpg_recipient: GPG key recipient (required when encrypt=gpg)
        gpg_keyring: Optional path to GPG keyring file
        ssh_sudo: Whether to use sudo on remote SSH targets
        ssh_port: SSH port for remote targets
        ssh_key: Path to SSH private key
        ssh_auth_sock: Explicit ssh-agent socket path (overrides auto-discovery)
    """

    path: str
    compress: str = "none"
    encrypt: str = "none"
    gpg_recipient: Optional[str] = None
    gpg_keyring: Optional[str] = None
    ssh_sudo: bool = False
    ssh_port: int = 22
    ssh_key: Optional[str] = None
    ssh_auth_sock: Optional[str] = None
    # Host-key policy. NOTE: raw targets are represented by TargetConfig at load time
    # (the loader does not instantiate RawTargetConfig), so the LIVE knob is
    # TargetConfig.ssh_host_key_policy; kept here for schema parity.
    ssh_host_key_policy: str = "accept-new"

    def __post_init__(self):
        """Validate configuration after initialization."""
        if self.encrypt == "gpg" and not self.gpg_recipient:
            raise ValueError("gpg_recipient is required when encrypt=gpg")

        valid_compress = {
            "none",
            "gzip",
            "zstd",
            "lz4",
            "xz",
            "lzo",
            "pigz",
            "pbzip2",
            "bzip2",
        }
        if self.compress not in valid_compress:
            raise ValueError(
                f"Invalid compression: {self.compress}. Valid: {sorted(valid_compress)}"
            )

        # openssl_enc is a supported method (the raw endpoint applies it, btrbk
        # import emits it, and it is documented); it must not be rejected here.
        valid_encrypt = {"none", "gpg", "openssl_enc"}
        if self.encrypt not in valid_encrypt:
            raise ValueError(
                f"Invalid encryption: {self.encrypt}. Valid: {sorted(valid_encrypt)}"
            )


@dataclass
class VolumeConfig:
    """Volume backup configuration.

    Attributes:
        path: Path to the btrfs subvolume to back up
        snapshot_prefix: Prefix for snapshot names
        snapshot_dir: Directory to store snapshots (relative to volume or absolute)
        snapshot_dir_subvolume: uuid of the subvolume an absolute snapshot_dir
            must be; any other, or a bare mount point, is refused
        targets: List of backup targets for this volume
        retention: Volume-specific retention policy (overrides global)
        enabled: Whether this volume is enabled for backup
        source: Snapshot source type: 'native' (btrfs-backup-ng managed) or 'snapper'
        snapper: Snapper-specific configuration when source='snapper'
    """

    path: str
    # A volume on another host, path = "ssh://[user@]host[:port]/path", is
    # reached with these, which mean what they mean on a target.
    ssh_sudo: bool = False
    ssh_port: int = 22
    ssh_key: Optional[str] = None
    ssh_auth_sock: Optional[str] = None
    ssh_password_auth: bool = True
    ssh_host_key_policy: str = "accept-new"
    skip_remote_lock: bool = False
    # Defaults to None so __post_init__ can distinguish "unset" (auto-derive from
    # path) from an explicit "" (bare-timestamp names). Always a concrete str after
    # __post_init__, so it is typed str for consumers.
    snapshot_prefix: str = None  # type: ignore[assignment]
    snapshot_dir: str = ".snapshots"
    snapshot_dir_subvolume: Optional[str] = None
    targets: list[TargetConfig] = field(default_factory=list)
    retention: Optional[RetentionConfig] = None
    # Retention for this volume's SOURCE snapshots only, overriding `retention`.
    # Keeping many recent snapshots on the box while the targets hold the long
    # tail is the common shape, and one policy for both cannot express it.
    # Named source_retention rather than nested under [volumes.source] because
    # `source` is already a scalar on a volume ("native" / "snapper").
    source_retention: Optional[RetentionConfig] = None
    enabled: bool = True
    source: str = "native"
    snapper: Optional[SnapperSourceConfig] = None

    def __post_init__(self):
        # Auto-derive a prefix from the path only when unset (None). An explicit
        # empty string is a valid, intentional choice (bare-timestamp names) and
        # must be preserved.
        if self.snapshot_prefix is None:
            if self.is_remote:
                # Nothing readable comes of a URL, and the name of every
                # snapshot is not to be an accident of how a host was written.
                raise ValueError(
                    f"Volume {self.path} is on another host and has no "
                    "snapshot_prefix. Give it one, for example "
                    'snapshot_prefix = "home-".'
                )
            # /home -> home-, /var/log -> var-log- (trailing dash for readable snapshot names)
            base = self.path.strip("/").replace("/", "-") or "root"
            self.snapshot_prefix = base + "-"

    def is_snapper_source(self) -> bool:
        """Check if this volume uses snapper as its snapshot source."""
        return self.source == "snapper"

    @property
    def scheme(self) -> "TargetScheme":
        """What the volume's path is: a local path, or a host and a path there."""
        from ..core.target import parse_target

        return parse_target(self.path)

    @property
    def is_remote(self) -> bool:
        """Whether the volume is on another host, reached over ssh."""
        from ..core.target import TargetKind

        return self.scheme.kind is TargetKind.SSH

    @property
    def remote_path(self) -> str:
        """The volume's path on its host, written one way.

        ``ssh://host//srv/data/`` and ``ssh://host/srv/data`` are one
        subvolume. POSIX lets a path that starts with exactly two slashes mean
        something else, so normpath keeps them; no host this reaches does.
        """
        import posixpath

        if not self.is_remote:
            raise ValueError(f"{self.path} is not a volume on another host")
        return posixpath.normpath("/" + self.scheme.path.lstrip("/"))

    def remote_snapshot_dir(self) -> str:
        """Where a remote volume's snapshots are, as a path on its host.

        The rule a local volume follows, applied to names alone: a relative
        snapshot_dir lies below the volume, an absolute one holds a directory
        named after the volume.
        Nothing on this machine is asked; a path that exists here too says
        nothing about the other host.
        """
        import posixpath

        base = self.remote_path
        if posixpath.isabs(self.snapshot_dir):
            # One directory per volume below an absolute snapshot_dir, named
            # after the volume: what a local volume gets.
            return posixpath.normpath(
                posixpath.join(self.snapshot_dir, posixpath.basename(base))
            )
        return posixpath.normpath(posixpath.join(base, self.snapshot_dir))


@dataclass
class GlobalConfig:
    """Global configuration settings.

    Attributes:
        snapshot_dir: Default snapshot directory for all volumes
        snapshot_dir_subvolume: uuid of the subvolume that directory must be
        timestamp_format: Format string for snapshot timestamps
        incremental: Whether to use incremental transfers by default
        log_file: Path to log file (None for no file logging)
        transaction_log: Path to JSON transaction log for auditing
        retention: Default retention policy
        notifications: Notification settings (email, webhook)
        transfer_timeout: Wall-clock limit on a single transfer, in seconds.
            UNLIMITED by default, because a transfer that is moving data is
            succeeding and ending it on a clock confuses operator policy with
            fault detection. Faults are caught by transfer_stall_timeout, which
            measures bytes. Set this only as an operational constraint -- "must
            finish before the working day". The old fixed 3600 ended first syncs
            that were working perfectly (#93).
        transfer_stall_timeout: Seconds a transfer may move NO data before it is
            treated as stuck (default 900). Judged only while the send is running,
            so the tail of a transfer -- where the remote is still applying what it
            already received -- is never mistaken for a stall. Set 0 to disable.
        parallel_volumes: Max concurrent volume backups
        parallel_targets: Max concurrent target transfers per volume
        quiet: Suppress non-essential output
        verbose: Enable verbose output
        btrfs_debug: Run btrfs send and receive with -vv and log every line
            they print at DEBUG; implies DEBUG logging
        compressed_data: Run every btrfs send with --compressed-data, so extents
            compressed on the filesystem cross the wire as they are stored.
            Send stream v2; off by default. Nothing is added to btrfs receive.
            Needs btrfs-progs 6.0+ on the sender and every receiver and Linux
            6.0+ on the sender; checked before a transfer, over ssh where a
            side is remote.
    """

    snapshot_dir: str = ".snapshots"
    snapshot_dir_subvolume: Optional[str] = None
    timestamp_format: str = "%Y%m%d-%H%M%S"
    incremental: bool = True
    log_file: Optional[str] = None
    transaction_log: Optional[str] = None
    retention: RetentionConfig = field(default_factory=RetentionConfig)
    notifications: NotificationConfig = field(default_factory=NotificationConfig)
    transfer_timeout: int = 0
    transfer_stall_timeout: int = 900
    parallel_volumes: int = 2
    parallel_targets: int = 3
    quiet: bool = False
    verbose: bool = False
    btrfs_debug: bool = False
    compressed_data: bool = False


@dataclass
class Config:
    """Root configuration object.

    Attributes:
        global_config: Global settings that apply to all volumes
        volumes: List of volume configurations
    """

    global_config: GlobalConfig = field(default_factory=GlobalConfig)
    volumes: list[VolumeConfig] = field(default_factory=list)

    def get_effective_retention(self, volume: VolumeConfig) -> RetentionConfig:
        """The volume-wide policy: global, with the volume's own keys on top."""
        if volume.retention is None:
            return self.global_config.retention
        return volume.retention.inherited_from(self.global_config.retention)

    def get_source_retention(self, volume: VolumeConfig) -> RetentionConfig:
        """Retention for a volume's SOURCE snapshots.

        Resolved global -> volume -> source_retention, each layer overriding only
        the keys it wrote. A config that sets none of the newer keys resolves to
        exactly what it did before they existed.
        """
        base = self.get_effective_retention(volume)
        if volume.source_retention is None:
            return base
        return volume.source_retention.inherited_from(base)

    def get_target_retention(
        self, volume: VolumeConfig, target: TargetConfig
    ) -> RetentionConfig:
        """Retention for one target: global -> volume -> this target's own keys."""
        base = self.get_effective_retention(volume)
        if target.retention is None:
            return base
        return target.retention.inherited_from(base)

    def get_enabled_volumes(self) -> list[VolumeConfig]:
        """Get list of enabled volumes."""
        return [v for v in self.volumes if v.enabled]
