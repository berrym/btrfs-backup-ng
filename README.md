# btrfs-backup-ng

[![CI](https://github.com/berrym/btrfs-backup-ng/actions/workflows/ci.yml/badge.svg)](https://github.com/berrym/btrfs-backup-ng/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/berrym/btrfs-backup-ng/graph/badge.svg)](https://codecov.io/gh/berrym/btrfs-backup-ng)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Checked with mypy](https://www.mypy-lang.org/static/mypy_badge.svg)](https://mypy-lang.org/)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)

**btrfs-backup-ng** creates, transfers, prunes, and restores btrfs snapshots — to local
disks, over SSH, or as raw stream files on any filesystem — with TOML configuration,
incremental transfers, and time-based retention.

### Project status

Actively developed, pre-1.0, with a strong emphasis on data integrity. Backup and restore
across local, SSH, and raw targets are working and have been adversarially tested and
verified byte-identical on real hardware. Much of the reliability-and-security hardening
roadmap has now shipped — retention correctness and the incremental-backup engine in 0.9.0,
and deeper verification, crash-atomic state/lock persistence, and SSH security (host-key
verification / MITM mitigation) in 0.9.1 (tracked in
[#20](https://github.com/berrym/btrfs-backup-ng/issues/20)). 0.9.2 brought config and
restoration polish, and 0.9.4 was a correctness release: it fixed two ways a restore could
return the wrong volume while reporting success, and a class of bugs that only appear when
the remote's `/bin/sh` is `dash` or `busybox ash` — which is most Debian, Ubuntu, Alpine and
NAS targets. 0.9.5 makes concurrency safe: locks on a remote target are now recorded on the
target itself, so a prune running in another process — or on another machine — can no longer
delete the snapshot a restore is reading. 0.10.0 does the same for the destination: a receive
holds a lock on what it creates and a pin on the parent it chains against, a prune honours
both, a raw target tells streams apart by the source that wrote them, and a config whose
volumes would file their snapshots under one set of names is refused before it runs. As with
any backup tool, test your restores.

## Heritage

This project is a continuation of the **btrfs-backup** lineage:

- **2014**: Originally created by [Chris Lawrence](mailto:lawrencc@debian.org)
- **2017**: Maintained and enhanced by [Robert Schindler](mailto:r.schindler@efficiosoft.com)
- **2024-present**: Continued development by [Michael Berry](mailto:trismegustis@gmail.com) as **btrfs-backup-ng**

See the [LICENSE](LICENSE) file for full copyright attribution.

## Features

### Core Functionality
- **TOML Configuration**: Clean, validated configuration files (no custom syntax)
- **Subcommand CLI**: Modern interface with `run`, `snapshot`, `transfer`, `prune`, `restore`, `verify`, `estimate`, `raw`, `snapper`, `doctor`, `list`, `status`
- **Disaster Recovery**: Restore backups back to btrfs from local, remote SSH, and raw
  targets — full or incremental chains, verified byte-identical against real hardware
- **Reliable Transfers**: A failed or partial transfer is never reported as success, and
  an interrupted stream terminates cleanly instead of hanging (local, SSH, and raw alike).
  There is no wall-clock limit by default — a stuck transfer is found by measuring bytes, so
  a merely slow one is never cut off
- **Safe Concurrency**: Locks on a remote target are recorded on the target, so a prune in
  another process or on another machine cannot delete a snapshot a restore is reading, and
  two transfers cannot create the same subvolume
- **Backup Verification**: Raw backups carry a sealed checksum and can be re-verified
  against it (`raw verify`); btrfs backup verification (metadata / stream / full restore
  test) is being deepened as part of the reliability roadmap ([#20](https://github.com/berrym/btrfs-backup-ng/issues/20))
- **Space-Aware Operations**: Pre-flight destination space checking with btrfs quota support
- **Time-based Retention**: Intuitive policies (hourly, daily, weekly, monthly, yearly)

### Interactive Configuration Wizard
- **Guided Setup**: Step-by-step configuration with Rich-formatted tables and prompts
- **Auto-Detection**: Automatically discovers btrfs subvolumes and snapper configurations
- **Smart Recommendations**: Suggests which volumes to back up based on classification
- **Rollback Detection**: Identifies systems booted from snapper snapshots
- **Real-time Preview**: Shows configuration as you build it

### Snapper Integration
- **Full Snapper Support**: Back up and restore Snapper-managed snapshots — to btrfs
  (`ssh://`) **and** non-btrfs `raw://` / `raw+ssh://` targets
- **Metadata Preservation**: Restores a first-class snapper snapshot — `info.xml` with the
  original type, description, cleanup, and multi-entry `<userdata>` (and elements like
  `<uid>`), native `0755` slot permissions
- **Collision Addressing**: When snapper reuses a number after a prune, reach a specific
  backup with `--backup-name` or `--date` (`--snapshot N` restores the newest and warns)
- **Pre/Post Pairs**: Supports single, pre, and post snapshot types
- **Incremental Transfers**: Efficient delta-based transfers between snapshots, with the parent
  matched by btrfs UUID correspondence (name and source for raw targets) — so a re-created snapshot with the
  same name but new content is correctly treated as new, never reused as an incorrect parent
- **Generate Config**: Auto-generate TOML config from existing Snapper setup

### btrbk Migration
- **Configuration Import**: Convert btrbk.conf to TOML with full syntax support
- **Timestamp Format Mapping**: Correctly maps `short`, `long`, and `long-iso` formats
- **Systemd Migration**: One-command migration from btrbk timer to btrfs-backup-ng
- **Seamless Transition**: Continue incremental backups from existing btrbk snapshots
- **Wizard Integration**: Detect and offer btrbk import in the interactive wizard

### Transfer & Performance
- **Rich Progress Bars**: Real-time transfer progress with speed, ETA, and percentage
- **Parallel Execution**: Concurrent volume and target transfers
- **Stream Compression**: zstd, gzip, lz4, pigz, lzop support
- **Bandwidth Throttling**: Rate limiting for remote transfers
- **Robust SSH**: Host-key verification (accept-new/strict, MITM-safe), password fallback, sudo support

### Raw Targets (Non-btrfs Destinations)
- **Write to Files**: Store btrfs send streams as files on any filesystem (NFS, SMB, cloud storage)
- **Self-describing Backups**: Every raw backup writes an authoritative `.meta` sidecar
  recording its compression, encryption, cipher, size, and a checksum of the exact bytes
  written — so a backup can be listed, integrity-checked, and restored without guessing
- **Compression**: gzip, pigz, zstd, lz4, xz, lzo, bzip2, pbzip2
- **Encryption**: GPG (public-key) or OpenSSL (symmetric, btrbk-compatible)
- **Restore Support**: Restore from `raw://` and `raw+ssh://` backups back to btrfs
- **Management Commands**: `raw list`, `raw verify` (recompute and compare checksums),
  `raw backfill-metadata` (write sidecars for older streams), and `raw encrypt` (encrypt
  existing plaintext backups in place)
- **btrbk Compatibility**: Migrate raw_target_compress and raw_target_encrypt settings

### Monitoring & Automation
- **Transaction Logging**: Structured JSON logs for auditing and automation
- **Email & Webhook Notifications**: Alerts on backup success/failure
- **Systemd Integration**: Built-in timer/service installation
- **Doctor Command**: Diagnose backup system health and auto-fix issues

### Compatibility
- **User-Friendly Defaults**: Auto-mode for filesystem checks warns but continues
- **Legacy Compatibility**: Original CLI still works

## Installation

### From Source

```bash
git clone https://github.com/berrym/btrfs-backup-ng.git
cd btrfs-backup-ng
pip install -e .
```

### Requirements

- Python 3.11+
- BTRFS utilities (`btrfs-progs`)
- SSH client (for remote backups)

### Optional Dependencies

```bash
# Compression support
sudo dnf install zstd lz4 pigz    # Fedora/RHEL
sudo apt install zstd lz4 pigz    # Debian/Ubuntu

# Bandwidth throttling
sudo dnf install pv               # Fedora/RHEL
sudo apt install pv               # Debian/Ubuntu
```

### Shell Completions

Install shell completions for tab-completion support:

```bash
# Install for your shell (bash, zsh, or fish)
btrfs-backup-ng completions install --shell bash
btrfs-backup-ng completions install --shell zsh
btrfs-backup-ng completions install --shell fish

# System-wide installation (requires root)
sudo btrfs-backup-ng completions install --shell bash --system

# Show path to completion scripts
btrfs-backup-ng completions path
```

See `completions/README.md` for manual installation instructions.

### Man Pages

Install man pages for offline documentation:

```bash
# User installation (to ~/.local/share/man)
btrfs-backup-ng manpages install

# System-wide installation (requires root)
sudo btrfs-backup-ng manpages install --system

# Custom prefix
btrfs-backup-ng manpages install --prefix /opt/myapp

# Show path to man page files
btrfs-backup-ng manpages path
```

After user installation, add to your MANPATH:
```bash
export MANPATH="$HOME/.local/share/man:$MANPATH"
```

View man pages:
```bash
man btrfs-backup-ng
man btrfs-backup-ng-restore
man btrfs-backup-ng-config
```

## Quick Start

### 1. Create a Configuration File

```bash
# Option A: Interactive wizard (recommended for new users)
btrfs-backup-ng config init --interactive -o ~/.config/btrfs-backup-ng/config.toml

# Option B: Generate example config and edit manually
btrfs-backup-ng config init > ~/.config/btrfs-backup-ng/config.toml
```

### 2. Edit the Configuration

```toml
[global]
snapshot_dir = ".snapshots"
incremental = true

[global.retention]
min = "1d"
hourly = 24
daily = 7
weekly = 4
monthly = 12

[[volumes]]
path = "/home"
snapshot_prefix = "home-"

[[volumes.targets]]
path = "/mnt/backup/home"

[[volumes.targets]]
path = "ssh://backup@server:/backups/home"
ssh_sudo = true
compress = "zstd"
rate_limit = "50M"
```

### 3. Run Backups

```bash
# Full backup (snapshot + transfer + prune)
btrfs-backup-ng run

# Or individual operations
btrfs-backup-ng snapshot
btrfs-backup-ng transfer
btrfs-backup-ng prune
```

### 4. Set Up Automated Backups

```bash
# Install systemd timer (hourly backups)
sudo btrfs-backup-ng install --timer=hourly

# Or custom schedule (every 15 minutes)
sudo btrfs-backup-ng install --oncalendar='*:0/15'

# User-level timer (no sudo needed)
btrfs-backup-ng install --user --timer=daily
```

## Commands

| Command | Description |
|---------|-------------|
| `run` | Execute full backup (snapshot + transfer + prune) |
| `snapshot` | Create snapshots only |
| `transfer` | Transfer existing snapshots to targets |
| `prune` | Apply retention policies |
| `restore` | Restore snapshots from a local, SSH, or raw backup location |
| `verify` | Verify backup integrity (metadata, stream, or full test) |
| `estimate` | Estimate backup transfer sizes (use `--check-space` for space verification) |
| `migrate-history` | Move a volume's snapshots to a subvolume outside the volume |
| `raw` | Manage raw backups: `list`, `verify`, `backfill-metadata`, `encrypt` |
| `snapper` | Back up, list, and show status of Snapper-managed snapshots |
| `doctor` | Diagnose backup system health and fix common issues |
| `list` | Show snapshots and backups |
| `status` | Show job status and statistics |
| `config validate` | Validate configuration file |
| `config init` | Generate example configuration (use `-i` for interactive wizard; `-o FILE` will not replace an existing file without `--force`) |
| `config import` | Import btrbk configuration (`-o FILE` will not replace an existing file without `--force`) |
| `config detect` | Detect btrfs subvolumes on the system (use `--wizard` for guided setup) |
| `install` | Install systemd timer/service |
| `uninstall` | Remove systemd timer/service |

### Common Options

```bash
# Dry run (show what would be done)
btrfs-backup-ng run --dry-run
btrfs-backup-ng prune --dry-run

# Override compression and rate limit
btrfs-backup-ng transfer --compress=zstd --rate-limit=10M

# Progress bar control (auto-detected by default)
btrfs-backup-ng run --progress      # Force progress bars
btrfs-backup-ng run --no-progress   # Disable progress bars

# Parallel execution
btrfs-backup-ng run --parallel-volumes=2 --parallel-targets=3

# Specify config file
btrfs-backup-ng -c /path/to/config.toml run

# Verbose output
btrfs-backup-ng -v run

# View transaction history
btrfs-backup-ng status --transactions
```

## Configuration Reference

### Global Settings

```toml
[global]
snapshot_dir = ".snapshots"           # Relative to volume or absolute
# snapshot_dir_subvolume = "UUID"      # The subvolume an absolute snapshot_dir must be
timestamp_format = "%Y%m%d-%H%M%S"    # Snapshot timestamp format
incremental = true                     # Use incremental transfers
log_file = "/var/log/btrfs-backup-ng.log"           # Optional rotating log file
transaction_log = "/var/log/btrfs-backup-ng.jsonl"  # Optional JSON transaction log
parallel_volumes = 2                   # Concurrent volume backups
parallel_targets = 3                   # Concurrent target transfers
quiet = false                          # Console shows warnings and errors only
verbose = false                        # Console shows debug output (same as -v)
                                       # Both affect the console, never log_file,
                                       # and a -q, -v or --debug flag overrides them
btrfs_debug = false                    # Run btrfs send/receive with -vv and log every
                                       # line they print (one per file operation);
                                       # implies debug logging. Also --btrfs-debug
compressed_data = false                # Send on-disk compressed extents as stored;
                                       # implies stream v2: btrfs-progs 6.0+ on the
                                       # sender and every receiver, Linux 6.0+ on
                                       # the sending host; checked before a transfer
                                       # and by `doctor`. Global only, independent
                                       # of a target's `compress`. Config commands:
                                       # also --compressed-data; legacy: flag only,
                                       # after the paths
transfer_timeout = 0                   # Wall-clock limit per transfer, in seconds.
                                       # 0 = unlimited (the default): a transfer that is
                                       # moving data is succeeding, and any fixed value is
                                       # a guess about link speed times dataset size
transfer_stall_timeout = 900           # Give up on a transfer that has stopped moving
                                       # data for this many seconds. 0 disables it
```

### Logging

Two logging systems are available:

**File Logging** (`log_file`): Human-readable rotating log file (10MB max, 5 backups)
```
2026-01-04 13:10:51 [INFO] btrfs-backup-ng: Creating snapshot...
2026-01-04 13:10:57 [INFO] btrfs-backup-ng: Transfer completed successfully
```

**Transaction Logging** (`transaction_log`): Structured JSONL for auditing and automation
```json
{"timestamp": "2026-01-04T18:10:57+00:00", "action": "transfer", "status": "completed", "snapshot": "home-20260104", "duration_seconds": 5.78, "size_bytes": 2175549440}
```

View transaction history via CLI:
```bash
btrfs-backup-ng status --transactions       # Show recent transactions
btrfs-backup-ng status -t -n 20             # Show last 20 transactions
```

### Notifications

btrfs-backup-ng can send notifications on backup completion or failure via email (SMTP) or webhooks. This is particularly useful for automated/scheduled backups.

#### Email Notifications

```toml
[global.notifications.email]
enabled = true
smtp_host = "smtp.example.com"
smtp_port = 587
smtp_tls = "starttls"          # "ssl" (port 465), "starttls" (port 587), or "none"
smtp_user = "alerts@example.com"
smtp_password = "your-password"
from_addr = "btrfs-backup-ng@example.com"
to_addrs = ["admin@example.com", "ops@example.com"]
on_success = false             # Don't notify on success (default)
on_failure = true              # Notify on failure (default)
```

**SMTP Port Reference:**

| Port | TLS Mode | Description |
|------|----------|-------------|
| 465 | `ssl` | Implicit TLS (SMTPS) |
| 587 | `starttls` | Explicit TLS (submission) |
| 25 | `none` | Plain text (local mail only) |

**Example: Gmail SMTP**
```toml
[global.notifications.email]
enabled = true
smtp_host = "smtp.gmail.com"
smtp_port = 587
smtp_tls = "starttls"
smtp_user = "your-email@gmail.com"
smtp_password = "your-app-password"    # Use App Password, not account password
from_addr = "your-email@gmail.com"
to_addrs = ["your-email@gmail.com"]
on_failure = true
```

**Example: Local Postfix/Sendmail**
```toml
[global.notifications.email]
enabled = true
smtp_host = "localhost"
smtp_port = 25
smtp_tls = "none"
from_addr = "btrfs-backup-ng@myserver.local"
to_addrs = ["root@myserver.local"]
on_failure = true
```

#### Webhook Notifications

Send JSON payloads to any HTTP endpoint (Slack, Discord, PagerDuty, custom services, etc.).

```toml
[global.notifications.webhook]
enabled = true
url = "https://hooks.slack.com/services/T00000000/B00000000/XXXXXXXX"
method = "POST"                # POST or PUT
timeout = 30                   # Request timeout in seconds
on_success = false
on_failure = true

# Optional custom headers
[global.notifications.webhook.headers]
Authorization = "Bearer your-token"
X-Custom-Header = "value"
```

**Webhook Payload Format:**

The webhook receives a JSON payload with full backup details:

```json
{
  "event_type": "backup_complete",
  "status": "failure",
  "timestamp": "2026-01-04T18:30:00+00:00",
  "hostname": "myserver",
  "summary": "Backup failed: 1 volumes failed",
  "volumes_processed": 2,
  "volumes_failed": 1,
  "snapshots_created": 1,
  "transfers_completed": 1,
  "transfers_failed": 1,
  "duration_seconds": 45.2,
  "errors": ["Transfer to ssh://backup@remote:/backups: Connection refused"]
}
```

**Example: Slack Incoming Webhook**

Slack accepts the payload directly when using their Incoming Webhooks feature.

```toml
[global.notifications.webhook]
enabled = true
url = "https://hooks.slack.com/services/T00000000/B00000000/XXXXXXXX"
on_failure = true
```

**Example: Discord Webhook**

Discord webhooks expect a specific format. Use a proxy or serverless function to transform the payload.

**Example: ntfy.sh (Simple Push Notifications)**

```toml
[global.notifications.webhook]
enabled = true
url = "https://ntfy.sh/your-topic"
method = "POST"
on_failure = true

[global.notifications.webhook.headers]
Title = "btrfs-backup-ng Alert"
Priority = "high"
Tags = "warning,backup"
```

#### Notification Events

Notifications are sent for these events:

| Event | Commands | Status Values |
|-------|----------|---------------|
| `backup_complete` | `run`, `transfer` | `success`, `partial`, `failure` |
| `prune_complete` | `prune` | `success`, `partial`, `failure` |

**Status meanings:**
- `success`: All operations completed without errors
- `partial`: Some operations succeeded, some failed
- `failure`: All operations failed

#### Controlling When Notifications Are Sent

By default, notifications are only sent on failure. Configure per notification method:

```toml
# Email: notify on failure only (default)
[global.notifications.email]
enabled = true
on_success = false
on_failure = true

# Webhook: notify on both success and failure
[global.notifications.webhook]
enabled = true
on_success = true
on_failure = true
```

#### Testing Notifications

To test your notification configuration, run a backup with intentionally bad settings:

```bash
# Create a test config with a bad target
cat > /tmp/test-notify.toml << 'EOF'
[global.notifications.email]
enabled = true
smtp_host = "localhost"
smtp_port = 25
from_addr = "test@localhost"
to_addrs = ["root@localhost"]
on_failure = true

[[volumes]]
path = "/nonexistent"

[[volumes.targets]]
path = "/also/nonexistent"
EOF

# Run with the test config (will fail and trigger notification)
sudo btrfs-backup-ng -c /tmp/test-notify.toml run
```

#### Security Considerations

- **SMTP passwords in config files**: Use file permissions (`chmod 600`) to protect your configuration file
- **Webhook URLs**: Treat webhook URLs as secrets; they often provide unauthenticated access
- **Environment variables**: Future versions may support reading secrets from environment variables

```bash
# Protect config file with sensitive credentials
sudo chmod 600 /etc/btrfs-backup-ng/config.toml
sudo chown root:root /etc/btrfs-backup-ng/config.toml
```

### Retention Policy

```toml
[global.retention]
min = "1d"       # Keep all snapshots for at least 1 day
hourly = 24      # Keep 24 hourly snapshots (one per hour)
daily = 7        # Keep 7 daily snapshots (one per day)
weekly = 4       # Keep 4 weekly snapshots (one per ISO week)
monthly = 12     # Keep 12 monthly snapshots (one per calendar month)
yearly = 0       # Don't keep yearly (0 = disabled)
```

**How retention decides what to keep:**

1. Everything is kept for at least `min`.
2. The latest snapshot is always kept.
3. For each time bucket, the **oldest** snapshot in the bucket is kept — the "first-of-interval"
   representative, matching the btrbk/snapper convention — for the newest N buckets of each type.

**Duration format:** `30s` (seconds), `30m` (minutes), `2h` (hours), `1d` (days), `1w` (weeks),
`1M` (month), `1y` (year). Months and years are **calendar-aware**: `min = "1M"` means one calendar
month (aligned with the monthly bucket boundary), not a flat 30 days, and `1y` is one calendar year.
Weekly buckets use **ISO-8601 week numbering**, so a week that straddles a year boundary is counted
once rather than split in two.

**`min = "all"`** keeps every snapshot in that scope for ever: retention deletes nothing there,
whatever the bucket counts or `keep` say. It is what btrbk means by `snapshot_preserve_min all`
(btrbk's default), and what `config import` writes for a btrbk configuration that sets no minimum.

An invalid `min` value (e.g. a typo) now **fails loudly** and prunes nothing for that volume, rather
than silently falling back to a shorter window and deleting more than intended.

> **Safety:** on an interactive terminal, [`prune`](#prune) shows its deletion plan and asks for
> confirmation first (skip with `--yes`). A degenerate policy that would keep *only* the latest
> snapshot (all buckets `0` **and** `min` ≤ 1 day) is refused unless you pass `--force`, even
> non-interactively — so a mistyped or empty retention block can't silently wipe your history.

### Volume Configuration

```toml
[[volumes]]
path = "/home"                    # Path to BTRFS subvolume
# snapshot_prefix: prefix for snapshot names. Omit to auto-derive from the path
# (/home -> "home-"). Set to "" for bare-timestamp names -- if you do, pair it
# with a strict timestamp_format and a dedicated snapshot_dir so unrelated
# subvolumes are not mistaken for snapshots. Two volumes sending to one
# destination must not share a prefix: a destination holds one snapshot per
# name, so the config is refused at load and names the remedy.
snapshot_prefix = "home-"
snapshot_dir = ".snapshots"       # Override global snapshot_dir
# snapshot_dir_subvolume = "UUID" # The subvolume an absolute snapshot_dir must be
enabled = true                    # Enable/disable this volume

# Volume-specific retention (overrides global)
[volumes.retention]
daily = 14
weekly = 8
```

### A Volume on Another Host

A volume's `path` may name a subvolume on another host:

```toml
[[volumes]]
path = "ssh://backup@db1.example.net/srv/data"
snapshot_prefix = "db1-data-"     # required: no name is made from a URL
ssh_sudo = true                   # btrfs runs under sudo on that host
# ssh_port, ssh_key, ssh_auth_sock, ssh_password_auth, ssh_host_key_policy
# and skip_remote_lock mean what they mean on a target
```

Its snapshots are on that host too: a relative `snapshot_dir` lies below the volume there, an absolute one is a directory that must exist there and holds a directory named after the volume, and `snapshot_dir_subvolume` is checked against the subvolume on that host. An absolute global `snapshot_dir` is a directory of this machine and is not inherited, nor is its `snapshot_dir_subvolume`: the volume names its own `snapshot_dir`, or the configuration is refused. Nothing about such a volume is read from this machine's filesystem, where the same path is another subvolume. Whether a mount point on that host has its filesystem mounted is known only through `snapshot_dir_subvolume`; set it for an absolute `snapshot_dir` that is mounted separately.

`run`, `snapshot`, `transfer`, `prune`, `estimate --volume`, `list` and `status` work on such a volume over ssh. This machine drives the run: the snapshot is taken on that host, the stream is read from it, and it is pruned there. That host needs ssh, `btrfs`, and `sudo btrfs` without a password where the account is not root (`ssh_sudo = true`); nothing of this project is installed on it. Its targets are a local btrfs directory, `raw://` and `raw+ssh://`. A target that is itself `ssh://` is refused for it by name by `run` and `transfer`, and the volume's other targets are still served; where no target is served, `run` takes no snapshot. `restore --volume ... --to DIR` restores its backups to this machine as for any volume.

The snapshot directory is made on that host only below something that is there, as on this machine: a relative `snapshot_dir` below the volume, the volume's own directory below an absolute one. It is made by the account that connects, since `btrfs` is the one program elevated there. Where that account may not create it, the run refuses with the commands that do, and creates nothing.

The pins that keep a snapshot until every target holds it are kept on that host, in the lock directory inside the snapshot directory (`.btrfs-backup-ng.locks`), and they outlive the run: a snapshot whose transfer failed is still pinned for the next run, from this machine or another. The account that connects must be able to write that directory. In a snapshot directory that is root's it cannot, and a sudo rule for `btrfs` alone does not let the lock store do it either; the run then refuses before it takes a snapshot, and names the commands that make the lock directory once and give it to that account ([Remote Locks](docs/REMOTE-LOCKS.md)). A snapshot that could not be pinned is not taken.

Two limits. A backup of the same volume started on that host itself, by a configuration there, takes its snapshots under a lock of its own and does not see this one: run one or the other against a snapshot directory, not both. And every installation that prunes that snapshot directory, one on that host included, must be this version or a later one: an earlier one does not read the pins a source owes and prunes what they keep.

`migrate-history` and `restore --in-place` mount the filesystem here and refuse a volume on another host. A snapper volume on another host is refused when the configuration is loaded, since snapper is read where it runs. `config validate` opens no connection and says which volumes it did not examine; `doctor` asks the host, and reports what would refuse a backup, the pins the volume owes, and a pin this machine owes to a target that is no longer configured, which `doctor --fix` removes. `skip_remote_lock` on such a volume does not waive the pins a backup owes.

### Keeping Snapshots Outside the Volume

With the default `snapshot_dir = ".snapshots"` the snapshots of `/home` are inside `/home`. They go wherever it goes: replace the live subvolume with a restored one, and its history leaves with the old one. An absolute `snapshot_dir` on a subvolume of its own keeps them apart:

```toml
[[volumes]]
path = "/home"
snapshot_dir = "/snapshots"       # snapshots go to /snapshots/home
snapshot_dir_subvolume = "8ed242d9-c759-8e43-8ff2-166731697e63"
```

`snapshot_dir_subvolume` is the `UUID:` line of `btrfs subvolume show /snapshots`. Set it whenever that subvolume is mounted separately. A mount point is there whether or not anything is mounted on it, and snapshots written to the bare directory succeed, in the wrong subvolume, while every earlier one appears to be gone. With the UUID set, every command that uses the directory refuses anything else it finds there, and says which UUID it found. Without it, and for a `snapshot_dir` relative to the volume, a directory on a mount point that `/etc/fstab` lists and that is not mounted is refused. `config validate` and `doctor` report both. A volume that sets its own `snapshot_dir` does not inherit the global UUID.

A refused volume makes the command exit non-zero and say why; `run`, `snapshot` and `transfer` say it in a `--dry-run` too, which still exits 0. `run`, `snapshot` and `transfer` skip that volume and go on with the others; `list` and `status` still show its targets, and `prune` still prunes them.

#### Moving existing snapshots

`migrate-history` copies a volume's snapshots out of it. The copies share their data with the originals and keep the identity backups are matched by, so the next backup is incremental:

```bash
# A subvolume beside the volume, on the same filesystem
sudo btrfs subvolume create /snapshots

# See what would be copied, then copy
sudo btrfs-backup-ng migrate-history /home --to /snapshots --dry-run
sudo btrfs-backup-ng migrate-history /home --to /snapshots --update-config

# After a successful backup with the new place
sudo btrfs-backup-ng run
sudo btrfs-backup-ng migrate-history /home --remove-originals
```

Without `--update-config` the two lines to change are printed and the file is left alone. If a backup runs before the change, run the command again: it copies only what is missing.

Every copy is checked before it appears in the new place: read-only, the `received_uuid` that backups of the original are known by, and no difference btrfs can find in files, extents, owners, modes, times, xattrs or ACLs. File data is not read again, since both name the same blocks. One thing is left out on purpose: the empty directories a snapshot has where nested subvolumes were. Backups do not have them either, and a copy that did would break restores onto the same filesystem.

`--remove-originals` checks each pair again, and deletes nothing unless every original has such a copy. If retention has deleted a copy in the meantime, it says so and prints the command that deletes the original.

It needs root, refuses snapper volumes and `/`, refuses a `DIR` that would put the snapshots inside the volume by any path, and refuses symbolic links among the snapshots and at the directories that hold them. `DIR/.btrfs-backup-ng.migrate` is its own directory, open to root only. Copies are made in there, and it records which originals were copied, which is what `--remove-originals` goes by. Keep it until the originals are gone. What an interrupted run leaves in it, the next run removes.

`--remove-originals` has two requirements of its own. Copying with `--to`, and every other command, has neither.

- **Linux 5.7 or later.** It deletes a snapshot by its number, not by its name, and the kernel has deleted by number since 5.7. On an older kernel it is refused.
- **An old snapshot directory that only root can change.** Deleting by number does not by itself prevent the wrong snapshot from being deleted: the kernel reads the name that number has, then looks the name up again and deletes what it finds, and whoever can rename in the directory can put another snapshot under that name in between. The Linux releases up to 7.3 do not check that what they found has the number asked for. Some distribution kernels do, and the deletion fails there instead; `--remove-originals` does not count on it. It deletes nothing while the directory has an owner other than root, write permission for the group or for others, or an ACL entry that grants it. The refusal names the directory and who can change it, and prints the command that makes it root's alone.

A snapshot that a copy could not stand for stops the migration before anything is copied, and is named: one that is writable, that had a subvolume put into it later, or whose nested subvolume was in an immutable directory. Rename or delete it to go on without it.

### Target Configuration

```toml
[[volumes.targets]]
path = "/mnt/backup/home"              # Local path

[[volumes.targets]]
path = "ssh://user@host:/backups"      # SSH remote path
ssh_sudo = true                        # Use sudo on remote
ssh_port = 22                          # SSH port
ssh_key = "~/.ssh/backup_key"          # SSH private key
ssh_host_key_policy = "accept-new"     # Host-key policy: accept-new (default) | strict
ssh_password_auth = true               # Allow password fallback
compress = "zstd"                      # Stream compression. On ssh:// the stream
                                       # is compressed before the wire and
                                       # decompressed on the remote before btrfs
                                       # receive (the REMOTE needs the program
                                       # installed -- `doctor` checks). On raw://
                                       # and raw+ssh:// it is compressed at rest
                                       # and the method is recorded in the .meta
                                       # sidecar. Skipped for a LOCAL btrfs
                                       # target, where it would only be undone
                                       # again.
                                       # none | gzip | pigz | zstd | lz4 | xz |
                                       # lzo (= lzop) | bzip2 | pbzip2
                                       # The same set applies to every kind of
                                       # destination.
rate_limit = "10M"                     # Bandwidth limit (K|M|G suffix)
require_mount = false                  # true, or "/mnt/point" the target lives under (safety check)
skip_remote_lock = false               # Proceed even when a lock cannot be RECORDED on this
                                       # target. Default false: an operation stops rather
                                       # than run unprotected, because a prune elsewhere
                                       # would not see the snapshot as in use. Set true only
                                       # for a destination you can read but not write.
                                       # Locks are still READ either way
```

### Raw Target Configuration

Raw targets write btrfs send streams directly to files instead of using `btrfs receive`. This enables backups to non-btrfs filesystems (NFS, SMB, cloud storage) with optional compression and encryption.

`[global] compressed_data` and a target's `compress` do different things: the former keeps
btrfs-compressed extents encoded in a v2 send stream, while the latter applies an external
compressor to the whole stream. They can be combined, but `compress` then spends CPU on
already compressed extents while still compressing metadata and uncompressed extents. For data
compressed on disk, `compressed_data` alone is often enough. A raw file written with this option
contains a v2 stream and needs btrfs-progs 6.0 or newer to restore.

Before anything is sent, both sides are asked for these versions, over ssh where they are remote:
a side that cannot do it is named with its version and the run is refused. A receiver on a kernel
older than 6.0 is warned about once instead, not refused: it decompresses the data instead of
writing it as stored. `doctor` asks the same of this host and of every ssh:// target. Size
estimates, the space check and progress are measured on the uncompressed data, so with this
option they overstate the stream and progress can end short of 100%.

```toml
[[volumes.targets]]
path = "raw:///mnt/nas/backups/home"       # Local raw target
compress = "zstd"                           # Optional compression
encrypt = "gpg"                             # GPG encryption
gpg_recipient = "backup@example.com"        # GPG key recipient

[[volumes.targets]]
path = "raw+ssh://backup@server/backups"   # Remote raw target via SSH
compress = "zstd"

# OpenSSL encryption (btrbk compatible)
[[volumes.targets]]
path = "raw:///mnt/backup"
compress = "gzip"
encrypt = "openssl_enc"
openssl_cipher = "aes-256-cbc"             # Default cipher
```

**Raw target options:**

| Option | Description |
|--------|-------------|
| `compress` | Compression: gzip, pigz, zstd, lz4, xz, lzo, bzip2, pbzip2 |
| `encrypt` | Encryption: gpg, openssl_enc |
| `gpg_recipient` | GPG key recipient (required for gpg) |
| `gpg_keyring` | Optional GPG keyring path |
| `openssl_cipher` | OpenSSL cipher (default: aes-256-cbc) |

**For OpenSSL encryption, set the passphrase via environment variable:**

```bash
export BTRFS_BACKUP_PASSPHRASE="your_passphrase"
# or (btrbk compatible)
export BTRBK_PASSPHRASE="your_passphrase"
```

**File naming convention:**

| Settings | Filename Extension |
|----------|-------------------|
| No compression/encryption | `.btrfs` |
| Compressed with zstd | `.btrfs.zst` |
| GPG encrypted | `.btrfs.gpg` |
| Compressed + GPG | `.btrfs.zst.gpg` |
| OpenSSL encrypted | `.btrfs.enc` |
| Compressed + OpenSSL | `.btrfs.zst.enc` |

Each stream file has a companion `.meta` file with JSON metadata for incremental chain tracking.

### Mount Verification (External Drive Safety)

When backing up to external drives or removable media, there's a common pitfall: the mount point directory exists whether or not the drive is mounted, so with the drive absent a backup lands in that directory on the root filesystem, consuming disk space there and backing nothing up. Two rules cover the two halves of this. btrfs-backup-ng never creates a backup location (see [Which paths must exist, and which are created](#which-paths-must-exist-and-which-are-created)), which catches a mount point that is not there at all. `require_mount` covers the case where the directory is there but nothing is mounted on it.

<!-- retention-scopes -->
### Retention per source and per target

Retention is resolved separately for the source and for each target, and each scope inherits key by key from the one above it: global, then the volume, then `source_retention` or a target's own `retention`. A scope overrides only the keys it actually writes and keeps the rest, so a volume that sets `daily` does not discard the global `min`. A config that sets none of these keys behaves exactly as it always did — one policy everywhere.

```toml
[global.retention]
min = "1d"
daily = 7

[[volumes]]
path = "/home"

[volumes.source_retention]        # the machine keeps a dense recent history
min = "6h"
hourly = 48

[[volumes.targets]]
path = "/mnt/archive"

[volumes.targets.retention]       # the archive drive keeps a fixed number
keep = 30
```

`keep = N` keeps at least the N most recent snapshots and ignores the time buckets (`hourly`, `daily`, `weekly`, `monthly`, `yearly`) for that scope. It suits a drive that is only connected occasionally, where pruning by elapsed time behaves oddly. Setting `keep` alongside those buckets is reported as a warning, naming which keys are ignored.

`min` is not a bucket and still applies — it is a floor ("keep everything for at least this long"), and a floor composes with a count without ambiguity, since both can only ever keep more. So `keep = 5` with `min = "1d"` keeps five snapshots *and* everything from the last day. Write `min = "0s"` if you want the count alone, and `min = "all"` for a scope that keeps every snapshot and prunes nothing.

Two things hold regardless of policy: a snapshot whose timestamp cannot be parsed is never deleted, and a snapshot still locked for a pending transfer is never deleted. Together with `min`, that is why `keep = N` means "at least N" rather than "exactly N".

A target that is expected to be away sometimes — a drive connected once a month, a host that is not always on — can say so with `optional = true`. A target that cannot be prepared is then reported and skipped instead of failing the run, in `run`, `transfer` and `prune` alike.

```toml
[[volumes.targets]]
path = "/mnt/monthly-archive"
require_mount = "/mnt/monthly-archive"
optional = true
```

This matters for retention as well as for exit codes. While a *required* target is missing, the source is not pruned: that target is still owed those snapshots, and nothing else is holding them. Marking a target optional says the run does not wait for it, so source retention proceeds normally. Targets are required unless they say otherwise.

The `require_mount` option prevents this by verifying that a filesystem is actually mounted before starting any transfers. It takes either `true` or the mount point the target lives under.

```toml
# The target IS the mount point
[[volumes.targets]]
path = "/mnt/usb-backup"
require_mount = true          # Fail if /mnt/usb-backup is not a mount point

# The target is a SUBDIRECTORY of the mount point -- several machines or
# volumes backing up into one drive
[[volumes.targets]]
path = "/mnt/usb-backup/box1"
require_mount = "/mnt/usb-backup"   # Fail if THAT is not mounted
```

`require_mount = true` requires the target itself to be a mount point, so it cannot be used when the target is a subdirectory: `/mnt/usb-backup/box1` is not a mount point even when the drive is connected. Name the mount point instead.

On a desktop that auto-mounts removable drives (udisks2, as on Fedora), the mount point is `/run/media/<user>/<volume label>` and the label often contains spaces:

```toml
[[volumes.targets]]
path = "/run/media/operator/My Backup/box1"
require_mount = "/run/media/operator/My Backup"
```

A value that cannot work is reported when the config is read — by `config validate`, `doctor`, `list` and `run`, and in `log_file` — rather than only when a backup runs. A quoted `"true"`, a number, or a path the target does not live under still loads, with a warning naming it and what it was read as; the target itself is refused at backup time. Only two values stop the file loading: an empty string, which would turn the check off silently, and a type that has no interpretation at all.

Do not name `/run` itself. It is a `tmpfs` held in memory and is always mounted — including when the drive is absent — so the check would always pass and the backup would be written into RAM. `require_mount` refuses memory-backed filesystems for that reason.

The named path must be mounted **and** the target must live under it. Naming a drive the target is not written to would confirm a mounted filesystem while the backup went elsewhere, so that is refused:

```
Target /var/backups is not inside /mnt/usb-backup, which require_mount says must be
mounted. As written the check would confirm a drive that this target is not written
to, so it would report success while protecting nothing. Point require_mount at the
mount the target lives under, or set it to true to require the target itself to be a
mount point.
```

**When to use `require_mount = true`:**
- External USB drives
- Removable media (SD cards, etc.)
- Network mounts (NFS, SMB) that may be disconnected
- Any target that might not always be available

**Example error when drive is not mounted:**
```
ERROR: Target /mnt/usb-backup is not mounted. 
Ensure the drive is connected and mounted, or set require_mount = false.
```

**Complete external drive configuration example:**
```toml
[[volumes]]
path = "/home"
snapshot_prefix = "home"

[[volumes.targets]]
path = "/mnt/external-backup/home"
require_mount = "/mnt/external-backup"    # Fail if the drive is not mounted

# Also backup to remote server (no mount check needed for SSH)
[[volumes.targets]]
path = "ssh://backup@server:/backups/home"
ssh_sudo = true
```

**Note:** `require_mount` applies to local targets, including `raw://` ones. It has no effect on `ssh://` or `raw+ssh://` targets -- a local mount table cannot answer for a remote filesystem.

### Which paths must exist, and which are created

The rule is stated by what a path IS, not by where it was typed, so it has no exceptions:

```
A BACKUP LOCATION must exist. It is never created.
  A source subvolume, a target (local, raw://, ssh://, raw+ssh://) and an
  absolute snapshot base are statements that something is there, whether
  they come from the configuration file, from `snapper backup TARGET`, or
  from legacy mode's SOURCE, DESTINATION and absolute -f/--snapshot-folder.
  A missing one is refused with the likely cause and the remedy; nothing is
  created.

An OUTPUT LOCATION is created.
  Where a command was asked to put something NEW: the restore DESTINATION
  and --to, verify --temp-dir, and the file a `config init -o`,
  `completions install` or `manpages install` writes.

This program's OWN STATE is created.
  Its state directory, transfer cache, run lock, log_file and
  transaction_log parents, ssh control sockets.

BELOW a location that exists, one level at a time, never the location itself:
  <target>/.btrfs-backup-ng/snapshots      the target's own bookkeeping
  <volume>/<snapshot_dir>                  a RELATIVE snapshot_dir (".snapshots")
  <snapshot_dir>/<volume name>             under an ABSOLUTE snapshot_dir
  <target>/.snapshots/<n>                  a snapper backup's slots
  <target>/.btrfs-backup-ng.locks          locks and pins on a remote or raw target
  <target>/.btrfs-backup-ng.receiving      receive locks on a local btrfs target
```

Why the rule is strict: a target on a removable or network filesystem that is not mounted used to have its mount point rebuilt on the root filesystem and the backup written there -- invisible once the real disk came back, and charged against the wrong filesystem's free space. An absolute `snapshot_dir` was worse: the snapshots *succeeded* on the root filesystem, because a btrfs snapshot only needs to share a filesystem with its source. Refusing also catches a typo, which is the same argument from the other side. When a run is refused for a missing location, the message names the path and the remedy; mount the filesystem, fix the typo, or create the directory once by hand:

```bash
mkdir -p /mnt/backup/home                    # local
ssh backup@server 'mkdir -p /backups/home'   # remote
```

No layer that handles backup locations -- no endpoint, no transport, no engine -- can create one: every directory made under a backup location goes through one primitive that creates only below a base it has verified, one component at a time, with no `parents` mode at all. The test suite scans the source for every way a directory can be created and refuses an unclassified one, so a new creation site cannot slip in unnoticed.

## Configuration File Locations

btrfs-backup-ng searches for configuration files in the following locations, in priority order:

| Priority | Location | Description |
|----------|----------|-------------|
| 1 (highest) | `-c /path/to/config.toml` | Explicit path via command line |
| 2 | `~/.config/btrfs-backup-ng/config.toml` | User-specific configuration |
| 3 | `/etc/btrfs-backup-ng/config.toml` | System-wide configuration |

The first configuration file found is used. If no configuration file exists in any location and none is specified with `-c`, commands that require configuration will display an error with instructions.

### User Configuration

For personal workstations or when running backups as a regular user:

```bash
# Create user config directory
mkdir -p ~/.config/btrfs-backup-ng

# Generate example configuration
btrfs-backup-ng config init > ~/.config/btrfs-backup-ng/config.toml

# Edit to match your setup
$EDITOR ~/.config/btrfs-backup-ng/config.toml

# Run backups (config is found automatically)
sudo btrfs-backup-ng run
```

### System-Wide Configuration

For servers, shared systems, or when using systemd timers:

```bash
# Create system config directory
sudo mkdir -p /etc/btrfs-backup-ng

# Generate example configuration
btrfs-backup-ng config init | sudo tee /etc/btrfs-backup-ng/config.toml

# Edit to match your setup
sudo $EDITOR /etc/btrfs-backup-ng/config.toml

# Set appropriate permissions (readable by root only for security)
sudo chmod 600 /etc/btrfs-backup-ng/config.toml

# Run backups (config is found automatically)
sudo btrfs-backup-ng run
```

### Configuration Precedence

When both user and system configurations exist:
- **User config takes precedence** over system config
- Use `-c` to explicitly select a different configuration
- The `config validate` command shows which file is being used

```bash
# See which config file is active
btrfs-backup-ng config validate
# Output: Validating: /home/user/.config/btrfs-backup-ng/config.toml

# Force use of system config
sudo btrfs-backup-ng -c /etc/btrfs-backup-ng/config.toml run
```

### Configuration Commands

#### Interactive Configuration Wizard

The easiest way to create a new configuration is the interactive wizard:

```bash
# Run the wizard
btrfs-backup-ng config init --interactive

# Run the wizard and save directly to a file
btrfs-backup-ng config init -i -o ~/.config/btrfs-backup-ng/config.toml
```

The wizard guides you through:
- **Global settings**: Snapshot directory, timestamp format, incremental mode
- **Parallelism**: Max concurrent volumes and targets
- **Retention policy**: How many hourly, daily, weekly, monthly, yearly snapshots to keep
- **Notifications**: Email (SMTP) and webhook settings
- **Volumes**: Which directories to back up
- **Targets**: Where to send backups (local paths or SSH URLs)

The wizard automatically suggests appropriate options:
- Prompts for `require_mount` when targeting `/mnt/` paths (external drive safety)
- Prompts for `ssh_sudo` when targeting SSH URLs

**Saving over an existing configuration keeps what the wizard does not ask
about.** Volumes are matched by path and targets by path within their volume;
every option the wizard has no prompt for -- a target's `ssh_key`, `ssh_port`,
`ssh_host_key_policy`, `optional`, `compress`, `rate_limit`, its own
`retention`, a volume's `source_retention`, `[global]` settings such as
`quiet` or `transfer_timeout` -- is carried into the new file. Your answers
win for everything the wizard does ask, including an option you answered by
leaving it out (a blank log file stays blank). Before the "Overwrite?"
question, the wizard lists what it kept and what it will remove: a volume or
target the new configuration no longer has, with its options. Comments in the
old file are not kept.

Press Ctrl+C at any time to cancel.

#### Generate Example Configuration

For manual editing, generate an example configuration with comments:

```bash
# Output to stdout
btrfs-backup-ng config init

# Save to file
btrfs-backup-ng config init -o config.toml

# -o refuses to replace a file that already exists. Pass --force to overwrite.
btrfs-backup-ng config init -o config.toml --force
```

#### Validate Configuration

Check your configuration for errors before running backups:

```bash
btrfs-backup-ng config validate

# Validate a specific file
btrfs-backup-ng -c /path/to/config.toml config validate
```

#### Import btrbk Configuration

Migrate from btrbk by importing your existing configuration:

```bash
# Convert and output to stdout
btrfs-backup-ng config import /etc/btrbk/btrbk.conf

# Convert and save to file
btrfs-backup-ng config import /etc/btrbk/btrbk.conf -o config.toml

# -o refuses to replace a file that already exists. Pass --force to overwrite.
btrfs-backup-ng config import /etc/btrbk/btrbk.conf -o config.toml --force
```

The conversion is checked before anything is written: if the generated
configuration cannot be loaded back, it is printed to stdout and nothing is
saved, rather than reporting a successful write of a file that does not work.

See [Migrating from btrbk](#migrating-from-btrbk) for more details.

### Recommended Setup for Automated Backups

For production servers with systemd timers:

```bash
# 1. Create system-wide configuration (interactive wizard)
sudo mkdir -p /etc/btrfs-backup-ng
sudo btrfs-backup-ng config init -i -o /etc/btrfs-backup-ng/config.toml
sudo chmod 600 /etc/btrfs-backup-ng/config.toml

# Or generate example and edit manually:
# btrfs-backup-ng config init | sudo tee /etc/btrfs-backup-ng/config.toml
# sudo chmod 600 /etc/btrfs-backup-ng/config.toml

# 2. Edit configuration (if not using interactive wizard)
sudo $EDITOR /etc/btrfs-backup-ng/config.toml

# 3. Validate configuration
sudo btrfs-backup-ng config validate

# 4. Test manually first
sudo btrfs-backup-ng run --dry-run
sudo btrfs-backup-ng run

# 5. Install and enable systemd timer
sudo btrfs-backup-ng install --timer=hourly
sudo systemctl daemon-reload
sudo systemctl enable --now btrfs-backup-ng.timer

# 6. Verify timer is active
systemctl list-timers btrfs-backup-ng.timer
```

## Migrating from btrbk

btrfs-backup-ng provides comprehensive migration support from btrbk, including configuration import with proper timestamp format handling and systemd timer migration.

### Quick Migration

```bash
# 1. Import your btrbk configuration
btrfs-backup-ng config import /etc/btrbk/btrbk.conf -o ~/.config/btrfs-backup-ng/config.toml

# 2. Review the generated config
cat ~/.config/btrfs-backup-ng/config.toml

# 3. Migrate systemd timers (disable btrbk, optionally enable btrfs-backup-ng)
sudo btrfs-backup-ng config migrate-systemd --dry-run  # Preview changes
sudo btrfs-backup-ng config migrate-systemd            # Apply changes

# 4. Test the new configuration
sudo btrfs-backup-ng run --dry-run
```

### Configuration Import

The importer handles btrbk's configuration syntax and converts it to TOML:

```bash
btrfs-backup-ng config import /etc/btrbk/btrbk.conf -o config.toml
```

The importer will:
- Convert btrbk's custom syntax to TOML
- **Map timestamp formats correctly** (`short` → `%Y%m%d`, `long` → `%Y%m%dT%H%M`, `long-iso` → `%Y%m%dT%H%M%S%z`)
- Translate retention policies
- Convert SSH targets (including `backend btrfs-progs-sudo` → `ssh_sudo = true`)
- Warn about common btrbk pitfalls
- Suggest improvements

### Systemd Timer Migration

If you're using btrbk's systemd timer for scheduled backups, migrate to btrfs-backup-ng's timer:

```bash
# Check current systemd status
btrfs-backup-ng config migrate-systemd --dry-run

# Output shows:
#   btrbk.timer (enabled) - will be disabled
#   btrfs-backup-ng.timer - will be enabled (if installed)

# Apply the migration
sudo btrfs-backup-ng config migrate-systemd
```

This command:
- Stops and disables btrbk.timer
- Enables btrfs-backup-ng.timer (if installed)
- Prevents both tools from running simultaneously

If btrfs-backup-ng's timer isn't installed yet:
```bash
# Install the systemd timer first
sudo btrfs-backup-ng install --timer=hourly

# Then migrate
sudo btrfs-backup-ng config migrate-systemd
```

### Interactive Wizard Migration

The detection wizard also offers btrbk migration when a btrbk config is found:

```bash
sudo btrfs-backup-ng config detect --wizard
```

The wizard will:
1. Detect existing btrbk configuration
2. Offer to import it (or start fresh)
3. Display imported volumes in a table for review
4. Allow customization before saving
5. Offer to migrate systemd timers after saving

### Seamless Transition

For a seamless transition that continues using btrbk's existing snapshots:

1. **Import with matching timestamp format**: The importer preserves btrbk's timestamp format so existing snapshots are recognized
2. **Keep the same snapshot directory**: By default, btrbk and btrfs-backup-ng both use `.snapshots`
3. **Incremental transfers continue**: Existing snapshots serve as parents for new transfers

```toml
# Imported config preserves btrbk's timestamp format
[global]
timestamp_format = "%Y%m%dT%H%M"  # Matches btrbk's "long" format
snapshot_dir = ".snapshots"       # Same as btrbk default
```

### Key Differences from btrbk

| Feature | btrbk | btrfs-backup-ng |
|---------|-------|-----------------|
| Config format | Custom syntax | TOML (standard) |
| Config validation | Runtime errors | Pre-flight validation |
| Indentation | Ignored (confusing) | TOML is explicit |
| Timestamp formats | short/long/long-iso | strftime patterns |
| Language | Perl | Python |
| CLI output | Plain text | Rich formatting |
| SSH handling | External ssh | External OpenSSH, with ControlMaster multiplexing and host-key verification |
| Systemd integration | Manual setup | Built-in install/migrate |

For detailed migration information, see [docs/MIGRATING-FROM-BTRBK.md](docs/MIGRATING-FROM-BTRBK.md).

## SSH Remote Backup Setup

This section provides a complete guide for setting up passwordless SSH backups to a remote server. For fully automated backups, you need:

1. SSH key authentication (no password prompts)
2. Passwordless sudo on the remote for btrfs commands
3. A btrfs filesystem on the remote to receive backups

### Step 1: Create a Dedicated Backup User (Remote Server)

On the **remote backup server**, create a dedicated user for backups:

```bash
# Create backup user with no password (key-only auth)
sudo useradd -m -s /bin/bash backup

# Create the backup directory on a btrfs filesystem
sudo mkdir -p /mnt/backups
sudo chown backup:backup /mnt/backups

# Verify the backup location is on a btrfs filesystem
df -T /mnt/backups | grep btrfs || echo "WARNING: Not a btrfs filesystem!"
```

### Step 2: Configure Passwordless Sudo (Remote Server)

btrfs send/receive requires root privileges. On the **remote server**, configure sudo:

Create a dedicated sudoers file in `/etc/sudoers.d/` (preferred over editing `/etc/sudoers` directly):

```bash
# Create sudoers drop-in file for backup user
sudo visudo -f /etc/sudoers.d/btrfs-backup
```

Add one of these configurations:

```sudoers
backup ALL=(ALL) NOPASSWD: /usr/bin/btrfs
```

This grants `btrfs` and nothing else, which is all btrfs-backup-ng asks for: every
privileged operation it performs on the destination is a `btrfs` subcommand.

Restricting further by subcommand is not worth doing. A rule like
`NOPASSWD: /usr/bin/btrfs subvolume *` still permits
`btrfs subvolume delete` on any path on the system, so it buys little, and sudo's
wildcards do not stop at argument boundaries. It also breaks the capability check
below, since `btrfs --version` matches no such rule. Scope the access with the
destination path and its permissions instead of with sudoers patterns.

Do **not** add `mv`, `rm`, `mkdir` or `sh` to this file. Any of them as root is
equivalent to full root, and btrfs-backup-ng does not need them: it performs the
destination's directory work as the connecting user (see the next step).

This grant is enough for `compress` on an `ssh://` target. The remote runs
`<decompressor> | sudo -n btrfs receive ...`, so the decompressor runs as the
connecting user and only `btrfs` is elevated. A compressed restore from that
target is the mirror image, `sudo -n btrfs send ... | <compressor>`, under the
same grant.

The one exception is a remote whose sudo requires a **password**. There the
remote command becomes `sudo -S sh -c '<decompressor> | btrfs receive ...'`,
because `sudo -S` reads the password from its own stdin and the pipeline has to
sit inside it -- which needs sudo rights to `sh`, not just to `btrfs`. That is
already the case for such a setup (a password-based rule is normally
`ALL=(ALL) ALL`), but it is worth knowing that this path elevates a shell where
the passwordless path elevates one binary. Prefer the passwordless `btrfs` grant
above.

**Important:** Set correct permissions on the sudoers file (required by most distros):

```bash
sudo chmod 440 /etc/sudoers.d/btrfs-backup
```

Verify sudo works without password:

```bash
# Test on remote server (as backup user)
sudo -n btrfs --version
# Should print version without prompting for password
```

#### Sudo for `raw+ssh://` targets works differently

The rule above grants `btrfs` only, which is exactly what an `ssh://` target
needs: the remote runs `btrfs receive`, and nothing else requires privilege.

A `raw+ssh://` target is different. It stores send streams as **ordinary files**,
so no `btrfs` command ever runs on the remote — the work is `mkdir`, `find`,
`cat`, `stat`, `mv` and `rm`. `ssh_sudo` on a raw target therefore asks sudo for
the *file* utilities, and the btrfs-only policy above authorizes none of them.
The verification step above still passes, so the mismatch only shows up when a
backup runs.

Both setups below are fully supported. Option A is recommended because it grants
strictly less privilege, but Option B is a first-class configuration.

**Option A — own the destination (recommended).** Step 1 already did the useful
part:

```bash
sudo chown -R backup:backup /mnt/backups
```

With the destination owned by the SSH user, leave `ssh_sudo` unset (the default).
Every operation is an ordinary file operation, backups are readable by that same
user forever, and no sudo rights are needed on the remote at all.

**Option B — elevate with `ssh_sudo`.** Use this when the destination is
root-owned and cannot be chowned, or when policy requires the files be root's.
Note that most remote steps are multi-command, so they run as
`sudo -n sh -c '...'` rather than as a single named utility — listing individual
utilities in sudoers does **not** authorize them. The policy that covers every
operation is:

```sudoers
backup ALL=(ALL) NOPASSWD: ALL
```

Two consequences worth knowing before choosing it. That grant is effectively
unrestricted root, so unlike `ssh://` there is no meaningful least-privilege
policy available. And a raw+ssh backup **written** with `ssh_sudo` is root-owned,
so every later list, verify, restore and prune against that target needs
`ssh_sudo` as well — the choice is sticky.

Either way the failure mode is legible: `sudo -n` is used so a missing right
fails immediately with the reason, instead of hanging on a password prompt that
no one can answer. (`ssh -t` does not help — with a pipe on stdin ssh declines to
allocate the terminal, and `ssh -tt` corrupts the binary stream outright.) A
refused sudo is reported as an error, never as an empty backup target.

### Step 2b: Grant the Backup User Access to the Destination (snapper sources only)

Skip this unless you are backing up a **snapper** source to a btrfs target.

Snapper backups reproduce snapper's numbered layout on the destination
(`.snapshots/<number>/snapshot`). Maintaining that layout means creating, renaming
and removing plain directories. btrfs-backup-ng does that work as the connecting
user rather than as root, so that the sudoers rule above can stay limited to
`btrfs`. The backup user therefore needs write access to the destination's
`.snapshots` directory.

If the destination belongs to the backup user already, there is nothing to do. If
it is root-owned, grant access with an ACL rather than changing its ownership:

```bash
# On the remote server, once, as root
sudo setfacl -m u:backup:rwx -m d:u:backup:rwx /mnt/backups/.snapshots
```

The `d:` entry is the default ACL, so directories created later inherit the grant.
This is the same mechanism snapper uses for its own `ALLOW_USERS` setting, and it
leaves ownership untouched.

Without it, btrfs-backup-ng falls back to running its slot operations under
`sudo sh`, which the sudoers rule above deliberately does not permit. You will see
a log line naming the exact `setfacl` command for your destination.

### Step 3: Set Up SSH Key Authentication (Local Machine)

On your **local machine**, generate a dedicated SSH key for backups:

```bash
# Generate Ed25519 key (recommended)
ssh-keygen -t ed25519 -f ~/.ssh/btrfs-backup-key -C "btrfs-backup-ng"

# Or RSA if Ed25519 isn't supported
ssh-keygen -t rsa -b 4096 -f ~/.ssh/btrfs-backup-key -C "btrfs-backup-ng"
```

Copy the public key to the remote server:

```bash
# Copy key to remote backup user
ssh-copy-id -i ~/.ssh/btrfs-backup-key backup@remote-server

# Test the connection
ssh -i ~/.ssh/btrfs-backup-key backup@remote-server 'echo "SSH works!"'
```

### Step 4: Test Remote btrfs Access

Verify everything works end-to-end:

```bash
# Test SSH + sudo + btrfs (from local machine)
ssh -i ~/.ssh/btrfs-backup-key backup@remote-server 'sudo btrfs filesystem show /mnt/backups'
```

If this command succeeds without prompting for any passwords, you're ready.

### Step 5: Configure btrfs-backup-ng

Create your configuration file:

```toml
[global]
snapshot_dir = ".snapshots"
log_file = "/var/log/btrfs-backup-ng.log"
transaction_log = "/var/log/btrfs-backup-ng.jsonl"

[[volumes]]
path = "/home"
snapshot_prefix = "home"

[[volumes.targets]]
path = "ssh://backup@remote-server:/mnt/backups/home"
ssh_sudo = true                           # Required for btrfs receive
ssh_key = "~/.ssh/btrfs-backup-key"       # Path to private key
```

> **Host-key verification:** on first connection btrfs-backup-ng trusts and pins the server's
> SSH key (`accept-new`), then refuses to connect if that key later changes. Add
> `ssh_host_key_policy = "strict"` to require the host already be present in `known_hosts`.
> Under `sudo`, keys are checked against the *invoking* user's `~/.ssh/known_hosts`, so running
> `ssh-keyscan remote-server >> ~/.ssh/known_hosts` (as your normal user) before the first
> automated run avoids any first-contact prompt.

### Step 6: Running Backups with sudo Locally

btrfs operations on the local machine also require root. When running with `sudo`, you need to preserve your SSH agent:

```bash
# Method 1: Use sudo -E to preserve environment (including SSH_AUTH_SOCK)
sudo -E btrfs-backup-ng run

# Method 2: Explicitly specify the SSH key in config (works without agent)
# Just ensure ssh_key is set in your target configuration
sudo btrfs-backup-ng run
```

**Important:** When sudo changes to root, it normally loses access to your user's SSH agent. Options:

| Method | How | Best For |
|--------|-----|----------|
| `sudo -E` | Preserves SSH_AUTH_SOCK | Interactive use |
| `ssh_key` in config | Uses key file directly | Automated/systemd |
| Root's SSH key | Generate key for root user | Dedicated backup systems |

### Complete Working Example

**Local machine setup:**
```bash
# 1. Generate SSH key
ssh-keygen -t ed25519 -f ~/.ssh/btrfs-backup-key -N "" -C "btrfs-backup-ng"

# 2. Copy to remote
ssh-copy-id -i ~/.ssh/btrfs-backup-key backup@backupserver

# 3. Create config
sudo mkdir -p /etc/btrfs-backup-ng
sudo tee /etc/btrfs-backup-ng/config.toml << 'EOF'
[global]
snapshot_dir = ".snapshots"

[[volumes]]
path = "/home"

[[volumes.targets]]
path = "ssh://backup@backupserver:/mnt/backups/home"
ssh_sudo = true
ssh_key = "/home/myuser/.ssh/btrfs-backup-key"
EOF

# 4. Test
sudo btrfs-backup-ng run --dry-run
sudo btrfs-backup-ng run
```

**Remote server setup:**
```bash
# 1. Create backup user
sudo useradd -m backup

# 2. Configure passwordless sudo
echo 'backup ALL=(ALL) NOPASSWD: /usr/bin/btrfs' | sudo tee /etc/sudoers.d/btrfs-backup
sudo chmod 440 /etc/sudoers.d/btrfs-backup

# 3. Create backup directory (must be on btrfs)
sudo mkdir -p /mnt/backups/home
sudo chown backup:backup /mnt/backups/home
```

### SSH Troubleshooting

**"Permission denied" on SSH connect:**
```bash
# Check key permissions (must be 600)
chmod 600 ~/.ssh/btrfs-backup-key

# Test SSH manually with verbose output
ssh -vvv -i ~/.ssh/btrfs-backup-key backup@remote-server
```

**"sudo: a password is required":**
```bash
# On remote, check sudoers syntax
sudo visudo -c -f /etc/sudoers.d/btrfs-backup

# Test sudo as backup user
sudo -u backup sudo -n btrfs --version
```

**"ERROR: not a btrfs filesystem":**
```bash
# On remote, verify backup location is btrfs
df -T /mnt/backups
# Must show "btrfs" as filesystem type
```

**SSH works manually but fails in btrfs-backup-ng:**
```bash
# Check if running with sudo drops SSH agent
sudo env | grep SSH_AUTH_SOCK   # Should show your socket

# If empty, either use sudo -E or specify ssh_key in config
sudo -E btrfs-backup-ng run
```

### Password-Based Authentication (Not Recommended)

If you cannot set up passwordless authentication, btrfs-backup-ng supports password prompts:

```toml
[[volumes.targets]]
path = "ssh://backup@remote-server:/mnt/backups"
ssh_sudo = true
ssh_password_auth = true    # Enable SSH password prompts
```

**Non-interactive password LOGIN needs `sshpass`.** OpenSSH deliberately refuses to
read a password from anywhere but a terminal, so without it the only password
route is an interactive prompt. If you are scripting this, install it first:

```bash
sudo dnf install sshpass      # Fedora / RHEL
sudo apt install sshpass      # Debian / Ubuntu
```

Without `sshpass` and without a terminal, authentication fails with
"All SSH authentication methods failed" and a note naming this requirement.
Key-based login needs none of this and is the better answer where you can use it.

For sudo passwords on remote:
```bash
# Set via environment variable
export BTRFS_BACKUP_SUDO_PASSWORD="password"
btrfs-backup-ng run
```

`BTRFS_BACKUP_SUDO_PASSWORD` is read from the environment, which on Linux is
readable only by the owning user (`/proc/<pid>/environ` is 0400) -- unlike a
command line, which every user on the machine can read. It is still a secret in
a variable: prefer passwordless sudo for `/usr/bin/btrfs` on the remote where
you can, and see the sudoers guidance below.

Both halves are exercised on real hardware: a remote whose sudo genuinely
demands a password backs up AND restores, over ssh:// with and without stream
compression, through the shell-pipeline transfer strategy.
Restore in particular used to fail there -- the remote `btrfs send` was asked for
a password that nothing supplied -- so a destination could be written to and
never read back.

**Warning:** Password-based authentication is not suitable for automated/unattended backups.

## Permissions: Who Needs What, and Where

Every question of the form "why does it say permission denied" comes down to three
independent things: what runs **locally**, what runs **on the remote**, and who owns
the **destination**. They are separate, and getting one right does not fix another.

This section is written from measured behaviour, not from intent. Where a command
is shown, it is one that was run.

### The one distinction that surprises everyone

`--ssh-sudo` does **not** mean the same thing on `ssh://` and `raw+ssh://`.

| target | what runs on the remote | what `--ssh-sudo` elevates |
|---|---|---|
| `ssh://` | `btrfs receive`, `btrfs subvolume list`, plus `find`/`cat`/`test` for snapper layouts | **only `btrfs`** — `find`, `cat` and `test` are passed through unchanged |
| `raw+ssh://` | ordinary file tools: `mkdir`, `find`, `cat`, `stat`, `mv`, `rm`, `sh` | **every remote command** |

Consequences worth knowing before you debug:

- On `ssh://`, adding `--ssh-sudo` will **not** let you read a root-owned directory.
  The listing still runs as the connecting user. Grant that user access instead
  (see [Non-root setup](#running-as-a-non-root-user)).
- On `raw+ssh://`, `--ssh-sudo` does exactly what you expect — and a backup
  **written** with it is root-owned, so every later list, verify, restore and prune
  against that target needs it too. That choice is sticky.
- No `btrfs` command ever runs on a `raw+ssh://` remote. It is a plain file store.
  A sudoers rule granting `/usr/bin/btrfs` authorises nothing it needs.

### Running as root

The simplest setup, and the one to reach for if you are not sure.

```bash
# Local: run under sudo. btrfs snapshot/send need root.
sudo btrfs-backup-ng run

# Remote: the connecting user needs passwordless sudo for btrfs
#   on the REMOTE, in /etc/sudoers.d/btrfs-backup-ng:
backup ALL=(ALL) NOPASSWD: /usr/bin/btrfs
```

That rule is correct for `ssh://` targets and is all they need. It is **not**
sufficient for `raw+ssh://` with `ssh_sudo` — see the table above.

### Running as a non-root user

Possible, and worth it: it keeps root out of the loop on both machines. It needs
three separate grants, and missing any one of them produces a different error.

#### 1. Local btrfs operations

`btrfs subvolume snapshot` and `btrfs send` need root even for your own subvolumes.

```bash
# On the SOURCE machine, /etc/sudoers.d/btrfs-backup-ng:
youruser ALL=(ALL) NOPASSWD: /usr/bin/btrfs
```

```bash
sudo chmod 0440 /etc/sudoers.d/btrfs-backup-ng
```

> A sudoers file with the wrong mode is ignored, and `visudo -c` reports
> `bad permissions, should be mode 0440`. Check it if passwordless sudo silently
> stops working.

#### 2. Snapper access (snapper sources only)

btrfs-backup-ng reads the snapper config **file** directly *and* calls the
`snapper` CLI. Those are two different permissions.

```bash
# Let your user drive snapper over D-Bus, and let snapper maintain the ACL
sudo snapper -c <config> set-config ALLOW_USERS="youruser" SYNC_ACL=yes

# Let btrfs-backup-ng read the config file itself
sudo chmod 0644 /etc/snapper/configs/<config>
```

| missing grant | what you see |
|---|---|
| config file unreadable | `Failed to parse snapper config <name>: [Errno 13] Permission denied`, then `Snapper config not found` — the config exists, it just cannot be read |
| `ALLOW_USERS` not set | `snapper -c <config> list` prints `No permissions.` and no snapshots are found |

#### 3. Destination access

The backup user must be able to write the destination. How you grant that depends
on whether **snapper** owns the directory:

| directory | owner | how to grant access |
|---|---|---|
| **source** `.snapshots` (snapper-managed) | must stay `root:root` | `ALLOW_USERS` + `SYNC_ACL=yes`; snapper maintains the ACL itself |
| **destination** `.snapshots` (btrfs-backup-ng-managed) | may be the SSH user | `chown -R user:user /mnt/backups`, or `setfacl -m u:user:rwx -m d:u:user:rwx` |

Chowning a **source** `.snapshots` does not work and snapper will tell you so:

```
IO Error (.snapshots must have owner root).
```

Snapper requires ownership of the directory it manages; `SYNC_ACL` is how it hands
your user access. A manual `chown` there is also undone the next time snapper
touches the directory.

### SSH authentication

Use keys. btrfs-backup-ng runs non-interactively, and a password prompt has nowhere
to appear.

```bash
ssh-keygen -t ed25519 -f ~/.ssh/id_ed25519_bbng -N ""
ssh-copy-id -i ~/.ssh/id_ed25519_bbng.pub backup@server
```

```toml
[[volumes.targets]]
path = "ssh://backup@server:/mnt/backups"
ssh_key = "/home/youruser/.ssh/id_ed25519_bbng"
```

`ssh -t` does not help: with a pipe on stdin, ssh declines to allocate a terminal
at all (`Pseudo-terminal will not be allocated because stdin is not a terminal`),
and `ssh -tt` corrupts the stream — a measured 4096-byte transfer arrived as
**zero bytes**. Elevation therefore uses `sudo -n`, which fails immediately and
legibly rather than hanging on a prompt nothing can answer.

#### Running under `sudo` with an ssh-agent key

`sudo` strips `SSH_AUTH_SOCK`, so an agent-held key becomes invisible and the
connection fails with `Permission denied (publickey)`. Either point at the key file
explicitly, or preserve the socket:

```bash
sudo --preserve-env=SSH_AUTH_SOCK btrfs-backup-ng run
```

Or avoid the agent entirely by naming the key in the config, which is what `run`
reads (it takes no `--ssh-*` flags of its own):

```toml
[[volumes.targets]]
path = "ssh://backup@server:/mnt/backups"
ssh_key = "/home/youruser/.ssh/id_ed25519_bbng"
ssh_auth_sock = "/run/user/1000/keyring/ssh"   # optional, if you prefer the agent
```

### Error messages and what they actually mean

| message | cause | fix |
|---|---|---|
| `sudo: a password is required` | passwordless sudo missing for the command being run — note `raw+ssh://` needs the FILE tools, not `btrfs` | add the right sudoers rule, or own the destination and drop `ssh_sudo` |
| `ERROR: can't perform the search: Operation not permitted` | `btrfs subvolume list` on the remote without root | enable `ssh_sudo` (with `NOPASSWD: /usr/bin/btrfs`) |
| `Snapper config not found` after a `Permission denied` warning | the snapper config file is `0640 root:root` | `chmod 0644 /etc/snapper/configs/<config>` |
| `No permissions.` from snapper | `ALLOW_USERS` not set for your user | `snapper -c <config> set-config ALLOW_USERS="user" SYNC_ACL=yes` |
| `IO Error (.snapshots must have owner root)` | a source `.snapshots` was chowned away from root | `chown root:root` it and use `SYNC_ACL=yes` |
| `this is NOT an empty target` | a listing failed and was refused rather than reported as "no backups" | read the rest of the message; it names the path and the underlying error |

That last one is deliberate. A location that cannot be read is never reported as a
location with no backups — during a restore, being told your backups do not exist
is the most dangerous possible thing to get wrong.


## Restoring from Backups

The `restore` command enables pulling snapshots from backup storage back to local systems. This is essential for disaster recovery, migration, and backup verification.

### Basic Restore Operations

```bash
# List available snapshots at backup location
btrfs-backup-ng restore --list ssh://backup@server:/backups/home
btrfs-backup-ng restore --list /mnt/external-backup/home

# Restore latest snapshot
btrfs-backup-ng restore ssh://backup@server:/backups/home /mnt/restore

# Restore specific snapshot by name
btrfs-backup-ng restore ssh://backup@server:/backups/home /mnt/restore \
    --snapshot home-20260104-120000

# Restore snapshot before a specific date
btrfs-backup-ng restore ssh://backup@server:/backups/home /mnt/restore \
    --before "2026-01-01 12:00"

# Interactive selection (shows list, lets you pick)
btrfs-backup-ng restore ssh://backup@server:/backups/home /mnt/restore --interactive

# Restore ALL snapshots (full mirror)
btrfs-backup-ng restore ssh://backup@server:/backups/home /mnt/restore --all

# Dry run (show what would be restored)
btrfs-backup-ng restore --dry-run ssh://backup@server:/backups/home /mnt/restore
```

### How Restore Works

A restore is a transfer from the backup location to this machine, planned and
run by the same engine a backup uses. It brings the chain a snapshot depends on:

```
Backup has: [snap-1, snap-2, snap-3, snap-4]
                ↓       ↓       ↓       ↓
            (full)  (incr)  (incr)  (incr)

You request: snap-4, onto an empty destination

Restore plan:
  [1/4] snap-1 (full)
  [2/4] snap-2 (incremental from snap-1)
  [3/4] snap-3 (incremental from snap-2)
  [4/4] snap-4 (incremental from snap-3)
```

`--dry-run` prints this same plan and stops; the run prints it and executes it.

The destination is an output location -- the place this command was asked to put something new -- so it is created if it does not exist (it must be on a btrfs filesystem). This is deliberate, and it is the opposite of what happens to a backup location, which must exist: see [Which paths must exist, and which are created](#which-paths-must-exist-and-which-are-created).

The restore command:
1. Selects the snapshot you asked for (the latest by default) and asks the backup
   location what it depends on: the older snapshots for a btrfs location, the
   parent recorded in the `.meta` sidecar for a `raw://` store
2. Skips whatever is already at the destination. "Already there" is decided by
   identity -- the copy's `received_uuid` against the backup's own -- never by
   name, so a copy is recognised however it was named and a same-name impostor
   is not
3. Sends the rest oldest first, each as an increment from the newest one the
   destination holds, or in full when it holds none
4. Checks every received copy, and removes a partial copy that a failed
   transfer of this run left behind

A request that is already satisfied succeeds with "Already at the destination,
so nothing to do", so a recovery script can be re-run safely.

Two situations are refused before anything is transferred:

- **The destination holds something else under a snapshot's name** -- a partial
  copy from an interrupted restore, a subvolume made by hand, a copy of a
  different snapshot, or a plain directory. The restore names the path and what
  it is, and transfers nothing. It never deletes it: inspect it, remove it (see
  [Clean Up Partial Restores](#clean-up-partial-restores)), or restore to a
  different path.
- **A `raw://` increment whose parent is no longer in the store.** A stored
  increment can only be received onto its parent, and there is no full stream to
  send instead.

### Restore Options

| Option | Description |
|--------|-------------|
| `-l, --list` | List available snapshots at backup location |
| `-s, --snapshot NAME` | Restore specific snapshot by name |
| `--before DATETIME` | Restore snapshot closest to this time (YYYY-MM-DD [HH:MM:SS]) |
| `-a, --all` | Restore all snapshots (full mirror) |
| `-i, --interactive` | Interactive snapshot selection |
| `--dry-run` | Show what would be restored without making changes |
| `--no-incremental` | Send every snapshot in full (no `-p`). The chain a snapshot depends on is still brought |
| `--overwrite` | **Not supported.** Reports that existing snapshots were left in place and continues; nothing at the destination is deleted. Remove a snapshot yourself to replace it |
| `--in-place` | With `--volume`: replace the volume by the restored snapshot. The replaced volume is kept (Strategy 4 below). Needs root |
| `--undo` | With `--in-place`: take the last in-place restore of the volume back, from wherever it got to |
| `--resume` | With `--in-place`: finish an in-place restore that was interrupted |
| `--no-space-check` | With `--in-place`: go on when the space the restore needs is not there or cannot be measured |
| `--yes-i-know-what-i-am-doing` | Confirm dangerous operations; `--in-place` does not ask for it |
| `--prefix PREFIX` | Snapshot prefix filter (include trailing hyphen, e.g., `home-`) |
| `--ssh-sudo` | Use sudo on remote for btrfs commands |
| `--ssh-key FILE` | SSH private key file for authentication |
| `--compress METHOD` | Compress the transfer from an `ssh://` backup location: the remote compresses its `btrfs send` and this host decompresses before `btrfs receive`. Any method `run --compress` accepts (zstd, gzip, lz4, xz, ...). Other sources ignore it: a local source has no wire, and a `raw://` or `raw+ssh://` stream is sent exactly as it was stored |
| `--rate-limit RATE` | Bandwidth limit (e.g., '10M', '1G') |
| `--no-fs-checks` | Skip btrfs subvolume verification (needed for backup directories) |
| `--progress` | Show progress bars (default in terminal) |
| `--no-progress` | Disable progress bars |
| `--status` | Show locks and incomplete restores at backup location. Every location type records its pins on the location itself -- local, `ssh://`, `raw://` and `raw+ssh://` -- so this sees other processes and other machines. A location holding snapper backups (numbered `.snapshots/<n>` slots, or raw streams with `.snapper-meta.json` sidecars) lists those backups too, each with the pins a snapper restore holds on it |
| `--unlock [ID]` | Unlock stuck restore sessions ('all' or specific session ID) |
| `--skip-remote-lock` | Proceed even if a pin cannot be recorded on the location, wherever its lock store lives (a remote target's lock directory or a local location's lock file). Only safe when nothing else can prune this location during the run. Not needed for a medium mounted read-only: nothing can delete from it, so the restore goes on without the pin and says so |
| `--cleanup` | Remove what an interrupted restore left at the destination: only a subvolume this tool's own run marker names that holds no received copy. Everything else is reported and left |

**Config-driven restore options:**

| Option | Description |
|--------|-------------|
| `-c, --config FILE` | Path to configuration file |
| `--volume PATH` | Restore backups for volume defined in config (e.g., `/home`) |
| `--target INDEX` | Target index to restore from (0-based, default: first target) |
| `--to PATH` | Destination path for config-driven restore |
| `--list-volumes` | List volumes and their backup targets from config |

### Config-Driven Restore

Instead of specifying full paths, you can use your configuration file to restore from configured backup targets:

```bash
# List all configured volumes and their backup targets
btrfs-backup-ng restore --list-volumes

# List available snapshots for a configured volume
btrfs-backup-ng restore --volume /home --list

# Restore from configured backup target
btrfs-backup-ng restore --volume /home --to /mnt/restore

# Restore from second target (index 1)
btrfs-backup-ng restore --volume /home --target 1 --to /mnt/restore

# Interactive restore from config
btrfs-backup-ng restore --volume /home --to /mnt/restore --interactive
```

This is especially useful when you have complex SSH paths or multiple backup targets - the config file stores all the details.

### Restore from Local Backup

```bash
# External drive backup
btrfs-backup-ng restore /mnt/external-backup/home /mnt/restore

# With specific snapshot
btrfs-backup-ng restore /mnt/external-backup/home /mnt/restore \
    --snapshot home-20260104-120000
```

### Restore from Remote Backup

```bash
# SSH backup server
btrfs-backup-ng restore ssh://backup@server:/backups/home /mnt/restore \
    --ssh-sudo \
    --ssh-key ~/.ssh/backup_key

# With compression for slow links
btrfs-backup-ng restore ssh://backup@server:/backups/home /mnt/restore \
    --compress=zstd --rate-limit=10M
```

### Disaster Recovery Walkthrough

Complete example of recovering a system from backup:

```bash
# 1. Boot from live USB/recovery environment

# 2. Mount your btrfs filesystem
mount /dev/sda2 /mnt/newroot

# 3. Create restore target directory
mkdir -p /mnt/newroot/restored-home

# 4. List available backups
btrfs-backup-ng restore --list ssh://backup@server:/backups/home

# 5. Restore the latest snapshot
btrfs-backup-ng restore ssh://backup@server:/backups/home /mnt/newroot/restored-home \
    --ssh-sudo

# 6. (Optional) Restore to specific point in time
btrfs-backup-ng restore ssh://backup@server:/backups/home /mnt/newroot/restored-home \
    --before "2026-01-01" --ssh-sudo

# 7. Verify the restore
ls -la /mnt/newroot/restored-home/

# 8. Rename/move the restored snapshot to final location
# (depends on your specific setup)
```

### Restore Strategies: Choosing the Right Approach

There are several ways to restore data from backups, each with different trade-offs. Choose the approach that best fits your situation and comfort level.

#### Strategy 1: Restore to Temporary Location (Recommended)

**Best for:** Most recovery scenarios, file recovery, verification before committing

This is the safest approach - restore to a separate location, verify the contents, then manually move or copy what you need.

```bash
# 1. Create a temporary restore directory (must be on btrfs)
sudo mkdir -p /mnt/btrfs-restore

# 2. Restore the snapshot you want
sudo btrfs-backup-ng restore /mnt/backup/home /mnt/btrfs-restore \
    --snapshot home-20260104-120000 \
    --prefix "home-" \
    --no-fs-checks

# 3. Verify the restored snapshot contains what you expect
ls -la /mnt/btrfs-restore/home-20260104-120000/
diff -r /mnt/btrfs-restore/home-20260104-120000/Documents ~/Documents

# 4a. Copy specific files you need (safest)
cp -a /mnt/btrfs-restore/home-20260104-120000/Documents/important.doc ~/Documents/

# 4b. Or replace entire directory (after backing up current)
mv ~/Documents ~/Documents.old
cp -a /mnt/btrfs-restore/home-20260104-120000/Documents ~/Documents

# 5. Clean up when done
sudo btrfs subvolume delete /mnt/btrfs-restore/home-20260104-120000
```

**Pros:**
- Completely safe - original data untouched until you're ready
- Can inspect and verify before committing
- Can selectively restore individual files or directories
- Easy to abort if something is wrong

**Cons:**
- Requires extra disk space for temporary restore
- More manual steps involved
- Slower for full system recovery

#### Strategy 2: Restore and Rename with Btrfs Snapshots

**Best for:** Full replacement of a subvolume while keeping a safety net

The backup is received next to the live subvolume, checked, and swapped in by
renaming. The old subvolume is kept, so rollback is the same rename in reverse.
The renames are done through a mount of the top of the filesystem, because a
mount point such as `/home` cannot itself be renamed.

This works for any subvolume except the running root, which can only be
replaced from a rescue system. Run steps 5 to 8 from a root console with
nobody logged in to `/home`.

```bash
# 1. Find the device and the subvolume behind /home. The commands below assume
#    /dev/sdXN and a subvolume named "home"; substitute what this prints.
findmnt -nvo SOURCE,FSROOT /home

# 2. List the subvolumes nested inside /home. A backup does not contain them
#    (see "Nested subvolumes" below).
sudo btrfs subvolume list -o /home

# 3. Mount the top of the filesystem, restore next to the live subvolume, and
#    check the result. /home stays in use.
sudo mkdir -p /mnt/top
sudo mount -o subvolid=5 /dev/sdXN /mnt/top
sudo mkdir /mnt/top/restore
sudo btrfs-backup-ng restore /mnt/backup/home /mnt/top/restore \
    --snapshot home-20260104-120000 \
    --prefix "home-"
ls -la /mnt/top/restore/home-20260104-120000/

# 4. A received snapshot is read-only. Take a writable snapshot of it.
sudo btrfs subvolume snapshot /mnt/top/restore/home-20260104-120000 /mnt/top/home.new

# 5. Unmount /home and anything mounted below it. If this reports "target is
#    busy", stop here: run "sudo mount -a", close what is using /home, retry.
sudo umount -R /home

# 6. Swap. Nothing is deleted.
sudo mv -T /mnt/top/home /mnt/top/home.old
sudo mv -T /mnt/top/home.new /mnt/top/home

# 7. Move across each nested subvolume that step 2 listed and that is still
#    needed, for example:
#    sudo mv -T /mnt/top/home.old/.snapshots /mnt/top/home/.snapshots

# 8. Mount the replacement, and everything below it.
sudo mount -a
```

To roll back:

```bash
sudo umount -R /home
# Move back each nested subvolume that step 7 moved, for example:
#    sudo mv -T /mnt/top/home/.snapshots /mnt/top/home.old/.snapshots
sudo mv -T /mnt/top/home /mnt/top/home.failed
sudo mv -T /mnt/top/home.old /mnt/top/home
sudo mount -a
```

Once the replacement has proved good, delete the old subvolume (any subvolume
still nested inside it has to be deleted first):

```bash
sudo btrfs subvolume delete /mnt/top/home.old
sudo umount /mnt/top
```

**Nested subvolumes:** a snapshot stops at a subvolume boundary, so nothing
below a nested subvolume is in the backup, and after the swap it is still
inside `home.old`. If `/etc/fstab` mounts one of them by path, such as
`subvol=home/.snapshots`, it has to be moved in step 7 or that mount fails,
which can stop the next boot. Create its parent directory first if the backup
does not have it. A read-only snapshot cannot be moved this way. Snapshots
kept in a plain directory inside the volume, which is where btrfs-backup-ng
puts them by default, therefore stay in `home.old` and go when it is deleted.

**`subvolid=` in `/etc/fstab`:** an entry that mounts `/home` by `subvolid=`
still names the old subvolume after the swap. Change it to `subvol=` before
step 8.

**Pros:**
- Full replacement with a rollback that is two renames
- The backup is received and checked while `/home` is still in use
- The old subvolume is kept until it is deleted deliberately

**Cons:**
- `/home` has to be unmounted for the swap
- Nested subvolumes have to be moved by hand
- Needs room for the restored copy beside the live data

#### Strategy 3: Manual Btrfs Send/Receive

**Best for:** Advanced users, scripted recovery, maximum control

Use raw btrfs commands for complete control over the restore process.

```bash
# 1. From local backup drive
sudo btrfs send /mnt/backup/home/home-20260104-120000 | sudo btrfs receive /mnt/restore/

# 2. From remote backup via SSH
ssh backup@server "sudo btrfs send /backups/home/home-20260104-120000" | \
    sudo btrfs receive /mnt/restore/

# 3. With compression for slow networks
ssh backup@server "sudo btrfs send /backups/home/home-20260104-120000 | zstd" | \
    zstd -d | sudo btrfs receive /mnt/restore/

# 4. Incremental restore (if you have the parent locally)
ssh backup@server "sudo btrfs send -p /backups/home/home-20260103-120000 \
    /backups/home/home-20260104-120000" | sudo btrfs receive /mnt/restore/
```

**Pros:**
- Maximum flexibility and control
- Can be easily scripted
- Works in minimal recovery environments
- No dependency on btrfs-backup-ng being installed

**Cons:**
- Must manually handle incremental parent chains
- No progress display or error recovery
- Easy to make mistakes with complex commands
- Must manually manage snapshot prefixes and naming

#### Strategy 4: In-Place Restore

**Best for:** Replacing a whole volume, such as `/home`, with one command and a way back

```bash
# What would be done, without doing it
sudo btrfs-backup-ng restore --volume /home --in-place --snapshot home-20260104-120000 --dry-run

# Replace /home by that snapshot (the newest one when none is named)
sudo btrfs-backup-ng restore --volume /home --in-place --snapshot home-20260104-120000

# Go back to the volume as it was
sudo btrfs-backup-ng restore --volume /home --in-place --undo
```

Run it from a directory outside the volume, with nobody logged in whose files are in it.

**What it does**

1. Restores the snapshot into the volume's snapshot directory, unless it is still there, and checks that the copy is read-only and carries the identity the backup records for it. From a btrfs backup only that snapshot is brought; a raw backup's stream also needs the streams it was made against.
2. Makes a writable snapshot of that copy.
3. Unmounts the volume everywhere it is mounted.
4. Exchanges the volume and the writable snapshot in one step, so the volume's name always stands for one of the two.
5. Mounts it again, with the options each mount had.

Nothing is deleted. The volume that was replaced is kept, complete, in `DIR/.btrfs-backup-ng.replaced/`, where `DIR` is `snapshot_dir`; the command prints its path and the `btrfs subvolume delete` that frees its space. The next backup is an increment on the snapshot the volume now comes from.

**What it needs**

- Root, and `--volume`: the volume, its snapshot directory and its backups are read from the configuration. A backup location and a destination on the command line cannot be replaced in place.
- The snapshots outside the volume: an absolute `snapshot_dir` on the same filesystem, with `snapshot_dir_subvolume` set. [`migrate-history`](#keeping-snapshots-outside-the-volume) moves them there and prints both settings. Snapshots inside the volume would be replaced with it.
- Room for the restored snapshot. A filesystem that fills up during the restore also fails what is being written to the volume, so a restore whose size does not fit, or cannot be measured, is refused before anything is transferred. `--no-space-check` goes on regardless.

**What it refuses, changing nothing**

- The running root, or a subvolume the running system is inside. It can only be replaced from a rescue system. btrfs-backup-ng does not touch the bootloader.
- A volume something has open: a process with a working directory, an open or mapped file, or its program in it. They are listed by process. What is open would go on working in the replaced volume.
- Subvolumes inside the volume, which a snapshot does not contain; other filesystems mounted inside it; a directory of it mounted by itself.
- A mount point that systemd mounts on access (an automount unit). Once unmounted it is mounted again by whoever looks at it, and would then show the replaced volume. The refusal names the unit; stop it for the time of the restore.
- An `/etc/fstab` entry that mounts the volume by `subvolid=`, which after the restore is the number of the replaced one. Name it by `subvol=`. The same goes for a mount unit written by hand, which is not looked at.
- A volume that is the default subvolume of its filesystem (`btrfs subvolume get-default`): a mount that names no subvolume gets the default by its number.
- A volume that is still mounted somewhere after it was unmounted for the system: in a container, or in a service with mounts of its own that do not follow the system's. The process is named, and the volume is mounted again as it was.
- A snapper volume, which has snapper's own rollback.

**When it is interrupted**

Both subvolumes are whole at every moment, whether it was killed, interrupted with Ctrl-C, or a step failed. A restore that was stopped is not started over: `--in-place --resume` finishes it, and `--in-place --undo` takes it back, also when the volume was left unmounted. One that was stopped before it got to the volume has only its preparations removed, by either. Neither does anything if the two subvolumes are not where the interrupted run left them.

**A volume that is not mounted by itself**

A volume that is only reached inside the mount of the subvolume above it cannot be unmounted, so nothing refuses a file that is opened in the instant of the exchange: it stays with the replaced volume. What has the volume open before that is found and refused as above.

**Other runs at the same time**

An in-place restore, `--resume` and `--undo` hold the lock that `run` and `migrate-history` take, so neither of those overlaps with it. `snapshot`, `prune` and `transfer` do not take that lock. Do not run them for the volume, by hand or from a timer, while it is being replaced, finished or taken back: a snapshot taken in that moment is of whichever volume is there, and a prune or a transfer works on a history the restore is reading.

**After a restore that was killed**

A restore from an `ssh://` target that was killed outright leaves its ssh connection behind for up to a minute, with the volume still mounted where that connection runs. `--resume` and `--undo` refuse for as long, naming the ssh process; end it, or wait until it is gone.

**Exported volumes**

A volume exported over NFS is not held open by its clients in any way the system shows. Stop the export for the time of the restore; clients otherwise go on in the replaced volume.

**Pros:**
- One command, with every check before anything is transferred
- The copy is verified before the volume is touched
- The replaced volume is kept, and `--undo` puts it back

**Cons:**
- The volume has to be free: unmounted for a moment, nothing open in it
- The snapshots have to be outside the volume first
- Needs room for the restored copy beside the live data

#### Strategy Comparison

| Strategy | Safety | Speed | Disk Space | Complexity | Best For |
|----------|--------|-------|------------|------------|----------|
| Temporary location | Highest | Slow | Requires extra | Low | File recovery, verification |
| Rename with snapshots | High | Medium | Requires extra | Medium | Full replacement with rollback |
| Manual btrfs commands | Medium | Fast | Minimal | High | Advanced users, scripting |
| In-place restore | High | Medium | Requires extra | Low | Replacing a whole volume, with undo |

#### Recommendations by Scenario

**"I accidentally deleted some files":**
→ Use Strategy 1 (temporary location), copy just the files you need

**"My system is corrupted, I need to restore /home":**
→ Use Strategy 4 (in-place restore), or Strategy 2 to do the same by hand

**"I'm setting up a new machine from backups":**
→ Use Strategy 1 or the restore command directly - there's nothing to lose

**"I'm writing an automated disaster recovery script":**
→ Use Strategy 3 (manual commands), or Strategy 4 where btrfs-backup-ng is installed

**"I'm in a minimal recovery environment without btrfs-backup-ng":**
→ Use Strategy 3 (manual btrfs send/receive)

### Collision Handling

By default, snapshots that already exist locally are skipped:

```bash
# Skip existing (default)
btrfs-backup-ng restore ssh://...:/backups/home /mnt/restore

# --overwrite is NOT supported: it reports and leaves existing snapshots alone.
# To replace one, remove it and restore again.
sudo btrfs subvolume delete /mnt/restore/home-20240101-120000
btrfs-backup-ng restore ssh://...:/backups/home /mnt/restore
```

### Recovery from Failed Restores

If a restore operation is interrupted or fails, use these recovery commands:

#### Check Status of Locks

```bash
# See what locks exist at the backup location
btrfs-backup-ng restore --status /mnt/backup/home --no-fs-checks --prefix "home-"

# For SSH backups
btrfs-backup-ng restore --status ssh://backup@server:/backups/home \
    --no-fs-checks --prefix "home-" --ssh-sudo
```

Output shows:
- **Restore locks** - From incomplete restore operations
- **Other locks** - From backup/transfer operations (not touched by unlock)
- Number of available snapshots

#### Unlock Stuck Sessions

If a restore was interrupted, locks may remain on snapshots preventing future operations:

```bash
# Unlock ALL restore sessions (recommended)
btrfs-backup-ng restore --unlock all /mnt/backup/home --no-fs-checks

# Unlock a specific session by ID
btrfs-backup-ng restore --unlock abc123 /mnt/backup/home --no-fs-checks

# For SSH backups
btrfs-backup-ng restore --unlock all ssh://backup@server:/backups/home \
    --no-fs-checks --ssh-sudo
```

**Note:** `--unlock` only removes restore locks (snapshot pins). Whole-target locks — held
by an operation running right now — are deliberately left alone: the command clears
leftovers, it does not interrupt work in progress.

On `ssh://` and `raw+ssh://` targets these locks live **on the target**, so `--status`
reports what other processes and other machines are holding, and a lock left by an
interrupted run is visible from anywhere that can reach the target. See
[Remote Locks](docs/REMOTE-LOCKS.md) for how they work and when they expire, and
[the glossary](docs/GLOSSARY.md) for what a lock, a pin and a holder record are.

#### Clean Up Partial Restores

A transfer that fails is cleaned up by the restore itself. A restore that is
killed outright (SIGKILL, power loss) cannot clean up after itself, and leaves a
partial subvolume under the snapshot's name. The next restore refuses to receive
onto it, and says so. To find and remove it:

```bash
# Scan first: lists what would be removed, removes nothing
btrfs-backup-ng restore --cleanup /mnt/restore --dry-run

# Remove it (asks for confirmation)
btrfs-backup-ng restore --cleanup /mnt/restore
```

Each receive a restore starts is recorded in a run marker under
`DESTINATION/.btrfs-backup-ng/restore/`, and the marker is removed once the copy
is verified. `--cleanup` deletes a subvolume only when **both** hold:

- a marker whose restore is no longer running names it, directly under the
  destination (never `..`, never through a symlink), and
- the subvolume has no `received_uuid`, so it is not a complete copy.

Everything else is reported and left alone: a marker whose restore is still
running, a stale marker over a complete copy (only the marker is removed), and
any subvolume no marker names -- however empty it is, since an empty subvolume
made by hand looks exactly like an interrupted receive. Remove those yourself if
you know what they are.

#### Complete Recovery Example

```bash
# 1. Check what's stuck
btrfs-backup-ng restore --status /mnt/backup/home --no-fs-checks --prefix "home-"

# 2. Unlock any stuck restore sessions
btrfs-backup-ng restore --unlock all /mnt/backup/home --no-fs-checks

# 3. Clean up any partial restores at destination
btrfs-backup-ng restore --cleanup /mnt/restore

# 4. Retry the restore
btrfs-backup-ng restore /mnt/backup/home /mnt/restore \
    --prefix "home-" --no-fs-checks
```

### Troubleshooting Restore

**"Source does not seem to be a btrfs subvolume":**
```bash
# Backup directories are regular directories containing snapshot subvolumes
# Use --no-fs-checks to skip subvolume verification when listing/restoring
btrfs-backup-ng restore --list /mnt/backup/home --no-fs-checks --prefix "home-"

# This is normal - the backup location is a directory, not a subvolume itself
```

**"Destination is not on a btrfs filesystem":**
```bash
# The restore target must be on btrfs
df -T /mnt/restore | grep btrfs
# If not btrfs, create or mount a btrfs filesystem first
```

**"No snapshots found at backup location":**
```bash
# List available snapshots to see what's there
btrfs-backup-ng restore --list ssh://backup@server:/backups/home --no-fs-checks

# IMPORTANT: The prefix must include the trailing hyphen!
# If snapshots are named "home-20260104-120000", use --prefix "home-"
btrfs-backup-ng restore --list /mnt/backup --no-fs-checks --prefix "home-"

# Without the correct prefix, date parsing will fail and snapshots won't be found
```

**"Could not parse date from snapshot name":**
```bash
# This usually means the prefix doesn't match or is missing the trailing hyphen
# Snapshot name format: {prefix}{YYYYMMDD-HHMMSS}
# Example: home-20260104-120000 requires --prefix "home-"

# Check your snapshot names first
ls /mnt/backup/home/
# Output: home-20260104-120000  home-20260104-140000  ...

# Then use the correct prefix (including the hyphen)
btrfs-backup-ng restore --list /mnt/backup/home --prefix "home-" --no-fs-checks
```

**"Permission denied" during restore:**
```bash
# For SSH backups, ensure ssh_sudo is enabled
btrfs-backup-ng restore ssh://...:/backups/home /mnt/restore --ssh-sudo

# Local restore requires root for btrfs receive
sudo btrfs-backup-ng restore /mnt/backup /mnt/restore --no-fs-checks
```

**"btrfs send/receive failed" when snapshot already exists:**
```bash
# `btrfs receive` names the subvolume after the source, so receiving onto a name
# that already exists fails. Remove the existing snapshot, then restore again:
sudo btrfs subvolume delete /mnt/restore/<snapshot-name>
btrfs-backup-ng restore /mnt/backup /mnt/restore --no-fs-checks

# --overwrite does NOT do this for you. Replacing a snapshot means deleting it
# before its replacement arrives, and that window could not be made safe: see
# docs/RESTORE-OVERWRITE.md. Doing it by hand keeps the decision yours.

# Or restore to a clean directory
mkdir /mnt/restore-new
btrfs-backup-ng restore /mnt/backup /mnt/restore-new --no-fs-checks
```

**Transfer is very slow:**
```bash
# Use compression for remote restores
btrfs-backup-ng restore ssh://...:/backups/home /mnt/restore --compress=zstd

# Check if incremental is working (should show "incremental from X")
btrfs-backup-ng -v restore ssh://...:/backups/home /mnt/restore

# Limit bandwidth if needed
btrfs-backup-ng restore ssh://...:/backups/home /mnt/restore --rate-limit=50M
```

### Important Notes

1. **The `--no-fs-checks` flag is usually required** when listing or restoring from backup directories. Backup locations are regular directories containing snapshot subvolumes, not subvolumes themselves.

2. **The `--prefix` must include the trailing hyphen** that separates the prefix from the timestamp. If your snapshots are named `home-20260104-120000`, use `--prefix "home-"` not `--prefix "home"`.

3. **Restore destination must be on btrfs**. The `btrfs receive` command requires a btrfs filesystem to create subvolumes.

4. **Incremental restore chains are automatic**. When restoring a snapshot that depends on parent snapshots, all required parents are restored first in the correct order.

5. **Root privileges are typically required** for `btrfs receive`. Use `sudo` for local restores or `--ssh-sudo` for remote restores.

## Backup Verification

Verify that your backups are valid and restorable with the `verify` command. A backup you can't restore from is worthless - regular verification ensures your disaster recovery will work when you need it.

### Verification Levels

| Level | Speed | What It Checks |
|-------|-------|----------------|
| `metadata` | Fast | Snapshot existence, parent chain completeness |
| `stream` | Medium | btrfs send stream can be generated (no data transfer) |
| `full` | Slow | Actually restores to temp location and verifies |

### Quick Metadata Check

```bash
# Verify local backup
btrfs-backup-ng verify /mnt/backup/home --no-fs-checks

# Verify remote backup over SSH
btrfs-backup-ng verify ssh://backup@server:/backups/home --ssh-sudo --no-fs-checks
```

### Stream Verification

Tests that `btrfs send` stream can be generated without transferring data:

```bash
btrfs-backup-ng verify /mnt/backup/home --level stream --no-fs-checks
```

### Full Restore Test

The definitive test - actually restores snapshot to a temporary location:

```bash
# For local backups (temp dir created automatically)
btrfs-backup-ng verify /mnt/backup/home --level full --no-fs-checks

# For remote backups (must specify local btrfs temp dir)
btrfs-backup-ng verify ssh://server:/backups/home --level full \
    --temp-dir /mnt/btrfs-test --ssh-sudo --no-fs-checks
```

`--temp-dir` is an output location and is created if it does not exist; without it, the temporary directory is made inside the backup location, which must exist.

### Verify Specific Snapshot

```bash
btrfs-backup-ng verify /mnt/backup/home --snapshot home-20260104-120000 --no-fs-checks
```

### Automation with JSON Output

```bash
# Get machine-readable output
btrfs-backup-ng verify /mnt/backup/home --json --no-fs-checks

# Example: Alert on failure
if ! btrfs-backup-ng verify /mnt/backup/home --quiet --no-fs-checks; then
    echo "Backup verification failed!" | mail -s "Backup Alert" admin@example.com
fi
```

### Verification Options

| Option | Description |
|--------|-------------|
| `--level` | Verification level: metadata, stream, or full |
| `--snapshot NAME` | Verify only specific snapshot |
| `--temp-dir PATH` | Temp directory for full verification (must be on btrfs) |
| `--no-cleanup` | Keep restored snapshots after full verification |
| `--prefix PREFIX` | Filter snapshots by prefix |
| `--ssh-sudo` | Use sudo for remote btrfs commands |
| `--ssh-key FILE` | SSH private key file |
| `--no-fs-checks` | Skip btrfs subvolume verification |
| `--json` | Output in JSON format |
| `-q, --quiet` | Suppress progress output |

## Snapper Integration

btrfs-backup-ng can back up and restore [Snapper](https://github.com/openSUSE/snapper)-managed snapshots. This is useful when you already use Snapper for local snapshot management (common on openSUSE, Fedora, and Arch systems) and want to replicate those snapshots to remote backup storage.

### Why Use Snapper Integration?

- **Leverage existing snapshots**: Back up snapshots that Snapper already creates (timeline, pre/post zypper, etc.)
- **No duplicate snapshots**: Don't create separate backup snapshots when Snapper already has them
- **Preserve metadata**: Snapper's info.xml is preserved, enabling proper restoration back into Snapper
- **Incremental transfers**: Efficient delta-based transfers between snapshots
- **Seamless restore**: Restored snapshots integrate directly with your existing Snapper configuration

### Quick Start

```bash
# 1. Detect your snapper configurations
btrfs-backup-ng snapper detect

# 2. List snapshots for a specific config
btrfs-backup-ng snapper list --config root

# 3. Backup all eligible snapshots to a target
sudo btrfs-backup-ng snapper backup root /mnt/backup/root

# 4. Or backup to a remote server
sudo btrfs-backup-ng snapper backup root ssh://backup@server:/backups/root

# 5. Generate TOML config for automated backups
btrfs-backup-ng snapper generate-config --config root --target /mnt/backup
```

### Snapper CLI Commands

The `snapper` subcommand provides dedicated tools for working with Snapper-managed snapshots:

| Command | Description |
|---------|-------------|
| `snapper detect` | Discover Snapper configurations on the system |
| `snapper list` | List snapshots for one or all configs |
| `snapper backup` | Back up snapshots to a target location |
| `snapper restore` | Restore snapshots from backup |
| `snapper status` | Show backup status for configs |
| `snapper generate-config` | Generate TOML configuration |

#### Detect Snapper Configurations

```bash
# Discover all snapper configs
btrfs-backup-ng snapper detect

# JSON output for scripting
btrfs-backup-ng snapper detect --json
```

Example output:
```
Found 2 snapper configuration(s):

  root:
    Subvolume:     /
    Snapshots dir: /.snapshots
    Status:        OK

  home:
    Subvolume:     /home
    Snapshots dir: /home/.snapshots
    Status:        OK
```

#### List Snapshots

```bash
# List all snapshots for all configs
btrfs-backup-ng snapper list

# List snapshots for a specific config
btrfs-backup-ng snapper list --config root

# Filter by snapshot type
btrfs-backup-ng snapper list --config root --type single
btrfs-backup-ng snapper list --type pre --type post

# JSON output
btrfs-backup-ng snapper list --json
```

Example output:
```
Config: root (/)
------------------------------------------------------------
     NUM  TYPE    DATE                 DESCRIPTION
  ------  ------  -------------------  --------------------
     559  single  2026-01-08 14:00:00  timeline
     560  single  2026-01-08 15:00:00  timeline
     561  pre     2026-01-08 16:30:00  zypper install
     562  post    2026-01-08 16:31:00  zypper install
```

#### Backup Snapshots

```bash
# Backup all eligible snapshots
sudo btrfs-backup-ng snapper backup root /mnt/backup/root

# Backup to remote server with compression
sudo btrfs-backup-ng snapper backup root ssh://backup@server:/backups/root

# Backup a specific snapshot
sudo btrfs-backup-ng snapper backup root /mnt/backup/root --snapshot 559

# Filter by type (only timeline snapshots)
sudo btrfs-backup-ng snapper backup root /mnt/backup/root --type single

# Skip snapshots younger than 1 hour
sudo btrfs-backup-ng snapper backup root /mnt/backup/root --min-age 1h

# Dry run - see what would be backed up
sudo btrfs-backup-ng snapper backup root /mnt/backup/root --dry-run

# With compression and rate limiting
sudo btrfs-backup-ng snapper backup root ssh://server:/backups \
    --compress zstd --rate-limit 50M

# Raw stream to a non-btrfs destination (USB, NFS, SMB), local or over SSH
sudo btrfs-backup-ng snapper backup root raw:///mnt/usb/backups/root --compress zstd
sudo btrfs-backup-ng snapper backup root raw+ssh://backup@server/mnt/nas/root \
    --compress zstd --ssh-sudo
```

The `TARGET` accepts the same destination schemes as the regular `backup`
command: a local path or `ssh://` for btrfs destinations, and `raw://` /
`raw+ssh://` for non-btrfs destinations (see
[Raw Targets](docs/CLI-REFERENCE.md#raw-targets) and
[SSH Remote Backups](docs/CLI-REFERENCE.md#ssh-remote-backups) for setup).

#### Restore Snapshots

`snapper restore` takes two **positional** arguments — `SOURCE CONFIG` — where
`CONFIG` is the local snapper config to restore **into**. Works with btrfs
(`ssh://`) and non-btrfs `raw://` / `raw+ssh://` sources alike.

```bash
# List available backups at a location (CONFIG is optional with --list)
btrfs-backup-ng snapper restore /mnt/backup/root --list
btrfs-backup-ng snapper restore raw:///mnt/usb/backups/root --list

# Restore a specific snapshot by number
sudo btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559

# Restore several, or all
sudo btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559 --snapshot 560
sudo btrfs-backup-ng snapper restore /mnt/backup/root root --all

# Dry run
sudo btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559 --dry-run

# raw+ssh target written with --ssh-sudo (root-owned): pass --ssh-sudo to read it back
sudo btrfs-backup-ng snapper restore raw+ssh://backup@server/mnt/nas/root root \
    --snapshot 559 --ssh-sudo
```

**Reused snapshot numbers.** Snapper reuses numbers after a prune, so a `raw://` /
`raw+ssh://` target can hold two backups sharing a number (differing by the date in
their unique name, shown in the `--list` **NAME** column). `--snapshot N` restores the
**newest** and warns; reach an older copy explicitly:

```bash
# By exact name (copy the NAME from --list)
sudo btrfs-backup-ng snapper restore /mnt/backup/root root \
    --backup-name root-559-20240101-120000

# ...or by number + date (YYYY-MM-DD[ HH:MM:SS] prefix)
sudo btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559 --date 2024-01-01
```

A snapper restore is a transfer through the same engine a backup uses, into
snapper's own layout. What it does, in order:

1. Lists the backups at `SOURCE` and takes exactly the ones you selected. The
   selection is never expanded: `--snapshot 560` restores 560 and nothing else.
2. Reads the local config's `.snapshots/` for the copies it already holds, by
   identity (each copy's `received_uuid` against the identity the backup's
   stream carries), never by number, because snapper reuses numbers.
3. Chooses each increment's parent from **what the config holds**. A backup
   whose parent is already restored is sent as an increment from that copy; one
   whose parent is not there is sent **in full**. Onto empty recovery media,
   `--snapshot 560` is therefore one full send into slot 1, and `--all` rebuilds
   the chain with each increment received against the slot before it.
4. Receives each copy into a `.snapshots/{N}.incoming/` temp, checks that what
   arrived is the backup's copy, and publishes it under the number that is
   free **at that moment**: the renumbered `info.xml` is written for that
   number and the directory is renamed to `.snapshots/{N}/` with a rename that
   cannot replace anything. A snapshot snapper creates while the restore runs
   (its timeline, or your own `snapper create`) is never touched; the copy
   simply lands under the next number. A slot appears complete or not at all:
   a restore that fails mid-receive leaves no numbered slot and no `.incoming`.
   One restore runs into a config at a time; a second one started meanwhile is
   refused and restores nothing.
5. Pins the backup on its location for the duration (under `restore:<session>`,
   released when a transfer fails or the run is interrupted), so a prune on
   that location -- `run`'s or `prune`'s, in any process, on any machine --
   cannot delete what is being read: the pin is recorded on the location for
   every location type, and every deletion of a snapper slot or a raw stream
   asks for it first. A target you can read but not write takes
   `--skip-remote-lock`; a medium mounted read-only needs nothing, since
   nothing can delete from it.

Every selected backup lands in a **new** slot, present or not: snapper keeps
every snapshot, so a restore is never skipped as "already restored". The
`info.xml` is snapper's own from the backup with only `<num>` changed, so
type, description, cleanup, **all userdata** and elements this tool does not
model (`<uid>`) survive verbatim. `--dry-run` prints the plan the run would
execute. A `raw://` / `raw+ssh://` increment whose parent is neither in the
config nor selected is refused before a byte moves: a stored increment can
only be received onto its parent, and there is no full stream to send instead.

> **After a restore, refresh the daemon.** The slot is written directly to disk (not via
> `snapper create`), so the snapper **daemon caches** its list and won't see it until it
> reloads — `snapper diff`/`undochange`/rollback may say *"Snapshot 'N' not found"*.
> Restart the daemon first, `sudo systemctl restart snapperd` (or reboot); a
> `snapper list` does not make it look again (the command prints a reminder). See
> [Snapper Integration](docs/SNAPPER-INTEGRATION.md#restoration) for the full workflow.

#### Check Backup Status

```bash
# Show local snapshot counts
btrfs-backup-ng snapper status

# Check what's backed up to a target
btrfs-backup-ng snapper status /mnt/backup/root
btrfs-backup-ng snapper status ssh://server:/backups/root

# Status for specific config
btrfs-backup-ng snapper status --config root

# JSON output
btrfs-backup-ng snapper status --json
```

#### Generate Configuration

Generate TOML configuration for automated snapper backups:

```bash
# Generate config for all snapper configs
btrfs-backup-ng snapper generate-config

# Generate for specific configs
btrfs-backup-ng snapper generate-config --config root --config home

# With target path
btrfs-backup-ng snapper generate-config --config root --target ssh://server:/backups

# Save to file
btrfs-backup-ng snapper generate-config --config root --target /mnt/backup -o snapper.toml

# Append to existing config
btrfs-backup-ng snapper generate-config --config root --target /mnt/backup --append ~/.config/btrfs-backup-ng/config.toml

# Filter snapshot types
btrfs-backup-ng snapper generate-config --config root --type single --type pre

# With SSH sudo
btrfs-backup-ng snapper generate-config --config root --target ssh://server:/backups --ssh-sudo
```

### Configuration File Integration

For automated backups, add snapper volumes to your `config.toml`:

```toml
[[volumes]]
path = "/"
source = "snapper"    # Use snapper as snapshot source

[volumes.snapper]
config_name = "root"                        # Snapper config name
include_types = ["single", "pre", "post"]   # Snapshot types to backup
min_age = "1h"                              # Skip snapshots younger than 1 hour

[[volumes.targets]]
path = "ssh://backup@server:/backups/root"
ssh_sudo = true
compress = "zstd"
```

Then run backups normally:

```bash
# This will backup snapper snapshots for configured volumes
sudo btrfs-backup-ng run
```

### Snapper Configuration Options

| Option | Description | Default |
|--------|-------------|---------|
| `config_name` | Snapper config name (e.g., `root`, `home`) or `auto` to detect | `auto` |
| `include_types` | Snapshot types to include: `single`, `pre`, `post` | `["single", "pre", "post"]` |
| `exclude_cleanup` | Cleanup algorithms to skip: `number`, `timeline`, `empty-pre-post` | `[]` |
| `min_age` | Minimum snapshot age before backing up (e.g., `30m`, `1h`, `1d`) | `0` |

**Snapshot Types:**
- `single`: Standalone snapshots (manual or timeline)
- `pre`: Pre-action snapshots (before zypper/dnf operations)
- `post`: Post-action snapshots (after zypper/dnf operations)

**Why use `min_age`?**
Pre/post snapshot pairs may be incomplete for a short time during package operations. Setting `min_age = "1h"` ensures you only backup completed pairs.

### Backup Directory Layout

Snapper backups preserve the native Snapper directory structure:

```
/backups/root/.snapshots/
├── 559/
│   ├── info.xml           # Snapper metadata (type, description, date, etc.)
│   └── snapshot/          # Read-only btrfs subvolume
├── 560/
│   ├── info.xml
│   └── snapshot/
└── 561/
    ├── info.xml
    └── snapshot/
```

The target itself must exist and is not created; the `.snapshots` tree and each numbered slot are created below it. See [Which paths must exist, and which are created](#which-paths-must-exist-and-which-are-created).

This layout enables:
- Direct restoration back into Snapper-managed volumes
- Easy browsing of backup contents
- Preservation of all Snapper metadata

### Incremental Transfers

Both backup and restore operations use incremental btrfs send/receive when possible:

```
Backup transfer:
  Snapshot 559: 2.1 GB (full, no parent)
  Snapshot 560: 156 MB (incremental from 559)
  Snapshot 561: 89 MB (incremental from 560)

Restore transfer:
  Snapshot 559: 2.1 GB (full)
  Snapshot 560: 156 MB (incremental, parent 559 exists locally)
  Snapshot 561: 89 MB (incremental, parent 560 exists locally)
```

The commands automatically detect available parents and use the most efficient transfer method.

A backup's parent is normally the newest older snapshot the target holds. After a subvolume has
been restored or rolled back, the newest may share nothing with it, so a snapshot from its own
history is preferred: the snapshot it was made from, else the newest one taken of the same
subvolume, and so on back through what that subvolume was created from. The run says so when it does. Only snapshots the target already
holds, or receives earlier in the same run, are ever used; when none of them is related, or the
history cannot be read, the newest is used.

### Example: Complete Snapper Backup Setup

```bash
# 1. Verify snapper is configured
btrfs-backup-ng snapper detect

# 2. Test manual backup
sudo btrfs-backup-ng snapper backup root /mnt/external-drive/backups/root

# 3. Generate configuration
btrfs-backup-ng snapper generate-config --config root \
    --target ssh://backup@nas:/backups \
    --type single \
    --min-age 1h \
    -o ~/.config/btrfs-backup-ng/config.toml

# 4. Validate the configuration
btrfs-backup-ng config validate

# 5. Test automated backup
sudo btrfs-backup-ng run --dry-run
sudo btrfs-backup-ng run

# 6. Set up systemd timer for hourly backups
sudo btrfs-backup-ng install --timer=hourly
```

### Example: Disaster Recovery with Snapper

```bash
# 1. Boot from recovery media

# 2. Mount your btrfs root filesystem
mount /dev/sda2 /mnt/newroot

# 3. List available backups
btrfs-backup-ng snapper restore ssh://backup@nas:/backups/root --list

# 4. Restore the snapshot you need (CONFIG comes right after SOURCE). The
#    media holds nothing yet, so this is ONE full send into the first free
#    slot; the backup's parent is not consulted, because the media does not
#    have it. With --ssh-sudo on a remote whose sudoers grants NOPASSWD btrfs
#    this runs unattended.
sudo btrfs-backup-ng snapper restore \
    ssh://backup@nas:/backups/root \
    root \
    --snapshot 560 --ssh-sudo

# 5. The restore reports a NEW local number, e.g. "restored as local snapshot 4".
#    Restart the snapper daemon so it sees the out-of-band slot, then roll back to
#    that NEW number (not the backup's original 560).
systemctl restart snapperd     # the daemon reloads its snapshot list
snapper -c root rollback 4     # use the number the restore reported
```

To bring the history back as well, `--all` restores every backup, each
increment received against the slot restored before it.

### Snapper Integration vs Native Mode

| Feature | Native Mode | Snapper Integration |
|---------|-------------|---------------------|
| Snapshot creation | btrfs-backup-ng creates | Snapper creates |
| Snapshot naming | `{prefix}-{timestamp}` | Snapper's numbered format |
| Metadata | None | `info.xml` preserved |
| Pre/post pairs | Not applicable | Fully supported |
| Retention | btrfs-backup-ng policies | Snapper policies (local), btrfs-backup-ng (remote) |
| Best for | Systems without Snapper | Snapper-managed systems |

**When to use Snapper integration:**
- You already use Snapper for local snapshots
- You want to preserve Snapper metadata
- You need pre/post transaction pairs
- You're on openSUSE, Fedora, or Arch with Snapper configured

**When to use native mode:**
- You don't use Snapper
- You want btrfs-backup-ng to manage everything
- Simpler setup without Snapper dependency

## System Diagnostics (Doctor)

The `doctor` command analyzes your backup system and diagnoses potential problems. It checks configuration, snapshot health, transfer state, and system resources, with optional auto-fix capabilities.

### Basic Usage

```bash
# Run full diagnostics
btrfs-backup-ng doctor

# JSON output for scripting/monitoring
btrfs-backup-ng doctor --json

# Check specific category only
btrfs-backup-ng doctor --check config
btrfs-backup-ng doctor --check snapshots
btrfs-backup-ng doctor --check transfers
btrfs-backup-ng doctor --check system

# Only show problems (suppress OK messages)
btrfs-backup-ng doctor --quiet

# Check specific volume
btrfs-backup-ng doctor --volume /home
```

### Apply Fixes

A finding offers a fix when doctor can prove it is safe: a lock entry for a
snapshot that no longer exists or that holds nothing, a restore pin or a parent
pin whose holder's heartbeat has stopped, and a dead holder record in a lock
store. A pin whose holder is alive, a pin with no holder record, and a backup's
own pin kept for the next run are never touched:

```bash
# Apply the fixes doctor can prove (leftover lock entries and pins, dead holder records)
btrfs-backup-ng doctor --fix

# Interactive fix (confirm each fix)
btrfs-backup-ng doctor --fix --interactive
```

### Example Output

```
btrfs-backup-ng Doctor
=======================================================

Configuration
  [OK]    Config file valid
  [OK]    Volume /home exists and is btrfs subvolume
  [WARN]  Compression program 'pigz' not found

Snapshots
  [OK]    Volume /home: 24 snapshots, chain intact

Transfers
  [INFO]  Restore pin held on home-20260110 by 'restore:3f8a1c2e': pid 4211 on fedora, beat 12s ago
  [WARN]  Restore pin held on home-20260109 by 'restore:9c0d11aa' whose holder is gone (pid 3980 on fedora, beat 7310s ago); a restore pin has no life after its process
          [FIXABLE] Run with --fix to repair

System
  [OK]    Destination: 524 GiB available (52%)
  [OK]    Systemd timer active, next: 2h 15m
  [OK]    Last backup: 2h ago

=======================================================
Summary: 8 passed, 2 warnings, 0 errors
Fixable: 1 issue(s) (run with --fix)
```

### What Doctor Checks

| Category | Checks |
|----------|--------|
| **config** | Config file exists and valid, volume sources usable (the same check as `config validate`), targets reachable, compression programs available |
| **snapshots** | Orphaned snapshots, missing snapshots, broken parent chains |
| **transfers** | Pins held on snapshots and who holds them, incomplete transfers, recent failures |
| **system** | Destination space, quota limits, systemd timer status, backup age |

### Exit Codes

| Code | Meaning |
|------|---------|
| 0 | Healthy (all OK or INFO) |
| 1 | Warnings present |
| 2 | Errors or critical issues |

### Doctor Options

| Option | Description |
|--------|-------------|
| `--json` | Output in JSON format |
| `--check CATEGORY` | Check specific category: config, snapshots, transfers, system |
| `--fix` | Apply the fixes doctor can prove: lock entries for snapshots that no longer exist or that hold nothing, restore and parent pins whose holder is gone, dead holder records |
| `--interactive` | Confirm each fix before applying |
| `--quiet` | Only show problems |
| `--volume PATH` | Check specific volume only |

## Backup Size Estimation

Before running backups, you can estimate how much data will be transferred using the `estimate` command. This helps with:

- Planning bandwidth usage and backup windows
- Verifying expected transfer sizes
- **Checking destination space availability** (including btrfs quota limits)
- Scripting and automation decisions

### Basic Estimation

```bash
# Estimate transfer size for direct paths
btrfs-backup-ng estimate /mnt/snapshots /mnt/backup

# Estimate for remote backup
btrfs-backup-ng estimate /home/.snapshots ssh://backup@server:/backups/home
```

### Space Checking

The `--check-space` flag adds destination space verification to the estimate, including btrfs quota awareness:

```bash
# Estimate with space check
btrfs-backup-ng estimate /mnt/snapshots /mnt/backup --check-space

# With custom safety margin (default is 10%)
btrfs-backup-ng estimate /mnt/snapshots /mnt/backup --check-space --safety-margin 20
```

**Example output with space check:**

```
Backup Size Estimate
============================================================
Source: /home/.snapshots
Destination: /mnt/backup/home

Snapshots to transfer: 3
...
Total data to transfer: 479.80 MiB
Full size (uncompressed): 2.34 GiB
Estimation time: 1.23s

Destination Space Check
------------------------------------------------------------
Filesystem space:  850.00 GiB available of 1.00 TiB
Quota limit:       100.00 GiB (45.50 GiB used, 54.50 GiB remaining)
Effective limit:   54.50 GiB (quota is more restrictive)
Required:          479.80 MiB (+ 10% safety margin = 527.78 MiB)
Status:            OK - Sufficient space available
```

When quotas are enabled on the destination, the space check uses the **more restrictive** of filesystem free space or quota remaining.

### Config-Driven Estimation

```bash
# Estimate for a specific volume from config
btrfs-backup-ng estimate --volume /home

# Estimate for a specific target (0-based index)
btrfs-backup-ng estimate --volume /home --target 1

# With space check
btrfs-backup-ng estimate --volume /home --check-space
```

### JSON Output for Scripting

```bash
# Get machine-readable output with space check
btrfs-backup-ng estimate --volume /home --check-space --json
```

The JSON output includes a `space_check` object with:
- `available_bytes`, `total_bytes` - Filesystem space
- `quota_enabled`, `quota_limit_bytes`, `quota_used_bytes` - Quota information
- `effective_available_bytes` - The actual available space (min of fs and quota)
- `required_with_margin_bytes` - Required space including safety margin
- `sufficient` - Boolean indicating if transfer will fit

### Example Output

```
Backup Size Estimate
============================================================
Source: /home/.snapshots
Destination: ssh://backup@server:/backups/home

Snapshots already at destination: 45
Snapshots to transfer: 3

Snapshot                                 Size         Type         Parent
---------------------------------------- ------------ ------------ --------------------
home-20260104-080000                     156.23 MiB   incremental  home-20260103-200000
home-20260104-120000                     89.45 MiB    incremental  home-20260104-080000
home-20260104-160000                     234.12 MiB   incremental  home-20260104-120000

------------------------------------------------------------
Total data to transfer: 479.80 MiB
Full size (uncompressed): 2.34 GiB
Estimation time: 1.23s
```

### Estimation Options

| Option | Description |
|--------|-------------|
| `--volume PATH` | Estimate for volume defined in config |
| `--target INDEX` | Target index to estimate for (0-based) |
| `-c, --config FILE` | Path to configuration file |
| `--prefix PREFIX` | Snapshot prefix filter |
| `--ssh-sudo` | Use sudo on remote host |
| `--ssh-key FILE` | SSH private key file |
| `--check-space` | Check if destination has sufficient space |
| `--safety-margin PERCENT` | Safety margin percentage (default: 10%) |
| `--json` | Output in JSON format |

### Estimation Methods

The estimate command uses two methods to determine the size of a full transfer:

1. **btrfs filesystem du** - The referenced data a full send carries; reflinks and shared extents counted once
2. **du** - Fallback for when the btrfs command gives no answer; an apparent size, which can overcount

For incremental transfers, the command uses `btrfs send --no-data` to estimate the delta size without actually transferring data.

## Subvolume Detection

The `config detect` command scans your system for btrfs subvolumes and helps you set up backup configurations:

```bash
# Scan for subvolumes (requires root for full scan)
sudo btrfs-backup-ng config detect

# Output in JSON format for scripting
sudo btrfs-backup-ng config detect --json

# Launch interactive wizard with detected volumes
sudo btrfs-backup-ng config detect --wizard
```

### Example Output

```
============================================================
  Btrfs Subvolume Detection Results
============================================================

Found 19 btrfs filesystem(s)
Found 262 subvolume(s)

----------------------------------------
  Recommended for backup:
----------------------------------------
  [1] /home
      Type: user data
      Suggested prefix: home

  [2] /home/user/.config/google-chrome
      Type: user data
      Suggested prefix: home-user-.config-google-chrome

----------------------------------------
  Optional (lower priority):
----------------------------------------
  - /opt (system data)
  - /var/log (variable)
  - /var/cache (variable)

----------------------------------------
  Excluded (snapshots/system):
----------------------------------------
  - 185 snapshot subvolumes
  - /var/lib/machines (system internal)

----------------------------------------
  Next steps:
----------------------------------------
  To create a configuration based on these results:
    btrfs-backup-ng config detect --wizard

  Or create a configuration manually:
    btrfs-backup-ng config init --interactive
```

The detection categorizes subvolumes as:
- **Recommended**: User data directories like `/home` that should be backed up
- **Optional**: System data that may or may not need backup
- **Excluded**: Existing snapshots and system-internal subvolumes

## Legacy CLI Mode

The original command-line interface still works:

```bash
# Basic backup
btrfs-backup-ng /source/subvolume /destination/path

# Remote backup
btrfs-backup-ng /home ssh://backup@server:/backups/home
```

Legacy mode is auto-detected when the first argument is a path.

Legacy mode follows the same rule as the config-driven commands: the source, the destination and an absolute `-f/--snapshot-folder` are backup locations, must exist, and are not created. A relative folder is created under the source. See [Which paths must exist, and which are created](#which-paths-must-exist-and-which-are-created).

Snapshots are taken into `.snapshots` inside the source by default, or into the folder `-f/--snapshot-folder` names (relative to the source, or absolute). Until this release the option had no effect on placement: every legacy-mode snapshot went to `<source>/.snapshots` whatever `-f` said. If you passed `-f` and your chain is therefore in `<source>/.snapshots`, the run now refuses to start a second chain in the empty folder, because the next transfer to every destination would be a full send. The refusal lists the three ways out:

```bash
# 1. same filesystem: move the chain into the folder, intact
mv /home/.snapshots/box-* /mnt/snaps/
# 2. keep the chain where it is
btrfs-backup-ng /home /mnt/backup -f /home/.snapshots
# 3. accept one full send (needed only once; the folder then holds snapshots)
btrfs-backup-ng /home /mnt/backup -f /mnt/snaps --accept-full-send
```

## Systemd Integration

btrfs-backup-ng can install systemd timer and service units for automated backups. There are two installation modes:

| Mode | Install Location | Runs As | Use Case |
|------|------------------|---------|----------|
| System-wide | `/etc/systemd/system/` | root | Servers, production systems |
| User-level | `~/.config/systemd/user/` | current user | Personal workstations |

### System-Wide Installation (Recommended for Servers)

System-wide installation runs backups as root, which is required for backing up system volumes.

**Prerequisites:**
1. Configuration file at `/etc/btrfs-backup-ng/config.toml` (or user config)
2. Root privileges (sudo)

**Installation:**

```bash
# Install with a preset timer
sudo btrfs-backup-ng install --timer=hourly   # Every hour at :00
sudo btrfs-backup-ng install --timer=daily    # Daily at 02:00
sudo btrfs-backup-ng install --timer=weekly   # Weekly on Sunday at 02:00

# Or use a custom OnCalendar specification
sudo btrfs-backup-ng install --oncalendar='*:0/15'           # Every 15 minutes
sudo btrfs-backup-ng install --oncalendar='*:0/5'            # Every 5 minutes
sudo btrfs-backup-ng install --oncalendar='*-*-* 02:00:00'   # Daily at 2am
sudo btrfs-backup-ng install --oncalendar='Mon *-*-* 03:00'  # Monday at 3am
```

**Enable and start the timer:**

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now btrfs-backup-ng.timer
```

**Generated files:**
- `/etc/systemd/system/btrfs-backup-ng.service` - The backup service unit
- `/etc/systemd/system/btrfs-backup-ng.timer` - The timer unit

### User-Level Installation

User-level installation runs backups as the current user. Useful for personal workstations where sudo is available but system-wide installation isn't desired.

**Note:** User-level services require the user to be logged in (or lingering enabled).

```bash
# Install user timer
btrfs-backup-ng install --user --timer=hourly

# Enable and start
systemctl --user daemon-reload
systemctl --user enable --now btrfs-backup-ng.timer

# Optional: Enable lingering so timers run even when logged out
loginctl enable-linger $USER
```

**Generated files:**
- `~/.config/systemd/user/btrfs-backup-ng.service`
- `~/.config/systemd/user/btrfs-backup-ng.timer`

### Timer Presets

| Preset | OnCalendar Value | Description |
|--------|------------------|-------------|
| `hourly` | `*:00` | Every hour at minute 00 |
| `daily` | `*-*-* 02:00:00` | Every day at 2:00 AM |
| `weekly` | `Sun *-*-* 02:00:00` | Every Sunday at 2:00 AM |

### Custom OnCalendar Examples

The `--oncalendar` option accepts any valid systemd calendar specification:

| Specification | Description |
|---------------|-------------|
| `*:0/5` | Every 5 minutes |
| `*:0/15` | Every 15 minutes |
| `*:0/30` | Every 30 minutes |
| `hourly` | Every hour |
| `*-*-* 02:00:00` | Daily at 2:00 AM |
| `*-*-* 00/6:00:00` | Every 6 hours |
| `Mon,Thu *-*-* 03:00:00` | Monday and Thursday at 3:00 AM |
| `*-*-01 04:00:00` | First day of each month at 4:00 AM |

Test your specification with: `systemd-analyze calendar '*:0/15'`

### Monitoring and Logs

**Check timer status:**

```bash
# System-wide
systemctl status btrfs-backup-ng.timer
systemctl list-timers btrfs-backup-ng.timer

# User-level
systemctl --user status btrfs-backup-ng.timer
systemctl --user list-timers btrfs-backup-ng.timer
```

**View logs:**

```bash
# System-wide - recent logs
journalctl -u btrfs-backup-ng.service -n 50

# System-wide - follow logs in real-time
journalctl -u btrfs-backup-ng.service -f

# System-wide - logs since last boot
journalctl -u btrfs-backup-ng.service -b

# User-level
journalctl --user -u btrfs-backup-ng.service -n 50
```

**Manually trigger a backup:**

```bash
# System-wide
sudo systemctl start btrfs-backup-ng.service

# User-level
systemctl --user start btrfs-backup-ng.service
```

### Uninstall

The uninstall command removes the timer and service files:

```bash
# System-wide
sudo btrfs-backup-ng uninstall

# User-level
btrfs-backup-ng uninstall
```

**Note:** Uninstall checks both system and user locations and removes files from wherever they're found.

### Complete System-Wide Setup Example

```bash
# 1. Create and configure (using interactive wizard)
sudo mkdir -p /etc/btrfs-backup-ng
sudo btrfs-backup-ng config init -i -o /etc/btrfs-backup-ng/config.toml
sudo chmod 600 /etc/btrfs-backup-ng/config.toml

# Or manually: btrfs-backup-ng config init | sudo tee /etc/btrfs-backup-ng/config.toml
# sudo $EDITOR /etc/btrfs-backup-ng/config.toml

# 2. Validate and test
sudo btrfs-backup-ng config validate
sudo btrfs-backup-ng run --dry-run
sudo btrfs-backup-ng run

# 3. Install timer (hourly backups)
sudo btrfs-backup-ng install --timer=hourly

# 4. Enable timer
sudo systemctl daemon-reload
sudo systemctl enable --now btrfs-backup-ng.timer

# 5. Verify
systemctl list-timers btrfs-backup-ng.timer
sudo btrfs-backup-ng status
```

## Filesystem Checks

btrfs-backup-ng performs filesystem verification checks to ensure sources are valid btrfs subvolumes and destinations are on btrfs filesystems. The `--fs-checks` option controls this behavior:

| Mode | Behavior | Use Case |
|------|----------|----------|
| `auto` (default) | Warns about issues but continues | Normal operation - user-friendly |
| `strict` | Errors out on any check failure | Production systems requiring validation |
| `skip` | Bypasses all filesystem checks | Backup directories, special setups |

### Usage

```bash
# Default auto mode - warns but continues
btrfs-backup-ng estimate /mnt/snapshots /mnt/backup

# Strict mode - fail on any check issue
btrfs-backup-ng verify /mnt/backup --fs-checks=strict

# Skip checks entirely (useful for listing backup directories)
btrfs-backup-ng restore --list /mnt/backup/home --fs-checks=skip

# Backwards-compatible aliases
btrfs-backup-ng verify /mnt/backup --no-fs-checks    # Same as --fs-checks=skip
```

### When to Use Each Mode

**Auto mode (default):**
- Normal backup operations
- When you want warnings but not hard failures
- First-time setup to identify potential issues

**Strict mode:**
- Automated/unattended backups where failures should stop execution
- Production environments with strict data integrity requirements
- When you need to ensure all paths are valid btrfs subvolumes

**Skip mode:**
- Listing or restoring from backup directories (which are regular directories, not subvolumes)
- Working with non-standard btrfs setups
- When you've verified the setup manually

### Example Messages

In **auto mode**, you'll see warnings like:
```
WARNING: /mnt/backup/home does not seem to be a btrfs subvolume - continuing anyway (auto mode)
```

In **strict mode**, the same issue causes an error:
```
ERROR: /mnt/backup/home does not seem to be a btrfs subvolume. Use --no-fs-checks to override.
```

## Troubleshooting

### Debug Logging

```bash
btrfs-backup-ng -v run           # Verbose
btrfs-backup-ng --debug run      # Debug level
```

### Common Issues

**Permission denied on remote:**
```bash
# Check sudo configuration
ssh user@remote 'sudo -n btrfs --version'

# Enable ssh_sudo in config
[[volumes.targets]]
path = "ssh://user@remote:/backup"
ssh_sudo = true
```

**Snapshot directory, source or target doesn't exist:**
```bash
# A backup location is never created: a volume's path, a target's path (on
# every transport) and an ABSOLUTE snapshot_dir must exist. Creating them
# silently put backups and snapshots on the root filesystem whenever the
# intended disk was not mounted. A RELATIVE snapshot_dir (the ".snapshots"
# default) is created under the source on first use. Mount the filesystem,
# fix the typo, or create the directory yourself once:
mkdir -p /path/to/snapshots
```

**Transfer fails with compression:**
```bash
# Verify compression tool is installed on both ends
which zstd
ssh user@remote 'which zstd'
```

**Rate limiting not working:**
```bash
# Install pv (pipe viewer)
sudo dnf install pv
```

**A run exits non-zero saying another run is in progress:**

Only one run at a time may use a given configuration, so a scheduled run that starts
while the previous one is still transferring stops instead of running alongside it.
Nothing was backed up by the run that stopped, so it reports failure rather than
success — but the cause is benign. Seeing it repeatedly from a timer means the
schedule fires faster than a run takes to finish; lengthen the interval.

```bash
# How long the last runs actually took
systemctl status btrfs-backup-ng.service
```

**`compress` is set but the backup is not compressed:**

Compression is applied by the destination, and a **local** btrfs target deliberately
drops it — the stream would be compressed and immediately decompressed on the same
machine for no saving. Loading the config warns when this applies. Compression does
apply over `ssh://` (compressed on the wire) and to `raw://` / `raw+ssh://`
(compressed at rest).

**A large first transfer stops after about an hour:**

Fixed, and the design changed rather than the number. **There is no wall-clock
limit by default.**

A transfer that is moving data is succeeding, slowly. Ending it because a clock
expired confuses operator policy with fault detection, and any fixed value is a
guess about link speed times dataset size — 36 GB over 100 Mbit is roughly 50
minutes at line rate before any overhead, which is why the old fixed hour ended
transfers that were working perfectly.

Faults are detected by measuring instead: if a transfer moves **no data** for
`transfer_stall_timeout` (default 15 minutes) it is stuck and is stopped. Time
elapsed is not consulted, so a slow transfer runs to completion.

```toml
[global]
transfer_stall_timeout = 900   # seconds with no data before "stuck"; 0 disables
transfer_timeout = 0           # wall clock; 0 = unlimited (default)
```

Set `transfer_timeout` only as an operational constraint — "this must finish before
the working day" — not as a health check.

Two details worth knowing:

- The stall check applies only while data should be flowing. Once the local send has
  finished and the remote is applying what it already received, no bytes move on this
  side; that is completion, not a stall.
- If byte progress cannot be measured at all (unreadable `/proc/<pid>/io`, or the
  check disabled) a generous fallback limit applies instead, and says so in the log —
  guard by measurement where possible, by clock where not.

If a transfer does hit either limit, the error says which, and says explicitly that
it is btrfs-backup-ng's own limit and not an ssh idle or keepalive timeout — a
distinction worth having before searching `sshd_config`, since ssh commonly defaults
to an hour as well.

To see what a transfer will actually move before starting it:

```bash
btrfs-backup-ng estimate /path/to/snapshots ssh://user@host:/backup
```

### Validate Configuration

```bash
btrfs-backup-ng config validate
```

## Development

### Running from Source

```bash
git clone https://github.com/berrym/btrfs-backup-ng.git
cd btrfs-backup-ng
pip install -e .
python -m btrfs_backup_ng --help
```

### Project Structure

```
src/btrfs_backup_ng/
    __main__.py          # Entry point
    config/              # TOML configuration system
        schema.py        # Config dataclasses
        loader.py        # TOML loading and validation
    cli/                 # Subcommand modules
        dispatcher.py    # Command routing
        run.py, snapshot.py, transfer.py, prune.py, ...
    core/                # Core operations
        operations.py    # send_snapshot, sync_snapshots
        transfer.py      # Compression, throttling
        planning.py      # Transfer planning
    endpoint/            # Endpoint implementations
        local.py         # Local filesystem
        ssh.py           # SSH remote
        shell.py         # Shell commands
    retention.py         # Time-based retention logic
    btrbk_import.py      # btrbk config importer
```

## Documentation

- [CLI Reference](docs/CLI-REFERENCE.md) - Complete command and option reference
- [Glossary](docs/GLOSSARY.md) - The project's words: plain meaning, technical meaning, and where each lives in the code
- [Migrating from btrbk](docs/MIGRATING-FROM-BTRBK.md) - Guide for btrbk users
- [Snapper Integration](docs/SNAPPER-INTEGRATION.md) - Backing up and restoring snapper snapshots
- [Remote Locks](docs/REMOTE-LOCKS.md) - How a restore is protected from a concurrent prune
- [Replacing a restore destination](docs/RESTORE-OVERWRITE.md) - Why `--overwrite` does not replace, and what a future design must satisfy
- [Changelog](CHANGELOG.md) - Version history and release notes

### Example Configurations

Ready-to-use configuration examples in `examples/`:

| File | Description |
|------|-------------|
| [`minimal.toml`](examples/minimal.toml) | Simple local backup |
| [`remote-backup.toml`](examples/remote-backup.toml) | Multi-volume SSH backup |
| [`server.toml`](examples/server.toml) | Server with frequent snapshots |
| [`snapper.toml`](examples/snapper.toml) | Snapper integration examples |
| [`config.toml`](examples/config.toml) | Full reference with all options |

## License

MIT License - see [LICENSE](LICENSE) for details.

## Contributing

Contributions are welcome! Please:
- Follow PEP 8 style guidelines
- Add tests for new features
- Update documentation as needed
- Maintain backward compatibility

## See Also

- [btrbk](https://github.com/digint/btrbk) - The Perl-based tool that inspired many features
- [btrfs-progs](https://github.com/kdave/btrfs-progs) - BTRFS utilities
- [Snapper](https://github.com/openSUSE/snapper) - Snapshot management tool
