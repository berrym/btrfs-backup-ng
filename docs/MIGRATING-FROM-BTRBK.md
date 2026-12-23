# Migrating from btrbk to btrfs-backup-ng

This guide helps btrbk users transition to btrfs-backup-ng while preserving their existing backup workflows.

## Quick Migration

For a complete migration including systemd timer:

```bash
# 1. Import btrbk configuration
btrfs-backup-ng config import /etc/btrbk/btrbk.conf -o ~/.config/btrfs-backup-ng/config.toml

# 2. Review the generated configuration
cat ~/.config/btrfs-backup-ng/config.toml

# 3. Migrate systemd timers (preview first)
sudo btrfs-backup-ng config migrate-systemd --dry-run

# 4. Apply systemd migration
sudo btrfs-backup-ng config migrate-systemd

# 5. Test the new setup
sudo btrfs-backup-ng run --dry-run
sudo btrfs-backup-ng run
```

## Automatic Configuration Import

The built-in importer converts btrbk.conf to TOML:

```bash
btrfs-backup-ng config import /etc/btrbk/btrbk.conf -o config.toml
```

The importer will:
- Parse your btrbk configuration
- Convert it to TOML format
- **Map timestamp formats correctly** (see below)
- Translate retention policies
- Convert SSH targets (`backend btrfs-progs-sudo` → `ssh_sudo = true`)
- Carry a `volume ssh://host/...` or `volume host:/...` over as a volume on another host, with its
  `ssh_user`, `ssh_identity`, `ssh_port` and backend; a target on another host
  is sent to from the volume's host through this machine, and both hosts must
  then run `sudo btrfs` without a password
- Warn about common btrbk pitfalls
- Suggest improvements

Review the output, then copy to your config location:

```bash
mkdir -p ~/.config/btrfs-backup-ng
mv config.toml ~/.config/btrfs-backup-ng/config.toml
```

## Timestamp Format Mapping

btrbk uses named timestamp formats that are correctly mapped to strftime patterns:

| btrbk format | strftime equivalent | Example output |
|--------------|---------------------|----------------|
| `short` | `%Y%m%d` | `20260109` |
| `long` (default) | `%Y%m%dT%H%M` | `20260109T1430` |
| `long-iso` | `%Y%m%dT%H%M%S%z` | `20260109T143052+0000` |

**Example btrbk.conf:**
```
timestamp_format long-iso

volume /
  subvolume home
    target /mnt/backup/home
```

**Converted TOML:**
```toml
[global]
timestamp_format = "%Y%m%dT%H%M%S%z"

[[volumes]]
path = "/home"

[[volumes.targets]]
path = "/mnt/backup/home"
```

This ensures existing btrbk snapshots are recognized by btrfs-backup-ng, enabling seamless incremental backups.

## Manual Migration

If you prefer to migrate manually or want to understand the mapping, this section explains the conversion.

### Configuration Format

**btrbk** uses a custom syntax with implicit inheritance:

```
snapshot_preserve_min   2d
snapshot_preserve       14d 4w

volume /mnt/btr_pool
  subvolume home
    target /mnt/backup/home
```

**btrfs-backup-ng** uses explicit TOML (the numbers are one higher than btrbk's, which are
inclusive; see [Retention Policy Mapping](#retention-policy-mapping)):

```toml
[global.retention]
min = "3d"
daily = 15
weekly = 5

[[volumes]]
path = "/mnt/btr_pool/home"

[[volumes.targets]]
path = "/mnt/backup/home"
```

### Retention Policy Mapping

btrbk's retention syntax can be confusing. Here's how it maps. **Every btrbk number is
written one higher**, because btrbk's numbers are inclusive: `snapshot_preserve 14d` keeps the
first snapshot of each of days 0..14 (fifteen days), and `snapshot_preserve_min 2d` keeps a
snapshot for the whole of the second calendar day back, at any time of day. `daily = 15` and
`min = "3d"` keep at least that.

| btrbk | btrfs-backup-ng | Notes |
|-------|-----------------|-------|
| `snapshot_preserve_min 2d` | `min = "3d"` | Minimum retention period. btrbk keeps while `delta_days <= 2`, counted from the start of the snapshot's day; 72 hours contains that window from any time of day |
| `snapshot_preserve 24h` | `hourly = 25` | Hourly snapshots to keep: btrbk keeps hours 0..24 |
| `snapshot_preserve 14d` | `daily = 15` | Daily snapshots to keep: btrbk keeps days 0..14 |
| `snapshot_preserve 4w` | `weekly = 5` | Weekly snapshots to keep: btrbk keeps weeks 0..4 |
| `snapshot_preserve 6m` | `monthly = 7` | **Monthly** — btrbk's `m` is *months*; months 0..6 |
| `snapshot_preserve 2y` | `yearly = 3` | Yearly snapshots to keep: years 0..2 |
| `snapshot_preserve 0d` | `daily = 0` | btrbk reads the count as a string and tests it for truth: `0` disables the period; `00` is true and keeps the current period, so `00d` becomes `daily = 1` |
| `snapshot_preserve_min 3m` | `min = "4M"` | btrbk `m` (months) → btrfs-backup-ng `M`; note the case (`m` alone is *minutes*) |
| `snapshot_preserve_min all`, or **no `snapshot_preserve_min` at all** | `min = "all"` | Keep every snapshot, for ever. `all` is btrbk's **default**: a btrbk config that sets only a schedule keeps everything, and so does the imported one |
| `snapshot_preserve_min latest` | `min = "0s"` | btrbk keeps the newest snapshot beyond the schedule; this tool always keeps the latest |
| `target_preserve_min no` | `min = "0s"` | No age floor — count rules apply fully |
| `snapshot_preserve *m` | `monthly = 999` | `*` = keep every snapshot of that period |
| `target_preserve` / `target_preserve_min` | `[volumes.targets.retention]` | Each target gets its **own** retention block, resolved at the narrowest btrbk scope that sets it (target, subvolume, volume, global) |
| *(no `target_preserve_min`)* | `[volumes.targets.retention] min = "all"` | btrbk's default for a target: keep every backup |

> **Retention is per source and per target, as in btrbk.** The source policy
> (`snapshot_preserve*`) lands in `[global.retention]` or `[volumes.retention]`; each target's
> policy (`target_preserve*`) lands in that target's `[volumes.targets.retention]`. A target
> that sets neither keeps every backup, exactly as btrbk's `target_preserve_min all` default
> does.
>
> **A minimum this tool cannot prune under is kept as more, and said.** btrbk with no schedule
> and a minimum of a day or less (`target_preserve_min no`, `snapshot_preserve_min latest`)
> keeps only the newest snapshot; this tool refuses a policy that prunes to the latest snapshot
> as a misconfiguration, so the importer writes the default schedule there instead and warns
> that it keeps **more** than btrbk did. A minimum it does not understand becomes `min = "all"`
> with a warning: nothing is deleted on ambiguous input.
>
> **The imported numbers are one higher than btrbk's, and the file says so.** Each generated
> retention block is preceded by a comment naming the btrbk lines it came from, and by the
> one-higher rule where a number was raised; the import's messages state the rule once. A
> minimum written one unit higher always contains btrbk's window: btrbk keeps while
> `delta_days <= N`, counting whole days from the start of the snapshot's day (from the hour,
> week, month or year for the other units), and the start of the Nth period back lies within
> N+1 whole units of any moment in the current one. A count written one higher keeps one more
> period than btrbk's 0..N. Measured against btrbk 0.32.7 at every hour of the day, on every
> day of the week and in four time zones: the imported minimum and the hourly and daily
> counts never delete a snapshot btrbk keeps.
>
> **Where the kept snapshot can still differ: the start of a week, month or year.** btrbk's
> weeks start on `preserve_day_of_week` (Sunday unless set), its months and years on the
> first such weekday, and its days at `preserve_hour_of_day`; the weekly, monthly and yearly
> buckets here are ISO weeks (Monday), calendar months and calendar years, and days start at
> midnight. The first snapshot of a btrbk week is its Sunday snapshot; the first of the ISO
> week is Monday's. With more than one snapshot a week the two tools therefore keep the same
> number of weekly, monthly and yearly representatives but not always the same ones, and a
> Sunday snapshot btrbk keeps as a week's first can be pruned here once it leaves the daily
> buckets and the minimum. The importer warns that `preserve_day_of_week` and
> `preserve_hour_of_day` are not carried. Where a particular old snapshot must survive, pin it
> with `snapshot_preserve *w` (`weekly = 999`) before migrating, or raise the daily count to
> cover the span.
>
> **Directives with no equivalent are warned, not dropped silently.** A `snapshot_preserve`
> value the importer cannot parse (e.g. `latest`) is warned rather than silently becoming a
> keep-nothing policy. **Always review the importer's warnings** after a migration.

**Important**: btrfs-backup-ng uses a simpler mental model:
1. `min` - Keep everything for at least this duration (`"all"`: for ever, whatever the buckets say)
2. Time buckets (hourly, daily, weekly, monthly, yearly) - Keep N snapshots per bucket, keeping
   the **oldest** snapshot in each bucket (the same first-of-interval representative btrbk uses)

A few semantics worth knowing when coming from btrbk:

- `min` with **month/year** units (`"1M"`, `"1y"`) is **calendar-aware** — `min = "1M"` is one
  calendar month (28–31 days), not a flat 30 days — so the minimum-retention window lines up with
  the monthly/yearly bucket boundaries.
- **Weekly** buckets use **ISO-8601** week numbering, so a week that straddles a calendar-year
  boundary (late Dec / early Jan) is counted as one week, matching btrbk/snapper.
- **`prune` safety.** On an interactive terminal, `btrfs-backup-ng prune` (see
  [CLI Reference](CLI-REFERENCE.md#prune)) shows its deletion plan and asks for confirmation
  before deleting (skip with `--yes` for cron/automation), and it **refuses** a degenerate policy
  that would keep only the latest snapshot (all buckets `0` with `min ≤ 1d`) unless you pass
  `--force` — a guard against a mistyped policy wiping your history.

### Volume and Subvolume Mapping

btrbk uses nested `volume`/`subvolume` structure:

```
volume /mnt/btr_pool
  subvolume home
  subvolume var
```

btrfs-backup-ng uses flat volume definitions with full paths:

```toml
[[volumes]]
path = "/mnt/btr_pool/home"

[[volumes]]
path = "/mnt/btr_pool/var"
```

### Target Mapping

**btrbk:**
```
volume /mnt/btr_pool
  subvolume home
    target /mnt/backup/home
    target ssh://backup@server/backups/home
```

**btrfs-backup-ng:**
```toml
[[volumes]]
path = "/mnt/btr_pool/home"

[[volumes.targets]]
path = "/mnt/backup/home"

[[volumes.targets]]
path = "ssh://backup@server:/backups/home"
```

### SSH Configuration Mapping

| btrbk | btrfs-backup-ng |
|-------|-----------------|
| `ssh_identity /path/to/key` | `ssh_key = "/path/to/key"` |
| `ssh_user backup` | Include in URL: `ssh://backup@host:/path` |
| `ssh_port 2222` | `ssh_port = 2222` |
| `backend btrfs-progs-sudo` | `ssh_sudo = true` |

### Stream Compression Mapping

btrbk's `stream_compress` compresses the send stream on its way over the wire.
btrfs-backup-ng calls the same thing `compress`, and the importer carries it
across:

| btrbk | btrfs-backup-ng | Notes |
|-------|-----------------|-------|
| `stream_compress zstd` | `compress = "zstd"` | |
| `stream_compress gzip` | `compress = "gzip"` | |
| `stream_compress pigz` | `compress = "pigz"` | |
| `stream_compress lz4` | `compress = "lz4"` | |
| `stream_compress lzo` | `compress = "lzop"` | btrbk names the format, this names the program |
| `stream_compress xz` | `compress = "xz"` | |
| `stream_compress bzip2` | `compress = "bzip2"` | |
| `stream_compress pbzip2` | `compress = "pbzip2"` | |
| `stream_compress no` | omit `compress` | |
| `stream_compress_level 15` | *(not carried over)* | The compressor runs at its default level |
| `stream_compress_threads 4` | *(not carried over)* | |
| `ssh_compression yes` | *(not carried over)* | That is ssh's own `-C`; set `Compression yes` in `~/.ssh/config`, or use `compress` to compress the stream itself |

Every destination accepts the same methods: `gzip`, `pigz`, `zstd`, `lz4`, `xz`,
`lzo` (also spelled `lzop`), `bzip2`, `pbzip2`. What differs is *where* the
compression happens:

- **btrfs targets** (`ssh://`, local): compressed before the wire and
  decompressed on the remote before `btrfs receive`. **The remote needs the
  decompressor installed**; `doctor` checks for it.
- **raw targets** (`raw://`, `raw+ssh://`): compressed at rest, with the method
  recorded in the `.meta` sidecar so a restore can reverse it.

Anything the importer cannot carry over is reported as a warning rather than
dropped silently, so `config import` output is worth reading.

### Raw Target Migration

btrbk's "raw targets" write btrfs send streams to files instead of using `btrfs receive`. This enables backups to non-btrfs filesystems (NFS, SMB, cloud storage) with optional compression and encryption.

btrfs-backup-ng fully supports raw targets for seamless migration:

| btrbk | btrfs-backup-ng |
|-------|-----------------|
| `raw_target_compress zstd` | `compress = "zstd"` |
| `raw_target_compress gzip` | `compress = "gzip"` |
| `raw_target_encrypt gpg` | `encrypt = "gpg"` |
| `raw_target_encrypt openssl_enc` | `encrypt = "openssl_enc"` |
| `gpg_recipient user@example.com` | `gpg_recipient = "user@example.com"` |
| `gpg_keyring /path/to/keyring` | `gpg_keyring = "/path/to/keyring"` |

**btrbk raw target example:**
```
volume /mnt/pool
  subvolume home
    raw_target_compress zstd
    raw_target_encrypt gpg
    gpg_recipient backup@example.com
    target /mnt/nas/backups/home
    target ssh://backup@server/backups/home
```

**btrfs-backup-ng equivalent:**
```toml
[[volumes]]
path = "/mnt/pool/home"

[[volumes.targets]]
path = "raw:///mnt/nas/backups/home"
compress = "zstd"
encrypt = "gpg"
gpg_recipient = "backup@example.com"

[[volumes.targets]]
path = "raw+ssh://backup@server/backups/home"
compress = "zstd"
encrypt = "gpg"
gpg_recipient = "backup@example.com"
```

The importer automatically:
- Detects `raw_target_compress` and `raw_target_encrypt` options
- Converts local targets to `raw://` URLs
- Converts SSH targets to `raw+ssh://` URLs
- Preserves GPG recipient and keyring settings

> **Note:** Raw targets are not limited to the regular `backup` command. The
> `snapper backup` subcommand accepts the same `raw://` and `raw+ssh://`
> destinations, so Snapper snapshots can be backed up to non-btrfs storage too.
> See [Snapper Integration](SNAPPER-INTEGRATION.md#raw-non-btrfs-targets).

#### Supported Compression Algorithms

All btrbk compression algorithms are supported:

| Algorithm | Extension | Notes |
|-----------|-----------|-------|
| `gzip` | `.gz` | Standard, widely available |
| `pigz` | `.gz` | Parallel gzip, faster on multi-core |
| `zstd` | `.zst` | Best balance of speed and ratio |
| `lz4` | `.lz4` | Fastest, lower compression ratio |
| `xz` | `.xz` | Best ratio, slowest |
| `lzo` | `.lzo` | Fast compression |
| `bzip2` | `.bz2` | Good ratio, slower |
| `pbzip2` | `.bz2` | Parallel bzip2 |

#### Encryption Methods

**GPG (recommended for new setups):**
```toml
[[volumes.targets]]
path = "raw:///mnt/backup"
encrypt = "gpg"
gpg_recipient = "backup@example.com"
```

**OpenSSL (for btrbk migration compatibility):**
```toml
[[volumes.targets]]
path = "raw:///mnt/backup"
encrypt = "openssl_enc"
```

For OpenSSL encryption, set the passphrase via environment variable:
```bash
# Compatible with btrbk's BTRBK_PASSPHRASE
export BTRFS_BACKUP_PASSPHRASE="your_passphrase"
# or
export BTRBK_PASSPHRASE="your_passphrase"
```

#### Raw Backup File Format

Raw backups create files with predictable naming:
```
/mnt/backup/home.20260110T120000.btrfs.zst.gpg      # Stream file
/mnt/backup/home.20260110T120000.btrfs.zst.gpg.meta # Metadata (JSON)
```

The metadata file tracks:
- Snapshot UUID for incremental chain validation
- Parent snapshot reference
- Compression and encryption settings
- Creation timestamp and file size

This format is compatible with btrbk's raw backups, allowing you to continue incremental chains from existing btrbk backups.

**btrbk:**
```
ssh_identity /root/.ssh/backup_key
ssh_user backup

volume /mnt/pool
  subvolume data
    target ssh://server/backups
      backend btrfs-progs-sudo
```

**btrfs-backup-ng:**
```toml
[[volumes]]
path = "/mnt/pool/data"

[[volumes.targets]]
path = "ssh://backup@server:/backups"
ssh_key = "/root/.ssh/backup_key"
ssh_sudo = true
```

### Snapshot Directory Mapping

**btrbk:**
```
snapshot_dir btrbk_snapshots

volume /mnt/pool
  subvolume home
```

**btrfs-backup-ng:**
```toml
[global]
snapshot_dir = "btrbk_snapshots"  # Or rename to ".snapshots"

[[volumes]]
path = "/mnt/pool/home"
```

### Common btrbk Pitfalls (That btrfs-backup-ng Avoids)

#### 1. Indentation Confusion

**btrbk problem**: Indentation is ignored but looks meaningful:
```
# This LOOKS like snapshot_preserve only applies to home,
# but it actually applies globally!
volume /mnt/pool
  snapshot_preserve 7d
  subvolume home
```

**btrfs-backup-ng solution**: TOML is explicit:
```toml
# Global retention
[global.retention]
daily = 7

# Or volume-specific
[[volumes]]
path = "/mnt/pool/home"
[volumes.retention]
daily = 7
```

#### 2. `subvolume .` Anti-pattern

**btrbk problem**: Using `subvolume .` is confusing and error-prone:
```
volume /mnt/pool/home
  subvolume .
```

**btrfs-backup-ng solution**: Just use the full path:
```toml
[[volumes]]
path = "/mnt/pool/home"
```

#### 3. Missing Snapshot Directories

**btrbk problem**: Cryptic errors when snapshot directory doesn't exist.

**btrfs-backup-ng solution**: Automatically creates snapshot directories.

#### 4. No Config Validation

**btrbk problem**: Errors only discovered at runtime.

**btrfs-backup-ng solution**: Validate before running:
```bash
btrfs-backup-ng config validate
```

## Command Mapping

| btrbk Command | btrfs-backup-ng Command |
|---------------|-------------------------|
| `btrbk run` | `btrfs-backup-ng run` |
| `btrbk snapshot` | `btrfs-backup-ng snapshot` |
| `btrbk resume` | `btrfs-backup-ng transfer` |
| `btrbk prune` | `btrfs-backup-ng prune` |
| `btrbk list` | `btrfs-backup-ng list` |
| `btrbk origin` | (not yet implemented) |
| `btrbk diff` | (not yet implemented) |
| `btrbk -n run` | `btrfs-backup-ng run --dry-run` |
| `btrbk -v run` | `btrfs-backup-ng -v run` |

## Systemd Timer Migration

btrfs-backup-ng provides a dedicated command to migrate from btrbk's systemd timer to btrfs-backup-ng's timer.

### Check Current Status

```bash
# See what btrbk units exist and their status
btrfs-backup-ng config migrate-systemd --dry-run
```

Example output:
```
── Systemd Migration ──

btrbk systemd units:
  btrbk.timer (enabled)
  btrbk.service (inactive)

No btrfs-backup-ng systemd units found.
Install with: btrfs-backup-ng systemd install

Dry run mode - no changes will be made.

Found 1 active btrbk unit(s):
  - btrbk.timer (enabled)
Would disable btrbk units (dry-run)
```

### Perform Migration

```bash
# Stop and disable btrbk timer, enable btrfs-backup-ng timer
sudo btrfs-backup-ng config migrate-systemd
```

This will:
1. Stop `btrbk.timer` if running
2. Disable `btrbk.timer`
3. Enable `btrfs-backup-ng.timer` (if installed)

### Install btrfs-backup-ng Timer First

If btrfs-backup-ng's systemd units aren't installed yet:

```bash
# Install with preset schedule
sudo btrfs-backup-ng install --timer=hourly

# Or with custom schedule (every 15 minutes)
sudo btrfs-backup-ng install --oncalendar='*:0/15'

# Then migrate
sudo btrfs-backup-ng config migrate-systemd
```

### Manual Timer Configuration

If you prefer manual setup, here's the equivalent:

**btrbk** timer:
```ini
# /etc/systemd/system/btrbk.timer
[Timer]
OnCalendar=hourly
```

**btrfs-backup-ng** equivalent:
```bash
sudo btrfs-backup-ng install --timer=hourly
```

Or for custom schedules:
```bash
# btrbk: OnCalendar=*:0/15
sudo btrfs-backup-ng install --oncalendar='*:0/15'
```

### Verify Migration

After migration, verify the timer status:

```bash
# Check btrbk is disabled
systemctl is-enabled btrbk.timer  # Should show "disabled"

# Check btrfs-backup-ng is enabled
systemctl is-enabled btrfs-backup-ng.timer  # Should show "enabled"

# Check timer schedule
systemctl list-timers btrfs-backup-ng.timer
```

## Coexistence During Migration

You can run both tools during migration:

1. Keep btrbk running on its schedule
2. Configure btrfs-backup-ng with different snapshot prefix
3. Test btrfs-backup-ng manually
4. Once satisfied, disable btrbk and enable btrfs-backup-ng timer

```toml
# Use different prefix during testing
[[volumes]]
path = "/home"
snapshot_prefix = "bbng-"  # Different from btrbk's prefix
```

## Example: Complete Migration

**Original btrbk.conf:**
```
snapshot_preserve_min   2d
snapshot_preserve       14d 4w 6m
target_preserve_min     2d
target_preserve         14d 4w 6m

ssh_identity /root/.ssh/backup_key

volume /mnt/btr_pool
  snapshot_dir .snapshots
  
  subvolume home
    target /mnt/backup/home
    target ssh://backup@nas/backups/home
      backend btrfs-progs-sudo
  
  subvolume var/log
    snapshot_preserve 7d 2w
    target /mnt/backup/var-log
```

**Equivalent btrfs-backup-ng config.toml:**
```toml
[global]
snapshot_dir = ".snapshots"

[global.retention]
# btrbk: snapshot_preserve 14d 4w 6m, snapshot_preserve_min 2d
# counts and minimum are one higher than btrbk's: its N keeps periods 0..N and its minimum is inclusive
min = "3d"
daily = 15
weekly = 5
monthly = 7

[[volumes]]
path = "/mnt/btr_pool/home"
snapshot_prefix = "home-"

[[volumes.targets]]
path = "/mnt/backup/home"

[volumes.targets.retention]
# btrbk: target_preserve 14d 4w 6m, target_preserve_min 2d
# counts and minimum are one higher than btrbk's: its N keeps periods 0..N and its minimum is inclusive
min = "3d"
daily = 15
weekly = 5
monthly = 7

[[volumes.targets]]
path = "ssh://backup@nas:/backups/home"
ssh_key = "/root/.ssh/backup_key"
ssh_sudo = true

[volumes.targets.retention]
# btrbk: target_preserve 14d 4w 6m, target_preserve_min 2d
# counts and minimum are one higher than btrbk's: its N keeps periods 0..N and its minimum is inclusive
min = "3d"
daily = 15
weekly = 5
monthly = 7

[[volumes]]
path = "/mnt/btr_pool/var/log"
snapshot_prefix = "var-log-"

[volumes.retention]
# btrbk: snapshot_preserve 7d 2w, snapshot_preserve_min 2d   (the global minimum, inherited)
# counts and minimum are one higher than btrbk's: its N keeps periods 0..N and its minimum is inclusive
min = "3d"
daily = 8
weekly = 3

[[volumes.targets]]
path = "/mnt/backup/var-log"

[volumes.targets.retention]
# btrbk: target_preserve 14d 4w 6m, target_preserve_min 2d
# counts and minimum are one higher than btrbk's: its N keeps periods 0..N and its minimum is inclusive
min = "3d"
daily = 15
weekly = 5
monthly = 7
```

Had the btrbk configuration set no `target_preserve_min`, every `[volumes.targets.retention]`
above would read `min = "all"`: btrbk keeps every backup on such a target, and so does the
imported configuration.

## Getting Help

If you encounter issues during migration:

1. Run with verbose output: `btrfs-backup-ng -v run`
2. Validate your config: `btrfs-backup-ng config validate`
3. Test with dry-run: `btrfs-backup-ng run --dry-run`
4. Check the [GitHub issues](https://github.com/berrym/btrfs-backup-ng/issues)
