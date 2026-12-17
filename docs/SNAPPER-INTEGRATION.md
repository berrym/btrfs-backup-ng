# Snapper Integration

btrfs-backup-ng provides seamless integration with [snapper](http://snapper.io/), the popular snapshot management tool for btrfs filesystems. This allows you to backup snapper-managed snapshots to local or remote destinations while preserving all metadata for restoration.

## Overview

### What is Snapper?

Snapper is a tool for managing btrfs snapshots. It creates automatic snapshots before and after system changes (like package installations), provides timeline-based snapshots, and handles snapshot cleanup. Many Linux distributions (openSUSE, Fedora, Arch) use snapper by default for system snapshot management.

### Why Use btrfs-backup-ng with Snapper?

While snapper manages local snapshots excellently, it doesn't handle offsite backups. btrfs-backup-ng fills this gap by:

- **Discovering** snapper configurations automatically
- **Backing up** snapper snapshots to local or remote destinations
- **Preserving** snapper metadata (info.xml) for full compatibility
- **Using incremental transfers** via btrfs send/receive for efficiency
- **Restoring** snapshots back into snapper-managed directories

### Key Design Principles

1. **Native directory layout**: Backups use snapper's `.snapshots/{num}/snapshot` structure
2. **Metadata preservation**: `info.xml` files are copied alongside snapshots
3. **Incremental efficiency**: Parent snapshots are detected for delta transfers
4. **Seamless restoration**: Restored snapshots integrate with existing snapper configs

## Quick Start

### 1. Detect Snapper Configurations

```bash
btrfs-backup-ng snapper detect
```

Output:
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

### 2. List Available Snapshots

```bash
btrfs-backup-ng snapper list --config root
```

Output:
```
Config: root (/)
------------------------------------------------------------
     NUM  TYPE    DATE                 DESCRIPTION
  ------  ------  -------------------  --------------------
     559  single  2026-01-08 14:30:00  timeline
     560  pre     2026-01-08 15:00:00  dnf install vim
     561  post    2026-01-08 15:01:00  dnf install vim
```

### 3. Backup Snapshots

```bash
# Local backup (btrfs destination)
btrfs-backup-ng snapper backup root /mnt/backup/root

# Remote backup via SSH (btrfs destination)
btrfs-backup-ng snapper backup root ssh://backup@server:/backups/root --ssh-sudo

# Raw stream to a local non-btrfs destination (USB, NFS, SMB)
btrfs-backup-ng snapper backup root raw:///mnt/usb/backups/root --compress zstd

# Raw stream to a remote non-btrfs destination over SSH
btrfs-backup-ng snapper backup root raw+ssh://backup@server/mnt/nas/root --compress zstd
```

`snapper backup` accepts the same destination schemes as the regular `backup`
command: a local path or `ssh://` for btrfs destinations, and `raw://` /
`raw+ssh://` for non-btrfs destinations (see [Raw Targets](CLI-REFERENCE.md#raw-targets)).

### 4. Check Backup Status

```bash
btrfs-backup-ng snapper status /mnt/backup/root
```

### 5. Restore When Needed

```bash
# List available backups
btrfs-backup-ng snapper restore /mnt/backup/root --list

# Restore specific snapshot
btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559
```

A restored snapshot lands in the config's `.snapshots/{N}/` and integrates with snapper —
but the snapper **daemon** caches its snapshot list, so restart it
(`sudo systemctl restart snapperd`, or reboot) after a restore before
`snapper diff`/`undochange`/rollback against it (the restore
command reminds you). To roll back, prefer snapper's own flow: boot the read-only
grub-btrfs entry, then `snapper rollback`. For a root-owned `raw+ssh://` backup written with
`--ssh-sudo`, pass `--ssh-sudo` to `restore` too.

## Configuration

### Using Config Files

For automated backups, create a TOML configuration:

```bash
# Generate config automatically
btrfs-backup-ng snapper generate-config --target ssh://backup@server:/backups -o config.toml
```

**Example configuration:**

```toml
[[volumes]]
path = "/"
source = "snapper"

[volumes.snapper]
config_name = "root"
include_types = ["single", "pre", "post"]
min_age = "1h"

[[volumes.targets]]
path = "ssh://backup@server:/backups/root"
ssh_sudo = true
compress = "zstd"
```

### Configuration Options

| Option | Description | Default |
|--------|-------------|---------|
| `config_name` | Snapper configuration name | Required |
| `include_types` | Snapshot types to backup | `["single", "pre", "post"]` |
| `exclude_cleanup` | Cleanup algorithms to skip | `[]` |
| `min_age` | Minimum age before backup | `"1h"` |

### Snapshot Types

Snapper creates different types of snapshots:

| Type | Description | When Created |
|------|-------------|--------------|
| `single` | Standalone snapshot | Timeline, manual |
| `pre` | Before a change | Before package operations |
| `post` | After a change | After package operations |

By default, all types are backed up. You can filter with `include_types`:

```toml
[volumes.snapper]
config_name = "root"
include_types = ["single"]  # Only timeline/manual snapshots
```

### Minimum Age

The `min_age` option prevents backing up snapshots that are too recent. This is useful because:

- Snapper may create temporary pre/post pairs during operations
- Very recent snapshots might be in an inconsistent state
- Reduces unnecessary transfers for short-lived snapshots

```toml
[volumes.snapper]
min_age = "1h"   # Wait 1 hour before backup
min_age = "30m"  # Wait 30 minutes
min_age = "0"    # Backup immediately (not recommended)
```

## Backup Directory Layout

Backups mirror snapper's native structure:

```
/mnt/backup/root/.snapshots/
├── 559/
│   ├── info.xml          # Snapper metadata
│   └── snapshot/         # btrfs subvolume
├── 560/
│   ├── info.xml
│   └── snapshot/
└── 561/
    ├── info.xml
    └── snapshot/
```

This layout ensures:

- Direct compatibility with snapper tools
- Easy manual inspection of backups
- Proper parent chain for incremental transfers
- Full metadata preservation

### info.xml Contents

Each snapshot's `info.xml` contains:

```xml
<?xml version="1.0"?>
<snapshot>
  <type>single</type>
  <num>559</num>
  <date>2026-01-08 14:30:00</date>
  <description>timeline</description>
  <cleanup>timeline</cleanup>
  <userdata>
    <key>important</key>
    <value>yes</value>
  </userdata>
</snapshot>
```

## Incremental Transfers

btrfs-backup-ng automatically detects parent snapshots for efficient incremental transfers:

```
Source                          Destination
/.snapshots/559/snapshot  --->  /backup/.snapshots/559/snapshot  (full)
/.snapshots/560/snapshot  --->  /backup/.snapshots/560/snapshot  (incremental from 559)
/.snapshots/561/snapshot  --->  /backup/.snapshots/561/snapshot  (incremental from 560)
```

### How It Works

1. **Scan the destination** for the slots it already holds and the identity
   (`received_uuid`) each carries
2. **Match by identity**, never by snapper number (snapper reuses numbers after
   a prune): a local snapshot whose copy is already there is skipped, and the
   newest older snapshot whose copy is there is the parent, unless the subvolume
   was rolled back since: then an older one from its own history is preferred
3. **Use it as the parent** for `btrfs send -p`, or send in full when there is none
4. **Check what arrived** after each transfer: the slot's `received_uuid` must be
   the identity the stream carried

### Transfer Progress

With `--progress` (default), you'll see real-time transfer status:

```
Backing up snapshot 561...
[################----] 80% | 1.2 GB/s | ETA: 0:02
```

## Restoration

### Listing Backups

Before restoring, list available backups:

```bash
btrfs-backup-ng snapper restore /mnt/backup/root --list
```

Output:
```
Snapper backups at /mnt/backup/root:

     NUM  TYPE    DATE                 DESCRIPTION
  ------  ------  -------------------  ------------------------------
     559  single  2026-01-08 14:30:00  timeline
     560  pre     2026-01-08 15:00:00  dnf install vim
     561  post    2026-01-08 15:01:00  dnf install vim

Total: 3 backup(s)
```

> **Command form.** `snapper restore` takes two **positional** arguments —
> `snapper restore SOURCE CONFIG` — where `SOURCE` is the backup location and `CONFIG`
> is the local snapper config to restore **into**. It is *not* `--config NAME`.
> Restoring writes into the local snapper store, so run it with `sudo` (or as root).

### Restoring Snapshots

```bash
# Restore a single snapshot by number into the local 'root' config
sudo btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559

# Restore several
sudo btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559 --snapshot 560

# Restore all
sudo btrfs-backup-ng snapper restore /mnt/backup/root root --all

# Preview without changing anything
sudo btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559 --dry-run
```

### Reused snapshot numbers on raw targets (and how to pick a specific backup)

Snapper **reuses** snapshot numbers after a prune. On a `raw://` / `raw+ssh://` target,
which accumulates backups over time, that means two retained backups can share the same
number — they differ only by the **date** embedded in their unique **backup name**
(`{config}-{number}-{timestamp}`, e.g. `root-559-20240101-120000`). `--list` shows a
**NAME** column when names are available:

```
     NUM  TYPE    DATE                 DESCRIPTION      NAME
  ------  ------  -------------------  ---------------  ------------------------
     559  single  2024-01-01 12:00:00  before upgrade   root-559-20240101-120000
     559  single  2024-06-01 09:30:00  before upgrade   root-559-20240601-093000
```

- **By number (default):** `--snapshot 559` restores the **newest** matching backup and
  prints a warning naming the ambiguity:
  ```
  WARNING  Multiple backups share number 559; restoring the newest
           (root-559-20240601-093000). Use --backup-name or --date to restore an older copy.
  ```
- **An older copy by exact name** (copy the NAME from `--list`):
  ```bash
  sudo btrfs-backup-ng snapper restore /mnt/backup/root root \
      --backup-name root-559-20240101-120000
  ```
- **An older copy by date** (a `YYYY-MM-DD[ HH:MM:SS]` prefix; an ISO-8601 `T` is also
  accepted):
  ```bash
  sudo btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559 --date 2024-01-01
  ```

`--date` is a *filter*, not a selector — combine it with `--snapshot`, `--backup-name`,
or `--all`.

### After a restore: refresh the snapper daemon

A restored snapshot is written **directly** into `.snapshots/{N}/` (not via
`snapper create`), so the snapper **daemon caches** its snapshot list and will not see the
new slot until it reloads — `snapper diff`/`undochange`/rollback may report *"Snapshot 'N'
not found"* immediately after a restore. A `snapper list` does not make it look again;
restarting the daemon does (or a reboot). The command prints a reminder:

```bash
sudo btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559
#   -> "Note: restart snapper's daemon ('systemctl restart snapperd', as root) or
#      reboot so it sees the restored snapshot(s) in config root before ..."

sudo systemctl restart snapperd   # the daemon reloads its snapshot list
snapper -c root diff 890..0   # now works against the restored slot (890 = new number)
```

The on-disk snapshot is complete and correct — only the daemon's in-memory view lags.
Restored slot directories use snapper's native `0755` permissions.

**To roll back**, prefer snapper's own flow: boot the read-only `grub-btrfs` entry for the
restored snapshot, then `snapper rollback`. (For bare-metal recovery to an arbitrary
subvolume without snapper, use the generic `btrfs-backup-ng restore` command instead.)

### Restoring from raw:// and raw+ssh:// targets

Raw backups restore the same way; the stream is decrypted/decompressed locally. If the
remote target was **written** with `--ssh-sudo` (its directory/streams are root-owned),
pass `--ssh-sudo` to `restore` as well — otherwise it reports an actionable permission
error instead of the backups:

```bash
sudo btrfs-backup-ng snapper restore \
    raw+ssh://backup@server/mnt/nas/root root --snapshot 559 --ssh-sudo
```

### How restoration works

A snapper restore is a transfer through the same planner and executor a backup
uses, with the roles swapped: the backup location is the source, the local
config's `.snapshots/` is the destination.

1. **Select** (by number → newest on a collision, or by exact `--backup-name` /
   `--date`). The selection is planned exactly as given; it is never expanded to
   a chain. `--all` selects everything.
2. **Read what the config already holds**, by identity: each slot's
   `received_uuid` against the identity the backup's stream carries. Snapper
   numbers are never compared, because snapper reuses them.
3. **Choose each increment's parent from the config.** A backup whose parent is
   already restored is received as an increment from that copy; one whose parent
   is not there is received **in full**. Onto empty recovery media,
   `--snapshot N` is one full send into slot 1.
4. **Receive into a `.snapshots/{N}.incoming/` temp**, check the copy there (it
   must be a subvolume whose `received_uuid` is the backup's identity), and
   publish it under the number that is free **at that moment**: the renumbered
   `info.xml` is written for that number and the directory is renamed to
   `.snapshots/{N}/` with a rename that cannot replace an existing entry. The
   config is live while the restore runs -- snapper's timeline or a manual
   `snapper create` may take a number meanwhile -- and that snapshot is never
   touched: the copy lands under the next free number and the report says
   which. A restore that fails mid-receive leaves no numbered slot and no
   `.incoming`; a copy that is not the backup's is not published. One restore
   runs into a config at a time: a second one started while the first runs is
   refused with the reason and restores nothing; a temp left by a restore that
   was killed is removed by the next restore into that config once it is older
   than the lock store's stale threshold, while a younger one is taken for a
   receive still arriving and that restore is refused rather than removing it.
5. **Pin the backup on its location** for the duration (`restore:<session>`,
   released if a transfer fails or the run is interrupted), so a prune on that
   location cannot delete what is being read: the pin is recorded on the
   location for every location type (local, `ssh://`, `raw://`, `raw+ssh://`),
   and the deletion of a snapper slot or a raw stream asks for it first. A
   location you can read but not write takes `--skip-remote-lock`; a medium
   mounted read-only needs nothing, since nothing can delete from it.

Every selected backup gets a **new** slot, present or not: snapper keeps every
snapshot, so a restore is never skipped as "already restored" (restoring 559
twice gives two slots). `info.xml` is snapper's own with only `<num>` changed,
so type, description, cleanup, **all userdata** and any element snapper wrote
(`<uid>`) survive verbatim, from one implementation for local, `ssh://` and raw
sources alike. `--dry-run` prints the plan the run would execute.

A `raw://` / `raw+ssh://` backup is the stream as written. An incremental
stream can only be received onto its parent, so an increment whose parent is
neither in the config nor selected is **refused before a byte moves** and no
slot is created; select the parent too, or restore it first.

With `--ssh-sudo` on an `ssh://` source whose sudoers grants NOPASSWD `btrfs`,
the restore runs unattended: the source is prepared like a backup target, so
the passwordless probe runs before the remote `btrfs send`. `--btrfs-debug`
puts `-vv` on the send and on the receive into the slot and logs every line.

## Remote Backups

### SSH Configuration

For remote backups, configure SSH access:

```toml
[[volumes.targets]]
path = "ssh://backup@server:/mnt/backups/root"
ssh_sudo = true
```

### Passwordless Sudo

On the remote server, configure passwordless sudo for btrfs commands:

```bash
# /etc/sudoers.d/btrfs-backup
backup ALL=(ALL) NOPASSWD: /usr/bin/btrfs
```

### SSH Agent

When running with sudo locally, preserve SSH agent:

```bash
sudo -E btrfs-backup-ng snapper backup root ssh://backup@server:/backups/root
```

### Raw (Non-btrfs) Targets

To back up snapper snapshots to a destination that is not btrfs (a USB drive,
NFS/SMB share, or cloud-mounted storage), use a raw target. The snapshot is
written as a `btrfs send` stream to a file, with optional compression, rather
than received into a subvolume:

```bash
# Local raw target
btrfs-backup-ng snapper backup root raw:///mnt/usb/backups/root --compress zstd

# Remote raw target over SSH
btrfs-backup-ng snapper backup root raw+ssh://backup@server/mnt/nas/root \
    --compress zstd --ssh-sudo
```

Raw targets support the same compression and encryption options as regular
backups; see [Raw Targets](CLI-REFERENCE.md#raw-targets) for the full list.

## Automated Backups

### With systemd Timer

Install the systemd timer:

```bash
sudo btrfs-backup-ng install --timer=hourly
```

Your config file should include snapper volumes:

```toml
# /etc/btrfs-backup-ng/config.toml

[[volumes]]
path = "/"
source = "snapper"

[volumes.snapper]
config_name = "root"
include_types = ["single", "pre", "post"]
min_age = "1h"

[[volumes.targets]]
path = "ssh://backup@server:/backups/root"
ssh_sudo = true
compress = "zstd"
```

### Verifying Timer

```bash
systemctl status btrfs-backup-ng.timer
journalctl -u btrfs-backup-ng.service -f
```

## Troubleshooting

### Snapper Not Found

```
Error: Snapper not found: snapper command not available
```

**Solution:** Install snapper:
```bash
# Fedora/RHEL
sudo dnf install snapper

# openSUSE
sudo zypper install snapper

# Arch
sudo pacman -S snapper
```

### No Configurations Found

```
No snapper configurations found.
```

**Solution:** Create a snapper configuration:
```bash
sudo snapper -c root create-config /
```

### Permission Denied

```
Error: Permission denied accessing /.snapshots
```

**Solution:** Run with sudo or configure appropriate permissions:
```bash
sudo btrfs-backup-ng snapper backup root /mnt/backup
```

### Incremental Transfer Failed

```
Error: Could not find parent subvolume
```

This occurs when the parent snapshot no longer exists locally. Solutions:

1. **Full transfer:** The tool will automatically fall back to full transfer
2. **Maintain parent chain:** Keep at least one local snapshot that matches a backup
3. **Use --no-incremental:** Force full transfers (slower but reliable)

### Remote Connection Failed

```
Error: SSH connection failed
```

Check:
1. SSH key authentication works: `ssh backup@server`
2. SSH agent is running: `ssh-add -l`
3. Preserve agent with sudo: `sudo -E btrfs-backup-ng ...`

## Best Practices

### 1. Regular Backup Schedule

Set up hourly or daily backups:
```bash
sudo btrfs-backup-ng install --timer=hourly
```

### 2. Filter Snapshot Types

Backup only what you need:
```toml
[volumes.snapper]
include_types = ["single"]  # Skip pre/post pairs
```

### 3. Use Compression for Remote

Enable compression for remote transfers:
```toml
[[volumes.targets]]
path = "ssh://backup@server:/backups/root"
compress = "zstd"
```

The stream is compressed before it goes over the wire and decompressed on the
remote host before `btrfs receive`, so it saves bandwidth without changing what
lands on the destination. Available methods: `gzip`, `zstd`, `lz4`, `pigz`,
`lzop`.

On a **raw** target (`raw://` / `raw+ssh://`) compression does something
different and also useful: the raw endpoint compresses the stream into its file
and records the method in the `.meta` sidecar, so the backup stays compressed
*at rest* and a restore reverses it. Raw supports a wider set, adding `xz`,
`lzo`, `bzip2` and `pbzip2`.

For a **local** btrfs target `compress` is skipped -- the stream would only be
decompressed again on the same machine.

Migrating from btrbk: `stream_compress` maps onto this option.

### 4. Monitor Backup Status

Regularly check backup health:
```bash
btrfs-backup-ng snapper status /mnt/backup/root
btrfs-backup-ng doctor --check transfers
```

### 5. Test Restoration

Periodically verify backups work:
```bash
# Dry run restore
btrfs-backup-ng snapper restore /mnt/backup/root root --snapshot 559 --dry-run
```

## See Also

- [CLI Reference](CLI-REFERENCE.md) - Complete command documentation
- [Migrating from btrbk](MIGRATING-FROM-BTRBK.md) - For btrbk users
- [Snapper Documentation](http://snapper.io/documentation.html) - Official snapper docs
