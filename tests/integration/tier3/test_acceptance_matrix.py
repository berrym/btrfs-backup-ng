"""Does each advertised feature actually work, against each advertised target?

One test per (source, target) pair, each driving the real CLI through a full
lifecycle -- backup, incremental, verify, prune, restore -- and asserting on the
destination rather than the exit code.

Baseline measured against master @33db51f on real hardware:

    native  -> local btrfs   all operations work
    native  -> ssh://        all operations work
    native  -> raw://        all operations work
    native  -> raw+ssh://    works (no ssh_sudo; a raw target needs no privilege)
    native  -> raw+ssh://    BROKEN when ssh_sudo is set: `sudo mkdir -p` refused
    snapper -> local btrfs   backup works
    snapper -> raw://        backup works
    snapper -> ssh://        BROKEN: `sudo sh` refused

Both broken cases share one cause: shelling out to a NON-btrfs binary under
sudo. The remote sudoers policy this project documents grants /usr/bin/btrfs
and nothing else, so `sudo mkdir` and `sudo sh` are refused.

Note on ssh_sudo: it is required for ssh:// (btrfs receive needs root) and
unnecessary for raw:// and raw+ssh:// (writing a stream file does not). Setting
it on a raw target used to break that target; it now elevates only where
elevation is actually needed, so the option is safe to set anywhere. An earlier
draft of this file marked plain raw+ssh as broken; that was a harness error,
not a product one.

Known-broken cells are marked xfail(strict=True) rather than left failing, so
this file stays green while remaining an accurate inventory: the moment a fix
makes one pass, XPASS fails the run and the marker must be removed. Do not
relax a marker to make a run green -- that is the failure mode this suite
exists to prevent. There are currently no such cells.
"""

from __future__ import annotations

import hashlib
import json
import re
import shutil
from pathlib import Path
import shlex
import struct
import subprocess

import pytest

from .conftest import (
    DELTA_BYTES,
    assert_payload_restored,
    lifecycle,
    requires_container,
    requires_local,
    requires_raw_remote,
    requires_remote,
    requires_snapper,
    sh,
    snapper_lifecycle,
)

pytestmark = [pytest.mark.tier3, requires_local]

#: Recorded here as an untested hypothesis, then RESOLVED. ssh.py's compressed
#: receive did elevate a shell under ssh_sudo without passwordless sudo, which a
#: btrfs-only sudoers policy refuses; it now scopes sudo to the btrfs binary on
#: every path, and TestSudoersPolicies below exercises the emitted command
#: against six policies on three remote shells. Nothing here is unverified any
#: more -- the note is kept only so the resolution is legible to anyone who read
#: the earlier version.


# --------------------------------------------------------------------------- #
# native source
# --------------------------------------------------------------------------- #
class TestNativeSource:
    def test_local_btrfs(self, rig):
        cfg = rig.write_config(
            rig.root / "cfg-native-local.toml", f'path = "{rig.dst}"', prefix="t3loc-"
        )
        res = lifecycle(rig, cfg, location=str(rig.dst), prefix="t3loc-")

        assert res["backup_rc"] == 0, res["backup_out"]
        assert rig.local_btrfs_subvols(rig.dst), "backup produced no subvolume"
        assert res["verify_rc"] == 0, res["verify_out"]
        assert res["prune_rc"] == 0
        assert_payload_restored(res["restore_dest"], rig.payload)

    def test_raw_local(self, rig):
        cfg = rig.write_config(
            rig.root / "cfg-native-raw.toml",
            f'path = "raw://{rig.raw}"',
            prefix="t3raw-",
        )
        res = lifecycle(rig, cfg, location=f"raw://{rig.raw}", prefix="t3raw-")

        assert res["backup_rc"] == 0, res["backup_out"]
        assert rig.local_raw_streams(rig.raw), "backup produced no stream file"
        assert res["verify_rc"] == 0, res["verify_out"]
        assert_payload_restored(res["restore_dest"], rig.payload)

    @requires_remote
    def test_ssh(self, rig):
        from .conftest import REMOTE_SPEC

        loc = f"ssh://{REMOTE_SPEC}:{rig.remote_base}/btrfs"
        cfg = rig.write_config(
            rig.root / "cfg-native-ssh.toml",
            f'path = "{loc}"\nssh_sudo = true',
            prefix="t3ssh-",
        )
        res = lifecycle(
            rig, cfg, location=loc, prefix="t3ssh-", extra_args=("--ssh-sudo",)
        )

        assert res["backup_rc"] == 0, res["backup_out"]
        assert rig.remote_btrfs_subvols(f"{rig.remote_base}/btrfs"), (
            "nothing landed remotely"
        )
        assert res["verify_rc"] == 0, res["verify_out"]
        assert_payload_restored(res["restore_dest"], rig.payload)

    @requires_remote
    def test_raw_over_ssh(self, rig):
        """A raw target writes a plain file, so it needs no remote privilege.

        Deliberately no ssh_sudo: the destination is an ordinary directory owned
        by the connecting user, and nothing in the raw path requires root.
        """
        from .conftest import REMOTE_SPEC

        loc = f"raw+ssh://{REMOTE_SPEC}:{rig.remote_base}/raw"
        cfg = rig.write_config(
            rig.root / "cfg-native-rawssh.toml", f'path = "{loc}"', prefix="t3rsh-"
        )
        res = lifecycle(rig, cfg, location=loc, prefix="t3rsh-")

        assert res["backup_rc"] == 0, res["backup_out"]
        assert rig.remote_raw_streams(f"{rig.remote_base}/raw"), (
            "nothing landed remotely"
        )
        assert_payload_restored(res["restore_dest"], rig.payload)

    @requires_remote
    def test_raw_over_ssh_with_ssh_sudo(self, rig):
        """Setting ssh_sudo on a raw target must not break it.

        A raw target needs no privilege, but ssh_sudo is a documented target
        option and an operator may reasonably set it. _prepare used to run every
        remote command under sudo, starting with `mkdir -p`, which the btrfs-only
        sudoers policy the README documents refuses -- so a valid config failed
        against the very policy the project tells people to install.

        ssh_sudo now means "elevate if elevation is needed": the destination is
        probed as the login user first, and when it is writable no file
        operation elevates. This ran as an xfail against a btrfs-only sudoers
        policy until that landed.
        """
        from .conftest import REMOTE_SPEC

        loc = f"raw+ssh://{REMOTE_SPEC}:{rig.remote_base}/raw"
        cfg = rig.write_config(
            rig.root / "cfg-native-rawssh-sudo.toml",
            f'path = "{loc}"\nssh_sudo = true',
            prefix="t3rss-",
        )
        r = rig.cli("run", config=cfg)

        assert r.returncode == 0, (r.stdout + r.stderr)[-800:]
        assert rig.remote_raw_streams(f"{rig.remote_base}/raw"), "nothing landed"


# --------------------------------------------------------------------------- #
# an explicit empty snapshot prefix
# --------------------------------------------------------------------------- #
class TestAnExplicitEmptyPrefix:
    """snapshot_prefix = "" is a supported choice: bare-timestamp names.

    Issue #6. The config layer honours it and the reporter was told so, but
    restore's prefix inference treated "" as "nobody said" -- the only falsy
    prefix -- and silently replaced it. Pinned here on real hardware because it
    is the whole lifecycle that has to work under it, not just the parser: the
    snapshot has to be CREATED with a bare name, transferred, found again at the
    destination, and restored.
    """

    def test_the_whole_cycle_under_a_bare_timestamp_name(self, rig):
        cfg = rig.write_config(
            rig.root / "cfg-empty-prefix.toml",
            f'path = "{rig.dst / "bare"}"',
            prefix="",
            snapshot_dir="snapshots-bare-local",
        )
        res = lifecycle(rig, cfg, location=str(rig.dst / "bare"), prefix="")

        assert res["backup_rc"] == 0, res["backup_out"]

        # EVERY name here is bare. This cell owns its destination, so there is
        # no prefixed sibling to excuse a derived name -- the weaker "at least
        # one is bare" was a concession to a shared destination that also made
        # the increment unprovable, since an empty prefix is not a filter and
        # the restore could return another cell's snapshot.
        #
        # Basenames: both subvol helpers return the `path` field of
        # `btrfs subvolume list`, which is a path relative to the filesystem
        # root ("@home/operator/.../t3ssh-...") rather than a bare name.
        # `btrfs subvolume list -o` scopes to the CONTAINING SUBVOLUME, not
        # the directory argument -- the trap endpoint/ssh.py documents -- so
        # the raw listing includes every sibling cell's snapshot on this
        # filesystem. Filter to entries whose fs-relative path lives under
        # bare/ before judging their names, or the strengthened assert below
        # fails on a sibling's prefixed snapshot (measured: t3loc-* leaked in).
        landed = [
            n.rsplit("/", 1)[-1]
            for n in rig.local_btrfs_subvols(rig.dst / "bare")
            if n.startswith("bare/") or "/bare/" in n
        ]
        assert landed, "nothing landed at the destination"
        derived = [n for n in landed if not n[:1].isdigit()]
        assert not derived, (
            f"a non-bare name at the destination: {derived} -- an empty prefix "
            "was replaced by a derived one"
        )

        assert_payload_restored(res["restore_dest"], rig.payload)

    @requires_remote
    def test_the_same_over_ssh(self, rig):
        from .conftest import REMOTE_SPEC

        loc = f"ssh://{REMOTE_SPEC}:{rig.remote_base}/btrfs-bare"
        cfg = rig.write_config(
            rig.root / "cfg-empty-prefix-ssh.toml",
            # ssh_sudo, as every other ssh:// cell does: btrfs on the remote
            # needs root for both `subvolume list` and `receive`, which is what
            # the README's NOPASSWD sudoers entry is for. Without it this cell
            # was exercising an unsupported configuration and failing on that
            # rather than on the prefix.
            f'path = "{loc}"\nssh_sudo = true',
            prefix="",
            snapshot_dir="snapshots-bare-ssh",
        )
        # --ssh-sudo, matching this cell's own `ssh_sudo = true`: `btrfs
        # subvolume list` needs root on the remote, so without it the restore
        # leg cannot enumerate and exits 1. It went unnoticed while the restore
        # return code was discarded and the payload check was satisfied by the
        # sibling cell's artifacts at a shared destination.
        res = lifecycle(rig, cfg, location=loc, prefix="", extra_args=("--ssh-sudo",))

        assert res["backup_rc"] == 0, res["backup_out"]
        # Same -o scoping trap as the local cell, plus this listing still
        # pointed at the OLD shared /btrfs directory after the destination
        # moved to /btrfs-bare -- it passed only because -o enumerates the
        # whole containing subvolume, which happened to include both. List
        # the cell's own destination and filter to it, then hold the same
        # every-name-bare bar as the local cell.
        landed = [
            n.rsplit("/", 1)[-1]
            for n in rig.remote_btrfs_subvols(f"{rig.remote_base}/btrfs-bare")
            if "btrfs-bare/" in n
        ]
        assert landed, "nothing landed on the remote"
        derived = [n for n in landed if not n[:1].isdigit()]
        assert not derived, (
            f"a non-bare name on the remote: {derived} -- an empty prefix "
            "was replaced by a derived one"
        )

        assert_payload_restored(res["restore_dest"], rig.payload)


# --------------------------------------------------------------------------- #
# a target that is not Linux and not btrfs
# --------------------------------------------------------------------------- #
class TestForeignRawTarget:
    """raw+ssh against a host that shares none of this one's assumptions.

    A raw target stores plain files, so it need not be btrfs, need not grant
    sudo, and need not be Linux. That is exactly what makes it the cell worth
    having: on a macOS/APFS box `stat -c` does not exist, /bin/sh is not GNU,
    df's columns sit in different places, and any code that asked the LOCAL
    filesystem about the target fails visibly instead of quietly answering about
    the wrong machine.

    Measured before the fix on this axis: get_space_info returned this host's
    free space rather than the target's, and restore could not find a stream
    that was plainly there.
    """

    @requires_raw_remote
    def test_backup_and_restore_against_a_foreign_host(self, rig):
        from .conftest import RAW_REMOTE_SPEC

        dest = f"{rig.raw_remote_base}/raw"
        loc = f"raw+ssh://{RAW_REMOTE_SPEC}:{dest}"
        cfg = rig.write_config(
            rig.root / "cfg-foreign-raw.toml", f'path = "{loc}"', prefix="t3frn-"
        )
        res = lifecycle(rig, cfg, location=loc, prefix="t3frn-")

        assert res["backup_rc"] == 0, res["backup_out"]
        streams = rig.foreign_raw_streams(dest)
        assert streams, "nothing landed on the foreign target"

        # The restore is the assertion that matters: it reads the stream back
        # ACROSS the link and decodes it here. Checking the exit code would have
        # passed while the destination held only a bookkeeping directory.
        assert_payload_restored(res["restore_dest"], rig.payload)

    @requires_raw_remote
    def test_a_receive_whose_ssh_floods_stderr_still_finishes(self, rig):
        """The raw+ssh receive pipeline's last stage is ssh, and its stderr
        was a pipe nobody read: an ssh that said more than the 64 KiB pipe
        holds blocked, and the stall detector killed a healthy transfer.
        Here the ssh the product finds on PATH writes 1 MiB to stderr before
        handing over to the real one, through the real CLI to the real
        foreign host; the stream still lands and restores."""
        import os
        import shutil

        from .conftest import RAW_REMOTE_SPEC, raw_remote_sh

        real_ssh = shutil.which("ssh")
        assert real_ssh, "no ssh on the runner"
        wrapper_dir = rig.root / "ssh-flood-bin"
        wrapper_dir.mkdir(exist_ok=True)
        wrapper = wrapper_dir / "ssh"
        wrapper.write_text(
            "#!/bin/sh\n"
            "head -c 1048576 /dev/zero | tr '\\0' v >&2\n"
            f'exec {shlex.quote(real_ssh)} "$@"\n'
        )
        wrapper.chmod(0o755)
        dest = f"{rig.raw_remote_base}/raw-flood"
        raw_remote_sh(f"mkdir -p '{dest}'")
        loc = f"raw+ssh://{RAW_REMOTE_SPEC}:{dest}"
        cfg = rig.write_config(
            rig.root / "cfg-foreign-flood.toml", f'path = "{loc}"', prefix="t3fld-"
        )
        env = {**os.environ, "PATH": f"{wrapper_dir}:{os.environ['PATH']}"}
        r = rig.cli("run", config=cfg, env=env, timeout=300)
        out = r.stdout + r.stderr
        assert r.returncode == 0, out[-3000:]
        assert "stall" not in out.lower(), out[-3000:]
        streams = rig.foreign_raw_streams(dest)
        assert streams, "nothing landed on the foreign target"

    @requires_raw_remote
    def test_the_published_stream_is_not_world_readable(self, rig):
        """The stream is the most sensitive file this tool writes. A remote
        `cat >` left it at the target's umask, typically 0644, while the .meta
        sidecar beside it was chmod'd 600."""
        from .conftest import RAW_REMOTE_SPEC

        dest = f"{rig.raw_remote_base}/raw"
        loc = f"raw+ssh://{RAW_REMOTE_SPEC}:{dest}"
        cfg = rig.write_config(
            rig.root / "cfg-foreign-mode.toml", f'path = "{loc}"', prefix="t3mode-"
        )
        assert rig.cli("run", config=cfg).returncode == 0

        streams = rig.foreign_raw_streams(dest)
        assert streams, "nothing landed on the foreign target"
        for name in streams:
            assert rig.foreign_mode(f"{dest}/{name}") == "600", (
                f"{name} is readable by other users on the target"
            )

    @requires_raw_remote
    def test_the_space_check_measures_the_target_not_this_host(self, rig):
        """The pre-transfer space check and `estimate` both read this figure.
        Taken from os.statvfs here, it described the machine being backed UP, so
        a full target passed the check and the transfer ran until it ran out."""
        import os as _os

        from btrfs_backup_ng.endpoint.raw import SSHRawEndpoint

        from .conftest import RAW_REMOTE_SPEC, raw_remote_sh

        dest = f"{rig.raw_remote_base}/raw"
        host = RAW_REMOTE_SPEC.split("@")[-1]
        user = RAW_REMOTE_SPEC.split("@")[0] if "@" in RAW_REMOTE_SPEC else None
        endpoint = SSHRawEndpoint(
            config={"path": dest, "hostname": host, "username": user}
        )
        info = endpoint.get_space_info()

        truth = raw_remote_sh(f"df -Pk '{dest}' | tail -1").stdout.split()
        # Total is stable and compared exactly. AVAILABLE is not: it is a live
        # figure on a machine doing other things, and the two df calls are
        # seconds apart -- an exact match failed on a 680 KiB drift. The point of
        # this cell is which HOST answered, so the tolerance is generous and the
        # assertion below is the one that carries the meaning.
        assert info.total_bytes // 1024 == int(truth[1])
        drift = abs(info.available_bytes // 1024 - int(truth[3]))
        assert drift < 1024 * 1024, (
            f"available space differs from the target's own df by {drift} KiB, "
            "which is more than ordinary drift"
        )

        here = _os.statvfs("/")
        assert info.total_bytes != here.f_blocks * here.f_frsize, (
            "the reported size equals this host's root filesystem"
        )


# --------------------------------------------------------------------------- #
# sudoers policy -- the axis no physical host in this suite can represent
# --------------------------------------------------------------------------- #
class TestSudoersPolicies:
    """`ssh_sudo` without passwordless sudo, against real sudoers policies.

    .70 has NOPASSWD for btrfs, so it can never reach the password-sudo branch,
    and giving it a password-only policy would mean editing /etc/sudoers on a
    machine someone else relies on. A throwaway container is the only honest way
    to cover these, and it is where the defect was found: the compressed receive
    elevated a SHELL (`sudo -S sh -c '<decompress> | btrfs receive'`), which the
    btrfs-only sudoers recipe in this project's own README refuses.

    The command under test is the one the code actually emits, not a
    reconstruction -- a hand-written approximation passed while the real string
    failed, because it lacked the backgrounding that moves sudo's credential
    ticket to a different parent pid.
    """

    #: (label, sudoers body, must the payload arrive?)
    # (label, sudoers, must_arrive, asks_for_password). A host whose rule wants a
    # password takes the prefixed path and `sudo -S` prompts on stderr; only a
    # NOPASSWD rule takes the scoped `sudo -n` path and prompts for nothing.
    # Asserting the prompt is what tells the two paths apart: both deliver.
    # None: not asserted -- with no rights, sudo prompts first and refuses
    # after, sudo-rs refuses without prompting.
    POLICIES = [
        ("full-sudo-caching", "bbng ALL=(ALL) ALL", True, True),
        ("btrfs-only-caching", "bbng ALL=(ALL) /usr/bin/btrfs", True, True),
        (
            "full-sudo-no-caching",
            "bbng ALL=(ALL) ALL\nDefaults:bbng timestamp_timeout=0",
            True,
            True,
        ),
        # Was the one policy nothing could serve: sudo wants the password for
        # every invocation while stdin carries the stream. Fixed by decompressing
        # unelevated and prefixing that output with the password line.
        (
            "btrfs-only-no-caching",
            "bbng ALL=(ALL) /usr/bin/btrfs\nDefaults:bbng timestamp_timeout=0",
            True,
            True,
        ),
        ("btrfs-only-nopasswd", "bbng ALL=(ALL) NOPASSWD: /usr/bin/btrfs", True, False),
        # A host that grants nothing useful must FAIL, and fail loudly. Without
        # this the table could be satisfied by a command that elevated
        # everything, which is the defect these cells exist to prevent.
        ("no-sudo-rights", "bbng ALL=(ALL) /bin/false", False, None),
    ]

    #: /bin/sh differs across these three, and this project has shipped two bugs
    #: from exactly that difference.
    # ubuntu:26.04 for its uutils dd, which reads a zero-padded count as octal.
    IMAGES = ["fedora:latest", "debian:stable-slim", "alpine:latest", "ubuntu:26.04"]
    # Longer than nine bytes, so a count read as octal ("0010" -> 8) shows.
    PASSWORD = "hunter2-and-more"

    @requires_container
    @pytest.mark.parametrize("image", IMAGES)
    @pytest.mark.parametrize("label,sudoers,must_arrive,asks_for_password", POLICIES)
    def test_the_emitted_receive_command_under_a_sudoers_policy(
        self, tmp_path, image, label, sudoers, must_arrive, asks_for_password
    ):
        from btrfs_backup_ng.endpoint.ssh import (
            _build_receive_command,
            _frame_sudo_password,
        )

        from .conftest import run_in_container

        emitted = _build_receive_command(
            "/backup/dest", use_sudo=True, password_on_stdin=True, decompress="gzip"
        )
        # Sent exactly as the product sends it to a compressed receive.
        frame = _frame_sudo_password(self.PASSWORD)
        command_file = tmp_path / "emitted.txt"
        command_file.write_text(emitted)

        script = r"""
set -e
if command -v dnf >/dev/null 2>&1; then
    dnf -q -y install sudo shadow-utils util-linux gzip >/dev/null 2>&1
elif command -v apk >/dev/null 2>&1; then
    apk add --quiet sudo shadow util-linux gzip >/dev/null 2>&1
else
    apt-get -qq update >/dev/null 2>&1
    apt-get -qq install -y sudo gzip >/dev/null 2>&1
fi
useradd -m bbng 2>/dev/null || adduser -D bbng 2>/dev/null
printf 'bbng:%s\n' "$PW" | chpasswd
mkdir -p /backup
cat > /usr/bin/btrfs <<'STUB'
#!/bin/sh
case "${1:-}" in --version) echo "btrfs-progs v6.17"; exit 0;; esac
cat > /tmp/received.bin
STUB
chmod 755 /usr/bin/btrfs
printf 'PAYLOAD-BYTES-THAT-MUST-SURVIVE
' | gzip > /tmp/data.gz
printf '%b
' "$SUDOERS" > /etc/sudoers.d/bbng
chmod 440 /etc/sudoers.d/bbng
CMD=$(cat /emitted.txt)
{ printf '%s' "$PW_FRAME"; cat /tmp/data.gz; } | runuser -u bbng -- sh -c "$CMD" >/dev/null 2>/tmp/err.txt || true
echo "DELIVERED:$(cat /tmp/received.bin 2>/dev/null || echo NOTHING)"
# "[sudo] password for bbng:" from sudo, "[sudo: authenticate] Password:" from sudo-rs.
if grep -qiE 'password for|Password:' /tmp/err.txt; then echo "PROMPTED:yes"; else echo "PROMPTED:no"; fi
echo "STDERR:$(tr '\n' ' ' < /tmp/err.txt)"
"""
        result = run_in_container(
            image,
            f"SUDOERS={shlex.quote(sudoers)}; PW={shlex.quote(self.PASSWORD)}; "
            f"PW_FRAME={shlex.quote(frame)}; {script}",
            mounts={str(command_file): "/emitted.txt"},
        )
        arrived = "DELIVERED:PAYLOAD-BYTES-THAT-MUST-SURVIVE" in result.stdout
        detail = f"stdout: {result.stdout[-1500:]}\nstderr: {result.stderr[-1500:]}"

        if asks_for_password is not None:
            assert ("PROMPTED:yes" in result.stdout) == asks_for_password, (
                f"{image} / {label}: expected the sudo password prompt "
                f"{'present' if asks_for_password else 'absent'}, so the "
                f"{'prefixed' if asks_for_password else 'scoped'} path did not "
                f"run.\n{detail}"
            )
        if must_arrive:
            assert arrived, f"{image} / {label}: the backup did not arrive.\n{detail}"
        else:
            assert not arrived, (
                f"{image} / {label} now works. That is good news, but this cell "
                "pins it as unreachable -- confirm why and update the policy table."
            )


class TestCompressedRestoreSendUnderEachShell:
    """The remote half of a compressed ssh:// restore, run by the shells it meets.

    ``--compress`` on an ssh:// restore source runs ``btrfs send | <compressor>``
    on the REMOTE and must exit with the send's status, not the compressor's --
    otherwise a failing send comes back as the compressor's 0 and an empty
    stream. The construction that does it (fd duplication inside a command
    substitution) is exactly the kind of shell detail that has differed between
    bash, dash and busybox ash before, so it is run here under all three, as
    the command the endpoint emits: ``_build_remote_command`` for the sudo
    prefix, ``_compressed_send_script`` around it, as a non-root user whose
    sudoers grants btrfs. ``btrfs`` is a stub that writes a known payload and
    exits with a chosen status.
    """

    CASES = [
        # label, sudoers, passwordless, stub exit, expected exit, payload arrives
        (
            "nopasswd",
            "bbng ALL=(ALL) NOPASSWD: /usr/bin/btrfs",
            True,
            0,
            0,
            True,
        ),
        (
            "password-on-stdin",
            "bbng ALL=(ALL) /usr/bin/btrfs",
            False,
            0,
            0,
            True,
        ),
        (
            "send-fails",
            "bbng ALL=(ALL) NOPASSWD: /usr/bin/btrfs",
            True,
            3,
            3,
            False,
        ),
    ]

    IMAGES = TestSudoersPolicies.IMAGES

    #: What /bin/sh must resolve to in each image, so a base image that changes
    #: its shell cannot silently drop the dash or busybox axis.
    SHELLS = {
        "fedora:latest": "bash",
        "debian:stable-slim": "dash",
        "alpine:latest": "busybox",
        "ubuntu:26.04": "dash",
    }

    @requires_container
    @pytest.mark.parametrize("image", IMAGES)
    @pytest.mark.parametrize(
        "label,sudoers,passwordless,stub_rc,expected_rc,arrives", CASES
    )
    def test_the_emitted_compressed_send(
        self,
        tmp_path,
        image,
        label,
        sudoers,
        passwordless,
        stub_rc,
        expected_rc,
        arrives,
    ):
        from btrfs_backup_ng.core.transfer import COMPRESSION_PROGRAMS
        from btrfs_backup_ng.endpoint.ssh import SSHEndpoint, _compressed_send_script

        from .conftest import run_in_container

        endpoint = SSHEndpoint.__new__(SSHEndpoint)
        endpoint.config = {"ssh_sudo": True, "passwordless": passwordless}
        remote_cmd = endpoint._build_remote_command(["btrfs", "send", "/backup/snap-1"])
        assert ("-S" in remote_cmd) is (not passwordless)
        remote_send = " ".join(shlex.quote(a) for a in remote_cmd)
        compressor = " ".join(COMPRESSION_PROGRAMS["gzip"]["compress"])
        emitted = _compressed_send_script(remote_send, compressor)
        command_file = tmp_path / "emitted.txt"
        command_file.write_text(emitted)

        script = r"""
set -e
if command -v dnf >/dev/null 2>&1; then
    dnf -q -y install sudo shadow-utils util-linux gzip >/dev/null 2>&1
elif command -v apk >/dev/null 2>&1; then
    apk add --quiet sudo shadow util-linux gzip >/dev/null 2>&1
else
    apt-get -qq update >/dev/null 2>&1
    apt-get -qq install -y sudo gzip >/dev/null 2>&1
fi
useradd -m bbng 2>/dev/null || adduser -D bbng 2>/dev/null
echo 'bbng:hunter2' | chpasswd
cat > /usr/bin/btrfs <<STUB
#!/bin/sh
printf 'SEND-STREAM-PAYLOAD\n'
exit $STUB_RC
STUB
chmod 755 /usr/bin/btrfs
printf '%b\n' "$SUDOERS" > /etc/sudoers.d/bbng
chmod 440 /etc/sudoers.d/bbng
echo "SHELL:$(readlink -f /bin/sh)"
CMD=$(cat /emitted.txt)
set +e
printf 'hunter2\n' | runuser -u bbng -- sh -c "$CMD" > /tmp/out.gz 2>/tmp/err.txt
echo "RC:$?"
echo "GOT:$(gzip -dc < /tmp/out.gz 2>/dev/null)"
echo "ERR:$(tr '\n' ' ' < /tmp/err.txt)"
"""
        result = run_in_container(
            image,
            f"SUDOERS={shlex.quote(sudoers)}; STUB_RC={stub_rc}; {script}",
            mounts={str(command_file): "/emitted.txt"},
        )
        detail = (
            f"{image} / {label}\nemitted: {emitted}\n"
            f"stdout: {result.stdout[-1500:]}\nstderr: {result.stderr[-1500:]}"
        )
        assert "RC:" in result.stdout, f"the container never ran the command\n{detail}"
        assert (
            "SHELL:" in result.stdout
            and self.SHELLS[image]
            in (result.stdout.split("SHELL:", 1)[1].splitlines()[0])
        ), detail
        assert f"RC:{expected_rc}\n" in result.stdout, detail
        if arrives:
            assert "GOT:SEND-STREAM-PAYLOAD" in result.stdout, detail


# --------------------------------------------------------------------------- #
# restore honesty -- independent of any one target
# --------------------------------------------------------------------------- #
class TestAMissingLocationIsNeverEmpty:
    """A backup location that cannot be enumerated must never read as empty.

    "No snapshots found" from an unmounted drive is how an operator concludes
    their backups are gone -- at the disaster-recovery moment. Locally the
    refusal is layered (prepare() first, then the listing primitive itself);
    remotely the ssh listing carries the same contract. Both must also create
    NOTHING: a read that builds the mount point on the root filesystem turns
    the next backup into full re-sends landing on the wrong filesystem.
    """

    def test_a_missing_local_location_refuses_and_creates_nothing(self, rig):
        missing = rig.root / "never-mounted" / "backups"
        assert not missing.exists()

        r = rig.cli("restore", "--list", str(missing))

        assert r.returncode != 0, (
            f"restore --list exited {r.returncode} for a location that does "
            f"not exist; output: {(r.stdout + r.stderr)[-500:]}"
        )
        assert not (rig.root / "never-mounted").exists(), (
            "a READ created the missing location"
        )

    @requires_remote
    def test_a_missing_remote_location_refuses_and_creates_nothing(self, rig):
        from .conftest import REMOTE_SPEC, remote_sh

        remote_missing = f"{rig.remote_base}/never-mounted/backups"
        loc = f"ssh://{REMOTE_SPEC}:{remote_missing}"

        r = rig.cli("restore", "--list", loc, "--ssh-sudo")

        assert r.returncode != 0, (
            f"restore --list exited {r.returncode} for a remote location that "
            f"does not exist; output: {(r.stdout + r.stderr)[-500:]}"
        )
        probe = remote_sh(
            f"test -d {rig.remote_base}/never-mounted && echo CREATED || echo ABSENT"
        )
        assert "ABSENT" in probe.stdout, (
            "a READ created the missing location on the remote"
        )


class TestARemoteDestinationIsNeverCreated:
    """The 34904c6 rule, extended to remote: a transfer pointed at a missing
    remote destination refuses -- naming the remedy -- and creates NOTHING on
    the far side. Before this, ssh:// send_receive ran a remote `mkdir -p` at
    the moment of first transfer, and raw+ssh's prepare created its target,
    so an unmounted remote share took the backup onto the remote ROOT
    filesystem.
    """

    @requires_remote
    def test_ssh_transfer_to_a_missing_destination_refuses(self, rig):
        from .conftest import REMOTE_SPEC, remote_sh

        missing = f"{rig.remote_base}/never-created/btrfs"
        loc = f"ssh://{REMOTE_SPEC}:{missing}"
        cfg = rig.write_config(
            rig.root / "cfg-missing-ssh.toml",
            f'path = "{loc}"\nssh_sudo = true',
            prefix="t3miss-",
        )

        r = rig.cli("run", config=cfg)

        assert r.returncode != 0, (
            f"run exited {r.returncode} against a destination that does not "
            f"exist; output: {(r.stdout + r.stderr)[-800:]}"
        )
        probe = remote_sh(
            f"test -d {rig.remote_base}/never-created && echo CREATED || echo ABSENT"
        )
        assert "ABSENT" in probe.stdout, (
            "the transfer created the missing remote destination"
        )

    @requires_raw_remote
    def test_rawssh_prepare_of_a_missing_target_refuses(self, rig):
        from .conftest import RAW_REMOTE_SPEC, raw_remote_sh

        missing = f"{rig.raw_remote_base}/never-created/raw"
        loc = f"raw+ssh://{RAW_REMOTE_SPEC}:{missing}"
        cfg = rig.write_config(
            rig.root / "cfg-missing-rawssh.toml", f'path = "{loc}"', prefix="t3rmiss-"
        )

        r = rig.cli("run", config=cfg)

        assert r.returncode != 0, (
            f"run exited {r.returncode} against a raw target that does not "
            f"exist; output: {(r.stdout + r.stderr)[-800:]}"
        )
        # Rich wraps console output at terminal width, so a phrase can be
        # split across lines; normalise whitespace before asserting.
        out = " ".join((r.stdout + r.stderr).split())
        assert "does not exist" in out, (
            f"the refusal does not say what is wrong: {out[-800:]}"
        )
        probe = raw_remote_sh(
            f"test -d {rig.raw_remote_base}/never-created && echo CREATED || echo ABSENT"
        )
        assert "ABSENT" in probe.stdout, (
            "prepare created the missing raw target on the remote"
        )


class TestRestoreReportsHonestly:
    def test_restoring_from_an_empty_location_is_not_success(self, rig, tmp_path):
        """An empty backup location must not produce a successful restore.

        A DR script that trusts the exit code would record a recovery that never
        happened -- the worst possible failure for a backup tool.
        """
        empty = rig.root / "empty-location"
        empty.mkdir(parents=True, exist_ok=True)
        dest = rig.src / "restored-from-empty"

        r = rig.cli(
            "restore",
            str(empty),
            str(dest),
            "--prefix",
            "nothing-",
            "--yes-i-know-what-i-am-doing",
        )

        assert r.returncode != 0, (
            f"restore exited {r.returncode} having restored nothing from an empty "
            f"location; output: {(r.stdout + r.stderr)[-500:]}"
        )


# --------------------------------------------------------------------------- #
# snapper source
# --------------------------------------------------------------------------- #


def _received_uuid_local(subvol: Path) -> str:
    r = sh(["btrfs", "subvolume", "show", str(subvol)])
    for line in r.stdout.splitlines():
        if "Received UUID" in line:
            return line.split(":", 1)[1].strip()
    return ""


def _received_uuid_remote(subvol: str) -> str:
    from .conftest import remote_sh

    r = remote_sh(f"sudo -n btrfs subvolume show '{subvol}' 2>/dev/null")
    for line in r.stdout.splitlines():
        if "Received UUID" in line:
            return line.split(":", 1)[1].strip()
    return ""


@requires_snapper
class TestSnapperSource:
    def test_local_btrfs(self, rig, snapper_source):
        target = rig.dst / "snapper"
        target.mkdir()
        res = snapper_lifecycle(rig, snapper_source, str(target))

        base_num, delta_num = res["numbers"]
        for n in res["numbers"]:
            slot = target / ".snapshots" / str(n) / "snapshot"
            assert slot.is_dir(), f"slot {n} was not published: {res}"
            assert _received_uuid_local(slot), f"slot {n} has no Received UUID"
            assert (target / ".snapshots" / str(n) / "info.xml").is_file()
        assert not (target / ".snapshots" / f"{delta_num}.incoming").exists(), (
            "the receive slot was left unpublished"
        )
        landed = (
            target / ".snapshots" / str(delta_num) / "snapshot" / "extra.bin"
        ).read_bytes()
        assert landed == res["delta"], (
            f"the increment's bytes did not land in slot {delta_num}"
        )
        assert len(landed) == DELTA_BYTES

    def test_local_missing_target_is_refused_and_not_created(self, rig, snapper_source):
        target = rig.dst / "unmounted" / "snapper"
        r = rig.cli("snapper", "backup", snapper_source.name, str(target))
        out = r.stdout + r.stderr
        assert r.returncode != 0, out
        assert "Nothing was created" in out, out
        assert not (rig.dst / "unmounted").exists(), "the missing target was built"

    @requires_remote
    def test_ssh(self, rig, snapper_source):
        from .conftest import REMOTE_SPEC, remote_sh

        base = f"{rig.remote_base}/snapper"
        remote_sh(f"mkdir -p '{base}'")
        loc = f"ssh://{REMOTE_SPEC}:{base}"
        res = snapper_lifecycle(rig, snapper_source, loc, extra_args=("--ssh-sudo",))

        base_num, delta_num = res["numbers"]
        for n in res["numbers"]:
            slot = f"{base}/.snapshots/{n}/snapshot"
            assert _received_uuid_remote(slot), f"slot {n} not published on the remote"
        assert (
            remote_sh(f"test -e '{base}/.snapshots/{delta_num}.incoming'").returncode
            != 0
        )
        digest = hashlib.sha256(res["delta"]).hexdigest()
        r = remote_sh(f"sha256sum '{base}/.snapshots/{delta_num}/snapshot/extra.bin'")
        assert r.stdout.split()[:1] == [digest], (
            f"the increment's bytes did not land in slot {delta_num} on the "
            f"remote: {r.stdout} {r.stderr}"
        )

    @requires_remote
    def test_ssh_missing_target_is_refused_and_not_created(self, rig, snapper_source):
        from .conftest import REMOTE_SPEC, remote_sh

        never = f"{rig.remote_base}/never-snapper"
        loc = f"ssh://{REMOTE_SPEC}:{never}"
        r = rig.cli("snapper", "backup", snapper_source.name, loc, "--ssh-sudo")
        out = r.stdout + r.stderr
        assert r.returncode != 0, out
        assert "Nothing was created" in out, out
        assert remote_sh(f"test -e '{never}'").returncode != 0, (
            "the missing remote target was built"
        )

    def test_run_sends_a_behind_target_only_what_its_prune_keeps(
        self, rig, snapper_chain
    ):
        """Four same-day snapper snapshots and a target that has none of them:
        `run` under a daily-only policy sends the day's first and the newest,
        says which two it left out, and the target ends up holding exactly
        what `snapper backup` of everything followed by the prune leaves.
        Before this the snapper pipeline sent all four and pruned two a
        moment later.
        """
        snap = snapper_chain
        numbers = [snap.take(f"catch-up {i}") for i in range(4)]
        policy = (
            'min = "0s"\nhourly = 0\ndaily = 1\nweekly = 0\nmonthly = 0\nyearly = 0'
        )

        def slots(target: Path) -> list[int]:
            snapshots = target / ".snapshots"
            if not snapshots.is_dir():
                return []
            return sorted(
                int(p.name) for p in snapshots.iterdir() if p.name.isdecimal()
            )

        selective = rig.dst / "snapper-catch-up-run"
        selective.mkdir()
        cfg = rig.write_config(
            rig.root / "cfg-snapper-catch-up.toml",
            f'path = "{selective}"',
            source="snapper",
            snapper_config=snap.name,
            retention=policy,
            prefix="t3sc-",
        )
        r = rig.cli("run", config=cfg)
        out = r.stdout + r.stderr
        assert r.returncode == 0, out[-3000:]
        flat = " ".join(out.split())
        assert "Not sending 2 of 4 missing snapper snapshot(s)" in flat, out[-3000:]
        assert slots(selective) == [numbers[0], numbers[-1]], out[-3000:]

        everything = rig.dst / "snapper-catch-up-all"
        everything.mkdir()
        r2 = rig.cli("snapper", "backup", snap.name, str(everything), "--min-age", "0s")
        assert r2.returncode == 0, (r2.stdout + r2.stderr)[-3000:]
        assert slots(everything) == numbers
        cfg2 = rig.write_config(
            rig.root / "cfg-snapper-catch-up-all.toml",
            f'path = "{everything}"',
            source="snapper",
            snapper_config=snap.name,
            retention=policy,
            prefix="t3sca-",
        )
        r3 = rig.cli("run", config=cfg2)  # nothing new to send; the prune runs
        assert r3.returncode == 0, (r3.stdout + r3.stderr)[-3000:]
        assert slots(everything) == slots(selective) == [numbers[0], numbers[-1]]

    def test_prune_deletes_from_a_snapper_destination_what_run_would(
        self, rig, snapper_chain
    ):
        """`prune` on a snapper volume prunes its destination exactly as `run`
        does after a transfer: four same-day snapper backups under a daily-only
        policy, `prune --dry-run` names the two slots it would delete and
        deletes nothing, `prune --yes` deletes them, and the destination ends
        up holding what `run`'s own prune leaves on a twin destination. Before
        this, `prune` listed a snapper destination through the native endpoint,
        found no prefix-named snapshot and reported "Keeping 0, deleting 0".
        """
        snap = snapper_chain
        numbers = [snap.take(f"prune {i}") for i in range(4)]
        policy = (
            'min = "0s"\nhourly = 0\ndaily = 1\nweekly = 0\nmonthly = 0\nyearly = 0'
        )

        def slots(target: Path) -> list[int]:
            snapshots = target / ".snapshots"
            if not snapshots.is_dir():
                return []
            return sorted(
                int(p.name) for p in snapshots.iterdir() if p.name.isdecimal()
            )

        pruned = rig.dst / "snapper-prune-cmd"
        pruned.mkdir()
        r = rig.cli("snapper", "backup", snap.name, str(pruned), "--min-age", "0s")
        assert r.returncode == 0, (r.stdout + r.stderr)[-3000:]
        assert slots(pruned) == numbers
        cfg = rig.write_config(
            rig.root / "cfg-snapper-prune-cmd.toml",
            f'path = "{pruned}"',
            source="snapper",
            snapper_config=snap.name,
            retention=policy,
            prefix="t3sp-",
        )
        dry = rig.cli("prune", "--dry-run", config=cfg)
        out = dry.stdout + dry.stderr
        assert dry.returncode == 0, out[-3000:]
        flat = " ".join(out.split())
        for n in numbers[1:-1]:
            assert f"Would delete (target {pruned}): slot {n} (" in flat, out[-3000:]
        assert f"slot {numbers[0]} (" not in flat.split("Would delete")[0]
        assert slots(pruned) == numbers, "a dry run deleted a slot"

        real = rig.cli("prune", "--yes", config=cfg)
        out = real.stdout + real.stderr
        assert real.returncode == 0, out[-3000:]
        assert slots(pruned) == [numbers[0], numbers[-1]], out[-3000:]
        for n in numbers[1:-1]:
            assert not (pruned / ".snapshots" / str(n)).exists()

        by_run = rig.dst / "snapper-prune-run"
        by_run.mkdir()
        r2 = rig.cli("snapper", "backup", snap.name, str(by_run), "--min-age", "0s")
        assert r2.returncode == 0, (r2.stdout + r2.stderr)[-3000:]
        cfg2 = rig.write_config(
            rig.root / "cfg-snapper-prune-run.toml",
            f'path = "{by_run}"',
            source="snapper",
            snapper_config=snap.name,
            retention=policy,
            prefix="t3spr-",
        )
        r3 = rig.cli("run", config=cfg2)
        assert r3.returncode == 0, (r3.stdout + r3.stderr)[-3000:]
        assert slots(by_run) == slots(pruned) == [numbers[0], numbers[-1]]


# --------------------------------------------------------------------------- #
# compressed_data: what stream v2 needs of each side
# --------------------------------------------------------------------------- #
def _first_version(text: str) -> tuple[int, ...] | None:
    """The first dotted number in what ``btrfs --version`` or ``uname -r``
    printed, read here: what a cell skips on is not left to the code under test."""
    match = re.search(r"\d+(?:\.\d+)*", text)
    return tuple(int(part) for part in match.group().split(".")) if match else None


def _at_least(version: tuple[int, ...] | None, minimum: tuple[int, ...]) -> bool:
    if version is None:
        return False
    padded = version + (0,) * max(0, len(minimum) - len(version))
    return padded[: len(minimum)] >= minimum


def _shown(version: tuple[int, ...] | None) -> str:
    return (
        ".".join(str(part) for part in version) if version else "an unreadable version"
    )


def _dump_entries(text: str) -> list[tuple[str, str, dict[str, str]]]:
    """(command, path, fields) of every data command `btrfs receive --dump`
    listed, in the form ``write <path> offset=.. len=..`` or
    ``encoded_write <path> ... compression=N``, commas or none."""
    entries = []
    for line in text.splitlines():
        words = line.replace(",", " ").split()
        if len(words) >= 3 and words[0] in ("write", "encoded_write"):
            fields = dict(word.split("=", 1) for word in words[2:] if "=" in word)
            entries.append((words[0], words[1], fields))
    return entries


class TestCompressedData:
    """``compressed_data`` end to end, and refused where a side cannot do it.

    btrfs-send(8): stream v2 requires btrfs-progs 6.0+ on the sender and on
    the receiver, and Linux 6.0+ on the sender. Each cell asks the machines it
    depends on first and skips where its premise does not hold.
    """

    @staticmethod
    def _local_versions() -> tuple[tuple[int, ...] | None, str]:
        """This host's btrfs-progs and kernel release as `btrfs` and `uname`
        state them, the former required to agree with the product's reader."""
        from btrfs_backup_ng.core.compressed_send import local_btrfs_progs_version

        said = sh(["btrfs", "--version"], check=True).stdout
        progs = _first_version(said)
        assert progs is not None and progs == local_btrfs_progs_version(), said
        return progs, sh(["uname", "-r"], check=True).stdout.strip()

    def _remote_versions(self) -> tuple[tuple[int, ...] | None, str, str]:
        """The remote's btrfs-progs, kernel release and spec, each asked for on
        its own; both must have answered."""
        from .conftest import REMOTE_SPEC, remote_sh

        progs = remote_sh("btrfs --version")
        kernel = remote_sh("uname -r")
        assert progs.returncode == 0, progs.stderr
        assert kernel.returncode == 0, kernel.stderr
        return _first_version(progs.stdout), kernel.stdout.strip(), REMOTE_SPEC

    @staticmethod
    def _can_send(progs: tuple[int, ...] | None, kernel: str) -> bool:
        from btrfs_backup_ng.core.compressed_send import MIN_BTRFS_PROGS, MIN_KERNEL

        return _at_least(progs, MIN_BTRFS_PROGS) and _at_least(
            _first_version(kernel), MIN_KERNEL
        )

    @staticmethod
    def _remote_subvolumes(dest: str) -> list[str]:
        """The subvolumes directly under ``dest``, on the remote.

        A btrfs subvolume's root inode is 256. `btrfs subvolume list`, which
        the rig's own listing uses, enumerates the whole filesystem, so on a
        remote that holds sibling cells' snapshots it says "something is
        there" for any directory at all.
        """
        from .conftest import remote_sh

        r = remote_sh(
            f"find '{dest}' -mindepth 1 -maxdepth 1 -type d -exec stat -c '%i %n' {{}} +"
        )
        assert r.returncode == 0, r.stderr
        return sorted(
            line.split(" ", 1)[1].rsplit("/", 1)[-1]
            for line in r.stdout.splitlines()
            if line.startswith("256 ")
        )

    @staticmethod
    def _compressed_config(rig, path: Path, target_line: str, prefix: str) -> Path:
        cfg = rig.write_config(path, f"{target_line}\nssh_sudo = true", prefix=prefix)
        cfg.write_text(
            cfg.read_text().replace(
                "[global]\n", "[global]\ncompressed_data = true\n", 1
            )
        )
        return cfg

    def _ssh_location(self, rig, name: str) -> str:
        """An ssh:// target in a directory of this cell's own: the rig's shared
        `btrfs` directory holds every sibling cell's snapshots."""
        from .conftest import REMOTE_SPEC, remote_sh

        made = remote_sh(f"mkdir -p '{rig.remote_base}/{name}'")
        assert made.returncode == 0, made.stderr
        return f"ssh://{REMOTE_SPEC}:{rig.remote_base}/{name}"

    @staticmethod
    def _doctor_says(rig, cfg: Path) -> dict[str, list[str]]:
        """What ``doctor`` says of stream v2 for ``cfg``, by severity: it asks
        every side before any backup runs."""
        r = rig.cli("doctor", "--json", "--check", "config", config=cfg)
        report = json.loads(r.stdout[r.stdout.index("{") :])
        said: dict[str, list[str]] = {}
        for finding in report["findings"]:
            if finding["check"] == "stream_v2_support":
                said.setdefault(finding["severity"], []).append(finding["message"])
        return said

    @requires_remote
    def test_backup_and_restore_over_ssh(self, rig):
        """Where both sides can do stream v2, the whole lifecycle works with it
        on, and both directions carry the data compressed.

        The backup sends from here; the restore, given ``--compressed-data``
        before the subcommand as an operator would, sends from the remote, so
        both machines need what a sender needs. A file stored compressed at the
        source has to come back in compressed extents on a filesystem mounted
        without any compression of its own: only encoded writes, end to end,
        put it there. That needs the remote's kernel to have written it as
        sent (Linux 6.0+); a receiver below that decompresses, which is
        allowed, and the last check is then not made."""
        from btrfs_backup_ng.core.compressed_send import (
            ENCODED_WRITE_KERNEL,
            MIN_BTRFS_PROGS,
            MIN_KERNEL,
        )

        from .conftest import _restored_roots

        local_progs, local_kernel = self._local_versions()
        remote_progs, remote_kernel, spec = self._remote_versions()
        if not (
            self._can_send(local_progs, local_kernel)
            and self._can_send(remote_progs, remote_kernel)
        ):
            pytest.skip(
                "stream v2 both ways needs btrfs-progs "
                f"{_shown(MIN_BTRFS_PROGS)}+ and Linux {_shown(MIN_KERNEL)}+ on "
                f"both sides; here btrfs-progs {_shown(local_progs)} / Linux "
                f"{local_kernel}, and btrfs-progs {_shown(remote_progs)} / Linux "
                f"{remote_kernel} on {spec}"
            )
        if shutil.which("filefrag") is None:
            pytest.skip("filefrag is not installed")
        loc = self._ssh_location(rig, "btrfs-cd")
        dest = f"{rig.remote_base}/btrfs-cd"
        cfg = self._compressed_config(
            rig, rig.root / "cfg-cd-ssh.toml", f'path = "{loc}"', "t3cds-"
        )
        doctor = self._doctor_says(rig, cfg)
        assert "error" not in doctor, doctor
        assert any(
            message.startswith(f"{spec} can receive stream v2")
            for message in doctor.get("ok", [])
        ), doctor
        proof = rig.source_volume / "compressible-ssh.bin"
        proof.touch()
        try:
            sh(["chattr", "+c", str(proof)], check=True)
            line = b"compressed both ways over ssh\n"
            proof.write_bytes(line * (4 * 1024 * 1024 // len(line)))
            expected = hashlib.sha256(proof.read_bytes()).hexdigest()

            result = lifecycle(
                rig,
                cfg,
                location=loc,
                prefix="t3cds-",
                extra_args=("--ssh-sudo",),
                root_args=("--compressed-data",),
            )
        finally:
            proof.unlink(missing_ok=True)

        assert result["backup_rc"] == 0, result["backup_out"]
        landed = self._remote_subvolumes(dest)
        assert any(name.startswith("t3cds-") for name in landed), landed
        copies = [
            root / proof.name
            for root in _restored_roots(result["restore_dest"])
            if (root / proof.name).is_file()
        ]
        assert copies, result["restore_out"]
        for copy in copies:
            assert hashlib.sha256(copy.read_bytes()).hexdigest() == expected, copy
        if not _at_least(_first_version(remote_kernel), ENCODED_WRITE_KERNEL):
            return
        for copy in copies:
            extents = sh(["filefrag", "-v", str(copy)], check=True).stdout
            assert "encoded" in extents, (
                f"{copy} came back uncompressed: a leg sent without "
                f"--compressed-data, or received without encoded writes\n{extents}"
            )

    def test_compressed_extents_are_sent_as_stored(self, rig):
        """What actually goes into the stream with ``compressed_data`` on.

        A raw target is where the stream can be looked at: the tool writes it
        to a file. With the option the file is send stream v2 and the extents
        that are compressed on the filesystem travel as ``encoded_write``,
        compressed; without it the very same data is send stream v1 and plain
        ``write``, uncompressed -- which is what makes the two differ in size
        by more than the metadata. `btrfs receive --dump` lists a stream's
        commands without applying them.
        """
        from btrfs_backup_ng.core.compressed_send import MIN_BTRFS_PROGS, MIN_KERNEL

        local_progs, local_kernel = self._local_versions()
        if not self._can_send(local_progs, local_kernel):
            pytest.skip(
                "sending compressed data needs btrfs-progs "
                f"{_shown(MIN_BTRFS_PROGS)}+ and Linux {_shown(MIN_KERNEL)}+ here; "
                f"this host has btrfs-progs {_shown(local_progs)} / "
                f"Linux {local_kernel}"
            )
        # 16 MiB of text
        # that compresses well, written COMPRESSED: the file's
        # compression attribute is set before a byte is written to it.
        proof = rig.source_volume / "compressible.bin"
        proof.touch()
        sh(["chattr", "+c", str(proof)], check=True)
        line = b"compressed data stays compressed on the wire\n"
        proof.write_bytes(line * (16 * 1024 * 1024 // len(line)))
        data_bytes = proof.stat().st_size

        def backup(prefix: str, *, compressed: bool) -> Path:
            """One full backup into a raw store of its own; returns the stream."""
            store = rig.root / f"raw-{prefix.rstrip('-')}"
            store.mkdir(parents=True, exist_ok=True)
            target_line = f'path = "raw://{store}"'
            if compressed:
                cfg = self._compressed_config(
                    rig, rig.root / f"cfg-{prefix}cd.toml", target_line, prefix
                )
            else:
                cfg = rig.write_config(
                    rig.root / f"cfg-{prefix}cd.toml", target_line, prefix=prefix
                )
            r = rig.cli("run", config=cfg)
            assert r.returncode == 0, r.stdout + r.stderr
            # The rig's listing includes the .meta sidecar; the stream is the one.
            streams = [n for n in rig.local_raw_streams(store) if n.endswith(".btrfs")]
            assert len(streams) == 1, streams
            return store / streams[0]

        def stream_version(stream: Path) -> int:
            """The header's version: 13 bytes of magic, then a le32."""
            with stream.open("rb") as f:
                head = f.read(17)
            assert head.startswith(b"btrfs-stream\0"), head
            return struct.unpack("<I", head[13:17])[0]

        def data_commands(stream: Path) -> list[tuple[str, str, dict[str, str]]]:
            with stream.open("rb") as f:
                r = subprocess.run(
                    ["btrfs", "receive", "--dump"],
                    stdin=f,
                    capture_output=True,
                    text=True,
                )
            assert r.returncode == 0, r.stderr
            # In the stream the file sits under the snapshot's own name.
            found = [
                entry
                for entry in _dump_entries(r.stdout)
                if entry[1].endswith("/compressible.bin")
            ]
            assert found, r.stdout[:2000]
            return found

        plain = backup("t3cdw-", compressed=False)
        stored = backup("t3cdx-", compressed=True)

        assert stream_version(plain) == 1
        assert stream_version(stored) == 2
        writes = data_commands(plain)
        encodes = data_commands(stored)
        assert {command for command, _path, _fields in writes} == {"write"}, writes[:3]
        assert {command for command, _path, _fields in encodes} == {"encoded_write"}, (
            encodes[:3]
        )
        compressions = [
            fields.get("compression") for _command, _path, fields in encodes
        ]
        assert all(value is not None and int(value) > 0 for value in compressions), (
            encodes[:3]
        )
        assert plain.stat().st_size > data_bytes // 2, plain.stat().st_size
        assert stored.stat().st_size < data_bytes // 4, stored.stat().st_size

    @requires_remote
    def test_refused_where_the_receiver_cannot_do_v2(self, rig):
        """A receiver on an old btrfs-progs is named with its version and its
        host, by ``doctor`` beforehand and by the run, nothing is sent, and the
        same run with the option off succeeds.

        btrfs's own refusal would have come from the receive, after the stream
        had started to cross the wire, naming neither the host nor the
        requirement."""
        from btrfs_backup_ng.core.compressed_send import (
            ENCODED_WRITE_KERNEL,
            MIN_BTRFS_PROGS,
        )

        version, remote_kernel, spec = self._remote_versions()
        assert version is not None, "the remote's btrfs-progs version was not read"
        if _at_least(version, MIN_BTRFS_PROGS):
            pytest.skip(
                f"the remote's btrfs-progs {_shown(version)} can receive stream "
                "v2; nothing to refuse"
            )
        loc = self._ssh_location(rig, "btrfs-cd-old")
        dest = f"{rig.remote_base}/btrfs-cd-old"
        cfg = self._compressed_config(
            rig, rig.root / "cfg-cd-old.toml", f'path = "{loc}"', "t3cdo-"
        )

        refusal = (
            f"btrfs-progs {_shown(version)} on {spec} cannot receive send stream "
            f"v2: it needs btrfs-progs {_shown(MIN_BTRFS_PROGS)} or newer on the "
            "receiver."
        )
        doctor = self._doctor_says(rig, cfg)
        assert refusal in doctor.get("error", []), doctor

        refused = rig.cli("run", config=cfg)

        out = refused.stdout + refused.stderr
        assert refused.returncode != 0, out
        # The console wraps its lines; the message is compared as one line.
        said = " ".join(out.split())
        assert refusal in said, out
        assert "unrecognized option" not in said
        assert self._remote_subvolumes(dest) == [], (
            "something landed on the remote although the send was refused"
        )
        if not _at_least(_first_version(remote_kernel), ENCODED_WRITE_KERNEL):
            assert f"Linux {remote_kernel} on {spec} has no encoded writes" in said, out

        plain = rig.write_config(
            rig.root / "cfg-cd-old-plain.toml",
            f'path = "{loc}"\nssh_sudo = true',
            prefix="t3cdop-",
        )
        control = rig.cli("run", config=plain)
        assert control.returncode == 0, control.stdout + control.stderr
        landed = self._remote_subvolumes(dest)
        assert landed, "the control backup, without the option, landed nothing"
        assert all(name.startswith("t3cdop-") for name in landed), landed
