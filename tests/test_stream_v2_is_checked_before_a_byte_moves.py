"""A transfer in send stream v2 is refused, before a byte moves, where a side
cannot do it.

The requirement is ``core.compressed_send``'s, from ``btrfs-send(8)``: stream v2
needs ``MIN_BTRFS_PROGS`` on the sender and on the receiver and ``MIN_KERNEL``
on the sender; a receiver on an older kernel decompresses the data instead of
writing it as stored, and is told so once. Each side describes the machine its
btrfs runs on (``stream_v2_host``): this host is read once per process, an
ssh:// host once per endpoint, with one unprivileged question.
"""

from __future__ import annotations

import logging
import os
import re
import shlex
import shutil
import subprocess
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import btrfs_backup_ng.core.compressed_send as compressed_send_mod
import btrfs_backup_ng.core.operations as operations_mod
import btrfs_backup_ng.endpoint.ssh as ssh_mod
from btrfs_backup_ng import __util__
from btrfs_backup_ng.core.compressed_send import (
    ENCODED_WRITE_KERNEL,
    MIN_BTRFS_PROGS,
    BtrfsHost,
    host_question,
    is_below,
    local_host,
    parse_btrfs_progs_version,
    parse_kernel_release,
    read_host_answer,
    receive_kernel_advisory,
    receive_problems,
    send_problems,
)
from btrfs_backup_ng.core.layout import PlainLayout
from btrfs_backup_ng.endpoint.common import Endpoint
from btrfs_backup_ng.endpoint.local import LocalEndpoint
from btrfs_backup_ng.endpoint.raw import RawEndpoint
from btrfs_backup_ng.endpoint.ssh import SSHEndpoint
from btrfs_backup_ng.sshutil.lock import csh_unsafe

from .stream_v2 import (
    KERNEL_MINIMUM,
    NEW_KERNEL,
    OLD_KERNEL,
    OLD_PROGS,
    PROGS_MINIMUM,
    answering,
    bare_endpoint,
    machine,
    shown,
)
from .toolmarks import tool_params

ADVISORY_TAIL = (
    "btrfs receive there will decompress the stream's compressed data and "
    "write it uncompressed."
)


def _ssh_endpoint(username="bbng", hostname="old-host", **config) -> SSHEndpoint:
    endpoint = bare_endpoint(SSHEndpoint, username=username, path="/dest", **config)
    endpoint.hostname = hostname
    endpoint._btrfs_host = None
    return endpoint


def _sending(monkeypatch, host: BtrfsHost | None, **config):
    """A snapshot of a local source with ``compressed_data`` on, sent from ``host``."""
    source = answering(
        monkeypatch, bare_endpoint(LocalEndpoint, compressed_data=True, **config), host
    )
    return SimpleNamespace(endpoint=source, get_path=lambda: "/src/snap")


def _refusal(snapshot, destination) -> str | None:
    try:
        operations_mod._require_stream_v2_support(snapshot, destination)
    except __util__.AbortError as e:
        return str(e)
    return None


def _advisories(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if "decompress" in r.getMessage()]


class TestTheRequirementsAreReadFromWhatTheToolsPrint:
    @pytest.mark.parametrize(
        "parser,text,expected",
        [
            (parse_btrfs_progs_version, "btrfs-progs v5.16.2 \n", (5, 16, 2)),
            (
                parse_btrfs_progs_version,
                "btrfs-progs v7.1\n-EXPERIMENTAL +ZSTD\n",
                (7, 1),
            ),
            (parse_btrfs_progs_version, "btrfs-progs v6.10.1\n", (6, 10, 1)),
            (parse_btrfs_progs_version, "btrfs version 5.16.2", None),
            (parse_kernel_release, "6.8.0-149-generic\n", (6, 8, 0)),
            (parse_kernel_release, "5.15.0-1112-kvm", (5, 15, 0)),
            (parse_kernel_release, "6.1.0-0-amd64", (6, 1, 0)),
            (parse_kernel_release, "", None),
        ],
        ids=[
            "progs-three-parts",
            "progs-multi-line",
            "progs-two-digits",
            "progs-absent",
            "kernel-generic",
            "kernel-kvm",
            "kernel-debian",
            "kernel-empty",
        ],
    )
    def test_versions(self, parser, text, expected):
        assert parser(text) == expected

    def test_below_is_numeric_and_the_unreadable_counts_as_below(self):
        assert is_below((OLD_PROGS[0], 99, 99), MIN_BTRFS_PROGS)
        assert is_below(None, MIN_BTRFS_PROGS)
        assert not is_below(MIN_BTRFS_PROGS, MIN_BTRFS_PROGS)
        assert not is_below(MIN_BTRFS_PROGS[:1], MIN_BTRFS_PROGS)
        assert not is_below((MIN_BTRFS_PROGS[0] + 1, 1), MIN_BTRFS_PROGS)

    @pytest.mark.parametrize(
        "text,progs,kernel",
        [
            (
                "6.8.0-149-generic\nbtrfs-progs v5.16.2\n",
                (5, 16, 2),
                "6.8.0-149-generic",
            ),
            ("7.3.6\nbtrfs-progs v7.1\n-EXPERIMENTAL\n", (7, 1), "7.3.6"),
            ("6.8.0-149-generic\nsh: 1: btrfs: not found\n", None, "6.8.0-149-generic"),
            ("", None, None),
            ("ssh: connect to host\n", None, None),
        ],
        ids=["old-progs", "new-progs", "no-btrfs", "no-answer", "not-a-kernel"],
    )
    def test_a_hosts_answer(self, text, progs, kernel):
        assert read_host_answer(text, where="h") == BtrfsHost("h", progs, kernel)


class TestEachSideIsToldWhatItLacks:
    @pytest.mark.parametrize(
        "progs,kernel,missing",
        [
            (
                OLD_PROGS,
                NEW_KERNEL,
                [(f"btrfs-progs {shown(OLD_PROGS)}", PROGS_MINIMUM)],
            ),
            (MIN_BTRFS_PROGS, OLD_KERNEL, [(f"Linux {OLD_KERNEL}", KERNEL_MINIMUM)]),
            (
                OLD_PROGS,
                OLD_KERNEL,
                [
                    (f"btrfs-progs {shown(OLD_PROGS)}", PROGS_MINIMUM),
                    (f"Linux {OLD_KERNEL}", KERNEL_MINIMUM),
                ],
            ),
        ],
        ids=["progs", "kernel", "both"],
    )
    def test_the_sender(self, progs, kernel, missing):
        assert send_problems(machine(progs, kernel)) == [
            f"{found} on this host cannot send with --compressed-data: send stream "
            f"v2 needs {need} on the sender."
            for found, need in missing
        ]

    @pytest.mark.parametrize(
        "progs,kernel,unreadable,need",
        [
            (None, NEW_KERNEL, "The btrfs-progs version on this host", PROGS_MINIMUM),
            (MIN_BTRFS_PROGS, None, "The kernel release on this host", KERNEL_MINIMUM),
            (
                MIN_BTRFS_PROGS,
                "not-a-release",
                "The kernel release on this host",
                KERNEL_MINIMUM,
            ),
        ],
        ids=["progs", "no-kernel", "unparsable-kernel"],
    )
    def test_an_unreadable_sender_version_is_said_to_be_so(
        self, progs, kernel, unreadable, need
    ):
        """Not passed over, and not dressed up as a version: it is below the
        requirement, and the message says what could not be read."""
        assert send_problems(machine(progs, kernel)) == [
            f"{unreadable} could not be read; sending with --compressed-data needs "
            f"{need} on the sender."
        ]

    def test_a_capable_sender_lacks_nothing(self):
        assert not send_problems(machine(MIN_BTRFS_PROGS, NEW_KERNEL))

    def test_the_receiver_needs_btrfs_progs_alone(self):
        assert receive_problems(machine(OLD_PROGS, OLD_KERNEL, "bbng@old")) == [
            f"btrfs-progs {shown(OLD_PROGS)} on bbng@old cannot receive send stream "
            f"v2: it needs {PROGS_MINIMUM} on the receiver."
        ]
        assert receive_problems(machine(None, NEW_KERNEL, "bbng@old")) == [
            "The btrfs-progs version on bbng@old could not be read; receiving send "
            f"stream v2 needs {PROGS_MINIMUM} on the receiver."
        ]
        assert not receive_problems(machine(MIN_BTRFS_PROGS, OLD_KERNEL, "bbng@new"))

    def test_an_old_receiver_kernel_is_advised_not_refused(self):
        floor = f"Linux {shown(ENCODED_WRITE_KERNEL)}"
        old = machine(MIN_BTRFS_PROGS, OLD_KERNEL, "bbng@old")
        assert receive_kernel_advisory(old) == (
            f"Linux {OLD_KERNEL} on bbng@old has no encoded writes ({floor} or "
            f"newer): {ADVISORY_TAIL}"
        )
        assert receive_kernel_advisory(machine(MIN_BTRFS_PROGS, NEW_KERNEL)) is None
        assert receive_kernel_advisory(machine(MIN_BTRFS_PROGS, None, "bbng@old")) == (
            f"The kernel release on bbng@old could not be read; if it is older than "
            f"{floor}, {ADVISORY_TAIL}"
        )


class TestThisHostIsReadOncePerProcess:
    @pytest.fixture
    def version_runs(self, monkeypatch):
        run = MagicMock(
            return_value=SimpleNamespace(
                returncode=0, stdout="btrfs-progs v7.1\n", stderr=""
            )
        )
        monkeypatch.setattr(compressed_send_mod.subprocess, "run", run)
        return run

    def test_it_is_what_btrfs_and_the_kernel_say_here(self, version_runs):
        host = local_host()
        assert host.where == "this host"
        assert host.progs == (7, 1)
        assert host.kernel is not None
        assert re.match(r"\d+\.\d+", host.kernel)
        assert version_runs.call_args.args[0] == ["btrfs", "--version"]

    @pytest.mark.parametrize(
        "outcome",
        [
            SimpleNamespace(returncode=127, stdout="", stderr="not found"),
            OSError("no btrfs here"),
        ],
        ids=["fails", "absent"],
    )
    def test_a_btrfs_that_does_not_answer_is_unreadable(self, version_runs, outcome):
        if isinstance(outcome, Exception):
            version_runs.side_effect = outcome
        else:
            version_runs.return_value = outcome
        assert local_host().progs is None

    def test_every_local_endpoint_of_a_chain_shares_one_question(self, version_runs):
        """A snapper chain builds a source endpoint per snapshot, and each
        transfer checks both sides: the question is still asked once."""
        for _ in range(5):
            source = bare_endpoint(LocalEndpoint, compressed_data=True)
            destination = bare_endpoint(LocalEndpoint, path="/dest")
            snapshot = SimpleNamespace(endpoint=source, get_path=lambda: "/src/snap")
            operations_mod._require_stream_v2_support(snapshot, destination)
        assert version_runs.call_count == 1


class TestAnSshHostIsAskedOnce:
    def test_one_question_for_both_versions_and_a_kept_answer(self, monkeypatch):
        endpoint = _ssh_endpoint()
        asked = []

        def answer(argv, **kwargs):
            asked.append(argv)
            return SimpleNamespace(
                returncode=0, stdout=b"5.15.0-1112-kvm\nbtrfs-progs v5.16.2\n"
            )

        monkeypatch.setattr(endpoint, "_exec_remote_command", answer)
        expected = BtrfsHost("bbng@old-host", (5, 16, 2), "5.15.0-1112-kvm")
        assert endpoint.stream_v2_host() == expected
        assert endpoint.stream_v2_host() == expected
        assert asked == [[("sh", False), ("-c", False), (host_question(), False)]]

    def test_a_host_without_a_username_is_named_by_its_hostname(self, monkeypatch):
        endpoint = _ssh_endpoint(username="", hostname="down-host")
        monkeypatch.setattr(
            endpoint,
            "_exec_remote_command",
            MagicMock(side_effect=OSError("connection lost")),
        )
        host = endpoint.stream_v2_host()
        assert host == BtrfsHost("down-host", None, None)
        assert receive_problems(host)
        assert send_problems(host)

    def test_a_question_that_times_out_is_an_unreadable_version(self, monkeypatch):
        endpoint = _ssh_endpoint()
        monkeypatch.setattr(
            endpoint,
            "_exec_remote_command",
            MagicMock(side_effect=subprocess.TimeoutExpired("ssh", 30)),
        )
        assert endpoint.stream_v2_host().progs is None

    def test_the_question_is_never_elevated(self, monkeypatch):
        """``btrfs --version`` needs no privilege. Under ``ssh_sudo`` with a
        password it would otherwise run as ``sudo -S``, which has no password
        to give on this connection: a version that could not be read, and a
        false refusal."""
        endpoint = _ssh_endpoint(ssh_sudo=True, passwordless=False)
        endpoint.ssh_manager = MagicMock()
        endpoint.ssh_manager.get_ssh_base_cmd.return_value = ["ssh", "u@old-host"]
        ran = MagicMock(
            return_value=SimpleNamespace(
                returncode=0, stdout=b"7.3.6\nbtrfs-progs v7.1\n", stderr=b""
            )
        )
        monkeypatch.setattr(ssh_mod.subprocess, "run", ran)
        assert endpoint.stream_v2_host().progs == (7, 1)
        (call,) = ran.call_args_list
        ssh_cmd = call.args[0]
        remote = ssh_cmd[ssh_cmd.index("--") + 1 :]
        assert remote[:2] == ["sh", "-c"]
        assert "sudo" not in " ".join(remote)
        assert "input" not in call.kwargs

    def test_the_question_survives_a_csh_login_shell(self):
        """sshd hands the command to the account's login shell first
        (``test_csh_login_shell``)."""
        assert csh_unsafe(host_question()) == []


@pytest.fixture
def far_side(tmp_path, monkeypatch):
    """A machine as a login shell there sees it: a PATH holding ``sh`` and
    ``uname`` alone, the way a non-root login PATH leaves btrfs-progs' sbin
    out, and a btrfs in ``far_side.sbin``, on no PATH. ``SBIN_DIRS`` names
    that directory; a test that sets it otherwise says what the question
    would find without it."""
    bin_dir = tmp_path / "login-bin"
    bin_dir.mkdir()
    for tool in ("sh", "uname"):
        found = shutil.which(tool)
        assert found, f"{tool} is not installed"
        (bin_dir / tool).symlink_to(found)
    sbin = tmp_path / "sbin"
    sbin.mkdir()
    btrfs = sbin / "btrfs"
    btrfs.write_text("#!/bin/sh\necho 'btrfs-progs v6.6.3'\n")
    btrfs.chmod(0o755)
    monkeypatch.setattr(compressed_send_mod, "SBIN_DIRS", (str(sbin),))
    return SimpleNamespace(env={"PATH": str(bin_dir)}, sbin=sbin)


@pytest.fixture
def over_ssh(far_side, monkeypatch):
    """An SSHEndpoint whose remote commands run as a login shell on the far
    side would run them."""
    real_run = subprocess.run

    def run(ssh_cmd, **kwargs):
        remote = " ".join(ssh_cmd[ssh_cmd.index("--") + 1 :])
        kwargs.pop("check", None)
        return real_run(["/bin/sh", "-c", remote], env=far_side.env, **kwargs)

    monkeypatch.setattr(ssh_mod.subprocess, "run", run)
    endpoint = _ssh_endpoint(ssh_sudo=True, passwordless=False)
    endpoint.ssh_manager = MagicMock()
    endpoint.ssh_manager.get_ssh_base_cmd.return_value = ["ssh", "bbng@old-host"]
    return endpoint


class TestTheBtrfsAskedIsTheOneSudoWouldRun:
    def test_it_is_found_in_sbin_outside_the_login_path(self, over_ssh):
        host = over_ssh.stream_v2_host()
        assert host == BtrfsHost("bbng@old-host", (6, 6, 3), os.uname().release)

    def test_without_the_sbin_directories_it_would_not_be(self, over_ssh, monkeypatch):
        """The control: the login PATH alone does not find it, and the kernel
        line still comes back."""
        monkeypatch.setattr(compressed_send_mod, "SBIN_DIRS", ())
        host = over_ssh.stream_v2_host()
        assert host == BtrfsHost("bbng@old-host", None, os.uname().release)

    @pytest.mark.parametrize("login", tool_params("tcsh", "csh"))
    def test_it_is_found_through_a_csh_login_shell(self, far_side, login):
        """sshd hands the command to the account's login shell first
        (``test_csh_login_shell``)."""
        shell = shutil.which(login)
        assert shell is not None
        said = subprocess.run(
            [shell, "-f", "-c", f"sh -c {shlex.quote(host_question())}"],
            capture_output=True,
            text=True,
            env=far_side.env,
        )
        assert read_host_answer(said.stdout, where="h") == BtrfsHost(
            "h", (6, 6, 3), os.uname().release
        ), said.stderr


class TestATransferIsRefusedBeforeAByteMoves:
    def test_the_refusal_names_what_the_sender_lacks(self, monkeypatch):
        snapshot = _sending(monkeypatch, machine(OLD_PROGS, NEW_KERNEL))
        destination = answering(
            monkeypatch,
            bare_endpoint(LocalEndpoint, path="/dest"),
            machine(MIN_BTRFS_PROGS, NEW_KERNEL),
        )
        refused = _refusal(snapshot, destination)
        assert refused is not None
        assert refused.splitlines() == [
            "This transfer uses send stream v2, and a side cannot do it:",
            f"  - btrfs-progs {shown(OLD_PROGS)} on this host cannot send with "
            f"--compressed-data: send stream v2 needs {PROGS_MINIMUM} on the sender.",
            "Upgrade btrfs-progs (and, where it sends, Linux) on the named hosts, "
            "or turn compressed_data off.",
        ]

    def test_the_refusal_names_the_receiver_and_its_host(self, monkeypatch):
        snapshot = _sending(monkeypatch, machine(MIN_BTRFS_PROGS, NEW_KERNEL))
        target = answering(
            monkeypatch,
            _ssh_endpoint(),
            machine(OLD_PROGS, NEW_KERNEL, "bbng@old-host"),
        )
        refused = _refusal(snapshot, target)
        assert refused is not None
        assert (
            f"btrfs-progs {shown(OLD_PROGS)} on bbng@old-host cannot receive send "
            "stream v2: " in refused
        )
        assert f"it needs {PROGS_MINIMUM} on the receiver." in refused
        assert "cannot send" not in refused

    def test_an_old_receiver_kernel_is_said_once_and_the_chain_goes_on(
        self, monkeypatch, caplog
    ):
        """Every snapshot of a chain is checked; the advisory is the same each
        time, and the operator needs it once."""
        target = answering(
            monkeypatch,
            _ssh_endpoint(),
            machine(MIN_BTRFS_PROGS, OLD_KERNEL, "bbng@old-host"),
        )
        with caplog.at_level(logging.WARNING, logger="btrfs_backup_ng.core.operations"):
            for _ in range(3):
                snapshot = _sending(monkeypatch, machine(MIN_BTRFS_PROGS, NEW_KERNEL))
                assert _refusal(snapshot, target) is None
        assert _advisories(caplog) == [
            f"Linux {OLD_KERNEL} on bbng@old-host has no encoded writes "
            f"(Linux {shown(ENCODED_WRITE_KERNEL)} or newer): {ADVISORY_TAIL}"
        ]

    def test_nothing_is_asked_when_no_stream_would_be_v2(self, monkeypatch):
        def nobody(self):
            raise AssertionError("asked although no stream would be v2")

        monkeypatch.setattr(Endpoint, "stream_v2_host", nobody)
        operations_mod._require_stream_v2_support(
            SimpleNamespace(endpoint=bare_endpoint(LocalEndpoint)),
            bare_endpoint(LocalEndpoint, path="/dest"),
        )
        operations_mod._require_stream_v2_support(SimpleNamespace(), MagicMock())

    def test_a_raw_destination_has_no_btrfs_to_ask(self, monkeypatch):
        snapshot = _sending(monkeypatch, machine(MIN_BTRFS_PROGS, NEW_KERNEL))
        store = bare_endpoint(RawEndpoint, path="/store")
        assert store.stream_v2_host() is None
        assert _refusal(snapshot, store) is None

    def test_a_destination_without_the_hook_is_not_judged(self, monkeypatch):
        """An endpoint that cannot say where its btrfs runs is not refused on a
        guess (and a stand-in that answers anything is not taken for one)."""
        snapshot = _sending(monkeypatch, machine(MIN_BTRFS_PROGS, NEW_KERNEL))
        assert _refusal(snapshot, object()) is None
        assert _refusal(snapshot, MagicMock()) is None

    def test_the_receiver_a_restore_hands_the_executor_is_asked(self, monkeypatch):
        """A restore receives through a layout's receiver, which proxies the
        real endpoint attribute by attribute (core.layout)."""
        snapshot = _sending(monkeypatch, machine(MIN_BTRFS_PROGS, NEW_KERNEL))
        local = answering(
            monkeypatch,
            bare_endpoint(LocalEndpoint, path="/dest"),
            machine(OLD_PROGS, NEW_KERNEL),
        )
        receiver = PlainLayout(local, "session").receive_endpoint
        assert not isinstance(receiver, Endpoint), "the layout no longer proxies"
        refused = _refusal(snapshot, receiver)
        assert refused is not None
        assert f"btrfs-progs {shown(OLD_PROGS)} on this host cannot receive" in refused

    def test_the_send_never_starts(self, monkeypatch):
        snapshot = _sending(monkeypatch, machine(OLD_PROGS, NEW_KERNEL), path="/src")
        destination = answering(
            monkeypatch,
            bare_endpoint(LocalEndpoint, path="/dest"),
            machine(MIN_BTRFS_PROGS, NEW_KERNEL),
        )
        monkeypatch.setattr(
            operations_mod, "_ensure_destination_exists", lambda endpoint: None
        )
        monkeypatch.setattr(
            operations_mod, "_verify_destination_space", lambda *args: None
        )
        send = MagicMock()
        monkeypatch.setattr(LocalEndpoint, "send", send)
        with pytest.raises(__util__.AbortError) as refused:
            operations_mod._send_snapshot(snapshot, destination)
        assert f"btrfs-progs {shown(OLD_PROGS)} on this host cannot send" in str(
            refused.value
        )
        send.assert_not_called()
