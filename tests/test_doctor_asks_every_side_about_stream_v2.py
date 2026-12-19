"""``doctor`` asks every configured side what a compressed send will ask it.

With ``[global] compressed_data`` on, every transfer checks, before a byte
moves, that the sender and the receiver can do send stream v2, and refuses it
otherwise. ``doctor`` is where an operator finds that out without running a
backup: this host (which sends, receives into local targets and restores raw
streams) and each ssh:// target (which receives) are asked the same question.
A raw:// target only stores the stream. A host that could not be asked is
said to be unchecked, never counted as a pass.
"""

from __future__ import annotations

import shlex
from types import SimpleNamespace

import pytest

import btrfs_backup_ng.core.compressed_send as compressed_send_mod
from btrfs_backup_ng.core.compressed_send import (
    MIN_BTRFS_PROGS,
    BtrfsHost,
    host_question,
)
from btrfs_backup_ng.core.doctor import Doctor, DiagnosticSeverity
from btrfs_backup_ng.sshutil import diagnose

from .stream_v2 import NEW_KERNEL, OLD_KERNEL, OLD_PROGS, machine, shown

CHECK = "stream_v2_support"


def _doctor(*target_paths_per_volume, compressed_data=True) -> Doctor:
    volumes = [
        SimpleNamespace(
            path=f"/volume-{number}",
            targets=[
                SimpleNamespace(path=path, ssh_port=None, ssh_key=None)
                for path in paths
            ],
        )
        for number, paths in enumerate(target_paths_per_volume)
    ]
    config = SimpleNamespace(
        global_config=SimpleNamespace(compressed_data=compressed_data),
        get_enabled_volumes=lambda: volumes,
    )
    return Doctor(config=config)


@pytest.fixture
def here(monkeypatch):
    """Set what this host's btrfs-progs and kernel are."""

    def set_to(progs, kernel=NEW_KERNEL):
        monkeypatch.setattr(
            compressed_send_mod, "local_host", lambda: machine(progs, kernel)
        )

    set_to(MIN_BTRFS_PROGS)
    return set_to


@pytest.fixture
def remotes(monkeypatch):
    """Answer for each ssh destination; record who was asked."""
    answers: dict[str, tuple[BtrfsHost | None, str]] = {}
    asked: list[str] = []

    def ask(host, port=None, identity_file=None):
        asked.append(host)
        return answers[host]

    monkeypatch.setattr(diagnose, "remote_btrfs_host", ask)
    return SimpleNamespace(answers=answers, asked=asked)


def _said(findings, severity=None) -> list[str]:
    return [
        f.message
        for f in findings
        if f.check_name == CHECK and (severity is None or f.severity == severity)
    ]


class TestTheCheckRuns:
    def test_it_is_one_of_doctors_checks(self):
        assert CHECK in {check.name for check in Doctor(config=None)._checks}

    def test_with_compressed_data_off_nothing_is_asked(self, monkeypatch, remotes):
        def nobody():
            raise AssertionError("asked although compressed_data is off")

        monkeypatch.setattr(compressed_send_mod, "local_host", nobody)
        doctor = _doctor(["ssh://bbng@nas:/backup"], compressed_data=False)
        assert doctor._check_stream_v2_support() == []
        assert remotes.asked == []

    def test_without_a_configuration_it_is_silent(self):
        assert Doctor(config=None)._check_stream_v2_support() == []


class TestThisHostIsAskedWhatItSends:
    def test_a_capable_host_passes_naming_its_versions(self, here):
        findings = _doctor([])._check_stream_v2_support()
        assert _said(findings, DiagnosticSeverity.OK) == [
            f"This host can send stream v2: btrfs-progs {shown(MIN_BTRFS_PROGS)}, "
            f"Linux {NEW_KERNEL}"
        ]

    def test_old_btrfs_progs_is_an_error_with_the_remedy(self, here):
        here(OLD_PROGS)
        findings = _doctor([])._check_stream_v2_support()
        errors = [f for f in findings if f.severity == DiagnosticSeverity.ERROR]
        assert [f.message for f in errors] == [
            f"btrfs-progs {shown(OLD_PROGS)} on this host cannot send with "
            f"--compressed-data: send stream v2 needs btrfs-progs "
            f"{shown(MIN_BTRFS_PROGS)} or newer on the sender."
        ]
        assert "compressed_data = false" in errors[0].details["hint"]
        assert not _said(findings, DiagnosticSeverity.OK)

    def test_an_old_kernel_is_an_error(self, here):
        here(MIN_BTRFS_PROGS, OLD_KERNEL)
        findings = _doctor([])._check_stream_v2_support()
        assert any(
            f"Linux {OLD_KERNEL}" in message
            for message in _said(findings, DiagnosticSeverity.ERROR)
        )


class TestEachSshTargetIsAskedWhatItReceives:
    def test_old_btrfs_progs_there_is_an_error(self, here, remotes):
        remotes.answers["bbng@old"] = (machine(OLD_PROGS, NEW_KERNEL, "bbng@old"), "")
        findings = _doctor(["ssh://bbng@old:/backup"])._check_stream_v2_support()
        assert _said(findings, DiagnosticSeverity.ERROR) == [
            f"btrfs-progs {shown(OLD_PROGS)} on bbng@old cannot receive send stream "
            f"v2: it needs btrfs-progs {shown(MIN_BTRFS_PROGS)} or newer on the "
            "receiver."
        ]

    def test_an_old_kernel_there_is_a_warning(self, here, remotes):
        remotes.answers["bbng@old"] = (
            machine(MIN_BTRFS_PROGS, OLD_KERNEL, "bbng@old"),
            "",
        )
        findings = _doctor(["ssh://bbng@old:/backup"])._check_stream_v2_support()
        (warning,) = _said(findings, DiagnosticSeverity.WARN)
        assert "decompress" in warning
        assert not _said(findings, DiagnosticSeverity.ERROR)

    def test_a_capable_target_passes(self, here, remotes):
        remotes.answers["bbng@new"] = (
            machine(MIN_BTRFS_PROGS, NEW_KERNEL, "bbng@new"),
            "",
        )
        findings = _doctor(["ssh://bbng@new:/backup"])._check_stream_v2_support()
        assert (
            f"bbng@new can receive stream v2: btrfs-progs {shown(MIN_BTRFS_PROGS)}"
            in _said(findings, DiagnosticSeverity.OK)
        )

    def test_a_target_that_cannot_be_asked_is_never_a_pass(self, here, remotes):
        remotes.answers["bbng@down"] = (None, "Connection refused")
        findings = _doctor(["ssh://bbng@down:/backup"])._check_stream_v2_support()
        about = [f for f in findings if "bbng@down" in f.message]
        assert about
        assert all(f.severity == DiagnosticSeverity.WARN for f in about)
        assert "Could not ask bbng@down" in about[0].message
        assert about[0].details["hint"] == "Connection refused"

    def test_each_host_is_asked_once_and_stores_not_at_all(self, here, remotes):
        remotes.answers["bbng@nas"] = (
            machine(MIN_BTRFS_PROGS, NEW_KERNEL, "bbng@nas"),
            "",
        )
        doctor = _doctor(
            ["ssh://bbng@nas:/backup/a", "raw:///mnt/raw", "/mnt/local"],
            ["ssh://bbng@nas:/backup/b", "raw+ssh://bbng@nas:/raw"],
        )
        doctor._check_stream_v2_support()
        assert remotes.asked == ["bbng@nas"]


class TestTheRemoteQuestion:
    @pytest.fixture
    def ssh(self, monkeypatch):
        ran: list[list[str]] = []
        reply = {"value": (0, "", "")}

        def run(cmd, timeout=30):
            ran.append(cmd)
            return reply["value"]

        monkeypatch.setattr(diagnose, "run_command", run)
        return SimpleNamespace(ran=ran, reply=reply)

    def test_it_is_the_one_a_transfer_asks_unelevated(self, ssh):
        ssh.reply["value"] = (0, "6.8.0-149-generic\nbtrfs-progs v5.16.2\n", "")
        host, reason = diagnose.remote_btrfs_host("bbng@old")
        assert host == BtrfsHost("bbng@old", (5, 16, 2), "6.8.0-149-generic")
        assert reason == ""
        (cmd,) = ssh.ran
        assert cmd[-1] == f"sh -c {shlex.quote(host_question())}"
        assert "sudo" not in cmd[-1]

    def test_a_host_without_btrfs_answers_with_no_version(self, ssh):
        ssh.reply["value"] = (127, "6.8.0-149-generic\nsh: 1: btrfs: not found\n", "")
        host, reason = diagnose.remote_btrfs_host("bbng@old")
        assert host == BtrfsHost("bbng@old", None, "6.8.0-149-generic")
        assert reason == ""

    @pytest.mark.parametrize("returncode", [255, diagnose.LOCAL_FAILURE])
    def test_a_question_that_was_not_asked_says_why(self, ssh, returncode):
        ssh.reply["value"] = (returncode, "", "ssh: connect to host old: refused\n")
        assert diagnose.remote_btrfs_host("bbng@old") == (
            None,
            "ssh: connect to host old: refused",
        )
