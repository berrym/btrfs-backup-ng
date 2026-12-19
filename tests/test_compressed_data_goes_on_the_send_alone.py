"""``--compressed-data`` goes on every real ``btrfs send``, and on nothing else.

``btrfs receive`` does not take the flag, and a ``--no-data`` measurement has no
data to compress, so either would be an invalid or pointless command. The flag
belongs to the endpoint that owns the snapshot, on every route: an ssh://
target runs the local ``btrfs send`` of its own pipeline, but its flags are the
source's, the ones the stream v2 check judged before the transfer began.

The inventory at the end is deliberate: a new place that builds a send must be
classed as a live send or a metadata-only probe rather than escape these tests.
"""

from __future__ import annotations

import ast
import collections
import io
import logging
import os
import subprocess
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

import btrfs_backup_ng.core.estimate as estimate_mod
import btrfs_backup_ng.endpoint.common as endpoint_common_mod
import btrfs_backup_ng.endpoint.ssh as ssh_mod
from btrfs_backup_ng.endpoint.common import Endpoint
from btrfs_backup_ng.endpoint.local import LocalEndpoint
from btrfs_backup_ng.endpoint.ssh import (
    SSHEndpoint,
    _source_send_flags,
)
from btrfs_backup_ng.endpoint.ssh import (
    _build_receive_command as build_ssh_receive_command,
)

from .stream_v2 import FLAG, bare_endpoint, snapshot_at

SRC = Path(__file__).resolve().parent.parent / "src" / "btrfs_backup_ng"


def _remote_endpoint(*, compressed_data=False, compress="none"):
    endpoint = SSHEndpoint.__new__(SSHEndpoint)
    endpoint.config = {
        "path": "/backup",
        "ssh_sudo": True,
        "passwordless": True,
        "compressed_data": compressed_data,
        "compress": compress,
    }
    endpoint.hostname = "backup-host"
    endpoint.ssh_manager = MagicMock()
    endpoint.ssh_manager.get_ssh_base_cmd.return_value = [
        "ssh",
        "-o",
        "ControlPath=/tmp/cm",
        "user@backup-host",
    ]
    return endpoint


def _capture_send(monkeypatch, endpoint, snapshot, **kwargs):
    captured = {}

    def fake_popen(cmd, **popen_kwargs):
        captured["cmd"] = cmd
        captured["popen_kwargs"] = popen_kwargs
        return MagicMock(spec=subprocess.Popen)

    monkeypatch.setattr(ssh_mod.subprocess, "Popen", fake_popen)
    endpoint.send(snapshot, **kwargs)
    return captured


class _FakeProcess:
    """A started local process whose stdout already holds a stream's start."""

    def __init__(self):
        read_fd, write_fd = os.pipe()
        os.write(write_fd, b"btrfs-stream\x00payload")
        os.close(write_fd)
        self.stdout = os.fdopen(read_fd, "rb")
        self.stderr = io.BytesIO(b"")
        self.returncode = 0

    def poll(self):
        return 0

    def wait(self, timeout=None):
        return 0

    def terminate(self):
        pass

    def kill(self):
        pass


def _direct_transfer_argv(*, send_flags, target_compressed_data, compress="none"):
    """Drive the direct SSH strategy and record the argv it starts processes with.

    ``target_compressed_data`` is the ssh:// target's OWN setting, which is
    not what decides the send."""
    endpoint = SSHEndpoint.__new__(SSHEndpoint)
    endpoint.config = {
        "path": "/dest",
        "compress": compress,
        "compressed_data": target_compressed_data,
        "ssh_sudo": True,
        "username": "u",
        "port": 22,
    }
    endpoint.hostname = "nas"
    endpoint.ssh_manager = MagicMock()
    endpoint.ssh_manager.control_path = "/run/cm.sock"
    endpoint._check_command_exists = lambda command: False
    endpoint.artifact_exists = lambda *args, **kwargs: False
    endpoint._estimate_snapshot_size = lambda *args, **kwargs: None
    endpoint._diagnostics_cache = {}
    endpoint._run_diagnostics = MagicMock(
        return_value=collections.defaultdict(
            lambda: True,
            {"passwordless_sudo": True, "btrfs_version": "6.0", "remote_os": "linux"},
        )
    )

    seen: dict[str, list[str] | None] = {"send": None, "compress": None}
    processes = []

    class _Stop(Exception):
        pass

    def fake_popen(cmd, *args, **kwargs):
        argv = list(cmd) if isinstance(cmd, (list, tuple)) else [str(cmd)]
        if argv and argv[0] == "ssh":
            raise _Stop  # the remote command is the last thing this needs
        process = _FakeProcess()
        processes.append(process)
        seen["send" if "send" in argv and "btrfs" in argv else "compress"] = argv
        return process

    with (
        patch.object(ssh_mod.subprocess, "Popen", fake_popen),
        patch.object(ssh_mod.os.path, "exists", lambda path: True),
        patch.object(ssh_mod.os, "geteuid", lambda: 0),
    ):
        try:
            endpoint._try_direct_transfer(
                source_path="/snaps/snap",
                dest_path="/dest",
                snapshot_name="snap",
                parent_path=None,
                show_progress=False,
                send_flags=send_flags,
            )
        except _Stop:
            pass
        finally:
            for process in processes:
                process.stdout.close()
    assert seen["send"] is not None, "no btrfs send was started"
    return seen


def _shell_pipeline_command(monkeypatch, *, send_flags, target_compressed_data):
    endpoint = SSHEndpoint.__new__(SSHEndpoint)
    endpoint.config = {
        "path": "/remote/dest",
        "username": "u",
        "ssh_sudo": False,
        "compress": "none",
        "compressed_data": target_compressed_data,
    }
    endpoint.hostname = "nas"
    endpoint.ssh_manager = MagicMock(_cached_ssh_password=None, control_path="/tmp/cp")
    endpoint._cached_sudo_password = None
    endpoint.artifact_exists = MagicMock(return_value=False)
    endpoint._estimate_snapshot_size = MagicMock(return_value=None)
    endpoint._check_command_exists = MagicMock(return_value=False)
    endpoint._verify_snapshot_exists = MagicMock(return_value=False)
    endpoint._cleanup_partial_subvolume = MagicMock()
    launched = []

    def fake_popen(cmd, **kwargs):
        launched.append(cmd)
        process = MagicMock()
        process.stderr = SimpleNamespace(read=lambda size=-1: b"")
        process.wait.return_value = 1
        process.returncode = 1
        return process

    monkeypatch.setattr(ssh_mod.os, "geteuid", lambda: 0)
    monkeypatch.setattr(ssh_mod.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(ssh_mod.subprocess, "Popen", fake_popen)
    endpoint._do_shell_pipeline_transfer(
        source_path="/src/snapshot",
        dest_path="/d/5",
        snapshot_name="snapshot",
        send_flags=send_flags,
    )
    (command,) = launched
    return command


class TestAnEndpointSaysItsSendFlags:
    @pytest.mark.parametrize(
        "configured,expected", [(True, [FLAG]), (False, [])], ids=["on", "off"]
    )
    def test_they_follow_its_configuration(self, configured, expected):
        endpoint = bare_endpoint(compressed_data=configured)
        assert endpoint.send_flags == expected

    def test_each_read_sees_the_configuration_as_it_is_then(self):
        """Endpoints built with __new__ and later reconfigured must not go stale."""
        endpoint = bare_endpoint(compressed_data=True, btrfs_debug=True)
        assert endpoint.send_flags == [FLAG]
        assert endpoint.btrfs_flags == ["-vv"]
        endpoint.config["compressed_data"] = False
        assert endpoint.send_flags == []
        assert endpoint.btrfs_flags == ["-vv"]

    def test_the_constructor_stores_a_real_boolean(self, tmp_path):
        endpoint = Endpoint(
            config={"path": str(tmp_path), "compressed_data": 1, "fs_checks": "skip"}
        )
        assert endpoint.config["compressed_data"] is True
        assert isinstance(endpoint.config["compressed_data"], bool)

    def test_the_ssh_constructor_keeps_it(self, tmp_path, monkeypatch):
        """The __new__ harnesses here bypass init's whitelist; production must not."""
        monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.delenv("SUDO_USER", raising=False)
        endpoint = SSHEndpoint(
            hostname="host",
            config={"path": "/backup", "compressed_data": True},
        )
        assert endpoint.config["compressed_data"] is True
        assert endpoint.send_flags == [FLAG]


class TestALocalSendCarriesIt:
    def test_once_right_after_send_and_before_the_parent(self):
        endpoint = bare_endpoint(LocalEndpoint, compressed_data=True)
        command = endpoint._build_send_command(
            snapshot_at("/snapshots/new"), parent=snapshot_at("/snapshots/parent")
        )
        flag = (FLAG, False)
        assert command.count(flag) == 1
        assert command.index(flag) == command.index(("send", False)) + 1
        assert command.index(flag) < command.index(("-p", False))
        assert command[-2:] == [
            ("/snapshots/parent", True),
            ("/snapshots/new", True),
        ]

    def test_off_it_is_the_command_it_always_was(self, caplog):
        caplog.set_level(logging.DEBUG)
        endpoint = bare_endpoint(LocalEndpoint, compressed_data=False)
        command = endpoint._build_send_command(snapshot_at("/snapshots/new"))
        assert command == [
            ("btrfs", False),
            ("send", False),
            ("/snapshots/new", True),
        ]

    def test_it_goes_with_btrfs_debug(self, caplog):
        caplog.set_level(logging.DEBUG)
        endpoint = bare_endpoint(LocalEndpoint, compressed_data=True, btrfs_debug=True)
        command = endpoint._build_send_command(snapshot_at("/snapshots/new"))
        words = [word for word, _normalise in command]
        assert "-vv" in words
        assert words.count(FLAG) == 1


class TestAReceiveNeverCarriesIt:
    def test_the_tuple_receive_command(self):
        endpoint = bare_endpoint(compressed_data=True, btrfs_debug=True)
        command = endpoint._build_receive_command(Path("/destination"))
        assert FLAG not in [word for word, _normalise in command]
        assert "-vv" in [word for word, _normalise in command]

    @pytest.mark.parametrize(
        "kwargs",
        [
            {},
            {"use_sudo": True, "verbose": True},
            {"decompress": "zstd", "verbose": True},
        ],
    )
    def test_the_ssh_receive_string(self, kwargs):
        assert FLAG not in build_ssh_receive_command("/destination", **kwargs)


class TestAMetadataProbeNeverCarriesIt:
    def test_the_local_stream_check(self, monkeypatch):
        endpoint = bare_endpoint(LocalEndpoint, compressed_data=True)
        run = MagicMock(return_value=SimpleNamespace(returncode=0, stderr=b""))
        monkeypatch.setattr(endpoint_common_mod.subprocess, "run", run)
        endpoint.test_send_stream(
            snapshot_at("/snapshots/new"), parent=snapshot_at("/snapshots/parent")
        )
        command = run.call_args.args[0]
        assert "--no-data" in command
        assert FLAG not in command

    def test_the_ssh_stream_check(self, monkeypatch):
        endpoint = bare_endpoint(
            SSHEndpoint, path="/backup", compressed_data=True, ssh_sudo=False
        )
        asked = MagicMock(return_value=SimpleNamespace(returncode=0, stderr=b""))
        monkeypatch.setattr(endpoint, "_exec_remote_command", asked)
        endpoint.test_send_stream(
            snapshot_at("/backup/new"), parent=snapshot_at("/backup/parent")
        )
        command = asked.call_args.args[0]
        assert "--no-data" in command
        assert FLAG not in command

    def test_the_incremental_size_estimate(self, monkeypatch):
        """The size probe is --no-data even in a process using compressed sends."""
        run = MagicMock(
            return_value=SimpleNamespace(returncode=0, stdout=b"stream", stderr=b"")
        )
        monkeypatch.setattr(estimate_mod.os, "geteuid", lambda: 0)
        monkeypatch.setattr(estimate_mod.subprocess, "run", run)
        size, method = estimate_mod.estimate_incremental_size(
            "/snapshots/new", "/snapshots/parent"
        )
        assert (size, method) == (6, "send_no_data")
        command = run.call_args.args[0]
        assert "--no-data" in command
        assert FLAG not in command


class TestARemoteSendCarriesItsOwn:
    """A restore from ssh:// runs ``btrfs send`` on the remote: the remote is
    the source there, and its own flags are the send's."""

    def test_before_the_parent_with_sudo_and_quoting_intact(self, monkeypatch):
        endpoint = _remote_endpoint(compressed_data=True)
        captured = _capture_send(
            monkeypatch,
            endpoint,
            snapshot_at("/backup/new snapshot"),
            parent=snapshot_at("/backup/parent snapshot"),
        )
        remote = captured["cmd"][-1]
        assert "sudo -n btrfs send --compressed-data -p" in remote
        assert remote.index(FLAG) < remote.index("-p")
        assert "'/backup/parent snapshot'" in remote
        assert "'/backup/new snapshot'" in remote
        assert captured["popen_kwargs"]["stdout"] is subprocess.PIPE

    def test_off_it_is_left_out(self, monkeypatch):
        endpoint = _remote_endpoint(compressed_data=False)
        captured = _capture_send(
            monkeypatch,
            endpoint,
            snapshot_at("/backup/new"),
            parent=snapshot_at("/backup/parent"),
        )
        assert FLAG not in captured["cmd"][-1]

    def test_a_compressed_transport_gets_the_send_with_it(self):
        endpoint = _remote_endpoint(compressed_data=True, compress="zstd")
        endpoint._compressed_remote_send = MagicMock(
            return_value=MagicMock(spec=subprocess.Popen)
        )
        endpoint.send(snapshot_at("/backup/new"), parent=snapshot_at("/backup/parent"))
        remote_send, _ssh_base, method, _password = (
            endpoint._compressed_remote_send.call_args.args
        )
        assert "btrfs send --compressed-data -p" in remote_send
        assert method == "zstd"


class TestAnSshTargetSendsWithTheSourcesFlags:
    """The pipeline an ssh:// target builds runs the local ``btrfs send``; the
    send is the source's. A target configured otherwise than its source (a
    ``transfer`` whose target endpoint came from elsewhere, a test rig, a
    future command) still sends what the source's setting and the v2 check
    said."""

    @pytest.mark.parametrize(
        "source_on,target_on",
        [(True, False), (False, True), (True, True)],
        ids=["source-only", "target-only", "both"],
    )
    def test_the_direct_route(self, source_on, target_on):
        seen = _direct_transfer_argv(
            send_flags=[FLAG] if source_on else [],
            target_compressed_data=target_on,
        )
        send = seen["send"]
        assert send is not None
        if source_on:
            assert send[send.index("send") + 1] == FLAG
            assert send.count(FLAG) == 1
        else:
            assert FLAG not in send

    def test_the_direct_route_with_stream_compression(self):
        seen = _direct_transfer_argv(
            send_flags=[FLAG], target_compressed_data=False, compress="zstd"
        )
        assert seen["send"] is not None
        assert FLAG in seen["send"]
        assert seen["compress"] is not None
        assert any("zstd" in part for part in seen["compress"])

    @pytest.mark.parametrize(
        "source_on,target_on",
        [(True, False), (False, True)],
        ids=["source-only", "target-only"],
    )
    def test_the_shell_pipeline(self, monkeypatch, source_on, target_on):
        command = _shell_pipeline_command(
            monkeypatch,
            send_flags=[FLAG] if source_on else [],
            target_compressed_data=target_on,
        )
        assert "btrfs send" in command
        assert ("btrfs send --compressed-data" in command) is source_on

    @pytest.mark.parametrize(
        "source_on,target_on",
        [(True, False), (False, True)],
        ids=["source-only", "target-only"],
    )
    def test_send_receive_hands_the_route_the_sources_flags(self, source_on, target_on):
        target = _remote_endpoint(compressed_data=target_on)
        target._require_remote_destination = lambda path: True
        target._run_diagnostics = MagicMock(
            return_value=collections.defaultdict(lambda: True)
        )
        target._try_direct_transfer = MagicMock(return_value=True)
        source = bare_endpoint(LocalEndpoint, compressed_data=source_on)
        snapshot = SimpleNamespace(
            endpoint=source,
            get_path=lambda: "/snaps/snap",
            get_name=lambda: "snap",
        )

        assert target.send_receive(snapshot) is True

        expected = [FLAG] if source_on else []
        assert target._try_direct_transfer.call_args.kwargs["send_flags"] == expected

    def test_a_snapshot_without_an_endpoint_sends_without_flags(self):
        assert _source_send_flags(SimpleNamespace()) == []
        assert _source_send_flags(SimpleNamespace(endpoint=MagicMock())) == []


def _send_construction_sites():
    """Where a list/tuple literal holds both ``btrfs`` and ``send``, by the
    function building it: the argv-style construction sites. A send spelled
    inside one shell string is not seen here; those sites are classed below by
    name and covered by their own tests."""
    found = Counter()
    for path in SRC.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        parents = {
            child: parent
            for parent in ast.walk(tree)
            for child in ast.iter_child_nodes(parent)
        }
        for node in ast.walk(tree):
            if not isinstance(node, (ast.List, ast.Tuple)):
                continue
            strings = {
                child.value
                for child in ast.walk(node)
                if isinstance(child, ast.Constant) and isinstance(child.value, str)
            }
            if not {"btrfs", "send"} <= strings:
                continue
            current = node
            while current in parents and not isinstance(
                parents[current], (ast.FunctionDef, ast.AsyncFunctionDef)
            ):
                current = parents[current]
            enclosing = parents.get(current)
            function = (
                enclosing.name
                if isinstance(enclosing, (ast.FunctionDef, ast.AsyncFunctionDef))
                else "<module-level>"
            )
            found[(str(path.relative_to(SRC)), function)] += 1
    return found


class TestEverySendIsAccountedFor:
    def test_each_place_that_builds_one_carries_the_flags_or_probes(self):
        carries_send_flags = {
            ("endpoint/common.py", "_build_send_command"),
            ("endpoint/ssh.py", "send"),
            ("endpoint/ssh.py", "_do_shell_pipeline_transfer"),
            ("endpoint/ssh.py", "_try_direct_transfer"),
        }
        no_data_probe = {
            ("core/estimate.py", "estimate_incremental_size"),
            ("endpoint/common.py", "test_send_stream"),
            ("endpoint/ssh.py", "test_send_stream"),
        }
        expected = Counter({site: 1 for site in carries_send_flags | no_data_probe})
        assert _send_construction_sites() == expected
