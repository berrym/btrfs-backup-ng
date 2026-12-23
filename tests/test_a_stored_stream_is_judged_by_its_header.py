"""A raw source is judged by the stream it stores, not by this run's setting.

A raw store runs no ``btrfs send``: a stream written as v2 stays v2 whatever
the restore's configuration says, and receiving it needs btrfs-progs 6.0+.
Its version is read from its header (``stored_stream_is_v2``) after the
restore pipeline has decoded it, and only where the answer can change
something: a receiver that cannot take v2, or that would decompress it.
"""

from __future__ import annotations

import builtins
import io
import logging
import subprocess
import time

import pytest

import btrfs_backup_ng.core.operations as operations_mod
from btrfs_backup_ng import __util__
from btrfs_backup_ng.core.compressed_send import (
    MIN_BTRFS_PROGS,
    STREAM_HEADER_SIZE,
    stream_header_is_v2,
)
from btrfs_backup_ng.endpoint import raw as raw_mod
from btrfs_backup_ng.endpoint.local import LocalEndpoint
from btrfs_backup_ng.endpoint.raw import RawEndpoint, SSHRawEndpoint
from btrfs_backup_ng.endpoint.raw_metadata import RawSnapshot

from .stream_v2 import (
    NEW_KERNEL,
    OLD_KERNEL,
    OLD_PROGS,
    PROGS_MINIMUM,
    V1_HEAD,
    V2_HEAD,
    answering,
    bare_endpoint,
    machine,
    shown,
)

requires_zstd = pytest.mark.requires_tool("zstd")
requires_openssl = pytest.mark.requires_tool("openssl")


class _Decoded:
    """A started restore pipeline as the header reader sees it: decoded bytes
    on stdout, already finished."""

    def __init__(self, data: bytes):
        self.stdout = io.BytesIO(data)
        self.stderr = io.BytesIO(b"")

    def poll(self):
        return 0

    def wait(self, timeout=None):
        return 0


def _stored(tmp_path, head: bytes, **store_config):
    stream = tmp_path / "snap.btrfs"
    stream.write_bytes(head + b"\0" * 64)
    store = bare_endpoint(RawEndpoint, path=str(tmp_path), **store_config)
    return store, RawSnapshot(name="snap", stream_path=stream, endpoint=store)


def _receiver(monkeypatch, progs, kernel, tmp_path):
    return answering(
        monkeypatch,
        bare_endpoint(LocalEndpoint, path=str(tmp_path / "restore-into")),
        machine(progs, kernel),
    )


def _refusal(snapshot, destination) -> str | None:
    try:
        operations_mod._require_stream_v2_support(snapshot, destination)
    except __util__.AbortError as e:
        return str(e)
    return None


def _count_opens(monkeypatch, store) -> list[object]:
    opened: list[object] = []
    real = store._open_stored_stream

    def counted(snapshot):
        opened.append(snapshot)
        return real(snapshot)

    monkeypatch.setattr(store, "_open_stored_stream", counted)
    return opened


class TestTheHeaderSaysTheVersion:
    def test_through_the_same_cat_a_restore_reads_with(self, tmp_path):
        """A truncated header is no stream, and a missing one nothing to judge."""
        store, snapshot = _stored(tmp_path, V1_HEAD)
        stream = snapshot.stream_path
        for head, expected in ((V1_HEAD, False), (V2_HEAD, True)):
            stream.write_bytes(head + b"\0" * 64)
            assert store.stored_stream_is_v2(snapshot) is expected, head.hex()
        stream.write_bytes(V2_HEAD[: STREAM_HEADER_SIZE - 1])
        assert not store.stored_stream_is_v2(snapshot)
        stream.unlink()
        assert not store.stored_stream_is_v2(snapshot)

    @requires_zstd
    def test_a_stream_compressed_at_rest_is_read_after_decompression(self, tmp_path):
        """A restore decodes before ``btrfs receive`` sees a byte, so the header
        is read after the decoder too. The file as stored holds no header at
        all; judged by it, a v2 stream would reach a receiver that cannot read
        it."""
        store = bare_endpoint(RawEndpoint, path=str(tmp_path))
        plain = tmp_path / "plain"
        plain.write_bytes(V2_HEAD + b"\0" * 64)
        packed = tmp_path / "snap.btrfs.zst"
        with packed.open("wb") as sink:
            subprocess.run(["zstd", "-q", "-c", str(plain)], stdout=sink, check=True)

        snapshot = RawSnapshot(name="snap", stream_path=packed, compress="zstd")
        assert not stream_header_is_v2(packed.read_bytes()[:STREAM_HEADER_SIZE])
        assert store.stored_stream_is_v2(snapshot) is True

    @requires_openssl
    def test_an_encrypted_stream_is_read_after_decryption(self, tmp_path, monkeypatch):
        monkeypatch.setenv("BTRFS_BACKUP_PASSPHRASE", "correct horse battery staple")
        writer = RawEndpoint(config={"path": str(tmp_path), "encrypt": "openssl_enc"})
        source = tmp_path / "src.bin"
        source.write_bytes(V2_HEAD + b"\0" * 4096)
        with open(source, "rb") as stdin:
            proc = writer.receive(stdin, snapshot_name="snap")
            proc.communicate()
        assert proc.returncode == 0
        writer.commit_receive()

        store = RawEndpoint(config={"path": str(tmp_path)})
        (snapshot,) = store.list_snapshots()
        assert snapshot.encrypt == "openssl_enc"
        stored = snapshot.stream_path.read_bytes()[:STREAM_HEADER_SIZE]
        assert not stream_header_is_v2(stored)
        assert store.stored_stream_is_v2(snapshot) is True

    def test_raw_ssh_reads_the_remote_stream_not_a_local_file(
        self, monkeypatch, tmp_path
    ):
        """raw+ssh reads the header where ``send`` reads the stream: over ssh,
        decoded here. A file of the restoring host at the remote's path -- the
        arrangement the README suggests -- is never opened for it."""
        decoy = tmp_path / "root.btrfs"  # what the remote's path may name here
        decoy.write_bytes(V2_HEAD + b"\0" * 64)
        remote = bare_endpoint(SSHRawEndpoint, path=str(tmp_path))
        remote.hostname = "nas"
        remote.username = None
        remote.port = 22
        remote.ssh_key = None
        remote.ssh_opts = []
        remote.ssh_auth_sock = None
        remote.ssh_host_key_policy = "accept-new"
        remote.ssh_sudo = False
        remote._file_ops_direct = None
        snapshot = RawSnapshot(name="root", stream_path=decoy, endpoint=remote)
        launched = []
        said = {}

        def pipeline(shell_cmd, **kwargs):
            launched.append(shell_cmd)
            return _Decoded(said["head"])

        real_open = builtins.open

        def no_decoy(file, *args, **kwargs):
            if str(file) == str(decoy):
                raise AssertionError("a file of this host was read for the remote")
            return real_open(file, *args, **kwargs)

        monkeypatch.setattr(raw_mod, "_popen_pipeline_pipefail", pipeline)
        monkeypatch.setattr(builtins, "open", no_decoy)

        # The remote's stream decides, against what the local decoy says.
        said["head"] = V1_HEAD + b"\0" * 64
        assert remote.stored_stream_is_v2(snapshot) is False
        said["head"] = V2_HEAD + b"\0" * 64
        assert remote.stored_stream_is_v2(snapshot) is True
        assert [
            command.split("'cat ", 1)[1].split("'", 1)[0] for command in launched
        ] == [str(decoy), str(decoy)]
        assert all(command.startswith("ssh ") for command in launched)


class TestTheReadingIsStopped:
    def test_a_decoder_that_would_go_on_is_stopped_once_the_header_is_read(
        self, tmp_path, monkeypatch
    ):
        """A decoder, or an ssh connection, keeps going after its reader has
        what it needs: one that ignores SIGPIPE and has more to do would hold
        on until the run ends."""
        store, snapshot = _stored(tmp_path, V2_HEAD)
        started: list[subprocess.Popen] = []

        def lingering(_snapshot):
            proc = subprocess.Popen(
                [
                    "sh",
                    "-c",
                    "trap '' PIPE; cat \"$1\"; sleep 60",
                    "sh",
                    str(snapshot.stream_path),
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            started.append(proc)
            return proc

        monkeypatch.setattr(store, "_open_stored_stream", lingering)
        begun = time.monotonic()
        try:
            assert store.stored_stream_is_v2(snapshot) is True
            (proc,) = started
            assert proc.poll() is not None, "the decoder was left running"
            assert time.monotonic() - begun < 30
        finally:
            for proc in started:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()


class TestTheStreamIsJudgedWhereItMatters:
    def test_a_v2_stream_is_refused_to_a_receiver_that_cannot_take_it(
        self, monkeypatch, tmp_path
    ):
        """Whatever the restore's own setting: turning it off cannot make a
        stored v2 stream v1."""
        store, snapshot = _stored(tmp_path, V2_HEAD, compressed_data=False)
        old = _receiver(monkeypatch, OLD_PROGS, NEW_KERNEL, tmp_path)
        refused = _refusal(snapshot, old)
        assert refused is not None
        assert refused.splitlines() == [
            "This transfer uses send stream v2, and a side cannot do it:",
            f"  - btrfs-progs {shown(OLD_PROGS)} on this host cannot receive send "
            f"stream v2: it needs {PROGS_MINIMUM} on the receiver.",
            "Upgrade btrfs-progs on the named hosts: turning compressed_data off "
            "cannot convert an existing v2 stream.",
        ]

    @pytest.mark.parametrize(
        "head", [V1_HEAD, b"\0" * STREAM_HEADER_SIZE], ids=["v1", "no-stream"]
    )
    def test_anything_else_is_not_refused(self, monkeypatch, tmp_path, head):
        """v1 needs nothing special however the restore is configured, and
        something that is no stream at all is not known to be v2."""
        _store, snapshot = _stored(tmp_path, head, compressed_data=True)
        old = _receiver(monkeypatch, OLD_PROGS, NEW_KERNEL, tmp_path)
        assert _refusal(snapshot, old) is None

    def test_a_capable_receiver_never_opens_it(self, monkeypatch, tmp_path):
        """Reading the header starts the whole decoding pipeline (a decrypt, an
        ssh connection) once more per snapshot; a receiver that can take any
        stream gains nothing from it."""
        store, snapshot = _stored(tmp_path, V2_HEAD, compressed_data=True)
        opened = _count_opens(monkeypatch, store)
        capable = _receiver(monkeypatch, MIN_BTRFS_PROGS, NEW_KERNEL, tmp_path)
        assert _refusal(snapshot, capable) is None
        assert opened == []

    def test_a_raw_destination_never_opens_it(self, monkeypatch, tmp_path):
        store, snapshot = _stored(tmp_path, V2_HEAD)
        opened = _count_opens(monkeypatch, store)
        assert _refusal(snapshot, bare_endpoint(RawEndpoint, path="/other")) is None
        assert opened == []

    def test_a_receiver_that_cannot_take_it_opens_it_once(self, monkeypatch, tmp_path):
        store, snapshot = _stored(tmp_path, V1_HEAD)
        opened = _count_opens(monkeypatch, store)
        old = _receiver(monkeypatch, OLD_PROGS, NEW_KERNEL, tmp_path)
        assert _refusal(snapshot, old) is None
        assert len(opened) == 1

    def test_a_receiver_that_would_decompress_is_told_so_for_a_v2_stream(
        self, monkeypatch, tmp_path, caplog
    ):
        store, snapshot = _stored(tmp_path, V2_HEAD)
        opened = _count_opens(monkeypatch, store)
        old_kernel = _receiver(monkeypatch, MIN_BTRFS_PROGS, OLD_KERNEL, tmp_path)
        with caplog.at_level(logging.WARNING, logger="btrfs_backup_ng.core.operations"):
            assert _refusal(snapshot, old_kernel) is None
        assert len(opened) == 1
        assert [
            r.getMessage() for r in caplog.records if "decompress" in r.getMessage()
        ]

    def test_a_v1_stream_is_not_advised_about(self, monkeypatch, tmp_path, caplog):
        _store, snapshot = _stored(tmp_path, V1_HEAD)
        old_kernel = _receiver(monkeypatch, MIN_BTRFS_PROGS, OLD_KERNEL, tmp_path)
        with caplog.at_level(logging.WARNING, logger="btrfs_backup_ng.core.operations"):
            assert _refusal(snapshot, old_kernel) is None
        assert not [
            r.getMessage() for r in caplog.records if "decompress" in r.getMessage()
        ]
