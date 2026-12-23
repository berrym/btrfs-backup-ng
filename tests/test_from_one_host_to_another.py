"""A backup from a volume on one host to a target on another.

The stream is sent by the volume's host and received by the target's.
This machine starts both ends and passes the stream from one connection
into the other; it stores nothing and, where the stream is compressed,
neither compresses nor decompresses it. Each test names one thing that
has to hold for that to be a backup:

  * what refuses such a pair is asked before a snapshot is taken;
  * the target takes its send from the host the snapshot is on, and
    starts none of its own;
  * no send is started only to be stopped;
  * a failure names the end that failed, and a send that ended because
    its reader had gone is not taken for the failure.
"""

from __future__ import annotations

import shutil
import subprocess
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from btrfs_backup_ng import __util__
from btrfs_backup_ng.cli import common
from btrfs_backup_ng.config.schema import TargetConfig, VolumeConfig
from btrfs_backup_ng.core import operations, remote_source
from btrfs_backup_ng.endpoint import ssh as ssh_module
from btrfs_backup_ng.endpoint.ssh import SSHEndpoint

FAR = "ssh://backup@far.example.net/srv/data"
NAS = "ssh://keeper@nas.example.net/backup/far"


class _Host:
    """A host that answers the two questions a relay asks of one."""

    def __init__(
        self, name, *, sudo=True, asks=False, programs=("zstd", "gzip"), away=False
    ):
        self.hostname = name
        self.config = {"ssh_sudo": sudo}
        self.asks = asks
        self.away = away
        self.programs = set(programs)
        self.ran: list[list[str]] = []
        self.steps: list[str] = []
        self.ssh_manager = SimpleNamespace(
            stop_master=lambda: self.steps.append("closed")
        )

    def prepare(self):
        self.steps.append("prepared")

    def _exec_remote_command(self, command, **kwargs):
        command = [str(c) for c in command]
        self.ran.append(command)
        self.steps.append("asked")
        assert kwargs.get("check") is False
        if self.away:
            return SimpleNamespace(
                returncode=255, stderr=b"ssh: connect to host: Connection refused"
            )
        if command[:4] == ["env", "LC_ALL=C", "sudo", "-n"]:
            if self.asks:
                return SimpleNamespace(
                    returncode=1, stderr=b"sudo: a password is required\n"
                )
            return SimpleNamespace(returncode=0, stderr=b"")
        program = command[2].split("command -v ", 1)[1].split()[0]
        said = b"found\n" if program in self.programs else b"lacking\n"
        return SimpleNamespace(returncode=0, stdout=said, stderr=b"")


def _volume(*targets, path=FAR, **more) -> VolumeConfig:
    return VolumeConfig(
        path=path,
        snapshot_prefix="far-",
        targets=[TargetConfig(path=t) for t in targets],
        **more,
    )


def _problems(volume, source, far=None, method=None, opened=None):
    reached = [] if opened is None else opened

    def open_target(target):
        reached.append(target.path)
        if isinstance(far, Exception):
            raise far
        return far

    return remote_source.relay_problems(
        source, volume, lambda target: method, open_target
    )


class TestWhatIsAskedBeforeASnapshotIsTaken:
    @pytest.mark.parametrize(
        "target", ["/backup/far", "raw:///backup/far", "raw+ssh://nas/backup/far"]
    )
    def test_a_target_that_is_no_relay_asks_nothing_of_anyone(self, target):
        source = _Host("far.example.net", asks=True)
        assert _problems(_volume(target), source, _Host("nas", asks=True)) == {}
        assert source.ran == []

    def test_a_volume_on_this_machine_is_no_relay(self):
        source = _Host("here", asks=True)
        volume = _volume(NAS, path="/srv/data")
        assert remote_source.relayed_targets(volume) == []
        assert _problems(volume, source, _Host("nas", asks=True)) == {}
        assert source.ran == []

    def test_two_hosts_that_ask_for_nothing_are_served(self):
        source, far, opened = _Host("far.example.net"), _Host("nas.example.net"), []
        volume = _volume("/backup/far", NAS)
        assert _problems(volume, source, far, opened=opened) == {}
        # In the one language its answer is read in.
        asked = ["env", "LC_ALL=C", "sudo", "-n", "btrfs", "--version"]
        assert source.ran == [asked] and far.ran == [asked]
        assert opened == [NAS]
        # Connected as the transfer will connect, and not left connected.
        assert far.steps == ["prepared", "asked", "closed"]

    @pytest.mark.parametrize(
        "said",
        [
            b"sudo: a password is required",
            b"sudo: a terminal is required to read the password; either use ...",
        ],
    )
    def test_only_sudo_saying_so_is_a_host_that_asks(self, said):
        source, far = _Host("far.example.net"), _Host("nas.example.net")
        far._exec_remote_command = lambda command, **k: SimpleNamespace(
            returncode=1, stderr=said
        )
        assert list(_problems(_volume(NAS), source, far)) == [NAS]

    @pytest.mark.parametrize("which", ["source", "target"])
    def test_a_host_that_cannot_be_reached_did_not_ask_for_a_password(self, which):
        """It is refused when it is opened, for what is wrong with it. Taken
        for one that asks, a target that was only away was told to change
        its sudo rule, and a volume with no other target took no snapshot."""
        source = _Host("far.example.net", away=which == "source")
        far = _Host("nas.example.net", away=which == "target")
        assert _problems(_volume(NAS), source, far) == {}
        assert far.steps[-1] == "closed"

    def test_a_host_without_sudo_did_not_ask_for_one_either(self):
        source, far = _Host("far.example.net"), _Host("nas.example.net")
        far._exec_remote_command = lambda command, **k: SimpleNamespace(
            returncode=127, stderr=b"sh: sudo: not found"
        )
        assert _problems(_volume(NAS), source, far) == {}

    def test_a_source_that_asks_for_a_password_refuses_every_such_target(self):
        source, far, opened = _Host("far.example.net", asks=True), _Host("nas"), []
        volume = _volume(NAS, "/backup/far", "ssh://other/backup")
        found = _problems(volume, source, far, opened=opened)
        assert sorted(found) == sorted([NAS, "ssh://other/backup"])
        for said in found.values():
            assert "`sudo btrfs` on backup@far.example.net" in said
            assert "Nothing was transferred." in said
        # Asked once, and no target is opened to be told the same.
        assert len(source.ran) == 1 and opened == []

    def test_a_target_that_asks_for_a_password_is_the_one_refused(self):
        source, far = _Host("far.example.net"), _Host("nas.example.net", asks=True)
        found = _problems(_volume(NAS), source, far)
        assert list(found) == [NAS]
        assert "`sudo btrfs` on nas.example.net" in found[NAS]

    @pytest.mark.parametrize("which", ["source", "target"])
    def test_a_host_that_does_not_elevate_is_asked_nothing_about_sudo(self, which):
        """It connects as an account that runs btrfs itself."""
        source = _Host("far.example.net", sudo=which != "source", asks=True)
        far = _Host("nas.example.net", sudo=which != "target", asks=True)
        (source if which == "target" else far).asks = False
        assert _problems(_volume(NAS), source, far) == {}
        assert (source if which == "source" else far).ran == []

    def test_the_compressor_has_to_be_where_the_stream_is_sent(self):
        source = _Host("far.example.net", programs=("gzip",))
        far, opened = _Host("nas.example.net"), []
        found = _problems(_volume(NAS), source, far, method="zstd", opened=opened)
        assert list(found) == [NAS]
        said = found[NAS]
        assert "compress = 'zstd'" in said and "needs zstd on backup@far" in said
        assert "Nothing was transferred." in said
        assert opened == []
        assert _problems(_volume(NAS), source, far, method="gzip") == {}

    @pytest.mark.parametrize("method", [None, "none"])
    def test_an_uncompressed_stream_asks_for_no_compressor(self, method):
        source = _Host("far.example.net", programs=())
        assert _problems(_volume(NAS), source, _Host("nas"), method=method) == {}
        assert not [c for c in source.ran if c[0] == "sh"]

    @pytest.mark.parametrize("shell", ["sh", "dash", "bash"])
    def test_the_hosts_answer_is_read_and_not_a_status(self, shell):
        """A shell gives 1 or 127 for a program it does not find, and an
        ssh that reached no host gives a status as well. Taken for a host
        without the compressor, a host that was away was told to install
        one, and a volume with no other target took no snapshot."""
        if not shutil.which(shell):
            pytest.skip(f"no {shell} here")

        def here(command, **kwargs):
            done = subprocess.run([shell, *command[1:]], capture_output=True)
            return SimpleNamespace(returncode=done.returncode, stdout=done.stdout)

        host = SimpleNamespace(_exec_remote_command=here)
        assert remote_source._lacks(host, "sh") is False
        assert remote_source._lacks(host, "no-such-program-here") is True
        away = SimpleNamespace(
            _exec_remote_command=lambda command, **k: SimpleNamespace(
                returncode=255, stdout=b"", stderr=b"Connection refused"
            )
        )
        assert remote_source._lacks(away, "zstd") is False

    def test_a_source_that_cannot_be_asked_is_not_refused_for_a_compressor(self):
        source = _Host("far.example.net", away=True)
        assert _problems(_volume(NAS), source, _Host("nas"), method="zstd") == {}

    def test_a_source_whose_question_raises_is_not_refused_here(self):
        source = _Host("far.example.net")

        def late(command, **kwargs):
            raise subprocess.TimeoutExpired(command, 30)

        source._exec_remote_command = late
        assert _problems(_volume(NAS), source, _Host("nas"), method="zstd") == {}

    def test_a_name_a_shell_would_run_is_one_name(self, monkeypatch, tmp_path):
        """Asked for as one program that is not there, not run as two
        commands of which the first is."""
        from btrfs_backup_ng.core import transfer

        planted = tmp_path / "planted"
        monkeypatch.setitem(
            transfer.COMPRESSION_PROGRAMS,
            "odd",
            {"check": f"sh; touch {planted}", "compress": ["x"], "decompress": ["x"]},
        )
        source = _Host("far.example.net")

        def run(command, **kwargs):
            if command[0] != "sh":
                return SimpleNamespace(returncode=0)
            done = subprocess.run(command, capture_output=True)
            return SimpleNamespace(returncode=done.returncode, stdout=done.stdout)

        source._exec_remote_command = run
        found = _problems(_volume(NAS), source, _Host("nas"), method="odd")
        assert list(found) == [NAS]
        assert not planted.exists()

    def test_a_target_that_cannot_be_opened_is_not_refused_for_this(self):
        source = _Host("far.example.net")
        found = _problems(_volume(NAS), source, ConnectionError("nas is away"))
        assert found == {}

    def test_a_target_that_may_not_be_opened_fails_alone_and_later(self):
        """Raised here it would be the volume's failure: no snapshot, and
        none of its other targets served."""
        source = _Host("far.example.net")
        volume = _volume(NAS, "/backup/far")
        refused = __util__.AbortError("host key changed")
        assert _problems(volume, source, refused) == {}

    def test_a_target_whose_preparation_fails_is_closed_and_not_refused(self):
        source, far = _Host("far.example.net"), _Host("nas.example.net", asks=True)

        def unprepared():
            far.steps.append("prepared")
            raise OSError("no route to host")

        far.prepare = unprepared
        assert _problems(_volume(NAS), source, far) == {}
        assert far.steps == ["prepared", "closed"]

    def test_the_commands_open_the_target_with_what_reaches_it(self, monkeypatch):
        from btrfs_backup_ng import endpoint

        opened = []

        def choose(spec, kwargs, source=False):
            # Asked a question: opened as what is only read, so that
            # nothing is written there to ask it (`doctor` asks too).
            assert kwargs["read_only"] is True
            opened.append((spec, kwargs["ssh_sudo"], kwargs["port"], source))
            return _Host("nas.example.net", sudo=kwargs["ssh_sudo"], asks=True)

        monkeypatch.setattr(endpoint, "choose_endpoint", choose)
        volume = _volume(NAS)
        volume.targets[0].ssh_sudo = True
        volume.targets[0].ssh_port = 2200
        volume.targets[0].compress = "gzip"
        source = _Host("far.example.net", programs=())
        found = common.relay_refusals(volume, source, {"snap_prefix": "far-"})
        assert "needs gzip" in found[NAS]
        source.programs = {"gzip", "zstd"}
        found = common.relay_refusals(volume, source, {"snap_prefix": "far-"})
        assert "nas.example.net" in found[NAS]
        assert opened == [(NAS, True, 2200, False)]
        # What was asked for on the command line is what is checked.
        source.programs = {"gzip"}
        found = common.relay_refusals(volume, source, {"snap_prefix": "far-"}, "zstd")
        assert "needs zstd" in found[NAS]


class TestWhatDoctorLooksForOnThisMachine:
    def _checked(self, monkeypatch, volume):
        import shutil as which_module

        from btrfs_backup_ng.core import doctor
        from btrfs_backup_ng.sshutil import diagnose

        asked = []
        monkeypatch.setattr(
            which_module, "which", lambda program: asked.append(program) and None
        )
        monkeypatch.setattr(diagnose, "check_remote_program", lambda *a, **k: True)
        config = SimpleNamespace(
            global_config=SimpleNamespace(compress=None),
            get_enabled_volumes=lambda: [volume],
        )
        found = doctor.Doctor(config=config)._check_compression_programs()
        return asked, " ".join(f.message for f in found)

    def test_no_compressor_for_a_stream_it_only_passes_on(self, monkeypatch):
        volume = _volume(NAS)
        volume.targets[0].compress = "zstd"
        asked, said = self._checked(monkeypatch, volume)
        assert "zstd" not in asked
        assert "Compression program not found" not in said

    @pytest.mark.parametrize(
        "path, target",
        [("/srv/data", NAS), (FAR, "raw:///backup/far")],
    )
    def test_one_for_a_stream_it_compresses_itself(self, monkeypatch, path, target):
        volume = _volume(target, path=path)
        volume.targets[0].compress = "zstd"
        asked, said = self._checked(monkeypatch, volume)
        assert "zstd" in asked
        assert "Compression program not found: zstd" in said


def _endpoint(name="nas.example.net", **config) -> SSHEndpoint:
    endpoint = SSHEndpoint.__new__(SSHEndpoint)
    endpoint.hostname = name
    endpoint.config = {"ssh_sudo": True, "passwordless_sudo_available": True}
    endpoint.config.update(config)
    endpoint.ssh_manager = SimpleNamespace(
        get_ssh_base_cmd=lambda force_tty=False: ["ssh", name]
    )
    return endpoint


class TestTheSendOfARelay:
    @pytest.fixture
    def started(self, monkeypatch):
        calls = []
        tracked = []

        def popen(command, **kwargs):
            calls.append((command, kwargs))
            return SimpleNamespace(stdin=None, stdout=object(), stderr=None)

        monkeypatch.setattr(ssh_module.subprocess, "Popen", popen)
        monkeypatch.setattr(
            ssh_module,
            "track_child",
            lambda process: tracked.append(process) or process,
        )
        monkeypatch.setattr(ssh_module, "tail_stderr", lambda process, **k: None)
        self.tracked = tracked
        return calls

    def _snapshots(self, endpoint):
        endpoint._normalize_path = lambda path: str(path)
        snapshot = SimpleNamespace(get_path=lambda: "/srv/data/.snapshots/far-2")
        parent = SimpleNamespace(get_path=lambda: "/srv/data/.snapshots/far-1")
        return snapshot, parent

    def test_it_is_the_hosts_own_btrfs_send(self, started):
        endpoint = _endpoint("far.example.net")
        snapshot, parent = self._snapshots(endpoint)
        process = endpoint.send_to_relay(snapshot, parent)
        ((command, kwargs),) = started
        assert command[:2] == ["ssh", "far.example.net"]
        assert command[2] == (
            "sudo -n btrfs send -p /srv/data/.snapshots/far-1 "
            "/srv/data/.snapshots/far-2"
        )
        assert kwargs["stdout"] is subprocess.PIPE
        # Not the terminal the run was started from.
        assert kwargs["stdin"] is subprocess.DEVNULL
        # Stopped with the run, like every child of it.
        assert self.tracked == [process]

    def test_it_says_what_a_send_on_this_machine_would_under_debug(self, started):
        endpoint = _endpoint("far.example.net", btrfs_debug=True)
        snapshot, _parent = self._snapshots(endpoint)
        flags = endpoint.btrfs_flags
        assert flags, "no flags under btrfs_debug: the test has nothing to show"
        endpoint.send_to_relay(snapshot, None)
        assert started[0][0][2].startswith(" ".join(["sudo -n btrfs send", *flags]))

    def test_compressed_it_is_one_command_whose_stream_is_not_undone_here(
        self, started
    ):
        endpoint = _endpoint("far.example.net")
        snapshot, _parent = self._snapshots(endpoint)
        endpoint.send_to_relay(snapshot, None, compress="zstd")
        ((command, _kwargs),) = started
        from btrfs_backup_ng.core.transfer import COMPRESSION_PROGRAMS

        # The one script, with this host's send and the method's compressor:
        # what it does is `TestTheStatusOfACompressedSend`.
        assert command == [
            "ssh",
            "far.example.net",
            ssh_module._compressed_send_script(
                "sudo -n btrfs send /srv/data/.snapshots/far-2",
                " ".join(COMPRESSION_PROGRAMS["zstd"]["compress"]),
            ),
        ]

    def test_the_endpoints_own_setting_is_not_what_decides(self, started):
        endpoint = _endpoint("far.example.net", compress="gzip")
        snapshot, _parent = self._snapshots(endpoint)
        endpoint.send_to_relay(snapshot, None)
        assert "gzip" not in started[0][0][2]

    def test_a_host_that_wants_a_password_is_refused_before_one_is_looked_for(
        self, started, monkeypatch
    ):
        monkeypatch.delenv("BTRFS_BACKUP_PASSWORDLESS_ONLY", raising=False)
        endpoint = _endpoint("far.example.net", passwordless_sudo_available=False)
        snapshot, _parent = self._snapshots(endpoint)
        endpoint._get_sudo_password = lambda *a, **k: pytest.fail("one was asked for")
        with pytest.raises(__util__.AbortError, match="without a password"):
            endpoint.send_to_relay(snapshot, None)
        assert started == []

    def test_a_restore_still_decompresses_what_it_reads(self, monkeypatch):
        """The other use of a host's send: its stream ends on this machine."""
        endpoint = _endpoint("far.example.net", compress="zstd")
        snapshot, _parent = self._snapshots(endpoint)
        seen = []
        endpoint._compressed_remote_send = lambda *a: seen.append(a) or "restored"
        assert endpoint.send(snapshot) == "restored"
        assert seen[0][2] == "zstd"


_SHELLS = [s for s in ("sh", "dash", "bash") if shutil.which(s)]


class TestTheStatusOfACompressedSend:
    """The send and its compressor are one command on the sending host. Run
    here, by each shell there is, with programs that fail as they would."""

    def _run(self, shell, send, compressor):
        script = ssh_module._compressed_send_script(send, compressor)
        assert script.startswith("sh -c ")
        done = subprocess.run(
            f"{shell} -c {script[len('sh -c ') :]}",
            shell=True,
            capture_output=True,
        )
        return done.returncode, done.stdout, done.stderr.decode()

    @pytest.mark.parametrize("shell", _SHELLS)
    def test_both_finishing_is_the_compressed_stream(self, shell):
        rc, out, _err = self._run(shell, "printf hello", "gzip -c")
        assert rc == 0
        assert subprocess.run(
            ["gzip", "-dc"], input=out, capture_output=True
        ).stdout == (b"hello")

    @pytest.mark.parametrize("shell", _SHELLS)
    def test_a_send_that_fails_is_its_own_status(self, shell):
        rc, _out, _err = self._run(shell, "sh -c 'printf part; exit 3'", "gzip -c")
        assert rc == 3

    @pytest.mark.parametrize("shell", _SHELLS)
    def test_a_compressor_that_lost_its_reader_did_not_fail(self, shell):
        """The reader did, and says so itself. Neither is the stream one
        that arrived, where the send had finished before it was noticed."""
        script = ssh_module._compressed_send_script(
            "head -c 30000000 /dev/urandom", "gzip -c"
        )
        done = subprocess.run(
            f"{shell} -c {script[len('sh -c ') :]} | head -c 10 >/dev/null; "
            "exit ${PIPESTATUS[0]}",
            shell=True,
            executable=shutil.which("bash"),
            capture_output=True,
        )
        assert done.returncode == 141
        assert b"compressor" not in done.stderr
        # The send had finished, and what it sent was read by nothing.
        rc, _out, err = self._run(shell, "printf x", "sh -c 'kill -PIPE $$'")
        assert rc == 141 and "compressor" not in err
        # A send that failed is still its own status.
        rc, _out, _err = self._run(
            shell, "sh -c 'exit 3'", "sh -c 'cat >/dev/null; kill -PIPE $$'"
        )
        assert rc == 3

    @pytest.mark.parametrize("shell", _SHELLS)
    @pytest.mark.parametrize(
        "compressor",
        [
            "no-such-compressor",
            "sh -c 'head -c 10 >/dev/null; exit 7'",
            "sh -c 'cat >/dev/null; exit 5'",
        ],
    )
    def test_a_compressor_that_fails_is_said_to_have(self, shell, compressor):
        """Missing, dying under the stream, or failing after all of it was
        read. The send then ends because nothing reads it, and its status
        would say that the receiving end failed."""
        rc, _out, err = self._run(shell, "head -c 3000000 /dev/zero", compressor)
        assert rc == ssh_module.COMPRESSOR_FAILED
        assert "the compressor of the stream failed on this host" in err


class _Process:
    def __init__(self, code=0, pid=1, ends_after=0):
        self.code = code
        self.pid = pid
        self.stdout = object()
        self.polls_left = ends_after
        self.stopped = False

    @property
    def returncode(self):
        return self.code if self.polls_left <= 0 else None

    def poll(self):
        if self.polls_left > 0:
            self.polls_left -= 1
            return None
        return self.code

    def wait(self, timeout=None):
        self.polls_left = 0
        return self.code

    def terminate(self):
        self.stopped = True
        self.polls_left = 0

    kill = terminate


class TestTheTargetTakesItsSendFromThere:
    @pytest.fixture
    def target(self, monkeypatch):
        endpoint = _endpoint(compress="zstd", simple_progress=True)
        endpoint.seen = SimpleNamespace(received=[], monitored=[], local=[])
        diagnostics = {
            "ssh_connection": True,
            "btrfs_command": True,
            "write_permissions": True,
            "btrfs_filesystem": True,
            "passwordless_sudo": True,
        }
        endpoint.diagnostics = diagnostics
        endpoint.artifact_exists = lambda dest, name: False
        endpoint._run_diagnostics = lambda path, **k: diagnostics
        endpoint._find_buffer_program = lambda: (None, None)

        def receive(dest, stdin, decompress=None):
            endpoint.seen.received.append((dest, stdin, decompress))
            return _Process()

        def monitor(processes, **kwargs):
            endpoint.seen.monitored.append(processes)
            return True

        def popen(command, **kwargs):
            endpoint.seen.local.append(command)
            return _Process()

        endpoint._btrfs_receive = receive
        endpoint._simple_transfer_monitor = monitor
        monkeypatch.setattr(ssh_module.subprocess, "Popen", popen)
        monkeypatch.setattr(ssh_module, "track_child", lambda process: process)
        monkeypatch.setattr(ssh_module, "tail_stderr", lambda process, **k: None)
        monkeypatch.setattr(ssh_module, "finish_stderr", lambda *a: None)
        return endpoint

    def _far(self):
        sent = []
        stream = _Process()

        def send_to_relay(snapshot, parent, compress=None):
            sent.append((snapshot, parent, compress))
            return stream

        source = SimpleNamespace(
            hostname="far.example.net", send_to_relay=send_to_relay
        )
        snapshot = SimpleNamespace(endpoint=source, name="far-2")
        parent = SimpleNamespace(endpoint=source, name="far-1")
        return snapshot, parent, sent, stream

    def _transfer(self, target, relayed):
        return target._try_direct_transfer(
            source_path="/srv/data/.snapshots/far-2",
            dest_path="/backup/far",
            snapshot_name="far-2",
            parent_path="/srv/data/.snapshots/far-1",
            relayed=relayed,
        )

    def test_the_send_is_the_other_hosts_and_none_is_started_here(self, target):
        snapshot, parent, sent, stream = self._far()
        assert self._transfer(target, (snapshot, parent)) is True
        assert sent == [(snapshot, parent, "zstd")]
        # No send and no compressor here: one process that carries the
        # stream, so that a transfer that stopped moving can be told from
        # one that is moving (neither ssh client's counters move).
        assert target.seen.local == [["cat"]]
        # Passed on as it comes: the receiving host undoes the compression.
        ((dest, _stdin, undone),) = target.seen.received
        assert (dest, undone) == ("/backup/far", "zstd")
        (processes,) = target.seen.monitored
        assert processes["send"] is stream and processes["compress"] is None
        assert processes["buffer"] is not None
        assert target._hops == ("far.example.net", "nas.example.net")

    def test_a_buffer_that_is_installed_carries_it_instead(self, target):
        target._find_buffer_program = lambda: ("pv", "pv -q")
        snapshot, parent, _sent, _stream = self._far()
        assert self._transfer(target, (snapshot, parent)) is True
        assert target.seen.local == [["pv", "-q"]]

    def test_it_is_watched_by_the_monitor_that_names_the_end_that_failed(self, target):
        target.config["simple_progress"] = False
        target._monitor_transfer_progress = lambda **k: pytest.fail(
            "watched by the monitor that names no host"
        )
        snapshot, parent, _sent, _stream = self._far()
        assert self._transfer(target, (snapshot, parent)) is True
        assert len(target.seen.monitored) == 1

    def test_a_stage_that_does_not_start_leaves_no_send_running(
        self, target, monkeypatch
    ):
        snapshot, parent, _sent, stream = self._far()
        stream.polls_left = 10**6

        def full(*a, **k):
            raise OSError("too many open files")

        monkeypatch.setattr(ssh_module.subprocess, "Popen", full)
        assert self._transfer(target, (snapshot, parent)) is False
        assert stream.stopped

    @pytest.mark.parametrize("how", ["raises", "returns nothing"])
    def test_a_receive_that_does_not_start_leaves_no_send_running(self, target, how):
        """On another host, one `btrfs send` per attempt, each blocked on a
        pipe nothing reads."""
        snapshot, parent, _sent, stream = self._far()
        stream.polls_left = 10**6

        def receive(dest, stdin, decompress=None):
            if how == "raises":
                raise OSError("no more processes")
            return None

        target._btrfs_receive = receive
        assert self._transfer(target, (snapshot, parent)) is False
        assert stream.stopped

    def test_a_snapshot_on_this_machine_is_sent_from_here_as_before(
        self, target, monkeypatch
    ):
        monkeypatch.setattr(ssh_module.os.path, "exists", lambda path: True)
        monkeypatch.setattr(__util__, "sudo_argv", lambda **k: [])
        assert self._transfer(target, None) is True
        # Sent, and compressed, here; and nothing added to carry it.
        send, compressor = target.seen.local
        assert send == [
            "btrfs",
            "send",
            "-p",
            "/srv/data/.snapshots/far-1",
            "/srv/data/.snapshots/far-2",
        ]
        assert compressor[0] == "zstd"
        assert target._hops is None

    def test_nothing_of_a_snapshot_on_another_host_is_looked_for_here(
        self, target, monkeypatch
    ):
        monkeypatch.setattr(ssh_module.os.path, "exists", lambda path: False)
        snapshot, parent, sent, _stream = self._far()
        assert self._transfer(target, (snapshot, parent)) is True
        assert sent == [(snapshot, parent, "zstd")]
        # One on this machine that is not there is still not sent.
        assert self._transfer(target, None) is False

    def test_a_target_that_asks_for_a_password_is_refused_not_given_a_local_send(
        self, target
    ):
        target.diagnostics["passwordless_sudo"] = False
        target._try_sudo_cached_transfer = lambda **k: pytest.fail(
            "the route that sends from this machine was taken"
        )
        snapshot, parent, sent, _stream = self._far()
        with pytest.raises(__util__.AbortError, match="nas.example.net"):
            self._transfer(target, (snapshot, parent))
        assert sent == []

    def test_which_snapshot_is_one_on_another_host(self):
        local = SimpleNamespace(endpoint=SimpleNamespace(send=lambda *a: None))
        snapshot, _parent, _sent, _stream = self._far()
        assert ssh_module._relayed(snapshot) is True
        assert ssh_module._relayed(local) is False
        assert ssh_module._relayed(SimpleNamespace()) is False

    def test_send_receive_hands_the_snapshot_itself_on(self, target, monkeypatch):
        handed = []
        target.config["path"] = "/backup/far"
        target._require_remote_destination = lambda dest: True
        target._try_direct_transfer = lambda **kwargs: handed.append(kwargs) or True
        monkeypatch.setattr(
            ssh_module.lifecycle, "stopped_before", lambda what: False, raising=False
        )
        snapshot, parent, _sent, _stream = self._far()
        for one in (snapshot, parent):
            one.get_path = lambda one=one: f"/srv/data/.snapshots/{one.name}"
            one.get_name = lambda one=one: one.name
        assert target.send_receive(snapshot, parent=parent) is True
        assert handed[0]["relayed"] == (snapshot, parent)
        local = SimpleNamespace(
            endpoint=SimpleNamespace(),
            get_path=lambda: "/srv/far-2",
            get_name=lambda: "far-2",
        )
        assert target.send_receive(local) is True
        assert handed[1]["relayed"] is None


class TestNoSendIsStartedToBeStopped:
    def _snapshot(self):
        snapshot = MagicMock()
        snapshot.get_path.return_value = "/srv/data/.snapshots/far-2"
        return snapshot

    def test_a_target_that_runs_the_send_itself_is_handed_none(self, monkeypatch):
        """One was started here and terminated: for a snapshot on another
        host, a `btrfs send` begun there for nothing."""
        handed = []

        def direct(snapshot, destination, parent, clones, send_process, **kwargs):
            handed.append(send_process)
            raise __util__.SnapshotTransferError("stop here")

        monkeypatch.setattr(operations, "_do_direct_pipe_transfer", direct)
        monkeypatch.setattr(operations, "_ensure_destination_exists", lambda *a, **k: 0)
        monkeypatch.setattr(operations, "_cleanup_processes", lambda *a, **k: None)
        snapshot, destination = self._snapshot(), MagicMock()
        destination.config = {"path": "/backup/far"}
        with pytest.raises(__util__.SnapshotTransferError):
            operations.send_snapshot(
                snapshot, destination, options={"check_space": False}
            )
        assert handed == [None]
        snapshot.endpoint.send.assert_not_called()

    def test_a_target_on_this_machine_is_sent_to_as_before(self, monkeypatch):
        monkeypatch.setattr(operations, "_ensure_destination_exists", lambda *a, **k: 0)
        monkeypatch.setattr(operations, "_cleanup_processes", lambda *a, **k: None)
        snapshot, destination = self._snapshot(), MagicMock()
        destination.config = {"path": "/backup/far"}
        destination._is_remote = False
        snapshot.endpoint.send.side_effect = OSError("stop here")
        with pytest.raises(__util__.SnapshotTransferError):
            operations.send_snapshot(
                snapshot, destination, options={"check_space": False}
            )
        snapshot.endpoint.send.assert_called_once()


class TestWhichEndFailed:
    HOPS = ("far.example.net", "nas.example.net")

    def _monitored(self, monkeypatch, send, receive, hops, first=None, timed=None):
        """``first`` is the end that is seen to have ended while the other
        still ran; neither, where both are found ended at once, and then
        ``timed`` is the one whose end came first by the clock."""
        endpoint = _endpoint()
        endpoint._hops = hops
        endpoint._last_transfer_error = None
        endpoint._log_simple_process_error = lambda process, name: f"the {name} said so"
        endpoint._verify_snapshot_exists = lambda dest, name: True
        monkeypatch.setattr(__util__, "any_bytes_moved", lambda pids: None)
        monkeypatch.setattr(ssh_module.time, "sleep", lambda seconds: None)
        monkeypatch.setattr(ssh_module, "_exit_order", lambda *ends: lambda: timed)
        done = endpoint._simple_transfer_monitor(
            processes={
                "send": _Process(send, 1, ends_after=6 if first == "receive" else 0),
                "receive": _Process(receive, 2, ends_after=6 if first == "send" else 0),
            },
            start_time=0.0,
            dest_path="/backup/far",
            snapshot_name="far-2",
            max_wait_time=0,
        )
        return done, endpoint._last_transfer_error

    SEND = "the btrfs send on far.example.net failed (exit {}): the send said so"
    RECEIVE = (
        "the btrfs receive on nas.example.net failed (exit {}): the receive said so"
    )

    def test_both_ends_finishing_is_a_transfer(self, monkeypatch):
        assert self._monitored(monkeypatch, 0, 0, self.HOPS) == (True, None)

    @pytest.mark.parametrize("ended", [-13, 141])
    def test_a_send_that_lost_its_reader_did_not_fail_the_receive_did(
        self, monkeypatch, ended
    ):
        done, said = self._monitored(monkeypatch, ended, 1, self.HOPS)
        assert (done, said) == (False, self.RECEIVE.format(1))

    @pytest.mark.parametrize("code", [1, 255])
    def test_the_end_seen_to_end_first_is_the_one_that_failed(self, monkeypatch, code):
        """Whatever status the other then ended with. ssh's 255 is how a
        connection that was lost ends, and also how the send of a stream
        nobody reads any more can end: the status alone does not say."""
        done, said = self._monitored(monkeypatch, code, 1, self.HOPS, "receive")
        assert (done, said) == (False, self.RECEIVE.format(1))
        done, said = self._monitored(monkeypatch, code, 1, self.HOPS, "send")
        assert (done, said) == (False, self.SEND.format(code))

    @pytest.mark.parametrize("code", [1, 255])
    def test_within_one_look_the_clock_says_which_ended_first(self, monkeypatch, code):
        """A receive ends within a round trip of a send that died, and a
        send within less of a receive that did: the loop that looks once a
        second finds both ended."""
        done, said = self._monitored(monkeypatch, code, 1, self.HOPS, timed="send")
        assert (done, said) == (False, self.SEND.format(code))
        done, said = self._monitored(monkeypatch, code, 1, self.HOPS, timed="receive")
        assert (done, said) == (False, self.RECEIVE.format(1))

    def test_the_clock_is_read_from_the_processes_themselves(self):
        def order(first, second):
            ends = {
                first: subprocess.Popen(["sh", "-c", "exit 3"]),
                second: subprocess.Popen(["sh", "-c", "sleep 0.4; exit 4"]),
            }
            said = ssh_module._exit_order(ends["send"], ends["receive"])
            for process in ends.values():
                while process.poll() is None:
                    ssh_module.time.sleep(0.02)
            return said()

        assert order("send", "receive") == "send"
        assert order("receive", "send") == "receive"

    def test_an_end_that_cannot_be_waited_for_is_not_guessed(self):
        class Unwaitable:
            def wait(self):
                raise OSError("not a child of this process")

        quick = subprocess.Popen(["true"])
        assert ssh_module._exit_order(Unwaitable(), quick)() is None
        quick.wait()

    @pytest.mark.parametrize("code", [1, 255])
    def test_where_it_cannot_be_told_both_are_said(self, monkeypatch, code):
        done, said = self._monitored(monkeypatch, code, 1, self.HOPS)
        assert done is False
        assert said == f"{self.SEND.format(code)}; {self.RECEIVE.format(1)}"

    def test_a_send_that_failed_alone(self, monkeypatch):
        for code in (1, 255, -13):
            done, said = self._monitored(monkeypatch, code, 0, self.HOPS)
            assert (done, said) == (False, self.SEND.format(code))

    def test_a_receive_that_failed_alone(self, monkeypatch):
        done, said = self._monitored(monkeypatch, 0, 2, self.HOPS)
        assert (done, said) == (False, self.RECEIVE.format(2))

    def test_a_compressor_that_failed_is_not_called_a_send(self, monkeypatch):
        code = ssh_module.COMPRESSOR_FAILED
        done, said = self._monitored(monkeypatch, code, 0, self.HOPS)
        assert done is False
        assert said == (
            "the compressor of the stream on far.example.net failed: the send said so"
        )
        # Beside the receive that then failed on what it was given.
        _done, said = self._monitored(monkeypatch, code, 1, self.HOPS)
        assert said.startswith("the compressor of the stream on far.example.net")
        assert self.RECEIVE.format(1) in said

    def test_between_this_machine_and_one_host_the_words_are_the_processs_own(
        self, monkeypatch
    ):
        assert self._monitored(monkeypatch, 1, 0, None) == (False, "the send said so")
        assert self._monitored(monkeypatch, 0, 1, None) == (
            False,
            "the receive said so",
        )
        # As before where both failed and nothing says which came first.
        assert self._monitored(monkeypatch, 1, 1, None) == (False, "the send said so")
        # And there too, a send that lost its reader is not the reason.
        assert self._monitored(monkeypatch, -13, 1, None) == (
            False,
            "the receive said so",
        )
        assert self._monitored(monkeypatch, 255, 1, None, "receive") == (
            False,
            "the receive said so",
        )
