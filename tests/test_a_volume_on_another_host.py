"""A volume whose path is ssh://host/path is a subvolume on that host.

Nothing about it is learnt from this machine's filesystem. Resolved here, the
URL is a relative path that does not exist; its path alone (``/home``) names
another subvolume, the one this machine has there, and a command that went on
with that would snapshot, list or prune the wrong volume and say it had done
the other.

So the configuration says which host and how it is reached, every question is
put to that host, and a command that works on this machine's filesystem
refuses such a volume in plain words and goes on with the others. The commands
that back it up open it on its host
(``tests/test_backing_up_a_volume_on_another_host.py``).
"""

from __future__ import annotations

import ast
import os
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from btrfs_backup_ng import __util__
from btrfs_backup_ng.btrbk_import import convert_to_toml, parse_btrbk_config
from btrfs_backup_ng.cli import common
from btrfs_backup_ng.cli.dispatcher import main
from btrfs_backup_ng.config import ConfigError, load_config
from btrfs_backup_ng.config.schema import VolumeConfig
from btrfs_backup_ng.core import remote_source
from btrfs_backup_ng.endpoint.ssh import SSHEndpoint

FAR = "ssh://backup@far.example.net:2200/srv/data"
SRC = Path(__file__).resolve().parents[1] / "src" / "btrfs_backup_ng"


def _config(tmp_path: Path, volume: str, more: str = "") -> Path:
    path = tmp_path / "config.toml"
    path.write_text(f"[[volumes]]\n{volume}\n{more}")
    return path


def _command(*argv: str) -> tuple[int, str]:
    """One real command, as the operator runs it: its exit status and what it
    said, with the console's line wrapping undone."""
    env = {**os.environ, "COLUMNS": "200"}
    env.pop("BTRFS_BACKUP_LOG_LEVEL", None)
    done = subprocess.run(
        [sys.executable, "-m", "btrfs_backup_ng", *argv],
        capture_output=True,
        text=True,
        env=env,
        timeout=120,
    )
    return done.returncode, " ".join((done.stdout + done.stderr).split())


def _load(tmp_path: Path, volume: str, more: str = ""):
    return load_config(_config(tmp_path, volume, more))


class TestTheConfiguration:
    def test_it_is_a_volume_with_what_reaches_its_host(self, tmp_path):
        config, warnings = _load(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"\nssh_sudo = true\n'
            'ssh_port = 2201\nssh_key = "/root/.ssh/far"\n'
            'ssh_auth_sock = "/run/agent"\nssh_password_auth = false\n'
            'ssh_host_key_policy = "strict"\nskip_remote_lock = true\n',
        )
        assert not [w for w in warnings if "Unknown config key" in w], warnings
        (volume,) = config.volumes
        assert volume.is_remote and volume.path == FAR
        assert (volume.scheme.user, volume.scheme.host, volume.scheme.port) == (
            "backup",
            "far.example.net",
            2200,
        )
        assert (volume.ssh_sudo, volume.ssh_port, volume.ssh_key) == (
            True,
            2201,
            "/root/.ssh/far",
        )
        assert volume.ssh_auth_sock == "/run/agent"
        assert volume.ssh_password_auth is False
        assert volume.ssh_host_key_policy == "strict"
        assert volume.skip_remote_lock is True

    def test_a_volume_on_this_machine_is_not_one(self, tmp_path):
        config, _ = _load(tmp_path, 'path = "/home"')
        assert config.volumes[0].is_remote is False
        assert config.volumes[0].snapshot_prefix == "home-"
        with pytest.raises(ValueError, match="not a volume on another host"):
            config.volumes[0].remote_snapshot_dir()

    def test_only_ssh_names_a_volume_on_another_host(self):
        """The loader refuses the other schemes; a volume built without it is
        not thereby one that is read over ssh."""
        for path in ("raw+ssh://nas/backup", "raw:///backup", "/srv/data"):
            assert VolumeConfig(path=path, snapshot_prefix="x-").is_remote is False

    def test_its_prefix_is_never_made_from_the_url(self, tmp_path):
        with pytest.raises(ConfigError, match="has no snapshot_prefix"):
            _load(tmp_path, f'path = "{FAR}"')
        with pytest.raises(ValueError, match="has no snapshot_prefix"):
            VolumeConfig(path=FAR)
        # An empty prefix is a choice, as it is for any volume.
        config, _ = _load(tmp_path, f'path = "{FAR}"\nsnapshot_prefix = ""')
        assert config.volumes[0].snapshot_prefix == ""

    @pytest.mark.parametrize(
        "path",
        [
            "raw:///backup/streams",
            "raw+ssh://nas/backup/streams",
            "backup@nas:/srv/data",
            "shell://cat",
        ],
    )
    def test_what_is_neither_a_path_nor_a_host_and_a_path_is_refused(
        self, tmp_path, path
    ):
        with pytest.raises(ConfigError, match="is not a volume"):
            _load(tmp_path, f'path = "{path}"\nsnapshot_prefix = "x-"')

    def test_an_invalid_host_key_policy_names_the_volume(self, tmp_path):
        with pytest.raises(ConfigError, match=r"for volume ssh://"):
            _load(
                tmp_path,
                f'path = "{FAR}"\nsnapshot_prefix = "x-"\n'
                'ssh_host_key_policy = "whatever"',
            )

    @pytest.mark.parametrize("key", ["ssh_sudo = true", 'ssh_key = "/k"'])
    def test_what_reaches_a_host_is_ignored_on_a_local_volume_and_said(
        self, tmp_path, key
    ):
        """Before a volume could be on another host these were unknown keys,
        warned about and ignored. A file that loaded goes on loading."""
        config, warnings = _load(tmp_path, f'path = "/home"\n{key}')
        (said,) = [w for w in warnings if "only apply to a volume on another" in w]
        assert key.split()[0] in said and "are ignored for '/home'" in said
        volume = config.volumes[0]
        assert (volume.ssh_sudo, volume.ssh_key, volume.is_remote) == (
            False,
            None,
            False,
        )
        # And nothing is said of a volume that is on another host.
        _config2, warnings = _load(
            tmp_path, f'path = "{FAR}"\nsnapshot_prefix = "x-"\n{key}'
        )
        assert not [w for w in warnings if "only apply" in w]

    @pytest.mark.parametrize(
        "path, why",
        [
            ("ssh://far.example.net:abc/srv/data", "cannot be read"),
            ("ssh://far.example.net/srv/data#old", "'?' or '#'"),
            ("ssh://far.example.net/srv/data?x=1", "'?' or '#'"),
            ("ssh://far.example.net", "does not name a host and an absolute path"),
            ("SSH://far.example.net/srv/data", "as written"),
            ("ssh:/far.example.net/srv/data", "as written"),
        ],
    )
    def test_a_url_two_readers_would_take_differently_is_refused(
        self, tmp_path, path, why
    ):
        """The endpoint reads the URL with urlparse: a fragment is dropped
        there, a port that is no number raises, and a scheme in capitals is a
        relative path on this machine."""
        with pytest.raises(ConfigError, match=re.escape(why)):
            _load(tmp_path, f'path = "{path}"\nsnapshot_prefix = "x-"')

    def test_the_path_on_the_host_is_written_one_way(self, tmp_path):
        config, _ = _load(
            tmp_path,
            'path = "ssh://far.example.net//srv/./data/"\nsnapshot_prefix = "x-"',
        )
        volume = config.volumes[0]
        assert volume.remote_path == "/srv/data"
        assert volume.remote_snapshot_dir() == "/srv/data/.snapshots"
        with pytest.raises(ValueError, match="not a volume on another host"):
            VolumeConfig(path="/srv/data").remote_path

    def test_this_machines_snapshot_directory_is_not_the_other_hosts(self, tmp_path):
        """A global absolute snapshot_dir is a path here and its uuid a
        subvolume here; demanded of another host, the uuid refuses every
        listing, and without it the path is assumed to exist there."""
        globally = (
            '[global]\nsnapshot_dir = "/snapshots"\n'
            f'snapshot_dir_subvolume = "{UUID}"\n\n'
        )
        path = tmp_path / "config.toml"
        volume = f'[[volumes]]\npath = "{FAR}"\nsnapshot_prefix = "far-"\n'
        path.write_text(globally + volume)
        with pytest.raises(
            ConfigError, match="Give the volume a snapshot_dir of its own"
        ):
            load_config(path)
        path.write_text(globally + volume + 'snapshot_dir = ".snapshots"\n')
        config, _ = load_config(path)
        assert config.volumes[0].snapshot_dir_subvolume is None
        assert config.volumes[0].remote_snapshot_dir() == "/srv/data/.snapshots"
        # A relative global directory is a name, and is the same name there.
        path.write_text('[global]\nsnapshot_dir = ".snaps"\n\n' + volume)
        config, _ = load_config(path)
        assert config.volumes[0].remote_snapshot_dir() == "/srv/data/.snaps"
        # A local volume inherits both, as before.
        path.write_text(globally + '[[volumes]]\npath = "/home"\n')
        config, _ = load_config(path)
        assert config.volumes[0].snapshot_dir_subvolume == UUID

    def test_snapper_is_read_where_it_runs(self, tmp_path):
        with pytest.raises(ConfigError, match="Snapper is read on the machine"):
            _load(
                tmp_path, f'path = "{FAR}"\nsnapshot_prefix = "x-"\nsource = "snapper"'
            )

    def test_two_spellings_of_one_remote_volume_are_one_source(self, tmp_path):
        """Two volumes with one prefix and one destination are refused unless
        they are the same subvolume written twice; on another host that is
        decided by host, port and path as written."""
        target = '[[volumes.targets]]\npath = "/backup/far"\n'
        same = (
            'path = "ssh://backup@FAR.example.net:2200/srv/data"\n'
            f'snapshot_prefix = "far-"\n{target}\n[[volumes]]\n'
            'path = "ssh://other@far.example.net/srv/./data/"\n'
            f'snapshot_prefix = "far-"\nssh_port = 2200\n{target}'
        )
        _load(tmp_path, same)
        different = same.replace("ssh_port = 2200", "ssh_port = 2201")
        with pytest.raises(ConfigError):
            _load(tmp_path, different)
        # The same path on this machine is another subvolume.
        local = same.replace(
            'path = "ssh://other@far.example.net/srv/./data/"', 'path = "/srv/data"'
        ).replace("ssh_port = 2200\n", "")
        with pytest.raises(ConfigError):
            _load(tmp_path, local)


class TestWhereItsSnapshotsAre:
    @pytest.mark.parametrize(
        "path, snapshot_dir, expected",
        [
            ("ssh://h/srv/data", ".snapshots", "/srv/data/.snapshots"),
            ("ssh://h/srv/data/", "snaps/deep", "/srv/data/snaps/deep"),
            ("ssh://h/srv/data", "../snaps", "/srv/snaps"),
            ("ssh://h/srv/data", "/snaps", "/snaps/data"),
            ("ssh://h/srv/data/", "/snaps/", "/snaps/data"),
            ("ssh://h/", ".snapshots", "/.snapshots"),
            ("ssh://h/", "/snaps", "/snaps"),
        ],
    )
    def test_the_rule_of_a_local_volume_applied_to_names(
        self, path, snapshot_dir, expected
    ):
        volume = VolumeConfig(
            path=path, snapshot_prefix="x-", snapshot_dir=snapshot_dir
        )
        assert volume.remote_snapshot_dir() == expected

    def test_it_agrees_with_the_local_rule(self, tmp_path):
        """The same names on this machine resolve to the same directory."""
        source = tmp_path / "srv" / "data"
        base = tmp_path / "snaps"
        source.mkdir(parents=True)
        base.mkdir()
        local = common.resolve_snapshot_dir(str(base), source)
        remote = VolumeConfig(
            path=f"ssh://h{source}", snapshot_prefix="x-", snapshot_dir=str(base)
        )
        assert remote.remote_snapshot_dir() == str(local)
        local = common.resolve_snapshot_dir(".snapshots", source)
        remote = VolumeConfig(path=f"ssh://h{source}", snapshot_prefix="x-")
        assert remote.remote_snapshot_dir() == str(local)


class _Host:
    """An endpoint on the other host: what it is asked, and what it answers."""

    def __init__(
        self, *, sudo=False, subvolumes=None, verdict="DIR", rootid=0, verdicts=None
    ):
        self.config = {"ssh_sudo": sudo}
        self.verdicts = verdicts
        self.subvolumes = subvolumes or {}
        self.verdict = verdict
        self.rootid = rootid
        self.asked: list[list[str]] = []
        self.rc = 0
        self.stderr = b""
        self.probe_stderr = b"ERROR: cannot access '/x': Permission denied"

    def subvolume_identity(self, path):
        return self.subvolumes.get(path)

    def _exec_remote_command(self, command, **kwargs):
        self.asked.append(list(command))
        if command[0] == "sh":
            assert kwargs["stdout"] == subprocess.PIPE
            verdict = self.verdict
            if self.verdicts is not None:
                # The path asked about is the first thing the script tests.
                asked = command[2].split("[ -d ", 1)[1].split(" ]", 1)[0]
                verdict = self.verdicts[asked]
            return SimpleNamespace(
                returncode=self.rc,
                stdout=f"{verdict}\n".encode(),
                stderr=self.stderr,
            )
        return self._probed()

    def _probed(self):
        if self.rootid == 0:
            return SimpleNamespace(returncode=0, stdout=b"256\n", stderr=b"")
        return SimpleNamespace(
            returncode=self.rootid, stdout=b"", stderr=self.probe_stderr
        )

    def _exec_remote_command_with_retry(self, command, **kwargs):
        self.asked.append(["sudo", *command])
        return self._probed()


def _far(**kwargs) -> VolumeConfig:
    return VolumeConfig(path=FAR, snapshot_prefix="far-", **kwargs)


UUID = "67b2016a-be86-f84b-b9e8-eb3927936ab9"
ABSENT = b"ERROR: cannot access '/srv/data/.snapshots': No such file or directory"


class TestWhatIsAskedOfTheHost:
    def test_the_volume_must_be_a_subvolume_there(self):
        host = _Host(subvolumes={"/srv/data": {"uuid": "u"}})
        remote_source.check(host, _far())
        with pytest.raises(__util__.AbortError) as e:
            remote_source.check(_Host(), _far())
        assert "/srv/data on backup@far.example.net is not a btrfs subvolume" in str(
            e.value
        )
        assert "set ssh_sudo = true" in str(e.value)
        with pytest.raises(__util__.AbortError) as e:
            remote_source.check(_Host(sudo=True), _far(ssh_sudo=True))
        assert "set ssh_sudo" not in str(e.value)

    def test_the_snapshot_directory_must_be_the_subvolume_named(self):
        volume = _far(snapshot_dir="/snaps", snapshot_dir_subvolume=UUID)
        there = {"/srv/data": {"uuid": "u"}}
        remote_source.check(
            _Host(subvolumes={**there, "/snaps": {"uuid": UUID}}), volume
        )
        with pytest.raises(__util__.AbortError, match="has the UUID other"):
            remote_source.check(
                _Host(subvolumes={**there, "/snaps": {"uuid": "other"}}), volume
            )
        with pytest.raises(__util__.AbortError, match="most likely not mounted"):
            remote_source.check(_Host(subvolumes=there), volume)

    def test_a_directory_that_is_there(self):
        host = _Host(verdict="DIR")
        assert remote_source.has_snapshot_dir(host, _far()) is True
        (asked,) = host.asked
        assert asked[:2] == ["sh", "-c"] and "/srv/data/.snapshots" in asked[2]

    def test_one_that_is_known_to_be_absent_is_no_error(self):
        assert remote_source.has_snapshot_dir(_Host(verdict="MISSING"), _far()) is False

    def test_something_else_under_its_name_is_refused(self):
        with pytest.raises(__util__.AbortError, match="is not a directory"):
            remote_source.has_snapshot_dir(_Host(verdict="OTHER"), _far())

    def test_a_check_that_did_not_run_is_not_an_answer(self):
        host = _Host(verdict="DIR")
        host.rc, host.stderr = 255, b"Connection closed"
        with pytest.raises(__util__.AbortError, match="exited 255. Connection closed"):
            remote_source.has_snapshot_dir(host, _far())
        with pytest.raises(__util__.AbortError, match="Could not look at"):
            remote_source.has_snapshot_dir(_Host(verdict="what"), _far())

    def test_what_the_user_cannot_see_is_asked_of_btrfs_as_root(self):
        host = _Host(sudo=True, verdict="UNKNOWN", rootid=0)
        assert remote_source.has_snapshot_dir(host, _far(ssh_sudo=True)) is True
        assert host.asked[-1] == [
            "sudo",
            "btrfs",
            "inspect-internal",
            "rootid",
            "/srv/data/.snapshots",
        ]
        # Root looked, and it is not there.
        host = _Host(sudo=True, verdict="UNKNOWN", rootid=1)
        host.probe_stderr = ABSENT
        assert remote_source.has_snapshot_dir(host, _far(ssh_sudo=True)) is False

    def test_a_probe_as_root_that_did_not_run_is_not_an_absent_directory(self):
        """sudo that wants a password exits 1 as well; read as "not there" the
        volume would be shown without snapshots."""
        host = _Host(sudo=True, verdict="UNKNOWN", rootid=1)
        host.probe_stderr = b"sudo: a password is required"
        with pytest.raises(__util__.AbortError, match="a password is required"):
            remote_source.has_snapshot_dir(host, _far(ssh_sudo=True))

    def test_what_nobody_could_look_at_is_not_called_empty(self):
        host = _Host(verdict="UNKNOWN", rootid=1)
        with pytest.raises(__util__.AbortError, match="cannot be looked at"):
            remote_source.has_snapshot_dir(host, _far())
        host = _Host(verdict="UNKNOWN", rootid=0)
        assert remote_source.has_snapshot_dir(host, _far()) is True
        # btrfs saying in its own words that nothing is there is an answer
        # whoever asks: every directory above was walked.
        host = _Host(verdict="UNKNOWN", rootid=1)
        host.probe_stderr = ABSENT
        assert remote_source.has_snapshot_dir(host, _far()) is False

    @pytest.mark.parametrize(
        "rc, stderr",
        [
            (255, b"Control socket connect(/x): No such file or directory"),
            (1, b"sh: btrfs: No such file or directory"),
            (2, ABSENT),
        ],
    )
    def test_only_btrfs_itself_says_that_nothing_is_there(self, rc, stderr):
        """A connection that failed can say "No such file or directory" too."""
        host = _Host(sudo=True, verdict="UNKNOWN", rootid=rc)
        host.probe_stderr = stderr
        with pytest.raises(__util__.AbortError, match="Could not look at"):
            remote_source.has_snapshot_dir(host, _far(ssh_sudo=True))

    def test_the_base_of_an_absolute_snapshot_dir_must_be_there(self):
        """As on this machine: a base that is missing is a filesystem that is
        not mounted, and its snapshots are not gone."""
        volume = _far(snapshot_dir="/snaps")
        host = _Host(verdicts={"/snaps": "MISSING"})
        with pytest.raises(__util__.AbortError, match="most likely not mounted"):
            remote_source.has_snapshot_dir(host, volume)
        host = _Host(verdicts={"/snaps": "OTHER"})
        with pytest.raises(__util__.AbortError, match="is not a directory there"):
            remote_source.has_snapshot_dir(host, volume)
        # The base is there and the volume has no directory in it yet.
        host = _Host(verdicts={"/snaps": "DIR", "/snaps/data": "MISSING"})
        assert remote_source.has_snapshot_dir(host, volume) is False
        host = _Host(verdicts={"/snaps": "DIR", "/snaps/data": "DIR"})
        assert remote_source.has_snapshot_dir(host, volume) is True

    @pytest.mark.parametrize("name", ["plain", "with space", "it's; $(touch x) `y`"])
    def test_the_check_itself_run_by_a_shell(self, tmp_path, name):
        """The script as the host's sh runs it, on names a shell would split
        or run."""

        class Here(_Host):
            def _exec_remote_command(self, command, **kwargs):
                if command[0] != "sh":
                    return super()._exec_remote_command(command, **kwargs)
                done = subprocess.run(command, capture_output=True, cwd=tmp_path)
                return SimpleNamespace(
                    returncode=done.returncode, stdout=done.stdout, stderr=done.stderr
                )

        base = tmp_path / name
        base.mkdir()

        def state(what: str) -> str:
            volume = VolumeConfig(
                path=f"ssh://far{base}/{what}", snapshot_prefix="x-", snapshot_dir="."
            )
            return remote_source._state(Here(), volume, f"{base}/{what}")

        (base / "dir").mkdir()
        (base / "file").write_text("")
        (base / "dangling").symlink_to(base / "nowhere")
        (base / "to-dir").symlink_to(base / "dir")
        assert state("dir") == "DIR" and state("to-dir") == "DIR"
        assert state("file") == "OTHER" and state("dangling") == "OTHER"
        assert state("absent") == "MISSING"
        assert sorted(p.name for p in tmp_path.iterdir()) == [name]
        if os.geteuid() != 0:
            (base / "closed").mkdir()
            (base / "closed" / "inside").mkdir()
            (base / "closed").chmod(0)
            try:
                # Not seen by this user; btrfs is asked, and here it cannot
                # see it either.
                host = Here()
                host.rootid, volume = 1, _far()
                with pytest.raises(__util__.AbortError, match="cannot be looked at"):
                    remote_source._state(host, volume, f"{base}/closed/inside")
                assert host.asked[-1][:3] == ["btrfs", "inspect-internal", "rootid"]
            finally:
                (base / "closed").chmod(0o700)

    def test_only_true_is_remote(self):
        """A volume that does not know the question is on this machine, as
        every volume was."""
        assert remote_source.is_remote(_far()) is True
        assert remote_source.is_remote(SimpleNamespace(path="/home")) is False
        from unittest.mock import MagicMock

        assert remote_source.is_remote(MagicMock()) is False


class TestTheEndpointThatOnlyReads:
    def _endpoint(self, **config) -> SSHEndpoint:
        endpoint = SSHEndpoint.__new__(SSHEndpoint)
        endpoint.hostname = "far.example.net"
        endpoint.config = {"username": "backup", "ssh_sudo": True, **config}
        endpoint._diagnostics_cache = {}
        endpoint._diagnostics_cache_timeout = 300
        endpoint.ran = []

        def run(command, **kwargs):
            endpoint.ran.append(list(command))
            out = b"btrfs" if command[0] == "stat" else b"ok"
            return SimpleNamespace(returncode=0, stdout=out, stderr=b"")

        endpoint._exec_remote_command = run
        endpoint._exec_remote_command_with_retry = run
        return endpoint

    def test_nothing_is_written_to_find_out_whether_it_could_be(self):
        endpoint = self._endpoint()
        results = endpoint._run_diagnostics(path="/srv/data", write_test=False)
        assert "write_permissions" not in results
        assert not [c for c in endpoint.ran if "touch" in c or "rm" in c]
        assert all(results.values()), results

    def test_a_location_that_is_written_to_is_still_tested(self):
        endpoint = self._endpoint()
        results = endpoint._run_diagnostics(path="/backup")
        assert results["write_permissions"] is True
        assert [c for c in endpoint.ran if c[0] == "touch"]

    def test_the_two_answers_are_not_one_cached_answer(self):
        endpoint = self._endpoint()
        endpoint._run_diagnostics(path="/srv/data", write_test=False)
        assert "write_permissions" in endpoint._run_diagnostics(path="/srv/data")

    def test_preparing_a_source_that_is_read_looks_at_the_volume(self, monkeypatch):
        endpoint = self._endpoint(
            read_only=True, source="/srv/data", path="/srv/data/.snapshots"
        )
        endpoint.ssh_manager = SimpleNamespace(
            start_master=lambda: True, _cached_ssh_password=None
        )
        endpoint._cached_sudo_password = None
        seen = []
        monkeypatch.setattr(
            endpoint,
            "_run_diagnostics",
            lambda path="/", force_refresh=False, write_test=True: seen.append(
                (path, write_test)
            ),
        )
        endpoint._prepare()
        assert seen == [("/srv/data", False)]
        endpoint.config["read_only"] = False
        endpoint._prepare()
        assert seen[-1] == ("/srv/data/.snapshots", True)

    def test_a_listing_that_failed_is_diagnosed_without_writing(self, monkeypatch):
        """The diagnostics that explain a failed listing include the write
        test, which would put a file among the source's snapshots."""
        for read_only, expected in ((True, False), (False, True)):
            endpoint = self._endpoint(read_only=read_only)
            seen = []
            monkeypatch.setattr(
                endpoint,
                "_run_diagnostics",
                lambda path="/", force_refresh=False, write_test=True, seen=seen: (
                    seen.append((path, force_refresh, write_test))
                ),
            )
            endpoint._diagnose_after_a_failed_listing("/srv/data/.snapshots")
            assert seen == [("/srv/data/.snapshots", True, expected)]

    def test_every_failed_listing_goes_through_it(self):
        """No path in the listing calls the diagnostics by itself."""
        import inspect

        text = inspect.getsource(SSHEndpoint)
        listing = text[text.index("    def list_snapshots(") :]
        listing = listing[: listing.index("\n    def ", 10)]
        assert "_diagnose_after_a_failed_listing(" in listing
        assert "_run_diagnostics(" not in listing

    def test_the_setting_reaches_the_endpoint(self, monkeypatch):
        opened = {}

        class Fake:
            def __init__(self, config):
                self.config = config

            def prepare(self):
                opened["prepared"] = True

        def choose(spec, config, source=False):
            opened.update(spec=spec, config=dict(config), source=source)
            return Fake(config)

        from btrfs_backup_ng import endpoint as endpoint_package

        monkeypatch.setattr(endpoint_package, "choose_endpoint", choose)
        monkeypatch.setattr(
            remote_source, "check", lambda e, v: opened.update(checked=v)
        )
        monkeypatch.setattr(remote_source, "has_snapshot_dir", lambda e, v: False)
        volume = _far(ssh_sudo=True, ssh_key="/k", ssh_port=2201)
        _endpoint, there = common.open_remote_source(volume, {"snap_prefix": "far-"})
        assert there is False and opened["prepared"] and opened["checked"] is volume
        assert opened["spec"] == FAR and opened["source"] is True
        config = opened["config"]
        assert config["path"] == config["snapshot_folder"] == "/srv/data/.snapshots"
        assert config["read_only"] is True and config["ssh_sudo"] is True
        assert config["ssh_identity_file"] == "/k" and config["port"] == 2201

    def test_a_real_endpoint_keeps_it(self, monkeypatch):
        monkeypatch.setattr(SSHEndpoint, "_get_ssh_password", lambda *a, **k: None)
        from btrfs_backup_ng import endpoint as endpoint_package

        built = endpoint_package.choose_endpoint(
            FAR,
            {
                "path": "/srv/data/.snapshots",
                "read_only": True,
                "ssh_password_fallback": False,
            },
            source=True,
        )
        assert built.config["read_only"] is True
        assert built.config["source"] == "/srv/data"
        assert str(built.config["path"]) == "/srv/data/.snapshots"


class TestCommandsThatWorkOnThisMachine:
    def test_the_one_place_a_volume_becomes_a_local_path_refuses_it(self, tmp_path):
        with pytest.raises(__util__.AbortError) as e:
            common.local_volume_path(_far(), "`run`")
        said = str(e.value)
        assert FAR in said and "`run` works on this machine's filesystem only" in said
        assert "`prune`, `estimate`, `list` and `status` work on it over ssh" in said
        local = VolumeConfig(path=str(tmp_path))
        assert common.local_volume_path(local, "`run`") == tmp_path.resolve()

    def test_a_dry_run_asks_nothing_of_this_machine_about_it(self, monkeypatch):
        """It opens no connection either: nothing is known, and nothing is
        said to be wrong."""

        def forbidden(*a, **k):
            raise AssertionError("a path on another host was examined here")

        monkeypatch.setattr(__util__, "snapshot_dir_problems", forbidden)
        assert common.dry_run_snapshot_dir_problems(_far(), "`snapshot`") == []

    def test_no_command_resolves_a_volume_path_by_itself(self):
        """A new site that handed a volume's path to this machine's
        filesystem would resolve a URL here, or find this machine's subvolume
        of the same path. Every site that does is listed, with what keeps a
        volume on another host from reaching it."""
        allowed = {
            # The one place a volume becomes a local path: refuses first.
            ("cli/common.py", "local_volume_path"),
            ("cli/common.py", "dry_run_snapshot_dir_problems"),
            # Each returns or refuses for a volume on another host first.
            ("cli/config_cmd.py", "_volume_readiness_problems"),
            ("cli/migrate_history.py", "_refuse_a_shared_directory"),
            ("core/doctor.py", "_check_volume_paths"),
            ("config/loader.py", "_same_source"),
            # Called for a local volume only (_check_stale_locks).
            ("core/doctor.py", "_source_lock_findings"),
            # A comparison of names that finds the entry; the entry found is
            # refused before anything else is done with it.
            ("cli/migrate_history.py", "_configured_volumes"),
            ("cli/restore_inplace.py", "_volume"),
            # After _volume refused a volume on another host.
            ("cli/restore_inplace.py", "execute_in_place"),
        }
        guarded = {
            ("cli/common.py", "local_volume_path"),
            ("cli/common.py", "dry_run_snapshot_dir_problems"),
            ("cli/config_cmd.py", "_volume_readiness_problems"),
            ("cli/migrate_history.py", "_refuse_a_shared_directory"),
            ("cli/migrate_history.py", "_configured_volumes"),
            ("cli/restore_inplace.py", "_volume"),
            ("core/doctor.py", "_check_volume_paths"),
        }
        named = re.compile(r"\b(volume|vol|v|other|a|b)\.path\b")
        local = (
            "resolve_snapshot_dir",
            "snapshot_dir_problems",
            "backup_volume_problems",
        )
        found = set()
        for path in sorted(SRC.rglob("*.py")):
            tree = ast.parse(path.read_text())
            for function in ast.walk(tree):
                if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                where = (str(path.relative_to(SRC)), function.name)
                for node in ast.walk(function):
                    if not isinstance(node, ast.Call):
                        continue
                    called = ast.unparse(node.func)
                    if not (
                        called == "Path"
                        or called.startswith("os.path.")
                        or called.endswith(local)
                    ):
                        continue
                    given = [*node.args, *(k.value for k in node.keywords)]
                    if named.search(" ".join(ast.unparse(g) for g in given)):
                        found.add(where)
                if where in guarded:
                    # The question is asked before the path is used.
                    text = ast.unparse(function).split("\n", 1)[1]
                    asked = text.index("is_remote")
                    used = min(
                        text.index(use)
                        for use in (
                            "Path(",
                            "os.path.",
                            *(f"{name}(" for name in local),
                        )
                        if use in text
                    )
                    if where[1] in ("_configured_volumes", "_volume"):
                        assert asked > used and "refusal(" in text, where
                    else:
                        assert asked < used, where
        assert found == allowed, sorted(found ^ allowed)

    def _opened(self, monkeypatch, module, *, present=True, snapshots=("far-1",)):
        """The module's way to a volume on another host, replaced by a source
        that records what is done with it; this machine's way forbidden."""
        seen = SimpleNamespace(opened=[], snapshots=0, steps=[], refused={})

        class Source:
            config = {"path": "/srv/data/.snapshots"}

            def snapshot(self):
                seen.snapshots += 1
                seen.steps.append("snapshot")
                return "far-new"

            def list_snapshots(self):
                return [SimpleNamespace(get_name=lambda n=n: n) for n in snapshots]

        def open_remote(volume, kwargs, **how):
            seen.opened.append((volume.path, kwargs["snap_prefix"], how))
            return Source(), present

        def forbidden(*a, **k):
            raise AssertionError("a volume on another host was resolved here")

        def refusals(volume, source, kwargs, compress_override=None):
            seen.steps.append("asked")
            return seen.refused

        def made(source, volume):
            seen.steps.append("made")

        monkeypatch.setattr(module, "open_remote_source", open_remote)
        if hasattr(module, "relay_refusals"):
            monkeypatch.setattr(module, "relay_refusals", refusals)
        monkeypatch.setattr(remote_source, "ensure_snapshot_dir", made)
        monkeypatch.setattr(module, "local_volume_path", forbidden)
        for name in ("create_snapshot_dir", "resolve_snapshot_dir"):
            if hasattr(module, name):
                monkeypatch.setattr(module, name, forbidden)
        return seen

    @staticmethod
    def _said(caplog, capsys) -> str:
        captured = capsys.readouterr()
        return " ".join((caplog.text + captured.err + captured.out).split())

    def test_snapshot_takes_one_on_its_host(self, tmp_path, monkeypatch):
        from btrfs_backup_ng.cli import snapshot as command

        seen = self._opened(monkeypatch, command)
        config = _config(tmp_path, f'path = "{FAR}"\nsnapshot_prefix = "far-"')
        assert main(["-c", str(config), "snapshot"]) == 0
        assert seen.opened == [(FAR, "far-", {"create": True})]
        assert seen.snapshots == 1

    def _stopped_at_the_targets(self, monkeypatch, module):
        reached = []

        def choose(spec, config, source=False):
            reached.append(spec)
            raise RuntimeError("stop here")

        monkeypatch.setattr(module.endpoint, "choose_endpoint", choose)
        return reached

    def test_run_asks_what_would_refuse_a_target_before_anything_is_made(
        self, tmp_path, monkeypatch
    ):
        """The source is opened, the targets on another host are asked
        about, and only then is the snapshot directory made and a snapshot
        taken. Such a target is then opened like any other."""
        from btrfs_backup_ng.cli import run

        seen = self._opened(monkeypatch, run)
        reached = self._stopped_at_the_targets(monkeypatch, run)
        config, _ = _load(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            '[[volumes.targets]]\npath = "ssh://nas/backup/far"\n'
            f'[[volumes.targets]]\npath = "{tmp_path}/backup"\n',
        )
        run._backup_volume(config.volumes[0], config, 1)
        assert seen.opened == [(FAR, "far-", {"write": True})]
        assert seen.steps == ["asked", "made", "snapshot"]
        assert reached == ["ssh://nas/backup/far", f"{tmp_path}/backup"]

    def test_run_refuses_one_target_by_name_and_serves_the_other(
        self, tmp_path, monkeypatch
    ):
        from btrfs_backup_ng.cli import run

        seen = self._opened(monkeypatch, run)
        seen.refused = {"ssh://nas/backup/far": "nas asks for a sudo password"}
        reached = self._stopped_at_the_targets(monkeypatch, run)
        config, _ = _load(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            '[[volumes.targets]]\npath = "ssh://nas/backup/far"\n'
            f'[[volumes.targets]]\npath = "{tmp_path}/backup"\n',
        )
        done, _stats, errors = run._backup_volume(config.volumes[0], config, 1)
        assert done is False
        assert seen.snapshots == 1
        assert reached == [f"{tmp_path}/backup"]
        assert any("nas asks for a sudo password" in e for e in errors), errors

    def test_run_with_no_target_that_can_be_served_takes_no_snapshot(
        self, tmp_path, monkeypatch
    ):
        """One would be taken on every run for nothing to receive. Nothing
        is made on the host either."""
        from btrfs_backup_ng.cli import run

        seen = self._opened(monkeypatch, run)
        seen.refused = {"ssh://nas/backup/far": "nas asks for a sudo password"}
        config, _ = _load(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            '[[volumes.targets]]\npath = "ssh://nas/backup/far"\n',
        )
        done, _stats, errors = run._backup_volume(config.volumes[0], config, 1)
        assert done is False
        assert seen.steps == ["asked"] and seen.snapshots == 0
        assert any(
            "nas asks for a sudo password" in e
            and "so no snapshot of it was taken" in e
            for e in errors
        ), errors

    def test_a_target_written_twice_is_not_two_that_can_be_served(
        self, tmp_path, monkeypatch
    ):
        from btrfs_backup_ng.cli import run

        seen = self._opened(monkeypatch, run)
        seen.refused = {"ssh://nas/backup/far": "nas asks for a sudo password"}
        twice = '[[volumes.targets]]\npath = "ssh://nas/backup/far"\n' * 2
        config, _ = _load(tmp_path, f'path = "{FAR}"\nsnapshot_prefix = "far-"', twice)
        done, _stats, _errors = run._backup_volume(config.volumes[0], config, 1)
        assert done is False and seen.snapshots == 0

    def test_transfer_opens_it_as_the_source_of_a_backup(self, tmp_path, monkeypatch):
        from btrfs_backup_ng.cli import transfer as command

        seen = self._opened(monkeypatch, command)
        reached = self._stopped_at_the_targets(monkeypatch, command)
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            '[[volumes.targets]]\npath = "ssh://nas/backup/far"\n',
        )
        assert main(["-c", str(config), "transfer"]) == 1
        assert seen.opened == [(FAR, "far-", {"write": True})]
        assert seen.snapshots == 0 and "made" not in seen.steps
        assert reached == ["ssh://nas/backup/far"]

    def test_transfer_refuses_a_target_that_cannot_be_relayed_unopened(
        self, tmp_path, monkeypatch, caplog, capsys
    ):
        from btrfs_backup_ng.cli import transfer as command

        seen = self._opened(monkeypatch, command)
        seen.refused = {"ssh://nas/backup/far": "nas asks for a sudo password"}
        reached = self._stopped_at_the_targets(monkeypatch, command)
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            '[[volumes.targets]]\npath = "ssh://nas/backup/far"\n',
        )
        with caplog.at_level("ERROR"):
            assert main(["-c", str(config), "transfer"]) == 1
        assert reached == []
        assert "nas asks for a sudo password" in self._said(caplog, capsys)

    def test_transfer_of_one_never_backed_up_sends_nothing(
        self, tmp_path, monkeypatch, caplog, capsys
    ):
        from btrfs_backup_ng.cli import transfer as command

        seen = self._opened(monkeypatch, command, present=False)
        monkeypatch.setattr(
            command.endpoint,
            "choose_endpoint",
            lambda *a, **k: pytest.fail("the target was opened"),
        )
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            f'[[volumes.targets]]\npath = "{tmp_path}/backup"\n',
        )
        with caplog.at_level("WARNING"):
            main(["-c", str(config), "transfer"])
        assert seen.opened == [(FAR, "far-", {"write": True})]
        said = self._said(caplog, capsys)
        assert "Snapshot directory does not exist: /srv/data/.snapshots" in said
        assert sorted(p.name for p in tmp_path.iterdir()) == ["config.toml"]

    def test_prune_plans_its_source_on_its_host(self, tmp_path, monkeypatch):
        from btrfs_backup_ng.cli import prune as command

        seen = self._opened(monkeypatch, command)
        planned = []

        def plan(endpoint, retention, prefix, fmt):
            planned.append((type(endpoint).__name__, prefix))
            return [], []

        monkeypatch.setattr(command, "plan_endpoint_retention", plan)
        config = _config(tmp_path, f'path = "{FAR}"\nsnapshot_prefix = "far-"')
        assert main(["-c", str(config), "prune", "--yes"]) == 0
        assert seen.opened == [(FAR, "far-", {"write": True})]
        assert planned == [("Source", "far-")]

    def test_estimate_reads_it_and_writes_nothing_there(
        self, tmp_path, monkeypatch, caplog, capsys
    ):
        from btrfs_backup_ng.cli import estimate as command

        seen = self._opened(monkeypatch, command, present=False)
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            f'[[volumes.targets]]\npath = "{tmp_path}/backup"\n',
        )
        with caplog.at_level("ERROR"):
            assert main(["-c", str(config), "estimate", "--volume", FAR]) == 1
        # Opened as a source that is read: neither written to nor created.
        assert seen.opened == [(FAR, "far-", {})]
        assert "there is nothing to estimate" in self._said(caplog, capsys)

    def test_estimate_of_a_host_that_cannot_be_reached_says_so(
        self, tmp_path, monkeypatch, caplog, capsys
    ):
        from btrfs_backup_ng.cli import estimate as command

        def unreachable(volume, kwargs, **how):
            raise ConnectionError("far is not reachable")

        monkeypatch.setattr(command, "open_remote_source", unreachable)
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            f'[[volumes.targets]]\npath = "{tmp_path}/backup"\n',
        )
        with caplog.at_level("ERROR"):
            assert main(["-c", str(config), "estimate", "--volume", FAR]) == 1
        said = self._said(caplog, capsys)
        assert "Failed to prepare source endpoint: far is not reachable" in said

    def test_estimate_for_a_target_on_another_host_reads_the_source(
        self, tmp_path, monkeypatch
    ):
        from btrfs_backup_ng.cli import estimate as command

        seen = self._opened(monkeypatch, command)
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            '[[volumes.targets]]\npath = "ssh://nas.invalid/backup/far"\n',
        )
        main(["-c", str(config), "estimate", "--volume", FAR])
        assert seen.opened == [(FAR, "far-", {})]

    @pytest.mark.parametrize("command", ["run", "transfer"])
    def test_a_dry_run_opens_no_connection_to_say_what_would_be_refused(
        self, tmp_path, command
    ):
        """What refuses a target on another host is asked of the hosts, and
        a dry run asks nothing of them."""
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            f'[[volumes.targets]]\npath = "{tmp_path}/backup"\n'
            '[[volumes.targets]]\npath = "ssh://nas/backup/far"\n',
        )
        rc, said = _command("-c", str(config), command, "--dry-run")
        assert rc == 0, said
        assert "ssh://nas/backup/far" in said and "WOULD BE REFUSED" not in said
        assert sorted(p.name for p in tmp_path.iterdir()) == ["config.toml"]

    @pytest.mark.parametrize("command", ["run", "snapshot", "transfer"])
    def test_a_dry_run_of_one_that_is_served_refuses_nothing(self, tmp_path, command):
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            f'[[volumes.targets]]\npath = "{tmp_path}/backup"\n',
        )
        rc, said = _command("-c", str(config), command, "--dry-run")
        assert rc == 0, said
        assert FAR in said and "WOULD BE REFUSED" not in said
        assert sorted(p.name for p in tmp_path.iterdir()) == ["config.toml"]

    def test_a_local_volume_beside_it_is_still_done(
        self, tmp_path, monkeypatch, caplog
    ):
        """`snapshot` goes on with the volumes it can work on."""
        local = tmp_path / "vol"
        local.mkdir()
        from btrfs_backup_ng.cli import snapshot as snapshot_command

        reached = []

        def choose(spec, config, source=False):
            reached.append(spec)
            raise RuntimeError("stop here")

        def unreachable(volume, kwargs, **how):
            raise __util__.AbortError("far is not reachable")

        monkeypatch.setattr(snapshot_command.endpoint, "choose_endpoint", choose)
        monkeypatch.setattr(snapshot_command, "open_remote_source", unreachable)
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            f'[[volumes]]\npath = "{local}"\n',
        )
        assert main(["-c", str(config), "snapshot"]) == 1
        assert reached == [str(local)]

    @pytest.mark.parametrize(
        "argv, what",
        [
            (["migrate-history", FAR, "--to", "/snaps"], "migrate-history"),
            (["restore", "--volume", FAR, "--in-place"], "restore --in-place"),
        ],
    )
    def test_what_mounts_the_filesystem_here_refuses_it(
        self, tmp_path, monkeypatch, capsys, caplog, argv, what
    ):
        from btrfs_backup_ng.cli import migrate_history, restore_inplace

        def forbidden(*a, **k):
            raise AssertionError("the top level of a filesystem was asked for")

        monkeypatch.setattr(migrate_history.os, "geteuid", lambda: 0)
        monkeypatch.setattr(migrate_history, "mounted_top_level", forbidden)
        monkeypatch.setattr(restore_inplace, "mounted_top_level", forbidden)
        config = _config(tmp_path, f'path = "{FAR}"\nsnapshot_prefix = "far-"')
        with caplog.at_level("ERROR"):
            rc = main(["-c", str(config), *argv])
        captured = capsys.readouterr()
        said = " ".join((caplog.text + captured.err + captured.out).split())
        assert rc == 1, said
        assert f"`{what}` works on this machine's filesystem only" in said


class TestReadingIt:
    def _run(self, tmp_path, monkeypatch, command, *, there=True, names=("far-1",)):
        from btrfs_backup_ng.cli import list_cmd, status

        opened = []

        class Source:
            def list_snapshots(self):
                return [
                    SimpleNamespace(
                        get_name=lambda n=n: n,
                        get_path=lambda n=n: f"/srv/data/.snapshots/{n}",
                    )
                    for n in names
                ]

        def open_remote(volume, kwargs):
            opened.append((volume.path, kwargs["snap_prefix"]))
            return Source(), there

        def forbidden(*a, **k):
            raise AssertionError("a volume on another host was resolved here")

        for module in (list_cmd, status):
            monkeypatch.setattr(module, "open_remote_source", open_remote)
            monkeypatch.setattr(module, "resolve_snapshot_dir", forbidden)
            monkeypatch.setattr(module, "local_volume_path", forbidden)
        config = _config(tmp_path, f'path = "{FAR}"\nsnapshot_prefix = "far-"')
        rc = main(["-c", str(config), command])
        assert opened == [(FAR, "far-")]
        return rc

    def test_list_shows_what_its_host_holds(self, tmp_path, monkeypatch, capsys):
        assert self._run(tmp_path, monkeypatch, "list", names=("far-1", "far-2")) == 0
        out = capsys.readouterr().out
        assert "Source snapshots (2):" in out and "far-2" in out

    def test_a_volume_never_backed_up_has_none(self, tmp_path, monkeypatch, capsys):
        assert self._run(tmp_path, monkeypatch, "list", there=False) == 0
        assert "Source snapshots: (none)" in capsys.readouterr().out

    def test_status_counts_them(self, tmp_path, monkeypatch, capsys):
        self._run(tmp_path, monkeypatch, "status", names=("far-1", "far-2"))
        out = capsys.readouterr().out
        assert "Source: ok (2 snapshots)" in out and "Latest: far-2" in out

    def test_status_without_a_snapshot_directory_is_not_healthy(
        self, tmp_path, monkeypatch, capsys
    ):
        assert self._run(tmp_path, monkeypatch, "status", there=False) == 1
        assert "Source: no snapshot dir" in capsys.readouterr().out

    def test_a_host_that_refuses_is_an_error_not_an_empty_volume(
        self, tmp_path, monkeypatch, capsys
    ):
        from btrfs_backup_ng.cli import list_cmd

        def refused(volume, kwargs):
            raise __util__.AbortError("/srv/data on far is not a btrfs subvolume")

        monkeypatch.setattr(list_cmd, "open_remote_source", refused)
        config = _config(tmp_path, f'path = "{FAR}"\nsnapshot_prefix = "far-"')
        assert main(["-c", str(config), "list"]) == 1
        out = capsys.readouterr().out
        assert "could not be listed: /srv/data on far is not a btrfs subvolume" in out


class TestWhatLooksAtTheConfiguration:
    def _forbid(self, monkeypatch):
        def forbidden(*a, **k):
            raise AssertionError("a path on another host was examined here")

        monkeypatch.setattr(__util__, "backup_volume_problems", forbidden)

    def test_validate_asks_nothing_here_or_there(self, monkeypatch):
        """Nothing on this machine says anything about it, and `validate`
        opens no connection: what would refuse a target on another host is
        `doctor`'s to ask."""
        from btrfs_backup_ng.cli import config_cmd
        from btrfs_backup_ng.config.schema import TargetConfig

        self._forbid(monkeypatch)
        monkeypatch.setattr(
            remote_source,
            "relay_problems",
            lambda *a, **k: pytest.fail("a host was asked"),
        )
        far = _far()
        assert config_cmd._volume_readiness_problems(far) == []
        far.targets = [
            TargetConfig(path="/backup/far"),
            TargetConfig(path="ssh://nas/backup/far"),
        ]
        assert config_cmd._volume_readiness_problems(far) == []

    def test_validate_does_not_give_the_all_clear(self, tmp_path):
        """It did not look, and says so, with what does."""
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            '[[volumes.targets]]\npath = "/backup/far"\n',
        )
        rc, said = _command("-c", str(config), "config", "validate")
        assert rc == 0, said
        assert "look usable" not in said
        assert f"Not examined: 1 volume(s) on another host ({FAR})" in said
        assert "`doctor` asks their hosts" in said

    def test_validate_of_a_target_on_another_host_is_not_examined_either(
        self, tmp_path
    ):
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            '[[volumes.targets]]\npath = "ssh://nas/backup/far"\n',
        )
        rc, said = _command("-c", str(config), "config", "validate")
        assert rc == 0, said
        assert "is a target on another host" not in said
        assert f"Not examined: 1 volume(s) on another host ({FAR})" in said

    def test_validate_beside_a_local_volume_clears_only_that_one(self, tmp_path):
        local = tmp_path / "vol"
        config = _config(
            tmp_path,
            f'path = "{FAR}"\nsnapshot_prefix = "far-"',
            f'[[volumes]]\npath = "{local}"\n',
        )
        from btrfs_backup_ng.cli import config_cmd

        with pytest.MonkeyPatch.context() as patched:
            patched.setattr(
                config_cmd,
                "_volume_readiness_problems",
                lambda volume: [],
            )
            assert main(["-c", str(config), "config", "validate"]) == 0

    def test_doctor_examines_nothing_of_it_on_this_machine(self, monkeypatch):
        """What it reports is asked of the host
        (tests/test_backing_up_a_volume_on_another_host.py)."""
        from btrfs_backup_ng.core import doctor

        self._forbid(monkeypatch)
        far = _far()
        monkeypatch.setattr(remote_source, "readiness", lambda endpoint, v: [])
        checker = doctor.Doctor.__new__(doctor.Doctor)
        checker.config = SimpleNamespace(get_enabled_volumes=lambda: [far])
        checker._remote_sources = {far.path: (object(), False)}
        monkeypatch.setattr(
            checker,
            "_source_lock_findings",
            lambda volume: pytest.fail("its own locks were looked for here"),
        )
        (finding,) = checker._check_volume_paths()
        assert finding.severity is doctor.DiagnosticSeverity.OK
        (finding,) = checker._check_stale_locks()
        assert finding.message == "No locks held"

    def test_doctor_still_examines_the_lock_stores_of_its_targets(self, monkeypatch):
        """Its backups are on targets like any volume's, and a pin left there
        is found there."""
        from btrfs_backup_ng.config.schema import TargetConfig
        from btrfs_backup_ng.core import doctor

        examined = []
        checker = doctor.Doctor.__new__(doctor.Doctor)
        far = _far()
        far.targets = [TargetConfig(path="/backup/far")]
        checker.config = SimpleNamespace(get_enabled_volumes=lambda: [far])
        checker._remote_sources = {far.path: (object(), False)}
        monkeypatch.setattr(
            checker,
            "_target_store_findings",
            lambda target: examined.append(target.path) or [],
        )
        monkeypatch.setattr(
            checker,
            "_source_lock_findings",
            lambda volume: pytest.fail("its own locks were looked for here"),
        )
        checker._check_stale_locks()
        assert examined == ["/backup/far"]

    def test_migrate_history_does_not_judge_it_by_this_machines_paths(self, tmp_path):
        """A volume of another host that keeps its snapshots in a directory of
        the same name there shares nothing with one here."""
        from btrfs_backup_ng.cli import migrate_history

        home = tmp_path / "home"
        snaps = tmp_path / "snaps"
        home.mkdir()
        snaps.mkdir()
        far = VolumeConfig(
            path="ssh://far.example.net/srv/home",
            snapshot_prefix="far-",
            snapshot_dir=str(snaps),
        )
        config = SimpleNamespace(volumes=[VolumeConfig(path=str(home)), far])
        migrate_history._refuse_a_shared_directory(config, home, snaps / "home")
        # A second volume of this machine that does is still refused.
        other = tmp_path / "elsewhere" / "home"
        other.mkdir(parents=True)
        config.volumes.append(VolumeConfig(path=str(other), snapshot_dir=str(snaps)))
        with pytest.raises(migrate_history.MigrationRefused, match="too"):
            migrate_history._refuse_a_shared_directory(config, home, snaps / "home")


class TestAVolumeBtrbkHasOnAnotherHost:
    def _convert(self, text: str):
        toml, warnings = convert_to_toml(parse_btrbk_config(text))
        return toml, warnings

    def test_it_is_carried_over_as_one(self, tmp_path):
        toml, warnings = self._convert(
            "ssh_identity /etc/btrbk/id\nssh_user backup\n"
            "volume ssh://far.example.net:2200/mnt/pool\n"
            "  ssh_port 2201\n"
            "  subvolume srv/data\n"
            "    target /backup/far\n"
        )
        path = tmp_path / "config.toml"
        path.write_text(toml)
        config, _ = load_config(path)
        (volume,) = config.volumes
        assert volume.path == "ssh://backup@far.example.net:2200/mnt/pool/srv/data"
        assert volume.is_remote
        # From the path on its host, never from the URL.
        assert volume.snapshot_prefix == "mnt-pool-srv-data"
        assert (volume.ssh_sudo, volume.ssh_key, volume.ssh_port) == (
            True,
            "/etc/btrbk/id",
            2201,
        )
        said = [w for w in warnings if "is a volume on another host" in w]
        assert len(said) == 1
        assert "both hosts must then run `sudo btrfs` without a password" in said[0]
        assert "to write the lock store in it" in said[0]

    @pytest.mark.parametrize(
        "written, path",
        [
            ("far:/mnt/pool", "ssh://far/mnt/pool/data"),
            ("far.example.net:/mnt/pool/", "ssh://far.example.net/mnt/pool/data"),
            ("backup@far:/mnt/pool", "ssh://backup@far/mnt/pool/data"),
        ],
    )
    def test_the_short_form_of_a_host_is_one_too(self, tmp_path, written, path):
        """btrbk also writes it host:/path, which to everything here is a
        relative path on this machine."""
        toml, _ = self._convert(
            f"volume {written}\n  subvolume data\n    target /backup/far\n"
        )
        config_path = tmp_path / "config.toml"
        config_path.write_text(toml)
        config, _ = load_config(config_path)
        (volume,) = config.volumes
        assert volume.path == path and volume.is_remote
        assert volume.snapshot_prefix == "mnt-pool-data"

    def test_the_backend_that_does_not_elevate_is_kept(self, tmp_path):
        toml, _ = self._convert(
            "backend btrfs-progs\nvolume ssh://root@far/mnt/pool\n"
            "  subvolume data\n    snapshot_name far\n    target /backup/far\n"
        )
        path = tmp_path / "config.toml"
        path.write_text(toml)
        config, _ = load_config(path)
        (volume,) = config.volumes
        assert volume.path == "ssh://root@far/mnt/pool/data"
        assert volume.ssh_sudo is False and volume.snapshot_prefix == "far"

    def test_a_local_volume_is_written_as_before(self):
        toml, warnings = self._convert(
            "volume /mnt/pool\n  subvolume data\n    target /backup/data\n"
        )
        assert 'path = "/mnt/pool/data"' in toml
        assert 'snapshot_prefix = "mnt-pool-data"' in toml
        assert "ssh_sudo" not in toml.split("[[volumes.targets]]")[0]
        assert not [w for w in warnings if "another host" in w]
