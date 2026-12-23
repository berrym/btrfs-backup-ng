"""A subvolume on another host as the source of a legacy invocation.

``btrfs-backup-ng ssh://host/path <destination>`` used to be refused: a
snapshot could not be taken on another host (#108). It is now the same
backup a configured ``[[volumes]] path = "ssh://..."`` is, opened by the
same code and held to the same rules, with one of its own: the snapshot
prefix has to be given, because the default is this machine's hostname.

The form scp takes, ``user@host:/path``, is still a path on this machine
that does not exist; the refusal says how the other host is written.
"""

from __future__ import annotations

import subprocess
import sys
from types import SimpleNamespace

import pytest

from btrfs_backup_ng import __util__, _legacy_main
from btrfs_backup_ng.cli import common
from btrfs_backup_ng.cli.dispatcher import is_legacy_mode, main
from btrfs_backup_ng.core import remote_source

FAR = "ssh://backup@far.example.net/srv/data"


def _options(**more):
    options = {
        "source": FAR,
        "destinations": ["/mnt/backup"],
        "convert_rw": False,
        "sync": False,
        "btrfs_debug": False,
        "ssh_opt": [],
        "ssh_sudo": True,
        "no_snapshot": False,
        "snapshot_prefix": "far-",
    }
    options.update(more)
    return options


@pytest.fixture
def host(monkeypatch):
    """What is asked of the other host, in the order it is asked."""
    seen = SimpleNamespace(steps=[], refusals={}, endpoint=object())

    def opened(volume, kwargs, **how):
        seen.steps.append(("opened", volume.path, how))
        seen.volume = volume
        return seen.endpoint, True

    def refusals(volume, endpoint, kwargs, compress_override=None):
        seen.steps.append(("asked",))
        return seen.refusals

    monkeypatch.setattr(common, "open_remote_source", opened)
    monkeypatch.setattr(common, "relay_refusals", refusals)
    monkeypatch.setattr(
        remote_source,
        "ensure_snapshot_dir",
        lambda endpoint, volume: seen.steps.append(("made",)),
    )
    return seen


class TestItIsALegacyInvocation:
    def test_an_ssh_url_named_first_is_the_source(self):
        assert is_legacy_mode(["ssh://user@host/home", "/mnt/backup"])

    def test_it_is_no_longer_refused_as_a_remote_source(self, capsys, monkeypatch):
        reached = []
        monkeypatch.setattr(
            _legacy_main, "run_task", lambda options: reached.append(options) or True
        )
        assert main(["ssh://user@host/home", "/mnt/backup", "-p", "far-"]) == 0
        assert reached[0]["source"] == "ssh://user@host/home"
        assert "remote source" not in capsys.readouterr().err

    def test_the_help_says_how_one_is_written(self):
        out = subprocess.run(
            [sys.executable, "-m", "btrfs_backup_ng", "/src", "--help"],
            capture_output=True,
            text=True,
            check=False,
        ).stdout
        said = " ".join(out.split())
        assert "ssh://[user@]host/path for one on another host" in said
        assert "needs --snapshot-prefix" in said


class TestItsSnapshotsNeedAName:
    @pytest.mark.parametrize("given", [{}, {"snapshot_prefix": ""}])
    def test_without_a_prefix_nothing_is_opened(self, host, given):
        options = _options()
        del options["snapshot_prefix"]
        options.update(given)
        with pytest.raises(__util__.AbortError, match="pass --snapshot-prefix"):
            _legacy_main.prepare_source_endpoint(options)
        assert host.steps == []

    def test_the_whole_command_fails_for_it(self, host, capsys):
        assert main([FAR, "/mnt/backup"]) == 1
        assert host.steps == []


class TestItIsTheVolumeAConfigurationWouldDescribe:
    def test_what_the_options_say_is_what_the_volume_says(self):
        volume = _legacy_main.remote_source_volume(
            _options(
                snapshot_folder="/srv/snaps",
                ssh_identity_file="/keys/id",
                destinations=["/mnt/backup", "ssh://nas/backup"],
            )
        )
        assert remote_source.is_remote(volume)
        assert (volume.path, volume.snapshot_prefix) == (FAR, "far-")
        assert (volume.snapshot_dir, volume.ssh_sudo) == ("/srv/snaps", True)
        assert volume.ssh_key == "/keys/id"
        assert [t.path for t in volume.targets] == ["/mnt/backup", "ssh://nas/backup"]
        assert [t.path for t in remote_source.relayed_targets(volume)] == [
            "ssh://nas/backup"
        ]

    def test_what_reaches_the_source_reaches_its_destinations(self):
        """Asked whether it wants a sudo password, a destination that was
        not told to elevate is not asked: it was then refused only after the
        snapshot had been taken, on every run."""
        volume = _legacy_main.remote_source_volume(
            _options(
                ssh_identity_file="/keys/id",
                no_password_auth=True,
                destinations=["ssh://nas/backup"],
            )
        )
        (target,) = volume.targets
        assert (target.ssh_sudo, target.ssh_key) == (True, "/keys/id")
        assert target.ssh_password_auth is False
        plain = _legacy_main.remote_source_volume(_options(ssh_sudo=False))
        assert plain.ssh_sudo is False and plain.targets[0].ssh_sudo is False

    def test_a_location_the_configuration_would_refuse_is_refused_in_words(
        self, monkeypatch
    ):
        from btrfs_backup_ng.config import schema

        def refuses(**kwargs):
            raise ValueError("no such kind of location")

        monkeypatch.setattr(schema, "TargetConfig", refuses)
        with pytest.raises(__util__.AbortError, match="no such kind of location"):
            _legacy_main.remote_source_volume(_options())

    @pytest.mark.parametrize(
        "source",
        [
            "ssh://web",
            "ssh://web/srv/da?ta",
            "ssh://web/srv/data#x",
            "ssh://web:abc/srv",
        ],
    )
    def test_a_source_a_configuration_would_refuse_is_refused(self, source):
        with pytest.raises(__util__.AbortError, match="Volume 'ssh://web"):
            _legacy_main.remote_source_volume(_options(source=source))

    def test_its_snapshots_go_where_a_local_sources_do_by_default(self):
        volume = _legacy_main.remote_source_volume(_options())
        assert volume.snapshot_dir == _legacy_main.LEGACY_SNAPSHOT_FOLDER
        assert volume.ssh_password_auth is True

    def test_no_password_is_asked_for_where_that_was_said(self):
        volume = _legacy_main.remote_source_volume(_options(no_password_auth=True))
        assert volume.ssh_password_auth is False


class TestItIsOpenedAsRunOpensOne:
    def test_as_the_source_of_a_backup_and_then_its_directory_is_made(self, host):
        found = _legacy_main.prepare_source_endpoint(_options())
        assert found is host.endpoint
        assert host.steps == [("opened", FAR, {"write": True}), ("asked",), ("made",)]

    def test_a_destination_that_cannot_be_relayed_stops_it_before_anything_is_made(
        self, host
    ):
        host.refusals = {"ssh://nas/backup": "nas asks for a password"}
        with pytest.raises(__util__.AbortError, match="nas asks for a password"):
            _legacy_main.prepare_source_endpoint(_options())
        assert host.steps == [("opened", FAR, {"write": True}), ("asked",)]

    def test_where_nothing_is_transferred_no_destination_is_asked(self, host):
        host.refusals = {"ssh://nas/backup": "nas asks for a password"}
        _legacy_main.prepare_source_endpoint(_options(no_transfer=True))
        assert host.steps == [("opened", FAR, {"write": True}), ("made",)]

    def test_where_no_snapshot_is_taken_no_directory_is_made(self, host):
        _legacy_main.prepare_source_endpoint(_options(no_snapshot=True))
        assert ("made",) not in host.steps

    def test_nothing_of_it_is_looked_for_on_this_machine(self, host, monkeypatch):
        def forbidden(*a, **k):
            raise AssertionError("a path on another host was resolved here")

        monkeypatch.setattr(_legacy_main, "resolve_snapshot_folder", forbidden)
        monkeypatch.setattr(_legacy_main, "refuse_silent_new_chain", forbidden)
        monkeypatch.setattr(__util__, "create_below", forbidden)
        _legacy_main.prepare_source_endpoint(_options())


class TestTheFormScpTakes:
    def test_it_is_a_path_that_is_not_here_and_the_refusal_says_what_to_write(
        self, host
    ):
        with pytest.raises(__util__.AbortError) as e:
            _legacy_main.prepare_source_endpoint(
                _options(source="backup@far.example.net:/srv/data")
            )
        said = str(e.value)
        assert "does not exist" in said and "Nothing was created." in said
        assert f"write it as {FAR}." in said
        assert host.steps == []

    @pytest.mark.parametrize(
        "source", ["/srv/missing", "./missing", "dir/with:colon", "/a:/b"]
    )
    def test_a_path_that_is_only_missing_gets_no_such_advice(self, source):
        assert _legacy_main._scp_style_hint(source) == ""

    def test_a_host_without_a_user(self):
        assert "ssh://far/srv/data." in _legacy_main._scp_style_hint("far:/srv/data")
