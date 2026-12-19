"""A command that takes a location reads the operator's configuration, and says
once when it cannot.

``restore``, ``verify`` and ``snapper`` hold no ``Config``: they read the file
for ``[global]`` settings and let it go (``cli.common.load_configured``). Two
things went wrong with that. ``snapper``'s ``config`` is a snapper config name,
so ``snapper backup root`` looked for a configuration FILE named ``root`` and,
once the lookup said so at WARNING, printed "Config file not found: root" on
every run. And a command that read the file once per setting said a broken
file's error once per setting too.
"""

from __future__ import annotations

import argparse
import json
import logging
from unittest.mock import MagicMock, patch

import pytest

import btrfs_backup_ng.cli.restore as restore_mod
import btrfs_backup_ng.cli.snapper_cmd as snapper_mod
import btrfs_backup_ng.cli.verify as verify_mod
import btrfs_backup_ng.config as config_mod
import btrfs_backup_ng.config.loader as loader_mod
from btrfs_backup_ng.cli.common import apply_configured_verbosity, load_configured
from btrfs_backup_ng.cli.dispatcher import create_subcommand_parser
from btrfs_backup_ng.config.schema import Config
from btrfs_backup_ng.core.verify import VerifyLevel, VerifyReport

from .stream_v2 import config_file

COMMON = "btrfs_backup_ng.cli.common"
NOT_READ = "Configuration not read"


def _not_read(caplog) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == COMMON
        and record.levelno >= logging.WARNING
        and NOT_READ in record.getMessage()
    ]


@pytest.fixture
def no_default_configuration(monkeypatch, tmp_path):
    """The default locations hold nothing, and the working directory has no
    file named like a snapper config."""
    monkeypatch.setattr(loader_mod, "_get_config_search_paths", lambda: [])
    monkeypatch.chdir(tmp_path)


def _snapper(argv, monkeypatch) -> int:
    """Run a snapper subcommand's handler as the dispatcher would, up to where
    it needs snapper itself: the scanner says it is not installed."""
    from btrfs_backup_ng.snapper.scanner import SnapperNotFoundError

    def no_snapper():
        raise SnapperNotFoundError("snapper is not installed")

    monkeypatch.setattr(snapper_mod, "SnapperScanner", no_snapper)
    monkeypatch.setattr(snapper_mod, "create_logger", lambda *args, **kwargs: None)
    args = create_subcommand_parser().parse_args(argv)
    assert args.config == "root"
    handler = {
        "backup": snapper_mod._handle_backup,
        "list": snapper_mod._handle_list,
        "status": snapper_mod._handle_status,
        "restore": snapper_mod._handle_restore,
    }[args.snapper_action]
    with patch("btrfs_backup_ng.core.restore.list_snapper_backups", return_value=[]):
        return handler(args)


class TestASnapperConfigNameIsNotAConfigurationFile:
    @pytest.mark.parametrize(
        "argv",
        [
            ["snapper", "backup", "root", "/mnt/backup"],
            ["snapper", "list", "-c", "root"],
            ["snapper", "status", "-c", "root"],
            ["snapper", "restore", "/mnt/backup", "root", "--list"],
            ["snapper", "restore", "/mnt/backup", "root", "--list", "--json"],
        ],
        ids=["backup", "list", "status", "restore", "restore-json"],
    )
    def test_nothing_is_said_about_a_file_named_after_it(
        self, argv, caplog, monkeypatch, no_default_configuration
    ):
        # The premise: read as a path, the name is a file that is not there.
        with caplog.at_level(logging.WARNING, logger=COMMON):
            assert load_configured("root") is None
        assert _not_read(caplog), "the name no longer reads as a missing file"
        caplog.clear()

        with caplog.at_level(logging.WARNING, logger=COMMON):
            _snapper(argv, monkeypatch)
        assert _not_read(caplog) == []

    def test_the_default_locations_are_read_instead(self, monkeypatch, tmp_path):
        path = config_file(tmp_path, "compressed_data = true")
        monkeypatch.setattr(loader_mod, "_get_config_search_paths", lambda: [path])
        args = create_subcommand_parser().parse_args(["snapper", "list", "-c", "root"])
        configured = apply_configured_verbosity(args, default_locations=True)
        assert isinstance(configured, Config)
        assert configured.global_config.compressed_data is True

    def test_another_command_reads_the_file_its_c_names(self, tmp_path):
        path = config_file(tmp_path, "compressed_data = true")
        args = create_subcommand_parser().parse_args(
            ["-c", str(path), "verify", "/backup"]
        )
        configured = apply_configured_verbosity(args)
        assert configured is not None
        assert configured.global_config.compressed_data is True

    def test_a_json_listing_stays_json_when_the_configuration_is_broken(
        self, tmp_path, monkeypatch, capsys
    ):
        """The console logger writes to stdout, where ``--json`` puts the
        listing: the configuration is read, and said not to be, before it is
        set up."""
        broken = config_file(tmp_path, 'compressed_data = "yes"')
        monkeypatch.setattr(loader_mod, "_get_config_search_paths", lambda: [broken])
        args = create_subcommand_parser().parse_args(
            ["snapper", "restore", "/mnt/backup", "root", "--list", "--json"]
        )
        with patch(
            "btrfs_backup_ng.core.restore.list_snapper_backups", return_value=[]
        ):
            assert snapper_mod._handle_restore(args) == 0
        assert "backups" in json.loads(capsys.readouterr().out)


class TestABrokenConfigurationIsSaidOnce:
    @pytest.fixture
    def broken(self, tmp_path):
        return config_file(tmp_path, 'compressed_data = "yes"')

    def test_restore_says_it_once_however_many_times_it_reads(
        self, broken, tmp_path, monkeypatch, caplog
    ):
        """``execute_restore`` reports the file; each location endpoint it then
        prepares reads it again for ``compressed_data``, quietly."""
        monkeypatch.setattr(
            restore_mod.endpoint, "choose_endpoint", MagicMock(return_value=MagicMock())
        )
        args = argparse.Namespace(
            config=str(broken),
            compressed_data=False,
            prefix="",
            fs_checks="skip",
            timestamp_format=None,
            ssh_sudo=False,
            ssh_key=None,
            ssh_auth_sock=None,
            ssh_host_key_policy=None,
            ssh_password_auth=True,
            skip_remote_lock=False,
            skip_verify=False,
            gpg_keyring=None,
            openssl_cipher=None,
        )
        with caplog.at_level(logging.DEBUG, logger=COMMON):
            restore_mod.apply_configured_verbosity(args)
            restore_mod._prepare_backup_endpoint(args, str(tmp_path / "a"))
            restore_mod._prepare_backup_endpoint(args, str(tmp_path / "b"))
        said = _not_read(caplog)
        assert len(said) == 1, said
        assert "Invalid [global] compressed_data" in said[0]

    def test_verify_says_it_once(self, broken, tmp_path, monkeypatch, caplog):
        report = VerifyReport(level=VerifyLevel.METADATA, location=str(tmp_path))
        monkeypatch.setattr(
            verify_mod.endpoint, "choose_endpoint", MagicMock(return_value=MagicMock())
        )
        monkeypatch.setattr(verify_mod, "create_logger", lambda *args, **kwargs: None)
        monkeypatch.setattr(
            verify_mod, "verify_metadata", lambda *args, **kwargs: report
        )
        args = argparse.Namespace(
            config=str(broken),
            compressed_data=False,
            level="metadata",
            location=str(tmp_path),
            prefix="",
            fs_checks="skip",
            snapshot=None,
            quiet=False,
            json=False,
            temp_dir=None,
            no_cleanup=False,
            timestamp_format=None,
            ssh_sudo=False,
            ssh_key=None,
            ssh_auth_sock=None,
            ssh_host_key_policy=None,
            skip_remote_lock=False,
        )
        with caplog.at_level(logging.DEBUG, logger=COMMON):
            assert verify_mod.execute(args) == 0
        assert len(_not_read(caplog)) == 1

    def test_snapper_restore_says_it_once(self, broken, monkeypatch, caplog):
        monkeypatch.setattr(loader_mod, "_get_config_search_paths", lambda: [broken])
        monkeypatch.setattr(snapper_mod, "create_logger", lambda *args, **kwargs: None)
        args = create_subcommand_parser().parse_args(
            ["snapper", "restore", "raw:///backup", "root", "--list"]
        )
        with (
            caplog.at_level(logging.DEBUG, logger=COMMON),
            patch("btrfs_backup_ng.core.restore.list_snapper_backups", return_value=[]),
        ):
            assert snapper_mod._handle_restore(args) == 0
        assert len(_not_read(caplog)) == 1


class TestTheFlagNeedsNoLookup:
    def test_restore_does_not_read_the_file_for_what_the_flag_said(self):
        lookup = MagicMock(return_value=None)
        with patch.object(restore_mod, "load_configured", lookup):
            assert restore_mod._configured_compressed_data(
                argparse.Namespace(compressed_data=True, config="/nowhere")
            )
        lookup.assert_not_called()


class TestBestEffortLoading:
    def test_no_configuration_is_none(self, monkeypatch):
        monkeypatch.setattr(config_mod, "find_config_file", lambda path: None)
        assert load_configured() is None

    def test_a_named_file_is_read(self, tmp_path):
        path = config_file(tmp_path, "compressed_data = true")
        config = load_configured(str(path))
        assert isinstance(config, Config)
        assert config.global_config.compressed_data is True

    def test_a_named_file_that_is_missing_is_said_at_warning(self, tmp_path, caplog):
        with caplog.at_level(logging.DEBUG, logger=COMMON):
            assert load_configured(str(tmp_path / "missing.toml")) is None
        assert [record.levelname for record in caplog.records] == ["WARNING"]

    def test_a_quiet_lookup_says_it_at_debug(self, tmp_path, caplog):
        with caplog.at_level(logging.DEBUG, logger=COMMON):
            assert load_configured(str(tmp_path / "missing.toml"), quiet=True) is None
        assert [record.levelname for record in caplog.records] == ["DEBUG"]
