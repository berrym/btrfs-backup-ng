"""``--compressed-data`` / ``[global] compressed_data`` reaches every command that sends.

The setting changes the send stream itself: compressed extents stay compressed
on the wire and the flag implies send stream v2. A command that does not
thread it silently sends something other than the operator asked for. These
tests follow the value from TOML and from the command line, modern and legacy,
to the options each command opens its sending endpoint with.
"""

from __future__ import annotations

import argparse
import re
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

import btrfs_backup_ng.cli.restore as restore_mod
import btrfs_backup_ng.cli.run as run_mod
import btrfs_backup_ng.cli.snapper_cmd as snapper_mod
import btrfs_backup_ng.cli.transfer as transfer_mod
import btrfs_backup_ng.cli.verify as verify_mod
import btrfs_backup_ng.config as config_mod
from btrfs_backup_ng import _legacy_main
from btrfs_backup_ng import endpoint as ep_pkg
from btrfs_backup_ng.cli.common import (
    compressed_data_enabled,
    snapper_destination_options,
)
from btrfs_backup_ng.cli.dispatcher import create_subcommand_parser, is_legacy_mode
from btrfs_backup_ng.config.loader import ConfigError, load_config
from btrfs_backup_ng.config.schema import (
    Config,
    GlobalConfig,
    SnapperSourceConfig,
    TargetConfig,
    VolumeConfig,
)
from btrfs_backup_ng.core.operations import (
    TransferResult,
    _create_snapper_snapshot_wrapper,
)
from btrfs_backup_ng.core.verify import VerifyLevel, VerifyReport
from btrfs_backup_ng.endpoint.local import LocalEndpoint

from .stream_v2 import FLAG, config_file

ROOT = Path(__file__).resolve().parent.parent


def _subcommands():
    parser = create_subcommand_parser()
    action = next(
        action
        for action in parser._actions
        if isinstance(action, argparse._SubParsersAction)
    )
    return sorted(action.choices)


#: What a command cannot parse without; every command not named parses bare.
_REQUIRED_ARGS = {
    "verify": ["/backup"],
    "migrate-history": ["--to", "/history", "/home"],
}


def _minimal_command_args(command):
    return _REQUIRED_ARGS.get(command, [])


def _spy_choose(captured):
    """Record source and destination options; only the source is a stand-in."""
    real_choose = ep_pkg.choose_endpoint

    def spy(spec, common_config=None, source=False, **kwargs):
        captured["source" if source else "destination"] = dict(common_config or {})
        if source:
            endpoint = MagicMock()
            endpoint.snapshot.return_value = MagicMock()
            endpoint.list_snapshots.return_value = [MagicMock()]
            return endpoint
        endpoint = real_choose(spec, common_config, source=source, **kwargs)
        captured["destination_endpoint"] = endpoint
        return endpoint

    return spy


def _found_only_by_default(lookups, path):
    """A ``find_config_file`` that records what it was asked and finds ``path``
    at the default locations alone: a named file is not there."""

    def find(asked):
        lookups.append(asked)
        if asked is None:
            return path
        raise ConfigError(f"Config file not found: {asked}")

    return find


class TestTheConfigKeyIsABoolean:
    def test_true_loads_without_an_unknown_key_warning(self, tmp_path):
        config, warnings = load_config(config_file(tmp_path, "compressed_data = true"))
        assert config.global_config.compressed_data is True
        assert not [warning for warning in warnings if "compressed_data" in warning]

    def test_it_is_off_by_default(self, tmp_path):
        config, _warnings = load_config(config_file(tmp_path, ""))
        assert config.global_config.compressed_data is False

    @pytest.mark.parametrize("bad", ['"yes"', "1", '"true"'])
    def test_a_non_boolean_is_refused(self, tmp_path, bad):
        """A truthy string or int must not silently change every send stream."""
        with pytest.raises(ConfigError, match="compressed_data"):
            load_config(config_file(tmp_path, f"compressed_data = {bad}"))


class TestTheFlagGoesBeforeTheSubcommand:
    @pytest.mark.parametrize("command", _subcommands())
    def test_every_subcommand_accepts_it(self, command):
        args = create_subcommand_parser().parse_args(
            [FLAG, command, *_minimal_command_args(command)]
        )
        assert args.compressed_data is True

    def test_every_subcommand_leaves_it_off(self):
        parser = create_subcommand_parser()
        for command in _subcommands():
            args = parser.parse_args([command, *_minimal_command_args(command)])
            assert args.compressed_data is False, command

    @pytest.mark.parametrize("enabled", [True, False])
    def test_legacy_mode_takes_it_after_the_paths(self, monkeypatch, enabled):
        seen = []
        monkeypatch.setattr(_legacy_main, "create_logger", lambda *args, **kwargs: None)
        monkeypatch.setattr(
            _legacy_main, "run_task", lambda options: seen.append(options) or True
        )
        argv = ["/source", "/destination"]
        if enabled:
            argv.append(FLAG)
        assert _legacy_main.legacy_main(argv) == 0
        assert seen[0]["compressed_data"] is enabled

    def test_a_leading_flag_selects_the_modern_parser(self):
        assert is_legacy_mode([FLAG, "/source", "/destination"]) is False
        assert is_legacy_mode(["/source", "/destination", FLAG]) is True

    def test_legacy_endpoint_options_carry_it_and_default_it_off(self):
        options = {
            "convert_rw": False,
            "sync": False,
            "btrfs_debug": False,
            "ssh_opt": [],
            "ssh_sudo": False,
            "compressed_data": True,
        }
        assert _legacy_main.build_endpoint_kwargs(options)["compressed_data"] is True
        del options["compressed_data"]
        assert _legacy_main.build_endpoint_kwargs(options)["compressed_data"] is False


class TestOneHelperAnswersEveryCommand:
    def test_the_flag_enables_it_without_a_configuration(self):
        assert compressed_data_enabled(argparse.Namespace(compressed_data=True)) is True

    def test_the_configuration_enables_it_without_the_flag(self, tmp_path):
        config, _warnings = load_config(config_file(tmp_path, "compressed_data = true"))
        assert compressed_data_enabled(argparse.Namespace(), config) is True

    def test_neither_leaves_it_off(self, tmp_path):
        config, _warnings = load_config(config_file(tmp_path, ""))
        args = argparse.Namespace(compressed_data=False)
        assert compressed_data_enabled(args, config) is False
        assert compressed_data_enabled(None, None) is False


class TestEveryCommandHandsItToTheSendingEndpoint:
    @pytest.mark.parametrize("mode", ["sequential", "parallel"])
    def test_run_hands_the_resolved_value_to_every_volume(self, monkeypatch, mode):
        """Both call sites must override _backup_volume's False default."""
        parallelism = 2 if mode == "parallel" else 1
        volumes = [
            VolumeConfig(path=f"/volume-{number}") for number in range(parallelism)
        ]
        config = Config(
            global_config=GlobalConfig(
                compressed_data=True,
                parallel_volumes=parallelism,
                parallel_targets=1,
            ),
            volumes=volumes,
        )
        backup = MagicMock(return_value=(True, {"completed": 1}, []))
        notifications = MagicMock()
        monkeypatch.setattr(run_mod, "_backup_volume", backup)
        monkeypatch.setattr(run_mod, "_send_backup_notifications", notifications)
        args = argparse.Namespace(
            compressed_data=False,
            btrfs_debug=False,
            parallel_volumes=parallelism,
            parallel_targets=1,
            no_progress=True,
        )

        assert run_mod._run_configured_backups(args, config) == 0

        assert backup.call_count == len(volumes)
        assert {call.args[0].path for call in backup.call_args_list} == {
            volume.path for volume in volumes
        }
        assert all(
            call.kwargs["compressed_data"] is True for call in backup.call_args_list
        )
        # These counts are built only after future.result() in the parallel branch.
        assert notifications.call_args.kwargs["volumes_processed"] == len(volumes)
        assert notifications.call_args.kwargs["transfers_completed"] == len(volumes)

    def test_a_snapper_volume_gets_it_from_backup_volume(self, monkeypatch):
        """The snapper early return is a separate handoff."""
        volume = VolumeConfig(
            path="/",
            source="snapper",
            snapper=SnapperSourceConfig(config_name="root"),
        )
        config = Config(global_config=GlobalConfig(), volumes=[volume])
        outcome = (True, {"completed": 1}, [])
        backup = MagicMock(return_value=outcome)
        monkeypatch.setattr(run_mod, "_backup_snapper_volume", backup)

        assert (
            run_mod._backup_volume(
                volume, config, parallel_targets=1, compressed_data=True
            )
            == outcome
        )
        assert backup.call_args.kwargs["compressed_data"] is True

    def test_run_opens_the_source_with_it(self, tmp_path, monkeypatch):
        source = tmp_path / "source"
        source.mkdir()
        snapshots = tmp_path / "snapshots"
        snapshots.mkdir()
        destination = tmp_path / "destination"
        destination.mkdir()
        volume = VolumeConfig(
            path=str(source),
            snapshot_prefix="test-",
            snapshot_dir=str(snapshots),
            targets=[TargetConfig(path=f"raw://{destination}")],
        )
        config = Config(global_config=GlobalConfig(), volumes=[volume])
        captured = {}
        monkeypatch.setattr(run_mod.endpoint, "choose_endpoint", _spy_choose(captured))
        monkeypatch.setattr(
            run_mod,
            "_transfer_to_target",
            lambda *args, **kwargs: TransferResult(transferred=[object()]),
        )
        monkeypatch.setattr(
            run_mod, "_prune_after_transfer", lambda *args, **kwargs: True
        )

        ok, _stats, errors = run_mod._backup_volume(
            volume, config, parallel_targets=1, compressed_data=True
        )

        assert ok, errors
        assert captured["source"]["compressed_data"] is True

    @pytest.mark.parametrize("enabled", [False, True], ids=["default", "enabled"])
    def test_snapper_destination_options_carry_it(self, enabled):
        config = Config(global_config=GlobalConfig(), volumes=[])
        target = TargetConfig(path="/backup")
        kwargs = {}
        if enabled:
            kwargs["compressed_data"] = True
        options = snapper_destination_options(config, target, **kwargs)
        assert options["compressed_data"] is enabled

    def test_run_gives_a_snapper_destination_it(self, tmp_path, monkeypatch):
        target = TargetConfig(path=str(tmp_path))
        volume = VolumeConfig(
            path="/",
            source="snapper",
            snapper=SnapperSourceConfig(config_name="root"),
            targets=[target],
        )
        config = Config(global_config=GlobalConfig(), volumes=[volume])
        destination = MagicMock()
        choose = MagicMock(return_value=destination)
        helper = MagicMock(wraps=snapper_destination_options)
        monkeypatch.setattr(run_mod, "snapper_destination_options", helper)
        monkeypatch.setattr(run_mod.endpoint, "choose_endpoint", choose)
        monkeypatch.setattr(
            run_mod.endpoint, "assert_encryption_applied", lambda *args: None
        )
        monkeypatch.setattr(
            run_mod.endpoint, "assert_compression_applied", lambda *args: None
        )
        monkeypatch.setattr(run_mod, "_snapper_catch_up_selector", lambda *args: None)
        monkeypatch.setattr(
            run_mod, "_prune_snapper_after_transfer", lambda *args: True
        )
        monkeypatch.setattr(
            "btrfs_backup_ng.snapper.SnapperScanner", lambda: MagicMock()
        )
        monkeypatch.setattr(
            "btrfs_backup_ng.core.operations.sync_snapper_snapshots",
            lambda *args, **kwargs: 0,
        )

        ok, _stats, errors = run_mod._backup_snapper_volume(
            volume, config, compressed_data=True
        )

        assert ok, errors
        assert helper.call_args.kwargs["compressed_data"] is True
        assert choose.call_args.args[1]["compressed_data"] is True

    @pytest.mark.parametrize(
        "destination_config,expected",
        [({"compressed_data": True}, [FLAG]), ({}, []), (None, [])],
        ids=["enabled", "empty", "no-endpoint"],
    )
    def test_the_snapper_source_takes_it_from_its_destination(
        self, tmp_path, monkeypatch, destination_config, expected
    ):
        """The sending endpoint of a snapper backup is built by the transfer
        layer, from the destination the commands open."""
        snapshot = SimpleNamespace(
            subvolume_path=tmp_path / "snapshot",
            date=datetime(2024, 1, 15, 14, 30, 22),
            get_backup_name=lambda fmt: "root-7",
        )
        destination = (
            None
            if destination_config is None
            else SimpleNamespace(config=destination_config)
        )
        monkeypatch.setattr(
            LocalEndpoint, "_load_subvolume_ids_into", lambda self, snapshots: None
        )
        wrapper = _create_snapper_snapshot_wrapper(snapshot, destination)
        assert wrapper.endpoint.send_flags == expected

    def test_transfer_opens_the_source_with_it(self, tmp_path, monkeypatch):
        source = tmp_path / "source"
        source.mkdir()
        (source / ".snapshots").mkdir()
        destination = tmp_path / "destination"
        destination.mkdir()
        volume = VolumeConfig(
            path=str(source),
            snapshot_prefix="test-",
            snapshot_dir=".snapshots",
            targets=[TargetConfig(path=f"raw://{destination}")],
        )
        config = Config(
            global_config=GlobalConfig(compressed_data=True), volumes=[volume]
        )
        captured = {}
        monkeypatch.setattr(
            transfer_mod.endpoint, "choose_endpoint", _spy_choose(captured)
        )
        monkeypatch.setattr(
            transfer_mod, "sync_snapshots", lambda *args, **kwargs: TransferResult()
        )
        monkeypatch.setattr(transfer_mod, "load_config", lambda path: (config, []))
        monkeypatch.setattr(
            transfer_mod, "find_config_file", lambda path: "config.toml"
        )
        args = argparse.Namespace(
            config=None,
            volume=None,
            dry_run=False,
            compress=None,
            rate_limit=None,
            compressed_data=False,
        )

        assert transfer_mod.execute_transfer(args) == 0
        assert captured["source"]["compressed_data"] is True

    def test_restore_reads_it_from_the_file_named_by_c(self, tmp_path, monkeypatch):
        """Resolving the arguments alone would drop [global] on restore."""
        path = config_file(tmp_path, "compressed_data = true")
        choose = MagicMock(return_value=MagicMock())
        monkeypatch.setattr(restore_mod.endpoint, "choose_endpoint", choose)
        args = argparse.Namespace(
            config=str(path),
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
        restore_mod._prepare_backup_endpoint(args, str(tmp_path / "source"))
        assert choose.call_args.args[1]["compressed_data"] is True

    def test_verify_reads_it_from_the_file_named_by_c(self, tmp_path, monkeypatch):
        path = config_file(tmp_path, "compressed_data = true")
        choose = MagicMock(return_value=MagicMock())
        report = VerifyReport(level=VerifyLevel.METADATA, location=str(tmp_path))
        monkeypatch.setattr(verify_mod.endpoint, "choose_endpoint", choose)
        monkeypatch.setattr(
            verify_mod, "verify_metadata", lambda *args, **kwargs: report
        )
        args = argparse.Namespace(
            config=str(path),
            compressed_data=False,
            level="metadata",
            location=str(tmp_path),
            prefix="",
            fs_checks="skip",
            snapshot=None,
            quiet=True,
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
        assert verify_mod.execute(args) == 0
        assert choose.call_args.args[1]["compressed_data"] is True

    def test_snapper_backup_reads_it_from_the_default_configuration(
        self, tmp_path, monkeypatch
    ):
        """``snapper backup root`` names a snapper config, not a file: the
        setting comes from the default locations, read once."""
        destination = tmp_path / "destination"
        destination.mkdir()
        path = config_file(tmp_path, "compressed_data = true")
        captured = {}
        lookups = []
        monkeypatch.setattr(ep_pkg, "choose_endpoint", _spy_choose(captured))
        scanner = MagicMock()
        scanner.get_config.return_value = MagicMock()
        monkeypatch.setattr(snapper_mod, "SnapperScanner", lambda: scanner)
        monkeypatch.setattr(
            "btrfs_backup_ng.core.operations.sync_snapper_snapshots",
            lambda *args, **kwargs: 0,
        )
        monkeypatch.setattr(
            config_mod, "find_config_file", _found_only_by_default(lookups, path)
        )
        args = argparse.Namespace(
            command="snapper",
            config="root",
            target=str(destination),
            encrypt=None,
            gpg_recipient=None,
            gpg_keyring=None,
            openssl_cipher=None,
            dry_run=False,
            snapshot=None,
            min_age="1h",
            type=None,
            ssh_key=None,
            ssh_sudo=False,
            ssh_auth_sock=None,
            ssh_host_key_policy=None,
            compress=None,
            rate_limit=None,
            timestamp_format="%Y%m%d-%H%M%S",
            compressed_data=False,
        )

        assert snapper_mod._handle_backup(args) == 0
        assert captured["destination"]["compressed_data"] is True
        assert lookups == [None]

    @pytest.mark.parametrize(
        "flag,configured,expected",
        [(True, "", True), (False, "compressed_data = true", True), (False, "", False)],
        ids=["flag", "configured", "neither"],
    )
    def test_snapper_restore_hands_it_to_the_location(
        self, tmp_path, monkeypatch, flag, configured, expected
    ):
        path = config_file(tmp_path, configured)
        lookups = []
        monkeypatch.setattr(
            config_mod, "find_config_file", _found_only_by_default(lookups, path)
        )
        args = argparse.Namespace(
            command="snapper",
            source="raw:///backup",
            config="root",
            snapshot=None,
            list=True,
            dry_run=False,
            json=False,
            verbose=False,
            quiet=False,
            log_level=None,
            ssh_sudo=False,
            ssh_key=None,
            ssh_auth_sock=None,
            ssh_host_key_policy=None,
            skip_remote_lock=False,
            gpg_keyring=None,
            openssl_cipher=None,
            compressed_data=flag,
        )
        with patch(
            "btrfs_backup_ng.core.restore.list_snapper_backups", return_value=[]
        ) as list_backups:
            assert snapper_mod._handle_restore(args) == 0
        options = list_backups.call_args.args[1]
        assert options.get("compressed_data", False) is expected
        assert lookups == [None]


class TestTheDocumentationNamesIt:
    def test_the_main_man_page_has_the_flag(self):
        text = (ROOT / "man" / "man1" / "btrfs-backup-ng.1").read_text()
        text = text.replace("\\-", "-")
        assert re.search(re.escape(FLAG) + r"\b", text)

    def test_the_readme_global_block_has_the_key(self):
        text = (ROOT / "README.md").read_text()
        blocks = re.findall(r"(?ms)^\[global\]\s*$.*?(?=^\[|^```|\Z)", text)
        assert blocks, "README has no [global] configuration block"
        assert any(re.search(r"(?m)^\s*compressed_data\s*=", block) for block in blocks)

    def test_the_cli_reference_has_the_flag(self):
        text = (ROOT / "docs" / "CLI-REFERENCE.md").read_text()
        assert re.search(re.escape(FLAG) + r"\b", text)
