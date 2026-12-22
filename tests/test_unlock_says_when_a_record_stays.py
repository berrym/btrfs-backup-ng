"""A pin whose record could not be removed is not reported as released.

Releasing a pin by its holder record removes the record unprivileged and,
where that fails, again through ``sudo -n sh -c``. The answer was not read.
Where the record is root's and sudo refuses the elevation, as a rule for
btrfs alone does, the record stayed, nothing was logged, ``restore --unlock``
printed ``Unlocked 1 lock(s).`` and doctor counted its fix as done, while the
next prune went on refusing the snapshot.

The directory a record lies in is made unwritable here, which is what a
record root made is to the connecting account, and the store's own scripts
are run by ``sh`` against it.
"""

from __future__ import annotations

import argparse
import logging
import os
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest

from btrfs_backup_ng.cli import restore as restore_cli
from btrfs_backup_ng.core import doctor
from btrfs_backup_ng.endpoint.ssh import SSHEndpoint
from btrfs_backup_ng.sshutil import lock as lock_module
from btrfs_backup_ng.sshutil.lock import (
    LOCK_DIR_NAME,
    RemoteLockManager,
    RemoteLockUnavailable,
    read_persisted_locks,
    release_persisted_locks,
)

pytestmark = pytest.mark.skipif(
    os.geteuid() == 0, reason="root can remove a record from any directory"
)

REFUSAL = "sudo: a password is required\n"


def _sh(script):
    proc = subprocess.run(["sh", "-c", script], capture_output=True, text=True)
    return proc.returncode, proc.stdout, proc.stderr


def _manager(target: Path, elevated=None, calls=None) -> RemoteLockManager:
    def run_elevated(script):
        if calls is not None:
            calls.append(script)
        return elevated(script) if elevated else (1, "", REFUSAL)

    return RemoteLockManager(
        _sh, str(target), hostname="test", run_elevated=run_elevated
    )


def _holders(target: Path, snapshot: str) -> Path:
    return next((target / LOCK_DIR_NAME).glob(f"snap-{snapshot}-*.lock")) / "holders"


@pytest.fixture
def location(tmp_path):
    """Pins on s1 and s2 by one restore; the records of s2 cannot be removed."""
    target = tmp_path / "location"
    target.mkdir()
    taken = _manager(target)
    taken.acquire_shared("snap-s1", "restore:a")
    taken.acquire_shared("snap-s2", "restore:a")
    held = _holders(target, "s2")
    held.chmod(0o555)
    yield target
    if held.exists():
        held.chmod(0o755)


def _holder(manager: RemoteLockManager, snapshot: str):
    return manager.live_locks()[f"snap-{snapshot}"][0]


def test_a_record_that_stays_is_a_warning_and_false(location, caplog):
    calls: list = []
    manager = _manager(location, calls=calls)
    with caplog.at_level(logging.WARNING):
        assert manager.release_holder(_holder(manager, "s2")) is False
    assert len(calls) == 1
    said = caplog.text
    assert "The record of the pin on 'snap-s2' by 'restore:a' could not be" in said
    assert "still held" not in said
    assert not said.rstrip().endswith("..")
    assert "sudo: a password is required" in said
    assert "sudo -n sh" in said
    assert read_persisted_locks(manager)["s2"] == {"locks": ["restore:a"]}


def test_a_record_that_goes_is_true_and_silent(location, caplog):
    manager = _manager(location)
    with caplog.at_level(logging.WARNING):
        assert manager.release_holder(_holder(manager, "s1")) is True
    assert caplog.text == ""
    assert "s1" not in read_persisted_locks(manager)


def test_the_elevated_removal_that_works_is_true(location):
    """A store that can be elevated for: the answer of the elevated script
    is the one that counts."""

    def elevated(script):
        _holders(location, "s2").chmod(0o755)
        return _sh(script)

    manager = _manager(location, elevated=elevated)
    assert manager.release_holder(_holder(manager, "s2")) is True
    assert "s2" not in read_persisted_locks(manager)


def test_a_removal_that_failed_for_another_reason_says_that_reason(location, caplog):
    manager = _manager(location, elevated=lambda s: (255, "", "ssh: broken pipe\n"))
    with caplog.at_level(logging.WARNING):
        assert manager.release_holder(_holder(manager, "s2")) is False
    assert "ssh: broken pipe" in caplog.text
    assert "sudo" not in caplog.text


def test_unlock_releases_every_other_pin_and_then_raises(location):
    """One directory root made does not keep the rest: the pin listed after
    the one that stays is released too, and each is reported before the
    refusal."""
    manager = _manager(location)
    manager.acquire_shared("snap-s3", "restore:a")
    pins = {name: {"locks": ["restore:a"]} for name in ("s2", "s1", "s3")}
    done = []
    with pytest.raises(RemoteLockUnavailable) as info:
        for name, released, still_held in release_persisted_locks(manager, pins):
            done.append((name, released, still_held))
    assert done == [
        ("s2", {}, True),
        ("s1", {"locks": ["restore:a"]}, False),
        ("s3", {"locks": ["restore:a"]}, False),
    ]
    assert str(info.value).startswith("1 pin(s) are still held: ")
    assert "sudo: a password is required" in str(info.value)
    assert read_persisted_locks(manager) == {"s2": {"locks": ["restore:a"]}}


def test_two_holders_of_one_snapshot_are_both_named(location):
    """The count the command prints is what was removed; what stayed is
    named holder by holder."""
    _holders(location, "s2").chmod(0o755)
    manager = _manager(location)
    manager.acquire_shared("snap-s2", "p:restore:a")
    _holders(location, "s2").chmod(0o555)
    pins = {"s2": {"locks": ["restore:a"], "parent_locks": ["restore:a"]}}
    with pytest.raises(RemoteLockUnavailable) as info:
        assert list(release_persisted_locks(manager, pins)) == [("s2", {}, True)]
    assert str(info.value).startswith("2 pin(s) are still held: ")
    assert "by 'restore:a'" in str(info.value)
    assert "by 'p:restore:a'" in str(info.value)


def test_a_record_that_cannot_be_read_and_cannot_be_removed(location, caplog):
    held = _holders(location, "s2")
    held.chmod(0o755)
    for record in held.iterdir():
        record.write_text("{{{")
    held.chmod(0o555)
    manager = _manager(location)
    holder = _holder(manager, "s2")
    assert holder.lock_id is None
    with caplog.at_level(logging.WARNING):
        assert manager.release_holder(holder) is False
    assert "by a holder whose record cannot be read could not be" in caplog.text
    with pytest.raises(RemoteLockUnavailable):
        list(release_persisted_locks(manager, {"s2": {"locks": ["unknown"]}}))


def test_a_pin_of_this_process_stays_owed_until_its_record_is_gone(
    location, monkeypatch
):
    """A release that failed is still owed at exit; one that worked is not
    tried again."""
    dropped = []
    monkeypatch.setattr(
        lock_module, "_unregister_for_cleanup", lambda m, key: dropped.append(key)
    )
    manager = _manager(location)
    manager.acquire_shared("snap-s4", "restore:b")
    key = manager._held_key("snap-s4", "restore:b")
    held = _holders(location, "s4")
    held.chmod(0o555)
    try:
        assert manager.release_holder(_holder(manager, "s4")) is False
        assert dropped == []
    finally:
        held.chmod(0o755)
    assert manager.release_holder(_holder(manager, "s4")) is True
    assert dropped == [key]


def test_a_runner_that_elevates_by_itself_and_is_refused(location, caplog):
    """raw+ssh under ssh_sudo: the first attempt is sudo's refusal, with no
    verdict and nothing to retry."""
    listing = _manager(location)
    holder = _holder(listing, "s2")
    refused = RemoteLockManager(
        lambda script: (1, "", REFUSAL), str(location), hostname="test"
    )
    with caplog.at_level(logging.WARNING):
        assert refused.release_holder(holder) is False
    assert "sudo: a password is required" in caplog.text
    assert "sudo -n sh" in caplog.text


def test_the_command_does_not_say_unlocked(location, capsys, caplog):
    manager = _manager(location)
    ep = SSHEndpoint.__new__(SSHEndpoint)
    ep.config = {"path": location, "lock_file_name": LOCK_DIR_NAME}
    ep._lock_manager = lambda: manager  # type: ignore[method-assign]
    ep._lock_target_path = lambda: str(location)  # type: ignore[method-assign]
    args = argparse.Namespace(source=str(location), fs_checks="skip", prefix="")
    with patch.object(restore_cli, "_prepare_backup_endpoint", lambda a, s: ep):
        with caplog.at_level(logging.ERROR):
            assert restore_cli._execute_unlock(args, "a") == 1
    out = capsys.readouterr().out
    assert "All locks cleared" not in out
    assert "Unlocked" not in out
    assert "1 pin(s) are still held" in caplog.text
    assert "(1 lock(s) unlocked before this" in caplog.text
    assert "sudo: a password is required" in caplog.text


def test_the_doctor_fix_is_not_done(location):
    manager = _manager(location)
    assert doctor._sweep_action(manager, _holder(manager, "s2"))() is False
    assert doctor._sweep_action(manager, _holder(manager, "s1"))() is True


def test_where_nothing_can_be_elevated_the_script_answer_is_read(location, caplog):
    """The script ends with status 0 whatever it found; its verdict is what
    says the record is gone."""
    manager = RemoteLockManager(_sh, str(location), hostname="test")
    with caplog.at_level(logging.WARNING):
        assert manager.release_holder(_holder(manager, "s2")) is False
    assert "may not remove it, and nothing here can elevate" in caplog.text
    assert "UNWRITABLE" not in caplog.text
    assert read_persisted_locks(manager)["s2"] == {"locks": ["restore:a"]}


def test_a_removal_that_failed_elevated_says_so(location, caplog):
    """Elevated and still not removed: the script ran and answered."""
    manager = _manager(location, elevated=_sh)
    with caplog.at_level(logging.WARNING):
        assert manager.release_holder(_holder(manager, "s2")) is False
    assert "could not be removed there, elevated either" in caplog.text
    assert "sudo" not in caplog.text
