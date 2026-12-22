"""A lock store the account cannot write, on a host whose sudo does not allow
a shell, is reported as that -- at once, and not as contention.

The store tries unprivileged first and, where the lock directory could not be
created or written, runs the same script through ``sudo -n sh -c``. A sudo
rule for btrfs alone -- the rule this project's own recipe grants -- refuses
that, so the script never starts and prints no verdict. The shared acquire
read the missing verdict as a lost race, ran until its budget was spent, and
then reported "extreme contention on the lock directory": ten seconds per
pin, and an operator sent after a process that does not exist.
"""

import os
import shlex
import subprocess
import time

import pytest

from btrfs_backup_ng.sshutil import lock as lock_module
from btrfs_backup_ng.sshutil.lock import (
    LOCK_DIR_NAME,
    SHARED_ACQUIRE_BUDGET,
    LocalLockManager,
    RemoteLockManager,
    RemoteLockUnavailable,
)

REFUSAL = "sudo: a password is required\n"


def _sh_run(script):
    p = subprocess.run(["sh", "-c", script], capture_output=True, text=True)
    return p.returncode, p.stdout, p.stderr


def _refusing(calls):
    def run_elevated(script):
        calls["elevated"] += 1
        return 1, "", REFUSAL

    return run_elevated


def _unwritable(calls):
    def run(script):
        calls["plain"] += 1
        return 0, "NOLOCKDIR\n", ""

    return run


def _says_what_is_wrong(message, root, said="sudo: a password is required"):
    assert f"({said})" in message
    assert "sudo -n sh" in message
    assert repr(root) in message
    assert f"chown -R ACCOUNT {shlex.quote(root)}" in message
    assert "contention" not in message
    assert "attempts" not in message
    assert not message.endswith(".")


def test_a_pin_is_refused_after_two_rounds_and_says_sudo_refused():
    calls = {"plain": 0, "elevated": 0}
    m = RemoteLockManager(
        _unwritable(calls), "/srv/snaps", hostname="h", run_elevated=_refusing(calls)
    )
    started = time.monotonic()
    with pytest.raises(RemoteLockUnavailable) as info:
        m.acquire_shared("snap-s", "target-1", "transfer")
    assert time.monotonic() - started < SHARED_ACQUIRE_BUDGET / 5
    assert calls == {"plain": 2, "elevated": 2}
    _says_what_is_wrong(str(info.value), f"/srv/snaps/{LOCK_DIR_NAME}")
    assert "'snap-s'" in str(info.value)


def test_one_elevated_attempt_that_did_not_run_is_tried_again():
    """Once can be the connection; the store's answer on the next round
    stands."""
    calls = {"plain": 0, "elevated": 0}
    answers = iter([(255, "", "ssh: connection reset\n"), (0, "ACQUIRED\n", "")])

    def run_elevated(script):
        calls["elevated"] += 1
        return next(answers)

    m = RemoteLockManager(
        _unwritable(calls), "/srv/snaps", hostname="h", run_elevated=run_elevated
    )
    assert m.acquire_shared("snap-s", "target-1", "transfer") == "acquired"
    assert calls == {"plain": 2, "elevated": 2}


def test_a_lost_race_between_two_refusals_starts_the_count_again():
    """Twice in a row, as for a store that answers NOLOCKDIR: a round the
    elevated script ran and lost is not a refusal."""
    calls = {"plain": 0, "elevated": 0}
    answers = iter(
        [(1, "", REFUSAL), (0, "FAILED\n", ""), (1, "", REFUSAL), (0, "ACQUIRED\n", "")]
    )

    def run_elevated(script):
        calls["elevated"] += 1
        return next(answers)

    m = RemoteLockManager(
        _unwritable(calls), "/srv/snaps", hostname="h", run_elevated=run_elevated
    )
    assert m.acquire_shared("snap-s", "target-1", "transfer") == "acquired"
    assert calls["elevated"] == 4


def test_the_exclusive_lock_says_the_same():
    calls = {"plain": 0, "elevated": 0}
    m = RemoteLockManager(
        _unwritable(calls), "/srv/snaps", hostname="h", run_elevated=_refusing(calls)
    )
    with pytest.raises(RemoteLockUnavailable) as info:
        m.acquire_once("target", "receive")
    assert calls == {"plain": 1, "elevated": 1}
    _says_what_is_wrong(str(info.value), f"/srv/snaps/{LOCK_DIR_NAME}")


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write any directory")
def test_the_real_script_in_a_directory_the_account_cannot_write(tmp_path):
    """The store's own scripts, run by sh against a directory this account
    cannot write, with the elevation refused as a btrfs-only sudo refuses
    it."""
    target = tmp_path / "snaps"
    target.mkdir()
    target.chmod(0o555)
    calls = {"elevated": 0}
    try:
        m = RemoteLockManager(
            _sh_run, str(target), hostname="h", run_elevated=_refusing(calls)
        )
        started = time.monotonic()
        with pytest.raises(RemoteLockUnavailable) as shared:
            m.acquire_shared("snap-s", "target-1", "transfer")
        assert time.monotonic() - started < SHARED_ACQUIRE_BUDGET / 5
        with pytest.raises(RemoteLockUnavailable) as exclusive:
            m.acquire_once("target", "receive")
    finally:
        target.chmod(0o755)
    for info in (shared, exclusive):
        _says_what_is_wrong(str(info.value), f"{target}/{LOCK_DIR_NAME}")
    assert calls["elevated"] == 3
    assert list(target.iterdir()) == []


def test_a_lock_directory_made_for_the_account_needs_no_elevation(tmp_path):
    """The way out the message names: the directory exists and is the
    account's own, inside a directory it cannot write. Nothing is elevated,
    and a released pin leaves nothing behind."""
    target = tmp_path / "snaps"
    target.mkdir()
    store = target / LOCK_DIR_NAME
    store.mkdir(mode=0o700)
    target.chmod(0o555)
    calls = {"elevated": 0}
    try:
        m = RemoteLockManager(
            _sh_run, str(target), hostname="h", run_elevated=_refusing(calls)
        )
        assert m.acquire_shared("snap-s", "target-1", "transfer") == "acquired"
        assert [h.lock_id for h in m.live_locks()["snap-s"]] == ["target-1"]
        m.release_shared("snap-s", "target-1")
        assert m.acquire_once("target", "receive").startswith("acquired")
        m.release("target")
        assert m.live_locks() == {}
    finally:
        target.chmod(0o755)
    assert calls["elevated"] == 0
    assert list(store.iterdir()) == []


def test_a_connection_that_broke_twice_is_not_called_a_sudo_rule(monkeypatch):
    """ssh's own failure is 255 and says nothing about sudo: it is retried
    for the budget as before, and the report does not name a sudo rule or
    tell anyone to make a directory."""
    monkeypatch.setattr(lock_module, "SHARED_ACQUIRE_BUDGET", 0.2)
    calls = {"plain": 0, "elevated": 0}

    def run_elevated(script):
        calls["elevated"] += 1
        return 255, "", "ssh: connection reset\n"

    m = RemoteLockManager(
        _unwritable(calls), "/srv/snaps", hostname="h", run_elevated=run_elevated
    )
    with pytest.raises(RemoteLockUnavailable) as info:
        m.acquire_shared("snap-s", "target-1", "transfer")
    assert calls["elevated"] > 2
    assert "ssh: connection reset" in str(info.value)
    assert "sudo" not in str(info.value)
    assert "chown" not in str(info.value)
    with pytest.raises(RemoteLockUnavailable) as info:
        m.acquire_once("target", "receive")
    assert "sudo" not in str(info.value)


def test_a_runner_that_elevates_by_itself_and_is_refused(monkeypatch):
    """raw+ssh under ssh_sudo sends every script through sudo, the first
    attempt included, so the refusal arrives with no verdict at all and
    nothing for the manager to retry elevated. Sudo's prefix says who
    answered."""
    calls = {"plain": 0, "elevated": 0}

    def run(script):
        calls["plain"] += 1
        return 1, "", "Warning: Permanently added 'h' to known hosts.\n" + REFUSAL

    m = RemoteLockManager(run, "/srv/raw", hostname="h", run_elevated=_refusing(calls))
    started = time.monotonic()
    with pytest.raises(RemoteLockUnavailable) as info:
        m.acquire_shared("snap-s", "target-1", "transfer")
    assert time.monotonic() - started < SHARED_ACQUIRE_BUDGET / 5
    assert calls == {"plain": 2, "elevated": 0}
    _says_what_is_wrong(str(info.value), f"/srv/raw/{LOCK_DIR_NAME}")
    with pytest.raises(RemoteLockUnavailable) as info:
        m.acquire_once("target", "receive")
    _says_what_is_wrong(str(info.value), f"/srv/raw/{LOCK_DIR_NAME}")


def test_a_shell_that_failed_without_sudo_is_not_called_a_refusal(monkeypatch):
    """Status 1 and no verdict from a script the manager did not elevate, with
    nothing from sudo on stderr, is the remote shell's own failure."""
    monkeypatch.setattr(lock_module, "SHARED_ACQUIRE_BUDGET", 0.2)

    def run(script):
        return 1, "", "0: Event not found.\n"

    m = RemoteLockManager(run, "/srv/snaps", hostname="h")
    with pytest.raises(RemoteLockUnavailable) as info:
        m.acquire_shared("snap-s", "target-1", "transfer")
    assert "Event not found" in str(info.value)
    assert "sudo" not in str(info.value)


def test_refused_then_unwritable_is_the_store_after_two_rounds():
    """The two answers that mean an unwritable store count together, and the
    last round's answer is the one reported."""
    calls = {"plain": 0, "elevated": 0}
    answers = iter([(1, "", REFUSAL), (0, "NOLOCKDIR\n", "")])

    def run_elevated(script):
        calls["elevated"] += 1
        return next(answers)

    m = RemoteLockManager(
        _unwritable(calls), "/srv/snaps", hostname="h", run_elevated=run_elevated
    )
    with pytest.raises(RemoteLockUnavailable) as info:
        m.acquire_shared("snap-s", "target-1", "transfer")
    assert calls == {"plain": 2, "elevated": 2}
    assert "could not be created or written to" in str(info.value)


def test_a_path_the_shell_would_split_is_quoted_in_what_to_run():
    calls = {"plain": 0, "elevated": 0}
    m = RemoteLockManager(
        _unwritable(calls), "/srv/my snaps", hostname="h", run_elevated=_refusing(calls)
    )
    with pytest.raises(RemoteLockUnavailable) as info:
        m.acquire_once("target", "receive")
    _says_what_is_wrong(str(info.value), f"/srv/my snaps/{LOCK_DIR_NAME}")
    assert f"mkdir '/srv/my snaps/{LOCK_DIR_NAME}'" in str(info.value)


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write any directory")
def test_the_local_store_where_there_is_no_sudo_to_ask(tmp_path):
    """A location on this machine goes through descriptors, not the shell,
    and its elevation answers 127 with the reason when sudo is not there."""
    target = tmp_path / "snaps"
    target.mkdir()
    target.chmod(0o555)
    try:
        m = LocalLockManager(
            _sh_run,
            str(target),
            hostname="h",
            run_elevated=lambda script: (127, "", "sudo is not installed"),
        )
        with pytest.raises(RemoteLockUnavailable) as shared:
            m.acquire_shared("snap-s", "target-1", "transfer")
        with pytest.raises(RemoteLockUnavailable) as exclusive:
            m.acquire_once("target", "receive")
    finally:
        target.chmod(0o755)
    for info in (shared, exclusive):
        _says_what_is_wrong(
            str(info.value), f"{target}/{LOCK_DIR_NAME}", "sudo is not installed"
        )


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write any directory")
def test_a_directory_root_left_inside_the_store_is_covered_by_what_to_run(tmp_path):
    """The store is the account's, one lock directory in it is not: the
    refusal is the same, and what it says to run reaches below the store."""
    target = tmp_path / "snaps"
    store = target / LOCK_DIR_NAME
    store.mkdir(parents=True, mode=0o700)
    calls = {"elevated": 0}
    m = RemoteLockManager(
        _sh_run, str(target), hostname="h", run_elevated=_refusing(calls)
    )
    assert m.acquire_shared("snap-s", "other", "transfer") == "acquired"
    holders = next(store.glob("*.lock")) / "holders"
    holders.chmod(0o555)
    try:
        with pytest.raises(RemoteLockUnavailable) as info:
            m.acquire_shared("snap-s", "target-1", "transfer")
    finally:
        holders.chmod(0o755)
        m.release_shared("snap-s", "other")
    assert calls["elevated"] == 2
    assert "or a directory in it" in str(info.value)
    _says_what_is_wrong(str(info.value), str(store))


def test_a_verdict_stands_whatever_the_status():
    """A script that printed its verdict ran; the status of what carried it
    does not turn the answer into a refusal."""
    calls = {"plain": 0, "elevated": 0}

    def run_elevated(script):
        calls["elevated"] += 1
        return 1, "NOLOCKDIR\n", REFUSAL

    m = RemoteLockManager(
        _unwritable(calls), "/srv/snaps", hostname="h", run_elevated=run_elevated
    )
    with pytest.raises(RemoteLockUnavailable) as info:
        m.acquire_shared("snap-s", "target-1", "transfer")
    assert "could not be created or written to" in str(info.value)
    assert "sudo -n sh" not in str(info.value)
