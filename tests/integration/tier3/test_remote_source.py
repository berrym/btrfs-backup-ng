"""A volume on another host, read and backed up through the installed CLI.

The source of these cells is the remote btrfs host: a subvolume there, with
snapshots taken there. This machine holds nothing of it, which is the point.
A path that exists on both hosts is another subvolume on each, and a command
that resolved the configured path here would list, or snapshot, the wrong
one and report on the other.

So every cell checks the remote host itself, before and after: what `list`
and `status` say is compared with the subvolumes that are there, a refused
command leaves them as they were, and nothing named like the remote path
appears on this machine.

Needs BBNG_TEST_SSH_HOST with NOPASSWD btrfs, the policy the README
documents. Nothing else is elevated on that host, here or by the product.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

import pytest

from .conftest import (
    RAW_REMOTE_SPEC,
    REMOTE_SPEC,
    raw_remote_sh,
    remote_sh,
    requires_local,
    requires_remote,
    sh,
)

pytestmark = [pytest.mark.tier3, requires_remote]

SNAPSHOTS = ["far-20260101-000000", "far-20260102-000000"]


@dataclass
class Far:
    """What was made on the remote host, each thing by name."""

    base: str
    uuid: str
    tmp: Path

    def url(self, name: str) -> str:
        return f"ssh://{REMOTE_SPEC}{self.base}/{name}"

    def config(self, body: str) -> Path:
        path = self.tmp / "config.toml"
        path.write_text(body)
        return path

    def volume(self, name: str, prefix: str = "far-", more: str = "") -> str:
        return (
            f'[[volumes]]\npath = "{self.url(name)}"\n'
            f'snapshot_prefix = "{prefix}"\nssh_sudo = true\n{more}\n'
        )

    def cli(self, config: Path, *args: str):
        exe = os.environ.get("BBNG_TEST_CLI") or shutil.which("btrfs-backup-ng")
        assert exe, "btrfs-backup-ng is not on PATH; set BBNG_TEST_CLI"
        env = {**os.environ, "COLUMNS": "250"}
        done = sh([exe, "-c", str(config), *args], env=env)
        return done.returncode, " ".join((done.stdout + done.stderr).split())

    def there(self) -> list[str]:
        """Everything below the base on the remote host, as it is now."""
        done = remote_sh(f"cd '{self.base}' && find . | sort")
        assert done.returncode == 0, done.stderr
        return done.stdout.split()


#: Subvolumes in the order they are deleted; the directories go with the base.
_SUBVOLUMES = [
    *(f"snaps/vol/{name}" for name in SNAPSHOTS),
    *(f"held/vol/{name}" for name in SNAPSHOTS),
    "held/vol",
    "held",
    "vol",
    "never",
]


def _down(base: str) -> None:
    for name in _SUBVOLUMES:
        remote_sh(f"sudo -n btrfs subvolume delete '{base}/{name}' >/dev/null 2>&1")
    remote_sh(f"rm -rf '{base}'")


@pytest.fixture(scope="module")
def far(tmp_path_factory):
    """A volume with two snapshots, kept three ways, and one never backed up.

    ``snaps/vol`` is a directory the ssh user made, holding the snapshots of
    ``vol``: an absolute snapshot_dir. ``held`` is a subvolume of its own with
    the same snapshots below ``held/vol``, for the uuid the configuration can
    name. ``never`` is a volume without a snapshot directory.
    """
    user = REMOTE_SPEC.split("@")[0] if "@" in REMOTE_SPEC else ""
    home = remote_sh("echo $HOME").stdout.strip()
    assert home.startswith("/"), f"no home for {user!r} on the remote host"
    base = f"{home}/bbng-tier3-source"
    _down(base)
    steps = [
        f"mkdir -p '{base}/snaps/vol'",
        f"sudo -n btrfs subvolume create '{base}/vol'",
        f"sudo -n btrfs subvolume create '{base}/never'",
        f"sudo -n btrfs subvolume create '{base}/held'",
        f"sudo -n btrfs subvolume create '{base}/held/vol'",
    ]
    for name in SNAPSHOTS:
        for where in ("snaps/vol", "held/vol"):
            steps.append(
                f"sudo -n btrfs subvolume snapshot -r '{base}/vol' "
                f"'{base}/{where}/{name}'"
            )
    try:
        for step in steps:
            done = remote_sh(step)
            assert done.returncode == 0, f"{step}: {done.stderr}"
        shown = remote_sh(f"sudo -n btrfs subvolume show '{base}/held'").stdout
        uuid = next(
            line.split()[1]
            for line in shown.splitlines()
            if line.strip().startswith("UUID:")
        )
        yield Far(base=base, uuid=uuid, tmp=tmp_path_factory.mktemp("far"))
    finally:
        _down(base)
        left = remote_sh(f"ls -d '{base}' 2>/dev/null").stdout.strip()
        assert not left, f"left on the remote host: {left}"


def _nothing_of_it_here(far: Far) -> None:
    assert not Path(far.base).exists(), f"{far.base} was made on this machine"
    assert not list(Path.cwd().glob("ssh:*")), "a URL was resolved as a local path"


class TestReading:
    def test_list_shows_the_snapshots_that_are_on_the_host(self, far):
        before = far.there()
        config = far.config(
            far.volume("vol", more=f'snapshot_dir = "{far.base}/snaps"')
        )
        rc, said = far.cli(config, "list")
        assert rc == 0, said
        assert "Source snapshots (2):" in said
        assert all(name in said for name in SNAPSHOTS)
        assert far.there() == before
        _nothing_of_it_here(far)

    def test_the_json_names_them_by_their_path_on_the_host(self, far):
        config = far.config(
            far.volume("vol", more=f'snapshot_dir = "{far.base}/snaps"')
        )
        exe = os.environ.get("BBNG_TEST_CLI") or shutil.which("btrfs-backup-ng")
        done = sh([exe, "-c", str(config), "list", "--json"])
        assert done.returncode == 0, done.stderr
        # The endpoint's probes of the host print above it; the document
        # starts at the line that opens it.
        (volume,) = json.loads(done.stdout[done.stdout.index("[\n") :])
        assert [s["name"] for s in volume["snapshots"]] == SNAPSHOTS
        assert [s["path"] for s in volume["snapshots"]] == [
            f"{far.base}/snaps/vol/{name}" for name in SNAPSHOTS
        ]

    def test_status_counts_them_and_names_the_newest(self, far):
        config = far.config(
            far.volume("vol", more=f'snapshot_dir = "{far.base}/snaps"')
        )
        _rc, said = far.cli(config, "status")
        assert "Source: ok (2 snapshots)" in said
        assert f"Latest: {SNAPSHOTS[-1]}" in said

    def test_a_volume_never_backed_up_has_none_and_is_no_error(self, far):
        before = far.there()
        config = far.config(far.volume("never", prefix="never-"))
        rc, said = far.cli(config, "list")
        assert rc == 0, said
        assert "Source snapshots: (none)" in said
        # The directory its snapshots would be in was not made by looking.
        assert far.there() == before

    def test_a_volume_that_is_not_there_is_an_error_not_an_empty_one(self, far):
        config = far.config(far.volume("absent", prefix="absent-"))
        rc, said = far.cli(config, "list")
        assert rc == 1, said
        assert "is not a btrfs subvolume, or could not be read" in said
        assert "Source snapshots: (none)" not in said
        _nothing_of_it_here(far)

    def test_a_plain_directory_is_not_a_volume(self, far):
        config = far.config(far.volume("snaps", prefix="x-"))
        rc, said = far.cli(config, "list")
        assert rc == 1 and "is not a btrfs subvolume" in said, said

    def test_nothing_is_written_to_the_host_to_look_at_it(self, far):
        """The endpoint's write test puts a file where it is asked to look and
        removes it again: what is left is the directory's modification time."""

        def modified() -> str:
            done = remote_sh(
                f"cd '{far.base}' && stat -c '%n %y' . snaps snaps/vol vol never held"
            )
            assert done.returncode == 0, done.stderr
            return done.stdout

        # The measure itself: a file made and removed is seen by it.
        before = modified()
        made = remote_sh(
            f"touch '{far.base}/snaps/vol/.probe' && rm '{far.base}/snaps/vol/.probe'"
        )
        assert made.returncode == 0 and modified() != before

        before, names = modified(), far.there()
        for name, more in (
            ("vol", f'snapshot_dir = "{far.base}/snaps"'),
            ("vol", f'snapshot_dir = "{far.base}/held"'),
            ("never", ""),
            ("absent", ""),
        ):
            config = far.config(far.volume(name, more=more))
            far.cli(config, "list")
            far.cli(config, "status")
        assert modified() == before
        assert far.there() == names

    def test_an_absolute_snapshot_dir_that_is_not_there_is_not_an_empty_one(self, far):
        """A base that is missing is a filesystem that is not mounted."""
        before = far.there()
        config = far.config(
            far.volume("vol", more=f'snapshot_dir = "{far.base}/not-mounted"')
        )
        rc, said = far.cli(config, "list")
        assert rc == 1, said
        assert "is not a directory there" in said and "not mounted" in said
        assert "Source snapshots: (none)" not in said
        assert far.there() == before

    def test_an_absolute_snapshot_dir_without_this_volume_in_it_has_none(self, far):
        config = far.config(
            far.volume(
                "never", prefix="never-", more=f'snapshot_dir = "{far.base}/snaps"'
            )
        )
        rc, said = far.cli(config, "list")
        assert rc == 0, said
        assert "Source snapshots: (none)" in said


class TestTheSubvolumeTheConfigurationNames:
    def _config(self, far: Far, uuid: str) -> Path:
        return far.config(
            far.volume(
                "vol",
                more=f'snapshot_dir = "{far.base}/held"\n'
                f'snapshot_dir_subvolume = "{uuid}"',
            )
        )

    def test_the_right_one_is_read(self, far):
        rc, said = far.cli(self._config(far, far.uuid), "list")
        assert rc == 0, said
        assert "Source snapshots (2):" in said

    def test_another_one_is_refused(self, far):
        other = "67b2016a-be86-f84b-b9e8-eb3927936ab9"
        rc, said = far.cli(self._config(far, other), "list")
        assert rc == 1, said
        assert "is not the subvolume the configuration names" in said
        assert f"has the UUID {far.uuid}" in said

    def test_a_directory_that_is_no_subvolume_is_refused(self, far):
        config = far.config(
            far.volume(
                "vol",
                more=f'snapshot_dir = "{far.base}/snaps"\n'
                f'snapshot_dir_subvolume = "{far.uuid}"',
            )
        )
        rc, said = far.cli(config, "list")
        assert rc == 1, said
        assert "no subvolume could be read there" in said


class TestValidate:
    def test_it_says_the_volume_was_not_examined(self, far):
        config = far.config(
            far.volume("vol", more=f'snapshot_dir = "{far.base}/snaps"')
            + f'[[volumes.targets]]\npath = "{far.tmp}"\n'
        )
        rc, said = far.cli(config, "config", "validate")
        assert rc == 0, said
        assert "look usable" not in said
        assert "Not examined: 1 volume(s) on another host" in said


# --- backing it up ----------------------------------------------------------

LOCKS = ".btrfs-backup-ng.locks"


@dataclass
class Source:
    """A volume on the remote host that the ssh account owns, and what its
    backups are sent to on this machine."""

    base: str
    tmp: Path

    @property
    def url(self) -> str:
        return f"ssh://{REMOTE_SPEC}{self.base}/vol"

    def config(
        self, *targets: str, snapshot_dir: str = ".snaps", more: str = ""
    ) -> Path:
        path = self.tmp / "config.toml"
        text = (
            f'[[volumes]]\npath = "{self.url}"\nsnapshot_prefix = "far-"\n'
            f'ssh_sudo = true\nsnapshot_dir = "{snapshot_dir}"\n{more}\n'
        )
        for target in targets:
            text += f'[[volumes.targets]]\npath = "{target}"\n'
        path.write_text(text)
        return path

    def cli(self, config: Path, *args: str):
        exe = os.environ.get("BBNG_TEST_CLI") or shutil.which("btrfs-backup-ng")
        assert exe, "btrfs-backup-ng is not on PATH; set BBNG_TEST_CLI"
        env = {**os.environ, "COLUMNS": "250"}
        done = sh([exe, "-c", str(config), *args], env=env)
        return done.returncode, " ".join((done.stdout + done.stderr).split())

    def snapshots(self, where: str = "vol/.snaps") -> list[str]:
        done = remote_sh(f"ls '{self.base}/{where}' 2>/dev/null")
        return sorted(done.stdout.split())

    def records(self, where: str = "vol/.snaps") -> list[str]:
        """Every pin record in the lock store, as ``snapshot kind``."""
        done = remote_sh(
            f"cd '{self.base}/{where}/{LOCKS}' 2>/dev/null && "
            "find . -mindepth 3 -type f | sort"
        )
        found = []
        for line in done.stdout.split():
            _dot, lock, kind, record = line.split("/")
            name = lock[len("snap-") :].rsplit("-", 1)[0]
            parent = "parent " if record.startswith("p_") else ""
            found.append(f"{name} {parent}{kind}")
        return found

    def write(self, name: str, text: str) -> None:
        done = remote_sh(f"printf %s '{text}' > '{self.base}/vol/{name}'")
        assert done.returncode == 0, done.stderr

    def sending(self) -> list[str]:
        """The btrfs sends of this volume running on the host."""
        done = remote_sh(f"pgrep -af 'btrfs send.*{self.base}/' | grep -v pgrep")
        return done.stdout.splitlines()


def _source_down(base: str) -> None:
    # By path, deepest first, as the rig's own teardown: nothing is decided
    # from a listing of the filesystem.
    remote_sh(
        f"for d in $(find '{base}' -maxdepth 4 -type d 2>/dev/null | tac); do "
        f'sudo -n btrfs subvolume delete "$d" >/dev/null 2>&1 || true; done; '
        f"rm -rf '{base}'"
    )


@pytest.fixture
def source(tmp_path):
    """``vol``, a subvolume the ssh account made and owns, with a file in
    it. btrfs alone is elevated on the host, as the README's rule has it."""
    home = remote_sh("echo $HOME").stdout.strip()
    assert home.startswith("/"), "no home on the remote host"
    base = f"{home}/bbng-tier3-backup"
    _source_down(base)
    try:
        for step in (
            f"mkdir -p '{base}'",
            f"btrfs subvolume create '{base}/vol'",
            f"printf one > '{base}/vol/file'",
        ):
            done = remote_sh(step)
            assert done.returncode == 0, f"{step}: {done.stderr}"
        yield Source(base=base, tmp=tmp_path)
    finally:
        _source_down(base)
        left = remote_sh(f"ls -d '{base}' 2>/dev/null").stdout.strip()
        assert not left, f"left on the remote host: {left}"


def _streams(raw: Path) -> list[str]:
    return sorted(p.name for p in raw.glob("far-*.btrfs"))


class TestBackingItUp:
    def test_run_snapshots_it_there_and_sends_it_here(self, source):
        raw = source.tmp / "raw"
        raw.mkdir()
        config = source.config(f"raw://{raw}")
        rc, said = source.cli(config, "run")
        assert rc == 0, said
        (first,) = source.snapshots()
        assert _streams(raw) == [f"{first}.btrfs"]
        source.write("file", "two")
        rc, said = source.cli(config, "run")
        assert rc == 0, said
        assert len(source.snapshots()) == 2
        assert _streams(raw) == [f"{name}.btrfs" for name in source.snapshots()]
        # The second went as an increment on the first.
        sizes = [(raw / name).stat().st_size for name in _streams(raw)]
        assert "parent" in said and all(size > 0 for size in sizes)
        # Every pin was released by the run that completed the transfer.
        assert source.records() == []
        assert not Path(source.base).exists(), "the volume was resolved here"

    @requires_local
    def test_a_local_btrfs_target_receives_what_the_volume_holds(self, source):
        from .conftest import loop_fs_down, loop_fs_up

        mount = loop_fs_up("far")
        try:
            target = mount / "backup"
            target.mkdir()
            config = source.config(str(target))
            rc, said = source.cli(config, "run")
            assert rc == 0, said
            source.write("file", "two")
            rc, said = source.cli(config, "run")
            assert rc == 0, said
            first, second = source.snapshots()
            assert (target / first / "file").read_text() == "one"
            assert (target / second / "file").read_text() == "two"
            assert source.records() == []
        finally:
            loop_fs_down("far")

    def test_snapshot_transfer_and_prune_each_work_on_it(self, source):
        raw = source.tmp / "raw"
        raw.mkdir()
        keep_none = (
            '[volumes.retention]\nmin = "1s"\nhourly = 0\ndaily = 0\n'
            "weekly = 0\nmonthly = 0\nyearly = 0\n"
        )
        config = source.config(f"raw://{raw}", more=keep_none)
        for _ in range(2):
            rc, said = source.cli(config, "snapshot")
            assert rc == 0, said
            time.sleep(1.1)
        taken = source.snapshots()
        assert len(taken) == 2 and _streams(raw) == []
        rc, said = source.cli(config, "transfer")
        assert rc == 0, said
        assert _streams(raw) == [f"{name}.btrfs" for name in taken]
        time.sleep(2)
        rc, said = source.cli(config, "prune", "--force", "--yes")
        assert rc == 0, said
        # The newest is what the next increment is sent on; the rest went.
        assert source.snapshots() == [taken[-1]]

    def test_two_at_once_take_two_snapshots_under_two_names(self, source):
        """The name is made free under the store's lock, on the host."""
        config = source.config()
        exe = os.environ.get("BBNG_TEST_CLI") or shutil.which("btrfs-backup-ng")
        running = [
            subprocess.Popen(
                [exe, "-c", str(config), "snapshot"],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            for _ in range(3)
        ]
        said = [process.communicate(timeout=300)[0] for process in running]
        assert [process.returncode for process in running] == [0, 0, 0], said
        assert len(source.snapshots()) == 3
        assert source.records() == []


class TestATransferThatFailed:
    """The target is made immutable, which stops root as well."""

    @pytest.fixture
    def raw(self, source):
        from .conftest import RIG_ROOT

        raw = RIG_ROOT / "far-raw"
        shutil.rmtree(raw, ignore_errors=True)
        raw.mkdir(parents=True)
        yield raw
        sh(["chattr", "-i", str(raw)])
        shutil.rmtree(raw, ignore_errors=True)

    def _fail_one(self, source, raw) -> tuple[Path, str, str]:
        config = source.config(f"raw://{raw}")
        rc, said = source.cli(config, "run")
        assert rc == 0, said
        (first,) = source.snapshots()
        done = sh(["chattr", "+i", str(raw)])
        if done.returncode != 0:
            pytest.skip(f"no immutable flag on {raw}: {done.stderr.strip()}")
        time.sleep(1.1)
        rc, said = source.cli(config, "run")
        assert rc != 0, said
        second = source.snapshots()[-1]
        assert _streams(raw) == [f"{first}.btrfs"]
        return config, first, second

    def test_its_snapshot_stays_pinned_after_the_run_has_ended(self, source, raw):
        _config, first, second = self._fail_one(source, raw)
        assert source.records() == [f"{first} parent owed", f"{second} owed"]

    def test_prune_keeps_what_is_owed(self, source, raw):
        _config, first, second = self._fail_one(source, raw)
        keep_none = (
            '[volumes.retention]\nmin = "1s"\nhourly = 0\ndaily = 0\n'
            "weekly = 0\nmonthly = 0\nyearly = 0\n"
        )
        # A third, owed to nothing, so that there is something to prune.
        rc, said = source.cli(source.config(more=keep_none), "snapshot")
        assert rc == 0, said
        time.sleep(2)
        third = source.snapshots()[-1]
        source.cli(source.config(more=keep_none), "prune", "--force", "--yes")
        left = source.snapshots()
        assert first in left and second in left, left
        assert left in ([first, second], [first, second, third])

    def test_the_next_run_sends_it_and_owes_nothing(self, source, raw):
        config, first, second = self._fail_one(source, raw)
        sh(["chattr", "-i", str(raw)], check=True)
        time.sleep(1.1)
        rc, said = source.cli(config, "run")
        assert rc == 0, said
        assert _streams(raw) == [f"{name}.btrfs" for name in source.snapshots()]
        assert len(_streams(raw)) == 3
        assert source.records() == []

    def test_a_pin_on_a_snapshot_the_target_holds_is_released_by_the_next_run(
        self, source, raw
    ):
        """A run that delivered a snapshot and died before it released the
        pin leaves one no transfer will ever release: the snapshot is at the
        target and is not sent again. The next run finds it there."""
        config, first, second = self._fail_one(source, raw)
        store = f"{source.base}/vol/.snaps/{LOCKS}"
        planted = remote_sh(
            f"cd '{store}' && from=$(ls -d snap-{second}-*.lock) && "
            f"to=$(ls -d snap-{first}-*.lock) && "
            "record=$(ls $from/owed | grep -v '^p_') && "
            f"sed 's/snap-{second}/snap-{first}/' $from/owed/$record "
            "> $to/owed/$record"
        )
        assert planted.returncode == 0, planted.stderr
        assert sorted(source.records()) == [
            f"{first} owed",
            f"{first} parent owed",
            f"{second} owed",
        ]
        sh(["chattr", "-i", str(raw)], check=True)
        # `transfer` takes no snapshot: what it sends is the one that failed.
        rc, said = source.cli(config, "transfer")
        assert rc == 0, said
        assert _streams(raw) == [f"{first}.btrfs", f"{second}.btrfs"]
        assert source.records() == []

    def test_doctor_shows_it_and_removes_one_owed_to_a_target_that_is_gone(
        self, source, raw
    ):
        config, first, second = self._fail_one(source, raw)
        rc, said = source.cli(config, "doctor")
        assert f"Pin owed on {second}" in said
        assert f"Parent pin owed on {first}" in said
        assert "which is not a target of" not in said
        other = source.tmp / "other"
        other.mkdir()
        renamed = source.config(f"raw://{other}")
        rc, said = source.cli(renamed, "doctor")
        assert said.count("which is not a target of") == 2, said
        assert len(source.records()) == 2
        source.cli(renamed, "doctor", "--fix")
        assert source.records() == []


class TestASnapshotDirectoryThatIsRoots:
    """Made with btrfs, the one thing elevated on the host: a subvolume
    created under sudo is root's."""

    def _roots(self, source, *names: str) -> None:
        for name in names:
            done = remote_sh(f"sudo -n btrfs subvolume create '{source.base}/{name}'")
            assert done.returncode == 0, done.stderr

    def test_a_directory_it_may_not_make_is_named_and_nothing_made(self, source):
        self._roots(source, "rs")
        config = source.config(snapshot_dir=f"{source.base}/rs")
        rc, said = source.cli(config, "run")
        assert rc != 0, said
        path = f"{source.base}/rs/vol"
        assert f"may not create it below {source.base}/rs" in said
        assert f"mkdir -p {path}; chown" in said and f"chmod 700 {path}" in said
        assert source.snapshots("rs") == []

    def test_a_store_it_may_not_write_stops_it_before_the_snapshot(self, source):
        self._roots(source, "rs", "rs/vol")
        config = source.config(snapshot_dir=f"{source.base}/rs")
        rc, said = source.cli(config, "run")
        assert rc != 0, said
        store = f"{source.base}/rs/vol/{LOCKS}"
        assert "No snapshot of" in said and f"mkdir {store}" in said
        assert "a snapshot that could not be pinned is not taken" in said
        assert source.snapshots("rs/vol") == []
        rc, said = source.cli(config, "doctor")
        assert "would be refused before its snapshot is taken" in said

    def test_with_the_lock_directory_given_to_the_account_it_runs(self, source):
        """What the refusal asks an administrator for. Made here as a
        subvolume the account owns, since btrfs is what can be elevated:
        the store needs a directory that is the account's, of any kind."""
        self._roots(source, "rs", "rs/vol")
        store = f"{source.base}/rs/vol/{LOCKS}"
        for step in (
            f"btrfs subvolume create '{source.base}/seed'",
            f"chmod 700 '{source.base}/seed'",
            f"sudo -n btrfs subvolume snapshot '{source.base}/seed' '{store}'",
        ):
            done = remote_sh(step)
            assert done.returncode == 0, f"{step}: {done.stderr}"
        raw = source.tmp / "raw"
        raw.mkdir()
        config = source.config(f"raw://{raw}", snapshot_dir=f"{source.base}/rs")
        rc, said = source.cli(config, "run")
        assert rc == 0, said
        (taken,) = [n for n in source.snapshots("rs/vol") if n.startswith("far-")]
        assert _streams(raw) == [f"{taken}.btrfs"]
        rc, said = source.cli(config, "doctor")
        assert "would be refused" not in said


class TestARunThatIsInterrupted:
    """The send runs on the host, started over ssh from here. A run that is
    told to stop must not leave it running there."""

    @pytest.mark.parametrize("signal_name", ["SIGTERM", "SIGHUP"])
    @pytest.mark.parametrize("kind", ["raw", "raw+ssh"])
    def test_no_send_is_left_on_the_host(self, source, kind, signal_name):
        import signal

        if kind == "raw+ssh":
            if not RAW_REMOTE_SPEC:
                pytest.skip("BBNG_TEST_RAW_SSH_HOST is not set")
            home = raw_remote_sh('printf %s "$HOME"').stdout.strip()
            assert home.startswith("/")
            there = f"{home}/bbng-tier3-far-raw"
            raw_remote_sh(f"rm -rf '{there}'; mkdir -p '{there}'")
            target = f"raw+ssh://{RAW_REMOTE_SPEC}{there}"
        else:
            local = source.tmp / "raw"
            local.mkdir()
            target = f"raw://{local}"
        try:
            done = remote_sh(
                f"head -c 400000000 /dev/urandom > '{source.base}/vol/big'", 600
            )
            assert done.returncode == 0, done.stderr
            config = source.config(target)
            exe = os.environ.get("BBNG_TEST_CLI") or shutil.which("btrfs-backup-ng")
            run = subprocess.Popen(
                [exe, "-c", str(config), "run"],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            deadline = time.monotonic() + 120
            while not source.sending():
                assert run.poll() is None, run.communicate()[0]
                assert time.monotonic() < deadline, "the send never started"
                time.sleep(0.3)
            run.send_signal(getattr(signal, signal_name))
            said = run.communicate(timeout=120)[0]
            assert run.returncode != 0, said
            deadline = time.monotonic() + 15
            while source.sending() and time.monotonic() < deadline:
                time.sleep(0.5)
            assert source.sending() == [], "a send was left running on the host"
            # The snapshot it was sending is still owed to the target.
            (taken,) = source.snapshots()
            assert source.records() == [f"{taken} owed"]
            if kind == "raw+ssh":
                # Command lines, not pids: the shell asking is itself one
                # that names the path, and is told apart by its `grep`.
                left = raw_remote_sh(
                    f"ps -axo pid=,command= | grep -F '{there}' | grep -v grep"
                ).stdout
                assert left.strip() == "", left
                listed = raw_remote_sh(f"ls -A '{there}'").stdout.split()
                assert not [n for n in listed if n.endswith(".btrfs")], listed
            else:
                assert _streams(local) == []
        finally:
            if kind == "raw+ssh":
                raw_remote_sh(f"rm -rf '{there}'")


@dataclass
class Relay:
    """A target on the remote host for a volume on the remote host: two
    connections from this machine, and a stream that goes from one into the
    other through it."""

    source: Source
    there: str

    @property
    def url(self) -> str:
        return f"ssh://{REMOTE_SPEC}{self.there}"

    def config(self, more: str = "") -> Path:
        path = self.source.tmp / "relay.toml"
        path.write_text(
            f'[[volumes]]\npath = "{self.source.url}"\nsnapshot_prefix = "far-"\n'
            'ssh_sudo = true\nsnapshot_dir = ".snaps"\n\n'
            f'[[volumes.targets]]\npath = "{self.url}"\nssh_sudo = true\n{more}\n'
        )
        return path

    def received(self) -> list[str]:
        return sorted(remote_sh(f"ls '{self.there}'").stdout.split())

    def running(self, what: str) -> list[str]:
        """The btrfs sends or receives of this rig running on the host."""
        done = remote_sh(
            f"ps -eo pid=,command= | grep -F 'btrfs {what}' | "
            f"grep -F '{self.source.base}/' | grep -v grep"
        )
        return done.stdout.splitlines()

    def same(self, snapshot: str, name: str) -> bool:
        done = remote_sh(
            f"cmp '{self.source.base}/vol/.snaps/{snapshot}/{name}' "
            f"'{self.there}/{snapshot}/{name}'"
        )
        return done.returncode == 0

    def start(self, config: Path) -> subprocess.Popen:
        exe = os.environ.get("BBNG_TEST_CLI") or shutil.which("btrfs-backup-ng")
        return subprocess.Popen(
            [exe, "-c", str(config), "run"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env={**os.environ, "COLUMNS": "250"},
        )

    def in_flight(self, run: subprocess.Popen, before: int) -> str:
        """Wait until the host is receiving, and say what."""
        deadline = time.monotonic() + 120
        while len(self.received()) <= before or not self.running("receive"):
            assert run.poll() is None, run.communicate()[0]
            assert time.monotonic() < deadline, "the receive never started"
            time.sleep(0.3)
        return self.received()[-1]

    def big(self, name: str = "big") -> None:
        done = remote_sh(
            f"head -c 400000000 /dev/urandom > '{self.source.base}/vol/{name}'", 600
        )
        assert done.returncode == 0, done.stderr


@pytest.fixture
def relay(source):
    there = f"{source.base}/relay"
    done = remote_sh(f"mkdir '{there}'")
    assert done.returncode == 0, done.stderr
    return Relay(source=source, there=there)


class TestFromThatHostToAnother:
    """``ssh://`` to ``ssh://``. The stream is sent on one connection and
    received on another, and this machine passes it between them."""

    def test_a_full_and_then_an_incremental_arrive_as_they_were_sent(self, relay):
        source, config = relay.source, relay.config()
        rc, said = source.cli(config, "run")
        assert rc == 0, said
        (first,) = source.snapshots()
        assert relay.received() == [first]
        assert relay.same(first, "file")
        source.write("file", "two")
        rc, said = source.cli(config, "run")
        assert rc == 0, said
        first, second = source.snapshots()
        assert relay.received() == [first, second]
        assert relay.same(second, "file")
        shown = remote_sh(
            f"sudo -n btrfs subvolume show '{relay.there}/{second}'"
        ).stdout
        parent = [ln for ln in shown.splitlines() if "Parent UUID" in ln][0]
        assert parent.split()[-1] != "-", "the second was not sent as an increment"
        assert source.records() == []
        # Nothing of the stream was kept on this machine.
        assert sorted(p.name for p in source.tmp.iterdir()) == ["relay.toml"]

    def test_compressed_on_one_host_and_decompressed_on_the_other(self, relay):
        source = relay.source
        done = remote_sh(
            f"head -c 30000000 /dev/zero > '{source.base}/vol/zeros'; "
            f"head -c 3000000 /dev/urandom > '{source.base}/vol/noise'"
        )
        assert done.returncode == 0, done.stderr
        rc, said = source.cli(relay.config('compress = "zstd"'), "--debug", "run")
        assert rc == 0, said
        (first,) = source.snapshots()
        assert relay.received() == [first]
        assert relay.same(first, "zeros") and relay.same(first, "noise")
        # Compressed where it is sent, and not by this machine.
        assert "zstd -c" in said.split("Remote btrfs send over ssh:", 1)[1][:1500]
        assert "Compressing the transfer with" not in said

    def test_a_target_on_this_machine_is_served_beside_it(self, relay):
        source = relay.source
        raw = source.tmp / "raw"
        raw.mkdir()
        beside = f'\n[[volumes.targets]]\npath = "raw://{raw}"\n'
        rc, said = source.cli(relay.config(beside), "run")
        assert rc == 0, said
        (taken,) = source.snapshots()
        assert relay.received() == [taken]
        assert _streams(raw) == [f"{taken}.btrfs"]

    def test_doctor_finds_nothing_that_would_refuse_it(self, relay):
        rc, said = relay.source.cli(relay.config(), "doctor")
        assert "asks for one" not in said and "could not be examined" not in said
        assert f"Volume path valid: {relay.source.url}" in said, said
        # Asked of both hosts, and neither connection left open.
        left = sh(["pgrep", "-f", f"ssh .*{REMOTE_SPEC}"]).stdout.split()
        assert left == [], left

    def test_legacy_mode_does_the_same_backup(self, relay):
        source = relay.source
        exe = os.environ.get("BBNG_TEST_CLI") or shutil.which("btrfs-backup-ng")
        refused = sh([exe, source.url, relay.url, "--ssh-sudo"])
        assert refused.returncode != 0
        assert "--snapshot-prefix" in " ".join(
            (refused.stdout + refused.stderr).split()
        )
        # Refused before anything was made on the host.
        assert source.snapshots("vol/.snapshots") == [] and relay.received() == []
        assert remote_sh(f"ls -A '{source.base}/vol'").stdout.split() == ["file"]
        done = sh([exe, source.url, relay.url, "--ssh-sudo", "-p", "leg-"])
        assert done.returncode == 0, done.stdout + done.stderr
        (taken,) = source.snapshots("vol/.snapshots")
        assert taken.startswith("leg-")
        assert relay.received() == [taken]

    def test_a_receive_that_fails_is_named_as_the_end_that_failed(self, relay):
        """The half-received subvolume is deleted under the receive. The send
        then ends too, because nothing reads it: that is not the failure."""
        source, config = relay.source, relay.config()
        relay.big()
        run = relay.start(config)
        try:
            taken = relay.in_flight(run, 0)
            done = remote_sh(f"sudo -n btrfs subvolume delete '{relay.there}/{taken}'")
            assert done.returncode == 0, done.stderr
            said = " ".join(run.communicate(timeout=600)[0].split())
        finally:
            if run.poll() is None:
                run.kill()
        host = REMOTE_SPEC.rsplit("@", 1)[-1]
        assert f"the btrfs receive on {host} failed" in said, said
        assert "the btrfs send on" not in said, said
        # The transfer is tried again, and this time it arrives.
        assert run.returncode == 0, said
        assert relay.received() == [taken] and relay.same(taken, "big")
        assert source.records() == []

    def test_a_send_whose_connection_is_lost_is_named_as_the_end_that_failed(
        self, relay
    ):
        source, config = relay.source, relay.config()
        relay.big()
        run = relay.start(config)
        try:
            taken = relay.in_flight(run, 0)
            hop = sh(["pgrep", "-f", f"ssh .*btrfs send .*{source.base}/vol"])
            pids = hop.stdout.split()
            assert pids, "the connection the send runs on was not found"
            sh(["kill", pids[0]])
            said = " ".join(run.communicate(timeout=600)[0].split())
        finally:
            if run.poll() is None:
                run.kill()
        host = REMOTE_SPEC.rsplit("@", 1)[-1]
        assert f"the btrfs send on {host} failed" in said, said
        assert "the btrfs receive on" not in said, said
        assert run.returncode == 0, said
        assert relay.received() == [taken] and relay.same(taken, "big")

    @pytest.mark.parametrize("signal_name", ["SIGTERM", "SIGHUP"])
    def test_a_run_that_is_stopped_leaves_neither_end_running(self, relay, signal_name):
        import signal

        source, config = relay.source, relay.config()
        relay.big()
        run = relay.start(config)
        try:
            taken = relay.in_flight(run, 0)
            assert relay.running("send"), "no send was running on the host"
            run.send_signal(getattr(signal, signal_name))
            said = run.communicate(timeout=120)[0]
        finally:
            if run.poll() is None:
                run.kill()
        assert run.returncode != 0, said
        deadline = time.monotonic() + 20
        while (
            relay.running("send") or relay.running("receive")
        ) and time.monotonic() < deadline:
            time.sleep(0.5)
        assert relay.running("send") == [], "a send was left running"
        assert relay.running("receive") == [], "a receive was left running"
        # What was half received is gone, and the snapshot is still owed.
        assert relay.received() == [], said
        assert source.snapshots() == [taken]
        assert source.records() == [f"{taken} owed"]
        left = sh(["pgrep", "-f", f"ssh .*{source.base}/"]).stdout.split()
        assert left == [], "a connection was left open on this machine"
        # The next run sends it.
        rc, said = source.cli(config, "run")
        assert rc == 0, said
        assert taken in relay.received() and relay.same(taken, "big")
        assert source.records() == []
