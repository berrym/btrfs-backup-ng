"""A volume on another host, read through the installed CLI.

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
from dataclasses import dataclass
from pathlib import Path

import pytest

from .conftest import REMOTE_SPEC, remote_sh, requires_remote, sh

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


class TestWhatWorksOnThisMachineOnly:
    @pytest.mark.parametrize("command", ["snapshot", "transfer", "prune"])
    def test_it_is_refused_and_the_host_is_as_it_was(self, far, command):
        before = far.there()
        config = far.config(
            far.volume("vol", more=f'snapshot_dir = "{far.base}/snaps"')
            + f'[[volumes.targets]]\npath = "{far.tmp}"\n'
        )
        rc, said = far.cli(config, command)
        assert rc == 1, said
        assert f"`{command}` works on this machine's filesystem only" in said
        assert far.there() == before
        # `prune` prunes targets too: nothing of the target was opened.
        assert not [p for p in far.tmp.iterdir() if p.name != "config.toml"]
        _nothing_of_it_here(far)

    def test_validate_does_not_call_it_usable(self, far):
        config = far.config(
            far.volume("vol", more=f'snapshot_dir = "{far.base}/snaps"')
            + f'[[volumes.targets]]\npath = "{far.tmp}"\n'
        )
        rc, said = far.cli(config, "config", "validate")
        assert rc == 2, said
        assert "All enabled volumes look usable" not in said

    def test_run_refuses_it_and_takes_no_snapshot_anywhere(self, far):
        before = far.there()
        config = far.config(
            far.volume("vol", more=f'snapshot_dir = "{far.base}/snaps"')
            + f'[[volumes.targets]]\npath = "{far.tmp}"\n'
        )
        rc, said = far.cli(config, "run")
        assert rc != 0, said
        assert "`run` works on this machine's filesystem only" in said
        assert far.there() == before
        assert not [p for p in far.tmp.iterdir() if p.name != "config.toml"]
        _nothing_of_it_here(far)
