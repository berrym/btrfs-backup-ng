"""Which of the valid parents an incremental backup is sent against.

Every parent the planner can pick is one the destination holds; the newest is
not always the one that shares history with the snapshot being sent. After a
restore the live subvolume descends from an OLD snapshot, and the newest may
share no extents with it, so the whole volume is sent again. With the source's
``{uuid: parent_uuid}`` the planner prefers a related parent, and without it,
or wherever the links lead nowhere, it plans exactly as it did.

In the histories below ``L0``, ``L1``... are live subvolumes and ``s1``, ``s2``...
snapshots; a map entry reads "was snapshotted from".
"""

from __future__ import annotations

import random
import subprocess
import time
from types import SimpleNamespace

import pytest

from btrfs_backup_ng import __util__
from btrfs_backup_ng.core.planning import plan_transfer_sequence
from btrfs_backup_ng.endpoint.local import LocalEndpoint
from btrfs_backup_ng.endpoint.ssh import SSHEndpoint


def _snap(n: int, uuid: str | None = None, received_uuid: str = ""):
    snap = __util__.Snapshot(
        "/snaps",
        "",
        None,
        time_obj=time.strptime(f"202601{n:02d}-000000", "%Y%m%d-%H%M%S"),
        name=f"s{n}",
    )
    snap.uuid = f"s{n}" if uuid is None else uuid
    snap.received_uuid = received_uuid
    return snap


def _dest(tmp_path, present):
    endpoint = LocalEndpoint(config={"path": tmp_path, "source": None})
    copies = [_snap(int(name[1:]), f"copy-{name}", name) for name in present]
    endpoint.list_snapshots = lambda flush_cache=False: copies  # type: ignore[method-assign]
    return endpoint


def _parent_of_newest(tmp_path, count, present, parents):
    """The parent the newest of ``count`` snapshots is planned against."""
    snaps = [_snap(n) for n in range(1, count + 1)]
    plan = plan_transfer_sequence(
        snaps,
        _dest(tmp_path, present.split()),
        only=snaps[-1],
        lineage=lambda path: parents,
    )
    assert [s.get_name() for s, _ in plan] == [f"s{count}"]
    parent = plan[0][1]
    return parent.get_name() if parent else None


LINEAR = {"L0": "", "s1": "L0", "s2": "L0", "s3": "L0", "s4": "L0"}
# s1 was restored after s4: L1 is a writable snapshot of it, and s5, s6 are L1's.
RESTORED = {**LINEAR, "L1": "s1", "s5": "L1", "s6": "L1"}
# s6 was restored in turn: s7 is taken from L2.
TWICE = {**RESTORED, "L2": "s6", "s7": "L2"}
# s3 was restored after s4.
RESTORED_S3 = {**LINEAR, "L1": "s3", "s5": "L1"}


@pytest.mark.parametrize(
    "count, present, parents, expected",
    [
        pytest.param(4, "s1 s2 s3", LINEAR, "s3", id="linear"),
        pytest.param(4, "s1 s2", LINEAR, "s2", id="target-misses-the-newest"),
        pytest.param(4, "s1", LINEAR, "s1", id="target-holds-only-the-oldest"),
        pytest.param(4, "", LINEAR, None, id="target-holds-nothing"),
        pytest.param(5, "s1 s2 s3 s4", RESTORED, "s1", id="first-after-restore"),
        pytest.param(6, "s1 s2 s3 s4 s5", RESTORED, "s5", id="second-after-restore"),
        pytest.param(6, "s1 s2 s3 s4", RESTORED, "s1", id="target-lost-the-first"),
        pytest.param(6, "s2 s3 s4", RESTORED, "s4", id="target-lost-all-related"),
        pytest.param(7, "s1 s2 s3 s4 s5", TWICE, "s5", id="origin-missing-sibling"),
        pytest.param(7, "s1 s2 s3 s4", TWICE, "s1", id="origin-missing-climb"),
        pytest.param(
            7,
            "s1 s2 s3 s4",
            {k: v for k, v in TWICE.items() if k != "L1"},
            "s4",
            id="link-through-a-deleted-subvolume",
        ),
        pytest.param(
            7,
            "s1 s2 s3 s4 s5",
            {k: v for k, v in TWICE.items() if k != "L1"},
            "s5",
            id="deleted-subvolume-with-a-sibling-left",
        ),
        pytest.param(
            7, "s1 s2 s3 s4 s5 s6", {**RESTORED, "s7": "L0"}, "s4", id="rolled-back"
        ),
        # s4 was taken after the histories parted; s2 is what they share.
        pytest.param(5, "s1 s2 s4", RESTORED_S3, "s2", id="nothing-after-the-fork"),
        # L1 is a writable snapshot of L0 itself, so nothing but s3 says when
        # its history parted: the bound survives the live subvolumes between.
        pytest.param(
            6,
            "s1 s2 s4",
            {
                **LINEAR,
                "L1": "L0",
                "s3": "L1",
                "L2": "s3",
                "s5": "L0",
                "s6": "L2",
            },
            "s2",
            id="the-fork-is-remembered-through-live-subvolumes",
        ),
        # A mirror: s2 and s4 were both received onto s1. s2 has changes of its
        # own, s1 is exactly what s4 was built on.
        pytest.param(
            4,
            "s1 s2 s3",
            {"s1": "", "s2": "s1", "s3": "s2", "s4": "s1"},
            "s1",
            id="origin-before-sibling",
        ),
        # A migrated copy's parent is the migration's own temporary snapshot.
        pytest.param(
            5,
            "s1 s2 s3 s4",
            {"L0": "", "s1": "t1", "s2": "t2", "s3": "t3", "s4": "t4", "s5": "L0"},
            "s4",
            id="first-after-migration",
        ),
        pytest.param(
            5,
            "s1 s2 s3 s4",
            {"s1": "t1", "s2": "t2", "s3": "t3", "s4": "t4", "L1": "s2", "s5": "L1"},
            "s2",
            id="restored-from-a-migrated-copy",
        ),
        # A source that is itself a chain of received copies.
        pytest.param(
            4,
            "s1 s2 s3",
            {"s1": "", "s2": "s1", "s3": "s2", "s4": "s3"},
            "s3",
            id="received-chain",
        ),
        pytest.param(4, "s1 s2 s3", {}, "s3", id="unreadable-lineage"),
        pytest.param(4, "s1 s2 s3", {"s4": "gone"}, "s3", id="unknown-parent"),
        pytest.param(4, "s1 s2 s3", {"s4": "s4"}, "s3", id="its-own-parent"),
        pytest.param(4, "s1 s2 s3", {"s4": "a", "a": "b", "b": "a"}, "s3", id="a-loop"),
    ],
)
def test_the_parent_is_the_closest_related_one(
    tmp_path, count, present, parents, expected
):
    assert _parent_of_newest(tmp_path, count, present, parents) == expected


def test_any_links_at_all_yield_a_valid_parent(tmp_path):
    """Arbitrary maps, loops and nonsense included: the walk ends, and what it
    picks is older than the snapshot and held by the destination."""
    rng = random.Random(109)
    nodes = [f"s{n}" for n in range(1, 9)] + ["L0", "L1", "L2", ""]
    for _ in range(2000):
        parents = {n: rng.choice(nodes) for n in nodes if n and rng.random() < 0.9}
        present = {f"s{n}" for n in range(1, 8) if rng.random() < 0.6}
        picked = _parent_of_newest(tmp_path, 8, " ".join(sorted(present)), parents)
        assert (picked in present) if present else (picked is None)


def test_snapshots_without_a_uuid_plan_as_before(tmp_path):
    snaps = [_snap(1), _snap(2), _snap(3, uuid="")]
    plan = plan_transfer_sequence(
        snaps,
        _dest(tmp_path, ["s1", "s2"]),
        only=snaps[2],
        lineage=lambda path: {"s1": "L0", "s2": "L9", "": "L0"},
    )
    assert plan == [(snaps[2], snaps[1])]


def test_a_parent_sent_earlier_in_the_run_is_preferred_too(tmp_path):
    """The whole catch-up after a restore: s5 goes against its origin, and s6
    against s5, which is at the destination only because this run sends it."""
    snaps = [_snap(n) for n in range(1, 7)]
    plan = plan_transfer_sequence(
        snaps,
        _dest(tmp_path, ["s1", "s2", "s3", "s4"]),
        lineage=lambda path: RESTORED,
    )
    assert plan == [(snaps[4], snaps[0]), (snaps[5], snaps[4])]


def test_the_choice_is_reported_only_when_it_is_not_the_newest(tmp_path, caplog):
    caplog.set_level("INFO")
    _parent_of_newest(tmp_path, 4, "s1 s2 s3", LINEAR)
    assert "rather than" not in caplog.text
    _parent_of_newest(tmp_path, 7, "s1 s2 s4 s6", {**RESTORED, "s7": "L0"})
    assert (
        "Sending s7 against s4, taken from the same subvolume, "
        "rather than against the newer s6." in caplog.text
    )
    _parent_of_newest(tmp_path, 5, "s1 s2 s3 s4", RESTORED)
    assert (
        "Sending s5 against s1, the closest snapshot in its own history, "
        "rather than against the newer s4." in caplog.text
    )


@pytest.mark.parametrize(
    "present, kwargs, asked",
    [
        ("s1 s2", {}, 1),  # two snapshots to send, one listing
        ("s1 s2 s3 s4", {}, 0),  # nothing to send
        ("s1 s2", {"no_incremental": True}, 0),
    ],
)
def test_the_filesystem_is_listed_at_most_once(tmp_path, present, kwargs, asked):
    calls = []

    def lineage(path):
        calls.append(path)
        return LINEAR

    plan_transfer_sequence(
        [_snap(n) for n in range(1, 5)],
        _dest(tmp_path, present.split()),
        lineage=lineage,
        **kwargs,
    )
    assert len(calls) == asked


def test_one_possible_parent_needs_no_listing(tmp_path):
    snaps = [_snap(1), _snap(2)]
    plan = plan_transfer_sequence(
        snaps, _dest(tmp_path, ["s1"]), lineage=lambda path: pytest.fail("listed")
    )
    assert plan == [(snaps[1], snaps[0])]


# --------------------------------------------------------------------------- #
# Reading the links
# --------------------------------------------------------------------------- #
U1 = "11111111-1111-1111-1111-111111111111"
U2 = "22222222-2222-2222-2222-222222222222"
ZERO = "00000000-0000-0000-0000-000000000000"
NO_PARENT = "-" + " " * 35
LISTING = (
    f"ID 256 gen 9 top level 5 parent_uuid {NO_PARENT} uuid {U1} path home\n"
    f"ID 257 gen 9 top level 5 parent_uuid {U1} uuid {U2} path snaps/with space\n"
)


def test_the_parser_reads_parent_uuids():
    first, second = __util__.parse_subvolume_list(LISTING)
    assert (first["uuid"], first["parent_uuid"]) == (U1, "")
    assert (second["uuid"], second["parent_uuid"]) == (U2, U1)
    assert second["path"] == "snaps/with space"


def test_an_all_zero_uuid_is_not_set():
    (entry,) = __util__.parse_subvolume_list(
        f"ID 256 gen 9 top level 5 parent_uuid {ZERO} received_uuid {ZERO} "
        f"uuid {ZERO} path home\n"
    )
    assert (entry["uuid"], entry["parent_uuid"], entry["received_uuid"]) == ("",) * 3


def _run(monkeypatch, result, euid=0):
    seen = []

    def run(command, **kwargs):
        seen.append(command)
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr("btrfs_backup_ng.endpoint.common.subprocess.run", run)
    monkeypatch.setattr("btrfs_backup_ng.endpoint.common.os.geteuid", lambda: euid)
    return seen


@pytest.mark.parametrize("euid, prefix", [(0, []), (1000, ["sudo", "-n"])])
def test_the_whole_filesystem_is_listed(monkeypatch, tmp_path, euid, prefix):
    endpoint = _dest(tmp_path, [])
    seen = _run(monkeypatch, subprocess.CompletedProcess([], 0, LISTING, ""), euid)
    assert endpoint.subvolume_parents("/snaps/s1") == {U1: "", U2: U1}
    assert seen == [[*prefix, "btrfs", "subvolume", "list", "-u", "-q", "/snaps/s1"]]


@pytest.mark.parametrize(
    "result",
    [
        subprocess.CompletedProcess([], 1, LISTING, "ERROR: not permitted"),
        subprocess.CompletedProcess([], 0, "", ""),
        subprocess.CompletedProcess([], 0, "something else entirely\n", ""),
        subprocess.CompletedProcess([], 0, "ID 256 gen 9 path home\n", ""),
        subprocess.TimeoutExpired("btrfs", 60),
        FileNotFoundError("btrfs"),
        PermissionError("sudo"),
    ],
    ids=["refused", "empty", "garbage", "no-uuids", "timeout", "missing", "denied"],
)
def test_a_listing_that_fails_never_fails_the_plan(monkeypatch, tmp_path, result):
    endpoint = _dest(tmp_path, ["s1", "s2"])
    _run(monkeypatch, result)
    assert endpoint.subvolume_parents("/snaps/s1") == {}
    snaps = [_snap(1), _snap(2), _snap(3)]
    plan = plan_transfer_sequence(snaps, endpoint, lineage=endpoint.subvolume_parents)
    assert plan == [(snaps[2], snaps[1])]


def test_an_ssh_endpoint_lists_its_own_host():
    commands = []

    def remote(command, **kwargs):
        commands.append(command)
        return subprocess.CompletedProcess(command, 0, LISTING.encode(), b"")

    endpoint = SSHEndpoint.__new__(SSHEndpoint)
    endpoint._exec_remote_command = remote  # type: ignore[method-assign]
    assert endpoint.subvolume_parents("/r/s1") == {U1: "", U2: U1}
    assert commands == [["btrfs", "subvolume", "list", "-u", "-q", "/r/s1"]]

    def refused(command, **kwargs):
        return subprocess.CompletedProcess(command, 1, LISTING.encode(), b"denied")

    endpoint._exec_remote_command = refused  # type: ignore[method-assign]
    assert endpoint.subvolume_parents("/r/s1") == {}

    def unreachable(command, **kwargs):
        raise OSError("no route")

    endpoint._exec_remote_command = unreachable  # type: ignore[method-assign]
    assert endpoint.subvolume_parents("/r/s1") == {}


# --------------------------------------------------------------------------- #
# Who asks
# --------------------------------------------------------------------------- #
class _Planned(Exception):
    """Raised by the spy, so a call site stops once it has planned."""


def _spy(monkeypatch, *modules):
    seen: dict = {}

    def plan(*args, **kwargs):
        seen.update(kwargs)
        raise _Planned

    for module in modules:
        monkeypatch.setattr(f"{module}.plan_transfer_sequence", plan)
    return seen


def test_a_backup_run_asks_its_source(monkeypatch, tmp_path):
    from btrfs_backup_ng.core.operations import sync_snapshots

    seen = _spy(monkeypatch, "btrfs_backup_ng.core.planning")
    source = _dest(tmp_path, [])
    with pytest.raises(_Planned):
        sync_snapshots(source, _dest(tmp_path, []))
    assert seen["lineage"] == source.subvolume_parents


def test_a_snapper_run_asks_the_snapshots_own_endpoint(monkeypatch, tmp_path):
    from btrfs_backup_ng.core import operations

    seen = _spy(monkeypatch, "btrfs_backup_ng.core.planning")
    source = _dest(tmp_path, [])
    wrapper = _snap(1)
    wrapper.endpoint = source
    monkeypatch.setattr(
        operations, "_create_snapper_snapshot_wrapper", lambda s, d: wrapper
    )
    with pytest.raises(_Planned):
        operations._sync_snapper_snapshots_locked(
            _dest(tmp_path, []), [SimpleNamespace(number=1)], {}, None
        )
    source.subvolume_parents = lambda path: {"asked": path}  # type: ignore[method-assign]
    assert seen["lineage"]("/snaps/s1") == {"asked": "/snaps/s1"}
