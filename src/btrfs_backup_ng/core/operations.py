"""Core backup operations: send_snapshot, sync_snapshots.

Extracted from __main__.py for modularity and reuse.
"""

import contextlib
import functools
import logging
import os
import shlex
import stat
import subprocess
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional, cast

from .. import __util__, lifecycle
from ..endpoint.raw_metadata import StructureVerdict
from ..transaction import log_transaction
from .transfer import DEFAULT_STALL_TIMEOUT, DEFAULT_TRANSFER_TIMEOUT
from . import progress as progress_utils
from .estimate import SizeEstimate
from . import transfer as transfer_utils
from .chunked_transfer import (
    ChunkedTransferManager,
    TransferManifest,
)
from .compressed_send import (
    COMPRESSED_DATA_FLAG,
    BtrfsHost,
    receive_kernel_advisory,
    receive_problems,
    send_problems,
)
from .space import (
    DEFAULT_SAFETY_MARGIN_PERCENT,
    check_space_availability,
    format_space_check,
)

if TYPE_CHECKING:
    from ..sshutil.lock import RemoteLockManager

logger = logging.getLogger(__name__)


@dataclass
class TransferResult:
    """Outcome of a multi-snapshot synchronization.

    ``transferred`` holds the snapshots that were verified onto the destination;
    ``failed`` holds ``(snapshot, error)`` pairs for those whose transfer failed.
    A sync with any failures raises ``SnapshotTransferError`` with this object
    attached as ``err.result`` so the caller can report precise counts (e.g.
    "3 of 5 transferred, 2 failed") instead of inferring success from the mere
    absence of an exception.
    """

    transferred: list = field(default_factory=list)
    failed: list = field(default_factory=list)
    #: ``{snapshot_name: StructureVerdict}`` -- the artifact verdict recorded for
    #: every snapshot whose receive exited 0 (``artifact_verdict``). A name in
    #: ``transferred`` has a verdict of ``ok`` or ``unverifiable``; an
    #: ``invalid`` verdict puts the snapshot in ``failed``.
    verdicts: dict = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.failed

    @property
    def transferred_count(self) -> int:
        return len(self.transferred)

    @property
    def failed_count(self) -> int:
        return len(self.failed)

    @property
    def attempted(self) -> int:
        return len(self.transferred) + len(self.failed)


def _raise_transfer_failures(result: "TransferResult", label: str) -> None:
    """Raise SnapshotTransferError (with ``result`` attached) if any transfer failed.

    Fail-loud: a caller cannot accidentally treat a partial or total failure as
    success, and the attached result carries the transferred/failed breakdown for
    accurate exit codes and notifications.
    """
    if result.ok:
        return
    names = ", ".join(str(item) for item, _ in result.failed)
    err: Any = __util__.SnapshotTransferError(
        f"{result.failed_count} of {result.attempted} {label} transfer(s) "
        f"failed: {names}"
    )
    err.result = result
    raise err


def send_snapshot(
    snapshot,
    destination_endpoint,
    parent=None,
    clones=None,
    options=None,
    chunked_manager: Optional[ChunkedTransferManager] = None,
    resume_transfer_id: Optional[str] = None,
) -> Optional[str]:
    """Send a snapshot to destination endpoint using btrfs send/receive.

    Every process the transfer starts -- the send, any compressor or throttle,
    the receive, the ssh carrying the stream -- runs inside one process scope.
    The caller holds the destination's receive lock and the pins on the source
    and parent around this call; if the transfer fails or is interrupted
    (Ctrl-C included), the scope stops those processes and waits for them
    BEFORE the exception reaches the caller's releases. A lock or pin let go
    while a stream is still being written protects nothing.
    """
    # The last moment before anything is sent: a stop requested while the
    # caller was pinning the source or checking the destination still begins
    # nothing. The caller treats it as a transfer that did not happen.
    if lifecycle.stopped_before(f"the transfer of {snapshot}"):
        raise __util__.SnapshotTransferError(lifecycle.NOT_STARTED)
    with lifecycle.process_scope():
        return _send_snapshot(
            snapshot,
            destination_endpoint,
            parent=parent,
            clones=clones,
            options=options,
            chunked_manager=chunked_manager,
            resume_transfer_id=resume_transfer_id,
        )


def _send_snapshot(
    snapshot,
    destination_endpoint,
    parent=None,
    clones=None,
    options=None,
    chunked_manager: Optional[ChunkedTransferManager] = None,
    resume_transfer_id: Optional[str] = None,
) -> Optional[str]:
    """The transfer itself; see ``send_snapshot``.

    Args:
        snapshot: Source snapshot to send
        destination_endpoint: Endpoint to receive the snapshot
        parent: Optional parent snapshot for incremental transfer
        clones: Optional clone sources
        options: Additional options dict (ssh_sudo, use_chunked, etc.)
        chunked_manager: Optional ChunkedTransferManager for chunked transfers
        resume_transfer_id: Optional transfer ID to resume

    Returns:
        Transfer ID if chunked transfer was used, None otherwise
    """
    if options is None:
        options = {}

    logger.info("Sending %s ...", snapshot)
    logger.debug("Source endpoint type: %s", type(snapshot.endpoint).__name__)
    logger.debug("Destination endpoint type: %s", type(destination_endpoint).__name__)
    logger.debug("Source snapshot path: %s", snapshot.get_path())
    logger.debug("Destination path: %s", destination_endpoint.config["path"])

    # Verify destination path is accessible
    _ensure_destination_exists(destination_endpoint)
    # Before a byte moves: a compressed send needs stream v2 on both sides.
    _require_stream_v2_support(snapshot, destination_endpoint)

    # Pre-flight space check (enabled by default, can be disabled with options)
    check_space = options.get("check_space", True)
    force = options.get("force", False)
    if check_space and not force:
        _verify_destination_space(snapshot, destination_endpoint, parent, options)

    log_msg = (
        f"  Using parent: {parent}"
        if parent
        else "  No parent snapshot available, sending in full mode."
    )
    logger.info(log_msg)
    if clones:
        logger.info(f"  Using clones: {clones!r}")

    # Raw targets own their compression INSIDE the endpoint pipeline (recorded in the
    # .meta sidecar so restore can reverse it). Applying the generic transfer-layer
    # compression on top would (a) double-compress and (b) be invisible to the
    # sidecar, yielding a compressed stream restore cannot detect or decompress -> an
    # UNRESTORABLE backup. Neutralize any transfer-layer compress for raw destinations
    # up front (on a COPY, so the caller's options dict is untouched) so NEITHER the
    # chunked nor the standard path can double-compress. This single choke point keeps
    # every backup path safe, including ones that never thread compress into the
    # endpoint -- those simply do not compress, but stay restorable.
    #
    # A NON-raw destination is neutralised too, for the opposite reason: the
    # transfer layer compresses the send stream and nothing reverses it. There is
    # no receive-side decompression anywhere in this codebase --
    # core.transfer.build_receive_pipeline exists but has no callers -- so
    # `btrfs receive` gets compressed bytes and blocks forever. Measured against
    # a real local btrfs target: no error, no output, no backup, and under a
    # systemd timer every later run queues behind it.
    #
    # Compression is owned by the ENDPOINT, never by the generic transfer layer.
    #
    #   raw / raw+ssh : the raw endpoint compresses into its stream file and
    #                   records the method in the .meta sidecar, so a restore can
    #                   reverse it.
    #   ssh           : the ssh endpoint compresses before the wire and puts the
    #                   matching decompressor into the remote command, so `btrfs
    #                   receive` is handed a plain stream.
    #
    # Both are suppressed here so the stream is never compressed twice. The
    # transfer layer's own compressor has no decompression counterpart -- nothing
    # calls core.transfer.build_receive_pipeline -- so applying it on top would
    # hand compressed bytes to `btrfs receive` and hang.
    #
    # A LOCAL btrfs destination is the remaining case: compressing only to
    # decompress on the same machine buys nothing, so it is dropped with a note
    # rather than burned on CPU.
    from ..endpoint.raw import RawEndpoint

    if options.get("compress", "none") != "none":
        requested = options.get("compress", "none")
        remote_btrfs = getattr(destination_endpoint, "_is_remote", False)
        source_endpoint = getattr(snapshot, "endpoint", None)
        remote_btrfs_source = (
            source_endpoint is not None
            and getattr(source_endpoint, "_is_remote", False) is True
            and not isinstance(source_endpoint, RawEndpoint)
        )
        if isinstance(destination_endpoint, RawEndpoint) or remote_btrfs:
            # Hand the method to the endpoint HERE, in the same breath as taking
            # it away from the transfer layer. Doing it further down let the
            # suppression run first, so the endpoint was handed "none" and
            # compression silently did nothing -- measured end to end: the
            # transfer succeeded, the bytes matched, and not a byte was
            # compressed. A raw endpoint already carries its own compress from
            # config threading, so only the ssh endpoint is set here.
            if remote_btrfs and not isinstance(destination_endpoint, RawEndpoint):
                destination_endpoint.config["compress"] = requested
            options = {**options, "compress": "none"}
        elif remote_btrfs_source and source_endpoint is not None:
            # The restore direction: the snapshot lives on a remote btrfs host
            # and the destination is local. The wire is the same wire, so the
            # same option applies -- the SOURCE endpoint compresses its remote
            # send and decompresses here (SSHEndpoint._compressed_remote_send).
            # Handed over the same way as above, for the same reason.
            source_endpoint.config["compress"] = requested
            options = {**options, "compress": "none"}
        else:
            logger.info(
                "Not compressing this transfer: compress=%r was requested for a "
                "LOCAL btrfs destination from a local source, where the stream "
                "would be compressed and immediately decompressed on the same "
                "machine for no saving. Compression applies over the wire in "
                "either direction (an ssh:// destination, or an ssh:// restore "
                "source) and to raw:// / raw+ssh:// (compressed at rest).",
                options.get("compress"),
            )
            options = {**options, "compress": "none"}

    # Check if chunked transfer is requested
    use_chunked = options.get("use_chunked", False)
    if use_chunked and chunked_manager is None:
        # Create a default manager if not provided
        chunked_manager = ChunkedTransferManager()

    # Handle chunked transfer path
    if use_chunked:
        assert chunked_manager is not None  # guaranteed by above check
        return _do_chunked_transfer(
            snapshot=snapshot,
            destination_endpoint=destination_endpoint,
            parent=parent,
            clones=clones,
            options=options,
            chunked_manager=chunked_manager,
            resume_transfer_id=resume_transfer_id,
        )

    # Standard (non-chunked) transfer path
    send_process = None
    receive_process = None
    transfer_start = time.monotonic()
    estimated_size = None

    # Log transaction start
    source_path = str(snapshot.get_path())
    dest_path = str(destination_endpoint.config.get("path", ""))
    snapshot_name = str(snapshot)
    parent_name = str(parent) if parent else None
    # The identity the stream carries (received_uuid or uuid of the source), handed
    # to the receive like parent_name so a raw destination can record it in the
    # sidecar; a btrfs receive reads it from the stream itself and ignores this.
    source_uuid = getattr(snapshot, "stream_uuid", "")

    log_transaction(
        action="transfer",
        status="started",
        source=source_path,
        destination=dest_path,
        snapshot=snapshot_name,
        parent=parent_name,
    )

    try:
        logger.debug("Starting send process from %s", snapshot.endpoint)
        send_process = snapshot.endpoint.send(snapshot, parent=parent, clones=clones)

        if send_process is None:
            logger.error("Failed to start send process - send_process is None")
            raise __util__.SnapshotTransferError("Send process failed to start")

        logger.debug("Send process started successfully")

        # Check if using SSH destination
        is_ssh_endpoint = (
            hasattr(destination_endpoint, "_is_remote")
            and destination_endpoint._is_remote
        )

        # Propagate ssh_sudo option
        if is_ssh_endpoint and options.get("ssh_sudo", False):
            destination_endpoint.config["ssh_sudo"] = True

        # Check for direct SSH pipe capability
        use_direct_pipe = is_ssh_endpoint and hasattr(
            destination_endpoint, "send_receive"
        )

        # Get compression, rate limit, and progress options
        compress = options.get("compress", "none")
        rate_limit = options.get("rate_limit")
        show_progress = options.get("show_progress", False)

        logger.debug(
            "Transfer options: compress=%s, rate_limit=%s, show_progress=%s",
            compress,
            rate_limit,
            show_progress,
        )
        logger.debug(
            "use_direct_pipe=%s, is_ssh_endpoint=%s", use_direct_pipe, is_ssh_endpoint
        )

        # Get snapshot info for progress display
        snapshot_name = str(snapshot)
        snapshot_path = str(snapshot.get_path())
        parent_path = str(parent.get_path()) if parent else None
        estimated_size = None
        if show_progress:
            logger.debug(
                "Getting size estimate for: %s (parent: %s)", snapshot_path, parent_path
            )
            measured = _estimate_transfer_size(snapshot, parent)
            estimated_size = measured.bytes if measured is not None else None
            if estimated_size:
                logger.debug(
                    "Estimated transfer size: %d bytes (%.2f MB)",
                    estimated_size,
                    estimated_size / (1024 * 1024),
                )
            else:
                logger.debug("Could not estimate transfer size")

        if use_direct_pipe:
            return_codes = _do_direct_pipe_transfer(
                snapshot,
                destination_endpoint,
                parent,
                clones,
                send_process,
                show_progress=show_progress,
                transfer_timeout=int(
                    options.get("transfer_timeout", DEFAULT_TRANSFER_TIMEOUT)
                ),
            )
        else:
            # The receive is started inside; ``started`` brings it back so the
            # report below can read what it said, not only how it exited.
            started: dict[str, Any] = {}
            return_codes = _do_process_transfer(
                send_process,
                destination_endpoint,
                receive_process,
                is_ssh_endpoint,
                compress=compress,
                rate_limit=rate_limit,
                show_progress=show_progress,
                snapshot_name=snapshot_name,
                estimated_size=estimated_size,
                parent_name=parent_name,
                source_uuid=source_uuid,
                stall_timeout=int(
                    options.get("transfer_stall_timeout", DEFAULT_STALL_TIMEOUT)
                ),
                wall_timeout=int(
                    options.get("transfer_timeout", DEFAULT_TRANSFER_TIMEOUT)
                ),
                processes=started,
            )
            receive_process = started.get("receive", receive_process)

        # Both processes have exited (or been terminated) by now. Finish their
        # stderr tails whatever the outcome: on success nothing else reads
        # them, and a run under btrfs_debug would otherwise exit with most of
        # its lines still queued.
        transfer_utils.finish_stderr(send_process, receive_process)

        if any(rc != 0 for rc in return_codes):
            error_message = (
                f"btrfs send/receive failed with return codes: {return_codes}"
            )
            logger.error(error_message)
            send_err, recv_err = _log_process_errors(send_process, receive_process)
            # Surface the real stderr in the exception so callers can classify the failure
            # (e.g. ENOSPC vs a corrupt stream); otherwise it is lost to the log and every
            # failure looks identical.
            detail = (recv_err or send_err or "").strip()
            if detail:
                error_message = f"{error_message}: {detail}"
            raise __util__.SnapshotTransferError(error_message)

        # Durably publish the received data before declaring success. For raw
        # endpoints this atomically renames the ".part" stream to its final
        # name; for btrfs endpoints it is a no-op. A commit failure means the
        # data is not safely on disk, so treat it as a transfer failure rather
        # than report a success that is not durably stored.
        try:
            destination_endpoint.commit_receive()
        except Exception as commit_err:
            raise __util__.SnapshotTransferError(
                f"Failed to commit received data: {commit_err}"
            ) from commit_err

        logger.info("Transfer completed successfully")

        # Log successful transaction
        duration = time.monotonic() - transfer_start
        log_transaction(
            action="transfer",
            status="completed",
            source=source_path,
            destination=dest_path,
            snapshot=snapshot_name,
            parent=parent_name,
            duration_seconds=duration,
            size_bytes=estimated_size,
        )

    except __util__.SnapshotTransferError as e:
        # Log failed transaction
        duration = time.monotonic() - transfer_start
        log_transaction(
            action="transfer",
            status="failed",
            source=source_path,
            destination=dest_path,
            snapshot=snapshot_name,
            parent=parent_name,
            duration_seconds=duration,
            error=str(e),
        )
        raise

    except __util__.AbortError as e:
        # An endpoint's ``send`` may refuse before a byte moves -- a raw store
        # whose stream fails its sealed sha256, a decompressor that is not
        # installed, a remote sudo with no password to give. Those are this
        # transfer's failure, not the run's: re-raised as-is they would escape
        # the executor's per-snapshot handling, which is where the pins are
        # released and a partial is cleaned, and abort everything after them.
        logger.error("Transfer of %s cannot proceed: %s", snapshot_name, e)
        duration = time.monotonic() - transfer_start
        log_transaction(
            action="transfer",
            status="failed",
            source=source_path,
            destination=dest_path,
            snapshot=snapshot_name,
            parent=parent_name,
            duration_seconds=duration,
            error=str(e),
        )
        raise __util__.SnapshotTransferError(str(e)) from e

    except (OSError, subprocess.CalledProcessError) as e:
        logger.error("Error during snapshot transfer: %r", e)
        _log_subprocess_error(e, destination_endpoint)
        # Log failed transaction
        duration = time.monotonic() - transfer_start
        log_transaction(
            action="transfer",
            status="failed",
            source=source_path,
            destination=dest_path,
            snapshot=snapshot_name,
            parent=parent_name,
            duration_seconds=duration,
            error=str(e),
        )
        raise __util__.SnapshotTransferError(f"Exception during transfer: {e}") from e

    except ValueError as e:
        # A misconfiguration surfaced mid-transfer (e.g. a sidecar recording an
        # unusable cipher, or a missing passphrase). Record the failed transaction and
        # convert it into a transfer error so the per-target handler reports the reason
        # cleanly and moves on, rather than letting it escape as a bare traceback.
        logger.error("Transfer to %s cannot proceed: %s", dest_path, e)
        duration = time.monotonic() - transfer_start
        log_transaction(
            action="transfer",
            status="failed",
            source=source_path,
            destination=dest_path,
            snapshot=snapshot_name,
            parent=parent_name,
            duration_seconds=duration,
            error=str(e),
        )
        raise __util__.SnapshotTransferError(str(e)) from e

    finally:
        _cleanup_processes(send_process, receive_process)

    return None  # No chunked transfer ID for standard transfers


def _do_chunked_transfer(
    snapshot,
    destination_endpoint,
    parent,
    clones,
    options: dict,
    chunked_manager: ChunkedTransferManager,
    resume_transfer_id: Optional[str] = None,
) -> str:
    """Perform a chunked transfer with resume capability.

    This function splits the btrfs send stream into checksummed chunks,
    transfers them individually with verification, and reassembles them
    at the destination for btrfs receive.

    Args:
        snapshot: Source snapshot to send
        destination_endpoint: Endpoint to receive the snapshot
        parent: Optional parent snapshot for incremental transfer
        clones: Optional clone sources
        options: Transfer options dict
        chunked_manager: The ChunkedTransferManager instance
        resume_transfer_id: Optional transfer ID to resume from

    Returns:
        The transfer ID for tracking/resume

    Raises:
        SnapshotTransferError: If transfer fails
    """
    transfer_start = time.monotonic()
    source_path = str(snapshot.get_path())
    dest_path = str(destination_endpoint.config.get("path", ""))
    snapshot_name = str(snapshot)
    parent_name = str(parent) if parent else None
    source_uuid = getattr(snapshot, "stream_uuid", "")
    show_progress = options.get("show_progress", False)

    manifest: Optional[TransferManifest] = None

    try:
        # Check if we're resuming an existing transfer
        if resume_transfer_id:
            manifest = chunked_manager.resume_transfer(resume_transfer_id)
            if manifest is None:
                raise __util__.SnapshotTransferError(
                    f"Cannot resume transfer {resume_transfer_id}: not found or not resumable"
                )
            logger.info(
                "Resuming chunked transfer %s from chunk %d/%d",
                manifest.transfer_id,
                manifest.get_resume_point() or 0,
                manifest.chunk_count,
            )
        else:
            # Create a new chunked transfer
            manifest = chunked_manager.create_transfer(
                snapshot_path=source_path,
                snapshot_name=snapshot_name,
                destination=str(destination_endpoint),
                parent_path=str(parent.get_path()) if parent else None,
                parent_name=parent_name,
                source_uuid=source_uuid,
            )

            log_transaction(
                action="chunked_transfer",
                status="started",
                source=source_path,
                destination=dest_path,
                snapshot=snapshot_name,
                parent=parent_name,
            )

            # Start btrfs send and chunk the stream
            logger.info("Starting chunked transfer %s", manifest.transfer_id)
            send_process = snapshot.endpoint.send(
                snapshot, parent=parent, clones=clones
            )

            if send_process is None:
                raise __util__.SnapshotTransferError("Send process failed to start")

            # Chunk the send stream
            logger.info("Chunking btrfs send stream...")

            def on_chunk_progress(chunk_num: int, total: int, bytes_done: int) -> None:
                if show_progress:
                    mb_done = bytes_done / (1024 * 1024)
                    logger.info(
                        "Chunking progress: chunk %d, %.1f MB written",
                        chunk_num,
                        mb_done,
                    )

            try:
                manifest = chunked_manager.chunk_stream(
                    manifest,
                    send_process.stdout,
                    on_progress=on_chunk_progress,
                )
            finally:
                # Ensure send process is cleaned up
                try:
                    send_process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    send_process.kill()
                    send_process.wait()

            # The send exit code is authoritative. If `btrfs send` failed (parent
            # UUID mismatch, I/O error, killed) it closes stdout early, so chunking
            # sees EOF and records a TRUNCATED manifest. Without this check the
            # truncated stream would be transferred and reported as a successful
            # backup.
            if send_process.returncode not in (0, None):
                send_stderr = transfer_utils.stderr_text(send_process)
                raise __util__.SnapshotTransferError(
                    f"btrfs send failed during chunking "
                    f"(exit {send_process.returncode}): {send_stderr}"
                )

            logger.info(
                "Chunking complete: %d chunks, %d bytes",
                manifest.chunk_count,
                manifest.total_size or 0,
            )

        # Now transfer chunks to destination
        transfer_id = manifest.transfer_id
        is_ssh_endpoint = (
            hasattr(destination_endpoint, "_is_remote")
            and destination_endpoint._is_remote
        )

        if is_ssh_endpoint:
            # Use SSH chunked transfer
            _transfer_chunks_ssh(
                manifest=manifest,
                destination_endpoint=destination_endpoint,
                chunked_manager=chunked_manager,
                options=options,
                show_progress=show_progress,
            )
        else:
            # Use local chunked transfer
            _transfer_chunks_local(
                manifest=manifest,
                destination_endpoint=destination_endpoint,
                chunked_manager=chunked_manager,
                options=options,
                show_progress=show_progress,
            )

        # Publish the received data (atomic rename of the raw ".part" stream;
        # no-op for btrfs endpoints) before marking the transfer complete.
        destination_endpoint.commit_receive()

        # Mark transfer as complete
        chunked_manager.complete_transfer(manifest)

        duration = time.monotonic() - transfer_start
        log_transaction(
            action="chunked_transfer",
            status="completed",
            source=source_path,
            destination=dest_path,
            snapshot=snapshot_name,
            parent=parent_name,
            duration_seconds=duration,
            size_bytes=manifest.total_size,
        )

        logger.info(
            "Chunked transfer %s completed successfully in %.1fs",
            transfer_id,
            duration,
        )

        return transfer_id

    except __util__.SnapshotTransferError:
        if manifest:
            chunked_manager.fail_transfer(
                manifest, str(manifest.error_message or "Transfer failed")
            )
        raise

    except Exception as e:
        logger.error("Error during chunked transfer: %s", e)
        if manifest:
            chunked_manager.fail_transfer(manifest, str(e))

        duration = time.monotonic() - transfer_start
        log_transaction(
            action="chunked_transfer",
            status="failed",
            source=source_path,
            destination=dest_path,
            snapshot=snapshot_name,
            parent=parent_name,
            duration_seconds=duration,
            error=str(e),
        )

        raise __util__.SnapshotTransferError(f"Chunked transfer failed: {e}") from e


def _timeouts_from(options: dict) -> tuple[int, int]:
    """The stall window and the wall limit for a transfer, from its options.

    Two different jobs, deliberately separate. The stall window detects a FAULT
    -- the transfer has stopped moving and is not coming back. The wall limit is
    operator POLICY, unlimited unless someone asks for it, because a transfer
    that is moving data is succeeding and ending it on a clock would be a guess
    dressed as a safety check.
    """
    return (
        int(options.get("transfer_stall_timeout", DEFAULT_STALL_TIMEOUT)),
        int(options.get("transfer_timeout", DEFAULT_TRANSFER_TIMEOUT)),
    )


def _transfer_chunks_local(
    manifest: TransferManifest,
    destination_endpoint,
    chunked_manager: ChunkedTransferManager,
    options: dict,
    show_progress: bool = False,
) -> None:
    """Transfer chunks to a local destination and reassemble.

    For local transfers, we reassemble the chunks directly into btrfs receive.

    Args:
        manifest: Transfer manifest with chunk information
        destination_endpoint: Local destination endpoint
        chunked_manager: The ChunkedTransferManager
        options: Transfer options
        show_progress: Whether to show progress
    """
    stall_timeout, wall_timeout = _timeouts_from(options)
    logger.info("Reassembling %d chunks for local btrfs receive", manifest.chunk_count)

    # Recorded before the receive starts: afterwards a partial this run wrote is
    # indistinguishable from a backup that was already at that path.
    received_name = Path(manifest.snapshot_path).name
    preexisting = destination_artifact_exists(destination_endpoint, received_name)

    # Create a reader to reassemble chunks
    reader = chunked_manager.create_reassembly_reader(manifest)

    # Start btrfs receive (parent_name and source_uuid let a raw endpoint record the
    # incremental parent and the stream identity in its .meta sidecar; btrfs ignores them).
    receive_process = destination_endpoint.receive(
        subprocess.PIPE,
        manifest.snapshot_name,
        parent_name=manifest.parent_name,
        source_uuid=manifest.source_uuid,
    )
    if receive_process is None:
        raise __util__.SnapshotTransferError("Receive process failed to start")

    try:
        # Pipe chunks to receive
        total_bytes = reader.pipe_to_process(receive_process)

        # Poll rather than block: a blocking wait can only count seconds, so it
        # cannot tell a working transfer from a dead one.
        return_code = transfer_utils.wait_with_progress(
            receive_process,
            stall_pids=[receive_process.pid],
            stall_timeout=stall_timeout,
            wall_timeout=wall_timeout,
            description="chunked receive",
        )

        if return_code != 0:
            stderr = transfer_utils.stderr_text(receive_process)
            raise __util__.SnapshotTransferError(
                f"btrfs receive failed with code {return_code}: {stderr}"
            )

        # Mark all chunks as transferred
        for chunk in manifest.chunks:
            chunked_manager.mark_chunk_transferred(manifest, chunk.sequence)

        logger.info("Local reassembly complete: %d bytes", total_bytes)

    except subprocess.TimeoutExpired:
        receive_process.kill()
        _cleanup_partial_local_subvolume(
            destination_endpoint, received_name, created_by_this_run=not preexisting
        )
        raise __util__.SnapshotTransferError("Timeout waiting for btrfs receive")

    except Exception:
        try:
            receive_process.kill()
        except Exception:
            pass
        _cleanup_partial_local_subvolume(
            destination_endpoint, received_name, created_by_this_run=not preexisting
        )
        raise


def _transfer_chunks_ssh(
    manifest: TransferManifest,
    destination_endpoint,
    chunked_manager: ChunkedTransferManager,
    options: dict,
    show_progress: bool = False,
) -> None:
    """Transfer chunks to an SSH destination.

    For SSH transfers, we can either:
    1. Transfer each chunk individually and reassemble remotely
    2. Stream reassembled chunks through SSH pipe

    This implementation uses option 2 for simplicity - streaming through
    the existing SSH pipe mechanism but with resume capability.

    Args:
        manifest: Transfer manifest with chunk information
        destination_endpoint: SSH destination endpoint
        chunked_manager: The ChunkedTransferManager
        options: Transfer options
        show_progress: Whether to show progress
    """
    stall_timeout, wall_timeout = _timeouts_from(options)
    # Get pending chunks (for resume support)
    pending_chunks = manifest.pending_chunks

    if not pending_chunks:
        logger.info("All chunks already transferred")
        return

    logger.info(
        "Transferring %d chunks to SSH destination (resume point: %d/%d)",
        len(pending_chunks),
        manifest.completed_chunks,
        manifest.chunk_count,
    )

    # Recorded before the receive starts, for the same reason as the local path:
    # once bytes have been written, a partial and a pre-existing backup at the
    # destination path are the same observation.
    preexisting = destination_artifact_exists(
        destination_endpoint, Path(manifest.snapshot_path).name
    )

    # For SSH, we stream the reassembled chunks through the SSH pipe
    # The destination will receive them as a continuous btrfs send stream
    reader = chunked_manager.create_reassembly_reader(manifest)

    # Use the endpoint's send_receive if available for direct pipe
    if hasattr(destination_endpoint, "receive_chunked"):
        # Future: dedicated chunked receive method
        with _receiving_lock(
            destination_endpoint,
            _destination_subvolume(destination_endpoint, manifest.snapshot_path),
        ):
            success = destination_endpoint.receive_chunked(
                reader,
                manifest,
                show_progress=show_progress,
            )
        if not success:
            raise __util__.SnapshotTransferError("SSH chunked receive failed")
    else:
        # Fall back to streaming through regular receive
        # Start btrfs receive on remote (parent_name and source_uuid let a raw endpoint
        # record the incremental parent and the stream identity in its .meta sidecar;
        # btrfs ignores them).
        receive_process = destination_endpoint.receive(
            subprocess.PIPE,
            manifest.snapshot_name,
            parent_name=manifest.parent_name,
            source_uuid=manifest.source_uuid,
        )
        if receive_process is None:
            raise __util__.SnapshotTransferError("SSH receive process failed to start")

        # Track chunk progress
        chunks_sent = 0
        try:
            for chunk_data in reader.read_chunks():
                if receive_process.stdin:
                    receive_process.stdin.write(chunk_data)
                chunks_sent += 1
                if show_progress:
                    logger.info(
                        "Chunk %d/%d streamed",
                        chunks_sent,
                        manifest.chunk_count,
                    )

            # Close stdin to signal end of stream
            if receive_process.stdin:
                receive_process.stdin.close()

            # Wait for receive to complete
            return_code = transfer_utils.wait_with_progress(
                receive_process,
                stall_pids=[receive_process.pid],
                stall_timeout=stall_timeout,
                wall_timeout=wall_timeout,
                description="chunked receive",
            )

            if return_code != 0:
                stderr = transfer_utils.stderr_text(receive_process)
                raise __util__.SnapshotTransferError(
                    f"SSH btrfs receive failed with code {return_code}: {stderr}"
                )

            # Only NOW, after `btrfs receive` has confirmed success, mark the
            # chunks transferred. Marking them as they were written to stdin (before
            # receive completed) meant a receive that failed after ingesting bytes
            # left a manifest full of TRANSFERRED chunks -- on the next run
            # pending_chunks was empty, so nothing was re-sent and the failed
            # transfer looked resumable-complete. btrfs receive applies the whole
            # stream atomically, so all-or-nothing marking is correct.
            for chunk in manifest.chunks:
                chunked_manager.mark_chunk_transferred(manifest, chunk.sequence)

            logger.info("SSH chunked transfer complete: %d chunks", chunks_sent)

        except subprocess.TimeoutExpired:
            receive_process.kill()
            _cleanup_partial_remote_subvolume(
                destination_endpoint, manifest, created_by_this_run=not preexisting
            )
            raise __util__.SnapshotTransferError(
                "Timeout waiting for SSH btrfs receive"
            )

        except Exception as e:
            try:
                receive_process.kill()
            except Exception:
                pass
            _cleanup_partial_remote_subvolume(
                destination_endpoint, manifest, created_by_this_run=not preexisting
            )
            # Re-raise with context about which chunk failed
            if chunks_sent < len(manifest.chunks):
                chunk = manifest.chunks[chunks_sent]
                chunked_manager.mark_chunk_failed(manifest, chunk.sequence, str(e))
            raise


def _estimate_transfer_size(snapshot, parent) -> Optional[SizeEstimate]:
    """The transfer's size estimate, asked of the SOURCE endpoint, with the
    method that measured it.

    ``Endpoint.measure_transfer_size`` measures where the snapshot lives: a
    local endpoint runs the local measurement here, the ssh endpoint runs
    ``btrfs filesystem du`` on the remote host. Running the local measurement
    whatever the source was how every transfer from an ssh:// source warned
    "Could not estimate transfer size for space check" -- the local command
    was aimed at a remote path. A snapshot object without an endpoint that can
    measure (a wrapper carrying only a path) falls back to the local
    measurement it always had.
    """
    endpoint = getattr(snapshot, "endpoint", None)
    measure = cast(
        "Callable[[Any, Any], Optional[SizeEstimate]] | None",
        getattr(endpoint, "measure_transfer_size", None),
    )
    if callable(measure):
        return measure(snapshot, parent)
    parent_path = str(parent.get_path()) if parent is not None else None
    return progress_utils.measure_snapshot(str(snapshot.get_path()), parent_path)


def _verify_destination_space(snapshot, destination_endpoint, parent, options) -> None:
    """Verify destination has sufficient space for the transfer.

    Args:
        snapshot: Source snapshot to send
        destination_endpoint: Destination endpoint
        parent: Parent snapshot for incremental (or None for full)
        options: Options dict with safety_margin, etc.

    Raises:
        InsufficientSpaceError: If space is insufficient and force is not set
    """
    safety_margin = options.get("safety_margin", DEFAULT_SAFETY_MARGIN_PERCENT)

    try:
        # Get space info from destination
        space_info = destination_endpoint.get_space_info()

        # Estimate transfer size, asked of the endpoint that holds the snapshot
        measured = _estimate_transfer_size(snapshot, parent)

        if measured is None:
            if parent is not None:
                # An incremental send is deliberately not sized (the delta is
                # expensive to measure and usually small), so this is not a
                # failed estimate and was wrongly warned about on every
                # incremental transfer.
                logger.info(
                    "Incremental transfer: the delta is not estimated, so the "
                    "space check is skipped"
                )
                return
            # Can't estimate size, log warning and proceed
            logger.warning(
                "Could not estimate transfer size for space check, proceeding anyway"
            )
            return

        # Check space availability, knowing what the figure proves: a
        # measurement is refused on; an upper bound (du, taken where nothing
        # better could measure) proves the transfer fits when it fits and
        # nothing when it does not; a floor proves it does not fit when even
        # that does not. The branch is total so a new method cannot pass for
        # a measurement by default.
        estimated_size = measured.bytes
        space_check = check_space_availability(
            space_info,
            estimated_size,
            safety_margin_percent=safety_margin,
            estimate_bound=measured.bound,
        )

        if not space_check.sufficient and measured.bound == "upper":
            logger.warning("Destination space check did not pass on an upper bound:")
            logger.warning(format_space_check(space_check))
            logger.warning(
                "The size was measured by %s, which counts sparse-file holes and "
                "data shared between files in full, so the transfer may still "
                "fit; proceeding. Running out of space during the receive is "
                "reported as a failed transfer.",
                measured.method,
            )
            return
        if not space_check.sufficient:
            logger.error("Destination space check failed:")
            logger.error(format_space_check(space_check))
            raise __util__.InsufficientSpaceError(
                space_check.warning_message
                or f"Insufficient space at destination: need {estimated_size} bytes"
            )
        logger.debug(
            "Space check passed: %d bytes available, %d bytes needed",
            space_check.effective_limit,
            space_check.required_with_margin,
        )
        if space_check.warning_message:
            logger.warning(space_check.warning_message)
        if measured.bound == "lower":
            logger.warning(
                "The space check passed on a floor (%s): the transfer is at "
                "least that size, so space was not verified",
                measured.method,
            )

    except __util__.InsufficientSpaceError:
        raise
    except Exception as e:
        # Log warning but don't block the transfer
        logger.warning("Could not verify destination space: %s", e)
        logger.debug("Proceeding with transfer despite space check failure")


def _ensure_destination_exists(destination_endpoint) -> None:
    """Verify the destination path exists -- NEVER create it.

    This was the SIXTH creation site of the class 34904c6 closed, and the one
    every audit missed: it lives in the transfer engine, not the endpoint
    layer, and its name reads like a check while its body ran a remote
    ``mkdir -p`` (locally, ``Path.mkdir``). It also explains why the local
    sites appeared to need fixing repeatedly -- whatever the endpoint's
    prepare() refused to create, this function rebuilt at send time, behind a
    catch-all that logged "will try transfer anyway".

    Remote endpoints that carry their own refusal check are asked through it,
    so there is exactly one message and one probe (ssh's unelevated
    ``test -d``, with its rc-1-only missing verdict). raw+ssh has no check
    here by design: its _prepare already refused a missing target before the
    engine can run. The local arm refuses in the same words prepare() uses --
    it exists for the mid-run vanish, where prepare() passed long ago.
    """
    if getattr(destination_endpoint, "_is_remote", False):
        if hasattr(destination_endpoint, "_require_remote_destination"):
            if not destination_endpoint._require_remote_destination(
                destination_endpoint.config["path"]
            ):
                raise __util__.SnapshotTransferError(
                    getattr(destination_endpoint, "_last_transfer_error", None)
                    or "The remote destination could not be verified."
                )
        return
    path = destination_endpoint.config.get("path")
    if not path:
        return
    path_obj = Path(path)
    if not path_obj.is_dir():
        detail = (
            " (the path exists but is not a directory)" if path_obj.exists() else ""
        )
        raise __util__.SnapshotTransferError(
            f"Destination {path} does not exist{detail}. btrfs-backup-ng "
            "does not create a configured destination: if it lives on a "
            "removable or network filesystem, it is most likely not mounted. "
            "Mount it, check the path for a typo, or create the directory "
            "yourself. Nothing was created."
        )


#: Stream v2 advisories this process has already given. A receiver that will
#: decompress the data does so for every snapshot of a chain; it is told once.
_STREAM_V2_ADVISED: set[str] = set()


def _btrfs_host_of(endpoint: Any) -> Optional[BtrfsHost]:
    """The machine ``endpoint`` runs ``btrfs`` on (``stream_v2_host``), or None
    where it runs none -- a raw store -- or cannot say, as a stand-in cannot.

    Asked by attribute: a layout's receiver (``core.layout``) passes the
    question on to the endpoint it proxies.
    """
    ask = getattr(endpoint, "stream_v2_host", None)
    if not callable(ask):
        return None
    host = ask()
    return host if isinstance(host, BtrfsHost) else None


def _require_stream_v2_support(snapshot, destination_endpoint) -> None:
    """Refuse a transfer in send stream v2, before a byte moves, where a side
    cannot do it.

    A stream is v2 when the endpoint that owns the snapshot puts
    ``--compressed-data`` on ``btrfs send`` (``send_flags``; the same flags on
    every route, an ssh:// target's own pipeline included). The side that runs
    ``btrfs send`` then needs btrfs-progs 6.0+ and Linux 6.0+, and the side
    that runs ``btrfs receive`` btrfs-progs 6.0+ (``btrfs-send(8)``;
    ``core.compressed_send``). A receiver whose kernel has no encoded writes is
    told, once, that it will decompress the data, and the transfer goes on.

    A raw SOURCE runs no send: whether its stream is v2 was decided when it was
    written, whatever this run's setting says, and is read from the stream
    itself (``stored_stream_is_v2``). That decodes the start of the stream, so
    it is read only where the answer can change something: a receiver that
    cannot take v2, or that would decompress it.
    """
    source = getattr(snapshot, "endpoint", None)
    stored_stream_is_v2 = getattr(source, "stored_stream_is_v2", None)

    problems: list[str] = []
    advisory: Optional[str] = None
    if callable(stored_stream_is_v2):
        receiver = _btrfs_host_of(destination_endpoint)
        if receiver is None:
            return
        problems = receive_problems(receiver)
        advisory = receive_kernel_advisory(receiver)
        if not problems and advisory is None:
            return
        if stored_stream_is_v2(snapshot) is not True:
            return
        advice = (
            "Upgrade btrfs-progs on the named hosts: turning compressed_data off "
            "cannot convert an existing v2 stream."
        )
    else:
        flags = getattr(source, "send_flags", None)
        if not (isinstance(flags, list) and COMPRESSED_DATA_FLAG in flags):
            return
        sender = _btrfs_host_of(source)
        if sender is not None:
            problems.extend(send_problems(sender))
        receiver = _btrfs_host_of(destination_endpoint)
        if receiver is not None:
            problems.extend(receive_problems(receiver))
            advisory = receive_kernel_advisory(receiver)
        advice = (
            "Upgrade btrfs-progs (and, where it sends, Linux) on the named hosts, "
            "or turn compressed_data off."
        )

    if advisory is not None and advisory not in _STREAM_V2_ADVISED:
        _STREAM_V2_ADVISED.add(advisory)
        logger.warning("%s", advisory)
    if not problems:
        return
    raise __util__.AbortError(
        "\n".join(
            [
                "This transfer uses send stream v2, and a side cannot do it:",
                *(f"  - {problem}" for problem in problems),
                advice,
            ]
        )
    )


def _do_direct_pipe_transfer(
    snapshot,
    destination_endpoint,
    parent,
    clones,
    send_process,
    show_progress: bool = False,
    transfer_timeout: int = DEFAULT_TRANSFER_TIMEOUT,
) -> list[int]:
    """Perform transfer using SSH direct pipe method."""
    try:
        logger.debug("Using SSH direct pipe transfer method")

        # Close the send process since we'll use direct pipe
        if send_process:
            send_process.terminate()
            send_process.wait()

        with _receiving_lock(
            destination_endpoint,
            _destination_subvolume(destination_endpoint, snapshot.get_path()),
        ):
            success = destination_endpoint.send_receive(
                snapshot,
                parent=parent,
                clones=clones,
                timeout=transfer_timeout,
                show_progress=show_progress,
            )
    except Exception as e:
        logger.error("Error during SSH direct pipe transfer: %s", e)
        raise __util__.SnapshotTransferError(f"SSH direct pipe transfer failed: {e}")

    # A clean (non-exception) failure: surface the actionable cause the endpoint
    # captured from the send/receive stderr (issue #10) so the raised error -- which
    # is what the run summary and transaction log record -- names the real reason
    # (e.g. "cannot find parent subvolume", "No space left on device") instead of a
    # generic message. Raised OUTSIDE the try so it is not re-wrapped by the except.
    if not success:
        reason = getattr(destination_endpoint, "_last_transfer_error", None)
        if reason:
            raise __util__.SnapshotTransferError(
                f"SSH direct pipe transfer failed: {reason}"
            )
        raise __util__.SnapshotTransferError("SSH direct pipe transfer failed")

    return [0, 0]


def _do_process_transfer(
    send_process,
    destination_endpoint,
    receive_process,
    is_ssh_endpoint,
    compress: str = "none",
    rate_limit: str | None = None,
    show_progress: bool = False,
    snapshot_name: str = "",
    estimated_size: int | None = None,
    stall_timeout: int = DEFAULT_STALL_TIMEOUT,
    wall_timeout: int = DEFAULT_TRANSFER_TIMEOUT,
    parent_name: str | None = None,
    processes: dict[str, Any] | None = None,
    source_uuid: str = "",
) -> list[int]:
    """Perform transfer using traditional process piping.

    Args:
        send_process: btrfs send subprocess
        destination_endpoint: Destination endpoint
        receive_process: Placeholder for receive process. The receive is
            started HERE, so the caller's variable is None; a caller that
            wants the real process afterwards -- to read what btrfs receive
            said when it failed -- passes ``processes`` and finds it there.
        processes: When given, filled with ``{"receive": <Popen>}`` as soon as
            the receive starts (on either progress path). This is what lets
            the failure report carry the receive's own words instead of only
            its exit status.
        is_ssh_endpoint: Whether destination is SSH
        compress: Compression method (none, gzip, zstd, lz4, etc.)
        rate_limit: Bandwidth limit (e.g., '10M', '1G')
        show_progress: Whether to show progress bars
        snapshot_name: Name of snapshot for progress display
        estimated_size: Estimated transfer size for progress bar

    Returns:
        List of return codes from all processes
    """
    logger.debug("Using traditional send/receive process approach")

    # Check if we can use Rich progress (no compression or rate limiting)
    # Only show Rich progress for full transfers (where we know the size)
    # For incremental transfers (estimated_size is None), skip progress display
    # since they typically complete in under a second
    use_rich_progress = (
        show_progress
        and estimated_size is not None  # Only for full transfers with known size
        and (compress == "none" or not compress)
        and not rate_limit
        and progress_utils.is_interactive()
    )

    # For incremental transfers, skip pv progress too (too fast to be useful)
    skip_progress_for_incremental = show_progress and estimated_size is None

    logger.debug(
        "Progress decision: show_progress=%s, estimated_size=%s, compress=%s, rate_limit=%s -> use_rich=%s",
        show_progress,
        estimated_size,
        compress,
        rate_limit,
        use_rich_progress,
    )

    if use_rich_progress:
        return _do_rich_progress_transfer(
            send_process,
            destination_endpoint,
            is_ssh_endpoint,
            snapshot_name,
            estimated_size,
            parent_name=parent_name,
            processes=processes,
            source_uuid=source_uuid,
        )

    pipeline_processes = []
    current_stdout = send_process.stdout

    # For incremental transfers, don't show pv progress (too fast to be useful)
    effective_show_progress = show_progress and not skip_progress_for_incremental

    try:
        # Build transfer pipeline with compression and throttling
        if compress != "none" or rate_limit or effective_show_progress:
            current_stdout, pipeline_processes = transfer_utils.build_transfer_pipeline(
                send_stdout=send_process.stdout,
                compress=compress,
                rate_limit=rate_limit,
                show_progress=effective_show_progress,
            )

        # Start receive process with potentially modified input stream. parent_name and
        # source_uuid let a raw endpoint record the incremental parent and the stream
        # identity in its .meta sidecar (btrfs ignores them).
        receive_process = destination_endpoint.receive(
            current_stdout,
            snapshot_name,
            parent_name=parent_name,
            source_uuid=source_uuid,
        )
        if processes is not None:
            processes["receive"] = receive_process
        # The receive owns that pipe now. This is the LAST handoff in the chain,
        # which is where the omission always is: keeping a copy leaves a reader
        # that never reads, so the final local stage -- pv, mbuffer or the
        # compressor -- blocks forever when the receive exits instead of taking
        # SIGPIPE. Harmless when no pipeline was built, since current_stdout is
        # then the send's own stdout and the send should see SIGPIPE too.
        transfer_utils.hand_over(current_stdout)
        if receive_process is None:
            logger.error("Failed to start receive process")
            if is_ssh_endpoint and not destination_endpoint.config.get(
                "ssh_sudo", False
            ):
                logger.error("Try using --ssh-sudo for SSH destinations")
            raise __util__.SnapshotTransferError("Receive process failed to start")
    except __util__.SnapshotTransferError:
        transfer_utils.cleanup_pipeline(pipeline_processes)
        raise
    except Exception as e:
        transfer_utils.cleanup_pipeline(pipeline_processes)
        logger.error("Failed to start receive process: %s", e)
        raise __util__.SnapshotTransferError(f"Receive process failed to start: {e}")

    # Same bound as every other transfer path, from one name. A fixed hour here
    # ends a legitimate large first sync exactly as it did on the direct pipe.
    timeout_seconds = wall_timeout
    send_reap_seconds = 30  # grace for the send to finish once the receive is done

    # Wait on the RECEIVE (the sink) first, NOT the send. The send is the producer and
    # the receive is the sink; the old code blocked on the send for up to an hour, which
    # deadlocked when the receive exited early (e.g. "subvolume already exists", ENOSPC,
    # a permission error) and a remote ``ssh btrfs send`` did not get a prompt SIGPIPE --
    # that was the hang on remote restores. A finished receive implies the send has (or
    # is about to) finish too, so this ordering is correct for the normal case as well.
    try:
        return_code_receive = transfer_utils.wait_with_progress(
            receive_process,
            stall_pids=[
                proc.pid for proc in (receive_process, send_process) if proc is not None
            ],
            stall_timeout=stall_timeout,
            wall_timeout=timeout_seconds,
            description="receive",
        )
        logger.debug(
            "Receive process completed with return code: %s", return_code_receive
        )
    except subprocess.TimeoutExpired:
        logger.error("Timeout waiting for receive process")
        _terminate_process(receive_process)
        _terminate_process(send_process)
        transfer_utils.cleanup_pipeline(pipeline_processes)
        raise __util__.SnapshotTransferError("Timeout waiting for receive process")

    if return_code_receive != 0:
        # The receive failed, so the send's consumer is gone. Do NOT wait on the send
        # (it may never see the closed pipe and would hang); terminate it now and report.
        _terminate_process(send_process)
        return_code_send = (
            send_process.returncode if send_process.returncode is not None else -1
        )
    else:
        # The receive succeeded; the send should already be done. Reap it with a short
        # grace and terminate if it somehow lingers, so a stuck send cannot hang a
        # transfer whose data is already safely received.
        try:
            return_code_send = send_process.wait(timeout=send_reap_seconds)
        except subprocess.TimeoutExpired:
            logger.warning(
                "Send process still running after the receive finished; terminating it"
            )
            _terminate_process(send_process)
            return_code_send = (
                send_process.returncode if send_process.returncode is not None else -1
            )
    logger.debug("Send process completed with return code: %s", return_code_send)

    # Wait for any intermediate pipeline processes (compress/throttle/progress).
    pipeline_return_codes = transfer_utils.wait_for_pipeline(
        pipeline_processes, timeout=timeout_seconds
    )

    return [return_code_send] + pipeline_return_codes + [return_code_receive]


def _do_rich_progress_transfer(
    send_process,
    destination_endpoint,
    is_ssh_endpoint: bool,
    snapshot_name: str,
    estimated_size: int | None,
    parent_name: str | None = None,
    processes: dict[str, Any] | None = None,
    source_uuid: str = "",
) -> list[int]:
    """Perform transfer with Rich progress bar display.

    Args:
        send_process: btrfs send subprocess
        destination_endpoint: Destination endpoint
        is_ssh_endpoint: Whether destination is SSH
        snapshot_name: Name of snapshot for progress display
        estimated_size: Estimated transfer size for progress bar

    Returns:
        List of return codes [send_rc, receive_rc]
    """
    logger.debug("Using Rich progress bar for transfer")

    # Start receive process (stderr is suppressed at the endpoint level). Building
    # the receive pipeline can raise (e.g. a raw openssl target with no passphrase
    # env now fails loud at build time); convert that to a SnapshotTransferError so
    # this path reports a clean failure with the failed-transaction audit log,
    # exactly like the non-rich transfer path.
    try:
        receive_process = destination_endpoint.receive(
            subprocess.PIPE,
            snapshot_name,
            parent_name=parent_name,
            source_uuid=source_uuid,
        )
    except Exception as e:
        logger.error("Failed to start receive process: %s", e)
        try:
            send_process.kill()
        except Exception:
            pass
        raise __util__.SnapshotTransferError(f"Receive process failed to start: {e}")
    if processes is not None:
        processes["receive"] = receive_process
    if receive_process is None:
        logger.error("Failed to start receive process")
        if is_ssh_endpoint and not destination_endpoint.config.get("ssh_sudo", False):
            logger.error("Try using --ssh-sudo for SSH destinations")
        raise __util__.SnapshotTransferError("Receive process failed to start")

    # Run transfer with Rich progress
    try:
        send_rc, receive_rc = progress_utils.run_transfer_with_progress(
            send_process=send_process,
            receive_process=receive_process,
            snapshot_name=snapshot_name or "snapshot",
            estimated_size=estimated_size,
        )
        return [send_rc, receive_rc]
    except Exception as e:
        logger.error("Error during Rich progress transfer: %s", e)
        # Try to clean up
        try:
            send_process.kill()
        except Exception:
            pass
        try:
            receive_process.kill()
        except Exception:
            pass
        raise __util__.SnapshotTransferError(f"Transfer failed: {e}")


def _log_process_errors(send_process, receive_process) -> tuple[str, str]:
    """Log stderr from send/receive processes and RETURN it as (send_err, recv_err).

    The stderr streams can only be read once, so returning what we read lets the caller
    surface the real reason (e.g. 'No space left on device', 'cannot find parent
    subvolume') in the raised error instead of losing it to the log -- callers that
    classify the failure (verify's restore test) need the message, not just a return
    code."""
    # Each process's stderr is a pipe drained on a thread from the moment it
    # started (core.transfer.StderrTail); this reads the retained tail. A
    # process built without a tail is read directly, and either way the pipe
    # is closed here rather than by garbage collection.
    send_err = transfer_utils.stderr_text(send_process)
    if send_err:
        logger.error("Send process stderr: %s", send_err)
    recv_err = transfer_utils.stderr_text(receive_process)
    if recv_err:
        logger.error("Receive process stderr: %s", recv_err)
    return send_err, recv_err


def _log_subprocess_error(e, destination_endpoint) -> None:
    """Log detailed error information from subprocess failure."""
    if hasattr(e, "stderr") and e.stderr:
        stderr = e.stderr.decode("utf-8", errors="replace")
        logger.error("Process stderr: %s", stderr)
        # Check the VALUE, not merely that the attribute exists. This read
        # `hasattr(destination_endpoint, "_is_remote")` and used the attribute's
        # presence as a stand-in for "this endpoint is remote", which worked only
        # while the attribute was set exclusively by the ssh endpoints. Now that
        # Endpoint declares it, hasattr is true for every endpoint, and a LOCAL
        # backup hitting a permission error would be told to use --ssh-sudo and
        # edit a remote sudoers file -- advice that cannot help, offered at the
        # moment someone is already debugging a failure.
        if (
            "permission denied" in stderr.lower() or "sudo" in stderr.lower()
        ) and getattr(destination_endpoint, "_is_remote", False):
            logger.error("This appears to be a permission issue")
            logger.error("For SSH destinations, use --ssh-sudo")
            logger.error(
                "Add to remote /etc/sudoers: username ALL=(ALL) NOPASSWD: /usr/bin/btrfs"
            )

    if hasattr(e, "stdout") and e.stdout:
        logger.error("Process stdout: %s", e.stdout.decode("utf-8", errors="replace"))


def _terminate_process(proc, grace: float = 5.0) -> None:
    """Stop a subprocess promptly: SIGTERM, then SIGKILL if it lingers.

    Used to tear down a producer whose consumer has already exited (e.g. a remote
    ``ssh btrfs send`` after the local ``btrfs receive`` failed early) so the transfer
    supervisor never blocks for the full timeout waiting on a process that will not
    finish on its own. Best-effort and idempotent -- safe to call on a process that has
    already exited (terminate/kill on a reaped process is a harmless no-op)."""
    if proc is None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
            proc.wait(timeout=grace)
        except Exception:  # noqa: BLE001 - best-effort teardown
            pass
    except Exception:  # noqa: BLE001 - best-effort teardown
        pass


def _cleanup_processes(send_process, receive_process) -> None:
    """Clean up subprocess pipes."""
    for pipe in [send_process, receive_process]:
        if pipe:
            try:
                if hasattr(pipe, "stdout") and pipe.stdout:
                    pipe.stdout.close()
                if hasattr(pipe, "stdin") and pipe.stdin:
                    pipe.stdin.close()
                if hasattr(pipe, "stderr") and pipe.stderr:
                    pipe.stderr.close()
            except (AttributeError, IOError) as e:
                logger.warning("Error closing pipe: %s", e)


def sync_snapshots(
    source_endpoint,
    destination_endpoint,
    keep_num_backups=0,
    no_incremental=False,
    snapshot=None,
    options=None,
    select=None,
    **kwargs,
) -> TransferResult:
    """Synchronize snapshots from source to destination.

    Args:
        source_endpoint: Source endpoint with snapshots
        destination_endpoint: Destination endpoint to receive backups
        keep_num_backups: Number of backups to retain (0 = all)
        no_incremental: If True, never use incremental transfers
        snapshot: Specific snapshot to transfer (None = use planning)
        options: Additional options dict
        select: Optional ``(source_snapshots, present_names) -> list | None``.
            With no ``snapshot``, the list it returns is planned as the
            selection; None plans everything the destination is missing.
            ``run`` passes one that leaves out what the target's own
            retention would delete straight after the transfer.
        **kwargs: Additional keyword arguments

    Returns:
        TransferResult with the transferred/failed breakdown.

    Raises:
        SnapshotTransferError: if any planned snapshot failed to transfer. The
            exception carries the TransferResult as ``err.result``.
    """
    from .planning import plan_transfer_sequence, snapshots_present_on

    logger.info(__util__.log_heading(f"  To {destination_endpoint} ..."))

    # List all source snapshots. flush_cache forces a fresh, ENRICHED enumeration (uuid /
    # received_uuid via `subvolume show`): a stale cache populated by a prior list -- then
    # appended to by snapshot()/add_snapshot(), which stores an UNENRICHED snapshot -- would
    # otherwise feed empty-uuid snapshots to the correspondence-based planner/reconcile,
    # silently degrading every transfer to a full send. The planner's identity must never
    # depend on cache-population order.
    source_snapshots = source_endpoint.list_snapshots(flush_cache=True)

    # Reconcile this destination's persistent locks against reality, using the SAME presence
    # authority as the planner (correspondence: uuid for btrfs, name for raw) so the two can
    # never disagree. A lock pins a source snapshot so retention cannot prune it while
    # a transfer to this destination still needs it. Clear the lock only for snapshots
    # CONFIRMED present on the destination; KEEP it for one not yet there (a prior transfer
    # failed/pending). Presence-based, not time-based -- a long outage never prunes a
    # needed snapshot; and a re-created snapshot (same name, new uuid) is correctly "not
    # present", so its lock is not cleared by a name coincidence.
    #
    # A PARENT pin is released whether or not the snapshot is present. It was
    # taken because the destination held the snapshot as the base of a
    # ``send -p``; once the destination no longer holds it, by its own prune
    # after an interrupted run, the pin protects nothing, since a snapshot the
    # destination does not hold cannot be the base of any incremental to it.
    # Kept, it was never released: the source kept the snapshot for ever, and
    # the catch-up selection counted the pin as a transfer that had not
    # finished and sent the snapshot again in full on every run.
    present_names = snapshots_present_on(source_snapshots, destination_endpoint)
    destination_id = destination_endpoint.get_id()
    for snap in source_snapshots:
        if destination_id in snap.parent_locks:
            source_endpoint.set_lock(snap, destination_id, False, parent=True)
        if snap.get_name() not in present_names:
            continue  # not yet on the destination -> keep its own lock
        if destination_id in snap.locks:
            source_endpoint.set_lock(snap, destination_id, False)

    logger.debug("Source snapshots found: %d", len(source_snapshots))

    # Plan: the single authority decides what to transfer, in what order, and with which
    # (correspondence-verified) parent -- so a `send -p` is only emitted for a parent the
    # destination actually holds.
    only = snapshot
    if only is None and select is not None:
        only = select(source_snapshots, present_names)
    plan = plan_transfer_sequence(
        source_snapshots,
        destination_endpoint,
        no_incremental=no_incremental,
        keep_num_backups=keep_num_backups,
        only=only,
        lineage=source_endpoint.subvolume_parents,
    )

    if not plan:
        logger.info("No snapshots need to be transferred.")
        return TransferResult()

    logger.info("Going to transfer %d snapshot(s):", len(plan))
    for snap, parent in plan:
        logger.info(
            "  %s%s", snap, f" (parent {parent.get_name()})" if parent else " (full)"
        )

    # Execute the plan (dumb executor -- no parent/ordering decisions here).
    result = _execute_transfers(
        source_endpoint,
        destination_endpoint,
        plan,
        options,
        **kwargs,
    )

    # Fail loud: any failed transfer must surface as an exception so callers
    # cannot mistake the absence of an exception for success.
    _raise_transfer_failures(result, "snapshot")
    return result


def destination_artifact_exists(destination_endpoint, name: str) -> bool:
    """Whether ``{dest}/{name}`` is already there, asked BEFORE a transfer runs.

    This is the authorship record the partial-transfer cleanups needed. A cleanup
    that deletes whatever is at the path can only be safe if something establishes
    that this run put it there, and nothing did -- see
    ``_cleanup_partial_local_subvolume`` for what that cost.

    Local destinations are stat'd directly; remote ones are asked over their own
    transport. Anything that cannot be determined returns True, i.e. "assume it
    was already there", because the failure this guards against is deleting a
    backup that was not ours and the safe answer under uncertainty is to leave it
    alone.
    """
    # A destination that lands each receive in a slot of its own (the snapper
    # layout's receiver) answers for itself: its endpoint path moves between
    # this probe and the cleanup, so a path derived here would name a
    # different place later.
    # Looked up on the TYPE: a test double built from MagicMock answers every
    # attribute with a callable, and would otherwise be asked a question it
    # never meant to answer.
    if callable(getattr(type(destination_endpoint), "_artifact_preexists", None)):
        return bool(destination_endpoint._artifact_preexists(name))
    try:
        base = str(destination_endpoint.config["path"]).rstrip("/")
        expected = f"{base}/{name}"
        if not getattr(destination_endpoint, "_is_remote", False):
            return Path(expected).exists()
        exec_remote = getattr(destination_endpoint, "_exec_remote_command", None)
        if exec_remote is None:
            return True
        return exec_remote(["test", "-e", expected], check=False).returncode == 0
    except Exception as e:
        logger.debug("Could not determine whether %s pre-existed: %s", name, e)
        return True


def _cleanup_partial_local_subvolume(
    destination_endpoint, name: str, *, created_by_this_run: bool
) -> None:
    """Best-effort removal of a partial received subvolume after a failed transfer.

    A killed or failed local ``btrfs receive`` leaves an incomplete subvolume at
    ``{dest}/{name}`` (``name`` is the received subvolume's on-disk name, i.e. the
    SOURCE basename), which the next run's skip-detection would enumerate and
    mistake for a completed backup -- silently skipping the real transfer. Remove
    it so a re-run starts clean.

    ``created_by_this_run`` is the whole safety argument, and it used to be an
    assumption stated in this docstring rather than a fact anyone had checked.
    The claim was that "skip-detection already excluded any snapshot whose name is
    present at the destination BEFORE the transfer was attempted, so anything now
    at the exact path is this failed run's partial". Skip-detection is by UUID
    CORRESPONDENCE, not by name (``planning.plan_transfer_sequence`` via
    ``Endpoint.correspondents_of``), so a destination subvolume that merely shares
    a name and has no matching ``received_uuid`` -- a backup taken by another
    tool, a manual ``btrfs receive``, a restored copy -- was planned for transfer
    and then deleted by this function when that transfer failed. With an
    ``rm -rf`` fallback behind it.

    The caller now records existence before the attempt and passes the answer in;
    ``_cleanup_partial_raw_stream`` has recorded authorship the same way all
    along, by deleting only the ``.part`` name this run generated.

    Still scoped to the EXACT single path -- never a filesystem-wide name search --
    so siblings are untouched either way.

    Only handles LOCAL btrfs destinations: SSH endpoints clean their own partials
    during the transfer, and raw destinations are handled by the raw cleanup path.
    """

    from ..endpoint.raw import RawEndpoint

    # A receiver that owns the place it received into removes exactly that
    # place and nothing else. The snapper layout's receiver points the
    # endpoint at ``.snapshots/<n>.incoming`` for a receive and back at the
    # config's subvolume afterwards, so a path built here from the endpoint's
    # current path and the snapshot's name (``<subvolume>/<name>``) could name
    # a directory of the operator's, outside ``.snapshots``, and this function
    # would have deleted it.
    if callable(getattr(type(destination_endpoint), "_cleanup_partial_local", None)):
        destination_endpoint._cleanup_partial_local(
            name, created_by_this_run=created_by_this_run
        )
        return
    if getattr(destination_endpoint, "_is_remote", False):
        return
    if isinstance(destination_endpoint, RawEndpoint):
        return
    if not created_by_this_run:
        logger.warning(
            "Not cleaning up %s at the destination: it was already there before "
            "this transfer started, so it is not this run's partial. The failed "
            "transfer left nothing to remove, or left it inside something that "
            "predates this run; inspect it before deleting anything.",
            name,
        )
        return

    try:
        base = str(destination_endpoint.config["path"]).rstrip("/")
        expected = f"{base}/{name}"
        if not Path(expected).exists():
            return
        logger.warning("Cleaning up partial local transfer artifact at %s", expected)
        try:
            sudo = __util__.sudo_argv(allow_prompt=True)
        except __util__.AbortError as e:
            logger.warning("Cannot remove the partial %s: %s", expected, e)
            return
        deleted = subprocess.run(
            [*sudo, "btrfs", "subvolume", "delete", expected],
            capture_output=True,
        )
        if deleted.returncode != 0:
            # A killed receive can leave a plain directory rather than a subvolume.
            subprocess.run([*sudo, "rm", "-rf", expected], capture_output=True)
    except Exception as cleanup_e:
        # Best-effort: never let a cleanup problem mask the original transfer error.
        logger.debug("Partial local-subvolume cleanup failed: %s", cleanup_e)


def _cleanup_this_runs_partial(
    destination_endpoint, name: str, *, created_by_this_run: bool
) -> None:
    """What a failed transfer left at a local or raw destination, removed.

    The one undo for a transfer that did not complete, whether it failed or was
    interrupted: the partial local subvolume at ``name`` if this run created it,
    and the raw ``.part`` this run wrote. A no-op for an ssh:// destination,
    which undoes its own receive inside its receive lock.
    """
    _cleanup_partial_local_subvolume(
        destination_endpoint, name, created_by_this_run=created_by_this_run
    )
    _cleanup_partial_raw_stream(destination_endpoint)


def _cleanup_partial_remote_subvolume(
    destination_endpoint, manifest, *, created_by_this_run: bool
) -> None:
    """Best-effort removal of a partial REMOTE subvolume after a failed chunked
    SSH transfer, using the endpoint's own exact-path cleaner when present.

    Scoped to the exact received path (``{dest}/{source_basename}``) by the
    underlying ``_cleanup_partial_subvolume``, which never searches by name -- so a
    sibling is never deleted. ``created_by_this_run`` is what stops the EXACT path
    being deleted when the thing at it predates the transfer; being there is not
    evidence this run wrote it. Required, with no default: a default silently
    exempted six callers inside endpoint/ssh.py while the guard read as applied.
    A no-op for endpoints without the cleaner.
    """
    cleaner = getattr(destination_endpoint, "_cleanup_partial_subvolume", None)
    if cleaner is None:
        return
    try:
        dest_path = str(destination_endpoint.config["path"])
        received_name = Path(manifest.snapshot_path).name
        cleaner(dest_path, received_name, created_by_this_run=created_by_this_run)
    except Exception as e:
        logger.debug("Partial remote-subvolume cleanup failed: %s", e)


def _cleanup_partial_raw_stream(destination_endpoint) -> None:
    """Best-effort removal of the uncommitted ``.part`` file a failed raw
    transfer left behind.

    A raw receive writes to ``<name>.part`` and is renamed to its final name
    only by ``commit_receive`` after the pipeline succeeds, so a failed transfer
    leaves an uncommitted ``.part`` file. ``discover_raw_snapshots`` already
    ignores ``.part`` files, so they can never be listed as a phantom backup --
    this deletion is hygiene, not the correctness guard. Remove ONLY the exact
    ``_pending_metadata['part_path']`` this run wrote, never the final name
    (which could be a prior good backup) and never a name pattern.
    """
    from ..endpoint.raw import RawEndpoint, SSHRawEndpoint

    if not isinstance(destination_endpoint, RawEndpoint):
        return
    pending = getattr(destination_endpoint, "_pending_metadata", None)
    if not pending:
        return
    part_path = pending.get("part_path")
    if not part_path:
        return
    try:
        if isinstance(destination_endpoint, SSHRawEndpoint):
            logger.warning(
                "Cleaning up partial remote raw stream file at %s", part_path
            )
            destination_endpoint._exec_remote_command(
                ["rm", "-f", str(part_path)], check=False
            )
        else:
            p = Path(part_path)
            if p.exists():
                logger.warning("Cleaning up partial raw stream file at %s", p)
                p.unlink()
    except Exception as e:
        logger.debug("Partial raw-stream cleanup failed for %s: %s", part_path, e)


def artifact_verdict(destination_endpoint, snapshot) -> StructureVerdict:
    """The verdict on what a receive that exited 0 left at the destination.

    Tri-state, in the shape ``verify`` already uses (``StructureVerdict``), and
    fail-safe -- a check that could not run never fails a transfer and never
    deletes anything:

    - ``ok``            a btrfs subvolume whose ``received_uuid`` equals the
                        identity the stream carried (``snapshot.stream_uuid``):
                        this IS the received copy of ``snapshot``.
    - ``invalid``       something that is provably not that copy, after a
                        receive that exited 0: not a subvolume at all, a
                        subvolume with no ``received_uuid``, or one carrying a
                        different identity. The caller fails the transfer and
                        removes the artifact under the authorship rule.
    - ``unverifiable``  the identity could not be READ -- no privilege for
                        ``btrfs subvolume show``, an unreachable host, a source
                        whose own identity was never enriched. The artifact is
                        kept and the transfer counts as successful; the verdict
                        says what was not confirmed.

    A raw destination's integrity record is the sha256 its commit seals into
    the ``.meta`` sidecar; nothing is re-hashed here. The committed stream is
    looked up in the listing the commit invalidated and judged by the
    endpoint's own structural check (an authoritative sidecar is ``ok``, a
    stream without one is ``unverifiable``), so the answer has the same shape.

    Before this, a local ``btrfs receive`` had no post-check at all: exit 0 was
    the whole verdict. A receive that exits 0 and leaves a subvolume that is
    not the received copy is the signature defect (a failed operation read as a
    clean result) one layer deeper than the exit status.
    """
    from ..endpoint.raw import RawEndpoint

    name = snapshot.get_name()
    if isinstance(destination_endpoint, RawEndpoint):
        try:
            stored = next(
                s for s in destination_endpoint.list_snapshots() if s.get_name() == name
            )
        except StopIteration:
            return StructureVerdict(
                "unverifiable",
                f"the committed stream for {name} was not in the listing taken "
                f"after the commit; nothing was verified",
            )
        except Exception as e:  # noqa: BLE001 - could not ask, never a failure
            return StructureVerdict(
                "unverifiable", f"the committed stream could not be listed: {e}"
            )
        return destination_endpoint.verify_structure(stored)

    path = _destination_subvolume(destination_endpoint, received_name_of(snapshot))
    if not getattr(destination_endpoint, "_is_remote", False):
        # Privilege-free, so it is asked first: a plain directory or a missing
        # path after a receive that exited 0 is provably not the copy. Only the
        # inode is consulted -- a subvolume root is always inode 256 -- and not
        # the mount-table walk ``is_subvolume`` adds, which _prepare treats as
        # advisory (``fs_checks = "auto"`` continues past it). A probe that
        # can be wrong about the environment must not condemn a copy.
        try:
            shape = _received_subvolume_shape(path)
        except FileNotFoundError:
            return StructureVerdict(
                "invalid", f"nothing is at {path} after a receive that exited 0"
            )
        except OSError as e:
            return StructureVerdict("unverifiable", f"could not stat {path}: {e}")
        if shape is not None:
            return StructureVerdict(
                "invalid", f"{path} is {shape} after a receive that exited 0"
            )
    ids = destination_endpoint.subvolume_identity(path)
    if ids is None:
        return StructureVerdict(
            "unverifiable",
            f"the identity of {path} could not be read (btrfs subvolume show "
            f"needs privilege, or the host could not be asked)",
        )
    received = ids.get("received_uuid", "")
    if not received:
        return StructureVerdict(
            "invalid",
            f"{path} is a subvolume with no received_uuid: not a received copy "
            f"(an interrupted receive, or something else, under this name)",
        )
    expected = getattr(snapshot, "stream_uuid", "")
    if not expected:
        return StructureVerdict(
            "unverifiable",
            f"{path} carries received_uuid {received}, but the identity of the "
            f"source snapshot is unknown (its uuid could not be read), so the "
            f"correspondence could not be confirmed",
        )
    if received != expected:
        return StructureVerdict(
            "invalid",
            f"{path} carries received_uuid {received}, not the identity the "
            f"stream carried ({expected}): it is not the received copy of {name}",
        )
    return StructureVerdict(
        "ok", f"received_uuid {received} matches the identity the stream carried"
    )


def _received_subvolume_shape(path: str) -> Optional[str]:
    """None when ``path`` has the shape of a subvolume root (a directory with
    inode 256), else what it is instead. Raises OSError when it cannot be
    stat'd -- the caller decides what that means."""
    st = os.stat(path)
    if not stat.S_ISDIR(st.st_mode):
        return "not a directory"
    if st.st_ino != 256:
        return f"a plain directory (inode {st.st_ino}), not a btrfs subvolume"
    return None


def _report_artifact_verdict(snapshot, verdict: StructureVerdict) -> None:
    """Say what the receive left, at the level its status earns."""
    name = snapshot.get_name()
    if verdict.status == "ok":
        logger.info("Received copy of %s verified: %s", name, verdict.message)
    elif verdict.status == "unverifiable":
        logger.warning(
            "Received copy of %s is unverifiable: %s. The transfer counts as "
            "successful and the data is kept; the copy was not confirmed.",
            name,
            verdict.message,
        )
    else:
        logger.error("Received copy of %s is invalid: %s", name, verdict.message)


def _cleanup_invalid_remote_subvolume(
    destination_endpoint, name: str, *, created_by_this_run: bool
) -> None:
    """Remove an ``invalid`` artifact from a REMOTE btrfs destination.

    The ssh endpoint cleans its own partials when its transfer fails, and that
    path is not reached here: the transfer succeeded and the verdict failed it
    afterwards. Same exact-path cleaner, same authorship rule. A no-op for
    endpoints without one.
    """
    if not getattr(destination_endpoint, "_is_remote", False):
        return
    cleaner = getattr(destination_endpoint, "_cleanup_partial_subvolume", None)
    if cleaner is None:
        return
    try:
        cleaner(
            str(destination_endpoint.config["path"]),
            name,
            created_by_this_run=created_by_this_run,
        )
    except Exception as e:  # noqa: BLE001 - never mask the verdict
        logger.debug("Invalid remote-artifact cleanup failed: %s", e)


def _execute_transfers(
    source_endpoint,
    destination_endpoint,
    plan,
    options,
    *,
    lock_id: Optional[str] = None,
    release_on_failure: bool = False,
    **kwargs,
) -> TransferResult:
    """Execute a pre-computed transfer plan -- a dumb executor.

    ``plan`` is a list of ``(snapshot, parent_or_None)`` pairs from
    ``planning.plan_transfer_sequence``; ALL ordering and parent decisions were made there.
    This function only moves bytes and manages the lock lifecycle: it pins the snapshot
    (and its parent) on the source and the parent's copy on the destination, takes the
    destination's lock on the copy it is about to create, sends, records the artifact
    verdict on what arrived, and on a verified success releases the pins and registers
    the snapshot at the destination;
    a failed snapshot is recorded in ``result.failed`` (never silently dropped), and any
    partial or invalid artifact is cleaned under the authorship rule.

    ``lock_id`` is the identity the pins are taken under on the source; the
    default is the destination's id, which is what every backup run has always
    written. A restore through this executor will pass its own
    (``restore:<session>``) so its pins keep reading back through ``--status``
    and ``--unlock`` unchanged.

    ``release_on_failure`` decides what a FAILED transfer leaves behind. A
    backup keeps its pin (the default, today's behaviour): retention must not
    prune a snapshot a future run still needs to send. A restore must not
    leave a persistent pin on a remote target after a failure, or that target's
    prune is blocked until someone runs ``--unlock``; it will pass True. How
    long a kept pin lives is the source endpoint's store's business: a lock
    file keeps it across runs; the directory store (ssh://, and a local
    location that carries one) keeps it for the life of the process that took
    it, released at exit and stale after its heartbeat stops.
    """
    destination_id = lock_id if lock_id is not None else destination_endpoint.get_id()
    result = TransferResult()

    # Names transferred in THIS run, to guard within-run incremental chaining: if a snapshot
    # parents off an earlier in-run transfer that FAILED, the parent is not on the destination,
    # so a ``send -p`` against it cannot apply. btrfs receive self-detects this (nonzero rc ->
    # SnapshotTransferError), but a raw target would just write bytes and commit a valid-looking
    # but UNRESTORABLE stream -- a false success. Short-circuit such a child on
    # ALL endpoint types instead.
    planned_names = {s.get_name() for s, _ in plan}
    transferred_names: set = set()

    for position, (best_snapshot, parent) in enumerate(plan):
        # After Ctrl-C this worker begins no further transfer; the rest of the
        # plan is reported as not transferred, never as delivered.
        if lifecycle.stopped_before(
            f"the transfer of {best_snapshot.get_name()}",
            later=len(plan) - position - 1,
        ):
            for snap, _ in plan[position:]:
                result.failed.append(
                    (snap, __util__.SnapshotTransferError(lifecycle.NOT_STARTED))
                )
            break
        if parent is not None:
            parent_name = parent.get_name()
            # A parent that is itself scheduled in this run must have already succeeded
            # (plan is oldest-first, executed in order) before we can chain onto it.
            if parent_name in planned_names and parent_name not in transferred_names:
                err = __util__.SnapshotTransferError(
                    f"incremental parent {parent_name} was not transferred to the "
                    f"destination (its transfer failed); refusing to send "
                    f"{best_snapshot.get_name()} against a missing parent"
                )
                logger.error("Skipping %s: %s", best_snapshot.get_name(), err)
                result.failed.append((best_snapshot, err))
                continue

        # The destination's right to create this copy, held from before the
        # authorship probe below through the commit and the cleanup of a failed
        # transfer, and released in the ``finally``. Two transfers of one
        # snapshot into one destination both read "absent, so ours" while the
        # probe ran outside any lock; the loser then failed with "File exists"
        # and its cleanup deleted the winner's committed copy. The second is
        # now refused before its stream starts, as this snapshot's failure
        # rather than the run's. Asked for AFTER the destination is known to
        # exist, as the snapper layout does: against a missing target the lock
        # would fail first and report a store that "could not be created"
        # instead of the actual condition.
        held = contextlib.ExitStack()
        try:
            _ensure_destination_exists(destination_endpoint)
            held.enter_context(
                _receiving_lock(
                    destination_endpoint,
                    _received_artifact_of(destination_endpoint, best_snapshot),
                )
            )
        except (__util__.SnapshotTransferError, __util__.AbortError) as e:
            held.close()
            logger.error("Not transferring %s: %s", best_snapshot, e)
            failure = (
                e
                if isinstance(e, __util__.SnapshotTransferError)
                else __util__.SnapshotTransferError(str(e))
            )
            result.failed.append((best_snapshot, failure))
            continue

        # Until the probe below has answered, under the lock, the copy is not
        # this run's: the safe answer under uncertainty, and the one the probe
        # itself gives when it cannot tell.
        preexisting = True
        invalid_artifact = False
        # How the block ended, for the lock's own context managers (below).
        caught: Optional[BaseException] = None
        try:
            # Asked BEFORE the transfer, because afterwards there is no way to
            # tell a partial this run wrote from a backup that was already
            # sitting there -- and under the lock, so the answer cannot change
            # beneath this run.
            preexisting = destination_artifact_exists(
                destination_endpoint, best_snapshot.get_name()
            )

            # Set locks
            source_endpoint.set_lock(best_snapshot, destination_id, True)
            if parent:
                source_endpoint.set_lock(parent, destination_id, True, parent=True)

            logger.info("Starting transfer of %s", best_snapshot)
            # A transfer that ends any way but a transfer error (handled
            # below) -- Ctrl-C, SIGTERM or SIGHUP, an unexpected exception --
            # also removes the partial it left at a local or raw destination.
            # Left there, a local partial sits at the snapshot's own name and
            # every later run refuses to remove what was there before it
            # started. An ssh:// destination does this inside its receive
            # lock (SSHEndpoint.receiving_lock). The destination's copy of the
            # parent is pinned for the span of the send, outermost, so a failed
            # receive's partial is removed before the parent is let go.
            with _destination_parent_pinned(
                destination_endpoint, parent, best_snapshot.get_name()
            ):
                with lifecycle.undo_on_failure(
                    functools.partial(
                        _cleanup_this_runs_partial,
                        destination_endpoint,
                        best_snapshot.get_name(),
                        created_by_this_run=not preexisting,
                    ),
                    unless=(__util__.SnapshotTransferError,),
                ):
                    send_snapshot(
                        best_snapshot,
                        destination_endpoint,
                        parent=parent,
                        options=options or {},
                    )
            # The receive exited 0 and the commit held. What did it leave?
            # Recorded for every transfer; only ``invalid`` fails one. A check
            # that cannot even run is ``unverifiable``: the data has landed,
            # and a post-check must not be able to turn that into a crash.
            try:
                verdict = artifact_verdict(destination_endpoint, best_snapshot)
            except Exception as check_err:  # noqa: BLE001 - never a failure
                verdict = StructureVerdict(
                    "unverifiable", f"the verdict could not be computed: {check_err}"
                )
            result.verdicts[best_snapshot.get_name()] = verdict
            _report_artifact_verdict(best_snapshot, verdict)
            if verdict.is_failure:
                invalid_artifact = True
                raise __util__.SnapshotTransferError(
                    f"the received copy of {best_snapshot.get_name()} is not "
                    f"valid: {verdict.message}"
                )
            logger.info("Transfer of %s completed successfully", best_snapshot)

            # Release locks
            source_endpoint.set_lock(best_snapshot, destination_id, False)
            if parent:
                source_endpoint.set_lock(parent, destination_id, False, parent=True)

            # Update destination
            destination_endpoint.add_snapshot(best_snapshot)
            try:
                destination_endpoint.list_snapshots()
            except Exception as e:
                logger.debug("Post-transfer snapshot list refresh failed: %s", e)

            result.transferred.append(best_snapshot)
            transferred_names.add(best_snapshot.get_name())

        except __util__.SnapshotTransferError as e:
            caught = e
            logger.error("Snapshot transfer failed for %s: %s", best_snapshot, e)
            if release_on_failure:
                logger.info("Releasing the pin on %s after the failure.", best_snapshot)
                source_endpoint.set_lock(best_snapshot, destination_id, False)
                if parent:
                    source_endpoint.set_lock(parent, destination_id, False, parent=True)
            else:
                logger.info("Keeping %s locked to prevent deletion.", best_snapshot)
            result.failed.append((best_snapshot, e))
            # Remove any partial received subvolume the failed transfer left at the
            # destination so the next run's skip-detection cannot mistake it for a
            # completed backup. Local btrfs and raw (whose distinct-per-run stream
            # file would otherwise be re-listed as a phantom backup) are cleaned
            # here; SSH btrfs endpoints clean their own partials during transfer.
            _cleanup_this_runs_partial(
                destination_endpoint,
                best_snapshot.get_name(),
                created_by_this_run=not preexisting,
            )
            if invalid_artifact:
                # A remote btrfs endpoint cleans its own partials only when its
                # transfer fails; an invalid artifact after a transfer that
                # succeeded is removed here, under the same authorship rule.
                _cleanup_invalid_remote_subvolume(
                    destination_endpoint,
                    best_snapshot.get_name(),
                    created_by_this_run=not preexisting,
                )
        except BaseException as fatal:
            caught = fatal
            # Anything else that ends the transfer -- Ctrl-C, a signal turned
            # into SystemExit, an error no handler above names -- propagates,
            # but not with the pins still on the source. A restore's pin on a
            # backup location outlives the process otherwise, and blocks that
            # location's prune until someone runs --unlock.
            if release_on_failure:
                logger.info(
                    "Releasing the pin on %s: the transfer did not finish.",
                    best_snapshot,
                )
                try:
                    source_endpoint.set_lock(best_snapshot, destination_id, False)
                    if parent:
                        source_endpoint.set_lock(
                            parent, destination_id, False, parent=True
                        )
                except Exception as release_error:  # noqa: BLE001 - the cause wins
                    logger.warning(
                        "Could not release the pin on %s: %s",
                        best_snapshot,
                        release_error,
                    )
            raise
        finally:
            # The destination lock goes last, after the cleanup a failure ran
            # above: nothing else may start creating this copy until what this
            # run left of it is gone. Released as a ``with`` statement around
            # this block would release it -- told how the block ended -- because
            # the lock's own context managers act on that: an ssh destination
            # removes the partial it received inside its lock
            # (``undo_on_failure``), and the processes a receive started are
            # stopped before the lock goes (``process_scope``). ``close()``
            # would tell them the block succeeded, and the handled failure
            # above is no longer in flight here for ``sys.exc_info`` to carry.
            if caught is None:
                held.close()
            else:
                held.__exit__(type(caught), caught, caught.__traceback__)

    # Report honestly: a "complete!" banner must not print when a transfer failed.
    if result.failed:
        logger.warning(
            __util__.log_heading(
                f"Transfers to {destination_endpoint} finished with "
                f"{len(result.failed)} failure(s); {len(result.transferred)} succeeded"
            )
        )
    else:
        logger.info(
            __util__.log_heading(f"Transfers to {destination_endpoint} complete!")
        )
    return result


# =============================================================================
# Snapper Integration Operations
# =============================================================================


def parse_min_age(min_age: str) -> timedelta:
    """Parse a min_age string like '1h', '30m', '2d' into a timedelta.

    Args:
        min_age: Age string with unit suffix (s, m, h, d, w)

    Returns:
        timedelta representing the duration

    Raises:
        ValueError: If format is invalid
    """
    if not min_age or min_age == "0":
        return timedelta(0)

    min_age = min_age.strip().lower()

    # Map of suffixes to timedelta kwargs
    units = {
        "s": "seconds",
        "m": "minutes",
        "h": "hours",
        "d": "days",
        "w": "weeks",
    }

    for suffix, kwarg in units.items():
        if min_age.endswith(suffix):
            try:
                value = int(min_age[:-1])
                return timedelta(**{kwarg: value})
            except ValueError as e:
                raise ValueError(f"Invalid min_age value: {min_age}") from e

    # Try parsing as pure number (assume seconds)
    try:
        return timedelta(seconds=int(min_age))
    except ValueError as e:
        raise ValueError(f"Invalid min_age format: {min_age}") from e


def get_snapper_snapshots_for_backup(
    scanner,
    config_name: str,
    include_types: list[str] | None = None,
    exclude_cleanup: list[str] | None = None,
    min_age: str = "0",
) -> list:
    """Get snapper snapshots that are eligible for backup.

    Args:
        scanner: SnapperScanner instance
        config_name: Snapper config name or 'auto'
        include_types: Snapshot types to include
        exclude_cleanup: Cleanup algorithms to exclude
        min_age: Minimum age before backing up

    Returns:
        List of SnapperSnapshot objects eligible for backup
    """

    if include_types is None:
        include_types = ["single", "pre", "post"]

    snapshots = scanner.get_snapshots(
        config_name,
        include_types=include_types,
        exclude_cleanup=exclude_cleanup,
    )

    # Filter by min_age
    min_age_delta = parse_min_age(min_age)
    if min_age_delta.total_seconds() > 0:
        cutoff = datetime.now() - min_age_delta
        snapshots = [s for s in snapshots if s.date <= cutoff]

    return snapshots


class _SnapperBtrfsBackup:
    """A snapper backup slot on a btrfs location: ``.snapshots/{num}/snapshot``.

    As a DESTINATION-side candidate it carries what correspondence needs: its
    ``received_uuid`` (the identity the stream that made it carried). As a
    SOURCE -- a snapper restore reads these slots back -- it is a snapshot the
    engine can send: ``get_path()`` is the subvolume on the location,
    ``endpoint`` is the endpoint that holds it (its ``send`` runs ``btrfs
    send`` there, local or remote), ``stream_uuid`` is what that send carries
    (its received_uuid, so a restored copy corresponds to the original), and
    ``time_obj`` is the snapshot's own date from ``info.xml`` for ordering.
    The number is for the operator and for the path, NEVER for identity: a
    recycled snapper number gets a new uuid, and correspondence treats it as
    the different snapshot it is.
    """

    def __init__(
        self,
        number: int,
        received_uuid: str,
        *,
        base: str = "",
        endpoint: Any = None,
        time_obj: Any = None,
    ) -> None:
        self.number = number
        self.received_uuid = received_uuid
        # What a send of THIS copy would carry: its received_uuid (it is a
        # received subvolume, so that is set). Lets the copy stand as a source
        # under the same correspondence rule as every other snapshot object.
        self.stream_uuid = received_uuid
        self.uuid = ""
        self.base = str(base).rstrip("/")
        self.endpoint = endpoint
        self.time_obj = time_obj
        self.prefix = ""
        self.locks: set = set()
        self.parent_locks: set = set()

    def get_name(self) -> str:
        # The engine's key for this snapshot: lock records, the plan's own
        # bookkeeping, the log. One path component, so nothing that joins it
        # under a destination path names a real entry there; identity itself
        # is the received_uuid, never this string.
        return f"snapshot-{self.number}"

    def get_path(self) -> str:
        return f"{self.base}/.snapshots/{self.number}/snapshot"

    def __repr__(self) -> str:
        return f"snapshot {self.number}"


_SNAPPER_UNPRIVILEGED_ATTR = "_snapper_unprivileged_shell_ok"


def _snapper_btrfs(destination_endpoint) -> str:
    """The ``btrfs`` invocation to embed in a snapper script.

    Only the btrfs verbs need privilege, so they carry ``sudo -n`` themselves instead of the
    whole script running under sudo. That keeps the destination workable under a sudoers policy
    granting nothing but ``/usr/bin/btrfs`` -- the policy this project documents, and under which
    ``sudo sh`` is refused outright.
    """
    if getattr(destination_endpoint, "_is_remote", False):
        cfg = getattr(destination_endpoint, "config", {}) or {}
        return "sudo -n btrfs" if cfg.get("ssh_sudo", False) else "btrfs"
    try:
        return " ".join([*__util__.sudo_argv(), "btrfs"])
    except __util__.AbortError as e:
        # The scripts tolerate a failing verb where they can (`|| rm -rf`, `||
        # true`), so the verb is replaced by one that fails and says why, and
        # the rest of the script still runs. _snapper_exec_shell reports the
        # reason from stderr.
        return f"sh -c {shlex.quote(f'echo {shlex.quote(str(e))} >&2; exit 127')} btrfs"


def _snapper_exec_shell(destination_endpoint, script: str, *, privileged: bool):
    """Run ``sh -c script`` on the destination, optionally wrapping the shell in sudo.

    The script is one RAW argv element: ``_exec_remote_command`` shlex.quotes every element it
    is handed (endpoint/ssh.py, endpoint/raw.py), so quoting here too would escape it twice and
    the remote shell would run the whole script as a single command name (rc 127). Words
    interpolated INSIDE the script text are the caller's to quote -- a different level.
    """
    if getattr(destination_endpoint, "_is_remote", False) and hasattr(
        destination_endpoint, "_exec_remote_command"
    ):
        argv = (
            ["sudo", "-n", "sh", "-c", script] if privileged else ["sh", "-c", script]
        )
        result = destination_endpoint._exec_remote_command(
            argv, check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        out = (
            result.stdout.decode(errors="replace")
            if getattr(result, "stdout", None)
            else ""
        )
        return getattr(result, "returncode", 1), out
    if privileged:
        try:
            argv = [*__util__.sudo_argv(), "sh", "-c", script]
        except __util__.AbortError as e:
            # The caller turns any exception into a failure logged at debug
            # level, so the reason is given here, where it is known.
            logger.error("%s", e)
            return 127, ""
    else:
        argv = ["sh", "-c", script]
    result = subprocess.run(argv, capture_output=True, text=True)
    if result.returncode == 127 and result.stderr.strip():
        # 127 is "command not found" -- the verb _snapper_btrfs stands in when
        # sudo is missing says why on stderr, which is otherwise discarded.
        logger.error("%s", result.stderr.strip().splitlines()[-1])
    return result.returncode, result.stdout


def _snapper_dest_is_user_writable(destination_endpoint) -> bool:
    """Can the connecting user manipulate the destination ``.snapshots`` tree unprivileged?

    Decides the execution mode ONCE per endpoint. The slot layout is manipulated with plain
    directory renames (``mv``) and removals, which need no privilege at all when the tree is
    reachable by the connecting user -- either because it belongs to them, or because an ACL
    grants access (``setfacl -m u:<user>:rwx``), the same mechanism snapper itself uses for
    ALLOW_USERS. Only the btrfs verbs then need sudo, and those are covered by a policy granting
    ``/usr/bin/btrfs``.

    Probing once, rather than reacting to a failure, avoids re-running a mutating script whose
    first attempt may have partially applied.
    """
    cached = getattr(destination_endpoint, _SNAPPER_UNPRIVILEGED_ATTR, None)
    if cached is not None:
        return bool(cached)

    base = str(destination_endpoint.config["path"]).rstrip("/")
    snap_dir = f"{base}/.snapshots"
    # Walk up to the deepest ancestor that exists: on a first backup .snapshots is not there
    # yet, and what matters is whether we may create it.
    probe = (
        f"d={shlex.quote(snap_dir)}; "
        'while [ ! -d "$d" ] && [ "$d" != "/" ]; do d=$(dirname "$d"); done; '
        '[ -w "$d" ] && [ -x "$d" ]'
    )
    try:
        rc, _out = _snapper_exec_shell(destination_endpoint, probe, privileged=False)
        ok = rc == 0
    except Exception as e:  # noqa: BLE001 - best-effort; fall back to the privileged path
        logger.debug("snapper writability probe failed: %s", e)
        ok = False

    if not ok:
        logger.info(
            "Destination %s is not writable by the connecting user, so the snapper slot "
            "operations need a shell under sudo. Granting access instead lets this work with "
            "sudo access to btrfs alone: sudo setfacl -m u:<user>:rwx -m d:u:<user>:rwx %s",
            snap_dir,
            snap_dir,
        )
    with contextlib.suppress(AttributeError):
        setattr(destination_endpoint, _SNAPPER_UNPRIVILEGED_ATTR, ok)
    return ok


def _snapper_run_shell(destination_endpoint, script: str):
    """Run a ``/bin/sh`` script against the destination's snapper layout, capturing output.

    Returns ``(returncode, stdout_text)``. Best-effort: never raises; a non-zero return is
    handled by the caller (enumeration degrades to fewer backups; publish raises a clean
    transfer error).

    Privilege is applied as narrowly as the destination allows. The slot layout is manipulated
    with directory renames and removals, which need no privilege when the connecting user can
    write the ``.snapshots`` tree; the btrfs verbs inside the script carry their own ``sudo -n``
    (see :func:`_snapper_btrfs`). Only when the tree is unreachable unprivileged does the whole
    shell run under sudo, which requires a sudoers policy permitting ``sh`` -- broader than the
    ``/usr/bin/btrfs`` this project documents, and therefore the fallback rather than the norm.
    """
    try:
        privileged = not _snapper_dest_is_user_writable(destination_endpoint)
        if (
            privileged
            and getattr(destination_endpoint, "_is_remote", False)
            and hasattr(destination_endpoint, "_prime_remote_sudo")
        ):
            # Only the fallback path needs a password-capable sudo; probe with btrfs, which is
            # what a btrfs-only policy actually grants (`sudo -n true` fails there and would
            # trigger pointless priming on a perfectly healthy host).
            probe = destination_endpoint._exec_remote_command(
                ["sudo", "-n", "btrfs", "--version"], check=False
            )
            if getattr(probe, "returncode", 1) != 0:
                try:
                    destination_endpoint._prime_remote_sudo()
                except Exception as e:  # noqa: BLE001 - best-effort priming
                    logger.debug("Could not prime remote sudo: %s", e)
        return _snapper_exec_shell(destination_endpoint, script, privileged=privileged)
    except Exception as e:  # noqa: BLE001 - best-effort; never crash the caller
        logger.debug("snapper shell failed: %s", e)
        return 1, ""


def _enumerate_snapper_btrfs_backups(destination_endpoint) -> list:
    """Received snapper backups on a BTRFS destination, each carrying its ``received_uuid``,
    read from ``.snapshots/{num}/snapshot`` (local or over ssh). A SINGLE privileged shell
    pass emits ``<num> <received_uuid>`` for every numeric slot holding a ``snapshot``
    subvolume with a real Received UUID -- one sudo call, not O(N) subprocesses.

    A listing that could not be made RAISES ``SnapshotTransferError``; it never reads as
    "no backups". An empty answer here makes every source look unsent: a backup would
    re-send them all as full streams into new slots, and a restore would find nothing to
    restore. The script therefore ends by printing ``END``, and output without it -- the
    shell never ran, sudo was refused, the account's login shell rejected the command --
    is a failure, as is a ``.snapshots`` directory that exists but cannot be entered. A
    missing ``.snapshots`` is a destination with no backups yet.

    One slot whose subvolume cannot be read is left out with a warning (its source is
    re-sent, which is safe); when no slot at all can be read, that is the listing
    failing, and it raises.
    """
    snap_dir = f"{str(destination_endpoint.config['path']).rstrip('/')}/.snapshots"
    quoted = shlex.quote(snap_dir)
    script = (
        # No negated bracket (`*[!0-9]*`): the command line is parsed by the
        # account's login shell first, and csh/tcsh read `!0` as a history
        # reference -- the whole command failed before sh ran. Digits are
        # checked one character at a time instead.
        'bbng_digits() { bbng_t=$1; [ -n "$bbng_t" ] || return 1; '
        'while [ -n "$bbng_t" ]; do case $bbng_t in [0123456789]*) bbng_t=${bbng_t#?};; '
        "*) return 1;; esac; done; return 0; }; "
        f"if [ -e {quoted} ]; then cd {quoted} 2>/dev/null || {{ echo NOENTER; exit 0; }}; "
        "else echo END; exit 0; fi; "
        "for n in */; do n=${n%/}; "
        'bbng_digits "$n" || continue; '
        '[ -e "$n/snapshot" ] || continue; '
        f'if show=$({_snapper_btrfs(destination_endpoint)} subvolume show "$n/snapshot" 2>/dev/null); then '
        'ru=$(printf "%s\\n" "$show" | sed -n "s/.*Received UUID:[[:space:]]*//p" | head -1); '
        'if [ -n "$ru" ] && [ "$ru" != "-" ]; then printf "%s %s\\n" "$n" "$ru"; fi; '
        'else printf "? %s\\n" "$n"; fi; '
        "done; echo END"
    )
    rc, out = _snapper_run_shell(destination_endpoint, script)
    lines = out.split("\n")
    host = destination_endpoint.config.get("hostname")
    where = f"{snap_dir} on {host}" if host else snap_dir
    if "NOENTER" in lines:
        raise __util__.SnapshotTransferError(
            f"Could not read the snapper backups in {where}: the directory exists but "
            f"cannot be entered by the account running this. Refusing to treat that as "
            f"'no backups', which would re-send every snapshot in full."
        )
    if rc != 0 or "END" not in lines:
        raise __util__.SnapshotTransferError(
            f"Could not list the snapper backups in {where} (exit {rc}). Refusing to "
            f"treat a failed listing as 'no backups', which would re-send every "
            f"snapshot in full. Run with --debug for the underlying error."
        )
    backups: list = []
    unreadable: list[str] = []
    base = str(destination_endpoint.config["path"])
    for line in lines:
        parts = line.split()
        if len(parts) == 2 and parts[0] == "?" and parts[1].isdigit():
            unreadable.append(parts[1])
        elif len(parts) == 2 and parts[0].isdigit():
            backups.append(
                _SnapperBtrfsBackup(
                    int(parts[0]),
                    parts[1],
                    base=base,
                    endpoint=destination_endpoint,
                )
            )
    if unreadable and not backups:
        raise __util__.SnapshotTransferError(
            f"Could not read any snapper backup in {where}: `btrfs subvolume show` "
            f"failed for every slot ({', '.join(unreadable)}). Refusing to treat that "
            f"as 'no backups', which would re-send every snapshot in full."
        )
    if unreadable:
        logger.warning(
            "Could not read the snapper backup(s) in slot(s) %s of %s; their sources "
            "will be sent again rather than matched.",
            ", ".join(unreadable),
            where,
        )
    return backups


def _receiving_lock(destination_endpoint, destination: str, lock_root: str = ""):
    """The destination's lock on ``destination``: the right to create that copy.

    Taken by the engine rather than inside the endpoint's transfer methods.
    Those methods are the quoting and stream-contract surface, exercised by
    unit tests that have no remote to talk to; making each of them open a
    lock would have meant every such test acquiring one. The lock belongs with
    the transaction, and the transaction is here.

    Every endpoint provides ``receiving_lock`` (one shared body, the endpoint's
    own store); the engine takes it at the three places a receive can begin:
    the transfer loop (``_execute_transfers``), a snapper slot opening
    (``SnapperLayout.open_slot``) and a snapper backup into a raw store
    (``_send_snapper_snapshot_to_raw_store``). An object with no
    ``receiving_lock`` at all -- a test's stand-in -- is passed through.

    ``lock_root``, when given, pins where the lock is written. The snapper flow
    needs it: it repoints the endpoint at ``.snapshots/<n>.incoming`` for the
    duration of a receive, and a lock that followed would be written inside the
    slot being published and renamed into place along with it.
    """
    import contextlib

    hold = getattr(destination_endpoint, "receiving_lock", None)
    if hold is None:
        return contextlib.nullcontext()
    if not lock_root:
        return hold(destination)

    @contextlib.contextmanager
    def _pinned():
        # Restored afterwards rather than left set. An endpoint that outlives
        # this call and is later pointed at a different target would otherwise
        # keep writing its locks to the old one -- a lock recorded where no
        # guard will look for it, which is the failure this whole mechanism
        # exists to remove.
        config = destination_endpoint.config
        had = "lock_root" in config
        previous = config.get("lock_root")
        config["lock_root"] = lock_root
        try:
            with hold(destination):
                yield
        finally:
            if had:
                config["lock_root"] = previous
            else:
                config.pop("lock_root", None)

    return _pinned()


class _ParentPin:
    """A destination copy known by name, in the shape ``set_lock`` reads: the
    name the pin is keyed under and the two lock sets it maintains."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.locks: set = set()
        self.parent_locks: set = set()

    def get_name(self) -> str:
        return self.name

    def __repr__(self) -> str:
        return self.name


@contextlib.contextmanager
def _destination_parent_pinned(
    destination_endpoint,
    parent,
    child_name: str,
    *,
    pin_name: Optional[str] = None,
    artifact: Optional[str] = None,
):
    """Pin, on the destination, the parent this receive chains against.

    An incremental receive applies against the destination's copy of the
    parent. Between the plan that chose it and the end of the stream, a prune
    of the destination -- another config, another process, another machine --
    was free to delete that copy: the receive then failed after sending
    everything, or a raw store committed a stream whose parent was gone. The
    destination's own pin machinery (``set_lock(..., parent=True)``) now
    records a reader pin on its copy for the span of the receive; every
    delete path re-reads the destination's pins at delete time and skips a
    pinned parent, as a source prune skips the parent a transfer reads.

    By NAME, on both counts. The pin is keyed by the copy's name (that is how
    every pin is keyed, ``sshutil.lock.snapshot_lock_name``), so a stand-in
    carrying the name records the pin a listed object would. The copy's
    presence is asked by name too (``destination_artifact_exists``, the probe
    the loop already asks about the copy it is creating), and a parent that is
    not there fails this transfer before a byte is sent. Not by uuid
    correspondence: a parent transferred earlier in this run is in the
    destination's cache as the object the transfer registered, which carries
    no ``received_uuid``, so correspondence cannot find the copy that was just
    made and would refuse the second snapshot of every chain -- while the
    planner counts an in-run parent present by name. Whether the copy at that
    name is the right one is the commit's own identity check.

    ``pin_name`` and ``artifact`` are for a copy whose pin key and path are not
    the parent's name: a snapper slot is pinned as ``snapshot-<n>`` -- the key
    prune and restore pin a slot by -- and probed at ``.snapshots/<n>/snapshot``.
    ``parent`` None is a full transfer, with nothing to pin; a destination whose
    type has no ``set_lock`` is passed through -- the snapper layout's receiver,
    whose config is snapper's own to keep or clean and whose restored parent
    sits in a freshly numbered slot, never at the parent's name; or a test's
    stand-in.

    Released on every exit, success or failure: the pin protects the receive
    and nothing after it.
    """
    # Looked up on the TYPE, as ``destination_artifact_exists`` looks up its
    # hook: the snapper layout's receiver forwards every other attribute to
    # the endpoint beneath it, and a double built from MagicMock answers any
    # name with a callable; neither is a destination that pins.
    if parent is None or not callable(
        getattr(type(destination_endpoint), "set_lock", None)
    ):
        yield
        return
    name = pin_name or parent.get_name()
    if not destination_artifact_exists(destination_endpoint, artifact or name):
        raise __util__.SnapshotTransferError(
            f"incremental parent {name} is not on the destination; refusing to "
            f"send {child_name} against a missing parent"
        )
    lock_id = f"receiving:{child_name}"
    pin = _ParentPin(name)
    destination_endpoint.set_lock(pin, lock_id, True, parent=True)
    try:
        yield
    finally:
        destination_endpoint.set_lock(pin, lock_id, False, parent=True)


def received_name_of(snapshot) -> str:
    """The name ``btrfs receive`` gives the copy of ``snapshot``.

    A receive names the subvolume it creates after the basename of the
    subvolume the stream was sent from. For a subvolume that is the basename
    of its own path (for snapper, always ``snapshot``). A stored raw stream is
    a FILE whose basename carries the stream suffixes, so the raw snapshot
    says what its stream will be received as (``received_name``); a snapshot
    without that attribute is asked its path.
    """
    own = getattr(snapshot, "received_name", None)
    if own:
        return str(own)
    return Path(str(snapshot.get_path())).name


def _destination_subvolume(destination_endpoint, source_path) -> str:
    """The subvolume path a receive of ``source_path`` will create.

    ``btrfs receive`` names the received subvolume after the SOURCE basename,
    not after the snapshot name -- for snapper that is always "snapshot", under
    ``.snapshots/<n>/``. Mirrors the derivation the transfer and verification
    paths already use, so the lock names the thing that actually collides.
    """
    from pathlib import Path as _Path

    # The endpoint's own derivation wins where it has one: it applies the same
    # path normalisation the transfer and verification use, and a second copy
    # here would be free to drift from it.
    own = getattr(destination_endpoint, "_receive_destination", None)
    if callable(own):
        return str(own(source_path))
    dest = str(destination_endpoint.config.get("path", "")).rstrip("/")
    return f"{dest}/{_Path(str(source_path)).name}"


def _received_artifact_of(destination_endpoint, snapshot) -> str:
    """The destination artifact ``snapshot`` will be received as -- what its
    receive lock is named for.

    Through ``_destination_subvolume`` from the snapshot's path where it has
    one, since the receive names the copy after the source basename and the
    endpoint may normalise; by the snapshot's name otherwise, which for a
    native snapshot is that basename. Identification never fails: a snapshot
    that could not be named for its lock would stop the loop before any lock
    was taken, and the shapes this loop is driven with vary (see
    ``sshutil.lock.snapshot_lock_name`` for the same posture).
    """
    getter = getattr(snapshot, "get_path", None)
    source_path = getter() if callable(getter) else snapshot.get_name()
    return _destination_subvolume(destination_endpoint, source_path)


def _lock_store_of(destination_endpoint: Any) -> Optional["RemoteLockManager"]:
    """The manager over the store ``destination_endpoint``'s receiving locks
    live in, or None where it has none to offer: an endpoint without a lock
    store, or a stand-in."""
    manager_of = getattr(destination_endpoint, "_receive_lock_manager", None)
    if not callable(manager_of):
        return None
    try:
        # The attribute is the endpoint's factory for its own manager; the
        # cast states what it hands out, for the callers that read the clock.
        return cast("RemoteLockManager", manager_of())
    except Exception as e:  # noqa: BLE001 - no store is an answer, reported by the caller
        logger.debug("No lock store for %s: %s", destination_endpoint, e)
        return None


def _slot_lease(destination_endpoint, destination: str):
    """The lease this process holds on ``destination``'s receiving lock -- the
    manager it was taken through and the lock's name -- or None where no lock
    of this process's covers it: an endpoint with no lock store, a stand-in,
    or the operator's opt-out. Taken as the slot opens and asked again before
    every action on the slot (``_require_slot_lease``)."""
    from ..sshutil.lock import RECEIVING_LOCK_PREFIX

    manager = _lock_store_of(destination_endpoint)
    if manager is None:
        return None
    name = f"{RECEIVING_LOCK_PREFIX}{destination}"
    holds = getattr(manager, "holds", None)
    if not callable(holds) or holds(name) is not True:
        return None
    return manager, name


def _slot_lease_lost(lease, snapshot_num, slot_dir: str) -> Optional[str]:
    """Why this run may no longer act on slot ``snapshot_num``, or None while
    its lease stands -- or where there is no lease to ask.

    The receive lock on a slot is a lease: a holder whose beat lapses past
    the stale threshold (suspended, swapped out, a long ``sudo -n``) is
    broken by the next run, which then receives into the same slot. Until
    now the lease was enforced only at the door. The stale-broken holder,
    waking, removed the slot as its own failed receive or published what was
    in it as its own copy -- the successor's partial, a read-write subvolume
    with no received_uuid (#143). So the store is asked whether the lease
    still stands immediately before each such action; a holder that lost it
    owns nothing in the slot and touches nothing. A store that cannot be
    asked is a lease that cannot be confirmed, refused the same way.
    """
    if lease is None:
        return None
    manager, name = lease
    standing = manager.is_owner(name)
    if standing is True:
        return None
    if standing is False:
        return (
            f"lost the receive lease on slot {snapshot_num} ({slot_dir}): another "
            f"run broke it as stale while this one was stalled, and holds the "
            f"slot now"
        )
    return (
        f"the receive lease on slot {snapshot_num} ({slot_dir}) could not be "
        f"confirmed: the lock store could not be read"
    )


def _require_slot_lease(lease, snapshot_num, slot_dir: str, action: str) -> None:
    """Refuse ``action`` on the slot unless this run's lease on it stands."""
    lost = _slot_lease_lost(lease, snapshot_num, slot_dir)
    if lost is not None:
        raise __util__.ReceiveLeaseLost(f"{lost}; refusing to {action} it")


def _clear_leftover_slot(destination_endpoint, snapshot_num) -> None:
    """Remove a ``.snapshots/{num}.incoming`` left by a run that is gone, and
    refuse one that may belong to a receive still in progress.

    The slot lock has just been taken, so whatever is in the slot was left by
    a holder that is no longer holding it: a run that crashed, or one whose
    lease was broken as stale. The two look alike by path; they differ by
    when the slot was last written. A receive that is still arriving keeps
    writing into ``.incoming/snapshot``. So the slot's last write is judged
    by the same clock a lease is judged by -- the store's own, read from a
    probe (``RemoteLockManager.age_of``) -- against the same threshold: a
    slot written within ``stale_after`` seconds may be a live receive and is
    refused, not removed, and this run does not receive into it either; an
    older one is a leftover and is removed; one whose age cannot be read
    cannot be told from live and is refused too.
    """
    base = f"{str(destination_endpoint.config['path']).rstrip('/')}/.snapshots"
    q = shlex.quote
    incoming_dir = f"{base}/{snapshot_num}.incoming"
    incoming_sub = f"{incoming_dir}/snapshot"
    script = (
        f"if [ -e {q(incoming_sub)} ]; then echo SUBVOL; "
        f"elif [ -e {q(incoming_dir)} ]; then echo DIR; else echo ABSENT; fi"
    )
    rc, out = _snapper_run_shell(destination_endpoint, script)
    lines = [line.strip() for line in (out or "").splitlines() if line.strip()]
    found = lines[-1] if lines else ""
    if rc != 0 or found not in ("SUBVOL", "DIR", "ABSENT"):
        raise __util__.SnapshotTransferError(
            f"could not look at {incoming_dir} before opening slot {snapshot_num}: "
            f"the destination's shell did not answer (exit {rc})"
        )
    if found == "ABSENT":
        return
    written = incoming_sub if found == "SUBVOL" else incoming_dir
    store = _lock_store_of(destination_endpoint)
    age = store.age_of(written) if store is not None else None
    # No store is no clock: the same refusal as an age that could not be read.
    if store is None or age is None:
        raise __util__.SnapshotTransferError(
            f"{incoming_dir} is there, and when it was last written could not be "
            f"read against the target's clock, so it cannot be told from a receive "
            f"still in progress; refusing to remove it or to receive into it. If no "
            f"other run is receiving into slot {snapshot_num}, remove {incoming_dir} "
            f"by hand and run again."
        )
    if age <= store.stale_after:
        raise __util__.SnapshotTransferError(
            f"{incoming_dir} was written {age}s ago, by a receive that may still be "
            f"in progress; refusing to remove it or to receive into it. A run that "
            f"is gone leaves it to age past {store.stale_after}s, after which the "
            f"next run removes it."
        )
    logger.info(
        "Removing %s, left by a run that is gone (last written %ds ago).",
        incoming_dir,
        age,
    )
    _cleanup_snapper_backup(destination_endpoint, snapshot_num, False)


def _snapper_prepare_slot(destination_endpoint, snapshot_num) -> None:
    """Create the ``.snapshots/{num}.incoming`` receive slot BELOW an existing target.

    The slot used to appear as a side effect: the transfer engine and every
    endpoint ran ``mkdir -p`` on whatever path the receive was pointed at, and
    this flow points it at the slot. When those sites were removed (a
    backup location is never created, #102) nothing created the slot
    any more, and a snapper backup to a btrfs target failed with "does not
    exist" for a directory that had only ever existed because of the defect.

    The slot is this flow's own transactional temp, so this flow creates it:
    explicitly, one component at a time, under a target that must already be
    there. There is no ``-p`` anywhere in the script, so a missing target
    cannot be rebuilt by it; it is refused with the same diagnosis every other
    path gives a missing configured destination.
    """
    base = str(destination_endpoint.config["path"]).rstrip("/")
    q = shlex.quote
    snap_dir = f"{base}/.snapshots"
    incoming_dir = f"{snap_dir}/{snapshot_num}.incoming"
    script = (
        f"[ -d {q(base)} ] || {{ echo NOTARGET; exit 3; }}; "
        f"[ -d {q(snap_dir)} ] || mkdir {q(snap_dir)} || exit 1; "
        f"[ -d {q(incoming_dir)} ] || mkdir {q(incoming_dir)} || exit 1"
    )
    rc, out = _snapper_run_shell(destination_endpoint, script)
    if rc == 3 or "NOTARGET" in (out or ""):
        raise __util__.SnapshotTransferError(
            __util__.missing_backup_location_message("Snapper backup target", base)
        )
    if rc != 0:
        raise __util__.SnapshotTransferError(
            f"Could not create the receive slot {incoming_dir} for snapshot "
            f"{snapshot_num} (shell exit {rc}): the backup user cannot write "
            f"the .snapshots tree under {base}, or the target is not there. "
            "Nothing was created."
        )


def _snapper_publish_slot(destination_endpoint, snapshot_num) -> None:
    """Publish ``.snapshots/{num}.incoming`` as ``.snapshots/{num}``, replacing an occupied slot
    (a recycled snapper number) WITHOUT a data-loss window.

    A received subvolume is read-only and cannot be renamed (``mv`` -> EROFS), and making it
    read-write would clear its ``received_uuid`` (breaking correspondence). So the swap renames
    the CONTAINING DIRECTORY (a plain dir), which relocates the subvolume WITHOUT renaming it
    and preserves ``received_uuid``: the occupied slot dir is moved aside to ``{num}.stale``,
    the incoming dir is renamed into place, and only THEN is the stale backup deleted.

    The step ordering is crash-consistent AND self-healing. First it REFUSES to touch the slot
    unless ``.incoming/snapshot`` actually exists, so a receive that produced nothing can never
    disturb a pre-existing good backup. Then the ``.stale`` slot is NEVER deleted while the
    published slot is empty, so a crash between "move aside" and "publish" cannot lose the old
    backup: a subsequent run's RECOVERY block detects that state (``.stale`` present, the
    ``{num}`` slot empty) and restores the old backup before retrying -- it only treats ``.stale``
    as deletable junk when ``{num}/snapshot`` already holds a good backup. Raises
    SnapshotTransferError on failure (the ``.incoming`` temp is left for cleanup; a pre-existing
    published backup is always recoverable, never destroyed).
    """
    base = f"{str(destination_endpoint.config['path']).rstrip('/')}/.snapshots"
    q = shlex.quote
    btrfs = _snapper_btrfs(destination_endpoint)
    final_dir = f"{base}/{snapshot_num}"
    incoming_dir = f"{base}/{snapshot_num}.incoming"
    stale_dir = f"{base}/{snapshot_num}.stale"
    script = (
        "set -e; "
        # GUARD: the new backup MUST be present to publish. If the receive produced no subvol,
        # abort BEFORE touching the occupied slot -- a bad/missing incoming can never disturb a
        # pre-existing good backup.
        f'[ -e {q(incoming_dir)}/snapshot ] || {{ echo "incoming snapshot missing" >&2; exit 1; }}; '
        # RECOVERY from a prior crashed publish: NEVER blindly delete ``.stale`` -- it may hold
        # the ONLY copy of the old backup (a crash after moving it aside but before the new one
        # was published). If the slot already has a good backup, ``.stale`` is deletable junk;
        # otherwise the slot is empty and ``.stale`` holds the old backup, so restore it.
        f"if [ -e {q(stale_dir)} ]; then "
        f"if [ -e {q(final_dir)}/snapshot ]; then "
        f"{btrfs} subvolume delete {q(stale_dir)}/snapshot >/dev/null 2>&1 || true; "
        f"rm -rf {q(stale_dir)} 2>/dev/null || true; "
        f"else rm -rf {q(final_dir)} 2>/dev/null || true; mv {q(stale_dir)} {q(final_dir)}; fi; "
        "fi; "
        # Move an occupied slot ASIDE (dir rename preserves the read-only subvol + received_uuid).
        f"if [ -e {q(final_dir)} ]; then mv {q(final_dir)} {q(stale_dir)}; fi; "
        f"mv {q(incoming_dir)} {q(final_dir)}; "  # publish the new backup (dir rename)
        # Now that the new backup is in place, delete the moved-aside stale one (if any).
        f"if [ -e {q(stale_dir)}/snapshot ]; then "
        f"{btrfs} subvolume delete {q(stale_dir)}/snapshot >/dev/null 2>&1 || true; fi; "
        f"rm -rf {q(stale_dir)} 2>/dev/null || true"
    )
    rc, _out = _snapper_run_shell(destination_endpoint, script)
    if rc != 0:
        raise __util__.SnapshotTransferError(
            f"Failed to publish snapshot {snapshot_num} into its .snapshots slot"
        )


class _SnapperBtrfsDestView:
    """Presents the received snapper backups on a BTRFS destination to the shared planner so it
    decides skip + parent by CORRESPONDENCE (``received_uuid == source.stream_uuid``) instead
    of the brittle snapper-number scan. ``correspondent_of`` is the production
    ``Endpoint.correspondent_of`` bound verbatim, so this view can never drift from the real
    correspondence logic; only the enumeration (the numbered layout) is view-specific.
    """

    def __init__(self, destination_endpoint) -> None:
        from ..endpoint.common import Endpoint

        self._snaps = _enumerate_snapper_btrfs_backups(destination_endpoint)
        # Bind the real primitive to this instance (avoids a module-level Endpoint import /
        # circular dependency).
        self.correspondent_of = Endpoint.correspondent_of.__get__(self)
        # The batch form, bound for the same reason and from the same source.
        # The planner asks for all correspondents in ONE listing now (issue
        # #106); binding only the singular form left this view without the
        # method the planner calls, which is an AttributeError on every
        # snapper-to-btrfs backup rather than a slow one.
        self.correspondents_of = Endpoint.correspondents_of.__get__(self)

    def list_snapshots(self, flush_cache: bool = False) -> list:
        return list(self._snaps)


def _snapper_dest_view(destination_endpoint):
    """A destination view the shared planner can query via ``correspondent_of``. Raw targets
    already enumerate their snapper backups by sidecar name (name correspondence works
    directly), so the real endpoint is returned; btrfs targets use the numbered-layout view.
    """
    from ..endpoint.raw import RawEndpoint

    if isinstance(destination_endpoint, RawEndpoint):
        return destination_endpoint
    return _SnapperBtrfsDestView(destination_endpoint)


def _snapper_info_xml_bytes(snapper_snapshot) -> Optional[bytes]:
    """The source snapshot's own ``info.xml``, verbatim, or None when it has
    none. Not every snapper snapshot has one, and that is not an error."""
    info_xml_src = snapper_snapshot.info_xml_path
    if not info_xml_src.exists():
        return None
    return info_xml_src.read_bytes()


def _write_info_xml(destination_endpoint, slot_dir: str, content: bytes) -> bool:
    """Write ``content`` as ``{slot_dir}/info.xml`` on the destination.

    The one writer for a snapper slot's metadata, in both directions: a backup
    hands it the source snapshot's info.xml verbatim, a restore hands it the
    backup's info.xml renumbered for the slot it lands in. ``slot_dir`` is the
    slot being filled -- the ``.incoming`` directory, so the rename that
    publishes the slot carries its metadata with it and no published slot is
    ever without.

    Returns whether the file was written. A failure is logged here, with what
    it means, and reported to the caller: the layout does not publish a slot
    without its info.xml, because snapper does not list such a slot and a
    restore that ended with one reported success for a copy snapper could
    not see.
    """
    is_remote = getattr(destination_endpoint, "_is_remote", False)
    try:
        if is_remote and hasattr(destination_endpoint, "_exec_remote_command"):
            destination_endpoint._exec_remote_command(
                ["tee", f"{slot_dir}/info.xml"],
                input=content,
                check=True,
                stdout=subprocess.DEVNULL,
            )
        else:
            # Try the plain write FIRST, whatever our uid. Assuming "not root =>
            # must sudo" broke every non-root backup under the sudoers policy this
            # project documents (NOPASSWD limited to /usr/bin/btrfs), where the
            # shell-out is refused outright -- measured on a real host, where the
            # destination slot was owned by the running user and a plain copy
            # would have succeeded. That rule lives in __util__._privileged_fs.
            __util__.privileged_write_bytes(Path(slot_dir) / "info.xml", content)
        logger.debug("Placed info.xml at %s", slot_dir)
        return True
    except Exception as e:
        logger.warning(
            "Failed to place info.xml at %s: %s. The snapshot itself is intact; "
            "its snapper metadata (description, type, userdata) will be missing "
            "when the slot is listed, and snapper does not list a slot without "
            "an info.xml.",
            slot_dir,
            e,
        )
        return False


def _cleanup_snapper_backup(destination_endpoint, snapshot_num, is_raw) -> None:
    """Remove ONLY this run's transactional temp artifacts -- NEVER a published backup.

    For btrfs the temp is the ``.snapshots/{num}.incoming`` slot (a received, read-only
    subvolume -> ``btrfs subvolume delete`` before removing the dir); the published
    ``.snapshots/{num}/snapshot`` is deliberately never touched, so a failed transfer can never
    destroy a pre-existing good backup (the data-loss guard). For raw, the uncommitted ``.part``.
    """
    if is_raw:
        # A failed raw transfer leaves an uncommitted ".part" file (atomic writes keep it out
        # of discovery); remove it so partials do not accumulate.
        _cleanup_partial_raw_stream(destination_endpoint)
        return

    base = f"{str(destination_endpoint.config['path']).rstrip('/')}/.snapshots"
    q = shlex.quote
    btrfs = _snapper_btrfs(destination_endpoint)
    incoming_dir = f"{base}/{snapshot_num}.incoming"
    incoming_sub = f"{incoming_dir}/snapshot"
    script = (
        f"if [ -e {q(incoming_sub)} ]; then "
        f"{btrfs} subvolume delete {q(incoming_sub)} >/dev/null 2>&1 || "
        f"rm -rf {q(incoming_sub)}; fi; "
        f"rm -rf {q(incoming_dir)} 2>/dev/null || true"
    )
    _snapper_run_shell(destination_endpoint, script)


def _local_snapper_writer_lock(destination_endpoint, subject: str):
    """The snapper layout's writer lock for a LOCAL btrfs destination, or a
    no-op for a raw or remote one.

    A remote target has the per-slot receive lock its lock store gives it; a
    local one had nothing, so two ``snapper backup`` runs into one target
    both opened slot n and the second removed the first's in-flight
    ``.incoming`` as a crashed run's leftover. The lock is the one a restore
    into a config holds (``SnapperLayout.writer_lock``): one writer at a time
    below a ``.snapshots`` tree, whichever direction it writes in.
    """
    import contextlib

    from ..endpoint.raw import RawEndpoint

    if isinstance(destination_endpoint, RawEndpoint) or getattr(
        destination_endpoint, "_is_remote", False
    ):
        return contextlib.nullcontext()
    from .layout import SnapperLayout

    return SnapperLayout(destination_endpoint).writer_lock(subject)


def _send_snapper_snapshot_to_raw_store(
    source_wrapper,
    destination_endpoint,
    parent_wrapper,
    options: dict,
    base_path: str,
) -> None:
    """A snapper backup into a raw store: one stream file, named by the backup
    name, written under the stream's receive lock.

    The raw counterpart of the slot lifecycle ``SnapperLayout`` runs for a
    btrfs target. Raw has no slot to open, and this flow does not pass through
    the transfer loop, so this is the one place its receive lock is taken --
    under the name the stream is stored and pruned by. The destination is
    checked first for the reason the layout checks it before its slot lock:
    against a missing target the lock would fail first and report a store
    that could not be created instead of the actual condition. Compression
    and encryption are intrinsic to the raw endpoint, so the pipeline's own
    compression is switched off here rather than applied twice.
    """
    _ensure_destination_exists(destination_endpoint)
    raw_options = dict(options)
    raw_options["compress"] = "none"
    with _receiving_lock(
        destination_endpoint,
        f"{base_path.rstrip('/')}/{source_wrapper.get_name()}",
    ):
        # The parent stream is a raw backup named as the parent snapshot is,
        # so the store resolves it by name, as its own correspondence rule does.
        with _destination_parent_pinned(
            destination_endpoint, parent_wrapper, source_wrapper.get_name()
        ):
            send_snapshot(
                source_wrapper,
                destination_endpoint,
                parent=parent_wrapper,
                options=raw_options,
            )


def send_snapper_snapshot(
    snapper_snapshot,
    destination_endpoint,
    parent_snapper_snapshot=None,
    options: dict | None = None,
    writer_lock_held: bool = False,
) -> None:
    """Send a snapper snapshot to a destination endpoint.

    btrfs targets receive into ``{base}/.snapshots/{num}`` so the sent
    ``snapshot`` subvolume lands as ``.snapshots/{num}/snapshot`` alongside an
    ``info.xml``, matching snapper's on-disk layout. Raw targets write a single
    stream file named by the backup name. Both route through the standard
    ``send_snapshot`` pipeline, so ssh:// and raw+ssh:// work transparently.

    Args:
        snapper_snapshot: SnapperSnapshot object to send
        destination_endpoint: Destination Endpoint (its config["path"] is the base)
        parent_snapper_snapshot: Optional parent for incremental transfer
        options: Transfer options (compress, show_progress, rate_limit)
        writer_lock_held: The caller already holds the destination's writer
            lock for a longer span (``sync_snapper_snapshots`` holds it for
            the whole sync); otherwise it is taken here around the slot.

    Raises:
        SnapshotTransferError: If transfer fails, or another process is
            writing snapper backups into this destination.
    """
    from ..endpoint.raw import RawEndpoint

    if options is None:
        options = {}

    snapshot_num = snapper_snapshot.number
    is_raw = isinstance(destination_endpoint, RawEndpoint)
    base_path = str(destination_endpoint.config["path"])
    if not writer_lock_held:
        try:
            held = _local_snapper_writer_lock(
                destination_endpoint, f"Snapper backup into {base_path}"
            )
            held.__enter__()
        except RuntimeError as e:
            raise __util__.SnapshotTransferError(
                f"{e}. Nothing was sent to {base_path}."
            ) from e
        try:
            return send_snapper_snapshot(
                snapper_snapshot,
                destination_endpoint,
                parent_snapper_snapshot=parent_snapper_snapshot,
                options=options,
                writer_lock_held=True,
            )
        finally:
            held.__exit__(None, None, None)

    # Presence/skip is decided by the caller via correspondence (received_uuid for btrfs, name
    # for raw) -- NOT the snapper number, which is reused after a prune. So there is no
    # number-based skip here; the caller only sends snapshots the planner selected.

    parent_num = parent_snapper_snapshot.number if parent_snapper_snapshot else None
    if parent_snapper_snapshot:
        logger.info(
            "Sending snapshot %d (incremental from %d) ...", snapshot_num, parent_num
        )
    else:
        logger.info("Sending snapshot %d (full) ...", snapshot_num)

    transfer_start = time.monotonic()
    log_transaction(
        action="snapper_backup",
        status="started",
        source=str(snapper_snapshot.subvolume_path),
        destination=base_path,
        snapshot=str(snapshot_num),
        parent=str(parent_num) if parent_num else None,
    )

    # Wrap the snapper snapshots so the standard send/receive pipeline can carry
    # them (the wrapper's source is a LocalEndpoint on the snapper subvolume).
    source_wrapper = _create_snapper_snapshot_wrapper(
        snapper_snapshot, destination_endpoint
    )
    parent_wrapper = (
        _create_snapper_snapshot_wrapper(parent_snapper_snapshot, destination_endpoint)
        if parent_snapper_snapshot
        else None
    )

    try:
        if is_raw:
            # Raw targets have no subvolumes: one stream file named by the
            # backup name, written under its receive lock by the raw
            # counterpart of the layout below.
            _send_snapper_snapshot_to_raw_store(
                source_wrapper, destination_endpoint, parent_wrapper, options, base_path
            )
        else:
            # btrfs targets: a TRANSACTIONAL receive through the snapper layout,
            # the same object a snapper restore lands in. The stream lands in
            # .snapshots/{num}.incoming and is published as .snapshots/{num}
            # by renaming the directory, with its info.xml already inside. A
            # mid-flight failure only ever leaves the .incoming temp, which the
            # layout abandons -- it can never touch a pre-existing good backup
            # -- and a recycled snapper number (occupied slot, new uuid) is
            # replaced without a data-loss window (see _snapper_publish_slot).
            from .layout import SnapperLayout

            layout = SnapperLayout(destination_endpoint)
            # The parent slot is pinned under the name prune and restore pin a
            # slot by, ``snapshot-<n>``, and probed where its subvolume lives.
            # Pinned BEFORE the slot is opened, because the endpoint writes
            # its pins at ``path``, which the open slot points at ``.incoming``
            # until the publish or abandon that precedes the release.
            with _destination_parent_pinned(
                destination_endpoint,
                parent_wrapper,
                source_wrapper.get_name(),
                pin_name=f"snapshot-{parent_num}",
                artifact=f".snapshots/{parent_num}/snapshot",
            ):
                layout.open_slot(snapshot_num)
                try:
                    send_snapshot(
                        source_wrapper,
                        destination_endpoint,
                        parent=parent_wrapper,
                        options=options,
                    )
                    layout.publish(info_xml=_snapper_info_xml_bytes(snapper_snapshot))
                except BaseException:
                    layout.abandon()
                    raise

        # Metadata sidecar (endpoint-aware; carries original_xml for restore).
        _write_snapper_metadata(
            snapper_snapshot, destination_endpoint, source_wrapper.get_name()
        )

        duration = time.monotonic() - transfer_start
        log_transaction(
            action="snapper_backup",
            status="completed",
            source=str(snapper_snapshot.subvolume_path),
            destination=base_path,
            snapshot=str(snapshot_num),
            parent=str(parent_num) if parent_num else None,
            duration_seconds=duration,
        )
        logger.info(
            "Snapshot %d transferred successfully (%.1fs)", snapshot_num, duration
        )

    except Exception as e:
        duration = time.monotonic() - transfer_start
        log_transaction(
            action="snapper_backup",
            status="failed",
            source=str(snapper_snapshot.subvolume_path),
            destination=base_path,
            snapshot=str(snapshot_num),
            parent=str(parent_num) if parent_num else None,
            duration_seconds=duration,
            error=str(e),
        )
        if is_raw:
            # A btrfs slot was abandoned by the layout above; a raw target's
            # uncommitted ``.part`` is this run's temp to remove.
            _cleanup_snapper_backup(destination_endpoint, snapshot_num, is_raw)
        logger.error("Failed to transfer snapshot %d: %s", snapshot_num, e)
        raise __util__.SnapshotTransferError(
            f"Failed to transfer snapshot {snapshot_num}: {e}"
        )


def _create_snapper_snapshot_wrapper(snapper_snapshot, destination_endpoint=None):
    """Create a Snapshot wrapper for a snapper snapshot.

    This creates a __util__.Snapshot object that points to the snapper
    snapshot's actual subvolume path, allowing it to be used with the
    standard send/receive infrastructure.

    Args:
        snapper_snapshot: SnapperSnapshot object
        destination_endpoint: Destination endpoint; its configured
            timestamp_format is applied to the backup name (default when None)

    Returns:
        __util__.Snapshot wrapper object with a local source endpoint
    """
    from ..endpoint.local import LocalEndpoint

    # The backup name follows the format: {config}-{number}-{date}, honoring the
    # destination's configured timestamp_format (default when no endpoint given).
    date_format = (
        destination_endpoint.config.get("timestamp_format")
        if destination_endpoint is not None
        else None
    )
    backup_name = snapper_snapshot.get_backup_name(date_format)

    # Parse the date from snapper snapshot
    time_obj = snapper_snapshot.date.timetuple()

    # Create a LOCAL source endpoint for the snapper snapshot
    # This is critical - the send() method requires config["source"] to be set
    source_endpoint = LocalEndpoint(
        config={
            "source": snapper_snapshot.subvolume_path,
            "path": snapper_snapshot.subvolume_path.parent,
            "snap_prefix": "",
            # `btrfs send` runs from THIS endpoint; the setting was threaded to
            # the destination, the endpoint the commands build.
            "compressed_data": bool(
                destination_endpoint.config.get("compressed_data", False)
                if destination_endpoint is not None
                else False
            ),
        }
    )

    # Create wrapper - use the snapper subvolume path as the location's parent
    # and the backup name as the snapshot's native (remembered) name, so every
    # consumer -- transfer, metadata, correspondence keys -- sees the one
    # string rendered here rather than re-deriving it.
    wrapper = __util__.Snapshot(
        location=snapper_snapshot.subvolume_path.parent,
        prefix="",  # No prefix - we use the full backup name
        endpoint=source_endpoint,
        time_obj=time_obj,
        name=backup_name,
    )

    # Only get_path needs an override: the snapper subvolume does not live at
    # location/name. Use setattr to avoid type checker complaints.
    setattr(wrapper, "_snapper_path", snapper_snapshot.subvolume_path)

    def get_path_override():
        return getattr(wrapper, "_snapper_path")

    wrapper.get_path = get_path_override

    # Enrich the wrapper's btrfs uuid / received_uuid (sudo-escalated `subvolume show` via the
    # source endpoint, as list_snapshots does) so the correspondence-based planner can
    # identify this snapshot on the destination by received_uuid -- NOT by the snapper number,
    # which snapper reuses after a prune. get_path() is overridden to the snapper subvolume,
    # so _load_subvolume_ids_into inspects the right path. Best-effort (empty on failure).
    source_endpoint._load_subvolume_ids_into([wrapper])

    return wrapper


def _write_snapper_metadata(
    snapper_snapshot, destination_endpoint, backup_name: str
) -> None:
    """Write snapper metadata file to destination.

    Args:
        snapper_snapshot: SnapperSnapshot object
        destination_endpoint: Destination endpoint
        backup_name: The name the backup was actually written under -- the ONE
            string rendered when the transfer wrapper was built. Re-rendering
            it here from the destination's timestamp_format named the sidecar
            after a format that may since have changed, splitting the metadata
            from its stream.
    """
    from ..snapper.metadata import BackupMetadata, save_backup_metadata

    # Read original info.xml content
    try:
        original_xml = snapper_snapshot.info_xml_path.read_text()
    except Exception as e:
        logger.warning("Could not read original info.xml: %s", e)
        original_xml = ""

    # Create backup metadata
    backup_meta = BackupMetadata.from_snapper_metadata(
        config_name=snapper_snapshot.config_name,
        metadata=snapper_snapshot.metadata,
        original_xml=original_xml,
    )

    # Metadata file path at destination, from the name the backup actually used
    dest_path = Path(destination_endpoint.config["path"])
    meta_file = dest_path / f"{backup_name}.snapper-meta.json"

    # Check if destination is remote (SSH)
    is_remote = (
        hasattr(destination_endpoint, "_is_remote") and destination_endpoint._is_remote
    )

    if is_remote:
        # For SSH destinations, write via remote command
        _write_remote_metadata(destination_endpoint, meta_file, backup_meta)
    else:
        # For local destinations, write directly
        save_backup_metadata(meta_file, backup_meta)
        logger.debug("Wrote snapper metadata to %s", meta_file)


def _write_remote_metadata(endpoint, meta_path: Path, metadata) -> None:
    """Write metadata file to remote SSH destination.

    Args:
        endpoint: SSH endpoint
        meta_path: Remote path for metadata file
        metadata: BackupMetadata object
    """
    import json
    from dataclasses import asdict

    # Convert metadata to JSON
    json_content = json.dumps(asdict(metadata), indent=2)

    # Write via SSH
    if hasattr(endpoint, "_exec_remote_command"):
        # Use echo with heredoc-style input
        cmd = ["tee", str(meta_path)]
        try:
            endpoint._exec_remote_command(
                cmd,
                input=json_content.encode("utf-8"),
                check=True,
                stdout=subprocess.DEVNULL,
            )
            logger.debug("Wrote remote snapper metadata to %s", meta_path)
        except Exception as e:
            logger.warning("Failed to write remote metadata: %s", e)
    else:
        logger.warning("Cannot write metadata to remote - endpoint lacks remote exec")


def sync_snapper_snapshots(
    scanner,
    config_name: str,
    destination_endpoint,
    snapper_config=None,
    options: dict | None = None,
    select=None,
) -> int:
    """Synchronize snapper snapshots to a destination.

    This is the main entry point for backing up snapper-managed snapshots.
    It discovers snapper snapshots, determines which need to be backed up,
    and transfers them with metadata preservation.

    Backup layout mirrors snapper:
        {destination}/.snapshots/{num}/snapshot
        {destination}/.snapshots/{num}/info.xml

    Args:
        scanner: SnapperScanner instance
        config_name: Snapper config name
        destination_endpoint: Destination Endpoint (its config["path"] is the backup base)
        snapper_config: Optional SnapperSourceConfig with filtering options
        options: Additional transfer options
        select: Optional ``(missing) -> list | None``: given the eligible
            snapper snapshots the destination does not hold, the subset to
            plan; None plans all of them. ``run`` passes one that leaves out
            what the destination's own retention would delete straight after
            the transfer (``cli.run._snapper_catch_up_selector``).

    Returns:
        Number of snapshots transferred (on full success).

    Raises:
        SnapshotTransferError: if any eligible snapshot failed to transfer. The
            exception carries a TransferResult as ``err.result`` (transferred vs
            failed) so the caller reports a non-zero exit and accurate counts.
    """
    if options is None:
        options = {}

    logger.info(__util__.log_heading(f"Syncing snapper config '{config_name}'"))

    # Get filtering options from snapper_config or use defaults
    include_types = ["single", "pre", "post"]
    exclude_cleanup = []
    min_age = "1h"

    if snapper_config:
        include_types = snapper_config.include_types
        exclude_cleanup = snapper_config.exclude_cleanup
        min_age = snapper_config.min_age

    # Get eligible snapshots
    snapper_snapshots = get_snapper_snapshots_for_backup(
        scanner,
        config_name,
        include_types=include_types,
        exclude_cleanup=exclude_cleanup,
        min_age=min_age,
    )

    if not snapper_snapshots:
        logger.info("No snapper snapshots found for backup")
        return 0

    logger.info("Found %d snapper snapshot(s) to consider", len(snapper_snapshots))

    # One writer into a local target for the whole sync: what the destination
    # holds is read once below, and every slot this run opens is decided from
    # that reading. A second sync started meanwhile is refused with the reason.
    base_path = str(destination_endpoint.config["path"])
    try:
        held = _local_snapper_writer_lock(
            destination_endpoint, f"Snapper backup into {base_path}"
        )
        held.__enter__()
    except RuntimeError as e:
        raise __util__.SnapshotTransferError(
            f"{e}. Nothing was sent to {base_path}."
        ) from e
    try:
        return _sync_snapper_snapshots_locked(
            destination_endpoint, snapper_snapshots, options, select
        )
    finally:
        held.__exit__(None, None, None)


def _sync_snapper_snapshots_locked(
    destination_endpoint, snapper_snapshots: list, options: dict, select
) -> int:
    """The body of ``sync_snapper_snapshots``, with the destination's writer
    lock held for a local target."""

    # Decide skip + parent by CORRESPONDENCE via the shared planner (received_uuid for btrfs,
    # name for raw) instead of the brittle snapper-number scan: a recycled snapper number gets
    # a new uuid, so it is correctly "absent" and re-sent; and snapper->raw now gets
    # incrementals. Each snapper snapshot is wrapped as a uuid-enriched Snapshot; the planner
    # also projects in-run transfers, so a fresh full history is a tight incremental chain
    # (P3b-1), not all-full sends.
    from .planning import plan_transfer_sequence, snapshots_present_on

    wrappers = [
        _create_snapper_snapshot_wrapper(s, destination_endpoint)
        for s in snapper_snapshots
    ]
    snapper_by_wrapper_name = {
        w.get_name(): s for w, s in zip(wrappers, snapper_snapshots)
    }
    dest_view = _snapper_dest_view(destination_endpoint)
    only = None
    if select is not None:
        # The same presence authority the planner uses (correspondence), so
        # "missing" here is what the planner would send.
        present = snapshots_present_on(wrappers, dest_view)
        missing = [
            snapper_by_wrapper_name[w.get_name()]
            for w in wrappers
            if w.get_name() not in present
        ]
        chosen = select(missing)
        if chosen is not None:
            chosen_ids = {id(s) for s in chosen}
            only = [
                w
                for w in wrappers
                if id(snapper_by_wrapper_name[w.get_name()]) in chosen_ids
            ]
    plan = plan_transfer_sequence(
        wrappers,
        dest_view,
        only=only,
        lineage=lambda path: wrappers[0].endpoint.subvolume_parents(path),
    )

    if not plan:
        logger.info("All snapper snapshots already backed up")
        return 0

    logger.info("Transferring %d snapshot(s):", len(plan))
    for w, _ in plan:
        logger.info("  %d", snapper_by_wrapper_name[w.get_name()].number)

    # Transfer snapshots. Mirror the executor's within-run-chaining safety (P3b-1): if an
    # in-run parent's transfer FAILED, its dependent incremental cannot apply -- a raw target
    # would otherwise commit a false-success, unrestorable stream -- so short-circuit it.
    planned_names = {w.get_name() for w, _ in plan}
    transferred_names: set = set()
    result = TransferResult()
    for i, (w, parent_w) in enumerate(plan, 1):
        snap = snapper_by_wrapper_name[w.get_name()]
        # As in the executor: after Ctrl-C no further snapshot is begun.
        if lifecycle.stopped_before(
            f"the transfer of snapper snapshot {snap.number}", later=len(plan) - i
        ):
            for rest, _ in plan[i - 1 :]:
                result.failed.append(
                    (
                        snapper_by_wrapper_name[rest.get_name()],
                        __util__.SnapshotTransferError(lifecycle.NOT_STARTED),
                    )
                )
            break
        if (
            parent_w is not None
            and parent_w.get_name() in planned_names
            and parent_w.get_name() not in transferred_names
        ):
            parent_num = snapper_by_wrapper_name[parent_w.get_name()].number
            err = __util__.SnapshotTransferError(
                f"incremental parent (snapshot {parent_num}) was not transferred; "
                f"refusing to send snapshot {snap.number} against a missing parent"
            )
            logger.error("Skipping snapshot %d: %s", snap.number, err)
            result.failed.append((snap, err))
            continue
        parent = snapper_by_wrapper_name.get(parent_w.get_name()) if parent_w else None
        try:
            logger.info("[%d/%d] Snapshot %d", i, len(plan), snap.number)
            send_snapper_snapshot(
                snap,
                destination_endpoint,
                parent_snapper_snapshot=parent,
                options=options,
                writer_lock_held=True,
            )
            result.transferred.append(snap)
            transferred_names.add(w.get_name())
        except __util__.SnapshotTransferError as e:
            logger.error("Failed to transfer snapshot %d: %s", snap.number, e)
            result.failed.append((snap, e))
            # Continue attempting the remaining snapshots; the failure is recorded
            # and surfaced below so it is never silently dropped.

    logger.info("")
    logger.info("Sync complete: %d/%d transferred", result.transferred_count, len(plan))

    # Fail loud: if any snapshot failed, raise with the breakdown attached so the
    # caller reports a non-zero exit / failure notification instead of exit 0.
    _raise_transfer_failures(result, "snapper snapshot")

    return result.transferred_count


def _list_snapper_backups_at_destination(endpoint) -> set[str]:
    """List snapper backup names at destination.

    Looks for .snapper-meta.json files to identify snapper backups.

    Args:
        endpoint: Destination endpoint

    Returns:
        Set of backup names (without .snapper-meta.json suffix)
    """
    dest_path = Path(endpoint.config["path"])
    backup_names = set()

    is_remote = hasattr(endpoint, "_is_remote") and endpoint._is_remote

    if is_remote:
        # List remote directory
        if hasattr(endpoint, "_exec_remote_command"):
            result = endpoint._exec_remote_command(
                ["ls", "-1", str(dest_path)],
                check=False,
            )
            if result.returncode == 0:
                for name in result.stdout.decode().strip().split("\n"):
                    if name.endswith(".snapper-meta.json"):
                        backup_names.add(name[:-18])  # Remove suffix
            else:
                # A genuinely absent target dir is "no backups yet", not an error --
                # return an empty set. But an unreachable host, an auth failure, or a
                # permission-denied (e.g. a --ssh-sudo root-owned target listed without
                # sudo) must NOT masquerade as an empty target: that reads as "no
                # backups"/"not found" during restore -- exactly when it is most
                # dangerous. Surface it as an error so callers (list/restore/status)
                # report the real cause.
                stderr = (result.stderr or b"").decode(errors="replace").strip()
                if "No such file or directory" in stderr:
                    logger.debug(
                        "Remote snapper target %s does not exist yet: %s",
                        dest_path,
                        stderr,
                    )
                else:
                    host = getattr(endpoint, "hostname", None) or "remote host"
                    detail = stderr or f"ls exited {result.returncode}"
                    raise RuntimeError(
                        f"Cannot list snapper backups on {host}: {detail}. If the "
                        "target was written with --ssh-sudo (root-owned), retry the "
                        "command with --ssh-sudo."
                    )
    else:
        # List local directory
        try:
            if dest_path.exists():
                for item in dest_path.iterdir():
                    if item.name.endswith(".snapper-meta.json"):
                        backup_names.add(item.name[:-18])
        except Exception as e:
            logger.warning("Could not list local backups: %s", e)

    return backup_names
