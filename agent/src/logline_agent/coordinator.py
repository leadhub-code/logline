'''
Per-tailed-path coordinator with agent-driven rotation.

The agent is the sole authority on file identity and rotation. For each tailed
path it owns one or more *segment* connections, each bound to an explicit
agent-chosen ``target`` filename on the server:

- In steady state there is exactly one segment, the **live** one, streaming the
  current inode into ``<basename>`` (e.g. ``foo.log``).
- Across a rotation there are briefly two, targeting **distinct** names: the
  closing segment draining the old inode into ``foo.log.<iso_dt>`` and the new
  live segment streaming the new inode into ``foo.log``. They never share a
  name, so the server has nothing to arbitrate.

The one ordering constraint -- seal the old segment before opening the new live
one -- is enforced inside this single process: the coordinator awaits the seal
rename's ack before it starts the new live segment.
'''

import asyncio
from asyncio import IncompleteReadError, create_task, to_thread
from base64 import b64encode
from datetime import datetime, timezone
from glob import glob
from hashlib import sha1
from logging import getLogger
from os import fstat
from pathlib import Path
from time import monotonic

from .client import ClientError, PrefixDigest, sha1_b64
from .marker_watcher import MarkerWatcher
from .telemetry import record_bytes_read, record_rotation, record_segment_abandoned, register_lag_source, unregister_lag_source


logger = getLogger(__name__)

CHUNK_SIZE = 2 ** 20

# Failures of an adoption attempt that are worth retrying: network and server
# availability problems, as opposed to a bug or a deliberate refusal.
ADOPT_RETRYABLE_ERRORS = (OSError, asyncio.TimeoutError, IncompleteReadError, ClientError)

# How many times an adoption attempt that failed with one of them is retried.
# An unreachable server is waited for inside the reconnect loop, so these
# failures come from a server that answered: a dropped connection or a restart
# passes quickly, while a permanent rejection (the server only ever closes the
# connection) must not block the path's live file forever. With the reconnect
# backoff this is about 4 minutes.
ADOPT_MAX_RETRIES = 10

# How much of a server copy adoption compares with the local file before it
# renames or appends to that copy. The handshake prefix (50 bytes) is not
# enough: two inodes of one log often start with the same banner line. The
# server rejects a larger prefix (max_prefix_length in logline_server.main).
ADOPT_VERIFY_MAX_BYTES = 16 * 2 ** 20

# A failed reconnect must never permanently orphan a file: retry with a
# capped exponential backoff so a transient server outage (a rolling restart
# that briefly refuses connections or closes the handshake) pauses shipping
# rather than killing the segment.
RECONNECT_BACKOFF_MIN_SECONDS = 1.0
RECONNECT_BACKOFF_MAX_SECONDS = 30.0


def utc_iso_dt():
    return datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')


class _EndSegment(Exception):
    '''
    Raised to end a segment without a reconnect-resume: an ephemeral orphan
    segment (below), or a deleted file given up on (see ``_note_failure``).

    An ephemeral source seals markerless rotations under the fixed name
    ``<basename>.orphan`` (no timestamp), so successive rotations clobber the same
    server-side file. Once such a segment is sealing/closing, its target name is
    no longer unique, and reconnecting would risk resuming onto a *newer* orphan
    (offset taken from the wrong file, stale bytes interleaved). The data of a
    sealed orphan is end-of-life, so we fail closed instead: log and end.
    '''


class Segment:
    '''
    One server connection bound to one inode and one explicit ``target`` name.

    Lifecycle: born **live** (draining the current inode into ``basename``);
    when the coordinator seals it, it renames itself to ``seal_name`` and becomes
    **closing**, draining the now-old inode to completion before a final rename
    (lh-logrotate ``<sha13>``) or a plain close (orphan).
    '''

    def __init__(self, conf, server, file_path, file_stream, inode, target, markers,
                 role_live, is_own_log=False, ephemeral=False):
        self.conf = conf
        self.server = server
        self.file_path = file_path
        self.file_stream = file_stream
        self.inode = inode
        self.target = target
        self.markers = markers
        self.role_live = role_live
        self.is_own_log = is_own_log
        self.ephemeral = ephemeral

        self.conn = None
        self._failing_since = None       # monotonic time of the first failure in a row
        self._handshake_prefix = b''    # prefix sent in the latest handshake
        self._pending_seal = None        # (seal_name, is_orphan, iso_dt) once requested
        self._sealed = asyncio.Event()   # set after the seal rename is acked
        self._no_resume = False          # ephemeral orphan closing: fail closed, never reconnect
        self._adopted = False            # resumed by adopt(): start in the closing phase
        self.task = None
        self._acked = 0                  # bytes of this inode the server has confirmed
        self._caught_up_at = monotonic()  # a time by which everything written then was shipped

    # -- coordinator-facing API --------------------------------------------

    def start(self):
        self.task = create_task(self.run())
        return self.task

    def request_seal(self, seal_name, is_orphan, iso_dt):
        self._pending_seal = (seal_name, is_orphan, iso_dt)

    async def wait_sealed(self):
        # Resolve when the seal rename is acked, or bail if the segment task died
        # first (e.g. a persistent connection failure) so the coordinator is not
        # blocked forever waiting to open the next live segment.
        while not self._sealed.is_set():
            if self.task is not None and self.task.done():
                return
            await asyncio.sleep(self.conf.tail_read_interval_seconds)

    # -- lifecycle ---------------------------------------------------------

    async def run(self):
        register_lag_source(id(self), self._shipping_lag, self._shipping_delay)
        try:
            if not self._adopted:
                await self._connect()
                await self._live_phase()
                await self._do_seal()
            await self._closing_phase()
        except asyncio.CancelledError:
            raise
        except _EndSegment:
            # An ephemeral orphan segment at end of life, or a deleted file given
            # up on; already logged.
            pass
        except Exception as e:
            logger.exception('Segment %s (target %s) failed: %r', self.file_path, self.target, e)
        finally:
            self._close()

    async def adopt(self, basename, iso_dt, only_if_shipped=False):
        '''
        Take over a rotated inode that lh-logrotate set aside as
        ``<basename>.<iso_dt>.lh-logrotate-waiting`` before this agent process
        started: either a previous process sealed it and died while draining it,
        or the rotation happened while no agent was running.

        Find the server's copy of this inode and continue draining it into
        ``<basename>.<iso_dt>``: under the sealed name if it was already sealed,
        under the live name (renamed to the sealed name first) if the rotation
        happened while the agent was down, or from scratch if nothing of it was
        ever shipped. Must run before the new live segment connects, which would
        otherwise seal the old inode's server copy aside as an orphan and lose its
        trailing bytes. Return False (and leave the server alone) when the sealed
        name holds a different file, or, with ``only_if_shipped``, when the
        server holds no copy of this inode at all. ``only_if_shipped`` may be a
        callable; it is then evaluated only when that decision is made, which
        can be long after the call if the server is unreachable.
        '''
        seal_name = '{}.{}'.format(basename, iso_dt)
        self._pending_seal = (seal_name, False, iso_dt)
        self.role_live = False
        self._adopted = True
        self.target = seal_name
        await self._reconnect()
        if self.conn.header_reply['length'] > 0:
            if not await self._server_copy_is_ours():
                logger.warning('Not adopting %s: %s on the server holds a different file',
                               self.file_path, seal_name)
                return False
            logger.info('Adopted %s: resuming sealed %s at %d', self.file_path, seal_name,
                        self.conn.header_reply['length'])
        else:
            self.target = basename
            await self._reconnect()
            if self.conn.header_reply['length'] > 0 and await self._server_copy_is_ours():
                # The rotation happened while no agent was running: the live name
                # still holds this inode's copy. Seal it, as the agent would have.
                await self._rename(basename, seal_name)
                self.target = seal_name
                logger.info('Adopted %s: sealed %s as %s at %d', self.file_path, basename, seal_name,
                            self.conn.header_reply['length'])
            elif only_if_shipped() if callable(only_if_shipped) else only_if_shipped:
                return False
            else:
                self.target = seal_name
                await self._reconnect()
                logger.info('Adopted %s: nothing was shipped, sending it as %s', self.file_path, seal_name)
        self._resume_at(self.conn.header_reply['length'])
        return True

    async def _server_copy_is_ours(self):
        '''
        Whether the target the server just reported is a prefix of this inode,
        compared over its whole length (up to ``ADOPT_VERIFY_MAX_BYTES``) by
        handshaking once more with that much of the file as the prefix. Leaves
        ``self.conn`` connected to the same target.
        '''
        length = self.conn.header_reply['length']
        if length > fstat(self.file_stream.fileno()).st_size or not self._remote_is_ours():
            return False
        if length <= len(self._handshake_prefix):
            return True
        # Hash the head in chunks in a thread and send only its digest: up to
        # 16 MiB per adopted file must neither sit in memory nor block the loop
        # (lh-logrotate rotates all logs at once, so many files adopt at once).
        head = await to_thread(self._hash_head, min(length, ADOPT_VERIFY_MAX_BYTES))
        self.conn.close()
        self.conn = await self.server(log_path=self.file_path, target=self.target, log_prefix=head)
        reply = self.conn.header_reply
        return reply['length'] >= head.length and reply.get('prefix_sha1') == head.sha1

    def _hash_head(self, length):
        '''The digest of the first ``length`` bytes of the file (fewer if it is shorter).'''
        self.file_stream.seek(0)
        h = sha1()
        hashed = 0
        while hashed < length:
            chunk = self.file_stream.read(min(CHUNK_SIZE, length - hashed))
            if not chunk:
                break
            h.update(chunk)
            hashed += len(chunk)
        return PrefixDigest(hashed, b64encode(h.digest()).decode('ascii'))

    async def _live_phase(self):
        while self._pending_seal is None:
            sent = await self._drain_available()
            if self._pending_seal is not None:
                break
            if self.is_own_log:
                # do not process our own logfile too often to avoid feedback noise
                await asyncio.sleep(60)
            elif not sent:
                await asyncio.sleep(self.conf.tail_read_interval_seconds)

    async def _do_seal(self):
        seal_name, is_orphan, iso_dt = self._pending_seal
        # flush whatever is already readable before relabelling
        await self._drain_available()
        # The pre-rename drain above targets our own still-unique live name, so it
        # keeps normal reconnect-resume semantics. The rename itself is different:
        # for an ephemeral orphan the destination is the shared fixed
        # `<basename>.orphan`, which a later rotation may already have clobbered
        # with a newer segment. The generic `_rename` retry reconnects to the
        # destination and treats "it holds the start of our file" as success --
        # unsafe here, since a newer orphan of a repetitive source can start with
        # the same bytes, and we could adopt (and resume onto) it. So we fail closed.
        await self._rename(self.target, seal_name, fail_closed=self.ephemeral and is_orphan)
        logger.info('Sealed %s as %s', self.file_path, seal_name)
        self.target = seal_name
        self.role_live = False
        self._sealed.set()

    async def _closing_phase(self):
        seal_name, is_orphan, iso_dt = self._pending_seal
        if is_orphan:
            # An ephemeral orphan now carries the fixed, non-unique
            # `<basename>.orphan` target; reconnecting mid-drain could resume onto
            # a newer orphan, so end the segment on any failure instead.
            self._no_resume = self.ephemeral
            await self._drain_until_idle()
            logger.info('Closing orphan segment %s (target %s)', self.file_path, self.target)
        else:
            sha13 = await self._drain_until_sha13(iso_dt)
            await self._drain_available()  # final flush now that the segment is complete
            final = '{}.{}'.format(seal_name, sha13)
            await self._rename(seal_name, final)
            self.target = final
            logger.info('Finalized %s as %s', self.file_path, final)

    async def _drain_until_idle(self):
        '''Orphan completion: drain until no growth for ``seal_idle_seconds``.'''
        last_active = monotonic()
        while True:
            if await self._drain_available():
                last_active = monotonic()
            elif monotonic() - last_active > self.conf.seal_idle_seconds:
                return
            await asyncio.sleep(self.conf.tail_read_interval_seconds)

    async def _drain_until_sha13(self, iso_dt):
        '''
        lh-logrotate completion: keep draining trailing bytes until the
        ``.lh-logrotate-{compressed,uploaded}`` marker yields ``<sha13>``.
        '''
        while True:
            await self._drain_available()
            sha13 = self.markers.sha13_for(iso_dt)
            if sha13 is not None:
                return sha13
            await asyncio.sleep(self.conf.tail_read_interval_seconds)

    # -- connection / IO ---------------------------------------------------

    async def _connect(self):
        # Measure the local length before reading the prefix: the server copy of
        # this inode only holds bytes read even earlier, so it can never be longer
        # than this. Measuring later would let the file grow in between and hide
        # a stale remote (e.g. an empty prefix followed by fast writes).
        local_length = fstat(self.file_stream.fileno()).st_size
        prefix = self._read_prefix()
        self._handshake_prefix = prefix
        self.conn = await self.server(
            log_path=self.file_path, target=self.target, log_prefix=prefix)
        reply = self.conn.header_reply
        server_length = reply['length']
        # Resume detection compares only the first ``prefix_length_bytes`` (~50),
        # or fewer when the remote copy is shorter than that.
        # It is weakest for repetitive sources whose segments share an identical
        # prefix across rotations (e.g. health-check spam in Docker json logs):
        # two distinct inodes can then look like the same file and be resumed
        # onto each other. Ephemeral mode makes this recovery path routine, so
        # the caveat is worth recording; widening the prefix would harden it.
        # A remote longer than the local file is not our copy of this inode (a
        # different file, or this one truncated in place). This also covers an
        # empty new inode: its empty prefix makes the server report
        # `prefix_sha1` null, which is never treated as a match.
        # The server hashes at most `server_length` bytes of the prefix we sent,
        # so compare only that much: a correct copy shorter than the prefix (a log
        # that was still short when the agent stopped) must not look different.
        if (self.role_live and server_length > 0
                and (server_length > local_length
                     or reply.get('prefix_sha1') != sha1_b64(prefix[:server_length]))):
            await self._seal_stale_remote(prefix, server_length)
        self._resume_at(self.conn.header_reply['length'])

    async def _seal_stale_remote(self, prefix, server_length):
        '''
        Recovery: the live target already holds a different, completed segment
        (e.g. a rotation we missed across a crash). We must not append to it.
        We have no source for its trailing bytes, so seal it aside as an orphan,
        then reconnect to the now-free live target and stream our inode.
        '''
        # Ephemeral sources use the fixed `<target>.orphan` name so successive
        # recoveries clobber one file instead of piling up timestamped orphans.
        if self.ephemeral:
            seal_name = '{}.orphan'.format(self.target)
        else:
            seal_name = '{}.{}.orphan'.format(self.target, utc_iso_dt())
        logger.info('Recovery: live target %s holds a different file (len %d); sealing as %s',
                    self.target, server_length, seal_name)
        # This connection's server-side fd follows the rename onto the sealed
        # file; we drop it and reconnect fresh to the original target.
        await self.conn.send_rename(self.target, seal_name)
        self.conn.close()
        self.conn = await self.server(
            log_path=self.file_path, target=self.target, log_prefix=prefix)

    async def _reconnect(self):
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:
            pass
        self.conn = None
        prefix = self._read_prefix()
        self._handshake_prefix = prefix
        backoff = RECONNECT_BACKOFF_MIN_SECONDS
        while True:
            try:
                self.conn = await self.server(
                    log_path=self.file_path, target=self.target, log_prefix=prefix)
                return
            except asyncio.CancelledError:
                raise
            except Exception as e:
                # Keep retrying instead of letting the failure propagate and
                # end the segment task: a paused file resumes once the server
                # is back, an orphaned one stays frozen until the next rotation.
                self._note_failure()
                logger.warning('Reconnect for %s (target %s) failed: %r; retrying in %.1fs',
                               self.file_path, self.target, e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, RECONNECT_BACKOFF_MAX_SECONDS)

    async def _drain_available(self):
        '''Send all currently-readable bytes; return True if anything was sent.'''
        sent_any = False
        # On a busy file new bytes arrive while each chunk is in flight, so the
        # loop may never read an empty chunk. Count the segment as caught up as
        # of the start of a pass once everything readable then is acknowledged,
        # so the delay is an upper bound on the age of the oldest unshipped byte.
        pass_started = monotonic()
        pass_target = fstat(self.file_stream.fileno()).st_size
        while True:
            pos = self.file_stream.tell()
            chunk = self.file_stream.read(CHUNK_SIZE)
            if not chunk:
                self._caught_up_at = monotonic()
                # The server has everything readable. After a failure we only
                # get here through a successful reconnect, so shipping works.
                self._failing_since = None
                return sent_any
            try:
                await self.conn.send_data(pos, chunk)
            except Exception as e:
                if self._no_resume:
                    logger.warning('send_data on ephemeral orphan %s (target %s) failed: %r; '
                                   'ending segment without resume (its data is end-of-life)',
                                   self.file_path, self.target, e)
                    raise _EndSegment() from e
                self._note_failure()
                logger.warning('send_data on %s (target %s) failed: %r; reconnecting',
                               self.file_path, self.target, e)
                await self._reconnect()
                self._resume_at(self.conn.header_reply['length'])
                return sent_any
            self._failing_since = None
            # Count only after a successful send: a failed send seeks back and
            # re-reads these bytes, so counting post-send avoids double-counting.
            record_bytes_read(len(chunk))
            sent_any = True
            self._acked = pos + len(chunk)
            if self._acked >= pass_target:
                self._caught_up_at = pass_started
                pass_started = monotonic()
                pass_target = fstat(self.file_stream.fileno()).st_size

    async def _rename(self, src, dst, fail_closed=False):
        retry_delay = 0
        while True:
            try:
                await self.conn.send_rename(src, dst)
                self._failing_since = None
                return
            except Exception as e:
                if fail_closed:
                    # The reconnect-to-destination recovery below assumes `dst` is
                    # unique to this segment. A fixed `<basename>.orphan` is not:
                    # `dst` existing may be a *newer* rotation's orphan, not our
                    # rename applied. Adopting it would resume onto the wrong file,
                    # so give up and end the segment instead.
                    logger.warning('seal rename %s -> %s on %s failed: %r; ending segment '
                                   '(fixed orphan name is unsafe to resume onto)',
                                   src, dst, self.file_path, e)
                    raise _EndSegment() from e
                self._note_failure()
                logger.warning('rename %s -> %s on %s failed: %r; reconnecting',
                               src, dst, self.file_path, e)
                # The failure does not tell whether the server applied the rename.
                # Ask it: reconnect targeting the destination; if that holds our
                # data, the rename is done.
                if await self._reconnect_to(dst) and self._remote_is_ours():
                    self._failing_since = None
                    return
                # Not applied. Reconnect targeting the source and retry the rename
                # on that connection (the server's rename is idempotent).
                if not await self._reconnect_to(src):
                    # The source holds no data: nothing was ever sent, so there is
                    # nothing to rename. Continue under the destination name, but
                    # only if it is free too -- never append to someone else's file.
                    if await self._reconnect_to(dst):
                        raise RuntimeError(
                            'cannot rename {} -> {}: the source is gone and the destination '
                            'holds a different file'.format(src, dst))
                    logger.info('rename %s -> %s on %s: nothing to rename on the server',
                                src, dst, self.file_path)
                    self._failing_since = None
                    return
                # Retry the first failure right away (the server just answered two
                # handshakes); back off after that, so a rename the server keeps
                # failing (e.g. a permission problem) is not retried in a tight loop.
                if retry_delay:
                    await asyncio.sleep(retry_delay)
                retry_delay = min(max(retry_delay * 2, RECONNECT_BACKOFF_MIN_SECONDS), RECONNECT_BACKOFF_MAX_SECONDS)

    async def _reconnect_to(self, target):
        '''
        Reconnect with ``target`` as this segment's target and continue reading
        where the server's copy ends. Return the server's length of ``target``.
        '''
        self.target = target
        await self._reconnect()
        length = self.conn.header_reply['length']
        self._resume_at(length)
        return length

    def _remote_is_ours(self):
        '''Whether the target the server just reported holds the start of our inode.'''
        reply = self.conn.header_reply
        # The server hashed at most `length` bytes of the prefix sent in the handshake.
        return reply.get('prefix_sha1') == sha1_b64(self._handshake_prefix[:reply['length']])

    def _note_failure(self):
        '''
        Record a failure to ship, and give up on the file (raise _EndSegment)
        once it is deleted and shipping has kept failing for
        ``abandon_deleted_files_after_seconds`` since the first failure in a
        row (the clock resets whenever the server is known to work again). Holding a deleted file open
        keeps its disk space in use, so a long server outage must not pin
        rotated logs forever. A file that still exists is never given up on.
        '''
        now = monotonic()
        if self._failing_since is None:
            self._failing_since = now
            return
        if now - self._failing_since < self.conf.abandon_deleted_files_after_seconds:
            return
        if fstat(self.file_stream.fileno()).st_nlink > 0:
            return
        logger.error(
            'Giving up on %s (target %s): the file was deleted and shipping has kept failing for %d s; '
            'the part the server does not have yet is lost', self.file_path, self.target, now - self._failing_since)
        record_segment_abandoned()
        raise _EndSegment()

    def _read_prefix(self):
        self.file_stream.seek(0)
        return self.file_stream.read(self.conf.prefix_length_bytes)

    def _resume_at(self, length):
        '''Continue reading where the server's copy of the target ends.'''
        self.file_stream.seek(length)
        self._acked = length

    def _shipping_lag(self):
        '''
        Bytes of this inode the server has not confirmed yet. Measured against the
        file size rather than the read position, so it keeps growing while the
        segment is stuck reconnecting instead of reporting the last value.
        '''
        try:
            return max(0, fstat(self.file_stream.fileno()).st_size - self._acked)
        except (OSError, ValueError):
            return 0

    def _shipping_delay(self):
        '''
        Seconds since a point by which everything then written had been
        acknowledged (an upper bound on the age of the oldest unshipped byte),
        or 0 when caught up.
        '''
        if self.is_own_log or not self._shipping_lag():
            # The agent's own log is shipped only once a minute on purpose.
            return 0
        return monotonic() - self._caught_up_at

    def _close(self):
        unregister_lag_source(id(self))
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:
            pass
        try:
            self.file_stream.close()
        except Exception:
            pass


class PathCoordinator:
    '''Owns all segment connections for a single tailed path.'''

    def __init__(self, conf, file_path, server, is_own_log=False):
        self.conf = conf
        self.file_path = file_path
        self.basename = file_path.name
        self.server = server
        self.is_own_log = is_own_log
        # Ephemeral sources rotate without lh-logrotate markers (e.g. Docker's
        # json-file driver), so their markerless orphans use a fixed name that
        # each rotation overwrites instead of accumulating.
        self.ephemeral = self._classify_ephemeral()
        logger.info('Coordinator for %s (ephemeral=%s)', self.file_path, self.ephemeral)
        self.markers = MarkerWatcher(conf, file_path.parent, file_path.name)
        self.live = None
        self.closing = set()
        self.consumed_isos = set()
        self.last_inode = None

    async def run(self):
        marker_task = create_task(self.markers.run())
        try:
            await self._adopt_waiting()
            while True:
                self._reap_closing()
                if self.live is not None and self.live.task is not None and self.live.task.done():
                    # The live segment task exited on its own -- an unexpected
                    # error escaped its reconnect retry loop. Drop it and force
                    # re-detection below so the file resumes shipping, instead
                    # of silently freezing until the next rotation creates a
                    # new inode.
                    logger.warning('Live segment for %s ended unexpectedly; respawning', self.file_path)
                    self.live = None
                    self.last_inode = None
                inode = self._stat_inode()
                if inode is not None and inode != self.last_inode:
                    await self._on_new_inode(inode)
                    self.last_inode = inode
                await asyncio.sleep(self.conf.tail_read_interval_seconds)
        finally:
            await _cancel(marker_task)
            for seg in [self.live, *self.closing]:
                if seg is not None and seg.task is not None:
                    await _cancel(seg.task)

    async def _adopt_waiting(self):
        '''
        On start, finish shipping rotated inodes a previous agent process left
        behind (see ``Segment.adopt``). Every ``.waiting`` marker present now is
        marked consumed, adopted or not, so a later rotation never reuses its
        ``<iso_dt>``.
        '''
        self.markers.scan()
        # Oldest first: a newer rotation's file must not claim the live target
        # that still holds an older rotation's copy.
        for iso_dt in sorted(self.markers.waiting_isos):
            self.consumed_isos.add(iso_dt)
            waiting = self.file_path.parent / '{}.{}.lh-logrotate-waiting'.format(self.basename, iso_dt)
            try:
                f = waiting.open('rb')
            except OSError as e:
                if not isinstance(e, FileNotFoundError):
                    logger.warning('Cannot open %s to adopt it: %r', waiting, e)
                continue
            seg = self._make_segment(f, fstat(f.fileno()).st_ino, target=self.basename, role_live=False)
            try:
                adopted = await self._adopt_with_retries(seg, iso_dt, waiting)
            except asyncio.CancelledError:
                seg._close()
                raise
            if adopted:
                seg.start()
                self.closing.add(seg)
            else:
                seg._close()

    async def _adopt_with_retries(self, seg, iso_dt, waiting):
        '''
        Run ``seg.adopt`` and retry it after a transient failure (a dropped
        connection, a server restart or a connection over its limit), which
        would otherwise lose the rotation for good: its marker is consumed, and
        the next live segment would seal the old copy aside as an orphan.
        Give up on a deleted file, like any segment (``_note_failure``), and
        after ``ADOPT_MAX_RETRIES`` failed attempts.
        '''
        backoff = RECONNECT_BACKOFF_MIN_SECONDS
        for attempt in range(ADOPT_MAX_RETRIES + 1):
            try:
                # Once lh-logrotate has compressed it, the archive is (or soon
                # will be) searchable, so only finish a copy the server already
                # holds: its finalized name lets live_cleanup remove it. Sending a
                # new copy could land after live_cleanup ran and stay as a
                # duplicate forever. Checked when the decision is made.
                adopted = await seg.adopt(
                    self.basename, iso_dt, only_if_shipped=lambda: self.markers.sha13_for(iso_dt) is not None)
                seg._failing_since = None  # the server answered every handshake
                return adopted
            except _EndSegment:
                return False  # given up on a deleted file; already logged
            except ADOPT_RETRYABLE_ERRORS as e:
                error = e
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception('Adopting %s failed: %r', waiting, e)
                return False
            try:
                seg._note_failure()
            except _EndSegment:
                return False
            if attempt == ADOPT_MAX_RETRIES:
                break
            logger.warning('Adopting %s failed: %r; retrying in %.1fs', waiting, error, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, RECONNECT_BACKOFF_MAX_SECONDS)
        logger.error('Adopting %s failed %d times, last with %r; giving up on it',
                     waiting, ADOPT_MAX_RETRIES + 1, error)
        return False

    async def _on_new_inode(self, inode):
        f = self.file_path.open('rb')
        f_inode = fstat(f.fileno()).st_ino
        if f_inode == self.last_inode:
            f.close()
            return
        if self.live is None:
            logger.info('Detected file: %s (inode %s)', self.file_path, f_inode)
        else:
            logger.info('File rotated: %s (inode %s -> %s)', self.file_path, self.last_inode, f_inode)
            record_rotation()
            await self._seal_live()
        self.live = self._make_segment(f, f_inode, target=self.basename, role_live=True)
        self.live.start()

    async def _seal_live(self):
        '''Seal the current live segment and move it to the closing set.'''
        iso_dt, is_orphan = await self._learn_iso_dt()
        if is_orphan and self.ephemeral:
            # Ephemeral markerless rotation: fixed name, no timestamp, so the
            # server's clobbering rename keeps at most one orphan per source.
            seal_name = '{}.orphan'.format(self.basename)
        elif is_orphan:
            seal_name = '{}.{}.orphan'.format(self.basename, iso_dt)
        else:
            seal_name = '{}.{}'.format(self.basename, iso_dt)
        self.live.request_seal(seal_name, is_orphan, iso_dt)
        await self.live.wait_sealed()   # ordering: seal acked before new live opens
        self.consumed_isos.add(iso_dt)
        self.closing.add(self.live)
        self.live = None

    async def _learn_iso_dt(self):
        '''
        Wait up to ``seal_marker_grace_seconds`` for lh-logrotate's ``.waiting`` marker
        to learn ``<iso_dt>``. If it never appears, fall back to an orphan seal
        with a self-generated timestamp.
        '''
        deadline_steps = max(1, int(self.conf.seal_marker_grace_seconds / self.conf.tail_read_interval_seconds))
        for _ in range(deadline_steps + 1):
            iso_dt = self.markers.newest_unconsumed_waiting(self.consumed_isos)
            if iso_dt is not None:
                return iso_dt, False
            await asyncio.sleep(self.conf.tail_read_interval_seconds)
        return utc_iso_dt(), True

    def _make_segment(self, f, inode, target, role_live):
        return Segment(
            self.conf, self.server, self.file_path, f, inode, target,
            self.markers, role_live, is_own_log=self.is_own_log, ephemeral=self.ephemeral)

    def _classify_ephemeral(self):
        '''
        Decide whether this source is ephemeral by expanding each configured
        ``ephemeral`` glob and checking whether the tailed path is among the
        matches. This deliberately mirrors how ``iter_files`` classifies the
        ``scan``/``exclude`` keys (``glob(..., recursive=True)`` then compare
        resolved ``Path``s), so an ``ephemeral`` pattern has the exact same
        semantics as a same-looking ``scan``/``exclude`` pattern: ``*`` stays
        within one path component, and symlinks in the path (e.g. a relocated
        Docker data-root) resolve the same way they did when ``scan`` found the
        file. A raw ``fnmatch`` on the path string would silently differ on both
        counts, and over-matching here would convert recoverable timestamped
        orphans into last-one-wins clobbering.
        '''
        resolved = self.file_path.resolve()
        for pattern in self.conf.ephemeral_globs:
            for match in glob(pattern, recursive=True):
                if Path(match).resolve() == resolved:
                    return True
        return False

    def _reap_closing(self):
        done = {s for s in self.closing if s.task is not None and s.task.done()}
        self.closing -= done

    def _stat_inode(self):
        try:
            return self.file_path.stat().st_ino
        except FileNotFoundError:
            return None
        except OSError as e:
            logger.debug('Could not stat %s: %r', self.file_path, e)
            return None


# How often a cancellation is repeated until the task ends, see cancel_and_wait.
CANCEL_RETRY_SECONDS = 0.1


async def cancel_and_wait(tasks, timeout=None):
    '''
    Cancel ``tasks`` and wait until they end, at most ``timeout`` seconds (no
    limit when None); return the tasks that are still running. The cancellation
    is repeated, because before Python 3.12 ``asyncio.wait_for`` loses it when it
    arrives together with the result that ``wait_for`` waits for, and the task
    then keeps running. A repeated cancellation also interrupts asynchronous
    cleanup in the tasks that takes longer than CANCEL_RETRY_SECONDS; the
    cleanup of segments is synchronous, and the coordinator protects its own
    with ``_cancel``.
    '''
    tasks = list(tasks)
    deadline = None if timeout is None else monotonic() + timeout
    pending = {task for task in tasks if not task.done()}
    while pending:
        for task in pending:
            task.cancel()
        wait_seconds = CANCEL_RETRY_SECONDS
        if deadline is not None:
            wait_seconds = min(wait_seconds, deadline - monotonic())
            if wait_seconds <= 0:
                break
        _, pending = await asyncio.wait(pending, timeout=wait_seconds)
    for task in tasks:
        if task.done() and not task.cancelled():
            task.exception()  # retrieve it, so that asyncio does not log it as never retrieved
    return pending


async def _cancel(task):
    '''
    Cancel ``task`` and wait until it ends, ignoring how it ended. This is
    cleanup code, so a cancellation of the caller meanwhile does not interrupt
    it (the caller is already ending).
    '''
    while not task.done():
        task.cancel()
        try:
            await asyncio.wait({task}, timeout=CANCEL_RETRY_SECONDS)
        except asyncio.CancelledError:
            pass
    if not task.cancelled():
        task.exception()  # retrieve it, so that asyncio does not log it as never retrieved
