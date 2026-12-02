from argparse import ArgumentParser
from asyncio import CancelledError, Event, current_task, get_running_loop, run, start_server, to_thread, wait, wait_for
from base64 import b64encode
from functools import partial
import gzip
from hashlib import sha1
from io import SEEK_END
import json
from logging import DEBUG, ERROR, INFO, Formatter, StreamHandler, getLogger
from logging.handlers import WatchedFileHandler
import lzma
import os
from reprlib import repr as smart_repr
from signal import SIGINT, SIGTERM, Signals
import socket
from ssl import Purpose, create_default_context
from time import monotonic as monotime
import zlib

from .configuration import Configuration, ConfigurationError
from .protocol import Auth, DataMeta, Header, ProtocolError, RenameMeta, decode
from .telemetry import (
    active_connection_dec,
    active_connection_inc,
    init_metrics,
    record_auth_failure,
    record_bytes_received,
    record_bytes_written,
    record_connection,
    record_decompress_duration,
    record_protocol_error,
    record_rename,
    record_write_duration,
    shutdown_metrics,
)
from .util import ZSTD_AVAILABLE, ZstdError, lzma_read_limited, open_gzip, open_zst, read_limited


try:
    import resource
except ImportError:  # not on Unix
    resource = None

logger = getLogger(__name__)

# How long to wait for a freshly connected client to send its initial command
# before giving up. This guards against connections that occupy a slot without
# ever authenticating (e.g. slowloris-style). Established, authenticated
# connections are intentionally allowed to stay idle for as long as needed,
# since the agent only sends data when the watched log grows.
handshake_timeout = 30

# Established connections may stay idle indefinitely, so the server needs TCP
# keepalive to notice a peer that vanished without closing the connection (a
# rebooted or partitioned agent host). Without it such half-open connections
# pile up forever, each holding an open fd on its target file.
keepalive_idle_seconds = 60
keepalive_interval_seconds = 10
keepalive_probes = 6

# Upper bounds on a single frame, so that a client cannot make the server
# allocate unbounded memory. The metadata and data sizes are checked before the
# frame is read, the decompressed size while it is decompressed. The agent sends
# data in chunks of at most 1 MiB, well below them.
max_metadata_size = 64 * 1024
max_data_size = 16 * 1024 * 1024
max_decompressed_size = 16 * 1024 * 1024

# Once the command line of a frame has arrived, the rest of the frame must arrive
# within this time, so that a stalled client cannot hold a partly read frame in
# memory forever. Idle time between frames is not limited.
frame_read_timeout = 300

# Time limit for the TLS handshake. Connections are counted against
# max_connections only after it, so it bounds how long a client can hold a
# socket without being counted. asyncio's default is 60 s.
ssl_handshake_timeout = 15

# Largest `prefix.length` accepted in a handshake. The server reads and hashes
# that much of the target, so it must be bounded. It equals the agent's
# ADOPT_VERIFY_MAX_BYTES (agent/src/logline_agent/coordinator.py), the largest
# prefix the agent sends.
max_prefix_length = 16 * 1024 * 1024

# Largest number of digits accepted for a size in a command line, to reject
# absurd values before converting them to int.
max_size_digits = 12

# How long to wait on SIGTERM or SIGINT for the client connections to close.
# It stays well below the 10 s that `docker stop` waits before it kills the
# server.
shutdown_timeout = 5

# How often the cancellation of a client handler is repeated during shutdown.
cancel_retry_seconds = 0.1


def server_main():
    p = ArgumentParser()
    p.add_argument('--conf', help='path to configuration file')
    p.add_argument('--log', help='path to log file')
    p.add_argument('--verbose', '-v', action='store_true')
    p.add_argument('--bind')
    p.add_argument('--reuse-port', action='store_true',
        help='set SO_REUSEPORT so multiple server instances can listen on the same '
             'address for load balancing by the kernel (where supported)')
    p.add_argument('--dest', help='directory to store the received logs')
    p.add_argument('--tls-cert', help='path to the file with certificate in PEM format')
    p.add_argument('--tls-key', help='path to the file with key in PEM format')
    p.add_argument('--tls-key-password-file', help='path to the file with key password in plaintext')
    p.add_argument('--client-token-hash', action='append')
    p.add_argument('--max-connections', type=int,
        help=f'maximum number of concurrent client connections (default: {Configuration.default_max_connections})')
    args = p.parse_args()
    setup_logging(verbose=args.verbose)
    conf = Configuration(args=args)
    setup_log_file(conf.log_file, conf.log_file_level)
    run(async_main(conf))


log_format = '%(asctime)s [%(process)d] %(name)s %(levelname)5s: %(message)s'

stderr_log_handler = None


def setup_logging(verbose):
    global stderr_log_handler
    h = StreamHandler()
    h.setFormatter(Formatter(log_format))
    h.setLevel(DEBUG if verbose else INFO)
    getLogger('').addHandler(h)
    getLogger('').setLevel(DEBUG)
    stderr_log_handler = h


def setup_log_file(log_file_path, level=DEBUG):
    if not log_file_path:
        return
    h = WatchedFileHandler(str(log_file_path))
    h.setFormatter(Formatter(log_format))
    h.setLevel(level)
    getLogger('').addHandler(h)
    if stderr_log_handler:
        # decrease stderr handler level since we are logging into file instead
        if stderr_log_handler.level == INFO:
            stderr_log_handler.setLevel(ERROR)


async def async_main(conf):
    if not ZSTD_AVAILABLE:
        logger.warning('Zstandard decompression is not available, zst data frames will be rejected')
    ensure_open_files_limit(conf.max_connections)
    metrics_provider = init_metrics(conf)
    try:
        stop = Event()
        install_stop_handlers(stop)
        limiter = ConnectionLimiter(conf.max_connections)
        server = await create_server(conf, limiter)
        logger.info('Listening on %s', ' '.join(str(s.getsockname()) for s in server.sockets))
        await stop.wait()
        # Stop accepting connections, then end the open ones. A frame that is cut
        # off is not acknowledged, so the agent sends it again after reconnecting.
        # A connection accepted meanwhile (e.g. its TLS handshake ends only now)
        # is closed as soon as its handler starts.
        limiter.stopping = True
        server.close()
        await close_clients(limiter.tasks)
        logger.info('Server stopped')
    finally:
        shutdown_metrics(metrics_provider)


def install_stop_handlers(stop):
    '''
    Set ``stop`` on SIGTERM or SIGINT. Without a handler, SIGTERM would kill the
    server without closing its connections, and in a container, where the server
    usually runs as PID 1, the kernel ignores it, so `docker stop` would wait and
    then kill the server.
    '''
    loop = get_running_loop()
    for sig in (SIGTERM, SIGINT):
        try:
            loop.add_signal_handler(sig, stop_on_signal, sig, stop)
        except NotImplementedError:  # not on Unix
            pass


def stop_on_signal(sig, stop):
    logger.info('Received %s, shutting down', Signals(sig).name)
    stop.set()
    # Restore the default handlers, so that a second Ctrl+C (KeyboardInterrupt)
    # or SIGTERM ends a shutdown that takes too long.
    loop = get_running_loop()
    for s in (SIGTERM, SIGINT):
        loop.remove_signal_handler(s)


async def close_clients(tasks):
    '''
    Cancel the client handler tasks and wait until they have closed their
    connections. The cancellation is repeated, because before Python 3.12
    ``asyncio.wait_for`` loses it when it arrives together with the result that
    ``wait_for`` waits for, and the handler then keeps serving. A repeated
    cancellation also interrupts asynchronous cleanup in the handlers; theirs is
    synchronous.
    '''
    pending = set(tasks)
    if not pending:
        return
    logger.info('Closing %d client connections', len(pending))
    deadline = monotime() + shutdown_timeout
    while pending:
        for task in pending:
            task.cancel()
        wait_seconds = min(cancel_retry_seconds, deadline - monotime())
        if wait_seconds <= 0:
            break
        _, pending = await wait(pending, timeout=wait_seconds)
    if pending:
        logger.warning('%d client connections did not close within %s s', len(pending), shutdown_timeout)


async def create_server(conf, limiter):
    if conf.use_tls:
        ssl_context = create_default_context(purpose=Purpose.CLIENT_AUTH)
        logger.debug('Using TLS; certfile: %s keyfile: %s', conf.tls_cert_file, conf.tls_key_file)
        ssl_context.load_cert_chain(
            certfile=conf.tls_cert_file,
            keyfile=conf.tls_key_file,
            password=conf.tls_password)
    else:
        ssl_context = None
    if conf.reuse_port:
        try:
            from socket import SO_REUSEPORT  # noqa: F401
        except ImportError:
            raise ConfigurationError('--reuse-port was requested but SO_REUSEPORT is not supported on this platform') from None
    return await start_server(
        partial(handle_limited_client, conf, limiter),
        conf.bind_host, conf.bind_port,
        ssl=ssl_context,
        ssl_handshake_timeout=ssl_handshake_timeout if ssl_context else None,
        reuse_port=conf.reuse_port)


def ensure_open_files_limit(max_connections):
    '''
    Raise the soft limit of open files if needed for ``max_connections``. Every
    connection can hold a socket and a target file open.
    '''
    if resource is None:
        return  # not on Unix
    needed = 2 * max_connections + 100
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY or soft >= needed:
        return
    new_soft = needed if hard == resource.RLIM_INFINITY else min(needed, hard)
    # An unlimited hard limit can still be capped by the system, e.g. by
    # OPEN_MAX (10240) on macOS, so fall back to that before giving up.
    for candidate in (new_soft, min(new_soft, 10240)):
        if candidate <= soft:
            continue
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (candidate, hard))
        except (ValueError, OSError) as e:
            logger.debug('Failed to raise the open files limit to %d: %r', candidate, e)
            continue
        logger.debug('Raised the open files limit from %d to %d', soft, candidate)
        soft = candidate
        break
    if soft < needed:
        logger.warning(
            'The open files limit (%d) is lower than the %d that max_connections %d can need; '
            'raise it (ulimit -n) or lower max_connections', soft, needed, max_connections)


class ConnectionLimiter:

    warning_interval = 60

    def __init__(self, max_connections):
        self.max_connections = max_connections
        self.active = 0
        self.last_warning = None
        # Tasks of the connections being served, to close them on shutdown.
        self.tasks = set()
        self.stopping = False


async def handle_limited_client(conf, limiter, reader, writer):
    '''Serve a client, or close the connection right away when max_connections are open.'''
    if limiter.stopping:
        writer.close()
        return
    if limiter.active >= limiter.max_connections:
        record_connection('rejected')
        now = monotime()
        if limiter.last_warning is None or now - limiter.last_warning >= limiter.warning_interval:
            logger.warning(
                'Rejecting connection from %s: max_connections (%d) connections are open',
                writer.get_extra_info('peername'), limiter.max_connections)
            limiter.last_warning = now
        writer.close()
        return
    limiter.active += 1
    task = current_task()
    limiter.tasks.add(task)
    try:
        await handle_client(conf, reader, writer)
    finally:
        limiter.active -= 1
        limiter.tasks.discard(task)


async def handle_client(conf, reader, writer):
    result = 'ok'
    active_connection_inc()
    addr = writer.get_extra_info('peername')
    try:
        logger.debug('New client has connected: %s', addr)
        enable_keepalive(writer.get_extra_info('socket'))
        try:
            command, metadata, data = await wait_for(recv_command(reader, first=True), timeout=handshake_timeout)
        except ReceivedHTTPRequestError:
            logger.info('Received like HTTP request')
            record_protocol_error('http_request')
            await send_http_response(writer)
            return
        except TimeoutError:
            logger.info('Client did not send the initial command within %s s, closing connection', handshake_timeout)
            result = 'error'
            return
        if command != 'logline-agent-v1':
            raise ProtocolError(f'Expected the logline-agent-v1 command first, received {smart_repr(command)}')
        header = decode(metadata, Header, 'handshake header')
        prefix_length = header.prefix.length
        if prefix_length > max_prefix_length:
            record_protocol_error('frame_too_large')
            raise ProtocolError(f'Prefix length {prefix_length} exceeds the maximum of {max_prefix_length}')
        try:
            check_client_auth(conf, header.auth)
        except Exception:
            record_auth_failure()
            raise

        # The agent sends the source `directory` and the destination leaf name
        # `target` separately: the directory maps to <dest>/<hostname>/<mangled>
        # and groups all of a source directory's files, while `target` is the
        # agent-chosen leaf (which differs from the source basename for
        # sealed/finalized segments). The server never derives a filename itself.
        dst_dir = build_destination_dir(conf.destination_directory, header.hostname, header.directory)

        if not dst_dir.is_dir():
            if not dst_dir.parent.is_dir():
                logger.debug('Creating directory: %s', dst_dir.parent)
                dst_dir.parent.mkdir()
            logger.debug('Creating directory: %s', dst_dir)
            dst_dir.mkdir()

        target = header.target
        if not _is_safe_path_segment(target):
            raise ProtocolError(f'Invalid target: {smart_repr(target)}')
        await serve_client(conf, reader, writer, dst_dir, target, prefix_length)

    except CancelledError:
        # The server is shutting down (see close_clients).
        result = 'shutdown'
        raise
    except ConnectionClosed:
        # A clean socket close is the normal end of a connection: agents close and
        # reconnect routinely (on every send retry and every rename), so this is
        # not an error and must not inflate the connection / protocol-error counters.
        logger.debug('Client closed connection')
    except ProtocolError as e:
        # The client is at fault; a traceback of the server would not help.
        logger.error('Protocol error from %s: %s', addr, e)
        result = 'error'
    except Exception as e:
        logger.exception('Failed to handle client: %r', e)
        result = 'error'
    finally:
        record_connection(result)
        active_connection_dec()
        logger.debug('Closing connection')
        writer.close()


async def serve_client(conf, reader, writer, dst_dir, target, prefix_length):
    '''
    The agent is the sole authority on file identity and rotation. The server
    only appends to the agent-named ``target`` and renames it when told to; it
    never decides identity from content.
    '''
    dst_path = dst_dir / target
    f = None
    try:
        try:
            f = dst_path.open('rb+')
        except FileNotFoundError:
            f = None
            logger.debug('Target does not exist yet: %s', dst_path)

        # Report the current length and prefix hash; never rotate. The agent
        # decides what to do from this (resume, or seal a stale file first).
        if f is not None:
            # Up to max_prefix_length (16 MiB) to read and hash: do it in a
            # thread so that it does not block the other connections.
            prefix_sha1 = await to_thread(hash_prefix, f, prefix_length)
            f.seek(0, SEEK_END)
            length = f.tell()
        else:
            prefix_sha1 = None
            length = 0
        await send_reply(writer, 'ok', {'length': length, 'prefix_sha1': prefix_sha1})

        while True:
            command, metadata, data = await recv_command(reader)
            if command == 'data':
                meta = decode(metadata, DataMeta, "'data' metadata")
                # Decompress before the target is created, so that a malformed
                # first frame never leaves a stray empty file behind.
                data = await decompress_data(meta, data)
                if f is None:
                    # Lazily create the target on the first append. A new target
                    # has length 0, so the first write must be at offset 0.
                    if meta.offset != 0:
                        raise ProtocolError(
                            'First append to a new target {} must be at offset 0, got {!r}'.format(dst_path, meta.offset))
                    logger.info('Creating new target: %s', dst_path)
                    # Without O_TRUNC: another connection may have created and
                    # written the target since this one's handshake; truncating
                    # would discard those bytes. apply_data then rejects the
                    # offset 0 frame against the real size.
                    f = os.fdopen(os.open(dst_path, os.O_RDWR | os.O_CREAT, 0o666), 'rb+')
                await apply_data(f, dst_path, meta, data)
                await send_reply(writer, 'ok', None)
            elif command == 'rename':
                dst_path = handle_rename(dst_dir, dst_path, f, metadata)
                await send_reply(writer, 'ok', None)
            else:
                raise ProtocolError(f"Expected 'data' or 'rename' command, received {smart_repr(command)}")
    finally:
        if f:
            f.close()


async def decompress_data(metadata, data):
    '''Validate a ``data`` frame and return its decompressed payload.'''
    if not isinstance(data, bytes):
        raise ProtocolError(f"Expected a payload with the 'data' command, received {smart_repr(data)}")
    compression = decode(metadata, DataMeta, "'data' metadata").compression
    if compression is None:
        return data
    if compression == 'gzip':
        open_func = open_gzip
    elif compression == 'lzma':
        open_func = None
    elif compression == 'zst':
        open_func = open_zst
    else:
        record_protocol_error('bad_compression')
        raise ProtocolError(f'Unsupported compression method: {smart_repr(compression)}')
    t0 = monotime()
    try:
        if open_func is None:
            decompressed = await to_thread(lzma_read_limited, data, max_decompressed_size)
        else:
            decompressed = await to_thread(read_limited, open_func, data, max_decompressed_size)
    except (gzip.BadGzipFile, EOFError, zlib.error, lzma.LZMAError, ZstdError) as e:
        record_protocol_error('bad_compressed_data')
        raise ProtocolError(f'Failed to decompress {compression} data: {e!r}') from e
    if decompressed is None:
        record_protocol_error('decompressed_too_large')
        raise ProtocolError(f'Decompressed {compression} data exceed {max_decompressed_size} bytes')
    record_decompress_duration(compression, monotime() - t0)
    return decompressed


async def apply_data(f, dst_path, metadata, data):
    '''Verify the offset, append and flush the decompressed payload of a ``data`` frame.'''
    offset = decode(metadata, DataMeta, "'data' metadata").offset
    # Compare with the file's real size, not this fd's position. Another
    # connection to the same target (a stale one the agent abandoned while a
    # frame was still in flight, or a second agent) may have appended since this
    # fd last wrote; trusting the fd position would overwrite those bytes, or,
    # if the file shrank, write past the end and leave a NUL-filled hole.
    size = os.fstat(f.fileno()).st_size
    if offset != size:
        record_protocol_error('offset_mismatch')
        raise ProtocolError(f'Unexpected data offset: client sent {smart_repr(offset)}, expected {size}')
    f.seek(size)
    logger.debug('Writing %d bytes at offset %s to file %s (fd: %s)', len(data), f.tell(), dst_path, f.fileno())
    t0 = monotime()
    f.write(data)
    f.flush()
    record_write_duration(monotime() - t0)
    record_bytes_written(len(data))


def handle_rename(dst_dir, current_path, f, metadata):
    '''
    Apply an in-band ``rename`` control frame within ``dst_dir``.

    The frame is idempotent: if ``from`` is gone but ``to`` already exists the
    rename is treated as already applied (safe for restart/replay). If the open
    fd ``f`` holds the file being renamed it survives the rename (the same inode
    is simply relabelled), so the connection keeps appending afterwards; we
    return the file's new path so the caller's bookkeeping follows it.

    Completed segments are made crash-durable here (and only here): fsync the
    segment file and the parent directory so neither the final bytes nor the
    rename can be lost on a server crash.
    '''
    try:
        rename = decode(metadata, RenameMeta, "'rename' metadata")
    except ProtocolError:
        record_rename('error')
        raise
    src, dst = rename.src, rename.dst
    if not _is_safe_path_segment(src):
        record_rename('error')
        raise ProtocolError(f'Invalid rename "from": {smart_repr(src)}')
    if not _is_safe_path_segment(dst):
        record_rename('error')
        raise ProtocolError(f'Invalid rename "to": {smart_repr(dst)}')
    src_path = dst_dir / src
    new_path = dst_dir / dst
    fd_follows = f is not None and src_path == current_path

    if src_path.exists():
        src_path.rename(new_path)
        logger.info('Renamed %s -> %s', src_path, new_path)
        record_rename('ok')
        if fd_follows:
            try:
                f.flush()
                os.fsync(f.fileno())
            except OSError as e:
                logger.warning('fsync of %s failed: %r', new_path, e)
    elif new_path.exists():
        logger.info('Rename %s -> %s is a no-op (%s already exists)', src_path, new_path, new_path)
        record_rename('noop')
    else:
        record_rename('error')
        raise ProtocolError(
            f'Cannot rename: neither {smart_repr(src)} nor {smart_repr(dst)} exists in {dst_dir}')

    fsync_dir(dst_dir)
    return new_path if fd_follows else current_path


def enable_keepalive(sock):
    '''Turn on TCP keepalive with short timers where the platform supports them.'''
    if sock is None or not hasattr(sock, 'setsockopt'):
        return
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        for name, value in (('TCP_KEEPIDLE', keepalive_idle_seconds),
                            ('TCP_KEEPINTVL', keepalive_interval_seconds),
                            ('TCP_KEEPCNT', keepalive_probes)):
            if hasattr(socket, name):
                sock.setsockopt(socket.IPPROTO_TCP, getattr(socket, name), value)
    except OSError as e:
        logger.warning('Could not enable TCP keepalive: %r', e)


def fsync_dir(path):
    '''fsync a directory so a rename/create within it becomes durable.'''
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    except OSError as e:
        logger.warning('fsync of directory %s failed: %r', path, e)
    finally:
        os.close(fd)


async def send_http_response(writer):
    writer.write(b'HTTP/1.0 404 Not Found\r\n')
    writer.write(b'Content-Type: text/plain\r\n')
    writer.write(b'\r\n')
    writer.write(b'This is not a HTTP service.\n')
    await writer.drain()


def _is_safe_path_segment(segment):
    '''
    A safe path segment is a non-empty string that refers to a single
    directory/file entry and cannot be used to traverse the filesystem.
    '''
    if not segment or segment in ('.', '..'):
        return False
    if '/' in segment or '\\' in segment or '\x00' in segment:
        return False
    return True


def build_destination_dir(destination_directory, hostname, directory):
    '''
    Build the destination directory for received log files: the mangled source
    ``directory`` placed under ``<dest>/<hostname>/``. The file's leaf name is the
    agent-chosen ``target``, which the caller joins on separately.

    The hostname and directory values come from the (authenticated but otherwise
    untrusted) client, so they must never be allowed to escape the configured
    destination directory via path traversal.
    '''
    if not isinstance(hostname, str):
        raise ProtocolError(f'Invalid hostname: {smart_repr(hostname)}')
    if not isinstance(directory, str):
        raise ProtocolError(f'Invalid directory: {smart_repr(directory)}')
    if not _is_safe_path_segment(hostname):
        raise ProtocolError(f'Invalid hostname: {smart_repr(hostname)}')

    # The source directory's components are joined with '~' into a single path
    # segment, so any '/' is removed by split('/'); still reject any remaining
    # traversal or null-byte characters defensively.
    mangled_dir = '~'.join(directory.strip('/').split('/'))
    if '\x00' in mangled_dir or mangled_dir in ('.', '..'):
        raise ProtocolError(f'Invalid directory: {smart_repr(directory)}')

    base = destination_directory.resolve()
    dst_dir = (base / hostname / mangled_dir) if mangled_dir else (base / hostname)

    # Final defense in depth: make sure the resolved destination really stays
    # inside the configured destination directory.
    resolved = dst_dir.resolve()
    if resolved != base and base not in resolved.parents:
        raise ProtocolError(f'Refusing to write outside destination directory: {smart_repr(str(dst_dir))}')

    return dst_dir


def check_client_auth(conf, header_auth):
    if not header_auth:
        raise AuthError('No auth info received in header')
    client_token = decode(header_auth, Auth, 'auth').client_token
    if client_token:
        # surrogatepass: a token with lone surrogates (valid JSON escapes) must
        # fail authentication, not crash with the token in the traceback.
        ct_bytes = client_token.encode('utf-8', 'surrogatepass')
        if sha1_hex(ct_bytes) in conf.client_token_hashes:
            logger.debug('Client token verified with SHA1 hash %s', sha1_hex(ct_bytes))
            return
        raise AuthError(f'Unknown client token; hash: {sha1_hex(ct_bytes)}')
    raise AuthError('Client token was not received in header')


class ConnectionClosed (Exception):
    pass


class ReceivedHTTPRequestError (ProtocolError):
    pass


class AuthError (ProtocolError):
    pass


async def recv_command(reader, first=False):
    try:
        line = await reader.readline()
    except ValueError as e:
        # StreamReader.readline raises ValueError for a line over its 64 KiB limit.
        record_protocol_error('bad_frame')
        raise ProtocolError('Command line too long') from e
    if not line:
        raise ConnectionClosed()
    if first and b'HTTP/' in line:
        raise ReceivedHTTPRequestError(f'Invalid command line format: {smart_repr(line)}')
    try:
        parts = line.decode('ascii').split()
    except UnicodeDecodeError:
        parts = None
    if not parts or len(parts) > 3 or not all(is_size(s) for s in parts[1:]):
        record_protocol_error('bad_frame')
        raise ProtocolError(f"Failed to parse command line: {smart_repr(line)}")
    command = parts[0]
    if len(parts) == 1:
        return command, None, None
    metadata_size = int(parts[1])
    data_size = int(parts[2]) if len(parts) == 3 else None
    if metadata_size > max_metadata_size:
        record_protocol_error('frame_too_large')
        raise ProtocolError(f'Frame too large: {metadata_size} bytes of metadata, max {max_metadata_size}')
    if first and data_size is not None:
        # The handshake carries no data; don't buffer any before authentication.
        raise ProtocolError(f'Unexpected data in the first command: {smart_repr(line)}')
    if data_size is not None and data_size > max_data_size:
        record_protocol_error('frame_too_large')
        raise ProtocolError(f'Frame too large: {data_size} bytes of data, max {max_data_size}')
    try:
        metadata_bytes, data = await wait_for(read_frame_body(reader, metadata_size, data_size), timeout=frame_read_timeout)
    except TimeoutError:
        record_protocol_error('frame_timeout')
        raise ProtocolError(f'The {command} frame did not arrive within {frame_read_timeout} s') from None
    try:
        metadata = json.loads(metadata_bytes)
    except (ValueError, RecursionError) as e:
        record_protocol_error('bad_frame')
        raise ProtocolError(f'Invalid JSON metadata in the {command} frame: {describe_json_error(e)}') from None
    record_bytes_received(metadata_size + (data_size or 0))
    if logger.isEnabledFor(DEBUG):
        if data is None:
            logger.debug('Received %s %r', command, loggable_metadata(metadata))
        else:
            logger.debug('Received %s %r + %d B data', command, loggable_metadata(metadata), len(data))
    return command, metadata, data


def describe_json_error(e):
    '''
    Describe why metadata is not valid JSON without quoting it: the repr of a
    UnicodeDecodeError contains the whole input, client token included.
    '''
    if isinstance(e, UnicodeDecodeError):
        return f'{type(e).__name__} at byte {e.start}: {e.reason}'
    if isinstance(e, json.JSONDecodeError):
        return f'{type(e).__name__}: {e.msg} at position {e.pos}'
    return type(e).__name__


def loggable_metadata(value, depth=0):
    '''
    Return a copy of decoded JSON metadata that is safe to log: the value of
    every ``client_token`` key, and an ``auth`` value that is not an object (a
    misconfigured client may send its token there), is replaced with
    ``REDACTED``. No part of a token is logged; a verified token is identified
    in the log by its SHA-1. Protocol metadata is shallow; anything nested
    deeper than ``max_logged_depth`` is replaced with ``...``, which also bounds
    the recursion.
    '''
    if isinstance(value, (dict, list)) and depth >= max_logged_depth:
        return '...'
    if isinstance(value, dict):
        return {
            k: REDACTED if k == 'client_token' or (k == 'auth' and not isinstance(v, dict)) else loggable_metadata(v, depth + 1)
            for k, v in value.items()}
    if isinstance(value, list):
        return [loggable_metadata(v, depth + 1) for v in value]
    return value


REDACTED = '<redacted>'
max_logged_depth = 5


def is_size(s):
    return s.isdigit() and len(s) <= max_size_digits


async def read_frame_body(reader, metadata_size, data_size):
    metadata_bytes = await reader.readexactly(metadata_size)
    if data_size is None:
        data = None
    elif data_size == 0:
        data = b''
    else:
        data = await reader.readexactly(data_size)
    return metadata_bytes, data


async def send_reply(writer, status, payload):
    assert isinstance(status, str)
    if payload is None:
        writer.write(f'{status}\n'.encode('ascii'))
        logger.debug('Sent reply %s -', status)
    else:
        payload_bytes = json.dumps(payload).encode('utf-8')
        writer.write(f'{status} {len(payload_bytes)}\n'.encode('ascii'))
        writer.write(payload_bytes)
        logger.debug('Sent reply %s %r', status, payload)
    await writer.drain()


def hash_prefix(f, length):
    '''
    Return the base64 SHA-1 of the first ``length`` bytes of ``f`` (fewer if the
    file is shorter), or None if that is empty. Reads in chunks to bound memory.
    '''
    f.seek(0)
    h = sha1()
    hashed = 0
    while hashed < length:
        chunk = f.read(min(1024 * 1024, length - hashed))
        if not chunk:
            break
        h.update(chunk)
        hashed += len(chunk)
    return b64encode(h.digest()).decode('ascii') if hashed else None


def sha1_b64(data):
    return b64encode(sha1(data).digest()).decode('ascii')


assert sha1_b64(b'hello') == 'qvTGHdzF6KLavt4PO0gs2a6pQ00='


def sha1_hex(data):
    return sha1(data).hexdigest()


assert sha1_hex(b'hello') == 'aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d'
