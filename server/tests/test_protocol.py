'''
Protocol-level tests for the server: explicit agent-named target, length +
prefix_sha1 reporting (never rotate), idempotent in-band rename (the open fd
survives the rename), and the explicit offset check.

Uses the same in-process ``handle_client`` harness as ``test_handle_client``: a
whole scripted message sequence is queued up front and replayed in one go.
'''

from asyncio import IncompleteReadError, run
import gzip
import json
import logging
import lzma
import struct
import tracemalloc
from types import SimpleNamespace

from pytest import fixture, mark, raises

from logline_server import main, util
from logline_server.main import ProtocolError, apply_data, decompress_data, handle_client, handle_rename, recv_command, sha1_b64, sha1_hex
from logline_server.util import ZstdUnavailableError, zstd


CLIENT_TOKEN = 'secret'


def frame(command, metadata, data=None):
    metadata_bytes = json.dumps(metadata).encode('utf-8')
    if data is None:
        return f'{command} {len(metadata_bytes)}\n'.encode('ascii') + metadata_bytes
    return f'{command} {len(metadata_bytes)} {len(data)}\n'.encode('ascii') + metadata_bytes + data


def hello(target, prefix, directory='/var/log', **overrides):
    header = {
        'hostname': 'host.example.com',
        'directory': directory,
        'target': target,
        'prefix': {'length': len(prefix), 'sha1': sha1_b64(prefix)},
        'auth': {'client_token': CLIENT_TOKEN},
    }
    header.update(overrides)
    return frame('logline-agent-v1', header)


def data_frame(offset, payload, compression=None):
    return frame('data', {'offset': offset, 'compression': compression}, payload)


def rename_frame(src, dst):
    return frame('rename', {'from': src, 'to': dst})


class FakeReader:
    def __init__(self, data):
        self._buf = bytearray(data)

    async def readline(self):
        idx = self._buf.find(b'\n')
        if idx == -1:
            rest = bytes(self._buf)
            self._buf.clear()
            return rest
        line = bytes(self._buf[: idx + 1])
        del self._buf[: idx + 1]
        return line

    async def readexactly(self, n):
        if len(self._buf) < n:
            chunk = bytes(self._buf)
            self._buf.clear()
            raise IncompleteReadError(chunk, n)
        chunk = bytes(self._buf[:n])
        del self._buf[:n]
        return chunk


class FakeWriter:
    def __init__(self):
        self.buffer = bytearray()
        self.closed = False

    def get_extra_info(self, name):
        return ('127.0.0.1', 12345)

    def write(self, data):
        self.buffer.extend(data)

    async def drain(self):
        pass

    def close(self):
        self.closed = True


def make_conf(tmp_path):
    return SimpleNamespace(
        destination_directory=tmp_path,
        client_token_hashes={sha1_hex(CLIENT_TOKEN.encode('utf-8'))},
    )


def drive(conf, *messages):
    reader = FakeReader(b''.join(messages))
    writer = FakeWriter()
    run(handle_client(conf, reader, writer))
    return writer


def replies(writer):
    '''Parse the server's reply stream into a list of (status, payload).'''
    buf = bytes(writer.buffer)
    out = []
    i = 0
    while i < len(buf):
        nl = buf.index(b'\n', i)
        parts = buf[i:nl].decode('ascii').split()
        i = nl + 1
        payload = None
        if len(parts) == 2:
            n = int(parts[1])
            payload = json.loads(buf[i:i + n])
            i += n
        out.append((parts[0], payload))
    return out


def dst_dir(tmp_path):
    return tmp_path.resolve() / 'host.example.com' / 'var~log'


# --- tests ----------------------------------------------------------------


def test_create_and_append(tmp_path):
    conf = make_conf(tmp_path)
    writer = drive(
        conf,
        hello('app.log', b'2026'),
        data_frame(0, b'2026 hello'),
        data_frame(10, b' world'),
    )
    assert [r[0] for r in replies(writer)] == ['ok', 'ok', 'ok']
    assert replies(writer)[0][1] == {'length': 0, 'prefix_sha1': None}
    assert (dst_dir(tmp_path) / 'app.log').read_bytes() == b'2026 hello world'


def test_reports_existing_length_and_prefix(tmp_path):
    d = dst_dir(tmp_path)
    d.mkdir(parents=True)
    (d / 'app.log').write_bytes(b'2026 existing content')
    writer = drive(make_conf(tmp_path), hello('app.log', b'2026'))
    status, payload = replies(writer)[0]
    assert status == 'ok'
    assert payload['length'] == len(b'2026 existing content')
    assert payload['prefix_sha1'] == sha1_b64(b'2026')


def test_never_rotates_on_prefix_mismatch(tmp_path):
    d = dst_dir(tmp_path)
    d.mkdir(parents=True)
    (d / 'app.log').write_bytes(b'OLD content')
    # the agent's prefix does not match; the server must just report, never rotate
    writer = drive(make_conf(tmp_path), hello('app.log', b'NEWp'))
    assert replies(writer)[0][1]['prefix_sha1'] == sha1_b64(b'OLD ')
    assert (d / 'app.log').read_bytes() == b'OLD content'
    assert sorted(p.name for p in d.iterdir()) == ['app.log']


def test_rename_fd_survives_and_keeps_appending(tmp_path):
    conf = make_conf(tmp_path)
    drive(
        conf,
        hello('app.log', b'2026'),
        data_frame(0, b'first segment\n'),
        rename_frame('app.log', 'app.log.20260101T120000Z'),
        data_frame(14, b'late line\n'),  # trailing write lands in the renamed file
    )
    d = dst_dir(tmp_path)
    assert not (d / 'app.log').exists()
    assert (d / 'app.log.20260101T120000Z').read_bytes() == b'first segment\nlate line\n'


def test_rename_finalize_then_idempotent_replay(tmp_path):
    conf = make_conf(tmp_path)
    writer = drive(
        conf,
        hello('app.log', b'2026'),
        data_frame(0, b'segment body\n'),
        rename_frame('app.log', 'app.log.20260101T120000Z'),
        rename_frame('app.log.20260101T120000Z', 'app.log.20260101T120000Z.bd0fe0ff5ceeb'),
        # replay of the exact finalize: from is gone, to exists -> ok
        rename_frame('app.log.20260101T120000Z', 'app.log.20260101T120000Z.bd0fe0ff5ceeb'),
    )
    assert [r[0] for r in replies(writer)] == ['ok'] * 5
    d = dst_dir(tmp_path)
    assert (d / 'app.log.20260101T120000Z.bd0fe0ff5ceeb').read_bytes() == b'segment body\n'
    assert sorted(p.name for p in d.iterdir()) == ['app.log.20260101T120000Z.bd0fe0ff5ceeb']


def test_offset_mismatch_is_rejected(tmp_path):
    conf = make_conf(tmp_path)
    writer = drive(
        conf,
        hello('app.log', b'2026'),
        data_frame(0, b'hello'),
        data_frame(999, b'!'),  # wrong offset -> ProtocolError, connection closed
    )
    # header reply + first data reply only; the bad frame gets no 'ok'
    assert [r[0] for r in replies(writer)] == ['ok', 'ok']
    assert (dst_dir(tmp_path) / 'app.log').read_bytes() == b'hello'


def test_offset_is_checked_against_file_size_not_fd_position(tmp_path):
    # Two connections hold the same target open: a stale one the agent gave up
    # on, and the one it reconnected with. After the new one appends, the stale
    # fd's position no longer matches the file. A late frame on the stale fd at
    # its old position must not overwrite the appended bytes, and the next frame
    # at the real end of file must be accepted on either fd.
    path = tmp_path / 'app.log'
    path.write_bytes(b'')
    meta = lambda offset: {'offset': offset, 'compression': None}  # noqa: E731
    with path.open('rb+') as stale, path.open('rb+') as fresh:
        run(apply_data(fresh, path, meta(0), b'first line\n'))
        with raises(ProtocolError):
            run(apply_data(stale, path, meta(0), b'XXXXXXXXXXX\n'))
        run(apply_data(stale, path, meta(11), b'second line\n'))
        run(apply_data(fresh, path, meta(23), b'third line\n'))
    assert path.read_bytes() == b'first line\nsecond line\nthird line\n'


def test_late_first_frame_does_not_truncate_a_target_created_meanwhile(tmp_path):
    # A stale connection saw no target in its handshake. Meanwhile another
    # connection created the target and wrote to it. The stale connection's late
    # first frame at offset 0 must be rejected, not truncate the file.
    d = dst_dir(tmp_path)
    d.mkdir(parents=True)

    class CreateOnHandshake(FakeReader):
        async def readline(self):
            line = await super().readline()
            if line.startswith(b'data'):
                (d / 'app.log').write_bytes(b'written by the other connection\n')
            return line

    reader = CreateOnHandshake(hello('app.log', b'x') + data_frame(0, b'late frame\n'))
    run(handle_client(make_conf(tmp_path), reader, FakeWriter()))
    assert (d / 'app.log').read_bytes() == b'written by the other connection\n'


@mark.parametrize('compression, compress', [
    ('gzip', gzip.compress),
    ('lzma', lzma.compress),
    ('zst', zstd.compress),
])
def test_compressed_data_is_decompressed(tmp_path, compression, compress):
    conf = make_conf(tmp_path)
    writer = drive(
        conf,
        hello('app.log', b'2026'),
        data_frame(0, compress(b'2026 hello'), compression=compression),
        data_frame(10, compress(b' world'), compression=compression),
    )
    assert [r[0] for r in replies(writer)] == ['ok', 'ok', 'ok']
    assert (dst_dir(tmp_path) / 'app.log').read_bytes() == b'2026 hello world'


def test_zst_frame_without_content_size_is_decompressed(tmp_path):
    # Streaming compressors write frames without the content size, which
    # some zstd bindings cannot decompress in one call.
    compressor = zstd.ZstdCompressor()
    payload = compressor.compress(b'2026 streamed') + compressor.flush()
    conf = make_conf(tmp_path)
    writer = drive(conf, hello('app.log', b'2026'), data_frame(0, payload, compression='zst'))
    assert [r[0] for r in replies(writer)] == ['ok', 'ok']
    assert (dst_dir(tmp_path) / 'app.log').read_bytes() == b'2026 streamed'


def test_unsupported_compression_is_rejected(tmp_path):
    with raises(ProtocolError, match='Unsupported compression method'):
        run(decompress_data({'offset': 0, 'compression': 'brotli'}, b'hello'))
    conf = make_conf(tmp_path)
    writer = drive(conf, hello('app.log', b'2026'), data_frame(0, b'hello', compression='brotli'))
    assert [r[0] for r in replies(writer)] == ['ok']
    assert not (dst_dir(tmp_path) / 'app.log').exists()


@mark.parametrize('compression', ['gzip', 'lzma', 'zst'])
def test_corrupt_compressed_data_is_rejected(tmp_path, compression):
    with raises(ProtocolError, match='Failed to decompress'):
        run(decompress_data({'offset': 0, 'compression': compression}, b'not compressed'))
    conf = make_conf(tmp_path)
    writer = drive(conf, hello('app.log', b'2026'), data_frame(0, b'not compressed', compression=compression))
    assert [r[0] for r in replies(writer)] == ['ok']
    assert not (dst_dir(tmp_path) / 'app.log').exists()


def without_zstd(monkeypatch):
    '''Make the server behave as if neither compression.zstd nor backports.zstd were installed.'''
    monkeypatch.setattr(util, 'zstd', None)
    monkeypatch.setattr(main, 'ZSTD_AVAILABLE', False)
    monkeypatch.setattr(main, 'ZstdError', util._NoZstdError)


def test_zst_without_zstd_support_fails_only_zst_frames(tmp_path, monkeypatch):
    without_zstd(monkeypatch)
    with raises(ZstdUnavailableError):
        run(decompress_data({'offset': 0, 'compression': 'zst'}, zstd.compress(b'hello')))
    conf = make_conf(tmp_path)
    writer = drive(conf, hello('app.log', b'2026'), data_frame(0, gzip.compress(b'2026 hello'), compression='gzip'))
    assert [r[0] for r in replies(writer)] == ['ok', 'ok']
    assert (dst_dir(tmp_path) / 'app.log').read_bytes() == b'2026 hello'



def test_startup_warns_without_zstd_support(monkeypatch, caplog):
    without_zstd(monkeypatch)

    async def fail_create_server(conf, limiter):
        raise RuntimeError('stop after the startup checks')

    monkeypatch.setattr(main, 'init_metrics', lambda conf: None)
    monkeypatch.setattr(main, 'create_server', fail_create_server)
    with raises(RuntimeError, match='stop after the startup checks'):
        run(main.async_main(SimpleNamespace(max_connections=10)))
    assert 'Zstandard decompression is not available' in caplog.text


@fixture
def protocol_errors(monkeypatch):
    errors = []
    monkeypatch.setattr(main, 'record_protocol_error', errors.append)
    return errors


def test_frames_at_the_size_limits_are_accepted():
    metadata = json.dumps({'pad': ''}).encode()
    metadata = metadata[:-2] + b'x' * (main.max_metadata_size - len(metadata)) + b'"}'
    assert len(metadata) == main.max_metadata_size
    frame_bytes = b'data %d %d\n' % (len(metadata), main.max_data_size) + metadata + bytes(main.max_data_size)
    command, parsed, data = run(recv_command(FakeReader(frame_bytes)))
    assert (command, len(parsed['pad']), len(data)) == ('data', main.max_metadata_size - 11, main.max_data_size)


def test_oversized_metadata_is_rejected_before_reading_it(tmp_path, protocol_errors):
    # Checked before authentication: the header is the first frame.
    with raises(ProtocolError, match='Frame too large'):
        run(recv_command(FakeReader(b'logline-agent-v1 %d\n' % (main.max_metadata_size + 1)), first=True))
    conf = make_conf(tmp_path)
    writer = drive(conf, b'logline-agent-v1 %d\n' % (main.max_metadata_size + 1))
    assert replies(writer) == []
    assert protocol_errors == ['frame_too_large', 'frame_too_large']


def test_data_in_the_handshake_is_rejected_before_reading_it():
    with raises(ProtocolError, match='Unexpected data in the first command'):
        run(recv_command(FakeReader(b'logline-agent-v1 2 1000\n{}'), first=True))


def test_oversized_data_is_rejected_before_reading_it(protocol_errors):
    with raises(ProtocolError, match='Frame too large'):
        run(recv_command(FakeReader(b'data 2 %d\n{}' % (main.max_data_size + 1))))
    assert protocol_errors == ['frame_too_large']


@mark.parametrize('compression, compress', [
    ('gzip', gzip.compress),
    ('lzma', lzma.compress),
    ('zst', zstd.compress),
])
def test_decompressed_size_is_limited(tmp_path, monkeypatch, protocol_errors, compression, compress):
    monkeypatch.setattr(main, 'max_decompressed_size', 1000)
    assert run(decompress_data({'offset': 0, 'compression': compression}, compress(b'x' * 1000))) == b'x' * 1000
    with raises(ProtocolError, match='exceed 1000 bytes'):
        run(decompress_data({'offset': 0, 'compression': compression}, compress(b'x' * 1001)))
    # A frame of a few kB that expands to 100 MB is rejected without
    # expanding it: decompressing it whole would allocate over 100 MB.
    bomb = compress(bytes(100 * 1024 * 1024))
    assert len(bomb) < 100 * 1024
    was_tracing = tracemalloc.is_tracing()
    tracemalloc.start()
    tracemalloc.reset_peak()
    try:
        with raises(ProtocolError, match='exceed 1000 bytes'):
            run(decompress_data({'offset': 0, 'compression': compression}, bomb))
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        if not was_tracing:
            tracemalloc.stop()
    assert peak < 20 * 1024 * 1024
    assert protocol_errors == ['decompressed_too_large', 'decompressed_too_large']
    conf = make_conf(tmp_path)
    writer = drive(conf, hello('app.log', b'2026'), data_frame(0, bomb, compression=compression))
    assert [r[0] for r in replies(writer)] == ['ok']
    assert not (dst_dir(tmp_path) / 'app.log').exists()


def test_lzma_stream_needing_too_much_memory_is_rejected(protocol_errors):
    # A legacy .lzma header that declares a 1.5 GiB dictionary.
    stream = lzma.compress(b'hello', format=lzma.FORMAT_ALONE)
    stream = stream[:1] + struct.pack('<I', 1536 * 1024 * 1024) + stream[5:]
    with raises(ProtocolError, match='Failed to decompress lzma data'):
        run(decompress_data({'offset': 0, 'compression': 'lzma'}, stream))
    assert protocol_errors == ['bad_compressed_data']


def test_lzma_data_after_the_last_stream_is_rejected():
    stream = lzma.compress(b'hello')
    assert run(decompress_data({'offset': 0, 'compression': 'lzma'}, stream + lzma.compress(b' world'))) == b'hello world'
    with raises(ProtocolError, match='Failed to decompress lzma data'):
        run(decompress_data({'offset': 0, 'compression': 'lzma'}, stream + b'garbage'))
    # A second stream needing too much memory fails, it is not dropped.
    big_dict = lzma.compress(b'world', format=lzma.FORMAT_ALONE)
    big_dict = big_dict[:1] + struct.pack('<I', 1536 * 1024 * 1024) + big_dict[5:]
    with raises(ProtocolError, match='Failed to decompress lzma data'):
        run(decompress_data({'offset': 0, 'compression': 'lzma'}, stream + big_dict))


# --- handle_rename unit tests ---------------------------------------------


def test_handle_rename_neither_side_exists(tmp_path):
    with raises(ProtocolError):
        handle_rename(tmp_path, tmp_path / 'app.log', None,
                      {'from': 'app.log', 'to': 'app.log.sealed'})


def test_handle_rename_rejects_traversal(tmp_path):
    (tmp_path / 'app.log').write_bytes(b'x')
    with raises(ProtocolError):
        handle_rename(tmp_path, tmp_path / 'app.log', None,
                      {'from': 'app.log', 'to': '../escape'})


def test_handle_rename_idempotent_when_already_done(tmp_path):
    (tmp_path / 'sealed').write_bytes(b'x')
    result = handle_rename(tmp_path, tmp_path / 'live', None,
                           {'from': 'live', 'to': 'sealed'})
    assert result == tmp_path / 'live'
    assert (tmp_path / 'sealed').read_bytes() == b'x'


def hello_with_prefix_length(target, length):
    header = json.loads(hello(target, b'').split(b'\n', 1)[1])
    header['prefix'] = {'length': length, 'sha1': 'x'}
    return frame('logline-agent-v1', header)


def test_prefix_length_over_the_limit_is_rejected(tmp_path, protocol_errors):
    conf = make_conf(tmp_path)
    writer = drive(conf, hello_with_prefix_length('app.log', main.max_prefix_length + 1))
    assert replies(writer) == []
    assert protocol_errors == ['frame_too_large']


def test_prefix_at_the_limit_is_hashed_in_chunks(tmp_path, monkeypatch):
    monkeypatch.setattr(main, 'max_prefix_length', 3 * 1024 * 1024)
    content = bytes(range(256)) * (4 * 4096)  # 4 MiB, longer than the prefix
    d = dst_dir(tmp_path)
    d.mkdir(parents=True)
    (d / 'app.log').write_bytes(content)
    conf = make_conf(tmp_path)
    writer = drive(conf, hello_with_prefix_length('app.log', main.max_prefix_length))
    [(status, payload)] = replies(writer)
    assert payload == {'length': len(content), 'prefix_sha1': sha1_b64(content[:main.max_prefix_length])}


def test_client_token_is_not_logged(tmp_path, caplog):
    token = 'super-secret-client-token'
    conf = make_conf(tmp_path)
    conf.client_token_hashes = {sha1_hex(token.encode('utf-8'))}
    header = json.loads(hello('app.log', b'2026').split(b'\n', 1)[1])
    header['auth'] = {'client_token': token}
    with caplog.at_level(logging.DEBUG, logger='logline_server'):
        writer = drive(conf, frame('logline-agent-v1', header), data_frame(0, b'2026 hello'))
    assert [r[0] for r in replies(writer)] == ['ok', 'ok']
    assert 'Received logline-agent-v1' in caplog.text
    assert token not in caplog.text
    assert "'client_token': '<redacted>'" in caplog.text


@mark.parametrize('auth', [
    'super-secret-client-token',
    {'client_token': ['super-secret-client-token']},
], ids=['auth-is-a-string', 'token-is-not-a-string'])
def test_malformed_auth_does_not_log_the_token(tmp_path, caplog, auth):
    header = json.loads(hello('app.log', b'2026').split(b'\n', 1)[1])
    header['auth'] = auth
    with caplog.at_level(logging.DEBUG, logger='logline_server'):
        drive(make_conf(tmp_path), frame('logline-agent-v1', header))
    assert 'Protocol error' in caplog.text
    assert 'super-secret-client-token' not in caplog.text


def test_loggable_metadata():
    assert main.loggable_metadata({'a': 1, 'auth': {'client_token': 'topsecret-0123456'}, 'l': [{'client_token': 'x'}]}) == \
        {'a': 1, 'auth': {'client_token': '<redacted>'}, 'l': [{'client_token': '<redacted>'}]}
    assert main.loggable_metadata({'auth': 'token-sent-as-auth'}) == {'auth': '<redacted>'}


def test_loggable_metadata_bounds_nesting():
    deep = []
    for _ in range(2000):
        deep = [deep]
    masked = main.loggable_metadata({'a': deep})
    assert repr(masked).count('[') == main.max_logged_depth - 1


@mark.parametrize('header_bytes', [
    'X{"auth": {"client_token": "super-secret-client-token"}, "target": "app\xff.log"}'.encode('latin-1')[1:],
    b'\x00\x00' + b'{"auth": {"client_token": "super-secret-client-token"}}',
], ids=['invalid-utf8', 'looks-like-utf16'])
def test_undecodable_metadata_does_not_log_the_token(tmp_path, caplog, header_bytes):
    with caplog.at_level(logging.DEBUG, logger='logline_server'):
        drive(make_conf(tmp_path), b'logline-agent-v1 %d\n' % len(header_bytes) + header_bytes)
    assert 'Invalid JSON metadata' in caplog.text
    assert 'super-secret-client-token' not in caplog.text


def test_token_with_a_lone_surrogate_fails_authentication(tmp_path, caplog):
    header = json.loads(hello('app.log', b'2026').split(b'\n', 1)[1])
    header['auth'] = {'client_token': 'super-secret-\ud800-client-token'}
    with caplog.at_level(logging.DEBUG, logger='logline_server'):
        drive(make_conf(tmp_path), frame('logline-agent-v1', header))
    assert 'Unknown client token' in caplog.text
    assert 'super-secret' not in caplog.text
    assert 'Traceback' not in caplog.text


@mark.parametrize('metadata', [None, ['app.log', 'app.log.1']], ids=['null', 'list'])
def test_rename_with_non_object_metadata_is_a_protocol_error(tmp_path, monkeypatch, caplog, metadata):
    # This used to crash on metadata.get() and end the connection with a traceback.
    renames = []
    monkeypatch.setattr(main, 'record_rename', renames.append)
    with caplog.at_level(logging.DEBUG, logger='logline_server'):
        writer = drive(make_conf(tmp_path), hello('app.log', b'2026'), frame('rename', metadata))
    assert [r[0] for r in replies(writer)] == ['ok']
    assert renames == ['error']
    assert 'Protocol error' in caplog.text
    assert 'Failed to handle client' not in caplog.text
