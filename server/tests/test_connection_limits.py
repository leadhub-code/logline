'''
Tests of the limits that protect the server from misbehaving clients: the
number of concurrent connections, frames that never finish arriving, and
command lines or metadata that cannot be parsed.
'''

from asyncio import StreamReader, run
from logging import WARNING

from pytest import fixture, raises

from logline_server import main
from logline_server.main import ConnectionLimiter, ProtocolError, ensure_open_files_limit, handle_limited_client, recv_command


class FakeWriter:
    def __init__(self):
        self.closed = False

    def get_extra_info(self, name):
        return ('127.0.0.1', 12345)

    def close(self):
        self.closed = True


@fixture
def protocol_errors(monkeypatch):
    errors = []
    monkeypatch.setattr(main, 'record_protocol_error', errors.append)
    return errors


def recv(data, eof=True, first=False):
    async def go():
        reader = StreamReader()
        reader.feed_data(data)
        if eof:
            reader.feed_eof()
        return await recv_command(reader, first=first)
    return run(go())


def test_connections_over_the_limit_are_closed(monkeypatch, caplog):
    served = []
    connections = []

    async def fake_handle_client(conf, reader, writer):
        served.append(writer)

    monkeypatch.setattr(main, 'handle_client', fake_handle_client)
    monkeypatch.setattr(main, 'record_connection', connections.append)
    limiter = ConnectionLimiter(2)
    limiter.active = 2
    writer = FakeWriter()
    with caplog.at_level(WARNING):
        run(handle_limited_client(None, limiter, None, writer))
        run(handle_limited_client(None, limiter, None, FakeWriter()))
    assert served == []
    assert writer.closed
    assert connections == ['rejected', 'rejected']
    # Warned once, not for every rejected connection.
    assert caplog.text.count('Rejecting connection') == 1

    limiter.active = 1
    run(handle_limited_client(None, limiter, None, writer))
    assert served == [writer]
    assert limiter.active == 1


def test_active_connections_are_counted_until_the_client_is_done(monkeypatch):
    limiter = ConnectionLimiter(5)
    seen = []

    async def fake_handle_client(conf, reader, writer):
        seen.append(limiter.active)
        raise RuntimeError('client failed')

    monkeypatch.setattr(main, 'handle_client', fake_handle_client)
    with raises(RuntimeError):
        run(handle_limited_client(None, limiter, None, FakeWriter()))
    assert seen == [1]
    assert limiter.active == 0


def test_too_long_command_line_is_a_protocol_error(protocol_errors):
    with raises(ProtocolError, match='Command line too long'):
        recv(b'x' * (128 * 1024) + b'\n')
    assert protocol_errors == ['bad_frame']


def test_size_with_too_many_digits_is_a_protocol_error(protocol_errors):
    with raises(ProtocolError, match='Failed to parse command line'):
        recv(b'data ' + b'9' * 5000 + b'\n')
    assert protocol_errors == ['bad_frame']


def test_invalid_json_metadata_is_a_protocol_error(protocol_errors):
    with raises(ProtocolError, match='Invalid JSON metadata'):
        recv(b'data 5\n{nope')
    assert protocol_errors == ['bad_frame']


def test_deeply_nested_json_metadata_does_not_crash_the_server():
    # Older Pythons raise RecursionError for it, which must become a protocol
    # error; newer ones parse it.
    deep = b'[' * 30000 + b']' * 30000
    try:
        command, metadata, data = recv(b'data %d\n' % len(deep) + deep)
    except ProtocolError as e:
        assert 'Invalid JSON metadata' in str(e)
    else:
        assert command == 'data'


def test_frame_that_stops_arriving_times_out(monkeypatch, protocol_errors):
    monkeypatch.setattr(main, 'frame_read_timeout', 0.05)
    with raises(ProtocolError, match='did not arrive within'):
        recv(b'data 2 100\n{}' + b'x' * 10, eof=False)
    assert protocol_errors == ['frame_timeout']


def test_open_files_limit_warning(caplog):
    ensure_open_files_limit(10)
    assert 'open files limit' not in caplog.text
    with caplog.at_level(WARNING):
        ensure_open_files_limit(10 ** 9)
    assert 'open files limit' in caplog.text


def test_protocol_errors_are_logged_without_traceback(tmp_path, caplog):
    from types import SimpleNamespace

    from test_protocol import FakeReader
    from test_protocol import FakeWriter as ReplyWriter

    conf = SimpleNamespace(destination_directory=tmp_path, client_token_hashes=set())
    with caplog.at_level(WARNING):
        run(main.handle_client(conf, FakeReader(b'hello\n'), ReplyWriter()))
    records = [r for r in caplog.records if 'Protocol error' in r.getMessage()]
    assert len(records) == 1
    assert records[0].exc_info is None
