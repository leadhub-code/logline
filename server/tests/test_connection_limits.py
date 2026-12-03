'''
Tests of the limits that protect the server from misbehaving clients: the
number of concurrent connections, frames that never finish arriving, and
command lines or metadata that cannot be parsed.
'''

from asyncio import CancelledError, StreamReader, create_task, run, sleep
import json
from logging import ERROR, WARNING
from time import monotonic
from types import SimpleNamespace

from pytest import fixture, raises

from logline_server import main
from logline_server.main import (
    ConnectionLimiter,
    ProtocolError,
    close_clients,
    ensure_open_files_limit,
    handle_limited_client,
    recv_command,
)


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


class FakeResource:
    RLIMIT_NOFILE = 7
    RLIM_INFINITY = -1

    def __init__(self, soft, hard, max_settable=None):
        self.limits = (soft, hard)
        self.max_settable = max_settable

    def getrlimit(self, which):
        return self.limits

    def setrlimit(self, which, limits):
        if self.max_settable is not None and limits[0] > self.max_settable:
            raise ValueError('not allowed')
        self.limits = limits


def test_open_files_limit_is_raised_when_allowed(monkeypatch, caplog):
    fake = FakeResource(1024, 524288)
    monkeypatch.setattr(main, 'resource', fake)
    ensure_open_files_limit(10000)
    assert fake.limits == (20100, 524288)
    assert 'open files limit' not in caplog.text


def test_open_files_limit_falls_back_to_open_max(monkeypatch, caplog):
    # macOS: unlimited hard limit, but the soft limit cannot exceed OPEN_MAX.
    fake = FakeResource(256, FakeResource.RLIM_INFINITY, max_settable=10240)
    monkeypatch.setattr(main, 'resource', fake)
    with caplog.at_level(WARNING):
        ensure_open_files_limit(10000)
    assert fake.limits == (10240, FakeResource.RLIM_INFINITY)
    assert 'open files limit (10240) is lower than the 20100' in caplog.text


def test_open_files_limit_warning_when_hard_limit_is_too_low(monkeypatch, caplog):
    fake = FakeResource(1024, 4096)
    monkeypatch.setattr(main, 'resource', fake)
    with caplog.at_level(WARNING):
        ensure_open_files_limit(10000)
    assert fake.limits == (4096, 4096)
    assert 'open files limit (4096)' in caplog.text


class ReplyWriter:
    def __init__(self):
        self.buffer = bytearray()

    def get_extra_info(self, name):
        return ('127.0.0.1', 12345)

    def write(self, data):
        self.buffer.extend(data)

    async def drain(self):
        pass

    def close(self):
        pass


def run_handle_client(conf, data):
    async def go():
        reader = StreamReader()
        reader.feed_data(data)
        reader.feed_eof()
        await main.handle_client(conf, reader, ReplyWriter())
    run(go())


def test_protocol_errors_are_logged_without_traceback(tmp_path, caplog):
    conf = SimpleNamespace(destination_directory=tmp_path, client_token_hashes=set())
    run_handle_client(conf, b'hello\n')
    records = [r for r in caplog.records if 'Protocol error' in r.getMessage()]
    assert len(records) == 1
    assert records[0].levelno == ERROR
    assert records[0].exc_info is None


def test_auth_failures_are_logged_without_traceback(tmp_path, caplog):
    conf = SimpleNamespace(destination_directory=tmp_path, client_token_hashes={'0' * 40})
    header = json.dumps({
        'hostname': 'host.example.com', 'directory': '/var/log', 'target': 'app.log',
        'prefix': {'length': 0, 'sha1': ''}, 'auth': {'client_token': 'wrong'},
    }).encode()
    run_handle_client(conf, b'logline-agent-v1 %d\n' % len(header) + header)
    records = [r for r in caplog.records if 'Unknown client token' in r.getMessage()]
    assert len(records) == 1
    assert records[0].exc_info is None


def test_close_clients_repeats_a_lost_cancellation():
    # A handler whose asyncio.wait_for loses the cancellation (before Python
    # 3.12) keeps serving; close_clients must cancel it again, not wait for
    # the whole shutdown_timeout.
    swallowed = []

    async def handler():
        try:
            await sleep(10)
        except CancelledError:
            swallowed.append(True)
        await sleep(10)

    async def go():
        task = create_task(handler())
        await sleep(0)
        t0 = monotonic()
        await close_clients({task})
        return task, monotonic() - t0

    task, elapsed = run(go())
    assert swallowed == [True]
    assert task.cancelled()
    assert elapsed < 1
