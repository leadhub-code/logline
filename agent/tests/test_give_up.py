'''
Tests of when a segment gives up on a deleted file it cannot ship
(``Segment._note_failure``) and when its failure clock resets.
'''

import asyncio
from types import SimpleNamespace

import pytest

from logline_agent import coordinator
from logline_agent.coordinator import Segment, _EndSegment


class FakeConn:
    async def send_data(self, offset, data):
        pass

    def close(self):
        pass


@pytest.fixture(autouse=True)
def loop():
    # Segment creates an asyncio.Event, which needs a current event loop on
    # Python 3.9; run everything in one loop per test.
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    yield loop
    asyncio.set_event_loop(None)
    loop.close()


@pytest.fixture
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(coordinator, 'monotonic', lambda: now[0])
    return now


@pytest.fixture
def abandoned(monkeypatch):
    calls = []
    monkeypatch.setattr(coordinator, 'record_segment_abandoned', lambda: calls.append(1))
    return calls


def make_segment(path):
    conf = SimpleNamespace(abandon_deleted_files_after_seconds=60, prefix_length_bytes=50)
    seg = Segment(conf, None, path, path.open('rb'), 1, path.name, None, role_live=False)
    seg.conn = FakeConn()
    return seg


def test_first_failure_only_starts_the_clock(tmp_path, clock, abandoned):
    path = tmp_path / 'foo.log'
    path.write_bytes(b'data\n')
    seg = make_segment(path)
    path.unlink()
    seg._note_failure()
    assert seg._failing_since == 1000.0
    clock[0] += 59
    seg._note_failure()
    assert abandoned == []


def test_deleted_file_is_given_up_on_after_the_timeout(tmp_path, clock, abandoned):
    path = tmp_path / 'foo.log'
    path.write_bytes(b'data\n')
    seg = make_segment(path)
    path.unlink()
    seg._note_failure()
    clock[0] += 60
    with pytest.raises(_EndSegment):
        seg._note_failure()
    assert abandoned == [1]


def test_existing_file_is_never_given_up_on(tmp_path, clock, abandoned):
    path = tmp_path / 'foo.log'
    path.write_bytes(b'data\n')
    seg = make_segment(path)
    seg._note_failure()
    clock[0] += 10 ** 6
    seg._note_failure()
    assert abandoned == []


def test_clock_resets_when_the_server_has_everything(tmp_path, loop, clock, abandoned):
    # A failure long ago, then a working connection with nothing left to send:
    # a new failure must start a new clock instead of giving up at once.
    path = tmp_path / 'foo.log'
    path.write_bytes(b'data\n')
    seg = make_segment(path)
    seg._note_failure()
    seg.file_stream.seek(0, 2)  # the server has the whole file
    assert loop.run_until_complete(seg._drain_available()) is False
    assert seg._failing_since is None
    path.unlink()
    clock[0] += 10 ** 6
    seg._note_failure()
    assert abandoned == []
    assert seg._failing_since == clock[0]


def test_clock_resets_after_a_successful_send(tmp_path, loop, clock, abandoned):
    path = tmp_path / 'foo.log'
    path.write_bytes(b'data\n')
    seg = make_segment(path)
    seg._note_failure()
    assert loop.run_until_complete(seg._drain_available()) is True
    assert seg._failing_since is None
