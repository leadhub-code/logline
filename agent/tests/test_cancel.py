import asyncio

from logline_agent.coordinator import _cancel, cancel_and_wait


async def swallow_first_cancel(state):
    '''
    A task that loses its first cancellation and keeps running, as a task in
    asyncio.wait_for can before Python 3.12.
    '''
    try:
        await asyncio.sleep(10)
    except asyncio.CancelledError:
        state.append('swallowed')
    while True:
        await asyncio.sleep(0.01)


def test_cancel_and_wait_repeats_a_lost_cancellation():
    async def main():
        state = []
        task = asyncio.create_task(swallow_first_cancel(state))
        await asyncio.sleep(0)
        pending = await cancel_and_wait([task], timeout=2)
        return state, pending, task

    state, pending, task = asyncio.run(main())
    assert state == ['swallowed']
    assert pending == set()
    assert task.cancelled()


def test_cancel_and_wait_returns_tasks_that_do_not_end():
    async def main():
        release = asyncio.Event()

        async def ignore_cancels_until_released():
            while not release.is_set():
                try:
                    await asyncio.sleep(10)
                except asyncio.CancelledError:
                    pass

        task = asyncio.create_task(ignore_cancels_until_released())
        await asyncio.sleep(0)
        pending = await cancel_and_wait([task], timeout=0.3)
        release.set()
        task.cancel()
        await asyncio.wait({task})
        return pending, task

    pending, task = asyncio.run(main())
    assert pending == {task}


def test_cancel_and_wait_retrieves_exceptions():
    async def fail_on_cancel():
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            raise RuntimeError('failed while cancelled') from None

    async def main():
        task = asyncio.create_task(fail_on_cancel())
        await asyncio.sleep(0)
        assert await cancel_and_wait([task], timeout=2) == set()
        assert isinstance(task.exception(), RuntimeError)

    asyncio.run(main())


def test_cleanup_cancel_is_not_interrupted_by_cancelling_the_caller():
    async def main():
        state = []
        inner = asyncio.create_task(swallow_first_cancel(state))
        await asyncio.sleep(0)

        async def cleanup():
            try:
                await asyncio.sleep(10)
            finally:
                await _cancel(inner)

        outer = asyncio.create_task(cleanup())
        await asyncio.sleep(0)
        outer.cancel()
        await asyncio.sleep(0.02)
        outer.cancel()  # a second cancellation while the cleanup waits for inner
        await asyncio.wait({outer}, timeout=2)
        return state, inner, outer

    state, inner, outer = asyncio.run(main())
    assert state == ['swallowed']
    assert inner.cancelled()
    assert outer.done()
