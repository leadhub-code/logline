import asyncio
import gc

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
        errors = []
        asyncio.get_running_loop().set_exception_handler(lambda loop, context: errors.append(context['message']))
        task = asyncio.create_task(fail_on_cancel())
        await asyncio.sleep(0)
        assert await cancel_and_wait([task], timeout=2) == set()
        del task
        gc.collect()
        return errors

    # Without cancel_and_wait retrieving it, asyncio would report
    # "Task exception was never retrieved" when the task is collected.
    assert asyncio.run(main()) == []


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
    # Swallowing the second cancellation must not lose the first one.
    assert outer.cancelled()


async def wait_for_in_a_loop(fut):
    while True:
        await asyncio.wait_for(fut, timeout=10)
        await asyncio.sleep(0.01)


def lose_a_cancellation_in_wait_for(cancel):
    '''
    Cancel a task in the same loop iteration in which the future that its
    asyncio.wait_for waits for gets its result. Before Python 3.12 the
    cancellation is lost there; ``cancel`` must end the task anyway.
    '''
    async def main():
        fut = asyncio.get_running_loop().create_future()
        task = asyncio.create_task(wait_for_in_a_loop(fut))
        await asyncio.sleep(0)
        fut.set_result(1)
        await cancel(task)
        return task

    return asyncio.run(main())


def test_cancel_and_wait_ends_a_task_whose_wait_for_lost_the_cancellation():
    async def cancel(task):
        assert await cancel_and_wait([task], timeout=2) == set()

    assert lose_a_cancellation_in_wait_for(cancel).cancelled()


def test_cleanup_cancel_ends_a_task_whose_wait_for_lost_the_cancellation():
    async def cancel(task):
        await asyncio.wait_for(_cancel(task), timeout=2)

    assert lose_a_cancellation_in_wait_for(cancel).cancelled()
