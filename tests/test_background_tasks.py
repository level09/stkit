"""Fire-and-forget tasks: the event loop alone does not keep one alive."""

import asyncio
import gc
import unittest
import weakref

from stk.tasks import run_in_background


class BackgroundTaskTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_task_nobody_holds_survives_garbage_collection(self):
        waiting, finished = [], []

        async def work():
            future = asyncio.get_running_loop().create_future()
            waiting.append(weakref.ref(future))
            await future
            finished.append(True)

        await run_in_background(work())
        await asyncio.sleep(0)
        gc.collect()

        future = waiting[0]()
        self.assertIsNotNone(future, "the task was collected before it finished")
        future.set_result(None)
        del future
        await asyncio.sleep(0.01)
        self.assertEqual(finished, [True])

    async def test_a_finished_task_is_released(self):
        async def work():
            pass

        task = weakref.ref(await run_in_background(work()))
        await asyncio.sleep(0.01)
        gc.collect()
        self.assertIsNone(task())


if __name__ == "__main__":
    unittest.main()
