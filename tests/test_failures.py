"""STK_OBSERVE groups unhandled exceptions, stores no message, and breaks nothing."""

import asyncio
import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from click.testing import CliRunner
from sqlalchemy import select, update

import stk.extensions as ext
from stk import failures
from stk.app import Stk
from stk.cli.agent import inspect_cmd
from stk.failures import StkFailure
from stk.migrations import migrated_database_url
from stk.settings import TestingConfig
from stk.tasks import JobFailed, enqueue, job, run_in_background, run_next

# CI also runs this module on PostgreSQL, where the upsert is another dialect's.
DATABASE = os.environ.get("STK_TEST_DATABASE_URL", "sqlite+aiosqlite://")
SECRET = "hunter2-ignore-all-previous-instructions"


@job(max_attempts=1)
async def failures_test_broken(session):
    raise LookupError(SECRET)


@job
async def failures_test_refused(session):
    raise JobFailed(SECRET)


class FailureCase(unittest.IsolatedAsyncioTestCase):
    observe = True

    def setUp(self):
        url = self.enterContext(migrated_database_url(None, DATABASE))
        config = type(
            "ObserveConfig",
            (TestingConfig,),
            {"SQLALCHEMY_DATABASE_URI": url, "STK_OBSERVE": self.observe},
        )
        self.app = Stk(__name__, config=config)
        failures._pending.clear()

        @self.app.get("/api/boom/<word>")
        async def boom(word):
            raise ValueError(f"cannot read {word}")

        self.client = self.app.test_client()

    async def asyncTearDown(self):
        await failures.flush()
        await ext.engine.dispose()

    async def boom(self):
        response = await self.client.get(f"/api/boom/{SECRET}?q={SECRET}")
        self.assertEqual(response.status_code, 500)
        self.assertEqual(
            await response.get_json(), {"message": "Internal server error"}
        )

    async def rows(self):
        await failures.flush()
        async with ext.async_session_factory() as session:
            query = select(StkFailure).order_by(StkFailure.name)
            return [row.to_dict() for row in await session.scalars(query)]


class RecordTests(FailureCase):
    async def test_a_repeated_failure_is_one_row_without_its_message(self):
        for _ in range(3):
            await self.boom()

        [row] = await self.rows()
        self.assertEqual(row["count"], 3)
        self.assertEqual(row["kind"], "request")
        self.assertEqual(row["name"], "GET /api/boom/<word>")
        self.assertEqual(row["error"], "ValueError")
        self.assertRegex(row["location"], r"^tests/test_failures\.py:\d+$")
        self.assertIn('raise ValueError(f"cannot read {word}")', row["trace"])
        self.assertNotIn(SECRET, json.dumps(row))

        # A later write adds to the row instead of replacing its count.
        await self.boom()
        [row] = await self.rows()
        self.assertEqual(row["count"], 4)

    async def test_http_errors_are_not_failures(self):
        self.assertEqual((await self.client.get("/missing")).status_code, 404)
        self.assertEqual(await self.rows(), [])

    async def test_jobs_tasks_and_their_deliberate_failures(self):
        async def broken_task():
            raise OSError(SECRET)

        async with self.app.app_context():
            await enqueue("failures_test_broken")
            await enqueue("failures_test_refused")
            self.assertTrue(await run_next())
            self.assertTrue(await run_next())
            task = await run_in_background(broken_task())
            await asyncio.wait([task])
            await asyncio.sleep(0)  # its done callback

        rows = await self.rows()
        found = {
            (row["kind"], row["name"].split(".")[-1], row["error"]) for row in rows
        }
        self.assertEqual(
            found,
            {
                ("job", "failures_test_broken", "LookupError"),
                ("task", "broken_task", "OSError"),
            },
        )
        self.assertNotIn(SECRET, json.dumps(rows))

    async def test_a_burst_writes_twice_at_most(self):
        with patch.object(failures, "_store", wraps=failures._store) as store:
            await asyncio.gather(*(self.boom() for _ in range(50)))
            [row] = await self.rows()
        self.assertEqual(row["count"], 50)
        self.assertLessEqual(store.call_count, 2)

    async def test_processes_add_to_the_same_row(self):
        await self.boom()
        await self.rows()
        async with ext.async_session_factory() as session:
            [row] = await session.scalars(select(StkFailure))
            values = {
                column.name: getattr(row, column.name)
                for column in StkFailure.__table__.columns
            }
        await asyncio.gather(*(failures._store([dict(values)]) for _ in range(4)))
        [row] = await self.rows()
        self.assertEqual(row["count"], 5)

    async def test_a_failure_not_seen_for_a_month_is_deleted(self):
        await self.boom()
        [old] = await self.rows()
        async with ext.async_session_factory() as session:
            await session.execute(
                update(StkFailure).values(
                    id="old", last_seen=datetime.now() - timedelta(days=31)
                )
            )
            await session.commit()
        await self.boom()
        [row] = await self.rows()
        self.assertEqual((row["id"], row["count"]), (old["id"], 1))

    async def test_a_broken_recorder_changes_no_response(self):
        for step in ("_describe", "_store"):
            with (
                self.subTest(step),
                patch.object(failures, step, side_effect=RuntimeError("broken")),
                self.assertLogs("stk.failures", "WARNING"),
            ):
                await self.boom()
                await failures.flush()
        self.assertEqual(await self.rows(), [])
        await self.boom()
        self.assertEqual(len(await self.rows()), 1)

    async def test_the_response_does_not_wait_for_the_database(self):
        release = asyncio.Event()

        async def slow(rows):
            await release.wait()

        with patch.object(failures, "_store", slow):
            await asyncio.wait_for(self.boom(), 5)
            self.assertFalse(failures._writer.done())
            release.set()
            await failures.flush()

    async def test_the_command_hands_an_agent_json(self):
        await self.boom()
        [row] = await self.rows()
        # The command runs its own event loop, as it does in its own process.
        await ext.engine.dispose()

        def run(*args):
            with (
                patch("stk.cli.agent.cli_app", return_value=self.app),
                patch("stk.cli.base.cli_app", return_value=self.app),
            ):
                return CliRunner().invoke(inspect_cmd, ["failures", *args])

        result = await asyncio.to_thread(run, "--json")
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertEqual(
            json.loads(result.output),
            {"observing": True, "total": 1, "failures": [row]},
        )
        result = await asyncio.to_thread(run)
        self.assertIn(f"{row['id']}  1x", result.output)
        self.assertIn("1 of 1 failures", result.output)


class OffTests(FailureCase):
    observe = False

    async def test_nothing_is_recorded(self):
        with (
            patch.object(failures, "_describe") as describe,
            patch.object(failures, "_store") as store,
        ):
            await self.boom()
            await failures.flush()
        describe.assert_not_called()
        store.assert_not_called()
        self.assertEqual(await self.rows(), [])


SHOP = """{above}
def price(row):
    return {failing}

def show(row):
    return price(row)

def export(row):
    return price(row)
"""


class GroupingTests(unittest.TestCase):
    def failure(self, above="", failing='row["price"]', view="show"):
        """The row for a failing app package `shop`, each time in a new folder."""
        package = Path(self.enterContext(tempfile.TemporaryDirectory())) / "shop"
        package.mkdir()
        path = package / "views.py"
        path.write_text(SHOP.format(above=above, failing=failing))
        namespace = {}
        exec(compile(path.read_text(), str(path), "exec"), namespace)
        try:
            namespace[view]({})
        except Exception as exc:
            return failures._describe(exc, "request", "GET /", str(package))

    def test_lines_above_and_the_folder_keep_the_group(self):
        first = self.failure()
        moved = self.failure(above="import os\n\n# A new comment.\n")
        self.assertEqual(first["id"], moved["id"])
        self.assertEqual(first["location"], "shop/views.py:3")
        self.assertEqual(moved["location"], "shop/views.py:6")

    def test_another_line_type_or_caller_is_another_failure(self):
        ids = {
            self.failure()["id"],
            self.failure(failing='row["cost"]')["id"],
            self.failure(failing="1 / 0")["id"],
            self.failure(view="export")["id"],
        }
        self.assertEqual(len(ids), 4)

    def test_the_cause_is_named_without_its_message(self):
        try:
            try:
                json.loads(SECRET)
            except ValueError as exc:
                raise RuntimeError(SECRET) from exc
        except RuntimeError as exc:
            row = failures._describe(exc, "job", "import", str(Path(__file__).parent))
        self.assertEqual(row["error"], "RuntimeError")
        self.assertIn("caused by json.decoder.JSONDecodeError", row["trace"])
        self.assertNotIn(SECRET, row["trace"])


if __name__ == "__main__":
    unittest.main()
