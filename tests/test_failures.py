"""STK_OBSERVE groups logged exceptions, stores no message, and breaks nothing."""

import asyncio
import io
import json
import logging
import logging.config
import os
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

from click.testing import CliRunner
from sqlalchemy import select, text, update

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
log = logging.getLogger("shop.reminders")


@job(max_attempts=1)
async def failures_test_broken(session):
    raise LookupError(SECRET)


@job
async def failures_test_refused(session):
    raise JobFailed(SECRET)


@job(max_attempts=1)
async def failures_test_caught(session):
    try:
        raise OSError(SECRET)
    except OSError:
        log.exception("One reminder failed")


class FailureCase(unittest.IsolatedAsyncioTestCase):
    observe = True

    def setUp(self):
        url = self.enterContext(migrated_database_url(None, DATABASE))
        config = type(
            "ObserveConfig",
            (TestingConfig,),
            {
                "SQLALCHEMY_DATABASE_URI": url,
                "STK_OBSERVE": self.observe,
                "STK_RELEASE": "v1",
            },
        )
        self.app = Stk(__name__, config=config)

        @self.app.get("/api/boom/<word>")
        async def boom(word):
            raise ValueError(f"cannot read {word}")

        @self.app.get("/api/caught")
        async def caught():
            try:
                await ext_query(SECRET)
            except Exception:
                log.exception("Error creating shop %s", SECRET)
                return {"message": "Error creating shop"}, 412

        async def ext_query(value):
            async with ext.async_session_factory() as session:
                await session.execute(text("select * from missing_table"), {})

        self.client = self.app.test_client()

    async def asyncSetUp(self):
        self.observing = None
        await self.start()

    async def asyncTearDown(self):
        await self.stop()
        await ext.engine.dispose()

    async def start(self):
        self.observing = failures.observe(self.app)
        await self.observing.__aenter__()

    async def stop(self):
        if self.observing:
            observing, self.observing = self.observing, None
            await observing.__aexit__(None, None, None)

    async def boom(self):
        response = await self.client.get(f"/api/boom/{SECRET}?q={SECRET}")
        self.assertEqual(response.status_code, 500)
        self.assertEqual(
            await response.get_json(), {"message": "Internal server error"}
        )

    async def rows(self):
        """What is stored once the process has stopped, as a deploy would do."""
        await self.stop()
        async with ext.async_session_factory() as session:
            query = select(StkFailure).order_by(StkFailure.name)
            rows = [row.to_dict() for row in await session.scalars(query)]
        await self.start()
        return rows


class RecordTests(FailureCase):
    async def test_a_repeated_failure_is_one_row_without_its_message(self):
        for _ in range(3):
            await self.boom()

        [row] = await self.rows()
        self.assertEqual(row["count"], 3)
        self.assertEqual(row["kind"], "request")
        self.assertEqual(row["name"], "GET /api/boom/<word>")
        self.assertEqual(row["error"], "ValueError")
        self.assertEqual(row["release"], "v1")
        self.assertRegex(row["location"], r"^tests/test_failures\.py:\d+$")
        self.assertIn('raise ValueError(f"cannot read {word}")', row["trace"])
        self.assertNotIn(SECRET, json.dumps(row))

        # A later write adds to the row, and names the release that still fails.
        self.app.config["STK_RELEASE"] = "v2"
        await self.stop()
        await self.start()
        await self.boom()
        [row] = await self.rows()
        self.assertEqual((row["count"], row["release"]), (4, "v2"))

    async def test_a_caught_and_logged_exception_is_a_failure_too(self):
        response = await self.client.get("/api/caught")
        self.assertEqual(response.status_code, 412)
        [row] = await self.rows()
        self.assertEqual((row["kind"], row["name"]), ("request", "GET /api/caught"))
        # The driver's frames are deep, and the app's line is still the one named.
        self.assertRegex(row["location"], r"^tests/test_failures\.py:\d+$")
        self.assertIn("in caught", row["trace"])
        self.assertNotIn(SECRET, json.dumps(row))

    async def test_an_error_after_the_response_is_recorded(self):
        @self.app.after_request
        async def late(response):
            raise RuntimeError(SECRET)

        self.app.testing = False
        response = await self.client.get("/api/missing")
        self.assertEqual(response.status_code, 500)
        self.assertIn("RuntimeError", [row["error"] for row in await self.rows()])

    async def test_http_errors_and_plain_messages_are_not_failures(self):
        self.assertEqual((await self.client.get("/missing")).status_code, 404)
        log.error("No exception here")
        self.assertEqual(await self.rows(), [])

    async def test_an_exception_logged_twice_counts_once(self):
        try:
            try:
                raise KeyError(SECRET)
            except KeyError as exc:
                log.exception("Logged where it happened")
                raise RuntimeError(SECRET) from exc
        except RuntimeError:
            log.exception("Logged again by the caller")
        [row] = await self.rows()
        self.assertEqual((row["error"], row["count"]), ("KeyError", 1))
        self.assertEqual((row["kind"], row["name"]), ("log", "shop.reminders"))

    async def test_jobs_tasks_and_their_deliberate_failures(self):
        async def broken_task():
            raise OSError(SECRET)

        async with self.app.app_context():
            for name in ("broken", "refused", "caught"):
                await enqueue(f"failures_test_{name}")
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
                ("job", "failures_test_caught", "OSError"),
                ("task", "broken_task", "OSError"),
            },
        )
        self.assertNotIn(SECRET, json.dumps(rows))

    async def test_a_thread_can_log_one(self):
        def work():
            try:
                raise OSError(SECRET)
            except OSError:
                log.exception("In a thread")

        await asyncio.to_thread(work)
        self.assertEqual([row["error"] for row in await self.rows()], ["OSError"])

    async def test_a_burst_writes_twice_at_most(self):
        with patch.object(failures, "_store", wraps=failures._store) as store:
            await asyncio.gather(*(self.boom() for _ in range(50)))
            [row] = await self.rows()
        self.assertEqual(row["count"], 50)
        self.assertLessEqual(store.call_count, 2)

    async def test_failures_over_the_limit_are_reported(self):
        with (
            patch.object(failures, "MAX_PENDING", 0),
            self.assertLogs("stk.failures", "WARNING") as logs,
        ):
            await self.boom()
            # Nothing else woke the writer; the count is told at the next write.
            await self.stop()
        self.assertIn("1 failure(s) not recorded", logs.output[0])

    async def stored(self):
        async with ext.async_session_factory() as session:
            [row] = await session.scalars(select(StkFailure))
            return {
                column.name: getattr(row, column.name)
                for column in StkFailure.__table__.columns
            }

    async def test_processes_add_to_the_same_row(self):
        await self.boom()
        await self.rows()
        values = await self.stored()
        await asyncio.gather(*(failures._store([dict(values)]) for _ in range(4)))
        [row] = await self.rows()
        self.assertEqual(row["count"], 5)

    async def test_an_older_write_arriving_late_moves_no_date_forward(self):
        await self.boom()
        await self.rows()
        new = await self.stored()
        first = new["first_seen"] - timedelta(seconds=9)
        late = new | {
            "first_seen": first,
            "last_seen": new["last_seen"] - timedelta(seconds=5),
            "release": "v0",
        }
        await failures._store([late])
        merged = await self.stored()
        self.assertEqual(merged["first_seen"], first)
        self.assertEqual(merged["last_seen"], new["last_seen"])
        self.assertEqual((merged["release"], merged["count"]), ("v1", 2))

    async def test_a_failure_not_seen_for_a_month_is_deleted(self):
        await self.boom()
        [old] = await self.rows()
        async with ext.async_session_factory() as session:
            await session.execute(
                update(StkFailure).values(
                    id="old", last_seen=StkFailure.last_seen - timedelta(days=31)
                )
                if DATABASE.startswith("postgresql")
                else text(
                    "update stk_failure set id = 'old',"
                    " last_seen = '2026-01-01 00:00:00.000000'"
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
                await self.stop()
            await self.start()
        self.assertEqual(await self.rows(), [])
        await self.boom()
        self.assertEqual(len(await self.rows()), 1)

    async def test_errors_of_the_writer_do_not_feed_it(self):
        calls = []

        async def failing(rows):
            calls.append(rows)
            try:
                raise OSError("database is down")
            except OSError:
                logging.getLogger("sqlalchemy.pool").exception("Cannot connect")

        with (
            patch.object(failures, "_store", failing),
            patch.object(failures, "INTERVAL", 0.01),
        ):
            await self.boom()
            await asyncio.sleep(0.1)
            await self.stop()
        self.assertEqual(len(calls), 1)

    async def test_the_response_does_not_wait_for_the_database(self):
        release = asyncio.Event()

        async def slow(rows):
            await release.wait()

        with patch.object(failures, "_store", slow):
            await asyncio.wait_for(self.boom(), 4)
            release.set()
            await self.stop()

    async def test_the_server_log_still_shows_what_only_python_printed(self):
        root = logging.getLogger()
        output = io.StringIO()
        with (
            patch.object(root, "handlers", [h for h in root.handlers if _ours(h)]),
            patch.object(logging, "lastResort", logging.StreamHandler(output)),
        ):
            log.warning("disk nearly full")
            logging.getLogger("shop").error("one line only")
            async with failures.observe(self.app):
                log.warning("printed once")
            with patch.object(logging, "lastResort", None):
                log.warning("switched off by the app")
        self.assertEqual(
            output.getvalue(), "disk nearly full\none line only\nprinted once\n"
        )

    async def test_logging_can_be_reconfigured_while_errors_arrive(self):
        def fail():
            for _ in range(200):
                try:
                    raise OSError(SECRET)
                except OSError:
                    log.exception("In a thread")

        def configure():
            for _ in range(200):
                logging.config.dictConfig(
                    {
                        "version": 1,
                        "incremental": False,
                        "disable_existing_loggers": False,
                    }
                )

        await asyncio.wait_for(
            asyncio.gather(asyncio.to_thread(fail), asyncio.to_thread(configure)), 20
        )

    async def test_the_web_app_observes_while_it_serves(self):
        await self.stop()
        async with self.app.test_app():
            self.assertTrue(any(map(_ours, logging.getLogger().handlers)))
        self.assertFalse(any(map(_ours, logging.getLogger().handlers)))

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


def _ours(handler):
    return isinstance(handler, failures._Recorder)


class OffTests(FailureCase):
    observe = False

    async def test_nothing_is_recorded(self):
        self.assertFalse(any(map(_ours, logging.getLogger().handlers)))
        await self.boom()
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
