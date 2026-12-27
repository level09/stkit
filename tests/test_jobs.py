"""Durable jobs: enqueue, claim, retry, failure, and recovery of a dead worker's job."""

import asyncio
import json
import os
import signal
import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

from quart import g
from quart_security import hash_password
from sqlalchemy import event, select, update

import stk.extensions as ext
from stk.app import Stk
from stk.settings import TestingConfig
from stk.tasks import (
    JOBS,
    LEASE_GRACE,
    TIMEOUTS,
    JobFailed,
    enqueue,
    enqueue_at,
    job,
    job_at,
    recover,
    run_next,
    work,
)
from stk.tasks.models import Job
from stk.testing import signed_in_client
from stk.user.models import Activity, Base, Role, User
from stk.user.views import api_jobs

calls = []


@job
async def jobs_test_record(session, user_id, action):
    session.add(Activity(user_id=user_id, action=action))
    calls.append(action)


@job
async def jobs_test_explode(session, user_id):
    session.add(Activity(user_id=user_id, action="never committed"))
    raise RuntimeError("boom")


@job
async def jobs_test_stolen(session, user_id):
    session.add(Activity(user_id=user_id, action="lost race"))
    # As if recovery requeued it and another worker claimed it meanwhile.
    await session.execute(
        update(Job)
        .where(Job.status == "running")
        .values(locked_until=datetime.now() + timedelta(days=1))
    )


@job
async def jobs_test_named(session, when, name):
    pass


@job
async def jobs_test_repeat(session, fail):
    session.add(job_at(timedelta(days=1), "jobs_test_repeat", fail=False))
    if fail:
        raise RuntimeError("boom")


@job
async def jobs_test_slow(session):
    await asyncio.sleep(5)


@job(timeout=0.05)
async def jobs_test_short(session):
    await asyncio.sleep(5)


@job(max_attempts=1)
async def jobs_test_once(session, error=None):
    if error:
        raise RuntimeError(error)
    await asyncio.sleep(5)


@job
async def jobs_test_hopeless(session, user_id):
    session.add(Activity(user_id=user_id, action="never committed"))
    raise JobFailed("bad input")


class JobsConfig(TestingConfig):
    STK_ENABLE_AGENT_LOGIN = True


class JobTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        calls.clear()
        self.app = Stk(__name__, config=JobsConfig)
        async with ext.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with ext.async_session_factory() as db:
            user = User(email="jobs@example.com", password="x", active=True)
            db.add(user)
            await db.commit()
            self.user_id = user.id

    async def asyncTearDown(self):
        await ext.engine.dispose()

    async def get(self, job_id):
        async with ext.async_session_factory() as db:
            return await db.get(Job, job_id)

    async def set(self, job_id, **values):
        async with ext.async_session_factory() as db:
            await db.execute(update(Job).where(Job.id == job_id).values(**values))
            await db.commit()

    async def activities(self):
        async with ext.async_session_factory() as db:
            return list(await db.scalars(select(Activity.action)))

    async def make_due(self, job_id):
        async with ext.async_session_factory() as db:
            await db.execute(
                update(Job)
                .where(Job.id == job_id)
                .values(run_after=datetime.now() - timedelta(seconds=1))
            )
            await db.commit()

    async def test_doctor_counts_only_queued_jobs_long_past_due(self):
        from stk.cli.doctor import overdue_jobs

        late = datetime.now() - timedelta(minutes=10)
        async with ext.async_session_factory() as db:
            db.add_all(
                [
                    job_at(late, "jobs_test_record", user_id=1, action="a"),
                    job_at(late, "jobs_test_record", user_id=1, action="b"),
                    job_at(
                        timedelta(minutes=-1), "jobs_test_record", user_id=1, action="c"
                    ),
                    Job(
                        name="jobs_test_record",
                        payload={},
                        status="failed",
                        run_after=late,
                    ),
                ]
            )
            await db.commit()
            count, oldest = await overdue_jobs(db)
        self.assertEqual((count, oldest), (2, late))

    async def test_enqueue_rejects_unregistered_name(self):
        with self.assertRaises(ValueError):
            await enqueue("jobs_test_missing")

    async def test_runs_job_and_commits_its_writes(self):
        job_id = await enqueue("jobs_test_record", user_id=self.user_id, action="sent")
        self.assertEqual((await self.get(job_id)).status, "queued")

        self.assertTrue(await run_next())
        self.assertFalse(await run_next())

        row = await self.get(job_id)
        self.assertEqual(
            (row.status, row.attempts, row.locked_until), ("done", 1, None)
        )
        self.assertEqual(calls, ["sent"])
        self.assertIn("sent", await self.activities())

    async def test_claims_in_run_after_order_and_skips_future_jobs(self):
        later = await enqueue_at(
            timedelta(hours=1), "jobs_test_record", user_id=self.user_id, action="b"
        )
        first = await enqueue("jobs_test_record", user_id=self.user_id, action="a")

        self.assertTrue(await run_next())
        self.assertFalse(await run_next())
        self.assertEqual(calls, ["a"])
        self.assertEqual((await self.get(first)).status, "done")
        self.assertEqual((await self.get(later)).status, "queued")

    async def test_enqueue_at_takes_a_time_and_leaves_payload_names_free(self):
        at = datetime.now().replace(microsecond=0) + timedelta(days=2)
        naive = await enqueue_at(at, "jobs_test_named", when="w", name="n")
        aware = await enqueue_at(
            at.astimezone(UTC), "jobs_test_named", when="w", name="n"
        )

        self.assertEqual((await self.get(naive)).run_after, at)
        self.assertEqual((await self.get(aware)).run_after, at)
        self.assertEqual((await self.get(naive)).payload, {"when": "w", "name": "n"})
        self.assertFalse(await run_next())
        with self.assertRaises(ValueError):
            await enqueue_at(at, "jobs_test_missing")

    async def test_a_job_queues_its_next_run_only_when_it_commits(self):
        await enqueue("jobs_test_repeat", fail=True)
        with self.assertLogs("stk.tasks", "ERROR"):
            self.assertTrue(await run_next())
        async with ext.async_session_factory() as db:
            self.assertEqual(len(list(await db.scalars(select(Job)))), 1)

        await enqueue("jobs_test_repeat", fail=False)
        self.assertTrue(await run_next())
        async with ext.async_session_factory() as db:
            rows = list(await db.scalars(select(Job).where(Job.status == "queued")))
        self.assertEqual(
            len(rows), 2, "the retry, and the next run of the one that ran"
        )

    async def test_failure_rolls_back_retries_with_backoff_then_fails(self):
        job_id = await enqueue("jobs_test_explode", user_id=self.user_id)

        with self.assertLogs("stk.tasks", "ERROR"):
            self.assertTrue(await run_next())
        row = await self.get(job_id)
        self.assertEqual((row.status, row.attempts), ("queued", 1))
        self.assertIn("RuntimeError: boom", row.last_error)
        self.assertGreater(row.run_after, datetime.now() + timedelta(seconds=20))
        self.assertFalse(await run_next(), "backoff keeps the retry out of reach")
        self.assertNotIn("never committed", await self.activities())

        for _ in range(2):
            await self.make_due(job_id)
            with self.assertLogs("stk.tasks", "ERROR"):
                self.assertTrue(await run_next())
        row = await self.get(job_id)
        self.assertEqual((row.status, row.attempts), ("failed", 3))
        await self.make_due(job_id)
        self.assertFalse(await run_next(), "a failed job is never claimed again")

    async def test_timeout_cancels_and_records_the_job(self):
        job_id = await enqueue("jobs_test_slow")
        with self.assertLogs("stk.tasks", "ERROR"):
            self.assertTrue(await run_next(timeout=0.05))
        row = await self.get(job_id)
        self.assertEqual(row.status, "queued")
        self.assertIn("TimeoutError", row.last_error)

    async def test_a_job_with_its_own_timeout_ignores_the_workers(self):
        short = await enqueue("jobs_test_short")
        with self.assertLogs("stk.tasks", "ERROR"):
            self.assertTrue(await run_next())
        self.assertIn("TimeoutError", (await self.get(short)).last_error)

    async def test_the_claim_lasts_as_long_as_the_jobs_own_timeout(self):
        # Longer than the registered 0.05s, to look at the claim while it runs.
        with patch.dict(TIMEOUTS, jobs_test_short=5):
            for name, seconds in [("jobs_test_short", 5), ("jobs_test_slow", 1000)]:
                with self.subTest(name):
                    job_id = await enqueue(name)
                    expected = datetime.now() + timedelta(seconds=seconds) + LEASE_GRACE
                    task = asyncio.create_task(run_next(timeout=1000))
                    await asyncio.sleep(0.2)
                    lease = (await self.get(job_id)).locked_until
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                    self.assertLess(abs(lease - expected), timedelta(seconds=2))
                    await self.set(job_id, status="cancelled")

    async def test_max_attempts_is_set_where_the_job_is_registered(self):
        job_id = await enqueue("jobs_test_once", error="boom")
        with self.assertLogs("stk.tasks", "ERROR"):
            self.assertTrue(await run_next())
        row = await self.get(job_id)
        self.assertEqual((row.status, row.attempts), ("failed", 1))
        self.assertEqual(job_at(timedelta(0), "jobs_test_slow").max_attempts, 3)

    async def test_a_single_attempt_job_is_not_rerun_after_the_worker_stops(self):
        job_id = await enqueue("jobs_test_once")
        task = asyncio.create_task(run_next())
        await asyncio.sleep(0.1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        row = await self.get(job_id)
        self.assertEqual((row.status, row.attempts), ("failed", 1))
        self.assertIn("worker stopped", row.last_error)

    async def test_job_failed_is_never_retried(self):
        job_id = await enqueue("jobs_test_hopeless", user_id=self.user_id)
        with self.assertLogs("stk.tasks", "ERROR"):
            self.assertTrue(await run_next())
        row = await self.get(job_id)
        self.assertEqual((row.status, row.attempts), ("failed", 1))
        self.assertIn("bad input", row.last_error)
        self.assertNotIn("never committed", await self.activities())

    async def test_only_an_expired_claim_is_stalled(self):
        now = datetime.now()
        for status, lease, stalled in [
            ("running", now - timedelta(minutes=1), True),
            ("running", now + timedelta(minutes=1), False),
            ("queued", None, False),
        ]:
            row = Job(
                name="x",
                payload={},
                status=status,
                locked_until=lease,
                run_after=now,
                created_at=now,
                updated_at=now,
            ).to_dict()
            self.assertEqual(row["stalled"], stalled)
            self.assertEqual(
                row["locked_until"], lease and lease.strftime("%Y-%m-%d %H:%M:%S")
            )

    async def test_stopping_the_worker_hands_the_job_back(self):
        job_id = await enqueue("jobs_test_slow")
        task = asyncio.create_task(run_next())
        await asyncio.sleep(0.1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        row = await self.get(job_id)
        self.assertEqual(
            (row.status, row.attempts, row.locked_until), ("queued", 0, None)
        )

    async def test_worker_that_lost_its_claim_discards_its_writes(self):
        job_id = await enqueue("jobs_test_stolen", user_id=self.user_id)
        self.assertTrue(await run_next())
        row = await self.get(job_id)
        # The other claimant still owns it; this run left no trace.
        self.assertEqual(row.status, "running")
        self.assertNotIn("lost race", await self.activities())

    async def test_sigterm_hands_back_the_running_job_and_stops_cleanly(self):
        job_id = await enqueue("jobs_test_slow")
        worker = asyncio.create_task(work())
        for _ in range(50):
            await asyncio.sleep(0.05)
            if (await self.get(job_id)).status == "running":
                break
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(worker, 5)  # returns, not CancelledError
        row = await self.get(job_id)
        self.assertEqual(
            (row.status, row.attempts, row.locked_until), ("queued", 0, None)
        )

    async def test_until_stops_the_worker_between_jobs(self):
        first = await enqueue("jobs_test_record", user_id=self.user_id, action="a")
        second = await enqueue("jobs_test_record", user_id=self.user_id, action="b")
        checks = []
        # False before the first job, true after it: the dev worker's code check.
        await asyncio.wait_for(
            work(until=lambda: checks.append(1) or len(checks) > 1), 5
        )
        statuses = {(await self.get(i)).status for i in (first, second)}
        self.assertEqual(statuses, {"done", "queued"})

    async def test_recovers_job_left_running_by_a_dead_worker(self):
        lost = await enqueue("jobs_test_record", user_id=self.user_id, action="lost")
        spent = await enqueue("jobs_test_record", user_id=self.user_id, action="spent")
        alive = await enqueue("jobs_test_record", user_id=self.user_id, action="alive")
        expired = datetime.now() - timedelta(minutes=1)
        async with ext.async_session_factory() as db:
            for job_id, attempts, lease in [
                (lost, 1, expired),
                (spent, 3, expired),
                (alive, 1, datetime.now() + timedelta(hours=1)),
            ]:
                await db.execute(
                    update(Job)
                    .where(Job.id == job_id)
                    .values(status="running", attempts=attempts, locked_until=lease)
                )
            await db.commit()

        await recover()

        self.assertEqual((await self.get(lost)).status, "queued")
        self.assertIn("worker lost", (await self.get(lost)).last_error)
        self.assertEqual((await self.get(spent)).status, "failed")
        self.assertEqual((await self.get(alive)).status, "running")
        self.assertTrue(await run_next())
        self.assertEqual(calls, ["lost"])

    async def test_recovery_never_requeues_a_spent_job_claimed_between_its_updates(
        self,
    ):
        job_id = await enqueue("jobs_test_once")
        fired = []

        # A claim whose lease is already over commits right after the first update.
        def claim(conn, cursor, statement, *_):
            if statement.startswith("UPDATE stk_job") and not fired:
                fired.append(1)
                conn.execute(
                    update(Job)
                    .where(Job.id == job_id)
                    .values(
                        status="running",
                        attempts=1,
                        locked_until=datetime.now() - timedelta(seconds=1),
                    )
                )

        engine = ext.engine.sync_engine
        event.listen(engine, "after_cursor_execute", claim)
        await recover()
        event.remove(engine, "after_cursor_execute", claim)
        self.assertEqual((await self.get(job_id)).status, "running")
        await recover()
        self.assertEqual((await self.get(job_id)).status, "failed")

    async def test_bad_limits_fail_at_registration(self):
        async def jobs_test_bad(session):
            pass

        for limits, error in [
            ({"timeout": 0}, ValueError),
            ({"timeout": float("inf")}, ValueError),
            ({"timeout": 1e12}, ValueError),
            ({"timeout": "60"}, TypeError),
            ({"max_attempts": 0}, ValueError),
            ({"max_attempts": "1"}, ValueError),
        ]:
            with self.subTest(limits), self.assertRaises(error):
                job(**limits)(jobs_test_bad)
        self.assertNotIn("jobs_test_bad", JOBS)

    async def test_a_stale_page_cannot_retry_a_job_someone_else_handled(self):
        job_id = await enqueue("jobs_test_once")
        await self.set(job_id, status="failed", attempts=1)
        async with ext.async_session_factory() as db:
            admin = User(
                email="boss@example.com",
                password=hash_password("x" * 12, app=self.app),
                active=True,
                roles=[Role(name="admin")],
            )
            db.add(admin)
            await db.commit()
        client = await signed_in_client(self.app, "boss@example.com")

        async def post(action, item, id=job_id):
            response = await client.post(f"/api/job/{id}/{action}", json={"item": item})
            return response.status_code

        page = (await self.get(job_id)).to_dict()
        self.assertEqual(await post("retry", {}), 400)
        self.assertEqual(await post("retry", page, id=999), 404)
        self.assertEqual(await post("cancel", page), 409)
        self.assertEqual(await post("retry", page), 200)
        row = await self.get(job_id)
        self.assertEqual((row.status, row.attempts), ("queued", 0))
        self.assertEqual(await post("cancel", row.to_dict()), 200)
        # Even when all of it happened within the second the page shows.
        read = datetime.fromisoformat(page["version"])
        moved = read.replace(microsecond=(read.microsecond + 1) % 1_000_000)
        await self.set(job_id, updated_at=moved)
        self.assertEqual(await post("retry", page), 409, "it was cancelled since")
        self.assertEqual((await self.get(job_id)).status, "cancelled")

    async def test_admin_lists_failed_jobs(self):
        failed = await enqueue("jobs_test_record", user_id=self.user_id, action="x")
        await enqueue("jobs_test_record", user_id=self.user_id, action="y")
        async with ext.async_session_factory() as db:
            await db.execute(
                update(Job).where(Job.id == failed).values(status="failed")
            )
            await db.commit()

        anonymous = await self.app.test_client().get("/api/jobs")
        self.assertNotEqual(anonymous.status_code, 200)

        async with self.app.test_request_context("/api/jobs?status=failed"):
            async with ext.async_session_factory() as db:
                g.db_session = db
                response = await api_jobs()
        body = json.loads(await response.get_data())
        self.assertEqual(body["total"], 1)
        self.assertEqual(body["items"][0]["id"], failed)

    async def test_a_list_sorts_by_its_own_columns_only(self):
        async with ext.async_session_factory() as db:
            db.add_all(
                Job(name=name, payload={}, attempts=1)
                for name in ("beta", "Alpha", "Gamma")
            )
            await db.commit()
            newest_first = ["Gamma", "Alpha", "beta"]
            for sort, names in {
                "name": ["Alpha", "beta", "Gamma"],
                "-name": ["Gamma", "beta", "Alpha"],
                "attempts": newest_first,  # ties keep the default order
                "": newest_first,
                "-": newest_first,
                "payload": newest_first,
            }.items():
                with self.subTest(sort):
                    async with self.app.test_request_context(f"/api/jobs?sort={sort}"):
                        g.db_session = db
                        body = json.loads(await (await api_jobs()).get_data())
                    self.assertEqual([job["name"] for job in body["items"]], names)


if __name__ == "__main__":
    unittest.main()
