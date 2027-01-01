"""Async background tasks, and durable jobs that survive a restart.

Usage:
    from stk.tasks import enqueue, job, run_in_background

    await run_in_background(send_welcome_email(user_id=123))  # this process only

    @job
    async def send_report(session, user_id): ...

    await enqueue("send_report", user_id=123)  # `stk worker` runs it
    await enqueue_at(timedelta(days=1), "send_report", user_id=123)  # tomorrow
"""

import asyncio
import logging
import signal
import traceback
from datetime import datetime, timedelta
from functools import partial

from sqlalchemy import case, delete, select, update

import stk.extensions as ext
from stk import failures
from stk.tasks.models import Job

logger = logging.getLogger(__name__)

JOBS = {}
TIMEOUTS = {}  # job name -> seconds, for jobs that set their own
MAX_ATTEMPTS = {}  # likewise
# The event loop keeps only weak references to tasks, so one that nobody else
# holds can be garbage collected before it finishes.
_background = set()
_running = None  # the job task `stk worker` is awaiting, for a clean shutdown
TIMEOUT = 3600
YEAR = 365 * 24 * 3600  # no job needs longer, and a huge one overflows the claim
POLL_SECONDS = 2
RECOVER_SECONDS = 60
# A live worker cancels its job at its timeout; the grace covers recording that.
LEASE_GRACE = timedelta(seconds=60)


class JobFailed(Exception):
    """Raise in a job to fail it for good: rolled back and recorded, never retried."""

    stk_seen = True  # raised on purpose, so stk.failures leaves it out


async def run_in_background(coro):
    """Fire-and-forget async task with error logging.

    Use for work that doesn't need a result: emails, webhooks, cache warming, etc.
    The task runs in the current event loop, no extra processes, no Redis.
    """
    with failures.operation("task", getattr(coro, "__qualname__", "background task")):
        task = asyncio.create_task(coro)
        _background.add(task)
        task.add_done_callback(_background.discard)
        task.add_done_callback(_log_task_exception)
    return task


async def run_with_session(coro_factory):
    """Fire-and-forget async task that gets its own DB session.

    coro_factory is an async callable that takes a session argument:
        async def my_task(session):
            await session.execute(...)

        await run_with_session(my_task)
    """

    async def _wrapper():
        async with ext.async_session_factory() as session:
            try:
                await coro_factory(session)
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    return await run_in_background(_wrapper())


def _log_task_exception(task: asyncio.Task):
    if not task.cancelled() and task.exception():
        logger.error(
            "Background task failed: %s", task.exception(), exc_info=task.exception()
        )


async def cleanup_expired_sessions(max_age=timedelta(hours=8)):
    """Deactivate sessions past `max_age` and delete very old rows.

    `max_age` is the app's SECURITY_SESSION_MAX_AGE: no session outlives it,
    however active. None (no absolute limit) leaves every row's flag alone.
    """
    from stk.user.models import Session

    async with ext.async_session_factory() as session:
        delete_cutoff = datetime.now() - timedelta(days=30)

        if max_age is not None:
            await session.execute(
                update(Session)
                .where(
                    Session.is_active == True,  # noqa: E712
                    Session.created_at < datetime.now() - max_age,
                )
                .values(is_active=False)
            )
        await session.execute(delete(Session).where(Session.created_at < delete_cutoff))
        await session.commit()
        logger.info("Session cleanup complete")


def job(fn=None, *, timeout=None, max_attempts=None):
    """Register an async `fn(session, **payload)` as a durable job named `fn.__name__`.

    `@job(timeout=60)` replaces the worker's `--timeout` for this job, as its limit
    and its claim. `@job(max_attempts=1)` never starts it twice by itself.
    """
    if fn is None:
        return partial(job, timeout=timeout, max_attempts=max_attempts)
    if fn.__name__ in JOBS:
        raise ValueError(f"job {fn.__name__!r} is already registered")
    # Here, because a bad timeout would otherwise break every claim in the queue.
    if timeout is not None and not 0 < timeout <= YEAR:
        raise ValueError(
            f"job {fn.__name__!r}: timeout is over 0, up to {YEAR} seconds"
        )
    if max_attempts is not None and (type(max_attempts) is not int or max_attempts < 1):
        raise ValueError(f"job {fn.__name__!r}: max_attempts must be 1 or more")
    JOBS[fn.__name__] = fn
    if timeout is not None:
        TIMEOUTS[fn.__name__] = timeout
    if max_attempts is not None:
        MAX_ATTEMPTS[fn.__name__] = max_attempts
    return fn


async def enqueue(name, **payload):
    """Store a job for `stk worker` and return its id. The payload must be JSON."""
    return await enqueue_at(datetime.now(), name, **payload)


def job_at(when, name, /, **payload):
    """An unsaved job that runs no earlier than `when`, for a session of your own.

    `when` is a datetime, or a timedelta from now. Both arguments are
    positional-only, so no payload key can collide with them.
    """
    if name not in JOBS:
        raise ValueError(f"no job named {name!r}: register it with @job")
    if isinstance(when, timedelta):
        when = datetime.now() + when
    elif when.tzinfo is not None:
        # run_after is naive local time, like every datetime stk stores.
        when = when.astimezone().replace(tzinfo=None)
    return Job(
        name=name,
        payload=payload,
        run_after=when,
        max_attempts=MAX_ATTEMPTS.get(name, 3),
    )


async def enqueue_at(when, name, /, **payload):
    """Store a job that runs no earlier than `when` (see `job_at`); return its id."""
    async with ext.async_session_factory() as session:
        row = job_at(when, name, **payload)
        session.add(row)
        await session.commit()
        return row.id


def _owned(job_id, lease):
    """The job, only while this worker's claim on it still stands."""
    return update(Job).where(
        Job.id == job_id, Job.status == "running", Job.locked_until == lease
    )


async def _release(job_id, lease, **values):
    async with ext.async_session_factory() as session:
        await session.execute(_owned(job_id, lease).values(locked_until=None, **values))
        await session.commit()


async def run_next(timeout=TIMEOUT):
    """Claim the next due job and run it; False when none is due.

    The job's writes and its `done` mark commit together. A failure rolls the
    job back, records the traceback, and retries after 30s, 60s, ... until
    `max_attempts`, then leaves it `failed`; `JobFailed` does that at once.
    `timeout` is for jobs that did not register their own.
    """
    now = datetime.now()
    lease = now + timedelta(seconds=timeout) + LEASE_GRACE
    if TIMEOUTS:
        # The row's name is known only inside the claim, so the claim picks the lease.
        leases = {
            name: now + timedelta(seconds=seconds) + LEASE_GRACE
            for name, seconds in TIMEOUTS.items()
        }
        lease = case(leases, value=Job.name, else_=lease)
    due = (
        select(Job.id)
        .where(Job.status == "queued", Job.run_after <= now)
        .order_by(Job.run_after)
        .limit(1)
        # ponytail: SQLite drops FOR UPDATE; its single write lock keeps the claim
        # atomic but serializes workers. Run one worker there, PostgreSQL for more.
        .with_for_update(skip_locked=True)
        .scalar_subquery()
    )
    claim = (
        update(Job)
        .where(Job.id == due)
        .values(status="running", attempts=Job.attempts + 1, locked_until=lease)
        .returning(
            Job.id,
            Job.name,
            Job.payload,
            Job.attempts,
            Job.max_attempts,
            Job.locked_until,
        )
        .execution_options(synchronize_session=False)
    )
    async with ext.async_session_factory() as session:
        claimed = (await session.execute(claim)).one_or_none()
        await session.commit()
    if claimed is None:
        return False

    job_id, name, payload, attempts, max_attempts, lease = claimed
    async with ext.async_session_factory() as session:
        try:
            global _running
            with failures.operation("job", name):
                _running = asyncio.create_task(JOBS[name](session, **payload))
            try:
                # wait_for cancels the job itself on timeout or when this is cancelled.
                await asyncio.wait_for(_running, TIMEOUTS.get(name, timeout))
            finally:
                _running = None
            done = await session.execute(
                _owned(job_id, lease).values(
                    status="done", locked_until=None, last_error=None
                )
            )
            if done.rowcount != 1:
                # Recovered and handed to another worker meanwhile: its run wins.
                await session.rollback()
                logger.warning("Job %s (%s) lost its claim; discarded", job_id, name)
                return True
            await session.commit()
        except asyncio.CancelledError:
            # Stopped by SIGTERM or Ctrl-C: hand it back without spending an attempt.
            # A single-attempt job may have made its paid call already: never rerun it.
            await session.rollback()
            if max_attempts == 1:
                stopped = "worker stopped while the job ran; it allows one attempt"
                await _release(job_id, lease, status="failed", last_error=stopped)
            else:
                await _release(job_id, lease, status="queued", attempts=attempts - 1)
            raise
        except Exception as exc:
            await session.rollback()
            with failures.operation("job", name):
                logger.exception("Job %s (%s) failed", job_id, name)
            retry = attempts < max_attempts and not isinstance(exc, JobFailed)
            await _release(
                job_id,
                lease,
                status="queued" if retry else "failed",
                run_after=datetime.now() + timedelta(seconds=30 * 2 ** (attempts - 1)),
                last_error=traceback.format_exc(),
            )
    return True


async def recover():
    """Requeue jobs whose worker died (their lease ran out), or fail them at the cap."""
    stale = (Job.status == "running", Job.locked_until < datetime.now())
    lost = "worker lost: its claim expired before the job finished"
    async with ext.async_session_factory() as session:
        await session.execute(
            update(Job)
            .where(*stale, Job.attempts >= Job.max_attempts)
            .values(status="failed", locked_until=None, last_error=lost)
        )
        await session.execute(
            update(Job)
            # A claim may commit between these two updates: keep the cap here too.
            .where(*stale, Job.attempts < Job.max_attempts)
            .values(status="queued", locked_until=None, last_error=lost)
        )
        await session.commit()


async def work(timeout=TIMEOUT, until=None):
    """Run due jobs one at a time until SIGTERM, Ctrl-C, or `until()` is true.

    `until` is checked between jobs, so a job is never cut short by it.
    """
    stop = asyncio.Event()

    def shutdown():
        # Cancel only the job, never the worker mid-query: it hands the job back
        # and the loop ends at its next check.
        stop.set()
        if _running is not None:
            _running.cancel()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, shutdown)
    try:
        await _drain(timeout, stop, until)
    except asyncio.CancelledError:
        if not stop.is_set():
            raise


async def _drain(timeout, stop, until):
    recovered = None
    while not stop.is_set() and not (until and until()):
        # Also between jobs, so a queue that never empties still recovers.
        if recovered is None or datetime.now() - recovered >= timedelta(
            seconds=RECOVER_SECONDS
        ):
            await recover()
            recovered = datetime.now()
        if not await run_next(timeout):
            try:
                await asyncio.wait_for(stop.wait(), POLL_SECONDS)
            except TimeoutError:
                pass
