"""Unhandled exceptions, grouped in the app's own database.

Off unless STK_OBSERVE is set; `stk inspect failures` lists them. A row holds only
what the code itself says: the exception's type, the route or job, and the stack's
files and source lines. The message, the URL and the request are never stored: they
can hold secrets, personal data, or text a stranger wrote for whoever reads this.
"""

import asyncio
import contextvars
import hashlib
import logging
import os
import sys
import traceback
from datetime import datetime, timedelta
from itertools import dropwhile

from quart import (
    current_app,
    has_app_context,
    has_request_context,
    request,
    websocket,
)
from sqlalchemy import Column, DateTime, Integer, String, Text, delete

import stk.extensions as ext
from stk.extensions import Base

logger = logging.getLogger(__name__)

INTERVAL = 5  # seconds between two writes of one process, however many errors
TIMEOUT = 10  # seconds one write may take
MAX_PENDING = 100  # different failures held between two writes
MAX_FRAMES = 30
MAX_CHAIN = 5  # exceptions followed through `from`, context and groups
RETENTION = timedelta(days=30)

_pending: dict[str, dict] = {}
_writer: asyncio.Task | None = None
_stop: asyncio.Event | None = None


class StkFailure(Base):
    """One failure, however often it happened. Its id is a hash of where it broke."""

    __tablename__ = "stk_failure"

    id = Column(String(16), primary_key=True)
    kind = Column(String(16), nullable=False)  # request, job, task or mcp
    name = Column(String(255), nullable=False)  # "GET /notes/<int:id>", a job's name
    error = Column(String(255), nullable=False)
    location = Column(String(255), nullable=False)
    trace = Column(Text, nullable=False)
    count = Column(Integer, nullable=False)
    first_seen = Column(DateTime, nullable=False)
    last_seen = Column(DateTime, nullable=False)

    def to_dict(self):
        return {
            "id": self.id,
            "kind": self.kind,
            "name": self.name,
            "error": self.error,
            "location": self.location,
            "count": self.count,
            "first_seen": self.first_seen.strftime("%Y-%m-%d %H:%M:%S"),
            "last_seen": self.last_seen.strftime("%Y-%m-%d %H:%M:%S"),
            "trace": self.trace,
        }


def record(error, kind="request", name=None):
    """Count `error` and return at once; a task stores it. Never raises.

    stk calls this wherever it logs an exception of the app. An app that handles
    `Exception` itself calls it from its own handler.
    """
    global _writer, _stop
    if not has_app_context() or not current_app.config.get("STK_OBSERVE"):
        return
    try:
        row = _describe(error, kind, name or _route(), current_app.root_path)
        if seen := _pending.get(row["id"]):
            seen["count"] += 1
            seen["last_seen"] = row["last_seen"]
        elif len(_pending) < MAX_PENDING:
            _pending[row["id"]] = row
        if _writer is None or _writer.done():
            _stop = asyncio.Event()
            # An empty context, so the task does not keep this request alive.
            _writer = asyncio.create_task(_write(_stop), context=contextvars.Context())
    except Exception:
        logger.warning("Could not record a failure", exc_info=True)


async def flush():
    """Store what is waiting now, before the process closes its engine."""
    if _writer is not None and not _writer.done():
        _stop.set()
        await _writer


async def _write(stop):
    while _pending:
        rows = [_pending[key] for key in sorted(_pending)]
        _pending.clear()
        try:
            async with asyncio.timeout(TIMEOUT):
                await _store(rows)
        except Exception:
            # Dropped, not retried: each is in the log already, and a database that
            # is down must not turn into a loop here.
            logger.warning("Could not store %d failure(s)", len(rows), exc_info=True)
        try:
            await asyncio.wait_for(stop.wait(), INTERVAL)
        except TimeoutError:
            pass


async def _store(rows):
    from sqlalchemy.dialects import postgresql, sqlite

    dialect = {"postgresql": postgresql, "sqlite": sqlite}[ext.engine.dialect.name]
    async with ext.async_session_factory() as session:
        for row in rows:
            insert = dialect.insert(StkFailure).values(row)
            # Another process may hold the same failure: add to its row. The trace
            # is replaced, since line numbers move with each deploy.
            latest = {
                key: insert.excluded[key]
                for key in ("kind", "name", "location", "trace", "last_seen")
            }
            await session.execute(
                insert.on_conflict_do_update(
                    index_elements=["id"],
                    set_=latest | {"count": StkFailure.count + insert.excluded.count},
                )
            )
        cutoff = datetime.now() - RETENTION
        await session.execute(delete(StkFailure).where(StkFailure.last_seen < cutoff))
        await session.commit()


def _route():
    """The matched route's pattern; the URL itself is the visitor's text."""
    scope = request if has_request_context() else websocket
    rule = scope.url_rule
    return f"{scope.method} {rule.rule}" if rule else "no route"


def _chain(error):
    """`error`, then what caused it, outermost first."""
    chain = []
    while error is not None and len(chain) < MAX_CHAIN:
        chain.append(error)
        if isinstance(error, BaseExceptionGroup):
            error = error.exceptions[0]
        elif error.__cause__ is not None or error.__suppress_context__:
            error = error.__cause__
        else:
            error = error.__context__
    return chain


def _describe(error, kind, name, package):
    """The row for `error`, from its types and stack frames alone.

    The id hashes each exception's type and the app's own functions on its stack,
    plus the source line that failed. Line numbers and library frames stay out, so
    an edit elsewhere in the file or an upgrade keeps the group.
    """
    package = os.path.join(package, "")
    beside = len(os.path.join(os.path.dirname(os.path.dirname(package)), ""))
    roots = sorted({os.path.join(path, "") for path in sys.path if path}, key=len)

    def own(frame):
        return frame.filename.startswith(package)

    def short(frame):
        # Never a machine's path: it says where the app lives, and splits groups.
        if own(frame):
            return frame.filename[beside:]
        for root in reversed(roots):
            if frame.filename.startswith(root):
                return frame.filename[len(root) :]
        return os.path.basename(frame.filename)

    stacks = []
    for item in _chain(error):
        cls = type(item)
        label = f"{cls.__module__}.{cls.__qualname__}".removeprefix("builtins.")
        frames = traceback.extract_tb(item.__traceback__, limit=-MAX_FRAMES)
        stacks.append((label, list(frames)))

    in_app = any(own(frame) for _, frames in stacks for frame in frames)
    shape, lines, culprit = [] if in_app else [kind, name], [], None
    for label, frames in stacks:
        counted = [frame for frame in frames if own(frame) or not in_app]
        shape.append(label)
        # Each function once, so a recursion has one shape at any depth.
        shape += dict.fromkeys(f"{short(frame)} {frame.name}" for frame in counted)
        if culprit is None and counted:
            culprit = counted[-1]
        lines.append(f"caused by {label}" if lines else label)
        # The server's own frames come before the app's first one; leave them out.
        shown = list(dropwhile(lambda frame: not own(frame), frames)) or frames
        for frame in shown:
            lines.append(f"  {short(frame)}:{frame.lineno} in {frame.name}")
            if frame.line:
                lines.append(f"    {frame.line[:200]}")
    shape.append((culprit.line or "") if culprit else "")

    now = datetime.now()
    return {
        "id": hashlib.sha256("\n".join(shape).encode()).hexdigest()[:16],
        "kind": kind,
        "name": name[:255],
        "error": stacks[0][0][:255],
        "location": f"{short(culprit)}:{culprit.lineno}"[:255] if culprit else "",
        "trace": "\n".join(lines),
        "count": 1,
        "first_seen": now,
        "last_seen": now,
    }
