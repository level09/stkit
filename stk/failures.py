"""The app's failures, grouped in its own database.

Off unless STK_OBSERVE is set; `stk inspect failures` lists them. A failure is any
error logged with its exception, so one that a handler catches, logs and answers
with a 412 counts like one that became a 500. A row holds only what the code itself
says: the exception's type, the route or job, and the stack's files and source lines.
The message, the URL and the request are never stored: they can hold secrets,
personal data, or text a stranger wrote for whoever reads this.
"""

import asyncio
import contextlib
import contextvars
import hashlib
import logging
import os
import subprocess
import sys
import threading
import traceback
from datetime import datetime, timedelta

from quart import has_request_context, has_websocket_context, request, websocket
from sqlalchemy import Column, DateTime, Integer, String, Text, case, delete

import stk.extensions as ext
from stk.extensions import Base

logger = logging.getLogger(__name__)

INTERVAL = 5  # seconds between two writes of one process, however many errors
TIMEOUT = 5  # seconds one write may take
MAX_PENDING = 100  # different failures held between two writes
OWN_FRAMES = 30  # of the app's own frames in a stored stack, the innermost
LIBRARY_FRAMES = 5  # of the library frames below them
MAX_CHAIN = 5  # exceptions followed through `from`, context and groups
RETENTION = timedelta(days=30)
STK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "")

# What the current task runs, as (kind, name), when that is not simply a request.
_operation = contextvars.ContextVar("stk_operation", default=None)
_IGNORED = ("ignored", "")  # the writer itself: a dead database must not feed it


class StkFailure(Base):
    """One failure, however often it happened. Its id is a hash of where it broke."""

    __tablename__ = "stk_failure"

    id = Column(String(16), primary_key=True)
    kind = Column(String(16), nullable=False)  # request, job, task, mcp or log
    name = Column(String(255), nullable=False)  # "GET /notes/<int:id>", a job's name
    error = Column(String(255), nullable=False)
    location = Column(String(255), nullable=False)
    trace = Column(Text, nullable=False)
    release = Column(String(64), nullable=False)  # the code that last failed, or ""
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
            "release": self.release,
            "count": self.count,
            "first_seen": self.first_seen.strftime("%Y-%m-%d %H:%M:%S"),
            "last_seen": self.last_seen.strftime("%Y-%m-%d %H:%M:%S"),
            "trace": self.trace,
        }


@contextlib.contextmanager
def operation(kind, name):
    """Name what runs inside, so a failure logged there says where it happened."""
    token = _operation.set((kind, name))
    try:
        yield
    finally:
        _operation.reset(token)


@contextlib.asynccontextmanager
async def observe(app):
    """Record the failures logged while this is open, if STK_OBSERVE is on.

    The web app and `stk worker` open it. A process of the app's own does too:
    `async with observe(app):` around its loop.
    """
    if not app.config.get("STK_OBSERVE"):
        yield
        return
    _ = app.logger  # Quart adds its own handler only while there is no other.
    recorder = _Recorder(app)
    writer = asyncio.create_task(recorder.run())
    logging.getLogger().addHandler(recorder)
    try:
        yield
    finally:
        logging.getLogger().removeHandler(recorder)
        recorder.stop.set()
        recorder.wake.set()
        await writer


class _Recorder(logging.Handler):
    """Counts logged exceptions in memory; its task writes them, never the caller."""

    def __init__(self, app):
        super().__init__()
        self.package = app.root_path
        self.revision = _release(app)  # Handler.release() is logging's own
        self.loop = asyncio.get_running_loop()
        self.wake = asyncio.Event()
        self.stop = asyncio.Event()
        self.guard = threading.Lock()  # threads log too
        self.pending: dict[str, dict] = {}
        self.dropped = 0

    def handle(self, record):
        # Not emit(), which runs under logging's own lock: code here that logs, or
        # an app reconfiguring logging meanwhile, could then deadlock.
        last = logging.lastResort
        # Python prints warnings itself only while no handler exists. This one
        # shows nothing, so it must not be what silences the server log.
        if last and record.levelno >= last.level and self._alone(record.name):
            last.handle(record)
        error = record.exc_info[1] if record.exc_info else None
        if record.levelno < logging.ERROR or error is None or record.name == __name__:
            return
        try:
            self._count(error, record.name)
        except Exception:
            logger.warning("Could not record a failure", exc_info=True)

    def _alone(self, name):
        """Whether recorders are the only handlers, and this is the first of them."""
        found = []
        current = logging.root.manager.loggerDict.get(name)
        if not isinstance(current, logging.Logger):  # the root, or a placeholder
            current = logging.root
        while current:
            found += current.handlers
            current = current.parent if current.propagate else None
        return found[:1] == [self] and all(isinstance(h, _Recorder) for h in found)

    def _count(self, error, source):
        # asyncio reports a lost task from whatever happens to run at that moment.
        kind, name = ("log", source) if source == "asyncio" else _where(source)
        if (kind, name) == _IGNORED or _seen(error):
            return
        row = _describe(error, kind, name, self.package) | {"release": self.revision}
        with self.guard:
            if known := self.pending.get(row["id"]):
                row["count"] += known["count"]
                row["first_seen"] = min(row["first_seen"], known["first_seen"])
                row["last_seen"] = max(row["last_seen"], known["last_seen"])
            elif len(self.pending) >= MAX_PENDING:
                self.dropped += 1
                return
            self.pending[row["id"]] = row
        self.loop.call_soon_threadsafe(self.wake.set)

    async def run(self):
        _operation.set(_IGNORED)
        while not self.stop.is_set():
            await self.wake.wait()
            self.wake.clear()
            await self._flush()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stop.wait(), INTERVAL)
        await self._flush()

    async def _flush(self):
        with self.guard:
            rows = [self.pending[key] for key in sorted(self.pending)]
            self.pending, dropped, self.dropped = {}, self.dropped, 0
        if dropped:
            logger.warning(
                "%d failure(s) not recorded: over %d different ones in %d seconds",
                dropped,
                MAX_PENDING,
                INTERVAL,
            )
        if not rows:
            return
        try:
            async with asyncio.timeout(TIMEOUT):
                await _store(rows)
        except Exception:
            # Dropped, not retried: each is in the log already, and a database that
            # is down must not turn into a loop here.
            logger.warning("Could not store %d failure(s)", len(rows), exc_info=True)


async def _store(rows):
    from sqlalchemy.dialects import postgresql, sqlite

    dialect = {"postgresql": postgresql, "sqlite": sqlite}[ext.engine.dialect.name]
    async with ext.async_session_factory() as session:
        for row in rows:
            insert = dialect.insert(StkFailure).values(row)
            new, old = insert.excluded, StkFailure
            # Another process may hold the same failure, and may have written a
            # later one first: add the counts, and keep the latest of the rest.
            later = new.last_seen >= old.last_seen
            latest = {
                key: case((later, new[key]), else_=getattr(old, key))
                for key in ("kind", "name", "location", "trace", "release", "last_seen")
            }
            await session.execute(
                insert.on_conflict_do_update(
                    index_elements=["id"],
                    set_=latest
                    | {
                        "count": old.count + new.count,
                        "first_seen": case(
                            (new.first_seen < old.first_seen, new.first_seen),
                            else_=old.first_seen,
                        ),
                    },
                )
            )
        cutoff = datetime.now() - RETENTION
        await session.execute(delete(StkFailure).where(StkFailure.last_seen < cutoff))
        await session.commit()


def _release(app):
    """STK_RELEASE, or the commit checked out where the app runs, or nothing."""
    if release := app.config.get("STK_RELEASE"):
        return release[:64]
    with contextlib.suppress(OSError, subprocess.SubprocessError):
        return subprocess.run(
            ["git", "rev-parse", "--short=12", "HEAD"],
            cwd=app.root_path,
            capture_output=True,
            text=True,
            timeout=2,
            check=True,
        ).stdout.strip()
    return ""


def _where(source):
    """The running operation, else the matched route, else the logger's name."""
    if current := _operation.get():
        return current
    if not has_request_context() and not has_websocket_context():
        return "log", source
    scope = request if has_request_context() else websocket
    rule = scope.url_rule
    # The route's pattern: the URL itself is the visitor's text.
    return "request", f"{scope.method} {rule.rule}" if rule else "no route"


def _seen(error):
    """Whether this exception, or the one it was raised from, was counted before.

    Code often logs an exception and raises it again. `stk_seen` is also set on
    the exceptions an app raises on purpose, such as JobFailed.
    """
    cause, seen = error, False
    for _ in range(MAX_CHAIN):
        if cause is None or seen:
            break
        seen = getattr(cause, "stk_seen", False)
        cause = cause.__cause__
    with contextlib.suppress(AttributeError, TypeError):
        error.stk_seen = True
    return seen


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
    roots = sorted({os.path.join(path, "") for path in sys.path if path}, key=len)

    def under(frame, root):
        path = frame.filename
        # A virtualenv inside the package is not the app's code.
        return path.startswith(root) and "site-packages" not in path[len(root) :]

    stacks = []
    for item in _chain(error):
        cls = type(item)
        label = f"{cls.__module__}.{cls.__qualname__}".removeprefix("builtins.")
        stacks.append((label, list(traceback.extract_tb(item.__traceback__))))

    # The code to blame: the app's, else stk's own, else whatever is there.
    every = [frame for _, frames in stacks for frame in frames]
    root = next(
        (r for r in (package, STK) if any(under(frame, r) for frame in every)), None
    )

    def own(frame):
        return root is None or under(frame, root)

    def short(frame):
        # Never a machine's path: it says where the app lives, and splits groups.
        for base in (package, STK):
            if under(frame, base):
                return frame.filename[len(os.path.dirname(base[:-1])) + 1 :]
        for path in reversed(roots):
            if frame.filename.startswith(path):
                return frame.filename[len(path) :]
        return os.path.basename(frame.filename)

    shape, lines, culprit = [] if root else [kind, name], [], None
    for label, frames in stacks:
        mine = [index for index, frame in enumerate(frames) if own(frame)]
        shape.append(label)
        # Each function once, so a recursion has one shape at any depth.
        shape += dict.fromkeys(f"{short(frames[i])} {frames[i].name}" for i in mine)
        if culprit is None and mine:
            culprit = frames[mine[-1]]
        lines.append(f"caused by {label}" if lines else label)
        # However deep a library goes, its frames never push out the app's.
        first = mine[-1] + 1 if mine else 0
        below = range(first, len(frames))[-LIBRARY_FRAMES:]
        for index in [*mine[-OWN_FRAMES:], *below]:
            frame = frames[index]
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
