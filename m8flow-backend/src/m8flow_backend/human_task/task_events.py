"""Live task events: one PostgreSQL listener per web process, fanned out to its streams.

Experimental, off unless ``M8FLOW_TASK_EVENTS_ENABLED`` is true. Events are hints:
they can be repeated, reordered or lost, and clients re-fetch through the normal API.

Everything on ``TaskEventHub`` runs on the event loop. Blocking work (candidate
lookups) runs in a small thread pool, one short tenant-bound transaction each.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import random
import time
import uuid
from collections import deque
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

import psycopg
from sqlalchemy import select

from m8flow_telemetry.metrics import (
    record_task_event_fallback,
    record_task_event_listener,
    set_task_event_streams_open,
)

LOGGER = logging.getLogger(__name__)

CHANNEL = "m8flow_task_events"
_PROBE_PREFIX = "probe:"
_KINDS = {
    "created": "task.created",
    "updated": "task.updated",
    "completed": "task.completed",
    "invalidated": "tasks.invalidated",
}


@dataclass(frozen=True)
class Settings:
    batch_seconds: float = 0.25
    max_streams: int = 500
    max_streams_per_user: int = 10
    client_queue: int = 50
    pending_limit: int = 5000
    lookup_threads: int = 2
    lookup_timeout: float = 5.0
    # Everyone who gets an event fetches at once. Pacing shared events keeps a large group
    # from taking all of the process's capacity; the last member waits longer instead.
    shared_event_interval: float = 0.05
    # Must end before the server's graceful shutdown limit (10 s in run_m8flow_backend.sh).
    drain_seconds: float = 6.0
    check_seconds: float = 10.0
    max_backoff: float = 30.0


@dataclass(frozen=True)
class Change:
    """One database notification. A hint, not a trusted fact."""

    kind: str
    tenant_id: str
    task_id: int | None = None
    instance_id: int | None = None
    user_id: int | None = None

    @classmethod
    def parse(cls, payload: str) -> Change | None:
        try:
            raw = json.loads(payload)
            kind, tenant = raw["kind"], raw["tenant"]
            ids = [raw.get(name) for name in ("task", "instance", "user")]
        except (ValueError, KeyError, TypeError, AttributeError):
            return None
        if kind not in _KINDS or not isinstance(tenant, str):
            return None
        if any(value is not None and type(value) is not int for value in ids):
            return None
        return cls(kind, tenant, *ids)


@dataclass(eq=False)
class Client:
    tenant_id: str
    user_id: int
    limit: int
    closed: str | None = None
    waiting_since: float | None = None  # when the oldest queued event reached this process
    _queue: deque[bytes] = field(default_factory=deque)
    _wake: asyncio.Event = field(default_factory=asyncio.Event)

    def push(self, message: bytes, received_at: float) -> None:
        if len(self._queue) >= self.limit:
            record_task_event_fallback("client_queue_full")
            self._queue.clear()
            message = invalidated(self.tenant_id)
        if self.waiting_since is None:
            self.waiting_since = received_at
        self._queue.append(message)
        self._wake.set()

    def close(self, reason: str) -> None:
        self.closed = self.closed or reason
        self._wake.set()

    async def next(self, timeout: float) -> tuple[bytes, float | None]:
        """Everything queued and when the oldest of it arrived, or (b"", None) after ``timeout`` or once closed."""
        if not self._queue and self.closed is None:
            try:
                await asyncio.wait_for(self._wake.wait(), max(timeout, 0))
            except TimeoutError:
                return b"", None
        self._wake.clear()
        data = b"".join(self._queue)
        self._queue.clear()
        waiting_since, self.waiting_since = self.waiting_since, None
        return data, waiting_since


def _encode(event: str, data: dict[str, object]) -> bytes:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n".encode()


def invalidated(tenant_id: str) -> bytes:
    return _encode("tasks.invalidated", {"tenant_id": tenant_id})


@dataclass(frozen=True)
class Recipients:
    by_task: dict[int, tuple[int | None, set[int]]]  # task id -> (instance id, user ids)
    by_instance: dict[int, set[int]]


def find_recipients(tenant_id: str, task_ids: set[int], instance_ids: set[int]) -> Recipients:
    """Current candidates, read in one transaction bound to ``tenant_id``.

    Blocking. The tenant filter is explicit as well as enforced by row-level security.
    """
    from m8flow_backend.auth.tenant_context import reset_context_tenant_id, set_context_tenant_id
    from m8flow_backend.db import get_session_factory
    from m8flow_core.models.work_item import WorkItemModel
    from m8flow_core.models.work_item_user import WorkItemUserModel

    result = Recipients({}, {})
    token = set_context_tenant_id(tenant_id)
    try:
        with get_session_factory()() as session:
            rows = session.execute(
                select(WorkItemModel.id, WorkItemModel.process_instance_id, WorkItemUserModel.user_id)
                .join(WorkItemUserModel, WorkItemUserModel.work_item_id == WorkItemModel.id)
                .where(
                    WorkItemModel.m8f_tenant_id == tenant_id,
                    WorkItemUserModel.m8f_tenant_id == tenant_id,
                    WorkItemModel.id.in_(task_ids) | WorkItemModel.process_instance_id.in_(instance_ids),
                )
            )
            for task_id, instance_id, user_id in rows:
                result.by_task.setdefault(task_id, (instance_id, set()))[1].add(user_id)
                result.by_instance.setdefault(instance_id, set()).add(user_id)
    finally:
        reset_context_tenant_id(token)
    return result


async def run_blocking(pool: ThreadPoolExecutor, call: Callable, *args):
    """Run ``call`` in ``pool`` with an empty context, so no tenant leaks between jobs."""
    return await asyncio.get_running_loop().run_in_executor(pool, contextvars.Context().run, call, *args)


class TaskEventHub:
    def __init__(self, dsn: str, settings: Settings | None = None, *, lookup=find_recipients) -> None:
        self.settings = settings or Settings()
        self.state = "starting"  # starting | on | off | lost | stopped
        self.streams = 0
        self._dsn = dsn
        self._lookup = lookup
        self._clients: dict[str, dict[int, set[Client]]] = {}
        self._pending: dict[Change, float] = {}  # change -> when it was first received
        self._overflowed: dict[str, float] = {}
        self._last_check: float | None = None
        self._wake = asyncio.Event()
        self._tasks: list[asyncio.Task] = []
        self._draining: asyncio.Task | None = None
        self._paced: dict[Client, dict[bytes, float]] = {}  # message -> its age when queued
        self._pacer: asyncio.TimerHandle | None = None
        self._pool = ThreadPoolExecutor(self.settings.lookup_threads, thread_name_prefix="task-events-lookup")

    # Lifecycle

    async def start(self) -> None:
        self._tasks = [asyncio.create_task(self._listen()), asyncio.create_task(self._distribute())]

    def drain(self) -> None:
        """Close the streams one by one, so their clients don't all reconnect elsewhere at once.

        The server only stops the hub after every connection has ended, so without this it
        would wait for the open streams until its shutdown limit.
        """
        if self._draining is None:
            self._draining = asyncio.create_task(self._close_gradually())

    async def _close_gradually(self) -> None:
        clients = self._all_clients()
        random.shuffle(clients)
        for client in clients:
            client.close("stopped")
            await asyncio.sleep(min(0.025, self.settings.drain_seconds / len(clients)))

    async def stop(self) -> None:
        if self._draining is not None:
            self._draining.cancel()
        self._set_state("stopped")
        self._report()  # or the last export would still say "on"
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._pool.shutdown(wait=False, cancel_futures=True)

    def _set_state(self, state: str) -> None:
        if state == self.state:
            return
        # A lost listener would leave open streams looking healthy while delivering nothing.
        level = logging.ERROR if state == "lost" and self._tasks else logging.INFO
        LOGGER.log(level, "task_events.state from=%s to=%s streams=%s", self.state, state, self.streams)
        self.state = state
        if state != "on":
            self._pending.clear()
            self._overflowed.clear()
            self._paced.clear()
            for client in self._all_clients():
                client.close(state)

    # Clients

    def _all_clients(self) -> list[Client]:
        return [c for users in self._clients.values() for group in users.values() for c in group]

    def has_room(self) -> bool:
        return self.streams < self.settings.max_streams

    def register(self, tenant_id: str, user_id: int) -> Client | None:
        """None when a limit is reached. The caller must ``unregister`` the client."""
        group = self._clients.setdefault(tenant_id, {}).setdefault(user_id, set())
        if not self.has_room() or len(group) >= self.settings.max_streams_per_user:
            self._drop_empty(tenant_id, user_id)
            return None
        client = Client(tenant_id, user_id, self.settings.client_queue)
        group.add(client)
        self.streams += 1
        set_task_event_streams_open(self.streams)
        return client

    def unregister(self, client: Client) -> None:
        self._clients[client.tenant_id][client.user_id].discard(client)
        self._paced.pop(client, None)
        self.streams -= 1
        set_task_event_streams_open(self.streams)
        self._drop_empty(client.tenant_id, client.user_id)

    def _drop_empty(self, tenant_id: str, user_id: int) -> None:
        users = self._clients[tenant_id]
        if not users[user_id]:
            del users[user_id]
        if not users:
            del self._clients[tenant_id]

    # Database listener

    async def _listen(self) -> None:
        failures = 0
        while True:
            try:
                async with await psycopg.AsyncConnection.connect(
                    self._dsn, autocommit=True, connect_timeout=5, application_name="m8flow-task-events"
                ) as conn:
                    await self._probe(conn)
                    while True:
                        await self._read_switch(conn)
                        failures = 0
                        async for note in conn.notifies(timeout=self.settings.check_seconds):
                            self.receive(note.payload)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOGGER.warning("task_events.listener_failed", exc_info=True)
            self._set_state("lost")
            self._report()
            failures += 1
            await asyncio.sleep(random.uniform(0.5, 1) * min(self.settings.max_backoff, 2 ** min(failures, 10) / 2))

    async def _probe(self, conn: psycopg.AsyncConnection) -> None:
        """Prove that notifications arrive here; a transaction-mode pooler would swallow them."""
        marker = f"{_PROBE_PREFIX}{uuid.uuid4().hex}"
        await conn.execute(f"LISTEN {CHANNEL}")
        await conn.execute("SELECT pg_notify(%s, %s)", (CHANNEL, marker))
        async for note in conn.notifies(timeout=5):
            if note.payload == marker:
                return
        raise RuntimeError("LISTEN/NOTIFY does not work on this database connection")

    async def _read_switch(self, conn: psycopg.AsyncConnection) -> None:
        async with asyncio.timeout(5):
            cursor = await conn.execute("SELECT enabled, changed_by, changed_at FROM m8flow_task_event_switch")
            row = await cursor.fetchone()
            cursor = await conn.execute("SELECT pg_notification_queue_usage()")
            (queue_usage,) = await cursor.fetchone()
        self._last_check = time.time()
        enabled = bool(row and row[0])
        state = "on" if enabled else "off"
        if state != self.state and row:
            LOGGER.info("task_events.switch enabled=%s changed_by=%r changed_at=%s", *row)
        self._set_state(state)
        self._report(queue_usage)

    def _report(self, queue_usage: float | None = None) -> None:
        record_task_event_listener(self.state, last_check=self._last_check, queue_usage=queue_usage)
        set_task_event_streams_open(self.streams)

    # Distribution

    def receive(self, payload: str) -> None:
        if payload.startswith(_PROBE_PREFIX) or self.state != "on":
            return
        change = Change.parse(payload)
        if change is None:
            LOGGER.warning("task_events.bad_payload length=%s", len(payload))
            return
        if change.tenant_id not in self._clients:
            return
        if len(self._pending) >= self.settings.pending_limit:
            self._overflowed.setdefault(change.tenant_id, time.monotonic())
        else:
            self._pending.setdefault(change, time.monotonic())
        self._wake.set()

    async def _distribute(self) -> None:
        while True:
            await self._wake.wait()
            await asyncio.sleep(self.settings.batch_seconds)
            self._wake.clear()
            pending, self._pending = self._pending, {}
            overflowed, self._overflowed = self._overflowed, {}
            by_tenant: dict[str, dict[Change, float]] = {}
            for change, received_at in pending.items():
                by_tenant.setdefault(change.tenant_id, {})[change] = received_at
            for tenant_id, received_at in overflowed.items():
                dropped = by_tenant.pop(tenant_id, {})
                record_task_event_fallback("too_many_changes")
                self._invalidate_tenant(tenant_id, min([received_at, *dropped.values()]))
            await asyncio.gather(*(self._deliver(*item) for item in by_tenant.items()))

    def _invalidate_tenant(self, tenant_id: str, received_at: float) -> None:
        self._send(invalidated(tenant_id), received_at, list(self._clients.get(tenant_id, {}).values()))

    async def _deliver(self, tenant_id: str, changes: dict[Change, float]) -> None:
        if tenant_id not in self._clients:
            return
        task_ids = {c.task_id for c in changes if c.task_id is not None}
        instance_ids = {c.instance_id for c in changes if c.task_id is None and c.instance_id is not None}
        try:
            found = Recipients({}, {})
            if task_ids or instance_ids:
                async with asyncio.timeout(self.settings.lookup_timeout):
                    found = await run_blocking(self._pool, self._lookup, tenant_id, task_ids, instance_ids)
        except Exception:
            # Workflow requests come first: give up and let clients refresh instead.
            LOGGER.warning("task_events.lookup_failed changes=%s", len(changes), exc_info=True)
            record_task_event_fallback("lookup_failed")
            self._invalidate_tenant(tenant_id, min(changes.values()))
            return
        audiences: dict[bytes, tuple[float, set[int]]] = {}
        for change, received_at in changes.items():
            if change.task_id is not None:
                instance_id, users = found.by_task.get(change.task_id, (None, set()))
            elif change.instance_id is not None:
                instance_id, users = None, found.by_instance.get(change.instance_id, set())
            else:
                instance_id, users = None, {change.user_id}
            if change.kind == "invalidated":
                message = invalidated(tenant_id)
            else:
                message = _encode(
                    _KINDS[change.kind],
                    {"task_id": change.task_id, "process_instance_id": instance_id, "tenant_id": tenant_id},
                )
            audiences.setdefault(message, (received_at, set()))[1].update(users)
        # Looked up again: clients may have come or gone while the query ran.
        connected = self._clients.get(tenant_id, {})
        for message, (received_at, users) in audiences.items():
            self._send(message, received_at, [connected[user_id] for user_id in users if user_id in connected])

    def _send(self, message: bytes, received_at: float, users: list[set[Client]]) -> None:
        """Send at once to a single user, and in turn to several."""
        if len(users) == 1:
            for client in users[0]:
                client.push(message, received_at)
            return
        clients = [client for group in users for client in group]
        random.shuffle(clients)  # so that nobody is always last
        now = time.monotonic()
        for client in clients:
            self._paced.setdefault(client, {}).setdefault(message, now - received_at)
        if self._pacer is None:
            self._pace()

    def _pace(self) -> None:
        """Serve the client that has waited longest, then come back for the next."""
        self._pacer = None
        if not self._paced:
            return
        client = next(iter(self._paced))
        now = time.monotonic()
        for message, age in self._paced.pop(client).items():
            client.push(message, now - age)  # the metric leaves out the deliberate wait
        self._pacer = asyncio.get_running_loop().call_later(self.settings.shared_event_interval, self._pace)
