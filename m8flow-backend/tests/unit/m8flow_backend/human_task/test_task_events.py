"""Hub behaviour that needs no database: limits, overflow, slow lookups and slow clients."""

from __future__ import annotations

import asyncio
import json
import signal
import time

import pytest

from m8flow_backend.human_task import task_events as events_module
from m8flow_backend.human_task.task_events import Change, Recipients, Settings, TaskEventHub, invalidated
from m8flow_backend.routes.task_events import StreamSettings, TaskEventsMiddleware


def _note(tenant: str, task: int, kind: str = "updated") -> str:
    return json.dumps({"kind": kind, "tenant": tenant, "task": task, "instance": 1})


def _everyone(user_id: int):
    def lookup(tenant_id, task_ids, instance_ids):
        return Recipients({task: (1, {user_id}) for task in task_ids}, {i: {user_id} for i in instance_ids})

    return lookup


def _with_hub(scenario, lookup=_everyone(1), **settings) -> None:
    async def run():
        hub = TaskEventHub("", Settings(**{"batch_seconds": 0.01, **settings}), lookup=lookup)
        hub._set_state("on")
        distributor = asyncio.create_task(hub._distribute())
        try:
            await scenario(hub)
        finally:
            distributor.cancel()
            hub._pool.shutdown(wait=False)

    asyncio.run(run())


@pytest.mark.parametrize(
    "payload",
    ["", "null", "[]", "{", '{"kind": "nope", "tenant": "a"}', '{"kind": "updated", "tenant": 1}',
     '{"kind": "updated", "tenant": "a", "task": "1; DROP"}', '{"kind": "updated", "tenant": "a", "task": true}'],
)
def test_unusable_notifications_are_ignored(payload):
    assert Change.parse(payload) is None


def test_repeated_changes_are_sent_once_and_only_to_their_tenant():
    async def scenario(hub):
        mine, other = hub.register("acme", 1), hub.register("globex", 1)
        for _ in range(3):
            hub.receive(_note("acme", 7))
        data, _ = await mine.next(1)
        assert data.count(b"event:") == 1
        assert b'"task_id": 7, "process_instance_id": 1, "tenant_id": "acme"' in data
        assert await other.next(0.05) == (b"", None)

    _with_hub(scenario)


def test_a_steady_flow_cannot_postpone_delivery():
    async def scenario(hub):
        client = hub.register("acme", 1)
        started = time.monotonic()

        async def flood():
            for task in range(1000):
                hub.receive(_note("acme", task))
                await asyncio.sleep(0.005)

        flow = asyncio.create_task(flood())
        assert (await client.next(2))[0]
        assert time.monotonic() - started < 0.5
        flow.cancel()

    _with_hub(scenario, batch_seconds=0.05)


def test_overflow_and_failed_lookups_tell_clients_to_refresh(monkeypatch):
    reasons = []
    monkeypatch.setattr(events_module, "record_task_event_fallback", reasons.append)

    async def too_many_changes(hub):
        client = hub.register("acme", 1)
        for task in range(5):
            hub.receive(_note("acme", task))
        assert (await client.next(1))[0] == invalidated("acme")

    async def slow_client(hub):
        client = hub.register("acme", 1)
        for task in range(5):
            client.push(b"x", time.monotonic())
        assert (await client.next(1))[0] == invalidated("acme") + b"x"

    async def slow_lookup(hub):
        client = hub.register("acme", 1)
        hub.receive(_note("acme", 1))
        assert (await client.next(1))[0] == invalidated("acme")

    _with_hub(too_many_changes, pending_limit=3)
    _with_hub(slow_client, client_queue=3)
    _with_hub(slow_lookup, lookup=lambda *_: time.sleep(0.3), lookup_timeout=0.05)
    assert reasons == ["too_many_changes", "client_queue_full", "lookup_failed"]


def test_the_wait_is_measured_from_the_oldest_queued_event():
    async def scenario(hub):
        client = hub.register("acme", 1)
        client.push(b"a", 10.0)
        client.push(b"b", 20.0)
        assert await client.next(1) == (b"ab", 10.0)
        client.push(b"c", 30.0)
        assert await client.next(1) == (b"c", 30.0)

    _with_hub(scenario)


def test_shared_events_are_paced_and_merged_while_personal_ones_are_immediate():
    everyone = set(range(20))

    def lookup(_tenant_id, task_ids, _instance_ids):
        return Recipients({task: (1, everyone if task < 100 else {99}) for task in task_ids}, {})

    async def scenario(hub):
        group = [hub.register("acme", user) for user in everyone]
        person = hub.register("acme", 99)
        received = {}

        async def wait(client):
            data, arrived_at = await client.next(3)
            received[client] = data, time.monotonic(), time.monotonic() - arrived_at

        started = time.monotonic()
        waiting = [asyncio.create_task(wait(client)) for client in group]
        hub.receive(_note("acme", 1))
        await asyncio.sleep(0.05)
        hub.receive(_note("acme", 2))
        hub.receive(_note("acme", 100))
        assert (await person.next(1))[0]
        assert time.monotonic() - started < 0.2
        await asyncio.gather(*waiting)
        times = sorted(at for _, at, _ in received.values())
        assert times[-1] - times[0] > 0.35  # 19 intervals of 20 ms
        assert any(data.count(b"event:") == 2 for data, _, _ in received.values())
        # The deliberate wait isn't reported, also for an event that joined a waiting client later.
        assert all(0 <= delay < 0.2 for _, _, delay in received.values())

        hub.receive(_note("acme", 3))
        await asyncio.sleep(0.05)
        for client in group:
            hub.unregister(client)
        assert not hub._paced

    _with_hub(scenario, lookup=lookup, shared_event_interval=0.02)


def test_a_stop_signal_closes_streams_gradually_and_still_reaches_the_server(monkeypatch):
    from m8flow_backend.app import _drain_on_stop_signal

    async def scenario(hub):
        seen = []
        monkeypatch.setattr(signal, "getsignal", lambda _number: lambda *args: seen.append(args[0]))
        handlers = {}
        monkeypatch.setattr(signal, "signal", handlers.__setitem__)
        _drain_on_stop_signal(hub)
        clients = [hub.register("acme", user) for user in range(20)]
        handlers[signal.SIGTERM](signal.SIGTERM, None)
        assert seen == [signal.SIGTERM]
        await asyncio.sleep(0.1)
        closed = [client.closed for client in clients]
        assert None in closed and "stopped" in closed  # the rest is still served
        await asyncio.sleep(0.4)
        assert {client.closed for client in clients} == {"stopped"}

    _with_hub(scenario, drain_seconds=0.2)


def test_stream_limits_and_cleanup():
    async def scenario(hub):
        first, second = hub.register("acme", 1), hub.register("acme", 1)
        assert hub.register("acme", 1) is None  # per user
        third = hub.register("acme", 2)
        assert hub.register("globex", 3) is None  # per process
        for client in (first, second, third):
            hub.unregister(client)
        assert (hub.streams, hub._clients) == (0, {})

    _with_hub(scenario, max_streams=3, max_streams_per_user=2)


def test_a_client_that_stops_reading_is_dropped():
    async def scenario(hub):
        middleware = TaskEventsMiddleware(None, flask_app=None, hub=hub, settings=StreamSettings(send_timeout=0.05))

        async def blocked_send(_message):
            await asyncio.Event().wait()

        with pytest.raises(TimeoutError):
            await middleware._write(blocked_send, b"data")

    _with_hub(scenario)
