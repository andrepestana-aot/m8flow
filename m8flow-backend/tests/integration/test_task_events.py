"""Live task events on real core, PostgreSQL triggers, RLS and a real HTTP server.

``test_every_operation_*`` is the guard for core upgrades: a core release that
changes how tasks are written must still produce these notifications.
"""

from __future__ import annotations

import json
import socket
import threading
import time
from contextlib import contextmanager

import httpx
import psycopg
import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url

from m8flow_backend.human_task.task_events import CHANNEL

from .support import new_tenant_id, provision_member, save_model, tenant_session

MODEL = "invoices/approval"
PATH = "/v1.0/m8flow/task-events"


def set_switch(admin_engine, enabled: bool) -> None:
    with admin_engine.begin() as conn:
        conn.execute(
            sa.text("UPDATE m8flow_task_event_switch SET enabled = :on, changed_by = 'test', changed_at = now()"),
            {"on": enabled},
        )


@pytest.fixture
def switched_on(host_db, admin_engine):
    set_switch(admin_engine, True)
    yield
    set_switch(admin_engine, False)


def _dsn(uri: str) -> str:
    return make_url(uri).set(drivername="postgresql").render_as_string(hide_password=False)


class Notifications:
    """What the database announced, seen from a separate connection."""

    def __init__(self, uri: str) -> None:
        self._conn = psycopg.connect(_dsn(uri), autocommit=True)
        self._conn.execute(f"LISTEN {CHANNEL}")

    def take(self, tenant_id: str) -> list[dict]:
        found = [json.loads(n.payload) for n in self._conn.notifies(timeout=0.3) if n.payload.startswith("{")]
        return [n for n in found if n["tenant"] == tenant_id]

    def kinds(self, tenant_id: str) -> set[str]:
        return {n["kind"] for n in self.take(tenant_id)}

    def close(self) -> None:
        self._conn.close()


@pytest.fixture
def notifications(migrated_database):
    listener = Notifications(migrated_database.runtime_uri)
    yield listener
    listener.close()


def publish(tenant_id: str):
    """(editor, submitter) with the model published."""
    with tenant_session(tenant_id) as session:
        editor = provision_member(session, tenant_id=tenant_id, role="editor")
        submitter = provision_member(session, tenant_id=tenant_id, role="submitter")
        save_model(session, tenant_id=tenant_id, user_id=editor.id, path=MODEL, fixture="invoice_approval_poc.bpmn")
    return editor, submitter


def start(tenant_id: str, user_id: int) -> tuple[int, int]:
    """(process instance id, open work item id)"""
    from m8flow_backend import workflow

    with tenant_session(tenant_id) as session:
        instance_id = workflow.start(
            session, tenant_id=tenant_id, user_id=user_id, process_model_identifier=MODEL
        ).id
    with tenant_session(tenant_id) as session:
        pending = workflow.list_pending_tasks(session, tenant_id=tenant_id, user_id=user_id)
        return instance_id, next(t.id for t in pending if t.process_instance_id == instance_id)


def claim_and_complete(tenant_id: str, user_id: int, work_item_id: int) -> None:
    from m8flow_backend import workflow

    ids = {"tenant_id": tenant_id, "work_item_id": work_item_id, "user_id": user_id}
    with tenant_session(tenant_id) as session:
        workflow.claim(session, **ids)
        workflow.complete(session, **ids, task_payload={"approval_state": "approved"})


# Database notifications


def test_every_operation_that_changes_a_task_list_is_announced(switched_on, notifications):
    from m8flow_backend import workflow

    tenant_id = new_tenant_id("notify")
    editor, submitter = publish(tenant_id)
    notifications.take(tenant_id)

    instance_id, task_id = start(tenant_id, submitter.id)
    created = notifications.take(tenant_id)
    assert {"kind": "created", "tenant": tenant_id, "task": task_id, "instance": instance_id} in created

    task = {"tenant_id": tenant_id, "work_item_id": task_id, "user_id": submitter.id}
    with tenant_session(tenant_id) as session:
        workflow.claim(session, **task)
    assert notifications.take(tenant_id) == [
        {"kind": "updated", "tenant": tenant_id, "task": task_id, "instance": instance_id}
    ]
    with tenant_session(tenant_id) as session:
        workflow.complete(session, **task, task_payload={"approval_state": "approved"})
    assert {"kind": "completed", "tenant": tenant_id, "task": task_id, "instance": instance_id} in (
        notifications.take(tenant_id)
    )

    second_id, _ = start(tenant_id, editor.id)
    notifications.take(tenant_id)
    instance = {"tenant_id": tenant_id, "process_instance_id": second_id, "user_id": editor.id}
    whole_instance = {"kind": "invalidated", "tenant": tenant_id, "instance": second_id}
    for operation in (workflow.suspend_instance, workflow.resume_instance, workflow.terminate_instance):
        with tenant_session(tenant_id) as session:
            operation(session, **instance)
        assert whole_instance in notifications.take(tenant_id), operation.__name__

    with tenant_session(tenant_id) as session:
        workflow.delete_instance(session, tenant_id=tenant_id, process_instance_id=second_id)
    assert {"kind": "invalidated", "tenant": tenant_id, "user": editor.id} in notifications.take(tenant_id)


def test_a_late_lane_member_is_announced(switched_on, notifications, admin_engine):
    tenant_id = new_tenant_id("late")
    editor, submitter = publish(tenant_id)
    _, task_id = start(tenant_id, submitter.id)
    notifications.take(tenant_id)
    # The row core's reconcile adds when a user joins a lane group.
    with tenant_session(tenant_id) as session:
        session.execute(
            sa.text("INSERT INTO work_item_user (work_item_id, user_id, m8f_tenant_id) VALUES (:w, :u, :t)"),
            {"w": task_id, "u": editor.id, "t": tenant_id},
        )
    assert notifications.take(tenant_id) == [{"kind": "updated", "tenant": tenant_id, "task": task_id}]


def test_rolled_back_changes_and_a_switched_off_feature_announce_nothing(switched_on, notifications, admin_engine):
    from m8flow_backend import workflow

    tenant_id = new_tenant_id("quiet")
    _, submitter = publish(tenant_id)
    _, task_id = start(tenant_id, submitter.id)
    notifications.take(tenant_id)

    with pytest.raises(RuntimeError, match="undo"):
        with tenant_session(tenant_id) as session:
            workflow.claim(session, tenant_id=tenant_id, work_item_id=task_id, user_id=submitter.id)
            raise RuntimeError("undo")
    assert notifications.take(tenant_id) == []

    set_switch(admin_engine, False)
    claim_and_complete(tenant_id, submitter.id, task_id)  # the workflow still advances
    assert notifications.take(tenant_id) == []


def test_a_broken_notification_does_not_fail_the_workflow(switched_on, notifications, admin_engine):
    tenant_id = new_tenant_id("broken")
    _, submitter = publish(tenant_id)
    _, task_id = start(tenant_id, submitter.id)
    notifications.take(tenant_id)
    with admin_engine.begin() as conn:
        conn.execute(sa.text("ALTER TABLE m8flow_task_event_switch RENAME TO hidden_switch"))
    try:
        claim_and_complete(tenant_id, submitter.id, task_id)
    finally:
        with admin_engine.begin() as conn:
            conn.execute(sa.text("ALTER TABLE hidden_switch RENAME TO m8flow_task_event_switch"))
    assert notifications.take(tenant_id) == []


# The HTTP stream


class Stream:
    """One subscriber, read on its own thread."""

    def __init__(self, base_url: str, headers: dict[str, str]) -> None:
        self.events: list[tuple[str, dict]] = []
        self.status: int | None = None
        self.error: str | None = None
        self.ended = threading.Event()
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._read, args=(base_url, headers), daemon=True)
        self._thread.start()
        assert self._ready.wait(10)

    def _read(self, base_url, headers) -> None:
        try:
            with httpx.stream("GET", base_url + PATH, headers=headers, timeout=60) as response:
                self.status = response.status_code
                if response.status_code != 200:
                    self.error = json.loads(response.read())["error_code"]
                    return
                name = ""
                for line in response.iter_lines():
                    self._ready.set()  # the first comment proves the client is registered
                    if line.startswith("event: "):
                        name = line[7:]
                    elif line.startswith("data: "):
                        self.events.append((name, json.loads(line[6:])))
        except httpx.HTTPError as exc:
            self.error = repr(exc)
        finally:
            self._ready.set()
            self.ended.set()

    def wait_for(self, event: str, timeout: float = 5) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for name, data in list(self.events):
                if name == event:
                    return data
            time.sleep(0.02)
        raise AssertionError(f"no {event}; got {self.events}, ended={self.ended.is_set()}")


def headers_for(user, tenant_id: str, **claims) -> dict[str, str]:
    from m8flow_backend.auth import encode_auth_token

    token = encode_auth_token(user=user, extra=claims or None)
    return {"Authorization": f"Bearer {token}", "Cookie": f"m8flow_selected_tenant={tenant_id}"}


@contextmanager
def serve(monkeypatch, *, hub_settings=None, stream_settings=None):
    import uvicorn

    from m8flow_backend import app as app_module
    from m8flow_backend.routes import task_events as stream_module

    monkeypatch.setenv("M8FLOW_TASK_EVENTS_ENABLED", "true")
    hub_defaults = {"check_seconds": 0.5, "max_backoff": 1.0, **(hub_settings or {})}
    monkeypatch.setattr(app_module, "task_events_settings", lambda: hub_defaults)
    if stream_settings:
        shortened = stream_module.StreamSettings(**stream_settings)
        monkeypatch.setattr(stream_module, "StreamSettings", lambda: shortened)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = uvicorn.Server(
        uvicorn.Config(app_module.create_app(), host="127.0.0.1", port=port, log_level="warning",
                       timeout_graceful_shutdown=1)
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{port}"
    try:
        wait_until(lambda: server.started)
        yield base_url
    finally:
        server.should_exit = True
        thread.join(15)
        assert not thread.is_alive(), "open streams blocked shutdown"


def wait_until(check, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def open_stream(base_url: str, headers: dict[str, str]) -> Stream:
    """Retries while the listener is still starting."""
    deadline = time.monotonic() + 10
    while True:
        stream = Stream(base_url, headers)
        if stream.status != 503 or time.monotonic() > deadline:
            return stream
        time.sleep(0.1)


def test_candidates_get_their_events_and_nobody_else_does(switched_on, monkeypatch):
    acme, globex = new_tenant_id("acme"), new_tenant_id("globex")
    acme_editor, acme_submitter = publish(acme)
    _, globex_submitter = publish(globex)
    with serve(monkeypatch) as base_url:
        candidate = open_stream(base_url, headers_for(acme_submitter, acme))
        colleague = open_stream(base_url, headers_for(acme_editor, acme))
        outsider = open_stream(base_url, headers_for(globex_submitter, globex))
        assert [s.status for s in (candidate, colleague, outsider)] == [200, 200, 200]

        instance_id, task_id = start(acme, acme_submitter.id)
        payload = {"task_id": task_id, "process_instance_id": instance_id, "tenant_id": acme}
        assert candidate.wait_for("task.created") == payload
        claim_and_complete(acme, acme_submitter.id, task_id)
        assert candidate.wait_for("task.completed") == payload

        other_id, other_task = start(globex, globex_submitter.id)
        assert outsider.wait_for("task.created")["task_id"] == other_task
        time.sleep(0.5)
        assert colleague.events == []
        assert {data["tenant_id"] for _, data in candidate.events} == {acme}
        assert {data["tenant_id"] for _, data in outsider.events} == {globex}


def test_the_stream_uses_the_real_login_and_permission_checks(switched_on, monkeypatch):
    tenant_id, foreign = new_tenant_id("login"), new_tenant_id("foreign")
    _, submitter = publish(tenant_id)
    publish(foreign)
    with tenant_session(tenant_id) as session:
        nobody = provision_member(session, tenant_id=tenant_id, role="no-such-role")
    with serve(monkeypatch) as base_url:
        good = headers_for(submitter, tenant_id)
        assert open_stream(base_url, good).status == 200
        for headers in ({}, {**good, "Authorization": "Bearer nonsense"}, headers_for(submitter, tenant_id, exp=1)):
            assert open_stream(base_url, headers).status == 401
        for headers in (headers_for(submitter, foreign), headers_for(nobody, tenant_id)):
            stream = open_stream(base_url, headers)
            tasks = httpx.get(f"{base_url}/v1.0/tasks", headers=headers)
            assert stream.status == tasks.status_code and stream.status in (400, 403)


def test_a_changed_tenant_cookie_does_not_open_another_tenants_stream(switched_on, monkeypatch):
    tenant_id, foreign = new_tenant_id("own"), new_tenant_id("foreign")
    _, submitter = publish(tenant_id)
    publish(foreign)
    with serve(monkeypatch) as base_url:
        # The token names the verified tenant, so the request hooks don't reject the cookie.
        assert open_stream(base_url, headers_for(submitter, tenant_id, m8flow_tenant_id=tenant_id)).status == 200
        forged = open_stream(base_url, headers_for(submitter, foreign, m8flow_tenant_id=tenant_id))
        assert (forged.status, forged.error) == (403, "tenant_override_forbidden")


def test_a_stream_ends_when_the_token_expires_or_access_is_removed(switched_on, monkeypatch, admin_engine):
    tenant_id = new_tenant_id("expiry")
    editor, submitter = publish(tenant_id)
    with serve(monkeypatch, stream_settings={"recheck_seconds": 1.0}) as base_url:
        expiring = open_stream(base_url, headers_for(submitter, tenant_id, exp=int(time.time()) + 3))
        kept = open_stream(base_url, headers_for(submitter, tenant_id))
        removed = open_stream(base_url, headers_for(editor, tenant_id))
        assert expiring.ended.wait(6)
        assert not removed.ended.is_set()
        with admin_engine.begin() as conn:
            conn.execute(sa.text("DELETE FROM user_group_assignment WHERE user_id = :u"), {"u": editor.id})
        assert removed.ended.wait(5)
        assert not kept.ended.is_set()


def test_a_recheck_does_not_switch_the_active_organization_back(switched_on, monkeypatch, admin_engine):
    from m8flow_backend.routes import task_events as stream_module

    rechecks = []
    authorize = stream_module.authorize

    def counting(*args, **kwargs):
        result = authorize(*args, **kwargs)
        if kwargs.get("read_only"):
            rechecks.append(result)
        return result

    monkeypatch.setattr(stream_module, "authorize", counting)
    tenant_id, other = new_tenant_id("before"), new_tenant_id("after")
    _, submitter = publish(tenant_id)
    publish(other)
    # A sign-in token names the user by subject, so the login code stores the active tenant.
    headers = headers_for(submitter, tenant_id, sub=submitter.service_id, iss=submitter.service)
    with serve(monkeypatch, stream_settings={"recheck_seconds": 1.0}) as base_url:
        stream = open_stream(base_url, headers)
        assert stream.status == 200
        with admin_engine.begin() as conn:
            conn.execute(
                sa.text('UPDATE "user" SET realm_identifier = :t WHERE id = :u'), {"t": other, "u": submitter.id}
            )
        wait_until(lambda: len(rechecks) >= 2)
        with admin_engine.begin() as conn:
            active = conn.execute(
                sa.text('SELECT realm_identifier FROM "user" WHERE id = :u'), {"u": submitter.id}
            ).scalar_one()
        assert active == other
        assert not stream.ended.is_set()


def test_a_lost_listener_closes_streams_and_recovers(switched_on, monkeypatch, admin_engine):
    tenant_id = new_tenant_id("lost")
    _, submitter = publish(tenant_id)
    headers = headers_for(submitter, tenant_id)
    with serve(monkeypatch) as base_url:
        stream = open_stream(base_url, headers)
        with admin_engine.begin() as conn:
            killed = conn.execute(
                sa.text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                        " WHERE application_name = 'm8flow-task-events' AND datname = current_database()")
            ).all()
        assert killed
        assert stream.ended.wait(3)
        assert httpx.get(f"{base_url}/v1.0/readyz").status_code == 200
        again = open_stream(base_url, headers)
        assert again.status == 200
        _, task_id = start(tenant_id, submitter.id)
        assert again.wait_for("task.created")["task_id"] == task_id


def test_the_switch_closes_streams_and_reopens_without_a_restart(switched_on, monkeypatch, admin_engine):
    tenant_id = new_tenant_id("switch")
    _, submitter = publish(tenant_id)
    headers = headers_for(submitter, tenant_id)
    with serve(monkeypatch) as base_url:
        stream = open_stream(base_url, headers)
        set_switch(admin_engine, False)
        assert stream.ended.wait(3)
        assert Stream(base_url, headers).error == "task_events_unavailable"
        set_switch(admin_engine, True)
        assert open_stream(base_url, headers).status == 200


@pytest.fixture
def exported(monkeypatch):
    """Reads what OpenTelemetry would export: {(name, reason or state): value, or count for a histogram}."""
    from m8flow_telemetry import metrics as telemetry
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    monkeypatch.setattr(telemetry, "domain_metrics", telemetry.DomainMetrics())
    monkeypatch.setattr(telemetry, "is_telemetry_enabled", lambda: True)
    monkeypatch.setattr(telemetry, "get_meter", lambda: provider.get_meter("test"))

    def read() -> dict:
        data = reader.get_metrics_data()
        return {
            (metric.name, point.attributes.get("reason") or point.attributes.get("state")): getattr(
                point, "value", getattr(point, "count", None)
            )
            for resource in (data.resource_metrics if data else ())
            for scope in resource.scope_metrics
            for metric in scope.metrics
            for point in metric.data.data_points
        }

    yield read
    provider.shutdown()


def test_metrics_describe_streams_deliveries_and_the_listener(switched_on, monkeypatch, exported, admin_engine):
    tenant_id = new_tenant_id("metrics")
    _, submitter = publish(tenant_id)
    headers = headers_for(submitter, tenant_id)
    with serve(monkeypatch) as base_url:
        stream = open_stream(base_url, headers)
        start(tenant_id, submitter.id)
        stream.wait_for("task.created")
        assert open_stream(base_url, {}).status == 401
        seen = exported()
        assert seen["task_events.streams.open", None] == 1
        assert seen["task_events.streams.opened", None] == 1
        assert seen["task_events.streams.refused", "denied"] == 1
        assert seen["task_events.deliveries", None] == seen["task_events.delivery.duration", None] >= 1
        assert (seen["task_events.listener.state", "on"], seen["task_events.listener.state", "lost"]) == (1, 0)
        assert abs(time.time() - seen["task_events.listener.last_check", None]) < 15
        assert 0 <= seen["task_events.notify_queue.usage", None] < 1

        set_switch(admin_engine, False)
        assert stream.ended.wait(3)
        assert Stream(base_url, headers).status == 503
        wait_until(lambda: exported().get(("task_events.streams.closed", "off")) == 1)
        assert exported()["task_events.streams.refused", "unavailable"] >= 1


def test_the_internal_check_is_not_a_public_route(switched_on, monkeypatch):
    tenant_id = new_tenant_id("internal")
    _, submitter = publish(tenant_id)
    with serve(monkeypatch) as base_url:
        response = httpx.get(f"{base_url}{PATH}/check", headers=headers_for(submitter, tenant_id))
        assert response.status_code == 404


def test_the_stream_is_refused_unless_enabled(host_db, monkeypatch):
    from m8flow_backend.app import create_app

    monkeypatch.delenv("M8FLOW_TASK_EVENTS_ENABLED", raising=False)
    tenant_id = new_tenant_id("disabled")
    _, submitter = publish(tenant_id)
    response = create_app().test_client().get(PATH, headers=headers_for(submitter, tenant_id))
    assert (response.status_code, response.json()["error_code"]) == (404, "task_events_disabled")
