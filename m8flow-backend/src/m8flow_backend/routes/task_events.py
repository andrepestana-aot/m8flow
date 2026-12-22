"""``GET /v1.0/m8flow/task-events``: Server-Sent Events for a user's task changes.

Experimental. Served on the ASGI edge because a Flask response would hold one of the
WSGI adapter's ten threads for as long as the stream is open. Login, tenant and
permission checks still run through the real Flask hooks: each check dispatches the
request to an internal Flask route in a worker thread.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import partial

from flask import Flask, g, request
from starlette.responses import JSONResponse, Response
from werkzeug.test import EnvironBuilder

from m8flow_backend.auth import is_super_admin_request, require_current_user, require_tenant_id
from m8flow_backend.authorization.decorators import require_permission
from m8flow_backend.errors import ApiError
from m8flow_backend.helpers.response_helper import handle_api_errors
from m8flow_backend.human_task.task_events import TaskEventHub, run_blocking
from m8flow_telemetry.metrics import (
    record_task_event_delivery,
    record_task_event_stream_closed,
    record_task_event_stream_opened,
    record_task_event_stream_refused,
)

LOGGER = logging.getLogger(__name__)

PATH = "/v1.0/m8flow/task-events"
# Not PATH itself: api.yml owns that route, and Connexion handlers need a Connexion request.
_CHECK_PATH = f"{PATH}/check"
_INTERNAL = "m8flow.task_events_check"
_HEADERS = [
    (b"content-type", b"text/event-stream; charset=utf-8"),
    (b"cache-control", b"no-store"),
    (b"x-accel-buffering", b"no"),  # nginx: pass events on at once
]


@dataclass(frozen=True)
class Subscriber:
    user_id: int
    tenant_id: str
    expires_at: float | None = field(compare=False)


@dataclass(frozen=True)
class StreamSettings:
    heartbeat_seconds: float = 20.0
    recheck_seconds: float = 60.0
    send_timeout: float = 30.0
    auth_threads: int = 4


@handle_api_errors
def stream_task_events():
    """The api.yml operation. Reached only while the feature is off; ``TaskEventsMiddleware`` answers otherwise."""
    raise ApiError("task_events_disabled", "Live task events are not enabled; poll instead.", 404)


def register_task_events_check(app: Flask) -> None:
    @app.get(_CHECK_PATH)
    @require_permission(uri="/v1.0/tasks", forbidden_message="Not allowed to list tasks")
    def task_events_check():
        """Runs only for its checks; ``TaskEventsMiddleware`` serves the stream."""
        if not request.environ.get(_INTERNAL):
            raise ApiError("not_found", "Not found", 404)
        user = require_current_user()
        if is_super_admin_request():
            raise ApiError("task_events_unsupported", "Super-admins cannot subscribe to task events yet", 403)
        # The request hooks bound a tenant after checking membership. The cookie alone proves nothing.
        verified_tenant_id = getattr(g, "m8flow_tenant_id", None)
        tenant_id = require_tenant_id(user)
        if tenant_id != verified_tenant_id:
            raise ApiError("tenant_override_forbidden", "You do not belong to the selected tenant", 403)
        expires_at = (getattr(g, "decoded_token", None) or {}).get("exp")
        g.task_events_subscriber = Subscriber(user.id, tenant_id, expires_at)
        return "", 204


def authorize(app: Flask, scope: dict, *, read_only: bool = False) -> Subscriber | Response:
    """The subscriber, or the error response Flask would have sent. Blocking.

    ``read_only`` discards what the login code writes. A re-check replays the cookies the
    stream was opened with, and login stores their tenant on the user row: committing it
    would switch a user who has since changed organization back to the old one.
    """
    environ = EnvironBuilder(
        method="GET",
        path=_CHECK_PATH,
        query_string=scope["query_string"].decode("latin-1"),
        headers=[(k.decode("latin-1"), v.decode("latin-1")) for k, v in scope["headers"]],
        environ_base={_INTERNAL: True},
    ).get_environ()
    with app.request_context(environ):
        response = app.full_dispatch_request()
        if read_only:
            g.m8flow_rollback_session = True
        if response.status_code == 204:
            return g.task_events_subscriber
        return Response(response.get_data(), response.status_code, media_type=response.mimetype)


def _unavailable() -> Response:
    return JSONResponse(
        {"error_code": "task_events_unavailable", "message": "Live task events are not available; poll instead."},
        503,
        headers={"Retry-After": "30"},
    )


class TaskEventsMiddleware:
    def __init__(self, app, *, flask_app: Flask, hub: TaskEventHub, settings: StreamSettings | None = None) -> None:
        self.app = app
        self.flask_app = flask_app
        self.hub = hub
        self.settings = settings or StreamSettings()
        self._pool = ThreadPoolExecutor(self.settings.auth_threads, thread_name_prefix="task-events-auth")

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] == "http" and scope["path"] == PATH and scope["method"] == "GET":
            await self._stream(scope, receive, send)
        else:
            await self.app(scope, receive, send)

    async def _stream(self, scope, receive, send) -> None:
        # Checked first so that a reconnect storm costs no login work.
        if self.hub.state != "on" or not self.hub.has_room():
            self._count_refusal()
            await _unavailable()(scope, receive, send)
            return
        subscriber = await run_blocking(self._pool, authorize, self.flask_app, scope)
        if isinstance(subscriber, Response):
            denied = subscriber.status_code < 500
            record_task_event_stream_refused("denied" if denied else "check_failed")
            await subscriber(scope, receive, send)
            return
        # The state can have changed while the check ran.
        client = self.hub.register(subscriber.tenant_id, subscriber.user_id) if self.hub.state == "on" else None
        if client is None:
            self._count_refusal()
            await _unavailable()(scope, receive, send)
            return
        record_task_event_stream_opened()
        watcher = asyncio.create_task(self._watch_disconnect(receive, client))
        try:
            await send({"type": "http.response.start", "status": 200, "headers": _HEADERS})
            await self._write(send, b": connected\n\n")
            await self._run(scope, send, client, subscriber)
            if client.closed != "disconnected":
                await self._write(send, b"", more=False)
        except TimeoutError:
            client.close("not reading")
            raise  # the response is unfinished, so the server drops the connection
        finally:
            watcher.cancel()
            self.hub.unregister(client)
            reason = client.closed or "error"
            record_task_event_stream_closed(reason.replace(" ", "_"))
            LOGGER.info("task_events.stream_closed reason=%s", reason)

    def _count_refusal(self) -> None:
        record_task_event_stream_refused("unavailable" if self.hub.state != "on" else "limit")

    async def _run(self, scope, send, client, subscriber: Subscriber) -> None:
        # Spread out, so streams opened together are not re-checked together.
        recheck_at = time.time() + self.settings.recheck_seconds * random.uniform(0.75, 1)
        while client.closed is None:
            if subscriber.expires_at is not None and time.time() >= subscriber.expires_at:
                client.close("token expired")
                return
            if time.time() >= recheck_at:
                recheck = partial(authorize, read_only=True)
                if await run_blocking(self._pool, recheck, self.flask_app, scope) != subscriber:
                    client.close("access changed")
                    return
                recheck_at = time.time() + self.settings.recheck_seconds
            deadline = min(recheck_at, subscriber.expires_at or recheck_at)
            data, received_at = await client.next(min(self.settings.heartbeat_seconds, deadline - time.time()))
            if client.closed is None:
                await self._write(send, data or b": keep-alive\n\n")
                if received_at is not None:
                    record_task_event_delivery((time.monotonic() - received_at) * 1000)

    async def _write(self, send, body: bytes, *, more: bool = True) -> None:
        async with asyncio.timeout(self.settings.send_timeout):
            await send({"type": "http.response.body", "body": body, "more_body": more})

    @staticmethod
    async def _watch_disconnect(receive, client) -> None:
        with contextlib.suppress(asyncio.CancelledError):
            while (await receive())["type"] != "http.disconnect":
                pass
            client.close("disconnected")
