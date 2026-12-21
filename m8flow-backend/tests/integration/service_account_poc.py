"""Proof of concept: machine clients (Keycloak client credentials) on the host's own seams.

Not production code. It patches the running host from the test suite so the
design can be reviewed and measured before anything lands in ``src``. The rules:

* A verified token is human only when it was issued to a known interactive client
  and carries no machine marker. Anything else must match an enabled registration
  by issuer, subject and client id, or the request is 401 and writes nothing.
* The registration decides the tenant. Any other tenant named by the request is 403.
* A platform registration has no tenant and reaches only the operations listed here.
* Role-name fallbacks and super-admin shortcuts never apply to a machine client.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import sqlalchemy as sa
from flask import g, request

INTERACTIVE_CLIENTS = frozenset({"m8flow-backend"})
PLATFORM_OPERATIONS = frozenset({("POST", "/v1.0/m8flow/tenant-realms")})

metadata = sa.MetaData()
# No row-level security: the row is what supplies the tenant, so it is read before
# ``app.current_tenant`` is set. The runtime role gets SELECT only (``create_registry``).
registry = sa.Table(
    "poc_machine_client",
    metadata,
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("issuer", sa.String(255), nullable=False),
    sa.Column("subject", sa.String(255), nullable=False),
    sa.Column("client_id", sa.String(255), nullable=False),
    sa.Column("kind", sa.String(20), nullable=False),
    sa.Column("tenant_id", sa.String(255), nullable=True, index=True),
    sa.Column("user_id", sa.Integer, nullable=False, unique=True),
    sa.Column("purpose", sa.String(255), nullable=False),
    sa.Column("enabled", sa.Boolean, nullable=False, server_default=sa.true()),
    sa.UniqueConstraint("issuer", "subject", name="uq_poc_machine_client_subject"),
    sa.CheckConstraint("kind IN ('tenant', 'platform')", name="ck_poc_machine_client_kind"),
    sa.CheckConstraint("(kind = 'platform') = (tenant_id IS NULL)", name="ck_poc_machine_client_tenant"),
    sa.Index(
        "uq_poc_machine_client_enabled", "issuer", "client_id", unique=True, postgresql_where=sa.text("enabled")
    ),
)


def create_registry(admin_engine: sa.Engine, runtime_role: str) -> None:
    metadata.create_all(admin_engine)
    with admin_engine.begin() as conn:
        conn.execute(sa.text(f'GRANT SELECT ON poc_machine_client TO "{runtime_role}"'))


def is_machine_token(payload: Mapping[str, Any]) -> bool:
    """Human needs positive evidence, so losing an optional claim can only deny access."""
    return (
        payload.get("azp") not in INTERACTIVE_CLIENTS
        or "client_id" in payload
        or str(payload.get("preferred_username") or "").startswith("service-account-")
    )


def _registration(session, payload: Mapping[str, Any]):
    row = session.execute(
        sa.select(registry).where(
            registry.c.issuer == payload.get("iss"),
            registry.c.subject == payload.get("sub"),
            registry.c.client_id == payload.get("azp"),
            registry.c.enabled,
        )
    ).one_or_none()
    return row


def install(monkeypatch) -> None:
    import m8flow_backend.auth as host_auth
    from m8flow_backend import authorization
    from m8flow_backend.auth import bind
    from m8flow_backend.auth.tenant_context import TENANT_SELECTION_HEADER_NAME
    from m8flow_backend.errors import ApiError
    from m8flow_core.models.user import UserModel

    human_user = host_auth.on_login_or_token_enrichment
    human_groups = host_auth.sync_groups_from_token
    human_tenant = bind.resolve_request_tenant
    human_fallback = authorization._group_identifier_fallback
    human_super_admin = authorization.actor_is_super_admin

    def current_machine():
        return getattr(g, "poc_machine", None) if _in_request() else None

    def user_for_token(session, **kwargs):
        payload = g.verified_claims.jwt_claims
        if not is_machine_token(payload):
            return human_user(session, **kwargs)
        row = _registration(session, payload)
        if row is None:
            raise ApiError("machine_client_not_registered", "Client is not registered", 401)
        g.poc_machine = row
        return session.get(UserModel, row.user_id)

    def groups_for_token(session, **kwargs):
        if current_machine() is None:
            human_groups(session, **kwargs)

    def tenant_for_request():
        machine = current_machine()
        if machine is None:
            return human_tenant()
        named = {
            request.headers.get(TENANT_SELECTION_HEADER_NAME),
            request.cookies.get(host_auth.SELECTED_TENANT_COOKIE_NAME),
            request.args.get("tenantId"),
            request.args.get("tenant_id"),
        } - {None, ""}
        if named - {machine.tenant_id}:
            raise ApiError("tenant_mismatch", "Request names a tenant this client is not registered for", 403)
        if machine.kind == "tenant":
            return bind.bind_request_tenant(machine.tenant_id)
        if (request.method, request.path) not in PLATFORM_OPERATIONS:
            raise ApiError("platform_client_forbidden", "Operation is not available to platform clients", 403)

    def fallback(user, path, action=None):
        return current_machine() is None and human_fallback(user, path, action)

    def super_admin(user):
        return current_machine() is None and human_super_admin(user)

    monkeypatch.setattr(host_auth, "on_login_or_token_enrichment", user_for_token)
    monkeypatch.setattr(host_auth, "sync_groups_from_token", groups_for_token)
    monkeypatch.setattr(bind, "resolve_request_tenant", tenant_for_request)
    monkeypatch.setattr(authorization, "_group_identifier_fallback", fallback)
    monkeypatch.setattr(authorization, "actor_is_super_admin", super_admin)


def _in_request() -> bool:
    from flask import has_request_context

    return has_request_context()
