"""Proof of concept: machine clients (Keycloak client credentials) on the host's own seams.

Not production code. It patches the running host from the test suite so the
design can be reviewed and measured before anything lands in ``src``. The rules:

* Every token names its principal type in a claim that Keycloak sets per client. A
  missing, unknown or contradictory value is 401. A machine must also match an
  enabled registration by issuer, subject and client id. A refusal writes nothing.
* The registration decides the tenant. Any other tenant named by the request is 403.
* A registration's profile is an upper bound on operations. Grants work inside it.
* A platform registration has no tenant, so it reaches platform operations only.
* A machine's workflow grant is exact. A hierarchy needs an explicit wildcard.
* Role-name fallbacks and super-admin shortcuts never apply to a machine client.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import sqlalchemy as sa
from flask import g, request

INTERACTIVE_CLIENTS = frozenset({"m8flow-backend"})
PRINCIPAL_CLAIM = "m8flow_principal_type"
PROFILES = {
    "submission": frozenset({("POST", "/v1.0/process-instances")}),
    "provisioning": frozenset({("POST", "/v1.0/m8flow/tenant-realms")}),
}

metadata = sa.MetaData()
# The row is what supplies the tenant, so reads are open: they happen before
# ``app.current_tenant`` is set. ``create_registry`` holds the write rules.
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
    sa.Column("profile", sa.String(50), nullable=False),
    sa.Column("enabled", sa.Boolean, nullable=False, server_default=sa.true()),
    sa.UniqueConstraint("issuer", "subject", name="uq_poc_machine_client_subject"),
    sa.CheckConstraint("kind IN ('tenant', 'platform')", name="ck_poc_machine_client_kind"),
    sa.CheckConstraint("(kind = 'platform') = (tenant_id IS NULL)", name="ck_poc_machine_client_tenant"),
    sa.Index(
        "uq_poc_machine_client_enabled", "issuer", "client_id", unique=True, postgresql_where=sa.text("enabled")
    ),
)


def create_registry(admin_engine: sa.Engine, runtime_role: str) -> None:
    """Column privileges make identity immutable; policies decide who may change the rest."""
    metadata.create_all(admin_engine)
    own = "tenant_id = current_setting('app.current_tenant', true)"
    super_admin = "current_setting('app.bypass_rls', true) = 'on'"
    statements = (
        f'GRANT SELECT, INSERT, UPDATE (enabled) ON poc_machine_client TO "{runtime_role}"',
        f'GRANT USAGE ON SEQUENCE poc_machine_client_id_seq TO "{runtime_role}"',
        "ALTER TABLE poc_machine_client ENABLE ROW LEVEL SECURITY",
        "DROP POLICY IF EXISTS readable ON poc_machine_client",
        "CREATE POLICY readable ON poc_machine_client FOR SELECT USING (true)",
        "DROP POLICY IF EXISTS tenant_may_disable ON poc_machine_client",
        f"CREATE POLICY tenant_may_disable ON poc_machine_client FOR UPDATE USING ({own}) "
        f"WITH CHECK ({own} AND NOT enabled)",
        "DROP POLICY IF EXISTS super_admin_writes ON poc_machine_client",
        f"CREATE POLICY super_admin_writes ON poc_machine_client USING ({super_admin}) WITH CHECK ({super_admin})",
    )
    with admin_engine.begin() as conn:
        for statement in statements:
            conn.execute(sa.text(statement))


def principal_type(payload: Mapping[str, Any]) -> str | None:
    """``human``, ``service_account``, or None when the token does not add up.

    The claim is set per client, not per grant, so an interactive client with service
    accounts enabled would label its own machine token ``human``. The other signals
    catch that; they can only refuse a token, never accept one.
    """
    interactive = payload.get("azp") in INTERACTIVE_CLIENTS
    looks_machine = "client_id" in payload or str(payload.get("preferred_username") or "").startswith(
        "service-account-"
    )
    match payload.get(PRINCIPAL_CLAIM):
        case "human" if interactive and not looks_machine:
            return "human"
        case "service_account" if not interactive:
            return "service_account"
    return None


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
    human_path_matches = authorization._path_matches
    human_super_admin = authorization.actor_is_super_admin

    def current_machine():
        return getattr(g, "poc_machine", None) if _in_request() else None

    def user_for_token(session, **kwargs):
        payload = g.verified_claims.jwt_claims
        kind = principal_type(payload)
        if kind == "human":
            return human_user(session, **kwargs)
        if kind is None:
            raise ApiError("principal_type_invalid", "Token principal type is missing or inconsistent", 401)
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
        allowed = PROFILES.get(machine.profile, frozenset())
        if allowed is not None and (request.method, request.path) not in allowed:
            raise ApiError("outside_profile", "Operation is outside this client's profile", 403)
        if machine.kind == "tenant":
            bind.bind_request_tenant(machine.tenant_id)

    def fallback(user, path, action=None):
        return current_machine() is None and human_fallback(user, path, action)

    def path_matches(path, pattern, *, legacy_prefix=False):
        return human_path_matches(path, pattern, legacy_prefix=legacy_prefix and current_machine() is None)

    def super_admin(user):
        return current_machine() is None and human_super_admin(user)

    monkeypatch.setattr(host_auth, "on_login_or_token_enrichment", user_for_token)
    monkeypatch.setattr(host_auth, "sync_groups_from_token", groups_for_token)
    monkeypatch.setattr(bind, "resolve_request_tenant", tenant_for_request)
    monkeypatch.setattr(authorization, "_group_identifier_fallback", fallback)
    monkeypatch.setattr(authorization, "_path_matches", path_matches)
    monkeypatch.setattr(authorization, "actor_is_super_admin", super_admin)


def _in_request() -> bool:
    from flask import has_request_context

    return has_request_context()
