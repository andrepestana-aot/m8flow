"""Machine-client design checks on PostgreSQL with row-level security (see service_account_poc.py).

Token verification is stubbed by default. Set ``M8FLOW_TEST_KEYCLOAK_URL`` (admin/admin,
disposable) to also run the end-to-end check with a token minted by a real Keycloak.
"""

from __future__ import annotations

import os
import uuid

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url

from . import service_account_poc as poc
from .support import SERVICE, new_tenant_id, provision_member, save_model, tenant_session

APPROVED, OTHER = "forms/approved", "forms/other"


@pytest.fixture
def tokens(host_db, admin_engine, monkeypatch):
    """Maps an opaque bearer string to the payload Keycloak would have signed."""
    from m8flow_backend.integrations.auth import get_auth_provider
    from m8flow_backend.integrations.auth.base.errors import TokenInvalid
    from m8flow_backend.integrations.auth.base.models import VerifiedClaims

    poc.create_registry(admin_engine, make_url(host_db.runtime_uri).username)
    known: dict[str, VerifiedClaims] = {}

    def verify(self, token):
        if token not in known:
            raise TokenInvalid("unknown")
        return known[token]

    monkeypatch.setattr(type(get_auth_provider()), "verify_token", verify)
    monkeypatch.setattr("jwt.get_unverified_header", lambda _token: {"alg": "RS256"})
    poc.install(monkeypatch)
    return known


@pytest.fixture
def http(host_db):
    from m8flow_backend.app import create_app

    return create_app().test_client(follow_redirects=False)


def _issue(tokens, *, client_id, subject=None, drop=(), **extra):
    from m8flow_backend.integrations.auth.base.models import VerifiedClaims

    subject = subject or str(uuid.uuid4())
    payload = {
        "iss": SERVICE,
        "sub": subject,
        "azp": client_id,
        "client_id": client_id,
        "preferred_username": f"service-account-{client_id}",
        **extra,
    }
    for name in drop:
        payload.pop(name)
    token = uuid.uuid4().hex
    tokens[token] = VerifiedClaims(
        subject=subject, issuer=SERVICE, username=payload.get("preferred_username"), jwt_claims=payload
    )
    return token, subject


def _register(admin_engine, *, client_id, subject, tenant_id, group="svc-submissions", grants=(), issuer=SERVICE):
    """What a supported registration operation would do, in one transaction."""
    from m8flow_backend import identity
    from m8flow_core.services.authorization import add_user_to_group, grant_permission_to_group

    with tenant_session(tenant_id) as session:
        user = identity.ensure_user(session, username=f"service-account-{client_id}", service=issuer, service_id=subject)
        if tenant_id:
            identity.ensure_membership(session, user, identity.ensure_tenant(session, tenant_id=tenant_id))
        name = f"{tenant_id}:{group}" if tenant_id else f"platform-{group}-{subject[:8]}"
        for permission, command, resource in grants:
            grant_permission_to_group(
                session, group_identifier=name, permission=permission, command=command,
                resource_type="tenant", resource_id=resource,
            )
        add_user_to_group(session, user_id=user.id, group_identifier=name, group_name=name)
        user_id = user.id
    with admin_engine.begin() as conn:
        conn.execute(
            poc.registry.insert().values(
                issuer=issuer, subject=subject, client_id=client_id, tenant_id=tenant_id, user_id=user_id,
                kind="tenant" if tenant_id else "platform", purpose=group,
            )
        )
    return user_id


START_GRANTS = (
    ("create", "create", "/process-instances"),
    ("start", "process.start", f"/process-models/{APPROVED}"),
)


def _tenant(label):
    tenant_id = new_tenant_id(label)
    with tenant_session(tenant_id) as session:
        editor = provision_member(session, tenant_id=tenant_id, role="editor")
        for path in (APPROVED, OTHER):
            save_model(session, tenant_id=tenant_id, user_id=editor.id, path=path, fixture="invoice_approval_poc.bpmn")
        return tenant_id, editor.id


@pytest.fixture
def client_a(tokens, admin_engine):
    tenant_id, editor_id = _tenant("machine")
    client_id = f"forms-{tenant_id}"
    token, subject = _issue(tokens, client_id=client_id)
    user_id = _register(admin_engine, client_id=client_id, subject=subject, tenant_id=tenant_id, grants=START_GRANTS)
    return {
        "tenant": tenant_id, "editor": editor_id, "client_id": client_id, "subject": subject, "user": user_id,
        "headers": {"Authorization": f"Bearer {token}"},
    }


def _start(http, headers, model=APPROVED, **kwargs):
    return http.post("/v1.0/process-instances", json={"process_model_identifier": model}, headers=headers, **kwargs)


def _count(admin_engine, sql, **params):
    with admin_engine.connect() as conn:
        return conn.scalar(sa.text(sql), params)


def _users(admin_engine, subject):
    return _count(admin_engine, 'SELECT count(*) FROM "user" WHERE service_id = :s', s=subject)


def test_registered_client_starts_only_its_approved_workflow_under_rls(http, client_a, admin_engine):
    started = _start(http, client_a["headers"])
    assert started.status_code == 201, started.text
    with admin_engine.connect() as conn:
        row = conn.execute(
            sa.text("SELECT m8f_tenant_id, process_initiator_id FROM process_instance WHERE id = :i"),
            {"i": started.json()["id"]},
        ).one()
    assert tuple(row) == (client_a["tenant"], client_a["user"])
    assert _start(http, client_a["headers"], OTHER).status_code == 403


@pytest.mark.parametrize("drop", [(), ("client_id",), ("client_id", "preferred_username")])
def test_unregistered_client_is_refused_and_leaves_no_user(http, tokens, admin_engine, drop):
    token, subject = _issue(tokens, client_id="unknown-app", drop=drop)
    assert _start(http, {"Authorization": f"Bearer {token}"}).status_code == 401
    assert _users(admin_engine, subject) == 0


def test_interactive_clients_own_service_account_is_not_a_human(http, tokens, admin_engine):
    token, subject = _issue(tokens, client_id="m8flow-backend")
    assert _start(http, {"Authorization": f"Bearer {token}"}).status_code == 401
    assert _users(admin_engine, subject) == 0


def test_recreated_client_does_not_inherit_the_registration(http, tokens, client_a, admin_engine):
    token, subject = _issue(tokens, client_id=client_a["client_id"])
    assert subject != client_a["subject"]
    assert _start(http, {"Authorization": f"Bearer {token}"}).status_code == 401
    assert _users(admin_engine, subject) == 0


def test_disabling_a_registration_applies_to_tokens_already_issued(http, client_a, admin_engine):
    assert _start(http, client_a["headers"]).status_code == 201
    with admin_engine.begin() as conn:
        conn.execute(poc.registry.update().where(poc.registry.c.user_id == client_a["user"]).values(enabled=False))
    assert _start(http, client_a["headers"]).status_code == 401


@pytest.mark.parametrize("where", ["header", "cookie", "query"])
def test_naming_another_tenant_is_refused_however_it_is_sent(http, client_a, where):
    other, _ = _tenant("other")

    def send(tenant_id):
        headers, params = dict(client_a["headers"]), {}
        if where == "header":
            headers["x-m8flow-tenant-id"] = tenant_id
        elif where == "cookie":
            headers["Cookie"] = f"m8flow_selected_tenant={tenant_id}"
        else:
            params = {"tenantId": tenant_id}
        return _start(http, headers, params=params)

    refused = send(other)
    assert (refused.status_code, "tenant_mismatch" in refused.text) == (403, True)
    assert send(client_a["tenant"]).status_code == 201


@pytest.mark.parametrize("group", ["editor", "tenant-admin", "reviewer"])
def test_a_role_shaped_group_name_grants_a_machine_nothing(http, tokens, admin_engine, group):
    tenant_id = new_tenant_id("named")
    client_id = f"named-{tenant_id}"
    token, subject = _issue(tokens, client_id=client_id)
    # No grants: only the name could let it in.
    _register(admin_engine, client_id=client_id, subject=subject, tenant_id=tenant_id, group=group)
    headers = {"Authorization": f"Bearer {token}"}
    assert _start(http, headers).status_code == 403
    assert http.get("/v1.0/onboarding", headers=headers).status_code == 403


def test_start_only_client_is_denied_everything_else(http, client_a, admin_engine):
    human_instance = _human_instance(client_a)
    task = _count(admin_engine, "SELECT id FROM work_item WHERE process_instance_id = :i", i=human_instance)
    tenant = client_a["tenant"]
    calls = [
        ("post", "/v1.0/process-models", {"path": "forms/new", "xml": "<x/>"}),
        ("post", "/v1.0/secrets", {"key": "k", "value": "v"}),
        ("put", f"/v1.0/tasks/{task}/claim", {}),
        ("post", f"/v1.0/tasks/{task}/complete", {}),
        ("get", f"/v1.0/m8flow/tenants/{tenant}/members", None),
        ("post", "/v1.0/m8flow/nats-tokens", {"label": "x"}),
        ("post", "/v1.0/m8flow/tenant-realms", {"slug": "x"}),
        ("get", "/v1.0/m8flow/tenants", None),
    ]
    got, bodies = {}, {}
    for method, path, body in calls:
        kwargs = {"json": body} if body is not None else {}
        response = getattr(http, method)(path, headers=client_a["headers"], **kwargs)
        got[f"{method} {path}"], bodies[path] = response.status_code, response.text[:200]
    assert set(got.values()) == {403}, "\n".join(f"{k} {bodies[k]}" for k in bodies)
    # These two answer a denied caller with an empty list instead of a 403.
    assert http.get("/v1.0/process-instances", headers=client_a["headers"]).json() == []
    assert http.get("/v1.0/secrets", headers=client_a["headers"]).json()["results"] == []


def _human_instance(client) -> int:
    from m8flow_backend import workflow

    with tenant_session(client["tenant"]) as session:
        return workflow.start(
            session, tenant_id=client["tenant"], user_id=client["editor"], process_model_identifier=APPROVED
        ).id


def test_two_clients_with_one_purpose_are_independent(http, tokens, client_a, admin_engine):
    second = f"second-{client_a['tenant']}"
    token, subject = _issue(tokens, client_id=second)
    _register(
        admin_engine, client_id=second, subject=subject, tenant_id=client_a["tenant"], group="svc-second",
        grants=(START_GRANTS[0], ("start", "process.start", f"/process-models/{OTHER}")),
    )
    headers = {"Authorization": f"Bearer {token}"}
    assert (_start(http, headers, OTHER).status_code, _start(http, headers, APPROVED).status_code) == (201, 403)
    with admin_engine.begin() as conn:
        conn.execute(poc.registry.update().where(poc.registry.c.subject == subject).values(enabled=False))
    assert (_start(http, headers, OTHER).status_code, _start(http, client_a["headers"]).status_code) == (401, 201)


def test_platform_client_reaches_no_tenant(http, tokens, client_a, admin_engine):
    client_id = f"provisioner-{uuid.uuid4().hex[:8]}"
    token, subject = _issue(tokens, client_id=client_id)
    _register(
        admin_engine, client_id=client_id, subject=subject, tenant_id=None, group="provisioning",
        grants=(("create", "create", "/m8flow/tenant-realms"), *START_GRANTS),
    )
    headers = {"Authorization": f"Bearer {token}"}
    # An empty body gets past authorization and stops at validation, before Keycloak.
    assert http.post("/v1.0/m8flow/tenant-realms", json={}, headers=headers).status_code == 400
    # Refused even though it holds the start grants, with or without naming a tenant.
    assert _start(http, headers).status_code == 403
    assert _start(http, {**headers, "x-m8flow-tenant-id": client_a["tenant"]}).status_code == 403
    assert _start(http, {**headers, "Cookie": f"m8flow_selected_tenant={client_a['tenant']}"}).status_code == 403
    assert http.get("/v1.0/m8flow/tenants", headers=headers).status_code == 403


def test_registry_is_readable_before_a_tenant_is_bound_and_not_writable(client_a, host_db):
    from sqlalchemy.exc import ProgrammingError

    from m8flow_backend.db import get_session_factory
    from m8flow_core.models.process_instance import ProcessInstanceModel

    _human_instance(client_a)
    with get_session_factory()() as session:
        assert session.scalar(sa.select(sa.func.count()).select_from(poc.registry)) >= 1
        assert session.scalar(sa.select(sa.func.count()).select_from(ProcessInstanceModel)) == 0
        with pytest.raises(ProgrammingError, match="permission denied"):
            session.execute(poc.registry.update().values(enabled=True))


def test_human_editor_is_unaffected(tokens, host_db, monkeypatch):
    from m8flow_backend.app import create_app
    from m8flow_backend.db import reset_engine
    from m8flow_backend.integrations.auth.base.models import Membership, TenantRef, VerifiedClaims

    # Human group sync writes before a tenant is bound, so this one uses the migration role.
    monkeypatch.setenv("M8FLOW_BACKEND_DATABASE_URI", host_db.admin_uri)
    reset_engine()
    http = create_app().test_client(follow_redirects=False)
    tenant_id, _ = _tenant("human")
    name = f"editor-{tenant_id}"
    tokens["human"] = VerifiedClaims(
        subject=name, issuer=SERVICE, username=name,
        memberships=[Membership(TenantRef(id=tenant_id, alias=tenant_id), roles=["editor"], groups=["editor"])],
        jwt_claims={"iss": SERVICE, "sub": name, "azp": "m8flow-backend", "preferred_username": name},
    )
    headers = {"Authorization": "Bearer human", "Cookie": f"m8flow_selected_tenant={tenant_id}"}
    assert http.get("/v1.0/onboarding", headers=headers).status_code == 200
    assert http.get("/v1.0/tasks", headers=headers).status_code == 200
    assert _start(http, headers).status_code == 201


def test_a_task_without_a_lane_is_offered_to_the_machine_initiator(http, client_a, admin_engine):
    """Records behavior the design has to handle: core falls back to the initiator."""
    instance = _start(http, client_a["headers"]).json()["id"]
    owners = _count(
        admin_engine,
        "SELECT array_agg(u.user_id) FROM work_item_user u JOIN work_item w ON w.id = u.work_item_id "
        "WHERE w.process_instance_id = :i",
        i=instance,
    )
    assert owners == [client_a["user"]]


def test_real_keycloak_token_end_to_end(host_db, admin_engine, http, monkeypatch):
    base = os.environ.get("M8FLOW_TEST_KEYCLOAK_URL", "").rstrip("/")
    if not base:
        pytest.skip("Set M8FLOW_TEST_KEYCLOAK_URL to a disposable Keycloak with admin/admin.")
    import jwt
    import requests

    def token(realm, **data):
        response = requests.post(f"{base}/realms/{realm}/protocol/openid-connect/token", data=data, timeout=10)
        response.raise_for_status()
        return response.json()["access_token"]

    admin = {"Authorization": "Bearer " + token(
        "master", client_id="admin-cli", username="admin", password="admin", grant_type="password")}
    realm = f"poc-{uuid.uuid4().hex[:8]}"
    monkeypatch.setenv("M8FLOW_KEYCLOAK_URL", base)
    from m8flow_backend.integrations.auth import reset_auth_provider

    reset_auth_provider()
    poc.create_registry(admin_engine, make_url(host_db.runtime_uri).username)
    poc.install(monkeypatch)
    try:
        requests.post(f"{base}/admin/realms", headers=admin, timeout=30,
                      json={"realm": realm, "enabled": True}).raise_for_status()
        audience = {
            "name": "aud", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper",
            "config": {"included.custom.audience": "m8flow-backend", "access.token.claim": "true"},
        }
        for name in ("registered", "unregistered"):
            requests.post(f"{base}/admin/realms/{realm}/clients", headers=admin, timeout=10, json={
                "clientId": name, "secret": "s", "publicClient": False, "serviceAccountsEnabled": True,
                "protocolMappers": [audience]}).raise_for_status()
        good, bad = (token(realm, client_id=n, client_secret="s", grant_type="client_credentials")
                     for n in ("registered", "unregistered"))
        claims = jwt.decode(good, options={"verify_signature": False})
        tenant_id, _ = _tenant("keycloak")
        _register(admin_engine, client_id="registered", subject=claims["sub"], issuer=claims["iss"],
                  tenant_id=tenant_id, grants=START_GRANTS)
        started = _start(http, {"Authorization": f"Bearer {good}"})
        assert started.status_code == 201, started.text
        assert _start(http, {"Authorization": f"Bearer {bad}"}).status_code == 401
    finally:
        requests.delete(f"{base}/admin/realms/{realm}", headers=admin, timeout=30)
