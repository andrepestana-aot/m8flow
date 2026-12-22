"""Machine-client design checks on PostgreSQL with row-level security (see service_account_poc.py).

Token verification is stubbed by default. Set ``M8FLOW_TEST_KEYCLOAK_URL`` (admin/admin,
disposable) to also run the end-to-end check with a token minted by a real Keycloak.
"""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url

from . import service_account_poc as poc
from .support import SERVICE, new_tenant_id, provision_member, save_model, tenant_session

BACKEND_ROOT = Path(__file__).resolve().parents[2]
APPROVED, OTHER = "forms/approved", "forms/other"


@pytest.fixture
def registry(host_db, admin_engine):
    """The table exists only while these tests run, so schema checks elsewhere never see it."""
    poc.create_registry(admin_engine, make_url(host_db.runtime_uri).username)
    yield
    poc.metadata.drop_all(admin_engine)


@pytest.fixture
def tokens(registry, monkeypatch):
    """Maps an opaque bearer string to the payload Keycloak would have signed."""
    from m8flow_backend.integrations.auth import get_auth_provider
    from m8flow_backend.integrations.auth.base.errors import TokenInvalid
    from m8flow_backend.integrations.auth.base.models import VerifiedClaims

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
        poc.PRINCIPAL_CLAIM: "service_account",
        **extra,
    }
    for name in drop:
        payload.pop(name)
    token = uuid.uuid4().hex
    tokens[token] = VerifiedClaims(
        subject=subject, issuer=SERVICE, username=payload.get("preferred_username"), jwt_claims=payload
    )
    return token, subject


def _register(admin_engine, *, client_id, subject, tenant_id, group="svc-submissions", grants=(), issuer=SERVICE,
              profile=None):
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
                kind="tenant" if tenant_id else "platform",
                profile=profile or ("submission" if tenant_id else "provisioning"),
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


@pytest.fixture
def unbounded(monkeypatch):
    """A profile without a bound, so a test sees what permissions alone decide."""
    monkeypatch.setitem(poc.PROFILES, "unbounded", None)
    return "unbounded"


@pytest.mark.parametrize("drop", [(), ("client_id",), ("client_id", "preferred_username"), (poc.PRINCIPAL_CLAIM,)])
def test_unregistered_client_is_refused_and_leaves_no_user(http, tokens, admin_engine, drop):
    token, subject = _issue(tokens, client_id="unknown-app", drop=drop)
    assert _start(http, {"Authorization": f"Bearer {token}"}).status_code == 401
    assert _users(admin_engine, subject) == 0


@pytest.mark.parametrize(
    ("client_id", "claims", "drop"),
    [
        ("m8flow-backend", {}, ()),
        # What an interactive client with service accounts enabled would really send.
        ("m8flow-backend", {poc.PRINCIPAL_CLAIM: "human"}, ()),
        ("m8flow-backend", {poc.PRINCIPAL_CLAIM: "human"}, ("client_id",)),
        ("m8flow-backend", {}, (poc.PRINCIPAL_CLAIM, "client_id", "preferred_username")),
        ("unknown-app", {poc.PRINCIPAL_CLAIM: "human"}, ("client_id", "preferred_username")),
        ("unknown-app", {poc.PRINCIPAL_CLAIM: "admin"}, ()),
    ],
)
def test_inconsistent_principal_type_is_refused(http, tokens, admin_engine, client_id, claims, drop):
    token, subject = _issue(tokens, client_id=client_id, drop=drop, **claims)
    refused = _start(http, {"Authorization": f"Bearer {token}"})
    assert (refused.status_code, "principal_type_invalid" in refused.text) == (401, True)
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
def test_a_role_shaped_group_name_grants_a_machine_nothing(http, tokens, admin_engine, unbounded, group):
    tenant_id = new_tenant_id("named")
    client_id = f"named-{tenant_id}"
    token, subject = _issue(tokens, client_id=client_id)
    # No grants: only the name could let it in.
    _register(admin_engine, client_id=client_id, subject=subject, tenant_id=tenant_id, group=group,
              profile=unbounded)
    headers = {"Authorization": f"Bearer {token}"}
    assert _start(http, headers).status_code == 403
    assert http.get("/v1.0/onboarding", headers=headers).status_code == 403


def test_start_only_grants_deny_everything_else_without_a_profile(http, client_a, admin_engine, unbounded):
    with admin_engine.begin() as conn:
        conn.execute(poc.registry.update().where(poc.registry.c.user_id == client_a["user"]).values(profile=unbounded))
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


def test_profile_caps_a_grant_made_by_mistake(http, tokens, admin_engine, unbounded):
    tenant_id = new_tenant_id("capped")
    got = []
    for name, profile in (("capped", "submission"), ("open", unbounded)):
        client_id = f"{name}-{tenant_id}"
        token, subject = _issue(tokens, client_id=client_id)
        _register(admin_engine, client_id=client_id, subject=subject, tenant_id=tenant_id, profile=profile,
                  group=f"svc-{name}", grants=(("read", "read", "/secrets"), ("read", "read", "/onboarding")))
        got.append(http.get("/v1.0/onboarding", headers={"Authorization": f"Bearer {token}"}).status_code)
    assert got == [403, 200]


def test_workflow_grant_is_exact_unless_a_hierarchy_is_granted(http, tokens, client_a, admin_engine):
    child = f"{APPROVED}/child"
    with tenant_session(client_a["tenant"]) as session:
        save_model(session, tenant_id=client_a["tenant"], user_id=client_a["editor"], path=child,
                   fixture="invoice_approval_poc.bpmn")
    assert _start(http, client_a["headers"], APPROVED).status_code == 201
    assert _start(http, client_a["headers"], child).status_code == 403

    client_id = f"tree-{client_a['tenant']}"
    token, subject = _issue(tokens, client_id=client_id)
    _register(admin_engine, client_id=client_id, subject=subject, tenant_id=client_a["tenant"], group="svc-tree",
              grants=(START_GRANTS[0], ("start", "process.start", f"/process-models/{APPROVED}/%")))
    assert _start(http, {"Authorization": f"Bearer {token}"}, child).status_code == 201


def test_registry_is_readable_before_a_tenant_is_bound(client_a):
    from m8flow_backend.db import get_session_factory
    from m8flow_core.models.process_instance import ProcessInstanceModel

    _human_instance(client_a)
    with get_session_factory()() as session:
        assert session.scalar(sa.select(sa.func.count()).select_from(poc.registry)) >= 1
        assert session.scalar(sa.select(sa.func.count()).select_from(ProcessInstanceModel)) == 0


def test_registry_write_rules(client_a, admin_engine):
    from sqlalchemy.exc import ProgrammingError

    table, mine = poc.registry, poc.registry.c.user_id == client_a["user"]
    other = new_tenant_id("neighbour")

    def write(tenant_id, statement, *, super_admin=False):
        with tenant_session(tenant_id) as session:
            if super_admin:
                session.execute(sa.text("SELECT set_config('app.bypass_rls', 'on', true)"))
            return session.execute(statement).rowcount

    assert write(other, table.update().where(mine).values(enabled=False)) == 0
    for column, value in (("subject", "x"), ("client_id", "x"), ("issuer", "x"), ("tenant_id", other), ("kind", "x")):
        with pytest.raises(ProgrammingError, match="permission denied"):
            write(client_a["tenant"], table.update().where(mine).values({column: value}), super_admin=True)
    row = {"issuer": SERVICE, "subject": "s", "client_id": "c", "kind": "tenant", "tenant_id": client_a["tenant"],
           "user_id": -1, "profile": "submission"}
    with pytest.raises(ProgrammingError, match="row-level security"):
        write(client_a["tenant"], table.insert().values(row))
    assert write(client_a["tenant"], table.update().where(mine).values(enabled=False)) == 1
    with pytest.raises(ProgrammingError, match="row-level security"):
        write(client_a["tenant"], table.update().where(mine).values(enabled=True))
    assert write(None, table.update().where(mine).values(enabled=True), super_admin=True) == 1


def test_tenant_setting_does_not_survive_on_a_pooled_connection(client_a, host_db):
    from sqlalchemy.orm import Session

    from m8flow_backend.auth.tenant_context import reset_context_tenant_id, set_context_tenant_id
    from m8flow_core.models.process_instance import ProcessInstanceModel

    _human_instance(client_a)
    count = sa.select(sa.func.count()).select_from(ProcessInstanceModel)
    pid = sa.text("SELECT pg_backend_pid()")
    engine = sa.create_engine(host_db.runtime_uri, pool_size=1, max_overflow=0)
    try:
        seen = []
        for tenant_id in (client_a["tenant"], None, new_tenant_id("empty")):
            token = set_context_tenant_id(tenant_id)
            with Session(engine) as session:
                seen.append((session.scalar(pid), session.scalar(count)))
            reset_context_tenant_id(token)
    finally:
        engine.dispose()
    assert len({backend for backend, _ in seen}) == 1
    assert [rows for _, rows in seen] == [1, 0, 0]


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
        jwt_claims={"iss": SERVICE, "sub": name, "azp": "m8flow-backend", "preferred_username": name,
                     poc.PRINCIPAL_CLAIM: "human"},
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


def test_real_keycloak_tokens_end_to_end(registry, admin_engine, http, monkeypatch):
    """Tokens minted by Keycloak from m8flow's own realm template; only the host is patched."""
    base = os.environ.get("M8FLOW_TEST_KEYCLOAK_URL", "").rstrip("/")
    if not base:
        pytest.skip("Set M8FLOW_TEST_KEYCLOAK_URL to a disposable Keycloak with admin/admin.")
    import jwt
    import requests

    realm = f"poc-{uuid.uuid4().hex[:8]}"

    def token(client_id, *, realm=realm, secret="s", **data):
        response = requests.post(
            f"{base}/realms/{realm}/protocol/openid-connect/token", timeout=10,
            data={"client_id": client_id, "client_secret": secret, "grant_type": "client_credentials", **data},
        )
        response.raise_for_status()
        return response.json()["access_token"]

    def claims(value):
        return jwt.decode(value, options={"verify_signature": False})

    admin = {"Authorization": "Bearer " + token(
        "admin-cli", realm="master", username="admin", password="admin", grant_type="password")}

    def call(method, path, **kwargs):
        response = requests.request(method, f"{base}/admin/realms{path}", headers=admin, timeout=30, **kwargs)
        response.raise_for_status()
        return response

    def mapper(name, kind, **config):
        return {"name": name, "protocol": "openid-connect", "protocolMapper": kind,
                "config": {"access.token.claim": "true", **config}}

    def principal(value):
        return mapper("principal", "oidc-hardcoded-claim-mapper",
                      **{"claim.name": poc.PRINCIPAL_CLAIM, "claim.value": value, "jsonType.label": "String"})

    audience = mapper("aud", "oidc-audience-mapper", **{"included.custom.audience": "m8flow-backend"})
    template = BACKEND_ROOT / "keycloak/realm_exports/m8flow-tenant-template.json"
    export = json.loads(template.read_text(encoding="utf-8").replace("__M8FLOW_SPOKE_CLIENT_ID__", "m8flow-backend"))
    export.pop("id", None)

    monkeypatch.setenv("M8FLOW_KEYCLOAK_URL", base)
    from m8flow_backend.integrations.auth import reset_auth_provider

    reset_auth_provider()
    poc.install(monkeypatch)
    try:
        call("POST", "", json={**export, "realm": realm})
        for name in ("registered", "unregistered"):
            call("POST", f"/{realm}/clients", json={
                "clientId": name, "secret": "s", "publicClient": False, "serviceAccountsEnabled": True,
                "attributes": {"access.token.lifespan": "300"},
                "protocolMappers": [audience, principal("service_account")]})
        call("POST", f"/{realm}/clients", json={
            "clientId": "unlabelled", "secret": "s", "publicClient": False, "serviceAccountsEnabled": True,
            "protocolMappers": [audience]})
        [backend] = call("GET", f"/{realm}/clients", params={"clientId": "m8flow-backend"}).json()
        call("PUT", f"/{realm}/clients/{backend['id']}", json={**backend, "secret": "s"})
        call("POST", f"/{realm}/clients/{backend['id']}/protocol-mappers/models", json=principal("human"))

        good = token("registered")
        assert claims(good)["exp"] - claims(good)["iat"] == 300
        tenant_id, _ = _tenant("keycloak")
        other, _ = _tenant("keycloak-other")
        user_id = _register(admin_engine, client_id="registered", subject=claims(good)["sub"],
                            issuer=claims(good)["iss"], tenant_id=tenant_id, grants=START_GRANTS)
        headers = {"Authorization": f"Bearer {good}"}

        started = _start(http, headers)
        assert started.status_code == 201, started.text
        assert _start(http, headers, OTHER).status_code == 403
        assert _start(http, {**headers, "x-m8flow-tenant-id": other}).status_code == 403
        assert http.get("/v1.0/secrets", headers=headers).status_code == 403
        assert _start(http, {"Authorization": f"Bearer {good[:-6]}AAAAAA"}).status_code == 401
        for name in ("unregistered", "unlabelled", "m8flow-backend"):
            refused = token(name)
            assert _start(http, {"Authorization": f"Bearer {refused}"}).status_code == 401, name
            assert _users(admin_engine, claims(refused)["sub"]) == 0, name
        # The claim is per client: only the extra signals refused this one.
        assert claims(token("m8flow-backend"))[poc.PRINCIPAL_CLAIM] == "human"

        with admin_engine.begin() as conn:
            conn.execute(poc.registry.update().where(poc.registry.c.user_id == user_id).values(enabled=False))
        assert _start(http, headers).status_code == 401
    finally:
        requests.delete(f"{base}/admin/realms/{realm}", headers=admin, timeout=30)
