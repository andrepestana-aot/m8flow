"""Start-once and typed start data on PostgreSQL (see start_request_poc.py)."""

from __future__ import annotations

import json
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
import sqlalchemy as sa

from . import start_request_poc as poc
from .support import new_tenant_id, provision_member, save_model, tenant_session

MODEL = "forms/once"
DATA = {"name": "Ana", "code": "123"}


@pytest.fixture
def tenant(host_db, admin_engine):
    poc.create_index(admin_engine)
    tenant_id = new_tenant_id("once")
    with tenant_session(tenant_id) as session:
        editor = provision_member(session, tenant_id=tenant_id, role="editor")
        save_model(session, tenant_id=tenant_id, user_id=editor.id, path=MODEL, fixture="invoice_approval_poc.bpmn")
        created = tenant_id, editor.id
    yield created
    poc.drop_index(admin_engine)


def _start(tenant, submission_id, data=DATA, *, integration="forms-app", user_id=None):
    with tenant_session(tenant[0]) as session:
        return poc.start_once(
            session, tenant_id=tenant[0], user_id=user_id or tenant[1], model=MODEL,
            integration=integration, submission_id=submission_id, data=data,
        )


def _rows(admin_engine, tenant):
    with admin_engine.connect() as conn:
        return conn.execute(
            sa.text(
                "SELECT i.id, i.status, (SELECT count(*) FROM work_item w WHERE w.process_instance_id = i.id) "
                "FROM process_instance i WHERE i.m8f_tenant_id = :t"
            ),
            {"t": tenant[0]},
        ).all()


def _workflow_data(tenant, instance_id):
    from m8flow_core.models.process_instance import ProcessInstanceModel

    with tenant_session(tenant[0]) as session:
        state = session.get(ProcessInstanceModel, instance_id).workflow_state_json
        state = json.loads(state) if isinstance(state, str) else state
        return state["data"]


def test_retry_returns_the_original_and_a_changed_payload_conflicts(tenant, admin_engine):
    submission = str(uuid.uuid4())
    first, created = _start(tenant, submission)
    assert created
    assert _start(tenant, submission) == (first, False)
    with pytest.raises(poc.PayloadConflict):
        _start(tenant, submission, {**DATA, "name": "Bo"})
    assert len(_rows(admin_engine, tenant)) == 1


def test_simultaneous_requests_start_one_workflow(tenant, admin_engine):
    submission = str(uuid.uuid4())
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda _: _start(tenant, submission), range(8)))
    assert len({instance for instance, _ in results}) == 1
    assert sum(created for _, created in results) == 1
    [(_, _, tasks)] = _rows(admin_engine, tenant)
    assert tasks == 1


def test_crash_before_the_instance_is_committed_leaves_nothing(tenant, admin_engine, monkeypatch):
    from m8flow_core.services import workflow_runtime

    submission = str(uuid.uuid4())
    with monkeypatch.context() as patch:
        patch.setattr(workflow_runtime, "upsert_process_instance_metadata", _crash)
        with pytest.raises(RuntimeError, match="crash"):
            _start(tenant, submission)
    assert _rows(admin_engine, tenant) == []
    assert _start(tenant, submission)[1]


def test_crash_after_the_instance_is_committed_is_resumed_once(tenant, admin_engine, monkeypatch):
    from m8flow_core.services import workflow_runtime

    submission = str(uuid.uuid4())
    with monkeypatch.context() as patch:
        patch.setattr(workflow_runtime, "initialize_process_instance_workflow", _crash)
        with pytest.raises(RuntimeError, match="crash"):
            _start(tenant, submission)
    [(orphan, _, tasks)] = _rows(admin_engine, tenant)
    assert tasks == 0

    with ThreadPoolExecutor(6) as pool:
        results = list(pool.map(lambda _: _start(tenant, submission), range(6)))
    assert set(results) == {(orphan, False)}
    [(_, _, tasks)] = _rows(admin_engine, tenant)
    assert tasks == 1
    assert _workflow_data(tenant, orphan)["code"] == "123"


def _crash(*_args, **_kwargs):
    raise RuntimeError("crash")


def test_a_replacement_client_does_not_reopen_a_submission(tenant, admin_engine):
    with tenant_session(tenant[0]) as session:
        replacement = provision_member(session, tenant_id=tenant[0], role="editor", name="replacement").id
    submission = str(uuid.uuid4())
    first, _ = _start(tenant, submission)
    assert _start(tenant, submission, user_id=replacement) == (first, False)
    assert _start(tenant, submission, integration="another-app")[1]


def test_start_data_keeps_its_types(tenant):
    data = {
        "digits": "123", "leading": "00123", "word_true": "true", "word_null": "null", "empty": "", "padded": " a ",
        "quote": "it's \"x\"\n", "unicode": "São", "int": 5, "big": 2**70, "float": 1.5, "yes": True, "nothing": None,
        "list": [1, "1", None], "object": {"a": {"b": "2"}},
    }
    instance, _ = _start(tenant, str(uuid.uuid4()), data)
    stored = _workflow_data(tenant, instance)
    got = {key: stored[key] for key in data}
    assert got == data
    assert {key: type(value) for key, value in got.items()} == {key: type(value) for key, value in data.items()}


@pytest.mark.parametrize("data", [{"long": "x" * 254}, {poc.SUBMISSION_KEY: "x"}])
def test_data_that_cannot_be_carried_exactly_is_refused(tenant, admin_engine, data):
    with pytest.raises(poc.PayloadRejected):
        _start(tenant, str(uuid.uuid4()), data)
    assert _rows(admin_engine, tenant) == []
