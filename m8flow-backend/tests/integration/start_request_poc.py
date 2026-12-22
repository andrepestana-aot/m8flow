"""Proof of concept: start a workflow once per submission, with exactly typed data.

Not production code. It needs no change in core because core writes the instance and
its start metadata in one transaction: a unique index over the submission key makes
the database refuse a second instance. A start interrupted after that transaction
leaves an instance without workflow state, which ``start_once`` resumes on retry. An
instance that reached an error is only returned: retrying it stays a separate operation.
"""

from __future__ import annotations

import ast
import hashlib
import json
from collections.abc import Mapping
from typing import Any

import sqlalchemy as sa

SUBMISSION_KEY = "__m8f_submission_key"
PAYLOAD_HASH = "__m8f_payload_hash"
RESERVED_PREFIX = "__m8f_"
INDEX = "uq_poc_submission_key"
GUARD = "poc_submission_metadata_guard"
MAX_LENGTH = 255


class PayloadConflict(Exception):
    pass


class PayloadRejected(ValueError):
    pass


def create_index(admin_engine: sa.Engine) -> None:
    with admin_engine.begin() as conn:
        conn.execute(sa.text(
            f"CREATE UNIQUE INDEX IF NOT EXISTS {INDEX} ON process_instance_metadata (m8f_tenant_id, value) "
            f"WHERE key = '{SUBMISSION_KEY}'"
        ))
        # Completing a human task writes its form fields to this same table, so a field
        # with a reserved name could otherwise replace the key and allow a second start.
        # Deletes stay possible: they happen with the whole instance.
        conn.execute(sa.text(
            f"CREATE OR REPLACE FUNCTION {GUARD}() RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN RAISE EXCEPTION 'submission metadata is read-only'; END $$"
        ))
        conn.execute(sa.text(
            f"CREATE TRIGGER {GUARD} BEFORE UPDATE ON process_instance_metadata FOR EACH ROW "
            f"WHEN (OLD.key IN ('{SUBMISSION_KEY}', '{PAYLOAD_HASH}')) EXECUTE FUNCTION {GUARD}()"
        ))


def drop_index(admin_engine: sa.Engine) -> None:
    with admin_engine.begin() as conn:
        conn.execute(sa.text(f"DROP INDEX IF EXISTS {INDEX}"))
        conn.execute(sa.text(f"DROP FUNCTION IF EXISTS {GUARD} CASCADE"))


def encode(data: Mapping[str, Any]) -> dict[str, str]:
    """Core reads metadata back with ``literal_eval``, so a Python literal round-trips exactly."""
    encoded = {}
    for key, value in data.items():
        text = repr(value)
        if key.startswith(RESERVED_PREFIX) or len(key) > MAX_LENGTH or len(text) > MAX_LENGTH:
            raise PayloadRejected(key)
        if ast.literal_eval(text) != value:
            raise PayloadRejected(key)
        encoded[key] = text
    return encoded


def _digest(*parts: Any) -> str:
    # The prefix keeps an all-digit digest from being read back as a number.
    return "sha256:" + hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()


def start_once(
    session, *, tenant_id: str, user_id: int, model: str, integration: str, submission_id: str, data: Mapping[str, Any]
) -> tuple[int, bool]:
    """Return the instance id and whether this call created it.

    ``integration`` is the external application's stable name, not its Keycloak client,
    so replacing the client does not reopen old submissions.
    """
    from sqlalchemy.exc import IntegrityError

    from m8flow_backend import workflow

    key, payload_hash = _digest(integration, model, submission_id), _digest(dict(data))
    metadata = {**encode(data), SUBMISSION_KEY: key, PAYLOAD_HASH: payload_hash}
    try:
        instance = workflow.start(
            session, tenant_id=tenant_id, user_id=user_id, process_model_identifier=model, submission_metadata=metadata
        )
        session.commit()
        return instance.id, True
    except IntegrityError as exc:
        session.rollback()
        if INDEX not in str(exc.orig):
            raise
    return _existing(session, tenant_id, key, payload_hash), False


def _existing(session, tenant_id: str, key: str, payload_hash: str) -> int:
    from m8flow_backend.workflow import api
    from m8flow_core.models.process_instance import ProcessInstanceModel
    from m8flow_core.models.process_instance_metadata import ProcessInstanceMetadataModel as Metadata

    instance_id = session.scalar(
        sa.select(Metadata.process_instance_id).where(
            Metadata.m8f_tenant_id == tenant_id, Metadata.key == SUBMISSION_KEY, Metadata.value == key
        )
    )
    stored = session.scalar(
        sa.select(Metadata.value).where(Metadata.process_instance_id == instance_id, Metadata.key == PAYLOAD_HASH)
    )
    if stored != payload_hash:
        raise PayloadConflict(instance_id)
    # The row lock leaves one resumer; the others then see the state it wrote.
    instance = session.scalar(
        sa.select(ProcessInstanceModel).where(ProcessInstanceModel.id == instance_id).with_for_update()
    )
    if instance.workflow_state_json is None:
        definition = instance.bpmn_process_definition
        api.execute_command(
            session,
            api.InitializeProcessInstanceWorkflowCommand(
                tenant_id=tenant_id,
                process_instance_id=instance_id,
                bpmn_xml=definition.source_bpmn_xml,
                dmn_xml=definition.source_dmn_xml,
                bpmn_process_id=instance.bpmn_process.bpmn_process_definition.bpmn_identifier
                if instance.bpmn_process.bpmn_process_definition else None,
            ),
        )
    session.commit()
    return instance_id
