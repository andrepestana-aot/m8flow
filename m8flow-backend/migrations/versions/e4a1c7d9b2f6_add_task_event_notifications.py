"""Add guarded task-change notifications and their off switch (PostgreSQL only).

Triggers on work_item, work_item_user and process_instance call pg_notify when a
change could alter somebody's task list. PostgreSQL delivers the message only if
the transaction commits. A trigger never fails the write it watches: errors while
notifying become a WARNING in the PostgreSQL log.

m8flow_task_event_switch turns the feature off without a migration or restart.
It starts off, so applying this revision changes nothing until an operator runs:

    UPDATE m8flow_task_event_switch
       SET enabled = true, changed_by = '<who>', changed_at = now();

Payloads hold routing identifiers only, because row-level security does not apply
to NOTIFY.

Revision ID: e4a1c7d9b2f6
Revises: merge_message_runtime_schema
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "e4a1c7d9b2f6"
down_revision = "merge_message_runtime_schema"
branch_labels = None
depends_on = None

SWITCH_TABLE = "m8flow_task_event_switch"
CHANNEL = "m8flow_task_events"

NOTIFY_FUNCTION = f"""
CREATE OR REPLACE FUNCTION m8flow_notify_task_event(
    kind text, tenant text, task integer, instance integer, affected_user integer
) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT enabled FROM {SWITCH_TABLE}) THEN
        PERFORM pg_notify('{CHANNEL}', json_strip_nulls(json_build_object(
            'kind', kind, 'tenant', tenant, 'task', task, 'instance', instance, 'user', affected_user
        ))::text);
    END IF;
EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'm8flow task notification skipped: %', SQLERRM;
END $$
"""

WORK_ITEM_FUNCTION = """
CREATE OR REPLACE FUNCTION m8flow_work_item_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    kind text := 'updated';
BEGIN
    IF TG_OP = 'INSERT' THEN
        kind := 'created';
    ELSIF NEW.completed AND NOT OLD.completed THEN
        -- Termination and errors also close tasks; only a user completes one.
        kind := CASE WHEN NEW.task_status = 'COMPLETED' THEN 'completed' ELSE 'invalidated' END;
    END IF;
    PERFORM m8flow_notify_task_event(kind, NEW.m8f_tenant_id, NEW.id, NEW.process_instance_id, NULL);
    RETURN NULL;
END $$
"""

CANDIDATE_FUNCTION = """
CREATE OR REPLACE FUNCTION m8flow_work_item_user_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM m8flow_notify_task_event('updated', NEW.m8f_tenant_id, NEW.work_item_id, NULL, NULL);
    ELSE
        -- The row is gone, so a later lookup cannot find this user.
        PERFORM m8flow_notify_task_event('invalidated', OLD.m8f_tenant_id, NULL, NULL, OLD.user_id);
    END IF;
    RETURN NULL;
END $$
"""

INSTANCE_FUNCTION = """
CREATE OR REPLACE FUNCTION m8flow_process_instance_status_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM m8flow_notify_task_event('invalidated', NEW.m8f_tenant_id, NULL, NEW.id, NULL);
    RETURN NULL;
END $$
"""

TRIGGERS = (
    """
CREATE TRIGGER m8flow_task_event_work_item_insert AFTER INSERT ON work_item
FOR EACH ROW EXECUTE FUNCTION m8flow_work_item_changed()
""",
    """
CREATE TRIGGER m8flow_task_event_work_item_update AFTER UPDATE ON work_item
FOR EACH ROW WHEN (
    (OLD.task_status, OLD.actual_owner_id, OLD.completed)
    IS DISTINCT FROM (NEW.task_status, NEW.actual_owner_id, NEW.completed)
) EXECUTE FUNCTION m8flow_work_item_changed()
""",
    """
CREATE TRIGGER m8flow_task_event_candidate AFTER INSERT OR DELETE ON work_item_user
FOR EACH ROW EXECUTE FUNCTION m8flow_work_item_user_changed()
""",
    # Other status changes come with a work_item change of their own.
    """
CREATE TRIGGER m8flow_task_event_instance_status AFTER UPDATE ON process_instance
FOR EACH ROW WHEN (
    OLD.status IS DISTINCT FROM NEW.status
    AND (OLD.status = 'suspended' OR NEW.status IN ('suspended', 'terminated', 'error'))
) EXECUTE FUNCTION m8flow_process_instance_status_changed()
""",
)


TRIGGER_TABLES = {
    "m8flow_task_event_instance_status": "process_instance",
    "m8flow_task_event_candidate": "work_item_user",
    "m8flow_task_event_work_item_update": "work_item",
    "m8flow_task_event_work_item_insert": "work_item",
}


def _drop_triggers() -> None:
    for trigger, table in TRIGGER_TABLES.items():
        op.execute(sa.DDL(f"DROP TRIGGER IF EXISTS {trigger} ON {table}"))


def upgrade() -> None:
    """Safe to replay: databases with an older stamp can already hold these objects."""
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return
    if not sa.inspect(bind).has_table(SWITCH_TABLE):
        op.create_table(
            SWITCH_TABLE,
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=False),
            sa.Column("enabled", sa.Boolean(), nullable=False),
            sa.Column("changed_by", sa.String(255), nullable=True),
            sa.Column("changed_at", sa.DateTime(timezone=True), nullable=True),
            sa.CheckConstraint("id = 1", name="ck_task_event_switch_single_row"),
        )
    op.execute(sa.DDL(f"INSERT INTO {SWITCH_TABLE} (id, enabled) VALUES (1, false) ON CONFLICT DO NOTHING"))
    # The runtime role's name is not known here. Without read access the triggers
    # would skip every notification; the flag itself is not sensitive.
    op.execute(sa.DDL(f"GRANT SELECT ON {SWITCH_TABLE} TO PUBLIC"))
    _drop_triggers()
    for statement in (NOTIFY_FUNCTION, WORK_ITEM_FUNCTION, CANDIDATE_FUNCTION, INSTANCE_FUNCTION, *TRIGGERS):
        op.execute(sa.text(statement))


def downgrade() -> None:
    if op.get_bind().dialect.name != "postgresql":
        return
    _drop_triggers()
    for function in (
        "m8flow_process_instance_status_changed()",
        "m8flow_work_item_user_changed()",
        "m8flow_work_item_changed()",
        "m8flow_notify_task_event(text, text, integer, integer, integer)",
    ):
        op.execute(sa.DDL(f"DROP FUNCTION IF EXISTS {function}"))
    op.drop_table(SWITCH_TABLE)
