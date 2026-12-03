"""agent resume waits: sessions stopped at their provider's usage limit (#1771)

`agent_resume_waits` holds, per agent session, a turn that stopped at its
provider's usage limit: where it was asked, when the limit lifts, whether
Switch has asked the agent to carry on, and whether the room has been told.
A wait goes with its agent or its room.

The `tenant_isolation` policy is written out below rather than inherited,
because `265ed188ad6f` installed the policies as they stood then and a table
added afterwards has to bring its own. The DDL is a verbatim copy of
`switch_core/db/rls_ddl.py` as it stood when this migration was written.

It also adds the twenty-fifth lookup to the exemption from row-level
security, `tenants_with_resume_waits_due`, so the resume loop binds only the
workspaces with a wait to act on; a verbatim copy of
`switch_core/db/tenant_lookup.py` as it stood when this was written.

Expand only: a release from before this revision never reads the new table.

Revision ID: ba933579f875
Revises: a9c4e2f7b1d3
Create Date: 2026-12-03 00:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "ba933579f875"
down_revision: str | Sequence[str] | None = "a9c4e2f7b1d3"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None
expand_only: bool = True

TABLE = "agent_resume_waits"
POLICY_NAME = "tenant_isolation"

ENABLE_RLS = f'ALTER TABLE "{TABLE}" ENABLE ROW LEVEL SECURITY'

CREATE_POLICY = f"""CREATE POLICY {POLICY_NAME} ON "{TABLE}"
    FOR ALL
    USING ("tenant_id" = (SELECT require_tenant_id()))
    WITH CHECK ("tenant_id" = (SELECT require_tenant_id()))"""

DROP_POLICY = f'DROP POLICY IF EXISTS {POLICY_NAME} ON "{TABLE}"'

SECURE_SEARCH_PATH = "pg_catalog, public, pg_temp"

CREATE_TENANTS_WITH_RESUME_WAITS_DUE = f"""CREATE OR REPLACE FUNCTION tenants_with_resume_waits_due(p_now text)
    RETURNS SETOF text
    LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path = {SECURE_SEARCH_PATH}
AS $$SELECT DISTINCT tenant_id FROM agent_resume_waits WHERE (announced IS false AND state IN ('waiting', 'gave_up')) OR (state = 'waiting' AND resume_at <= p_now::timestamptz) ORDER BY tenant_id$$"""

DROP_TENANTS_WITH_RESUME_WAITS_DUE = (
    "DROP FUNCTION IF EXISTS tenants_with_resume_waits_due(text)"
)


def upgrade() -> None:
    op.create_table(
        TABLE,
        sa.Column(
            "tenant_id",
            sa.Text(),
            sa.ForeignKey("tenants.id", name="fk_agent_resume_waits_tenant"),
            nullable=False,
        ),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("session_id", sa.Text(), nullable=False),
        sa.Column("turn_id", sa.Text(), nullable=False),
        sa.Column("room_id", sa.Text(), nullable=False),
        sa.Column("thread_id", sa.Text(), nullable=True),
        sa.Column("message_id", sa.Text(), nullable=True),
        sa.Column("resume_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("state", sa.Text(), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("announced", sa.Boolean(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("tenant_id", "agent_id", "session_id"),
        sa.ForeignKeyConstraint(
            ["tenant_id", "agent_id"],
            ["agents.tenant_id", "agents.id"],
            name="fk_agent_resume_waits_agent",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id", "room_id"],
            ["rooms.tenant_id", "rooms.id"],
            name="fk_agent_resume_waits_room",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "state IN ('waiting', 'resumed', 'gave_up')",
            name="ck_agent_resume_waits_state",
        ),
    )
    op.create_index(
        "ix_agent_resume_waits_due",
        TABLE,
        ["resume_at"],
        postgresql_where=sa.text("state = 'waiting'"),
    )
    op.create_index(
        "ix_agent_resume_waits_unannounced",
        TABLE,
        ["tenant_id"],
        postgresql_where=sa.text("announced IS false"),
    )
    op.execute(ENABLE_RLS)
    op.execute(CREATE_POLICY)
    op.execute(CREATE_TENANTS_WITH_RESUME_WAITS_DUE)


def downgrade() -> None:
    op.execute(DROP_TENANTS_WITH_RESUME_WAITS_DUE)
    op.execute(DROP_POLICY)
    op.drop_table(TABLE)
