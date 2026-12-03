"""Initial idempotent OLTP + Cloud-Lite schema baseline.

Revision ID: 0001_initial_oltp
Revises: None
Create Date: 2026-12-03
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import inspect

from engine.db.models import Base

revision = "0001_initial_oltp"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = inspect(bind)
    existing = set(inspector.get_table_names())
    # Create any missing tables idempotently so both blank DBs and 01_init_oltp.sql DBs succeed.
    tables_to_create = [
        table for name, table in Base.metadata.tables.items() if name not in existing
    ]
    if tables_to_create:
        Base.metadata.create_all(bind=bind, tables=tables_to_create, checkfirst=True)


def downgrade() -> None:
    bind = op.get_bind()
    Base.metadata.drop_all(bind=bind, checkfirst=True)
