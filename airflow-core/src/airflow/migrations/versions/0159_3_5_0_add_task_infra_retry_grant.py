# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""
Add task infrastructure retry grants.

Revision ID: b7d1e39a620f
Revises: feb8b1e719ee
Create Date: 2026-12-10 15:50:00
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.models.base import StringID
from airflow.utils.sqlalchemy import CompactUUID, UtcDateTime

revision = "b7d1e39a620f"
down_revision = "feb8b1e719ee"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Start with no grants; an old failed try is not evidence that a replacement was granted."""
    op.create_table(
        "task_infra_retry_grant",
        sa.Column("attempt_id", sa.Uuid(), nullable=False),
        sa.Column("dag_run_id", sa.Integer(), nullable=False),
        sa.Column("task_id", StringID(), nullable=False),
        sa.Column("region_id", CompactUUID(), nullable=False),
        sa.Column("region_index", sa.Integer(), nullable=False),
        sa.Column("grant_number", sa.Integer(), nullable=False),
        sa.Column("granted_at", UtcDateTime(), nullable=False),
        sa.PrimaryKeyConstraint("attempt_id"),
        sa.ForeignKeyConstraint(["dag_run_id"], ["dag_run.id"], ondelete="CASCADE"),
        sa.UniqueConstraint(
            "dag_run_id",
            "task_id",
            "region_id",
            "region_index",
            "grant_number",
            name="task_infra_retry_grant_scope_uq",
        ),
        sa.CheckConstraint("grant_number >= 1", name="positive_grant_number"),
    )


def downgrade():
    """Drop the grant ledger without changing task attempt history."""
    op.drop_table("task_infra_retry_grant")
