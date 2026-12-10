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
Index task attempts by failure category and end date.

Revision ID: 9e6143a78b2c
Revises: df12a97c4a31
Create Date: 2026-12-10
"""

from __future__ import annotations

from alembic import op

revision = "9e6143a78b2c"
down_revision = "df12a97c4a31"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Index the bounded failed-attempt lookup, including its cursor tie-breaker."""
    op.create_index("ti_failure_kind_end_date_id", "task_instance", ["failure_kind", "end_date", "id"])


def downgrade():
    """Remove the failed-attempt lookup index."""
    op.drop_index("ti_failure_kind_end_date_id", table_name="task_instance")
