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

from __future__ import annotations

from uuid import uuid4

import pytest
import sqlalchemy as sa
from alembic import command

from airflow._shared.timezones import timezone
from airflow.models.dynamic_region import SENTINEL_REGION_ID
from airflow.models.taskinstance import TaskInfraRetryGrant
from airflow.utils.db import _get_alembic_config


def test_upgrade_does_not_infer_grants_and_downgrade_preserves_attempts(tmp_path):
    config = _get_alembic_config()
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'old_attempt.db'}")
    attempt = uuid4()
    with engine.begin() as conn:
        conn.exec_driver_sql("PRAGMA foreign_keys=ON")
        conn.exec_driver_sql("CREATE TABLE dag_run (id INTEGER PRIMARY KEY)")
        conn.exec_driver_sql("INSERT INTO dag_run VALUES (1)")
        conn.exec_driver_sql(
            "CREATE TABLE task_instance (id TEXT PRIMARY KEY, try_number INTEGER, state TEXT)"
        )
        conn.exec_driver_sql("INSERT INTO task_instance VALUES (?, 4, 'failed')", (attempt.hex,))
        config.attributes["connection"] = conn
        command.stamp(config, "feb8b1e719ee")
        command.upgrade(config, "b7d1e39a620f")
        grant = TaskInfraRetryGrant.__table__
        assert conn.execute(sa.select(grant)).all() == []
        values = dict(
            attempt_id=attempt,
            dag_run_id=1,
            task_id="work",
            region_id=SENTINEL_REGION_ID,
            region_index=-1,
            grant_number=1,
            granted_at=timezone.utcnow(),
        )
        conn.execute(grant.insert().values(**values))
        for overrides in (
            {"grant_number": 2},
            {"attempt_id": uuid4()},
            {"attempt_id": uuid4(), "grant_number": 0},
        ):
            with pytest.raises(sa.exc.IntegrityError), conn.begin_nested():
                conn.execute(grant.insert().values(**(values | overrides)))
        command.downgrade(config, "feb8b1e719ee")
        assert not sa.inspect(conn).has_table(grant.name)
        assert conn.exec_driver_sql("SELECT * FROM task_instance").one() == (attempt.hex, 4, "failed")
    engine.dispose()
