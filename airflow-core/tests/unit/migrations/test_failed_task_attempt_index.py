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

import pytest
import sqlalchemy as sa
from alembic import command
from sqlalchemy.pool import NullPool

from airflow.utils.db import _get_alembic_config


@pytest.mark.db_test
def test_failed_attempt_index_upgrade_downgrade(tmp_path):
    previous, indexed = "df12a97c4a31", "9e6143a78b2c"
    index_name = "ti_failure_kind_end_date_id"
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'old-install.db'}", poolclass=NullPool)
    with engine.connect() as conn:
        config = _get_alembic_config()
        config.attributes["connection"] = conn
        command.upgrade(config, previous)

        def indexes():
            return {i["name"]: i["column_names"] for i in sa.inspect(conn).get_indexes("task_instance")}

        assert index_name not in indexes()
        for migrate, target in (
            (command.upgrade, indexed),
            (command.downgrade, previous),
            (command.upgrade, indexed),
        ):
            migrate(config, target)
            if target == previous:
                assert index_name not in indexes()
                assert "failure_kind" in {c["name"] for c in sa.inspect(conn).get_columns("task_instance")}
            else:
                assert indexes()[index_name] == ["failure_kind", "end_date", "id"]
