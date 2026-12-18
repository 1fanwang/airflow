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

from datetime import timedelta

import pytest

from airflow.models.taskinstance import TaskInstance
from airflow.sdk import task
from airflow.utils.state import State

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.db import clear_db_runs

pytestmark = pytest.mark.db_test

RUN_PATCH_BODY = {
    "state": "running",
    "hostname": "h",
    "unixname": "u",
    "pid": 1,
    "start_date": "2024-09-30T12:00:00Z",
}


@pytest.fixture
def old_ver_client(client):
    """Execution API version immediately before ``execution_timeout`` was added."""
    client.headers["Airflow-API-Version"] = "2026-10-30"
    return client


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_execution_timeout_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    context = response.json()["components"]["schemas"]["TIRunContext"]["properties"]
    assert ("execution_timeout" in context) == (version == "2027-02-28")


@pytest.mark.parametrize("version", ["2026-10-30", "2026-12-01", "2027-02-28"])
def test_previous_failed_try_on_wire_by_version(client, create_task_instance, session, version):
    previous = create_task_instance(state=State.FAILED, session=session)
    previous.try_number = 1
    current = previous.prepare_db_for_next_try(session)
    current.state = State.QUEUED
    session.commit()
    schema = client.get(f"/execution/openapi.json?version={version}").json()
    fields = schema["components"]["schemas"]["TIRunContext"]["properties"]
    with assert_queries_count(8 if version == "2027-02-28" else 7):
        response = client.patch(
            f"/execution/task-instances/{current.id}/run",
            json=RUN_PATCH_BODY,
            headers={"Airflow-API-Version": version},
        )
    assert response.status_code == 200, response.text
    if version == "2027-02-28":
        assert "previous_failed_try" in fields
        assert response.json()["previous_failed_try"] == {
            "id": str(previous.id),
            "try_number": 1,
            "failure_kind": None,
            "state_reason": None,
        }
    else:
        assert "previous_failed_try" not in fields
        assert "previous_failed_try" not in response.json()


@pytest.mark.parametrize("version", ["2026-10-30", "2026-12-01", "2027-02-28"])
@pytest.mark.parametrize("payload", ["TITerminalStatePayload", "TIRetryStatePayload"])
def test_failure_kind_schema_by_version(client, version, payload):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    fields = response.json()["components"]["schemas"][payload]["properties"]
    assert ("failure_kind" in fields) == (version == "2027-02-28")


@pytest.mark.parametrize("state", [State.FAILED, State.UP_FOR_RETRY])
def test_old_worker_outcome_stays_unclassified(old_ver_client, create_task_instance, session, state):
    ti = create_task_instance(task_id="old_worker_failure", state=State.RUNNING)
    attempt_id = ti.id
    session.commit()

    response = old_ver_client.patch(
        f"/execution/task-instances/{attempt_id}/state",
        json={"state": state, "end_date": "2024-09-30T12:01:00Z"},
    )

    assert response.status_code == 204
    session.expire_all()
    assert session.get(TaskInstance, attempt_id).failure_kind is None


class TestExecutionTimeoutBackwardCompat:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.fixture
    def stub_ti(self, dag_maker):
        with dag_maker("test_execution_timeout_compat_dag", serialized=True):

            @task.stub(execution_timeout=timedelta(seconds=90))
            def sleeper(): ...

            sleeper()

        (ti,) = dag_maker.create_dagrun().get_task_instances()
        ti.set_state(State.QUEUED)
        dag_maker.session.flush()
        return ti

    def test_old_version_strips_execution_timeout(self, old_ver_client, stub_ti):
        response = old_ver_client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert "execution_timeout" not in response.json()

    def test_head_version_includes_execution_timeout(self, client, stub_ti):
        response = client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert response.json()["execution_timeout"] == 90.0
