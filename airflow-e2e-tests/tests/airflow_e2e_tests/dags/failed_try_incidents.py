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

from airflow.sdk import DAG, get_current_context, task
from airflow.sdk.exceptions import AirflowException, TaskFailureKind
from airflow.sdk.log import mask_secret


class ControlledInterruption(AirflowException):
    """A controlled operator report, not a real infrastructure disruption."""

    failure_kind = TaskFailureKind.INFRA


@task(retries=1, retry_delay=timedelta(seconds=1), multiple_outputs=False)
def inspect_attempt(slot: int):
    ti = get_current_context()["ti"]
    previous = ti.previous_failed_try
    if ti.try_number == 1 and previous is not None:
        raise ValueError("A first attempt received a predecessor")
    if slot < 2 and ti.try_number == 1:
        mask_secret("mask-this-demo-value")
        interruption = ControlledInterruption("controlled interruption")
        interruption.failure_reason = f"slot {slot}: mask-this-demo-value"
        raise interruption
    return {
        "id": str(ti.id),
        "try_number": ti.try_number,
        "previous_failed_try": (
            {
                "id": str(previous.id),
                "try_number": previous.try_number,
                "failure_kind": previous.failure_kind.value if previous.failure_kind is not None else None,
                "state_reason": previous.state_reason,
            }
            if previous is not None
            else None
        ),
    }


for dag_id in ("e2e_failed_try_visible", "e2e_failed_try_hidden"):
    with DAG(dag_id=dag_id, schedule=None):
        inspect_attempt.expand(slot=[0, 1, 2])
