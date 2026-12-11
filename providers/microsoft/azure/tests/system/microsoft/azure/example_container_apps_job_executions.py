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
"""Verify worker and deferred XComs against two executions of an existing disposable job."""

from __future__ import annotations

import logging
import os
from datetime import datetime

import pytest

from airflow.providers.common.compat.sdk import DAG, Param, get_current_context, task
from airflow.providers.microsoft.azure.hooks.container_apps import AzureContainerAppsJobHook
from airflow.providers.microsoft.azure.operators.container_apps import AzureContainerAppsJobOperator

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_AZURE_CONTAINER_APPS_JOB_TEST") != "1",
    reason="Set RUN_AZURE_CONTAINER_APPS_JOB_TEST=1 to start real Azure job executions.",
)

CONN_ID = "azure_aca_proof"
TARGET_FIELDS = ("subscription_id", "resource_group", "job_name", "container_name")

with DAG(
    dag_id="example_container_apps_job_executions",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    params={field: Param(type="string", minLength=1) for field in TARGET_FIELDS},
    tags=["example"],
) as dag:
    worker, deferred = (
        AzureContainerAppsJobOperator(
            task_id=mode,
            azure_conn_id=CONN_ID,
            subscription_id="{{ params.subscription_id }}",
            resource_group="{{ params.resource_group }}",
            job_name="{{ params.job_name }}",
            container_name="{{ params.container_name }}",
            env_vars={"AIRFLOW_PROOF": "{{ run_id }}:{{ task.task_id }}"},
            deferrable=mode == "deferred",
            poll_interval_seconds=5,
            timeout_seconds=180,
        )
        for mode in ("worker", "deferred")
    )

    @task
    def verify_executions(worker_name: str, deferred_name: str) -> None:
        context = get_current_context()
        target = context["params"]
        assert worker_name != deferred_name
        hook = AzureContainerAppsJobHook(CONN_ID, target["subscription_id"])
        with hook.get_client() as client:
            for mode, name in (("worker", worker_name), ("deferred", deferred_name)):
                assert name
                execution = client.job_execution(target["resource_group"], target["job_name"], name)
                assert execution.name == name
                assert execution.status == "Succeeded"
                assert execution.template is not None
                markers = [
                    var.value
                    for container in execution.template.containers or ()
                    if container.name == target["container_name"]
                    for var in container.env or ()
                    if var.name == "AIRFLOW_PROOF"
                ]
                assert markers == [f"{context['run_id']}:{mode}"]
                logging.getLogger(__name__).info("Verified %s execution %s: %s", mode, name, execution.status)

    worker >> deferred
    verify_executions(worker.output, deferred.output)

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag, run_conf={key: os.environ.get(f"ACA_{key.upper()}") for key in TARGET_FIELDS})
