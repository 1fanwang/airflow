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
# /// script
# requires-python = ">=3.11"
# ///
from __future__ import annotations

import json
import os
import threading
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pendulum

from airflow.sdk import DAG, get_current_context, task


def record(kind, ti):
    data = {
        "kind": kind,
        "id": str(ti.id),
        "task_id": ti.task_id,
        "try_number": ti.try_number,
        "map_index": ti.map_index,
        "pid": os.getpid(),
    }
    path = Path(os.environ["AIRFLOW_HOME"], f"{kind}-{ti.id}-{uuid4().hex}.json")
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data))
    tmp.replace(path)


def on_failure(context):
    record("failure", context["ti"])


def on_retry(context):
    record("retry", context["ti"])


@task(on_failure_callback=on_failure, on_retry_callback=on_retry)
def work(slot: int = -1):
    ti = get_current_context()["ti"]
    record("start", ti)
    if ti.try_number in json.loads(os.environ["AIP122_DEMO_PLAN"]).get(ti.task_id, []):
        threading.Event().wait(180)
        raise TimeoutError("The demo executor did not interrupt this worker")
    if ti.task_id == "late_loss" and ti.try_number <= 3:
        raise ValueError("Ordinary application failure")
    return slot


defaults = {"retries": 0, "retry_delay": timedelta(seconds=1)}
with DAG(
    "aip122_plain",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    is_paused_upon_creation=False,
    default_args=defaults,
):
    work.override(task_id="no_consent")()
    work.override(task_id="ordinary_only", retries=1)()
    work.override(task_id="opt_in", allow_infra_retries=True)()
    work.override(task_id="unknown", allow_infra_retries=True)()
    work.override(task_id="late_loss", retries=3, allow_infra_retries=True)()
    work.override(task_id="mapped", allow_infra_retries=True).expand(slot=[0, 1])

with DAG(
    "aip122_defaults",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    is_paused_upon_creation=False,
    default_args={**defaults, "allow_infra_retries": True},
):
    work.override(task_id="inherited")()
    work.override(task_id="veto", allow_infra_retries=False)()
    work.override(task_id="exhausted")()
