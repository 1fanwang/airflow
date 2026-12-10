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
"""Controlled backend notices for real LocalExecutor workers in this demo only."""

from __future__ import annotations

import json
import os
from pathlib import Path

import psutil

from airflow.executors.local_executor import LocalExecutor
from airflow.executors.workloads import ExecuteTask
from airflow.executors.workloads.types import TaskInstanceUuid
from airflow.utils.state import TaskInstanceState


class DemoExecutor(LocalExecutor):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.pending_interruptions = {}
        self.confirmed_interruptions = {}

    def _process_workloads(self, workload_list):
        plan = json.loads(os.environ["AIP122_DEMO_PLAN"])
        for workload in workload_list:
            if not isinstance(workload, ExecuteTask):
                continue
            ti = workload.ti
            if ti.dag_id in {"aip122_plain", "aip122_defaults"} and ti.try_number in plan.get(ti.task_id, []):
                if ti.queued_dttm is None:
                    raise ValueError("Missing scheduler dispatch timestamp")
                self.pending_interruptions[TaskInstanceUuid(ti.id)] = (ti.task_id, ti.queued_dttm)
        super()._process_workloads(workload_list)

    def sync(self):
        super().sync()
        home = Path(os.environ["AIRFLOW_HOME"])
        for pid, key in list(self._worker_tasks.items()):
            if key not in self.pending_interruptions:
                continue
            starts = list(home.glob(f"start-{key}-*.json"))
            if not starts:
                continue
            (started,) = starts
            child = psutil.Process(json.loads(started.read_text())["pid"])
            worker = self.workers[pid]
            if child.ppid() != worker.pid or psutil.Process(pid).ppid() != os.getpid():
                raise RuntimeError("Refusing to interrupt a process outside this executor's worker")
            task_id, queued = self.pending_interruptions.pop(key)
            self.confirmed_interruptions[key] = (task_id, queued)
            worker.kill()
            child.kill()

    def _finish_dispatch(self, key, state):
        super()._finish_dispatch(key, state)
        if (notice := self.confirmed_interruptions.pop(key, None)) is None:
            return
        if state != TaskInstanceState.FAILED:
            raise RuntimeError(f"Interrupted worker did not report failure: {key} {state}")
        task_id, queued = notice
        if task_id != "unknown":
            self.fail_for_worker_disruption(key, queued_dttm=queued, reason="ControlledBackendInterruption")
        Path(os.environ["AIRFLOW_HOME"], f"notice-{key}.json").write_text(
            json.dumps(
                {"id": str(key), "queued_dttm": queued.isoformat(), "controlled": task_id != "unknown"}
            )
        )
