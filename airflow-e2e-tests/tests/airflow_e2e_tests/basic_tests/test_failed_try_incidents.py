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
"""Recover a mapped task and find its failed attempts through two authenticated public API sessions."""

from __future__ import annotations

import json
import secrets
from contextlib import ExitStack
from datetime import datetime, timedelta
from uuid import uuid4

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

VISIBLE = "e2e_failed_try_visible"
HIDDEN = "e2e_failed_try_hidden"
LIST = "dags/~/dagRuns/~/taskInstances"


def test_failed_try_incidents(compose_instance):
    admin = AirflowClient()
    run_id = f"manual__incident_{uuid4().hex}"
    for dag_id in (VISIBLE, HIDDEN):
        admin.trigger_dag(dag_id, json={"dag_run_id": run_id, "logical_date": None})
    for dag_id in (VISIBLE, HIDDEN):
        assert admin.wait_for_dag_run(dag_id, run_id) == "success"

    def cli(*args):
        _, stderr, code = compose_instance.exec_in_container(
            command=["airflow", *args], service_name="airflow-apiserver"
        )
        assert code == 0, stderr

    name = f"incident_{uuid4().hex[:12]}"
    with ExitStack() as cleanup:
        cli("sync-perm", "--include-dags")
        cli("roles", "create", name)
        cleanup.callback(cli, "roles", "delete", name)
        cli(
            "roles", "add-perms", name, "-a", "can_read", "-r", f"DAG:{VISIBLE}", "DAG Runs", "Task Instances"
        )
        password = secrets.token_urlsafe(24)
        cli(
            "users",
            "create",
            "-u",
            name,
            "-f",
            "Test",
            "-l",
            "Reader",
            "-e",
            f"{name}@example.invalid",
            "-r",
            name,
            "-p",
            password,
        )
        cleanup.callback(cli, "users", "delete", "-u", name)
        reader = AirflowClient(username=name, password=password)
        end = max(
            datetime.fromisoformat(admin.get_dag_run(dag_id, run_id)["end_date"])
            for dag_id in (VISIBLE, HIDDEN)
        ) + timedelta(microseconds=1)
        params = {
            "failed_try_kind": "infra",
            "end_date_gte": (end - timedelta(days=1)).isoformat(),
            "end_date_lt": end.isoformat(),
            "run_id_prefix_pattern": run_id,
        }
        all_rows = admin._make_request("GET", LIST, params=params)
        assert all_rows["total_entries"] == 4
        assert {row["dag_id"] for row in all_rows["task_instances"]} == {VISIBLE, HIDDEN}
        incidents = reader._make_request("GET", LIST, params=params)
        failed = incidents["task_instances"]
        assert incidents["total_entries"] == len(failed) == 2
        assert {row["dag_id"] for row in failed} == {VISIBLE}
        assert {row["map_index"] for row in failed} == {0, 1}
        assert all(
            (row["state"], row["try_number"], row["failure_kind"]) == ("failed", 1, "infra") for row in failed
        )
        keys = [(datetime.fromisoformat(row["end_date"]), row["id"]) for row in failed]
        assert keys == sorted(keys, reverse=True)

        page = reader._make_request("GET", LIST, params={**params, "cursor": "", "limit": 1})
        assert page["total_entries"] == 2
        assert page["next_cursor"]
        assert [row["id"] for row in page["task_instances"]] == [keys[0][1]]
        for paging in ({"offset": 1}, {"cursor": page["next_cursor"]}):
            page = reader._make_request("GET", LIST, params={**params, **paging, "limit": 1})
            assert page["total_entries"] == 2
            assert page["next_cursor"] is None
            assert [row["id"] for row in page["task_instances"]] == [keys[1][1]]
        earliest = keys[-1][0]
        at_lower = reader._make_request("GET", LIST, params={**params, "end_date_gte": earliest.isoformat()})
        at_upper = reader._make_request("GET", LIST, params={**params, "end_date_lt": earliest.isoformat()})
        assert at_lower["total_entries"] == 2
        assert at_upper["total_entries"] == 0
        assert not at_upper["task_instances"]

        workers = []
        current = admin.get_task_instances(VISIBLE, run_id)["task_instances"]
        assert {row["map_index"] for row in current} == {0, 1, 2}
        for row in sorted(current, key=lambda row: row["map_index"]):
            slot = row["map_index"]
            assert (row["state"], row["failure_kind"], row["state_reason"]) == ("success", None, None)
            report = admin.get_xcom_value(VISIBLE, "inspect_attempt", run_id, "return_value", map_index=slot)[
                "value"
            ]
            assert (report["id"], report["try_number"]) == (row["id"], 2 if slot < 2 else 1)
            if slot < 2:
                predecessor = next(attempt for attempt in failed if attempt["map_index"] == slot)
                assert predecessor["state_reason"] == f"slot {slot}: ***"
                assert report["previous_failed_try"] == {
                    key: predecessor[key] for key in ("id", "try_number", "failure_kind", "state_reason")
                }
            else:
                assert report["previous_failed_try"] is None
            workers.append(report)

        print(
            json.dumps(
                {
                    "signal": "controlled operator report",
                    "run_id": run_id,
                    "admin_matches": all_rows["total_entries"],
                    "reader_matches": incidents["total_entries"],
                    "at_inclusive_start": at_lower["total_entries"],
                    "at_exclusive_end": at_upper["total_entries"],
                    "failed_tries": [
                        {
                            key: row[key]
                            for key in (
                                "id",
                                "try_number",
                                "end_date",
                                "map_index",
                                "state",
                                "failure_kind",
                                "state_reason",
                            )
                        }
                        for row in failed
                    ],
                    "worker_reports": workers,
                },
                indent=2,
            )
        )
