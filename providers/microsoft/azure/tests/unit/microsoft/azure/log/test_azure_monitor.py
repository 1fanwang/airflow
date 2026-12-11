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

import gzip
import hashlib
import json
from contextlib import nullcontext
from functools import partial
from unittest import mock

import pytest
from azure.core.credentials import AccessToken, TokenCredential
from azure.core.exceptions import HttpResponseError
from azure.identity import DefaultAzureCredential
from azure.monitor.query import LogsQueryClient

from airflow.providers.microsoft.azure.log import azure_monitor
from airflow.providers.microsoft.azure.log.azure_monitor import AzureMonitorRemoteLogIO

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

WORKSPACE = "00000000-0000-4000-8000-000000000001"
BASE = f"azure-monitor://{WORKSPACE}/TaskLogs_CL"
OPTIONS = {
    "ingestion_endpoint": "https://ingest.example.invalid",
    "rule_id": "dcr-example",
    "stream_name": "Custom-TaskLogs",
}
INGEST_URL = "https://ingest.example.invalid/dataCollectionRules/dcr-example/streams/Custom-TaskLogs"
QUERY_URL = f"https://query.example.invalid/v1/workspaces/{WORKSPACE}/query"


@pytest.fixture
def backend(tmp_path, monkeypatch, requests_mock):
    credential = mock.create_autospec(TokenCredential, instance=True)
    credential.get_token.return_value = AccessToken("synthetic-token", 4102444800)
    monkeypatch.setattr(
        azure_monitor,
        "DefaultAzureCredential",
        mock.create_autospec(DefaultAzureCredential, return_value=nullcontext(credential)),
    )
    monkeypatch.setattr(
        azure_monitor, "LogsQueryClient", partial(LogsQueryClient, endpoint="https://query.example.invalid")
    )
    with conf_vars(
        {
            ("logging", "base_log_folder"): str(tmp_path),
            ("logging", "remote_base_log_folder"): BASE,
            ("logging", "remote_task_handler_kwargs"): json.dumps(OPTIONS),
            ("logging", "delete_local_logs"): "True",
        }
    ):
        return AzureMonitorRemoteLogIO.from_config()


def _query_result(rows):
    columns = [
        {"name": name, "type": t}
        for name, t in [
            ("LogPath", "string"),
            ("FileHash", "string"),
            ("Part", "long"),
            ("FirstSeen", "datetime"),
            ("LogText", "string"),
        ]
    ]
    return {"tables": [{"name": "PrimaryResult", "columns": columns, "rows": rows}]}


def test_provider_registers_workspace_scheme_for_readers_and_writers():
    from airflow.providers_manager import ProvidersManager

    runtime = pytest.importorskip("airflow.sdk.providers_manager_runtime")
    for manager in (ProvidersManager(), runtime.ProvidersManagerTaskRuntime()):
        if not hasattr(manager, "remote_logging_handler_by_scheme"):
            pytest.skip("This Airflow version requires an explicit logging configuration")
        info = manager.remote_logging_handler_by_scheme("azure-monitor")
        assert info is not None
        assert info.classpath == f"{AzureMonitorRemoteLogIO.__module__}.{AzureMonitorRemoteLogIO.__name__}"


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="RemoteLogIO requires Airflow 3")
def test_ui_reads_requested_attempt_after_local_removal(
    backend, requests_mock, create_task_instance, create_log_template, monkeypatch
):
    from airflow import logging_config
    from airflow.utils.log.log_reader import TaskLogReader

    create_log_template(
        "{{ ti.dag_id }}/{{ ti.run_id }}/{{ ti.task_id }}/{{ ti.map_index }}/{{ try_number }}.log"
    )
    ti = create_task_instance(dag_id="synthetic", task_id="example", state="success")
    ti.try_number = 10
    prefix = f"{ti.dag_id}/{ti.run_id}/{ti.task_id}/{ti.map_index}"
    ingestion = requests_mock.post(INGEST_URL, status_code=204)
    for attempt, events in [(1, ["first", "second"]), (10, ["other attempt"])]:
        path = backend.base_log_folder / prefix / f"{attempt}.log"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(json.dumps({"event": event}) + "\n" for event in events))
        backend.upload(path)
        assert not path.exists()

    records = [r for req in ingestion.request_history for r in json.loads(gzip.decompress(req.body))]
    assert {r["LogPath"] for r in records} == {f"{prefix}/1.log", f"{prefix}/10.log"}

    def query(request, context):
        kql = request.json()["query"]
        path = f"{prefix}/1.log"
        assert kql.splitlines()[:2] == [
            "TaskLogs_CL",
            f'| where LogPath == "{path}" or LogPath == "{path}.trigger" or LogPath startswith_cs strcat("{path}.trigger", ".")',
        ]
        assert "| order by LogPath asc, FileHash asc, Part asc" in kql
        rows = [
            [r["LogPath"], r["FileHash"], r["Part"], r["TimeGenerated"], r["LogText"]]
            for r in reversed(records)
            if r["LogPath"] == path
        ]
        return _query_result(sorted(rows, key=lambda row: row[2]))

    requests_mock.post(QUERY_URL, json=query)
    monkeypatch.setattr(
        logging_config,
        "get_remote_task_log",
        mock.create_autospec(logging_config.get_remote_task_log, return_value=backend),
    )
    stream, metadata = TaskLogReader().read_log_chunks(ti, 1, {})
    assert [entry.event for entry in stream] == [
        "::group::Log message source details",
        f"{BASE}/{prefix}/1.log",
        "::endgroup::",
        "first",
        "second",
    ]
    assert metadata["end_of_log"]


def test_failed_batch_keeps_local_file_and_retry_preserves_unicode(
    backend, tmp_path, requests_mock, monkeypatch
):
    monkeypatch.setattr(azure_monitor, "_PAGE_SIZE", 2)
    text = "sample\n" + "\N{SLIGHTLY SMILING FACE}" * 17000 + "\r\nend"
    local = tmp_path / "attempt.log"
    sibling = tmp_path / "other.log"
    local.write_bytes(text.encode())
    sibling.write_text("another attempt")
    upload = requests_mock.post(INGEST_URL, [{"status_code": 204}, {"status_code": 403}])
    with pytest.raises(HttpResponseError):
        backend.upload(local.name)
    assert local.read_bytes() == text.encode()
    accepted = json.loads(gzip.decompress(upload.request_history[0].body))

    upload = requests_mock.post(INGEST_URL, status_code=204)
    backend.upload(local)
    assert not local.exists()
    assert sibling.read_text() == "another attempt"
    records = [r for req in upload.request_history for r in json.loads(gzip.decompress(req.body))]
    assert [(r["FileHash"], r["Part"]) for r in records[:2]] == [(r["FileHash"], r["Part"]) for r in accepted]
    assert all(len(r["LogText"].encode()) < 65536 for r in records)

    rows = [[r["LogPath"], r["FileHash"], r["Part"], r["TimeGenerated"], r["LogText"]] for r in records]
    query = requests_mock.post(
        QUERY_URL, [{"json": _query_result(rows[i : i + 2])} for i in range(0, len(rows), 2)]
    )
    assert backend.read(local.name, None) == ([f"{BASE}/{local.name}"], [text])
    for i, request in enumerate(query.request_history[1:], 1):
        assert f'FileHash == "{records[0]["FileHash"]}" and Part > {2 * i - 1}' in request.json()["query"]


def test_directory_read_ignores_incomplete_and_superseded_snapshots(backend, requests_mock):
    name = 'watch/"sample"/'
    path = name + "trigger.log"

    def row(data, minute, stored=None):
        return [
            path,
            hashlib.sha256(data.encode()).hexdigest(),
            0,
            f"2026-01-01T00:{minute:02}:00Z",
            stored or data,
        ]

    rows = sorted(
        [row("first\n", 0), row("resumed\n", 1), row("first\nnext\n", 2), row("partial file", 3, "partial")]
    )
    query = requests_mock.post(QUERY_URL, json=_query_result(rows))
    assert backend.read(name, None) == (
        [f"{BASE}/{name}", f"Incomplete Azure Monitor upload for {path}"],
        ["first\nnext\n", "resumed\n"],
    )
    assert f"| where LogPath startswith_cs {json.dumps(name)}\n" in query.last_request.json()["query"]


def test_empty_and_partial_query_are_not_reported_as_remote_logs(backend, requests_mock):
    requests_mock.post(QUERY_URL, json=_query_result([]))
    assert backend.read("empty.log", None) == ([], None)
    requests_mock.post(
        QUERY_URL, json={**_query_result([]), "error": {"code": "PartialError", "message": "synthetic limit"}}
    )
    sources, logs = backend.read("empty.log", None)
    assert logs is None
    assert "Incomplete workspace query" in sources[0]


def test_does_not_remove_replacement_file(backend, requests_mock, tmp_path):
    local = tmp_path / "attempt.log"
    local.write_text("finished")

    def replace_before_ack(request, context):
        replacement = tmp_path / "replacement"
        replacement.write_text("new logs")
        replacement.replace(local)
        return ""

    requests_mock.post(INGEST_URL, text=replace_before_ack, status_code=204)
    with pytest.raises(OSError, match="changed during upload"):
        backend.upload(local)
    assert local.read_text() == "new logs"


@pytest.mark.parametrize("target", ["outside.log", "logs/sibling.log"])
def test_does_not_follow_log_links(backend, tmp_path, requests_mock, target):
    backend.base_log_folder = tmp_path / "logs"
    backend.base_log_folder.mkdir()
    other = tmp_path / target
    other.write_text("another log")
    (backend.base_log_folder / "link").symlink_to(other)
    with pytest.raises(ValueError, match="without symlinks or traversal"):
        backend.upload("link")
    with pytest.raises(ValueError, match="without symlinks or traversal"):
        backend.upload(f"../{target}")
    assert other.read_text() == "another log"
    assert not requests_mock.called


def test_empty_and_retained_local_log(backend, tmp_path, requests_mock):
    backend.delete_local_copy = False
    local = tmp_path / "log"
    local.touch()
    backend.upload("log")
    assert not requests_mock.called
    local.write_text("keep me")
    requests_mock.post(INGEST_URL, status_code=204)
    backend.upload("log")
    assert local.read_text() == "keep me"


@pytest.mark.parametrize(
    ("uri", "kwargs", "error"),
    [
        (BASE + "/extra", OPTIONS, "custom table"),
        (BASE + "?option=1", OPTIONS, "Expected azure-monitor"),
        (BASE.replace(WORKSPACE, "not-an-id"), OPTIONS, "UUID"),
        (BASE, [], "JSON object"),
        (BASE, {**OPTIONS, "ingestion_endpoint": "http://example.invalid"}, "HTTPS"),
        (BASE, {**OPTIONS, "rule_id": ""}, "rule_id"),
        (BASE, {**OPTIONS, "delete_local_copy": "false"}, "boolean"),
    ],
)
def test_rejects_invalid_configuration(uri, kwargs, error):
    with conf_vars(
        {
            ("logging", "remote_base_log_folder"): uri,
            ("logging", "remote_task_handler_kwargs"): json.dumps(kwargs),
        }
    ):
        with pytest.raises(ValueError, match=error):
            AzureMonitorRemoteLogIO.from_config()
