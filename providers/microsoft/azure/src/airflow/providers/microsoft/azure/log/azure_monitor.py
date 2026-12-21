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

import hashlib
import io
import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import groupby, islice
from operator import itemgetter
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from uuid import UUID

from azure.core.exceptions import AzureError
from azure.identity import DefaultAzureCredential
from azure.monitor.ingestion import LogsIngestionClient
from azure.monitor.query import LogsQueryClient, LogsQueryPartialResult

from airflow.providers.common.compat.sdk import conf

if TYPE_CHECKING:
    from collections.abc import Iterator, MutableMapping

    from azure.monitor.query import LogsTableRow

    from airflow.sdk.types import RuntimeTaskInstanceProtocol

log = logging.getLogger(__name__)

# Even a line made entirely of four-byte characters must fit Azure's 64 KiB field limit.
_FRAGMENT_CHARS = 8192
_PAGE_SIZE = 256


@dataclass
class AzureMonitorRemoteLogIO:
    """Write closed log files to a DCR stream and read them from a Log Analytics workspace."""

    base_log_folder: Path
    workspace_id: str
    table: str
    ingestion_endpoint: str
    rule_id: str
    stream_name: str
    delete_local_copy: bool

    processors = ()

    def __post_init__(self):
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*_CL", self.table):
            raise ValueError("Expected an Azure Monitor custom table name ending in _CL")
        self.workspace_id = str(UUID(self.workspace_id))
        endpoint = urlsplit(self.ingestion_endpoint)
        if not (endpoint.scheme == "https" and endpoint.hostname) or (
            endpoint.username is not None or endpoint.query or endpoint.fragment or endpoint.path.strip("/")
        ):
            raise ValueError("ingestion_endpoint must be an HTTPS origin without credentials")
        if not self.rule_id or not self.stream_name:
            raise ValueError("Both the DCR immutable rule_id and stream_name are required")
        if not isinstance(self.delete_local_copy, bool):
            raise ValueError("delete_local_copy must be a boolean")

    @classmethod
    def from_config(cls) -> AzureMonitorRemoteLogIO:
        """Build the backend without authenticating or contacting either Azure service."""
        uri = urlsplit(conf.get_mandatory_value("logging", "remote_base_log_folder"))
        if uri.scheme != "azure-monitor" or uri.query or uri.fragment:
            raise ValueError("Expected azure-monitor://<workspace-id>/<table>_CL")
        options = conf.getjson("logging", "remote_task_handler_kwargs", fallback={})
        if not isinstance(options, dict):
            raise ValueError("logging/remote_task_handler_kwargs must be a JSON object")
        return cls(
            base_log_folder=Path(conf.get_mandatory_value("logging", "base_log_folder")).expanduser(),
            workspace_id=uri.netloc,
            table=uri.path.removeprefix("/"),
            ingestion_endpoint=options["ingestion_endpoint"],
            rule_id=options["rule_id"],
            stream_name=options["stream_name"],
            delete_local_copy=options.get(
                "delete_local_copy", conf.getboolean("logging", "delete_local_logs")
            ),
        )

    def upload(self, path: str | os.PathLike, ti: RuntimeTaskInstanceProtocol | None = None) -> None:
        """Upload one file; never delete a sibling attempt or a file that failed to upload."""
        base = self.base_log_folder.resolve()
        relative = Path(path)
        if relative.is_absolute():
            relative = relative.relative_to(self.base_log_folder.absolute())
        local = base / relative
        if local != local.resolve():
            raise ValueError(f"Expected a log path without symlinks or traversal: {relative}")
        with local.open("rb") as binary:
            original = os.fstat(binary.fileno())
            if not original.st_size:
                return
            digest = hashlib.file_digest(binary, "sha256").hexdigest()
            binary.seek(0)
            timestamp = datetime.now(UTC).isoformat()
            with (
                io.TextIOWrapper(binary, encoding="utf-8", newline="") as text,
                DefaultAzureCredential() as credential,
                LogsIngestionClient(self.ingestion_endpoint, credential) as client,
            ):
                fragments = iter(lambda: text.readline(_FRAGMENT_CHARS), "")
                records: Iterator[MutableMapping[str, str | int]] = (
                    {
                        "TimeGenerated": timestamp,
                        "LogPath": relative.as_posix(),
                        "FileHash": digest,
                        "Part": i,
                        "LogText": s,
                    }
                    for i, s in enumerate(fragments)
                )
                while batch := list(islice(records, _PAGE_SIZE)):
                    client.upload(rule_id=self.rule_id, stream_name=self.stream_name, logs=batch)

        if self.delete_local_copy:
            current = local.lstat()
            if (
                local != local.resolve()
                or not os.path.samestat(original, current)
                or current.st_size != original.st_size
                or current.st_mtime_ns != original.st_mtime_ns
            ):
                raise OSError(f"Log file changed during upload; retaining {local}")
            local.unlink()

    def _query_rows(self, client: LogsQueryClient, path_filter: str) -> Iterator[LogsTableRow]:
        after = ""
        while True:
            query = (
                f"{self.table}\n| where {path_filter}\n{after}"
                "| summarize FirstSeen=min(TimeGenerated), LogText=take_any(LogText) by LogPath, FileHash, Part\n"
                f"| order by LogPath asc, FileHash asc, Part asc\n| take {_PAGE_SIZE}\n"
                "| project LogPath, FileHash, Part, FirstSeen, LogText"
            )
            result = client.query_workspace(self.workspace_id, query, timespan=None)
            if isinstance(result, LogsQueryPartialResult):
                raise AzureError(f"Incomplete workspace query: {result.partial_error}")
            rows = result.tables[0].rows
            yield from rows
            if len(rows) < _PAGE_SIZE:
                return
            path, digest, part, _, _ = rows[-1]
            name, version = json.dumps(path, ensure_ascii=False), json.dumps(digest)
            after = (
                f"| where strcmp(LogPath, {name}) > 0 or (LogPath == {name} and "
                f"(strcmp(FileHash, {version}) > 0 or (FileHash == {version} and Part > {int(part)})))\n"
            )

    def read(
        self, relative_path: str, ti: RuntimeTaskInstanceProtocol | None
    ) -> tuple[list[str], list[str] | None]:
        """Read the rendered attempt path, not the current try number on the task instance."""
        name = json.dumps(relative_path, ensure_ascii=False)
        if relative_path.endswith("/"):
            path_filter = f"LogPath startswith_cs {name}"
        else:
            trigger = json.dumps(f"{relative_path}.trigger", ensure_ascii=False)
            path_filter = (
                f'LogPath == {name} or LogPath == {trigger} or LogPath startswith_cs strcat({trigger}, ".")'
            )
        source = f"azure-monitor://{self.workspace_id}/{self.table}/{relative_path}"
        sources = []
        logs = []
        try:
            with DefaultAzureCredential() as credential, LogsQueryClient(credential) as client:
                rows = self._query_rows(client, path_filter)
                for path, file_rows in groupby(rows, itemgetter(0)):
                    versions: list[tuple[datetime, str]] = []
                    for digest, parts in groupby(file_rows, itemgetter(1)):
                        first = next(parts)
                        text = first[4] + "".join(row[4] for row in parts)
                        if hashlib.sha256(text.encode()).hexdigest() != digest:
                            sources.append(f"Incomplete Azure Monitor upload for {path}")
                            continue
                        versions.append((first[3], text))
                    # A retained file can be uploaded again after an append. Keep the longer
                    # snapshot, but keep disjoint files from a task resumed on another worker.
                    streams: list[str] = []
                    for _, text in sorted(versions):
                        for i, previous in enumerate(streams):
                            if text.startswith(previous):
                                streams[i] = text
                                break
                            if previous.startswith(text):
                                break
                        else:
                            streams.append(text)
                    logs.extend(streams)
        except AzureError as e:
            log.exception("Could not read Azure Monitor task logs")
            return [f"Could not read {source}: {e}"], None
        if logs:
            sources.insert(0, source)
        return sources, logs or None
