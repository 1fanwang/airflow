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
"""Run with ``breeze run --backend postgres python dev/infra_retry_demo/run.py --postgres``."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import tempfile
import time
from collections import Counter, defaultdict
from contextlib import contextmanager, suppress
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen
from uuid import uuid4

from sqlalchemy import column, create_engine, func, select, table
from sqlalchemy.engine import URL, make_url

from airflow.configuration import conf
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInfraRetryGrant, TaskInstance

FIXTURE = Path(__file__).resolve().parent
DAGS = ("aip122_plain", "aip122_defaults")
PLAN = {
    "no_consent": [1],
    "ordinary_only": [1],
    "opt_in": [1],
    "unknown": [1],
    "late_loss": [4],
    "mapped": [1],
    "inherited": [1],
    "veto": [1],
    "exhausted": [1, 2, 3],
}


@contextmanager
def private_database(home, postgres):
    if not postgres:
        yield URL.create("sqlite", database=str(home / "metadata.db"))
        return
    configured = make_url(conf.get("database", "sql_alchemy_conn"))
    if configured.get_backend_name() != "postgresql":
        raise ValueError("--postgres requires Breeze's PostgreSQL backend")
    admin = create_engine(configured.set(database="postgres"), isolation_level="AUTOCOMMIT")
    db_name = f"aip122_demo_{uuid4().hex}"
    with admin.connect() as conn:
        conn.exec_driver_sql(f"CREATE DATABASE {db_name}")
        try:
            yield configured.set(database=db_name)
        finally:
            conn.exec_driver_sql(f"DROP DATABASE {db_name}")
    admin.dispose()


def wait_for(label, predicate, services, timeout=300):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for proc in services:
            if proc.poll() is not None:
                raise RuntimeError(f"{proc.args[1]} exited with {proc.returncode} while waiting for {label}")
        if predicate():
            return
        time.sleep(0.25)
    raise TimeoutError(label)


@contextmanager
def service(env, home, name, *args):
    with (home / f"{name}.log").open("wb") as stream:
        proc = subprocess.Popen(
            ["airflow", *args], env=env, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True
        )
        try:
            yield proc
        finally:
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=45)
            except subprocess.TimeoutExpired:
                with suppress(ProcessLookupError):
                    os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=15)


def read_events(home, kind):
    return [json.loads(p.read_text()) for p in sorted(home.glob(f"{kind}-*.json"))]


def emit(kind, row):
    print(kind, json.dumps(dict(row), default=str, sort_keys=True), flush=True)


def prove(engine, home, cap, cleared, services, metrics):
    ti, grant = TaskInstance.__table__, TaskInfraRetryGrant.__table__
    expected = {
        "no_consent": "F",
        "ordinary_only": "FS",
        "opt_in": "FS" if cap else "F",
        "unknown": "F",
        "late_loss": "FFFFS" if cap else "FFFF",
        "mapped": "FS" if cap else "F",
        "inherited": "FS" if cap else "F",
        "veto": "F",
        "exhausted": "FFF" if cleared else ("FF" if cap else "F"),
    }
    with engine.connect() as conn:
        attempts = (
            conn.execute(
                select(
                    ti.c.id,
                    ti.c.task_id,
                    ti.c.region_index,
                    ti.c.try_number,
                    ti.c.state,
                    ti.c.max_tries,
                    ti.c.working_set,
                ).order_by(ti.c.task_id, ti.c.region_index, ti.c.try_number)
            )
            .mappings()
            .all()
        )
        grants = (
            conn.execute(select(grant).order_by(grant.c.task_id, grant.c.region_index, grant.c.grant_number))
            .mappings()
            .all()
        )
    groups = defaultdict(list)
    callbacks = Counter()
    for row in attempts:
        groups[row.task_id, row.region_index].append(row)
        emit("ATTEMPT", row)
    if set(groups) != {
        (name, index) for name in expected for index in ((0, 1) if name == "mapped" else (-1,))
    }:
        raise AssertionError(f"Unexpected task coordinates: {groups.keys()}")
    for (name, _), rows in groups.items():
        states = ["failed" if letter == "F" else "success" for letter in expected[name]]
        if [(r.try_number, r.state) for r in rows] != list(enumerate(states, 1)):
            raise AssertionError((name, rows, states))
        max_tries = {"ordinary_only": 1, "late_loss": 3}.get(name, 0)
        for index, row in enumerate(rows):
            if cleared and name == "exhausted" and row.try_number == 3:
                max_tries = 2
            max_tries += int(any(g.attempt_id == row.id for g in grants))
            if (row.max_tries, bool(row.working_set)) != (max_tries, index == len(rows) - 1):
                raise AssertionError((name, row.try_number, row.max_tries, row.working_set))
            if row.state == "failed":
                retry = index != len(rows) - 1 and not (
                    cleared and name == "exhausted" and row.try_number == 2
                )
                callbacks["retry" if retry else "failure", str(row.id)] += 1
    starts = read_events(home, "start")
    if Counter(s["id"] for s in starts) != Counter(str(row.id) for row in attempts):
        raise AssertionError("Worker start UUIDs/counts differ from attempt rows")
    for start in starts:
        emit("WORKER_START", start)
    notices = read_events(home, "notice")
    if {n["id"] for n in notices} != {str(row.id) for row in attempts if row.try_number in PLAN[row.task_id]}:
        raise AssertionError("A planned worker loss was not observed by the executor")
    for notice in notices:
        emit("EXECUTOR_NOTICE", notice)
    expected_ids = {
        row.id
        for row in attempts
        if cap
        and row.task_id in {"opt_in", "late_loss", "mapped", "inherited", "exhausted"}
        and row.try_number == (4 if row.task_id == "late_loss" else 1)
    }
    for row in grants:
        emit("GRANT", row)
    if {(g.attempt_id, g.grant_number) for g in grants} != {(key, 1) for key in expected_ids}:
        raise AssertionError("Ledger does not match the confirmed, opted-in worker losses")

    def received_callbacks():
        return Counter((e["kind"], e["id"]) for kind in ("retry", "failure") for e in read_events(home, kind))

    wait_for(
        f"callback identities: expected {callbacks}",
        lambda: received_callbacks() == callbacks,
        services,
        timeout=90,
    )
    for kind in ("retry", "failure"):
        for event in read_events(home, kind):
            emit("CALLBACK", event)
    expected_metrics = Counter({"granted": len(expected_ids), "denied": (1 + int(cleared)) if cap else 0})
    counts = Counter()
    metrics.setblocking(False)
    with suppress(BlockingIOError):
        while True:
            for line in metrics.recv(65535).decode().splitlines():
                for decision in ("granted", "denied"):
                    if line.startswith(f"airflow.ti_infra_retry_{decision}:"):
                        print("UDP_METRIC", line, flush=True)
                        counts[decision] += int(line.split(":", 1)[1].split("|", 1)[0])
    return counts, expected_metrics


def run(cap, home, url, metrics, logs):
    (home / "dags").mkdir()
    shutil.copyfile(FIXTURE / "numbered_tries.py", home / "dags" / "numbered_tries.py")
    metrics.bind(("127.0.0.1", 0))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = {
        **os.environ,
        "AIRFLOW_HOME": str(home),
        "AIRFLOW_CONFIG": str(home / "airflow.cfg"),
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": url.render_as_string(hide_password=False),
        "AIRFLOW__CORE__UNIT_TEST_MODE": "False",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__CORE__DAGS_FOLDER": str(home / "dags"),
        "AIRFLOW__CORE__EXECUTOR": "aip122_worker.DemoExecutor",
        "AIRFLOW__CORE__PARALLELISM": "3",
        "AIRFLOW__CORE__MAX_INFRA_RETRIES": str(cap),
        "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": f"http://127.0.0.1:{port}/execution/",
        "AIRFLOW__API_AUTH__JWT_SECRET": secrets.token_hex(32),
        "AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES": "1",
        "AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL": "2",
        "AIRFLOW__SCHEDULER__SCHEDULER_HEARTBEAT_SEC": "1",
        "AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK": "False",
        "AIRFLOW__METRICS__STATSD_ON": "True",
        "AIRFLOW__METRICS__STATSD_HOST": "127.0.0.1",
        "AIRFLOW__METRICS__STATSD_PORT": str(metrics.getsockname()[1]),
        "AIRFLOW__METRICS__METRICS_ALLOW_LIST": "ti_infra_retry",
        "AIP122_DEMO_PLAN": json.dumps(PLAN),
        "PYTHONPATH": os.pathsep.join([str(FIXTURE), os.environ.get("PYTHONPATH", "")]),
    }
    for key in (
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_ASYNC",
        "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST",
        "AIRFLOW__METRICS__STATSD_SOCKET_PATH",
    ):
        env.pop(key, None)

    def cli(*args):
        subprocess.run(["airflow", *args], check=True, env=env, stdout=subprocess.DEVNULL, timeout=240)

    def ready():
        try:
            with urlopen(f"http://127.0.0.1:{port}/execution/docs", timeout=1) as response:
                return response.status == 200
        except (URLError, TimeoutError):
            return False

    def scalar(statement):
        with engine.connect() as conn:
            return conn.scalar(statement)

    engine = create_engine(url)
    try:
        cli("db", "migrate", "--use-migration-files")
        sa_version = table("alembic_version", column("version_num"))
        with engine.connect() as conn:
            revision = conn.scalars(select(sa_version.c.version_num)).one()
        print(f"RUN cap={cap} backend={engine.dialect.name} migration={revision}", flush=True)
        with (
            service(
                env,
                logs,
                "api",
                "api-server",
                "--apps",
                "execution",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--workers",
                "1",
            ) as api,
            service(env, logs, "processor", "dag-processor") as processor,
        ):
            wait_for(
                "execution API and both serialized Dags",
                lambda: (
                    ready()
                    and scalar(select(func.count()).select_from(DagModel).where(DagModel.dag_id.in_(DAGS)))
                    == 2
                ),
                [api, processor],
            )
            totals = Counter()
            for cleared in (False, True) if cap else (False,):
                if cleared:
                    cli("tasks", "clear", "aip122_defaults", "--task-regex", "^exhausted$", "--yes")
                with service(
                    env, logs, f"scheduler-{cleared}", "scheduler", "--skip-serve-logs"
                ) as scheduler:
                    services = [api, processor, scheduler]
                    if not cleared:
                        for dag_id in DAGS:
                            cli("dags", "trigger", dag_id, "--run-id", "demo")
                    wait_for(
                        "two terminal Dag runs",
                        lambda: (
                            scalar(
                                select(func.count())
                                .select_from(DagRun)
                                .where(
                                    DagRun.dag_id.in_(DAGS), DagRun.run_id == "demo", DagRun.state == "failed"
                                )
                            )
                            == 2
                        ),
                        services,
                    )
                    counts, expected = prove(engine, home, cap, cleared, services, metrics)
                    totals.update(counts)
                    if totals != expected:
                        raise AssertionError(f"Committed decisions {expected}; UDP counters {totals}")
                    print(f"PASS cap={cap} after_scheduler_restart_and_clear={cleared}", flush=True)
    finally:
        engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--postgres", action="store_true", help="Create and drop a private PostgreSQL database per cap"
    )
    parser.add_argument("--cap", type=int, choices=[0, 1], action="append", help="Default: run both caps")
    parser.add_argument(
        "--logs-dir", type=Path, help="Keep private service logs in a new subdirectory per cap"
    )
    args = parser.parse_args()
    for cap in args.cap or [0, 1]:
        with (
            tempfile.TemporaryDirectory(prefix="aip122-") as directory,
            socket.socket(type=socket.SOCK_DGRAM) as metrics,
        ):
            home = Path(directory)
            logs = home
            if args.logs_dir is not None:
                logs = args.logs_dir / f"cap-{cap}-{uuid4().hex[:8]}"
                logs.mkdir(mode=0o700, parents=True)
                print(f"Service logs: {logs}", flush=True)
            with private_database(home, args.postgres) as database_url:
                run(cap, home, database_url, metrics, logs)
