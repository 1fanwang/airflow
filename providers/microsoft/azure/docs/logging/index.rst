 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _write-logs-azure:

Writing logs to Azure Blob Storage
----------------------------------

Airflow can be configured to read and write task logs in Azure Blob Storage. It uses an existing
Airflow connection to read or write logs. If you don't have a connection properly setup,
this process will fail.

Follow the steps below to enable Azure Blob Storage logging:

To enable this feature, ``airflow.cfg`` must be configured as in this
example:

.. code-block:: ini

    [logging]
    # Airflow can store logs remotely in AWS S3, Azure Blob Storage, Google Cloud Storage or Elastic Search.
    # Users must supply an Airflow connection id that provides access to the storage
    # location. If remote_logging is set to true, see UPDATING.md for additional
    # configuration requirements.
    remote_logging = True
    remote_base_log_folder = wasb://path/to/logs

    [azure_remote_logging]
    remote_wasb_log_container = my-container

.. note::
    If you are using environment variables, the equivalent configuration is:

    .. code-block:: bash

        export AIRFLOW__LOGGING__REMOTE_LOGGING=True
        export AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID=<your_wasb_connection_id>
        export AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER=wasb://path/to/logs
        export AIRFLOW__AZURE_REMOTE_LOGGING__REMOTE_WASB_LOG_CONTAINER=<your_container_name>

    The ``remote_base_log_folder`` must be prefixed with ``wasb://`` for Airflow to use the correct log handler. An incorrect format can cause a misleading ``ResourceNotFoundError``, even if the container exists.

Setup Steps:
''''''''''''''

#. Install the provider package with ``pip install apache-airflow-providers-microsoft-azure``.
#. Ensure :ref:`connection <howto/connection:wasb>` is already setup with read and write access to Azure Blob Storage in the ``remote_wasb_log_container`` container and path ``remote_base_log_folder``. The connection should be configured with appropriate authentication credentials (such as account key, shared access key, or managed identity). For account key authentication, you can add ``account_key`` to the connection's extra fields as a JSON dictionary: ``{"account_key": "your_account_key"}``.
#. Setup the above configuration values. Please note that the container should already exist.
#. Restart the Airflow webserver and scheduler, and trigger (or wait for) a new task execution.
#. Verify that logs are showing up for newly executed tasks in the container at the specified base path you have defined.
#. Verify that the Azure Blob Storage viewer is working in the UI. Pull up a newly executed task, and verify that you see something like:

.. code-block:: none

    *** Found remote logs:
    ***   * https://my-account.blob.core.windows.net/my-container/path/to/logs/dag_id=tutorial_dag/run_id=manual.../task_id=load/attempt=1.log
    [2023-07-23, 03:52:47] {taskinstance.py:1144} INFO - Dependencies all met...

**Note** that the path to the remote log file is listed in the second line.

.. _write-logs-azure-monitor:

Reading and writing task logs in Azure Monitor
----------------------------------------------

On installations with the remote task log IO interface (including Airflow 3.4), Airflow can upload
completed task logs to an Azure Monitor Logs workspace and read them back in the UI. This uses
Microsoft Entra authentication, not a workspace shared key. The provider does not create Azure
resources or send live events as the task runs.

Prepare the workspace
'''''''''''''''''''''

#. Create an Analytics-plan custom table, for example ``TaskLogs_CL``, in a Log Analytics workspace.
   Use a separate table for each Airflow deployment so identical task log paths cannot collide.
#. Create a direct-ingestion Data Collection Rule (DCR) targeting that table. Declare these columns
   in both the DCR input stream and the table; use the ``source`` transformation without filtering
   or rewriting any fields:

   =============  ========  ==============================================================
   Column         Type      Contents
   =============  ========  ==============================================================
   TimeGenerated  datetime  UTC upload time
   LogPath        string    Airflow's rendered relative log path, including the attempt
   FileHash       string    SHA-256 of the file, used to identify retries and partial uploads
   Part           long      Zero-based fragment number within that file
   LogText        string    UTF-8 log text, including original line endings
   =============  ========  ==============================================================

   Record the workspace **ID** (a GUID, not the resource ID), table name, DCR **immutable ID**,
   input **stream name**, and the HTTPS **logs ingestion endpoint**. Use the DCR endpoint or the
   data collection endpoint (DCE) required for Private Link. See Microsoft's
   `Logs Ingestion API setup <https://learn.microsoft.com/azure/azure-monitor/logs/logs-ingestion-api-overview>`_.
#. Assign **Monitoring Metrics Publisher** on the DCR to the identity that uploads logs (workers
   and, if used, triggerers). For the API server's identity, assign **Log Analytics Data Reader**
   on the workspace with a `granular RBAC condition <https://learn.microsoft.com/azure/azure-monitor/logs/granular-rbac-log-analytics>`_
   restricting reads to the log table. The writer does not need workspace query permission, and
   the reader does not need DCR write permission. Neither identity needs resource creation rights.

Configure Airflow
'''''''''''''''''

Install this Azure provider on the API server and every component that uploads logs. Configure a
managed identity or workload identity for each using Azure Identity's ``DefaultAzureCredential``.
This backend targets the Azure public cloud and does not use ``remote_log_conn_id``.

.. code-block:: ini

    [logging]
    remote_logging = True
    remote_base_log_folder = azure-monitor://00000000-0000-4000-8000-000000000001/TaskLogs_CL
    remote_task_handler_kwargs = {"ingestion_endpoint":"https://<logs-ingestion-host>","rule_id":"<DCR-immutable-ID>","stream_name":"Custom-TaskLogs"}
    logging_config_class = log_config.LOGGING_CONFIG
    delete_local_logs = False

On Airflow versions whose default logging configuration rejects new URI schemes, supply
``log_config.py`` on the Python path of all components. If you already maintain a complete logging
dictionary, keep it and add the two lines below. Otherwise, capture your installation's stock
dictionary **before enabling remote logging**. For example, run this once in your deployment's
Airflow environment, in the configuration directory:

.. code-block:: bash

    AIRFLOW__LOGGING__REMOTE_LOGGING=False AIRFLOW__LOGGING__LOGGING_CONFIG_CLASS='' python - <<'PY'
    from pathlib import Path
    from pprint import pformat
    from airflow.config_templates.airflow_local_settings import DEFAULT_LOGGING_CONFIG

    with Path("log_config.py").open("x") as f:
        print("LOGGING_CONFIG =", pformat(DEFAULT_LOGGING_CONFIG, sort_dicts=False), file=f)
    PY

Then add this to the generated module:

.. code-block:: python

    from airflow.providers.microsoft.azure.log.azure_monitor import AzureMonitorRemoteLogIO

    REMOTE_TASK_LOG = AzureMonitorRemoteLogIO.from_config()

This preserves the installed task handler, formatters and secret filters. Do not import the stock
dictionary *at startup* on these versions: the import itself rejects the URI. Regenerate the
dictionary when upgrading Airflow or changing the logging settings captured in it. Airflow versions
that accept provider-registered URI schemes can select ``azure-monitor://`` directly without
``logging_config_class``.

Restart the components and run a task. Once Azure has indexed the upload, select the attempt in
the task's **Logs** tab. Its source starts with ``azure-monitor://``. An ingestion acknowledgement
does not mean the rows are queryable yet. Set ``delete_local_logs = True`` only if this delay is
acceptable: the worker then removes just the uploaded file after all batches succeed. A failed
upload leaves the local file intact. The workspace table's retention policy governs how far back
the UI can read after local files are removed.
