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



.. _howto/connection:azure:


Microsoft Azure Connection
==========================

The Microsoft Azure connection type enables the Azure Integrations.

Authenticating to Azure
-----------------------

There are five ways to connect to Azure using Airflow.

1. Use `token credentials`_
   i.e. add specific credentials (client_id, secret, tenant) and subscription id to the Airflow connection.
2. Use a `JSON file`_
3. Use a `JSON dictionary`_
   i.e. add a key config directly into the Airflow connection.
4. Configure :ref:`managed identity or workload identity <howto/connection:azure:managed-identity>` for DefaultAzureCredential_.
5. Fallback on `DefaultAzureCredential`_
   This includes a mechanism to try different options to authenticate: Managed System Identity, environment variables, authentication through Azure CLI and etc. ``subscriptionId`` is required in this authentication mechanism.

Only one authorization method can be used at a time. If you need to manage multiple credentials or keys then you should
configure multiple connections.

.. _howto/connection:azure:managed-identity:

Managed identity and workload identity
--------------------------------------

To select a `user-assigned managed identity`_ attached to the Azure resource running Airflow,
set ``managed_identity_client_id`` to its client ID. No tenant ID is needed.

For federated `workload identity on AKS`_, the pod uses a projected service account token.
To specify its Microsoft Entra tenant in the connection, set ``workload_identity_tenant_id``
alongside ``managed_identity_client_id``. These settings configure DefaultAzureCredential_;
they do not change the order in which the Azure SDK tries credentials.

These credentials authenticate Airflow to Azure services. They do not authenticate users to
Airflow or grant permissions in its UI or API; that is the role of the
:doc:`Airflow auth manager <apache-airflow:core-concepts/auth-manager/index>`.

Default Connection IDs
----------------------

All hooks and operators related to Microsoft Azure Container Instances use ``azure_default`` by default.

Configuring the Connection
--------------------------

Login (optional)
    Specify the ``client_id`` used for the initial connection.
    This is only needed for *token credentials* authentication mechanism.
    It can be left out to fall back on DefaultAzureCredential_.

Password (optional)
    Specify the ``secret`` used for the initial connection.
    This is only needed for *token credentials* authentication mechanism.
    It can be left out to fall back on DefaultAzureCredential_.

Extra (optional)
    Specify the extra parameters (as json dictionary) that can be used in Azure connection.
    The following parameters are all optional:

    * ``tenantId``: Specify the tenant to use.
      This is only needed for *token credentials* authentication mechanism.
    * ``subscriptionId``: Specify the subscription id to use.
      This is only needed for *token credentials* and DefaultAzureCredential_ authentication mechanism.
    * ``key_path``: If set, it uses the *JSON file* authentication mechanism.
      It specifies the path to the json file that contains the authentication information.
    * ``key_json``: If set, it uses the *JSON dictionary* authentication mechanism.
      It specifies the json that contains the authentication information.
    * ``managed_identity_client_id``: The client ID of the user-assigned managed identity.
    * ``workload_identity_tenant_id``: The Microsoft Entra tenant for workload identity. Used with ``managed_identity_client_id``.
    * ``use_azure_identity_object``: If set to true, it will use credential of newer type: ClientSecretCredential or DefaultAzureCredential instead of ServicePrincipalCredentials or AzureIdentityCredentialAdapter.
      These newer credentials support get_token method which can be used to generate OAuth token with custom scope.

    The entire extra column can be left out to fall back on DefaultAzureCredential_.

When specifying the connection in environment variable you should specify
it using URI syntax.

Note that all components of the URI should be URL-encoded.

For example:

.. code-block:: bash

   export AIRFLOW_CONN_AZURE_DEFAULT='azure://?key_path=%2Fkeys%2Fkey.json'


.. _token credentials: https://docs.microsoft.com/en-us/azure/developer/python/azure-sdk-authenticate?tabs=cmd#authenticate-with-token-credentials
.. _JSON file: https://docs.microsoft.com/en-us/azure/developer/python/azure-sdk-authenticate?tabs=cmd#authenticate-with-a-json-file
.. _JSON dictionary: https://docs.microsoft.com/en-us/azure/developer/python/azure-sdk-authenticate?tabs=cmd#authenticate-with-a-json-dictionary>
.. _DefaultAzureCredential: https://learn.microsoft.com/en-us/python/api/azure-identity/azure.identity.defaultazurecredential?view=azure-python
.. _user-assigned managed identity: https://learn.microsoft.com/en-us/entra/identity/managed-identities-azure-resources/overview#managed-identity-types
.. _workload identity on AKS: https://learn.microsoft.com/en-us/azure/aks/workload-identity-overview

.. spelling:word-list::

    Entra
