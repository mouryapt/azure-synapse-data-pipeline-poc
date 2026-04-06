"""
ADLS Gen2 Connector Utility
============================
Azure Data Lake Storage Gen2 connector using the azure-storage-file-datalake SDK.
Provides upload, download, list, and metadata operations used by ADF custom activities
and local development/testing scripts.
"""

import os
import logging
from pathlib import Path
from typing import Optional, Iterator
from datetime import datetime

from azure.storage.filedatalake import DataLakeServiceClient, DataLakeFileClient
from azure.identity import DefaultAzureCredential, ClientSecretCredential
from azure.core.exceptions import ResourceNotFoundError, ResourceExistsError

logger = logging.getLogger(__name__)


class ADLSGen2Connector:
    """
    Wrapper around azure-storage-file-datalake for common ADLS Gen2 operations.
    Supports both DefaultAzureCredential (managed identity / az login) and
    Service Principal authentication.
    """

    def __init__(
        self,
        account_name: str,
        tenant_id: Optional[str] = None,
        client_id: Optional[str] = None,
        client_secret: Optional[str] = None,
    ):
        """
        Initialise connector.

        If tenant_id / client_id / client_secret are provided, uses Service Principal.
        Otherwise, falls back to DefaultAzureCredential (managed identity, az login, env vars).
        """
        self.account_name = account_name
        self.account_url = f"https://{account_name}.dfs.core.windows.net"

        if all([tenant_id, client_id, client_secret]):
            credential = ClientSecretCredential(
                tenant_id=tenant_id,
                client_id=client_id,
                client_secret=client_secret,
            )
            logger.info(f"ADLSGen2Connector: authenticating with Service Principal for {account_name}")
        else:
            credential = DefaultAzureCredential()
            logger.info(f"ADLSGen2Connector: authenticating with DefaultAzureCredential for {account_name}")

        self.service_client = DataLakeServiceClient(
            account_url=self.account_url,
            credential=credential,
        )

    # ------------------------------------------------------------------
    # Container (filesystem) operations
    # ------------------------------------------------------------------

    def create_container(self, container_name: str) -> bool:
        """Create a filesystem (container) if it does not exist."""
        try:
            self.service_client.create_file_system(file_system=container_name)
            logger.info(f"Created container: {container_name}")
            return True
        except ResourceExistsError:
            logger.debug(f"Container already exists: {container_name}")
            return False

    def list_containers(self) -> list:
        """Return list of filesystem names in this storage account."""
        return [fs["name"] for fs in self.service_client.list_file_systems()]

    # ------------------------------------------------------------------
    # Directory operations
    # ------------------------------------------------------------------

    def ensure_directory(self, container: str, directory_path: str):
        """Create a directory path in ADLS Gen2 (creates parents automatically)."""
        fs_client = self.service_client.get_file_system_client(container)
        try:
            fs_client.create_directory(directory_path)
            logger.debug(f"Directory ensured: {container}/{directory_path}")
        except ResourceExistsError:
            pass

    def list_directory(self, container: str, directory_path: str, recursive: bool = False) -> Iterator[str]:
        """Yield file paths in a directory."""
        fs_client = self.service_client.get_file_system_client(container)
        paths = fs_client.get_paths(path=directory_path, recursive=recursive)
        for path_item in paths:
            yield path_item.name

    # ------------------------------------------------------------------
    # File upload / download
    # ------------------------------------------------------------------

    def upload_file(
        self,
        local_path: str,
        container: str,
        remote_path: str,
        overwrite: bool = True,
    ) -> int:
        """Upload a local file to ADLS Gen2. Returns bytes written."""
        local_file = Path(local_path)
        if not local_file.exists():
            raise FileNotFoundError(f"Local file not found: {local_path}")

        fs_client = self.service_client.get_file_system_client(container)
        file_client: DataLakeFileClient = fs_client.get_file_client(remote_path)

        with open(local_path, "rb") as f:
            data = f.read()

        file_client.upload_data(data, overwrite=overwrite)
        logger.info(f"Uploaded {local_path} → adls://{container}/{remote_path} ({len(data)} bytes)")
        return len(data)

    def download_file(self, container: str, remote_path: str, local_path: str) -> int:
        """Download a file from ADLS Gen2 to local path. Returns bytes read."""
        fs_client = self.service_client.get_file_system_client(container)
        file_client: DataLakeFileClient = fs_client.get_file_client(remote_path)

        try:
            download = file_client.download_file()
            data = download.readall()
        except ResourceNotFoundError:
            raise FileNotFoundError(f"Remote file not found: adls://{container}/{remote_path}")

        Path(local_path).parent.mkdir(parents=True, exist_ok=True)
        with open(local_path, "wb") as f:
            f.write(data)

        logger.info(f"Downloaded adls://{container}/{remote_path} → {local_path} ({len(data)} bytes)")
        return len(data)

    # ------------------------------------------------------------------
    # Metadata / properties
    # ------------------------------------------------------------------

    def get_file_properties(self, container: str, remote_path: str) -> dict:
        """Return file properties dict (size, last modified, etag, metadata)."""
        fs_client = self.service_client.get_file_system_client(container)
        file_client: DataLakeFileClient = fs_client.get_file_client(remote_path)
        props = file_client.get_file_properties()
        return {
            "name": remote_path,
            "size": props.size,
            "last_modified": props.last_modified.isoformat() if props.last_modified else None,
            "etag": props.etag,
            "content_type": props.content_settings.content_type,
            "metadata": props.metadata or {},
        }

    def set_file_metadata(self, container: str, remote_path: str, metadata: dict):
        """Set custom metadata on an ADLS Gen2 file."""
        fs_client = self.service_client.get_file_system_client(container)
        file_client: DataLakeFileClient = fs_client.get_file_client(remote_path)
        file_client.set_metadata(metadata)
        logger.debug(f"Set metadata on {remote_path}: {metadata}")

    # ------------------------------------------------------------------
    # Medallion helpers
    # ------------------------------------------------------------------

    def get_bronze_path(self, table_name: str, ingestion_date: str) -> str:
        """Return the standard Bronze zone path for a table and date."""
        dt = datetime.strptime(ingestion_date, "%Y-%m-%d")
        return f"{table_name}/year={dt.year}/month={dt.month:02d}/day={dt.day:02d}"

    def get_silver_path(self, table_name: str) -> str:
        """Return the standard Silver zone Delta path for a table."""
        return f"delta/{table_name}"

    def get_gold_path(self, view_name: str) -> str:
        """Return the standard Gold zone path for a materialised view."""
        return f"gold/{view_name}"


def get_connector_from_env() -> ADLSGen2Connector:
    """
    Create an ADLSGen2Connector using environment variables.
    Expected env vars:
      ADLS_ACCOUNT_NAME     — storage account name
      AZURE_TENANT_ID       — (optional) for Service Principal auth
      AZURE_CLIENT_ID       — (optional) for Service Principal auth
      AZURE_CLIENT_SECRET   — (optional) for Service Principal auth
    """
    account_name = os.environ.get("ADLS_ACCOUNT_NAME")
    if not account_name:
        raise EnvironmentError("ADLS_ACCOUNT_NAME environment variable not set")

    return ADLSGen2Connector(
        account_name=account_name,
        tenant_id=os.environ.get("AZURE_TENANT_ID"),
        client_id=os.environ.get("AZURE_CLIENT_ID"),
        client_secret=os.environ.get("AZURE_CLIENT_SECRET"),
    )
