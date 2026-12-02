import os

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient

connection_string = os.getenv(
    "AZURE_STORAGE_CONNECTION_STRING",
    "DefaultEndpointsProtocol=http;"
    "AccountName=devstoreaccount1;"
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
    "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;",
)

blob_service = BlobServiceClient.from_connection_string(connection_string)
container = blob_service.get_container_client("day2-demo")

try:
    container.create_container()
except ResourceExistsError:
    pass

blob = container.get_blob_client("example.txt")

blob.upload_blob("First version", overwrite=True)
print("Written:", blob.download_blob().readall().decode())

blob.upload_blob("Updated version", overwrite=True)
print("Updated:", blob.download_blob().readall().decode())

blob.delete_blob()
print("Deleted:", not blob.exists())
