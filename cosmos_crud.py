import os

from azure.cosmos import CosmosClient, PartitionKey

client = CosmosClient(
    os.getenv("COSMOS_ENDPOINT", "http://localhost:8081"),
    credential=os.getenv(
        "COSMOS_KEY",
        "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==",
    ),
    enable_endpoint_discovery=False,
)

database = client.create_database_if_not_exists(
    id=os.getenv("COSMOS_DATABASE", "day2_lab")
)

container = database.create_container_if_not_exists(
    id="crud_demo",
    partition_key=PartitionKey(path="/category"),
)

item = {
    "id": "product-1",
    "category": "demo",
    "name": "Keyboard",
    "quantity": 10,
}

container.upsert_item(item)

saved_item = container.read_item(
    item="product-1",
    partition_key="demo",
)
print("Written:", saved_item)

saved_item["quantity"] = 20
container.replace_item(item=saved_item["id"], body=saved_item)

updated_item = container.read_item(
    item="product-1",
    partition_key="demo",
)
print("Updated:", updated_item)

container.delete_item(
    item="product-1",
    partition_key="demo",
)
print("Deleted: product-1")
