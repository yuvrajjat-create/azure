"""
Demand forecasting pipeline: FastAPI -> Azure Blob (Bronze/Silver/Gold) -> Cosmos DB

Run:  uvicorn pipeline_api:app --reload
Docs: http://127.0.0.1:8000/docs
"""
import hashlib
import io
import json
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Optional

import pandas as pd
from azure.core.exceptions import ResourceExistsError
from azure.cosmos import CosmosClient, PartitionKey
from azure.storage.blob import BlobServiceClient
from fastapi import BackgroundTasks, FastAPI, File, HTTPException, UploadFile

app = FastAPI(title="Demand Forecasting Medallion Pipeline")

# --------------------------------------------------------------------------
# Configuration (all overridable with environment variables)
# --------------------------------------------------------------------------
STORAGE_CONN = os.getenv(
    "AZURE_STORAGE_CONNECTION_STRING",
    "DefaultEndpointsProtocol=http;"
    "AccountName=devstoreaccount1;"
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
    "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;",
)
COSMOS_ENDPOINT = os.getenv("COSMOS_ENDPOINT", "http://localhost:8081")
COSMOS_KEY = os.getenv(
    "COSMOS_KEY",
    "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==",
)
COSMOS_DATABASE = os.getenv("COSMOS_DATABASE", "day2_lab")

# Blob containers: one per medallion layer
BRONZE, SILVER, GOLD = "bronze", "silver", "gold"

# Cosmos containers
COSMOS_BRONZE = os.getenv("COSMOS_BRONZE_CONTAINER", "bronze_demand")
COSMOS_SILVER = os.getenv("COSMOS_SILVER_CONTAINER", "silver_demand")
COSMOS_GOLD_SUMMARY = os.getenv("COSMOS_CONTAINER", "gold_demand_summary")
COSMOS_GOLD_ML = os.getenv("COSMOS_ML_CONTAINER", "gold_ml_features")

REQUIRED_COLUMNS = [
    "Date", "Product_ID", "Base_Sales", "Marketing_Campaign", "Marketing_Effect",
    "Seasonal_Trend", "Seasonal_Effect", "Price", "Discount", "Competitor_Price",
    "Stock_Availability", "Public_Holiday", "Demand",
]

jobs: dict[str, dict] = {}


# --------------------------------------------------------------------------
# Azure clients (created lazily so the app can start before Docker is ready)
# --------------------------------------------------------------------------
@lru_cache
def blob_service() -> BlobServiceClient:
    return BlobServiceClient.from_connection_string(STORAGE_CONN)


def blob_container(name: str):
    container = blob_service().get_container_client(name)
    try:
        container.create_container()
    except ResourceExistsError:
        pass
    return container


@lru_cache
def cosmos_db():
    client = CosmosClient(COSMOS_ENDPOINT, credential=COSMOS_KEY, enable_endpoint_discovery=False)
    return client.create_database_if_not_exists(id=COSMOS_DATABASE)


def cosmos_container(name: str, partition_path: str = "/Product_ID"):
    return cosmos_db().create_container_if_not_exists(
        id=name, partition_key=PartitionKey(path=partition_path)
    )


# --------------------------------------------------------------------------
# Silver layer: clean, validate, standardize
# --------------------------------------------------------------------------
def make_silver(raw: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    report = {"rows_in": len(raw)}
    df = raw.copy()
    df.columns = [c.strip() for c in df.columns]
    df = df[REQUIRED_COLUMNS]

    # Standardize text columns
    for col in ("Product_ID", "Marketing_Campaign", "Seasonal_Trend"):
        df[col] = df[col].astype("string").str.strip()
    df["Product_ID"] = df["Product_ID"].str.upper()
    df["Seasonal_Trend"] = df["Seasonal_Trend"].str.title()
    # Blank campaign means no campaign ran
    df["Marketing_Campaign"] = df["Marketing_Campaign"].replace("", pd.NA).fillna("None")

    # Fix data types (bad values become NaN and are handled below)
    df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
    numeric = [
        "Base_Sales", "Marketing_Effect", "Seasonal_Effect", "Price", "Discount",
        "Competitor_Price", "Stock_Availability", "Demand",
    ]
    for col in numeric:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["Public_Holiday"] = df["Public_Holiday"].astype(str).str.strip().str.lower().isin(["true", "1", "yes"])

    # Missing values: drop rows missing key fields, fill the rest sensibly
    before = len(df)
    df = df.dropna(subset=["Date", "Product_ID", "Demand", "Price"])
    report["dropped_missing_key_fields"] = before - len(df)

    df["Discount"] = df["Discount"].fillna(0.0)
    df["Marketing_Effect"] = df["Marketing_Effect"].fillna(1.0)  # 1.0 = neutral multiplier
    df["Seasonal_Effect"] = df["Seasonal_Effect"].fillna(1.0)
    for col in ("Base_Sales", "Competitor_Price", "Stock_Availability"):
        df[col] = df[col].fillna(df.groupby("Product_ID")[col].transform("median"))
    df = df.dropna(subset=["Base_Sales", "Competitor_Price", "Stock_Availability"])

    # Validate value ranges
    before = len(df)
    valid = (
        (df["Price"] > 0) & (df["Competitor_Price"] > 0)
        & df["Discount"].between(0, 1)
        & (df["Demand"] >= 0) & (df["Stock_Availability"] >= 0) & (df["Base_Sales"] >= 0)
    )
    df = df[valid]
    report["dropped_invalid_values"] = before - len(df)

    # Final types
    for col in ("Base_Sales", "Stock_Availability", "Demand"):
        df[col] = df[col].round().astype("int64")

    # Remove duplicates
    before = len(df)
    df = df.drop_duplicates()
    report["dropped_duplicates"] = before - len(df)

    # Derived columns
    df["Year"] = df["Date"].dt.year
    df["Month"] = df["Date"].dt.month
    df["Net_Price"] = (df["Price"] * (1 - df["Discount"])).round(4)

    df = df.sort_values(["Date", "Product_ID"]).reset_index(drop=True)
    report["rows_out"] = len(df)
    return df, report


# --------------------------------------------------------------------------
# Gold layer: business-ready and ML-ready datasets
# --------------------------------------------------------------------------
def make_gold(silver: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    s = silver.copy()
    s["YearMonth"] = s["Date"].dt.strftime("%Y-%m")
    s["Has_Campaign"] = (s["Marketing_Campaign"] != "None").astype(int)
    s["Holiday_Int"] = s["Public_Holiday"].astype(int)

    # 1) Business summary: one row per product per month
    summary = (
        s.groupby(["Product_ID", "YearMonth"])
        .agg(
            records=("Demand", "size"),
            total_demand=("Demand", "sum"),
            avg_demand=("Demand", "mean"),
            max_demand=("Demand", "max"),
            avg_price=("Price", "mean"),
            avg_net_price=("Net_Price", "mean"),
            avg_discount=("Discount", "mean"),
            avg_competitor_price=("Competitor_Price", "mean"),
            avg_stock=("Stock_Availability", "mean"),
            holiday_records=("Holiday_Int", "sum"),
            campaign_records=("Has_Campaign", "sum"),
        )
        .round(2)
        .reset_index()
    )

    # 2) ML features: one row per product per day, with lag features
    daily = (
        s.groupby(["Product_ID", "Date"])
        .agg(
            demand=("Demand", "sum"),
            avg_price=("Price", "mean"),
            avg_discount=("Discount", "mean"),
            avg_competitor_price=("Competitor_Price", "mean"),
            avg_stock=("Stock_Availability", "mean"),
            avg_marketing_effect=("Marketing_Effect", "mean"),
            avg_seasonal_effect=("Seasonal_Effect", "mean"),
            campaign_rate=("Has_Campaign", "mean"),
            holiday_rate=("Holiday_Int", "mean"),
        )
        .reset_index()
        .sort_values(["Product_ID", "Date"])
    )
    daily["price_gap"] = daily["avg_price"] - daily["avg_competitor_price"]
    daily["day_of_week"] = daily["Date"].dt.dayofweek
    daily["month"] = daily["Date"].dt.month
    daily["is_weekend"] = (daily["day_of_week"] >= 5).astype(int)
    by_product = daily.groupby("Product_ID")["demand"]
    daily["demand_lag_7"] = by_product.shift(7)
    daily["demand_roll_7"] = by_product.transform(lambda x: x.shift(1).rolling(7).mean())
    ml = daily.dropna().reset_index(drop=True)  # drops first week per product
    num_cols = ml.select_dtypes("number").columns
    ml[num_cols] = ml[num_cols].round(4)
    return summary, ml


# --------------------------------------------------------------------------
# Helpers: blob IO and Cosmos loading
# --------------------------------------------------------------------------
def df_to_csv_bytes(df: pd.DataFrame) -> bytes:
    return df.to_csv(index=False).encode("utf-8")


def to_records(df: pd.DataFrame) -> list[dict]:
    """DataFrame -> JSON-safe list of dicts (NaN -> null, dates -> strings)."""
    df = df.copy()
    for col in df.select_dtypes(include=["datetime64"]).columns:
        df[col] = df[col].dt.strftime("%Y-%m-%d")
    return json.loads(df.to_json(orient="records"))


def load_to_cosmos(container_name: str, docs: list[dict], workers: int = 16) -> int:
    container = cosmos_container(container_name)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(container.upsert_item, docs))  # list() surfaces any errors
    return len(docs)


def hash_id(record: dict) -> str:
    return hashlib.sha1(json.dumps(record, sort_keys=True).encode()).hexdigest()


# --------------------------------------------------------------------------
# Pipeline job (runs in the background)
# --------------------------------------------------------------------------
def run_pipeline(job_id: str, blob_name: str, include_bronze: bool):
    job = jobs[job_id]
    stem = Path(blob_name).stem
    try:
        job["step"] = "extract: reading bronze blob"
        raw_bytes = blob_container(BRONZE).get_blob_client(blob_name).download_blob().readall()
        raw_df = pd.read_csv(io.BytesIO(raw_bytes))

        job["step"] = "silver: cleaning"
        silver_df, report = make_silver(raw_df)
        job["silver_report"] = report
        blob_container(SILVER).upload_blob(f"{stem}_silver.csv", df_to_csv_bytes(silver_df), overwrite=True)

        job["step"] = "gold: aggregating"
        summary_df, ml_df = make_gold(silver_df)
        gold = blob_container(GOLD)
        gold.upload_blob(f"{stem}_demand_summary.csv", df_to_csv_bytes(summary_df), overwrite=True)
        gold.upload_blob(f"{stem}_ml_features.csv", df_to_csv_bytes(ml_df), overwrite=True)

        loaded = {}
        if include_bronze:
            job["step"] = "cosmos: loading bronze"
            docs = to_records(raw_df)
            for i, d in enumerate(docs):
                d["id"] = f"{stem}-{i}"
                d["source_blob"] = blob_name
            loaded[COSMOS_BRONZE] = load_to_cosmos(COSMOS_BRONZE, docs)

        job["step"] = "cosmos: loading gold"
        docs = to_records(summary_df)
        for d in docs:
            d["id"] = f"{d['Product_ID']}_{d['YearMonth']}"
        loaded[COSMOS_GOLD_SUMMARY] = load_to_cosmos(COSMOS_GOLD_SUMMARY, docs)

        docs = to_records(ml_df)
        for d in docs:
            d["id"] = f"{d['Product_ID']}_{d['Date']}"
        loaded[COSMOS_GOLD_ML] = load_to_cosmos(COSMOS_GOLD_ML, docs)

        job["step"] = "cosmos: loading silver (largest, takes longest)"
        docs = to_records(silver_df)
        for d in docs:
            d["id"] = hash_id(d)
        loaded[COSMOS_SILVER] = load_to_cosmos(COSMOS_SILVER, docs)

        job["cosmos_loaded"] = loaded
        job["blobs_written"] = {
            SILVER: [f"{stem}_silver.csv"],
            GOLD: [f"{stem}_demand_summary.csv", f"{stem}_ml_features.csv"],
        }
        job["status"], job["step"] = "completed", "done"
    except Exception as exc:  # report the failure through the job status
        job["status"] = "failed"
        job["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        job["finished_at"] = datetime.now(timezone.utc).isoformat()


# --------------------------------------------------------------------------
# API endpoints
# --------------------------------------------------------------------------
@app.get("/")
def health():
    return {"status": "ok"}


@app.post("/upload")
async def upload_csv(file: UploadFile = File(...)):
    """Step 1: ingest the raw CSV into the Bronze blob container, untouched."""
    if not file.filename or not file.filename.lower().endswith(".csv"):
        raise HTTPException(400, "Please upload a .csv file.")
    content = await file.read()
    if not content:
        raise HTTPException(400, "The file is empty.")

    try:
        header = pd.read_csv(io.BytesIO(content), nrows=0)
    except Exception as exc:
        raise HTTPException(400, f"Could not read CSV: {exc}")
    missing = [c for c in REQUIRED_COLUMNS if c not in [h.strip() for h in header.columns]]
    if missing:
        raise HTTPException(400, f"Missing required columns: {missing}")

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    blob_name = f"{Path(file.filename).stem}_{stamp}.csv"
    try:
        blob_container(BRONZE).upload_blob(blob_name, content, overwrite=False)
    except Exception as exc:
        raise HTTPException(503, f"Could not reach blob storage (is Azurite running?): {exc}")

    return {
        "message": "Uploaded to Bronze",
        "container": BRONZE,
        "blob_name": blob_name,
        "size_bytes": len(content),
        "next_step": "POST /process to run the Silver/Gold transforms and load Cosmos DB",
    }


@app.post("/process", status_code=202)
def process(
    background: BackgroundTasks,
    blob_name: Optional[str] = None,
    include_bronze: bool = False,
):
    """Step 2+3: pull from Bronze, build Silver and Gold, load to Cosmos DB.

    Uses the most recent bronze blob if blob_name is not given.
    Set include_bronze=true to also load the raw rows into Cosmos (slower).
    """
    if blob_name is None:
        blobs = list(blob_container(BRONZE).list_blobs())
        if not blobs:
            raise HTTPException(404, "Nothing in the bronze container. Use POST /upload first.")
        blob_name = max(blobs, key=lambda b: b.last_modified).name

    job_id = uuid.uuid4().hex[:8]
    jobs[job_id] = {
        "job_id": job_id,
        "status": "running",
        "step": "queued",
        "blob_name": blob_name,
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    background.add_task(run_pipeline, job_id, blob_name, include_bronze)
    return {"job_id": job_id, "check_status_at": f"/jobs/{job_id}"}


@app.get("/jobs/{job_id}")
def job_status(job_id: str):
    if job_id not in jobs:
        raise HTTPException(404, "Unknown job id.")
    return jobs[job_id]


@app.get("/blobs")
def list_blobs():
    """Show what is stored in each layer of the data lake."""
    return {
        layer: [b.name for b in blob_container(layer).list_blobs()]
        for layer in (BRONZE, SILVER, GOLD)
    }


def query_cosmos(container_name: str, product_id: Optional[str], limit: int) -> list[dict]:
    container = cosmos_container(container_name)
    query = f"SELECT TOP {int(limit)} * FROM c"
    params = []
    if product_id:
        query += " WHERE c.Product_ID = @p"
        params = [{"name": "@p", "value": product_id}]
    items = container.query_items(query=query, parameters=params, enable_cross_partition_query=True)
    return [{k: v for k, v in item.items() if not k.startswith("_")} for item in items]


@app.get("/gold/summary")
def gold_summary(product_id: Optional[str] = None, limit: int = 50):
    """Read the monthly business summary back from Cosmos DB."""
    return query_cosmos(COSMOS_GOLD_SUMMARY, product_id, min(limit, 500))


@app.get("/gold/features")
def gold_features(product_id: Optional[str] = None, limit: int = 50):
    """Read the ML feature table back from Cosmos DB."""
    return query_cosmos(COSMOS_GOLD_ML, product_id, min(limit, 500))
