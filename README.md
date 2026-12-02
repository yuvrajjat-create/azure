# Demand Forecasting Data Pipeline on Azure

An automated data ingestion and processing pipeline built with **FastAPI**, **Azure Blob Storage** and **Azure Cosmos DB**, using the **Medallion architecture** (Bronze → Silver → Gold).

A raw CSV is uploaded through an API, stored untouched in a data lake, cleaned and aggregated in stages, and finally loaded into a database where the business-ready results can be queried.

> Runs fully locally using the **Azurite** (Blob Storage) and **Cosmos DB** emulators in Docker. No Azure subscription is needed.

---

## Table of contents

1. [Architecture](#architecture)
2. [Pipeline flow](#pipeline-flow)
3. [Medallion layers](#medallion-layers)
4. [Cosmos DB containers](#cosmos-db-containers)
5. [Project structure](#project-structure)
6. [Setup and run](#setup-and-run)
7. [API reference](#api-reference)
8. [Dataset](#dataset)
9. [Design decisions](#design-decisions)
10. [Troubleshooting](#troubleshooting)

---

## Architecture

```mermaid
flowchart LR
    user["Client<br/>Swagger UI or curl"]
    api["FastAPI app<br/>pipeline_api.py"]

    subgraph lake["Azure Blob Storage (Azurite) - Data Lake"]
        bronze[("bronze<br/>raw CSV")]
        silver[("silver<br/>cleaned CSV")]
        gold[("gold<br/>summary + ML features")]
    end

    subgraph cosmos["Azure Cosmos DB - database day2_lab"]
        cbronze[("bronze_demand<br/>optional")]
        csilver[("silver_demand")]
        cgsum[("gold_demand_summary")]
        cgml[("gold_ml_features")]
    end

    user -->|"1. POST /upload"| api
    api -->|"raw bytes, unchanged"| bronze
    user -->|"2. POST /process"| api
    bronze -->|"extract"| api
    api -->|"clean and validate"| silver
    api -->|"aggregate"| gold
    api -->|"load"| csilver
    api -->|"load"| cgsum
    api -->|"load"| cgml
    api -.->|"load if include_bronze=true"| cbronze
    user -->|"3. GET /gold/..."| api
    cgsum -->|"query"| api
    cgml -->|"query"| api
```

## Pipeline flow

```mermaid
sequenceDiagram
    actor User
    participant API as FastAPI
    participant Blob as Blob Storage
    participant Cosmos as Cosmos DB

    User->>API: POST /upload (CSV file)
    API->>API: Check file type and required columns
    API->>Blob: Save raw file to bronze container
    API-->>User: 200 OK with blob_name

    User->>API: POST /process
    API-->>User: 202 Accepted with job_id
    Note over API: Background job starts

    API->>Blob: Read latest CSV from bronze
    API->>API: Build Silver (clean, validate, deduplicate)
    API->>Blob: Write Silver CSV
    API->>API: Build Gold (monthly summary and ML features)
    API->>Blob: Write Gold CSVs
    API->>Cosmos: Upsert Gold and Silver documents

    User->>API: GET /jobs/job_id
    API-->>User: status completed, row counts

    User->>API: GET /gold/summary
    API->>Cosmos: Query documents
    Cosmos-->>API: Results
    API-->>User: JSON response
```

## Medallion layers

```mermaid
flowchart TD
    raw["Bronze<br/>Raw CSV stored as-is"]

    raw --> s1["Standardize text<br/>trim spaces, uppercase IDs, title-case seasons"]
    s1 --> s2["Fix data types<br/>dates, numbers, booleans"]
    s2 --> s3["Handle missing values<br/>drop rows missing key fields, fill the rest"]
    s3 --> s4["Validate ranges<br/>price positive, discount between 0 and 1, demand not negative"]
    s4 --> s5["Remove duplicate rows"]
    s5 --> s6["Add derived columns<br/>Year, Month, Net_Price"]
    s6 --> silver[("Silver<br/>clean, validated, standardized")]

    silver --> g1["Group by product and month"]
    g1 --> gsum[("Gold: demand summary<br/>business-ready")]

    silver --> g2["Group by product and day<br/>add lag and rolling features"]
    g2 --> gml[("Gold: ML features<br/>ML-ready")]
```

| Layer | Purpose | What happens |
|---|---|---|
| **Bronze** | Raw, immutable copy | The uploaded file is stored byte-for-byte. Nothing is changed, so the original can always be reprocessed. |
| **Silver** | Trusted, clean data | Text standardized, types fixed, missing values handled, invalid rows dropped, duplicates removed, derived columns added. |
| **Gold** | Ready to use | Two datasets: a monthly business summary per product, and a daily ML feature table per product. |

### Silver cleaning rules

| Issue | How it is handled |
|---|---|
| Blank `Marketing_Campaign` | Replaced with `"None"` (no campaign ran) |
| Missing `Date`, `Product_ID`, `Demand` or `Price` | Row dropped (cannot be used without these) |
| Missing `Discount` | Filled with `0` |
| Missing `Marketing_Effect` / `Seasonal_Effect` | Filled with `1.0` (neutral multiplier) |
| Missing `Base_Sales`, `Competitor_Price`, `Stock_Availability` | Filled with the median for that product |
| Prices not positive, discount outside 0-1, negative demand or stock | Row dropped |
| Exact duplicate rows | Removed |
| Wrong types (text dates, numbers as strings) | Converted to proper date, int, float, bool |

### Gold datasets

**Demand summary** (one row per product per month): `total_demand`, `avg_demand`, `max_demand`, `avg_price`, `avg_net_price`, `avg_discount`, `avg_competitor_price`, `avg_stock`, `holiday_records`, `campaign_records`.

**ML features** (one row per product per day): `demand` (target), price and discount averages, `price_gap`, `campaign_rate`, `holiday_rate`, `day_of_week`, `month`, `is_weekend`, `demand_lag_7` and `demand_roll_7`. The first 7 days of each product are dropped because their lag values do not exist yet.

## Cosmos DB containers

| Container | Layer | Partition key | Document id |
|---|---|---|---|
| `silver_demand` | Silver | `/Product_ID` | hash of the row content |
| `gold_demand_summary` | Gold | `/Product_ID` | `<Product_ID>_<YYYY-MM>` |
| `gold_ml_features` | Gold | `/Product_ID` | `<Product_ID>_<date>` |
| `bronze_demand` (optional) | Bronze | `/Product_ID` | `<file>-<row number>` |

All loads use **upsert** with deterministic ids, so running the pipeline twice does not create duplicates.

## Project structure

```
demand-pipeline/
├── pipeline_api.py        # FastAPI app: ingestion, Silver/Gold transforms, Cosmos loading
├── requirements.txt       # Python dependencies
├── data/
│   └── demand_forecasting_data.csv   # Sample dataset (35,000 rows)
├── .gitignore
└── README.md
```

## Setup and run

### Prerequisites

- Docker Desktop (running)
- Python 3.12 or 3.13 recommended
- Git

### 1. Start the emulators

```powershell
docker pull mcr.microsoft.com/azure-storage/azurite:latest
docker pull mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-latest

docker volume create azurite_data
docker volume create cosmos_data

docker run -d --name azurite-blob -p 127.0.0.1:10000:10000 -v azurite_data:/data mcr.microsoft.com/azure-storage/azurite:latest azurite-blob --blobHost 0.0.0.0 --blobPort 10000 --location /data --disableTelemetry

docker run -d --name cosmos-emulator -p 127.0.0.1:8081:8081 -p 127.0.0.1:8080:8080 -p 127.0.0.1:1235:1234 -v cosmos_data:/data mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-latest --protocol http --data-path /data
```

Check both are running with `docker ps`. The Cosmos emulator can take 10 to 30 seconds to become ready.

### 2. Install dependencies

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

If PowerShell blocks the activation script, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once.

### 3. (Optional) Set environment variables

The defaults already point to the local emulators, so this step is optional.

```powershell
$env:AZURE_STORAGE_CONNECTION_STRING="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
$env:COSMOS_ENDPOINT="http://localhost:8081"
$env:COSMOS_KEY="C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw=="
$env:COSMOS_DATABASE="day2_lab"
$env:COSMOS_CONTAINER="gold_demand_summary"
```

> The keys above are the **publicly documented default keys of the local emulators**. They are not real Azure credentials. Never commit real Azure keys; use environment variables instead.

### 4. Start the API

```powershell
uvicorn pipeline_api:app --reload
```

Open **http://127.0.0.1:8000/docs** for the interactive Swagger UI.

### 5. Run the pipeline

1. **`POST /upload`**: choose `data/demand_forecasting_data.csv` and execute. The raw file lands in the `bronze` container.
2. **`POST /process`**: execute with defaults. It returns a `job_id` and runs in the background.
3. **`GET /jobs/{job_id}`**: repeat until `status` is `completed`. Loading Silver into Cosmos can take a few minutes.
4. **Verify**: `GET /blobs`, `GET /gold/summary` and `GET /gold/features`.

Or from the command line:

```powershell
curl.exe -X POST -F "file=@data/demand_forecasting_data.csv" http://127.0.0.1:8000/upload
curl.exe -X POST http://127.0.0.1:8000/process
curl.exe http://127.0.0.1:8000/jobs/<job_id>
```

### Expected result for the sample dataset

| Stage | Count |
|---|---|
| Bronze rows | 35,000 |
| Silver rows (after cleaning) | 35,000 (this file has no invalid or duplicate rows) |
| Gold demand summary rows | 180 (5 products x 36 months) |
| Gold ML feature rows | 5,431 |

## API reference

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/` | Health check |
| `POST` | `/upload` | Upload a CSV to the Bronze blob container (validates file type and columns) |
| `POST` | `/process` | Run Silver and Gold transforms and load Cosmos DB. Optional: `blob_name`, `include_bronze` |
| `GET` | `/jobs/{job_id}` | Status, current step, cleaning report and load counts of a pipeline run |
| `GET` | `/blobs` | List the files in the bronze, silver and gold containers |
| `GET` | `/gold/summary` | Read the monthly summary from Cosmos DB (optional `product_id`, `limit`) |
| `GET` | `/gold/features` | Read the ML feature table from Cosmos DB (optional `product_id`, `limit`) |

## Dataset

`data/demand_forecasting_data.csv`: 35,000 rows of daily product demand from 2023-01-01 to 2025-12-31 for 5 products (P001 to P005).

| Column | Description |
|---|---|
| `Date` | Record date |
| `Product_ID` | Product identifier (P001 to P005) |
| `Base_Sales` | Baseline sales figure |
| `Marketing_Campaign` | Campaign type (Social Media, Radio, TV, Email) or blank |
| `Marketing_Effect` | Demand multiplier from marketing |
| `Seasonal_Trend` | Season (Winter, Spring, Summer, Fall) |
| `Seasonal_Effect` | Demand multiplier from season |
| `Price` | Selling price |
| `Discount` | Discount fraction (0 to 0.2) |
| `Competitor_Price` | Competitor's price |
| `Stock_Availability` | Units in stock |
| `Public_Holiday` | Whether the day is a public holiday |
| `Demand` | Units demanded (target variable) |

## Design decisions

- **Bronze is never modified.** The raw bytes are stored exactly as uploaded, so any later cleaning mistake can be fixed by reprocessing.
- **Background processing.** Loading tens of thousands of documents takes minutes, so `/process` returns immediately with a job id instead of timing out the HTTP request.
- **Idempotent loads.** Deterministic document ids with upsert mean the pipeline can be re-run safely.
- **Partition key `/Product_ID`.** Products are the natural way to query this data, and the key has few distinct values with even spread across the 5 products.
- **Daily aggregation for ML.** The raw file has several records per product per day, so features are aggregated to one row per product per day, and lag features are computed on that daily series.
- **Local emulators.** Everything runs without cloud costs; switching to real Azure only requires changing the connection string and Cosmos endpoint/key.

## Troubleshooting

| Problem | Fix |
|---|---|
| `503 Could not reach blob storage` on upload | Azurite is not running. Check `docker ps` and start it with `docker start azurite-blob`. |
| Job status `failed` with a connection error on port 8081 | The Cosmos emulator is still starting. Wait about 30 seconds and run `POST /process` again. |
| `Form data requires "python-multipart"` | Run `pip install python-multipart`. |
| `port is already allocated` | Remove the old container: `docker rm -f azurite-blob cosmos-emulator`, then start again. |
| Activation blocked in PowerShell | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
