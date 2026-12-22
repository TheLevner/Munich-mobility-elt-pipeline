# Munich Mobility ELT Pipeline

End-to-end batch Data Engineering pipeline analyzing **2 years of shared mobility in Munich (June 2023 – May 2025)** across car-sharing (`Miles`, `ShareNow`), bike-sharing (`MVG Rad`), and e-scooters (`TIER`, `VOI`).

Ingests **multi-format open data** (`Parquet`, `JSON REST API`, `GeoJSON`, `PostgreSQL`), cleans and enriches it with **PySpark** (including spatial joins to Munich's 25 districts and anomaly quarantine), loads partitioned tables into **ClickHouse**, and builds **4 analyst-ready Gold data marts** with **dbt** — all orchestrated by **Apache Airflow** in Docker within a **16 GB RAM** budget.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Sources"]
        Z["Zenodo API\n(Parquet.gz: trips, idling, vehicles)"]
        W["Open-Meteo API\n(JSON: hourly weather, UTC)"]
        H["OpenHolidays API\n(JSON: Bavaria DE-BY)"]
        G["Geoportal München\n(GeoJSON: 25 districts)"]
        PG["PostgreSQL\n(providers, tariffs, events)"]
    end

    subgraph Lake["MinIO (S3 Data Lake)"]
        RAW["raw/"]
        SIL["silver/\n(partitioned YYYY-MM)"]
        QUAR["quarantine/\n(invalid rows + reason)"]
    end

    SP["PySpark (local[2])\nCleanup + Spatial Join"]

    subgraph DWH["ClickHouse + dbt"]
        RS["raw_silver\n(s3() + postgresql())"]
        STG["staging (views)"]
        CORE["core (star schema)"]
        MARTS["marts (4 Gold tables)"]
    end

    Z & W & H & G --> RAW --> SP
    SP --> SIL
    SP --> QUAR
    SIL -->|"s3()"| RS
    PG -->|"postgresql()"| RS
    RS --> STG --> CORE --> MARTS
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Orchestration | Apache Airflow 2.10 |
| Data Lake (S3) | MinIO (`raw`, `silver`, `quarantine` buckets) |
| Processing / ETL | PySpark 3.5 + Shapely (`STRtree` spatial join) |
| OLTP Reference DB | PostgreSQL 16 (providers, tariffs, city events) |
| OLAP DWH | ClickHouse 24.8 (`MergeTree`, monthly partitions) |
| Modeling & Data Quality | dbt (`dbt-clickhouse`), 19 models, 23 automated tests |
| Infrastructure | Docker Compose with explicit RAM limits |

---

## Data Sources

All external sources are public and require no API keys:
* **Trips, idling & fleet metadata (Parquet):** [Zenodo — Shared Mobility in Munich (2023–2025)](https://zenodo.org/records/16947276) (`ODbL`)
* **Hourly weather in UTC (JSON):** [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
* **Public holidays in Bavaria `DE-BY` (JSON):** [OpenHolidays API](https://www.openholidaysapi.org/en/)
* **25 Munich districts / Stadtbezirke (GeoJSON):** [Open Data Portal München](https://opendata.muenchen.de/dataset/vablock_stadtbezirke_opendata)
* **Business reference tables (SQL):** local PostgreSQL (`ref_providers`, `ref_tariffs`, `ref_munich_events`)

---

## Gold Data Marts

| Mart | Description |
|---|---|
| `mart_mobility_weather_demand` | Trip demand by operator/mode broken down by weather (`rain`, `snow`, `temp_bucket`), weekends, holidays, and city festivals (Oktoberfest) |
| `mart_district_mobility_balance` | Hourly `inbound`, `outbound`, and `net_flow` balance across Munich's 25 districts |
| `mart_fleet_utilization_idling` | Moving vs. idling time share (`utilization_pct`) and idling hotspots by operator, district, and fuel type |
| `mart_estimated_revenue` | Estimated revenue, average trip price, trips per vehicle, and revenue per vehicle by operator and month |

---

## Screenshots

### Airflow Orchestration
![Airflow DAG Grid](screenshots/airflow.png)

### MinIO (S3) — Silver Layer & Monthly Partitions
![MinIO Silver Bucket](screenshots/miniO_silver.png)
![MinIO Trips Partitions](screenshots/miniO_trips.png)

### dbt Lineage & Data Models
![dbt Lineage Graph](screenshots/dbt.png)

### ClickHouse Gold Marts in DBeaver
![Gold Marts Preview](screenshots/marts.png)

---

## Quick Start

### 1. Configure & start the stack
```bash
cp .env.example .env
make up
make ps
```

Web UIs:
* **Airflow:** http://localhost:8080
* **MinIO Console:** http://localhost:9001
* **ClickHouse HTTP / SQL Play:** http://localhost:8123/play

### 2. Run the bootstrap DAG (all 5 operators, holidays, districts, Postgres refs)
```bash
docker-compose exec airflow-scheduler airflow dags unpause munich_bootstrap_static
docker-compose exec airflow-scheduler airflow dags trigger munich_bootstrap_static
```

### 3. Run the monthly pipeline (example: June 2023)
```bash
docker-compose exec airflow-scheduler airflow dags unpause munich_monthly_mobility_pipeline
docker-compose exec airflow-scheduler airflow dags trigger \
  -e 2023-06-01T00:00:00+00:00 \
  munich_monthly_mobility_pipeline
```