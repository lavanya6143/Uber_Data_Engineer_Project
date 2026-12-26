# RidePulse: Real-Time Ride Booking Data Pipeline

**Follow every ride from booking to business insight.** Azure Event Hubs · Data Factory · Databricks · Power BI

A real-time ride-booking data platform. Ride events stream from a web app into **Azure Event Hubs**, historical and reference data are ingested with **Azure Data Factory**, and **Databricks Lakeflow Spark Declarative Pipelines** turn everything into a **Medallion (Bronze → Silver → Gold)** lakehouse with a **star schema** and an **SCD Type 2** dimension, ready for **Power BI**.

The rides are generated tutorial data, not real company records. Table and pipeline names keep the tutorial's `uber` prefix.

Built by **Lavanya Malavagoppa Gangadhara** · Master of IT (Data Analytics), Griffith University
Based on Ansh Lamba's tutorial: [Uber End-To-End Data Engineering Project (2026)](https://www.youtube.com/watch?v=5KIbhHo6GJA)

### [▶ Open the live demo and book your own ride](https://lavanya6143.github.io/ridepulse-streaming-pipeline/)

[![A booked ride moving through the pipeline demo](images/live_demo.gif)](https://lavanya6143.github.io/ridepulse-streaming-pipeline/)

*Simulated live stream: the page replays 2,000 tutorial rides in your browser and is not connected to Azure. The real pipeline is described below.*

### What the data showed
- 🚫 **Almost 1 in 3 rides was cancelled** (31.9%), worth $78,429 in fares
- 💸 **$38,310 undercharged:** every ride was priced at the standard UberX rate, even premium cars
- 🚨 **171 rides had an impossible speed** (over 80 mph), so those records need checking

---

## Problem statement

A ride-hailing company receives ride bookings in real time and also has a large backlog of historical rides. Operations and finance teams cannot see revenue, ride volume, cancellations, driver performance or city trends until someone manually compiles the data.

**Goal:** build an automated pipeline that ingests both streaming and batch ride data, cleans and joins it with reference data, keeps history when reference data changes (for example a city is renamed), and serves an analytics-ready star schema, refreshed every hour, for reporting.

---

## Architecture

```
 Web app (FastAPI)                 GitHub (JSON files)
      │  ride events                      │  bulk_rides + map_* files
      ▼                                   ▼
 Azure Event Hubs  ───────┐        Azure Data Factory (Lookup → ForEach → Copy)
   (Kafka endpoint)       │                 │
                          │                 ▼
                          │        ADLS Gen2  (raw/ingestion/*.json)
                          │                 │
                          ▼                 ▼
 ┌─────────────────────────── Databricks (Unity Catalog: uber.bronze) ───────────────────────────┐
 │  BRONZE   rides_raw (Kafka stream)        bulk_rides + map_* tables (bronze_adls notebook)    │
 │              │                                   │                                            │
 │  SILVER   stg_rides  ◄── append flows (bulk + stream, JSON parsed with a schema)              │
 │              │                                                                                │
 │           silver_obt  (One Big Table: stream-static joins with all map_* tables, watermark)  │
 │              │                                                                                │
 │  GOLD     dim_passenger · dim_driver · dim_vehicle · dim_payment · dim_booking  (SCD Type 1) │
 │           dim_location (SCD Type 2)  ·  fact  (AUTO CDC flows)                                │
 └───────────────────────────────────────────────────────────────────────────────────────────────┘
                          │
                          ▼
              Power BI report (currently loads from Excel)
```

Orchestration: Databricks Job `uber_end_to_end_job` (**Bronze_ADLS → OBT_Data_Model**) and an **hourly schedule** on the `uber_rides_ingest` pipeline.

---

## Pipeline overview

**Databricks Job `uber_end_to_end_job`:** the `Bronze_ADLS` notebook runs first, then the `OBT_Data_Model` pipeline task.

![Databricks job tasks](images/job_tasks.jpg)

**Pipeline `uber_rides_ingest`:** streaming and bulk rides flow into `stg_rides`, then `silver_obt`, then the gold dimensions and fact table.

![Databricks pipeline graph](images/pipeline_graph.jpg)

---

## Tech stack

| Area | Tools |
|---|---|
| Streaming ingestion | Azure Event Hubs (Kafka protocol), FastAPI web app producer |
| Batch ingestion | Azure Data Factory (Lookup, ForEach, Copy), ADLS Gen2, SAS tokens |
| Processing | Databricks Free Edition, Lakeflow Spark Declarative Pipelines (`pyspark.pipelines`), PySpark, Spark SQL |
| Storage / governance | Delta Lake, Unity Catalog (`uber.bronze`) |
| Modelling | Medallion architecture, One Big Table, star schema, SCD Type 1 & 2 with AUTO CDC |
| Metadata-driven SQL | Jinja2 templates |
| Orchestration | Databricks Jobs, pipeline schedules |
| BI | Power BI Desktop (DAX) |

---

## Repository structure

```
├── README.md
├── file_array.json                 # list of files ADF loops over (Lookup → ForEach)
├── data./                          # source JSON files ingested by ADF
│   ├── bulk_rides.json             # historical rides (loaded once)
│   ├── map_cities.json             # includes updated_at (drives SCD Type 2)
│   ├── map_cancellation_reasons.json
│   ├── map_payment_methods.json
│   ├── map_ride_statuses.json
│   ├── map_vehicle_makes.json
│   └── map_vehicle_types.json
├── docs/index.html                 # simulated live stream demo (GitHub Pages)
├── power_bi/                       # Power BI report, its Excel data and page screenshots
├── images/                         # Databricks screenshots and the demo recording
└── Code_Files/
    ├── bronze_adls.py              # notebook: ADLS JSON → bronze Delta tables
    ├── ingest.py                   # pipeline: Event Hubs (Kafka) → rides_raw
    ├── Silver.py                   # pipeline: rides_raw + bulk_rides → stg_rides
    ├── silver_obt_jinja.py         # notebook: generates the OBT SQL with Jinja
    ├── silver_obt.sql              # pipeline: stg_rides + map_* → silver_obt
    └── model.py                    # pipeline: gold dimensions + fact (AUTO CDC)
```

---

## Layer-by-layer

### 1. Ingestion
- **Streaming:** the web app publishes each booked ride as JSON to the Event Hub `ubertopic`. Databricks reads it through the Kafka endpoint (`SASL_SSL`, port 9093) in `ingest.py` → **`rides_raw`**.
- **Batch:** ADF reads `file_array.json` (Lookup), loops over each file (ForEach) and copies it from GitHub to ADLS (`raw/ingestion/`). The `bronze_adls.py` notebook then loads them into Delta tables:
  - `map_*` tables are reloaded every run (`overwrite` + `overwriteSchema`).
  - `bulk_rides` is loaded **only once**, because it is a streaming source for `stg_rides`.
  - `map_cities.updated_at` is kept as a timestamp so city changes can be tracked.

### 2. Silver
- **`stg_rides`** (`Silver.py`): one streaming table fed by two **append flows**: `rides_bulk` (historical) and `rides_stream` (live events parsed with `from_json` and an explicit `ride_schema`).
- **`silver_obt`** (`silver_obt.sql`): a **One Big Table** that joins every ride to all six mapping tables (stream-static `LEFT JOIN`s) with a **watermark** on `booking_timestamp`.
- The OBT SQL is generated from a **metadata config + Jinja template** (`silver_obt_jinja.py`): adding a new lookup table only means adding one entry to `jinja_config`.

### 3. Gold (star schema, `model.py`)
Each dimension is a `@dp.view` over `silver_obt`, written to a streaming table with `dp.create_auto_cdc_flow`:

| Table | Key | Type |
|---|---|---|
| `dim_passenger` | passenger_id | SCD 1 |
| `dim_driver` | driver_id | SCD 1 |
| `dim_vehicle` | vehicle_id | SCD 1 |
| `dim_payment` | payment_method_id | SCD 1 |
| `dim_booking` | ride_id | SCD 1 |
| `dim_location` | pickup_city_id, sequenced by `city_updated_at` | **SCD 2** (`__START_AT`, `__END_AT`) |
| `fact` | ride_id + dimension keys | fares, distance, duration, tips, rating, surge |

**SCD Type 2 demo:** in `map_cities.json`, city 2 was changed from *Los Angelas* to *Las Vegas* with a newer `updated_at`. After ADF + the bronze notebook run and new rides arrive, `dim_location` closes the old row (`__END_AT` set) and adds a new current row.

---

## Results

| Table | Rows (Dec 2026) |
|---|---|
| bulk_rides | 2,000 |
| rides_raw (streamed) | 8+ |
| stg_rides / silver_obt / fact | 2,009 |
| dim_passenger / dim_driver / dim_vehicle / dim_booking | 2,009 |
| dim_payment | 4 |
| dim_location | 10 (+ history rows as cities change) |

Pipeline graph: `rides_raw` + `bulk_rides` → `stg_rides` → `silver_obt` → 6 dimensions + fact, latest run completed with 0 errors.

---

## How to run

1. **Azure:** create an Event Hubs namespace + `ubertopic`, an ADLS Gen2 account with a `raw` container, and an ADF pipeline (Lookup on `file_array.json` → ForEach → Copy from GitHub raw URLs to `raw/ingestion/`).
2. **Databricks (Free Edition works):** create catalog `uber` and schema `bronze`.
3. Import `bronze_adls.py` as a notebook, paste your **own read-only SAS token** into `sas`, and run it.
4. Create an ETL pipeline `uber_rides_ingest` (default catalog `uber`, schema `bronze`) with `ingest.py`, `Silver.py`, `silver_obt.sql` and `model.py` in its `transformations` folder.
5. In the pipeline **Settings → Configuration**, add `connection_string` = your Event Hub connection string (it is read with `spark.conf.get`, never hard-coded).
6. Dry run → Run pipeline. Create the job `uber_end_to_end_job` (Bronze_ADLS notebook → pipeline task) and/or schedule the pipeline hourly.
7. Book rides in the web app and watch new rows flow through to `fact`.

> Secrets: the SAS token and Event Hub connection string are **not** stored in this repo.

---

## Power BI report

A ride-booking company took 2,000 bookings in 10 US cities between 27 January and 27 February 2026. The report asks where revenue is lost, whether each vehicle type is charged correctly, whether riders come back, how many rides to expect next week, and which records can be trusted.

**Files:** [`power_bi/Uber_Ride_Analysis.pbix`](power_bi/Uber_Ride_Analysis.pbix) and its data, [`uber_powerbi_data_extended.xlsx`](power_bi/uber_powerbi_data_extended.xlsx). The report loads from Excel. Connecting it to the Databricks gold tables is the next step.

### What it shows (original 2,000 rides)
- **Cancellations:** 31.9% of rides were cancelled, worth $78,429 in fares. New York has the highest rate (38.1%).
- **Pricing:** every ride was charged at UberX rates. Against the rate table, completed rides were undercharged by a net $38,310, mostly on Uber Black ($28,871).
- **Surge:** 43.1% of completed fares, before tips, came from surge pricing.
- **Data quality:** 171 completed rides have an average speed above 80 mph.

### Pages
| Overview | Cancellations |
|---|---|
| ![Overview](power_bi/screenshots/1_overview.jpg) | ![Cancellations](power_bi/screenshots/2_cancellations.jpg) |
| **Pricing and surge** | **Riders and drivers (simulated IDs)** |
| ![Pricing and surge](power_bi/screenshots/3_pricing_and_surge.jpg) | ![Riders and drivers](power_bi/screenshots/4_riders_and_drivers.jpg) |
| **Forecast (simulated history)** | **Data quality** |
| ![Forecast](power_bi/screenshots/5_forecast.jpg) | ![Data quality](power_bi/screenshots/6_data_quality.jpg) |

### About the data
The rides are generated tutorial data, not real company records. To practise forecasting and repeat-rider analysis, the Excel file adds:
- 9,713 simulated rides from 1 August 2025 to 26 January 2026
- simulated rider and driver IDs on every row
- simulated reasons for most cancellations (61 are recorded in the source)

The `data_source` and `reason_source` columns mark what is simulated. The findings above use only the original rides.

### Model and DAX
`fact_rides` sits in the centre, linked to `dim_date`, `dim_city`, `dim_vehicle_type`, `dim_payment` and `dim_status`. Each page also has a one-line key finding written in DAX, so it updates with the filter. Examples from the 25 measures:

```DAX
Revenue = CALCULATE(SUM(fact_rides[total_fare]), fact_rides[ride_status_id] = 1)

Expected Fare =
CALCULATE(
    SUMX(fact_rides,
        (RELATED(dim_vehicle_type[base_rate])
            + RELATED(dim_vehicle_type[per_mile]) * fact_rides[distance_miles]
            + RELATED(dim_vehicle_type[per_minute]) * fact_rides[duration_minutes])
        * fact_rides[surge_multiplier]),
    fact_rides[ride_status_id] = 1)

Pricing Gap = [Expected Fare] - [Charged Fare]

Returning Riders = COUNTROWS(FILTER(VALUES(fact_rides[rider_id]), [Completed Rides] >= 2))
Repeat Rider % = DIVIDE([Returning Riders], [Active Riders])
```

To refresh the report on another computer, change the Excel file path in **Transform data > Data source settings**.

---

## Key concepts demonstrated
- Streaming + batch ingestion into one lakehouse (Kafka API on Event Hubs, ADF copy pipelines)
- Declarative pipelines: `@dp.table`, `@dp.view`, `dp.create_streaming_table`, `@dp.append_flow`, `dp.create_auto_cdc_flow`
- Explicit schema parsing of JSON events with `from_json`
- Stream-static joins and watermarks
- Metadata-driven SQL generation with Jinja
- Dimensional modelling: OBT → star schema, SCD Type 1 and Type 2
- Orchestration with Databricks Jobs and schedules
- Secure handling of credentials (pipeline configuration, short-lived SAS tokens)
