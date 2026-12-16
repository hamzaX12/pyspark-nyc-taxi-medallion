<div align="center">

# 🚕 PySpark NYC Taxi Medallion Pipeline

**A batch data pipeline in PySpark that turns ~3 million raw NYC taxi trips into clean, partitioned, analytics-ready tables using the bronze / silver / gold (medallion) architecture.**

[![Python](https://img.shields.io/badge/Python-3-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-4.2.0-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/docs/latest/api/python/)
[![Format](https://img.shields.io/badge/Format-Parquet-50ABF1)](https://parquet.apache.org/)
[![Architecture](https://img.shields.io/badge/Architecture-Medallion-8A2BE2)](#architecture)
[![Platform](https://img.shields.io/badge/Platform-Windows%20%7C%20Linux-lightgrey)](#how-to-run)
[![Status](https://img.shields.io/badge/Status-In%20progress-yellow)](#roadmap)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)
[![Last commit](https://img.shields.io/github/last-commit/hamzaX12/pyspark-nyc-taxi-medallion)](https://github.com/hamzaX12/pyspark-nyc-taxi-medallion/commits)

[Overview](#overview) · [Architecture](#architecture) · [Results](#results) · [How to run](#how-to-run) · [Roadmap](#roadmap)

</div>

---

## Table of contents

- [Overview](#overview)
- [Key results](#key-results)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Project structure](#project-structure)
- [Data](#data)
- [Data quality rules](#data-quality-rules)
- [Data dictionary](#data-dictionary)
- [Sample output](#sample-output)
- [Performance experiments](#performance-experiments)
- [Design decisions](#design-decisions)
- [How to run](#how-to-run)
- [Limitations](#limitations)
- [Roadmap](#roadmap)
- [Author](#author)

---

## Overview

Raw taxi trip files are messy: negative fares, trips that end before they start, impossible dates, missing passenger counts. This project builds a reproducible pipeline that:

1. **Ingests** the raw files into a *bronze* layer without changing them, and adds lineage columns.
2. **Cleans and types** them into a *silver* layer, partitioned by date. Rows that break a data quality rule go to a **quarantine** table together with the reason, instead of being silently dropped.
3. **Aggregates** them into *gold* tables that answer business questions: where and when is demand highest, how does revenue evolve, and how do tips vary.

It was built as a hands-on way to learn Spark properly: lazy evaluation, partitioning, shuffles, broadcast joins, window functions, and reading query plans with `explain()`. The repository also contains the small experiments used to measure these effects (see [Performance experiments](#performance-experiments)).

## Key results

| Metric | Value |
|---|---|
| Source | NYC TLC Yellow Taxi trips, January 2024 |
| Rows ingested (bronze) | **2,964,624** |
| Rows kept (silver) | **2,867,842** (96.74%) |
| Rows quarantined with a reason | **96,782** (3.26%) |
| Reconciliation | `bronze == silver + quarantine` is checked on every run |
| Silver layout | **31** daily partitions (`pickup_date`) |
| Gold tables | 3 (`zone_hourly_demand`: 73,859 rows, `top_zones_by_hour`, `daily_revenue_trend`) |
| Execution | Spark 4.2.0, local mode, 8 cores, 15 GB RAM |

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources (NYC TLC)"]
        A1[("yellow_tripdata_2024-01.parquet<br/>2.96M trips")]
        A2[("taxi_zone_lookup.csv<br/>about 265 zones")]
    end

    subgraph BRONZE["Bronze: raw copy"]
        B1[("yellow_trips<br/>+ _ingestion_ts, _source_file")]
        B2[("taxi_zones")]
    end

    subgraph SILVER["Silver: typed and cleaned"]
        S1[("yellow_trips<br/>partitioned by pickup_date")]
        Q1[("quarantine<br/>rejected rows + reasons")]
    end

    subgraph GOLD["Gold: analytics"]
        G1[("zone_hourly_demand")]
        G2[("top_zones_by_hour")]
        G3[("daily_revenue_trend")]
    end

    A1 --> B1
    A2 --> B2
    B1 -->|"cast, derive, quality rules"| S1
    B1 -->|"rows failing a rule"| Q1
    S1 -->|"left join + groupBy"| G1
    B2 -->|"broadcast join"| G1
    G1 -->|"rank() window"| G2
    G1 -->|"lag() + 7-day moving average"| G3
    G3 -.-> BI["Power BI / charts (planned)"]
    G2 -.-> BI
```

| Layer | Purpose | Format |
|---|---|---|
| **Bronze** | Exact copy of the source plus `_ingestion_ts` and `_source_file`. Lets you rebuild everything without re-downloading. | Parquet |
| **Silver** | Renamed columns, correct types (`decimal(10,2)` for money), derived columns, quality rules applied. | Parquet, partitioned by `pickup_date` |
| **Quarantine** | Rows rejected by at least one rule, with the list of reasons in `reject_reasons`. | Parquet |
| **Gold** | Small aggregated tables built for analysis and dashboards. | Parquet |

## Tech stack

| Tool | Use |
|---|---|
| **PySpark 4.2.0** | DataFrame API, window functions, broadcast joins |
| **Parquet** | Columnar storage for all layers |
| **Python modules** | `config`, `utils`, `bronze`, `silver`, `gold` (no single giant notebook) |
| **Java 17+** | Required by Spark 4 |
| **pandas + pyarrow** | Only used to export small CSV samples of the gold tables |

## Project structure

| Path | Description |
|---|---|
| `src/taxi_pipeline/config.py` | Paths for each layer and data quality thresholds |
| `src/taxi_pipeline/utils.py` | `get_spark()` session factory and `get_logger()` |
| `src/taxi_pipeline/bronze.py` | Ingestion: reads raw files, adds lineage columns, writes bronze |
| `src/taxi_pipeline/silver.py` | Typing, derived columns, quality rules, quarantine split, partitioned write |
| `src/taxi_pipeline/gold.py` | Broadcast join with zones, aggregations and window functions |
| `src/taxi_pipeline/export_samples.py` | Exports small CSV samples of the gold tables to `sample_output/` |
| `notebooks/` | Learning and benchmark scripts (lazy evaluation, profiling, shuffle, AQE, cache, small files) |
| `sample_output/` | Small CSV samples of the gold tables, rendered directly by GitHub |
| `data/` | Local data folders (`raw`, `bronze`, `silver`, `quarantine`, `gold`). Not committed, see [Data](#data) |
| `requirements.txt` | Python dependencies |

## Data

- **Source:** [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), Yellow Taxi trips for **January 2024** (about 50 MB, Parquet) and the **Taxi Zone Lookup** table (CSV, about 12 KB).
- The large data files are **not stored in this repository**, so that cloning stays fast. Download them as described in [How to run](#how-to-run).
- Small CSV samples of the gold tables are available in [`sample_output/`](sample_output/).

## Data quality rules

Rules are evaluated in silver. A row can break several rules at once, so the counts below (measured on bronze) overlap and do not add up to the 96,782 quarantined rows.

| Rule | Condition | Action | Rows affected |
|---|---|---|---|
| `passenger_count` missing | Null or `0` | **Fixed**: set to `NULL`, row kept | 171,627 (5.79%) |
| `distance_not_positive` | `trip_distance <= 0` | Quarantine | 60,371 (2.04%) |
| `fare_not_positive` | `fare_amount <= 0` | Quarantine | 38,341 (1.29%) |
| `total_not_positive` | `total_amount <= 0` | Quarantine | 35,920 (1.21%) |
| `duration_over_6h` | Trip longer than 360 min | Quarantine | 1,772 (0.06%) |
| `dropoff_not_after_pickup` | Duration `<= 0` | Quarantine | 870 (0.03%) |
| `pickup_outside_period` | Pickup outside January 2024 | Quarantine | 18 |
| `zone_id_null` | Missing pickup or dropoff zone | Quarantine | 0 (guard for future months) |
| `null_timestamp` | Missing pickup or dropoff time | Quarantine | guard |

The silver step raises an error if `bronze != silver + quarantine`, so rows can never disappear silently.

## Data dictionary

### Silver: `yellow_trips`

| Column | Type | Description |
|---|---|---|
| `vendor_id` | int | Taxi technology provider |
| `pickup_ts`, `dropoff_ts` | timestamp | Trip start and end time |
| `passenger_count` | int | Passengers (`NULL` when the source had 0 or nothing) |
| `trip_distance` | double | Distance in miles |
| `ratecode_id` | int | Rate code of the trip |
| `store_and_fwd_flag` | string | Whether the record was held in the vehicle before sending |
| `pickup_zone_id`, `dropoff_zone_id` | int | TLC zone IDs |
| `payment_type` | int | Payment method (`1` = credit card) |
| `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `total_amount`, `congestion_surcharge`, `airport_fee` | decimal(10,2) | Money columns |
| `trip_duration_min` | double | Derived: dropoff minus pickup, in minutes |
| `pickup_hour` | int | Derived: hour of pickup (0 to 23) |
| `pickup_date` | date | Derived: **partition column** |
| `_ingestion_ts`, `_source_file` | timestamp, string | Lineage from bronze |

The quarantine table has the same columns plus `reject_reasons` (comma-separated rule names).

### Gold: `zone_hourly_demand`

| Column | Type | Description |
|---|---|---|
| `pickup_date`, `pickup_hour` | date, int | Day and hour |
| `pickup_zone_id`, `borough`, `zone_name` | int, string, string | Pickup zone, joined from the lookup table |
| `trips` | bigint | Number of trips |
| `revenue` | decimal | Sum of `total_amount` |
| `avg_fare` | decimal | Average `fare_amount` |
| `avg_distance_miles` | double | Average trip distance |
| `avg_tip_pct_card` | double | Average of tip divided by fare, **card payments only** (cash tips are not recorded) |

### Gold: `top_zones_by_hour`

| Column | Description |
|---|---|
| `pickup_hour`, `pickup_zone_id`, `borough`, `zone_name` | Hour and zone |
| `trips`, `revenue` | Totals over the whole month |
| `rank_in_hour` | `rank()` by trips inside each hour (top 5 kept) |

### Gold: `daily_revenue_trend`

| Column | Description |
|---|---|
| `pickup_date`, `trips`, `revenue` | Daily totals |
| `revenue_prev_day` | `lag()` of revenue |
| `revenue_change_pct` | Change versus the previous day |
| `revenue_7d_avg` | 7-day moving average (`rowsBetween(-6, 0)`). The first 6 days use fewer than 7 days |

## Sample output

**Busiest zone/hour combinations (`zone_hourly_demand`)**

| pickup_date | hour | zone | borough | trips | revenue | avg_fare | avg_tip_pct_card |
|---|---|---|---|---|---|---|---|
| 2024-01-24 | 18 | Midtown Center | Manhattan | 722 | 17,280.20 | 14.06 | 27.36 |
| 2024-01-18 | 18 | Midtown Center | Manhattan | 702 | 17,587.33 | 14.83 | 28.05 |
| 2024-01-17 | 19 | Midtown Center | Manhattan | 680 | 15,893.26 | 13.79 | 27.34 |
| 2024-01-28 | 1 | East Village | Manhattan | 670 | 14,744.44 | 14.71 | 22.86 |
| 2024-01-04 | 22 | Lincoln Square East | Manhattan | 662 | 14,694.17 | 14.29 | 26.55 |

**Top 5 zones at 6 PM (`top_zones_by_hour`)**

| rank | zone | borough | trips | revenue |
|---|---|---|---|---|
| 1 | Midtown Center | Manhattan | 13,594 | 317,916.66 |
| 2 | Upper East Side South | Manhattan | 10,110 | 211,440.65 |
| 3 | Midtown East | Manhattan | 9,908 | 232,442.56 |
| 4 | Upper East Side North | Manhattan | 9,530 | 200,027.38 |
| 5 | JFK Airport | Queens | 7,991 | 656,743.29 |

JFK ranks fifth by trips but first by revenue: airport trips are far more expensive, so ranking by trips and ranking by revenue tell different stories.

**First days of `daily_revenue_trend`**

| pickup_date | trips | revenue | revenue_change_pct | revenue_7d_avg |
|---|---|---|---|---|
| 2024-01-01 | 75,441 | 2,336,000.98 | NULL | 2,336,000.98 |
| 2024-01-02 | 72,944 | 2,253,793.83 | -3.52 | 2,294,897.41 |
| 2024-01-03 | 79,904 | 2,337,078.79 | 3.70 | 2,308,957.87 |
| 2024-01-04 | 100,085 | 2,779,093.39 | 18.91 | 2,426,491.75 |
| 2024-01-05 | 100,074 | 2,700,296.69 | -2.84 | 2,481,252.74 |

More samples: [`sample_output/`](sample_output/).

> 📸 *Dashboard screenshots (placeholder, to be added once the Power BI page is built):*
>
> `![Dashboard overview](docs/images/dashboard-overview.png)`

## Performance experiments

Each experiment lives in [`notebooks/`](notebooks/) and was run on one laptop (8 cores, 15 GB RAM, Spark 4.2.0 local mode, about 2.9M rows). Timings are the best of 3 runs after a warm-up, unless stated otherwise.

| Topic | What was measured | Result |
|---|---|---|
| Lazy evaluation | Defining transformations vs running an action | Defining a plan is almost free once Spark is warm (about 0.03 s); the work happens at `count()` / `write` |
| Partition pruning | `explain()` of a filter on `pickup_date` vs on a normal column | Date filter shows `PartitionFilters`, so only 1 of 31 folders is read |
| Broadcast join | Plan of trips joined with the zone lookup | `BroadcastHashJoin`, no shuffle of the large table |
| Shuffle partitions (AQE off) | 200 vs 8 vs 2 partitions for a `groupBy` | 2.42 s with 200 vs 0.67 s with 8 (2 gave 0.72 s, within noise) |
| Adaptive Query Execution | 200 partitions with AQE off vs on | 2.82 s to 1.87 s, but still slower than a well-sized setting |
| `cache()` | Three queries on a joined DataFrame, with and without cache | About 13% faster, and the 3 s fill cost means it only breaks even after about 7 reuses, so it was **not** worth it here |
| Small files | Writing with `partitionBy` naively vs repartitioning by date | 248 files vs 31 files; write time 34 s vs 12.7 s (single run each); full scan about 3x faster |

> These are micro-benchmarks on a single machine. They show the *effects* and how to read the plans. They are not cluster-scale performance claims.

## Design decisions

- **Quarantine instead of dropping.** Rejected rows are kept with their reasons, so data quality can be reported and audited.
- **Reconciliation check.** Each silver run fails if `bronze != silver + quarantine`.
- **`decimal(10,2)` for money.** Avoids floating point rounding errors in revenue.
- **Left join + row count check.** The zone join must not lose or duplicate trips (`2,867,842` before and after).
- **Broadcast join** for the ~265-row zone table, so the large table is not shuffled.
- **Tip percentage on card trips only.** Cash tips are recorded as 0 in the source, which would bias the average downwards.
- **Repartition by `pickup_date` before `partitionBy`.** One file per day instead of one per partition per day.
- **No window without `partitionBy` on large data.** The daily trend window has none, which forces a single partition, but it only runs on 31 aggregated rows.

## How to run

### 1. Prerequisites

- Python 3 and **Java 17 or newer** (required by Spark 4)
- On **Windows only**: Spark needs `winutils.exe` and `hadoop.dll` to write files. Put them in `C:\hadoop\bin` (for example from [cdarlint/winutils](https://github.com/cdarlint/winutils), choosing a recent `hadoop-3.x` folder), then set `HADOOP_HOME=C:\hadoop` and add `C:\hadoop\bin` to `PATH`.

### 2. Install

```bash
git clone https://github.com/hamzaX12/pyspark-nyc-taxi-medallion.git
cd pyspark-nyc-taxi-medallion
pip install -r requirements.txt
```

### 3. Get the data (about 50 MB)

Download these two files from the [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) page and place them in `data/raw/`:

- `yellow_tripdata_2024-01.parquet`
- `taxi_zone_lookup.csv` (if it downloads as `taxi+_zone_lookup.csv`, rename it)

### 4. Run the pipeline

Windows (CMD):

```bat
set PYTHONPATH=src
python -m taxi_pipeline.bronze
python -m taxi_pipeline.silver
python -m taxi_pipeline.gold
```

Linux / macOS / Git Bash:

```bash
export PYTHONPATH=src
python -m taxi_pipeline.bronze
python -m taxi_pipeline.silver
python -m taxi_pipeline.gold
```

The silver step prints the reconciliation line:

```text
bronze: 2,964,624 | silver: 2,867,842 | quarantine: 96,782
```

Optional: export CSV samples of the gold tables with `python -m taxi_pipeline.export_samples`.

## Limitations

- Single machine in **local mode**, one month of data (about 3M rows). This demonstrates Spark concepts, not cluster-scale operation.
- The period (January 2024) is currently hard-coded in the quality rules and the bronze input path. Multi-month runs are on the roadmap.
- Benchmark numbers depend on the machine and vary from run to run.

## Roadmap

- [x] Bronze, silver and gold layers with partitioned Parquet
- [x] Data quality rules with a quarantine table and reconciliation check
- [x] Broadcast join, window functions, `explain()` analysis
- [x] Performance experiments (shuffle, AQE, cache, small files)
- [ ] Unit tests with `pytest` on the transformation functions
- [ ] Single entry point running all layers in one Spark session
- [ ] Multiple months with idempotent partition overwrite
- [ ] Power BI page built on the gold tables
- [ ] Optional: orchestrate with Airflow, or load the gold tables into Snowflake

## Author

**Hamza** · Master's student in Data Science & Analytics

[![GitHub](https://img.shields.io/badge/GitHub-hamzaX12-181717?logo=github)](https://github.com/hamzaX12)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-0A66C2?logo=linkedin&logoColor=white)](https://www.linkedin.com/in/hamza-ben-allou-48ab31236)

Data source: NYC Taxi & Limousine Commission trip record data.
