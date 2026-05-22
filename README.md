<div align="center">

## Ominiroute

**An enterprise-grade Data Warehouse solution for real-time fleet telemetry, driver safety compliance, and financial accountability — built on AWS.**

<br/>

![AWS](https://img.shields.io/badge/AWS-Glue%20%7C%20EMR%20%7C%20S3%20%7C%20EC2-FF9900?style=for-the-badge&logo=amazonaws&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-3.7-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.x-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2-003366?style=for-the-badge)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?style=for-the-badge&logo=postgresql&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-Reporting-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)
![Redis](https://img.shields.io/badge/Redis-State_Store-DC382D?style=for-the-badge&logo=redis&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)

</div>

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Business Objectives](#2-business-objectives)
3. [Architecture Overview](#3-architecture-overview)
4. [Infrastructure](#4-infrastructure)
5. [Data Sources](#5-data-sources)
6. [Pipeline — Layer by Layer](#6-pipeline--layer-by-layer)
   - [Bronze Layer](#bronze-layer--raw-data-generation)
   - [Silver Layer](#silver-layer--cleaning--validation)
   - [Gold Layer](#gold-layer--business-logic)
   - [Streaming Pipeline](#streaming-pipeline--real-time-telemetry)
7. [Airflow Orchestration](#7-airflow-orchestration)
8. [Database Schema](#8-database-schema)
9. [Reporting & Dashboards](#9-reporting--dashboards)
10. [Key Design Decisions](#10-key-design-decisions)
11. [Project Structure](#11-project-structure)

---

## 1. Project Overview

OmniRoute is an enterprise-grade **Smart Logistics Engine** that ingests, processes, and analyzes high-velocity telemetry data from a global fleet of delivery vehicles. The system integrates:

- **Batch data** from AWS S3 — vehicle registries, driver assignment logs, maintenance schedules, and fuel transactions
- **Real-time IoT streams** from Apache Kafka — live GPS coordinates, speed, and sensor readings from every active vehicle

Together, these two worlds feed a unified PostgreSQL reporting database that serves fleet managers, finance teams, and safety compliance officers through Power BI dashboards.

The system is designed around three principles: **fault tolerance** (idempotent jobs that can safely replay), **data quality** (deliberate bad data injection at bronze with multi-gate validation at silver), and **historical accuracy** (SCD Type 2 tracking of every driver-vehicle assignment ever made).

---

## 2. Business Objectives

| Objective | Implementation |
|---|---|
| **Asset Lifecycle Management** | SCD Type 2 tracking of all vehicle-driver assignments with full history |
| **Operational Efficiency** | Daily fuel consumption audit flagging vehicles exceeding 12% above model baseline |
| **Safety Compliance** | Real-time streaming detection of speed violations (>110 km/h) and restricted zone breaches |
| **Financial Accountability** | Automated 5% per-strike rate deductions, monthly payroll reports, and driver suspension at 10 strikes |

---

## 3. Architecture Overview

```
╔══════════════════════════════════════════════════════════════════════════════════╗
║                              AWS CLOUD                                           ║
║                                                                                  ║
║  ┌─────────────────────────────────────────────────────────────────────────┐    ║
║  │                        S3  —  DATA LAKE                                 │    ║
║  │                                                                          │    ║
║  │   ┌──────────────┐   ┌──────────────┐   ┌──────────────────────────┐   │    ║
║  │   │    BRONZE     │   │    SILVER    │   │          GOLD            │   │    ║
║  │   │  Raw CSVs    │   │  Clean      │   │   Business Logic         │   │    ║
║  │   │  Bad Data    │──▶│  Parquet /  │──▶│   Delta Lake             │   │    ║
║  │   │  DQ Reports  │   │  Delta Lake  │   │   Reporting Ready        │   │    ║
║  │   └──────────────┘   └──────────────┘   └──────────────────────────┘   │    ║
║  └─────────────────────────────────────────────────────────────────────────┘    ║
║          ▲                    ▲  ▲                    ▲  │                       ║
║          │                    │  │                    │  │                       ║
║  ┌───────┴──────┐   ┌─────────┘  └────────┐   ┌──────┘  │ JDBC                 ║
║  │   EC2 #1     │   │    AWS GLUE          │   │         ▼                       ║
║  │   Airflow    │──▶│  Managed Spark ETL   │   │  ┌─────────────┐               ║
║  │   DAGs       │   │  Silver + Gold Jobs  │   │  │   EC2 #2    │               ║
║  │   Bronze Gen │   └──────────────────────┘   │  │  PostgreSQL │               ║
║  └──────────────┘                              │  │  (Report DB)│               ║
║                                                │  └──────┬──────┘               ║
║  ┌─────────────────────────────────────────────┘         │                      ║
║  │              EMR CLUSTER                              │                      ║
║  │                                                        ▼                      ║
║  │  ┌────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐       ║
║  │  │   Kafka    │  │   Bronze     │  │   Silver     │  │    Gold      │       ║
║  │  │  Broker   │  │  Telemetry   │  │  Telemetry   │  │  Violations  │       ║
║  │  │ (Topics)  │◀─│  Producer    │  │  Cleaner     │─▶│  & Status    │       ║
║  │  │            │  │              │  │              │  │              │       ║
║  │  └────────────┘  └──────────────┘  └──────────────┘  └──────────────┘       ║
║  │       ▲                                    │  Redis                           ║
║          │ reads Gold SCD2 from S3           │  State Store                     ║
║          │                                    ▼                                  ║
║          └────────────────── S3 Gold (IN-TRANSIT vehicles)                      ║
║                                                                                  ║
╚══════════════════════════════════════════════════════════════════════════════════╝
                                      │
                                      │ Direct Connection
                                      ▼
                              ┌───────────────┐
                              │   Power BI    │
                              │  Dashboards   │
                              └───────────────┘
```

### Two Parallel Worlds

OmniRoute runs two completely independent pipelines that meet in PostgreSQL:

| | Batch Pipeline | Streaming Pipeline |
|---|---|---|
| **Trigger** | Airflow schedule (cron) | Continuous, always-on |
| **Compute** | AWS Glue (managed Spark) | EMR (Spark Structured Streaming) |
| **Cadence** | Daily at 00:00 & 05:00 UTC | 30-second micro-batches |
| **Data** | Vehicle registry, assignments, fuel, maintenance | Live GPS telemetry |
| **Output** | S3 Gold + PostgreSQL (via staging) | S3 Gold + PostgreSQL (direct) |
| **State** | Stateless — Delta ACID | Stateful — Redis strike counts |

---

## 4. Infrastructure

| Component | Technology | Role |
|---|---|---|
| **EC2 #1** | t3.medium (Amazon Linux 2) | Hosts Airflow scheduler + stores Glue job scripts |
| **EC2 #2** | t3.medium (Amazon Linux 2) | Hosts PostgreSQL 15 — the reporting database |
| **EMR Cluster** | Spark 3.5 on YARN | Runs all three streaming jobs + Kafka broker + Redis |
| **AWS Glue** | Managed PySpark | Executes silver and gold batch ETL jobs |
| **S3 Bronze Bucket** | `ttn-de-bootcamp-bronze-us-east-1` | Raw CSVs, bad data quarantine, DQ reports |
| **S3 Silver Bucket** | `ttn-de-bootcamp-silver-us-east-1` | Cleaned Parquet + Delta tables |
| **S3 Gold Bucket** | `ttn-de-bootcamp-gold-us-east-1` | Business-logic Delta tables, streaming checkpoints |
| **Apache Kafka** | v3.7, 6 partitions | Message broker on EMR — bronze and silver telemetry topics |
| **Redis** | v6, AOF persistence | In-memory strike counter and driver state store on EMR |
| **Power BI** | Desktop / Service | Reporting layer, connects directly to PostgreSQL |

---

## 5. Data Sources

| Asset | Format | Frequency | Description |
|---|---|---|---|
| **Vehicle Registry** | CSV | Daily @ 00:00 UTC | Master list — VIN, model, mfg year, fuel type, baseline km/liter |
| **Vehicle Assignment** | CSV (incremental) | Daily @ 00:00 UTC | Driver-vehicle pairings with daily rates and regions |
| **Maintenance Schedules** | CSV | Yearly @ Jan 1st | Scheduled downtime dates per VIN — used to exclude from fuel audits |
| **Fuel Transactions** | CSV | Daily @ 05:00 UTC | Fuel quantity and odometer readings per vehicle per day |
| **Telemetry Stream** | JSON (Kafka) | Real-time | Live VIN, driver ID, speed, lat/long, event timestamp |
| **Restricted Zones** | JSON (static) | Ad-hoc | Bounding-box polygons defining no-go geographic areas |

### Injected Bad Data (by Design)

Every bronze generator deliberately injects ~2–5% invalid records to simulate real-world data quality issues:

| Field | Bad Values Injected |
|---|---|
| VIN | `null`, wrong length, special characters, all-alpha, all-numeric |
| Model | `"Unknown"`, `"N/A"`, `"Model X1"`, `"Model-Alpha"`, column-shifted numerics |
| mfg_year | `"Year2020"`, `"20XX"`, `"N/A"`, out-of-range integers |
| fuel_type | `"Diesl"`, `"Petrrol"`, `"Kerosene"`, column-shifted values |
| speed | `-10`, `999`, `"fast"`, `null` |
| lat / long | Out-of-range values, `null`, string literals |

This tests every validation gate in the silver layer and ensures quarantine routing works correctly end-to-end.

---

## 6. Pipeline — Layer by Layer

---

### Bronze Layer — Raw Data Generation

**Location:** `bronze/`

Bronze generators are Python scripts executed directly by Airflow's `PythonOperator` on EC2 #1. They simulate upstream source systems by generating realistic (but intentionally imperfect) datasets and uploading them to S3.

| Script | Records Generated | Upload Target |
|---|---|---|
| `bronze_vehicle_registry.py` | ~10,000 vehicles | `s3://bronze/.../vehicle_registry/` |
| `bronze_vehicle_assignment.py` | ~10,000 assignments | `s3://bronze/.../vehicle_assignment/` |
| `bronze_maintenance_schedules.py` | ~150,000 schedules | `s3://bronze/.../maintenance_schedules/` |
| `bronze_fuel_transactions.py` | ~20,000 transactions | `s3://bronze/.../fuel_transactions/` |

Each generator reads from the previously processed silver layer (e.g. assignment generator reads valid VINs from silver registry) to ensure referential integrity in the generated data.

---

### Silver Layer — Cleaning & Validation

**Location:** `silver/`  
**Compute:** AWS Glue (managed PySpark)  
**Triggered by:** Airflow `GlueJobOperator` after S3 sensors confirm bronze files landed

Each silver job follows the same pattern:

```
Read raw CSV (all StringType) 
    → Pre-validation (Python UDF — reject structurally broken records)
    → Transformations (normalize, parse, deduplicate)
    → Post-validation (Python UDF — reject records that failed transformation)
    → Audit log (row counts: raw / clean / quarantine)
    → Write bad records → S3 bronze bad_data/ (CSV)
    → Run AWS Glue Data Quality (12 rules → JSON report to S3)
    → Write clean records → S3 silver (Parquet, partitioned by year/month/date)
```

#### `silver_vehicle_registry.py` — The Master Dimension

The most complex silver job. Cleans the vehicle registry which every other job depends on.

**Key transformations:**

| Step | What It Does |
|---|---|
| `initial_casing()` | Trims all columns, uppercases VIN, initcap model and fuel_type |
| `clean_vin()` | Nullifies VINs not matching `^(?=.*[A-Z])(?=.*[0-9])[A-Z0-9]{8}$` |
| `clean_model()` | Normalizes spacing, detects placeholder names (`"Unknown"`, `"Model X1"`, abbreviations `UM/NA/TBD`), removes special characters |
| `clean_mfg_year()` | 3-tier parser: direct cast → regex extract `(20\d{2})` → word-to-number |
| `clean_fuel_type()` | Fuzzy character matching (90% threshold) to canonical `["Diesel","Petrol","Cng","Lng"]` |
| `clean_baseline_kmpl()` | Regex extracts numeric portion, validates 2.0–60.0 km/liter range |
| `deduplicate()` | Highest completeness score wins per VIN (window function) |

**Validation gates (pre and post transformation):**

```
PRE-VALIDATION checks:          POST-VALIDATION checks:
  vin: null / wrong length        vin: must have ≥1 letter AND ≥1 digit
  vin: invalid characters         mfg_year: must be 2020–2025
  model: null / column shift      fuel_type: must be in canonical list
  fuel_type: null / column shift  baseline_kmpl: must be 2.0–60.0
  mfg_year: null                  model: must not be null post-clean
  baseline_kmpl: non-numeric
```

#### `silver_vehicle_assignment.py`

Processes driver-vehicle assignment records. Converts Unix timestamps to dates, validates region codes, normalizes daily rates, and handles driver ID format enforcement. Writes Delta format to allow the Gold SCD2 job to perform incremental reads by `ingested_date`.

#### `silver_maintenance.py`

Processes 150,000+ maintenance schedule records (yearly upload). Normalizes 14 service type categories using fuzzy matching. Excludes weekends automatically. Used by the fuel efficiency audit to exclude vehicle downtime days from consumption calculations.

#### `silver_fuel_transactions.py`

Validates fuel transaction records including odometer readings. Deduplicates by `transaction_id`. Writes Delta format partitioned by date for efficient joins in the gold fuel audit.

---

### Gold Layer — Business Logic

**Location:** `gold/`  
**Compute:** AWS Glue (managed PySpark)  
**Output:** Delta Lake on S3 + PostgreSQL staging tables

#### `gold/asset_history_scd2.py` — SCD Type 2 Driver History

The most critical gold job. Maintains a complete historical record of every driver-vehicle assignment.

**SCD Type 2 Implementation:**

```
New Assignment Arrives (Silver):
  VIN-100 | DRV-002 | 2026-04-15 | $550

Current Gold State:
  VIN-100 | DRV-001 | 2026-01-01 | NULL | IN-TRANSIT

After SCD2 Processing:
  VIN-100 | DRV-001 | 2026-01-01 | 2026-04-15 | ARCHIVED  ← closed
  VIN-100 | DRV-002 | 2026-04-15 | NULL       | IN-TRANSIT ← opened
```

**Conflict Resolution — Highest Rate Wins:**

When duplicate records arrive for the same VIN on the same start date, a window function partitioned by `(vin, start_date)` ordered by `daily_rate DESC` selects only the top-ranked record. Record B (rate $600) beats Record A (rate $400) and is ingested; Record A is discarded.

**The Merge Algorithm:**

1. Identify affected VINs (those in today's incoming batch)
2. Extract their full existing history from Gold
3. Union existing history + new incoming records
4. Re-run conflict resolution on the combined set
5. Rebuild the complete SCD2 timeline using `lead()` window function
6. **Delete** all existing Gold records for affected VINs (Delta merge)
7. **Append** the freshly rebuilt timeline

**Post-write Validation:**
- No duplicate `(vin, start_date)` pairs
- No VIN with more than one `IN-TRANSIT` record
- No record where `end_date < start_date`

#### `gold/active_fleet_snapshot.py`

Runs daily at 05:00 UTC. Reads the Gold SCD2 table for all `IN-TRANSIT` records, joins with the silver vehicle registry for model names, and produces a count of active vehicles grouped by model.

```sql
-- Output sample
model               | no_of_active_vehicles | snapshot_time
Freightliner M2     | 122                   | 2026-04-15 05:00:00
Volvo VNL           | 45                    | 2026-04-15 05:00:00
Isuzu N-Series      | 89                    | 2026-04-15 05:00:00
```

#### `gold/fuel_efficiency_audit.py`

Identifies vehicles with abnormal fuel consumption. Calculates actual km/liter per vehicle per day and compares against the model-specific baseline.

**Flagging Logic:**
```
baseline_kmpl (from vehicle registry, per model)
threshold     = baseline_kmpl × 0.88   (12% below baseline)

actual_kmpl   = (today_odometer - yesterday_odometer) / fuel_liters_consumed

FLAGGED if actual_kmpl < threshold
```

**Critical Exclusions (as per BRD):**
- Weekends (Saturday / Sunday) are excluded
- Days where the vehicle appears in `maintenance_schedules` are excluded
- These exclusions prevent penalizing drivers for fuel consumed while idling at a workshop

---

### Streaming Pipeline — Real-Time Telemetry

**Location:** `streaming/`  
**Compute:** EMR Cluster (Spark Structured Streaming + Kafka + Redis)  
**Always running** — three concurrent long-lived processes

#### Flow

```
Gold SCD2 Table (S3)  ←── refreshed every 5 minutes
         │
         ▼
[1] bronze_telemetry_producer.py
    • Reads all IN-TRANSIT VIN-driver-rate pairs
    • Generates 5 telemetry events per vehicle per cycle
    • Injects ~2% bad data (null VINs, invalid speeds, out-of-range coords)
    • Publishes JSON → Kafka: omniroute.telemetry.bronze
    • VIN used as Kafka partition key (preserves per-vehicle ordering)
         │
         ▼  (every 30 seconds)
[2] silver_telemetry_cleaner.py
    • Reads Kafka bronze topic
    • Parses all 7 fields as StringType (raw preservation)
    • Validates: VIN regex | driver_id regex | speed 0-250 | lat -90/90 | long -180/180 | timestamp parseable | base_rate > 0
    • Valid   → re-serialized JSON → Kafka: omniroute.telemetry.silver
    • Invalid → S3 bronze bad_data/telemetry_stream/ (Parquet, partitioned by date)
    • Checkpoint: s3://.../checkpoints/silver/
         │
         ▼  (every 30 seconds)
[3] gold_telemetry_violations_status.py
    • Reads Kafka silver topic
    • 10-minute watermark for late data
    • Spatial join (broadcast) with restricted_zones.json
    • Flags: speed > 110 km/h OR coordinates inside any restricted zone bounding box
    • Deduplicates on (vin, event_timestamp)
    • Idempotency: Redis setnx per event — if already processed, skip
    • Updates Redis: strike_count++, adjusted_rate, status per driver per month
    • Suspends driver at strike_count = 10 (status → SUSPENDED, rate → $0)
    • Writes → S3 Gold Delta (driver_violation_events, driver_safety_status)
    • Writes → PostgreSQL (public.driver_safety_events, public.driver_safety_status)
    • Checkpoint: s3://.../checkpoints/gold/
```

#### Telemetry Event Schema

```json
{
  "vin":             "A1B2C3D4",
  "driver_id":       "DRV_20260508100",
  "speed":           127,
  "lat":             28.6139,
  "long":            77.2090,
  "event_timestamp": "2026-05-08T10:23:45Z",
  "base_rate":       650.0
}
```

#### Penalty System

| Condition | Action |
|---|---|
| 1 safety strike | Deduct 5% from base_rate → `current_adjusted_rate` |
| 10 strikes | Status → `SUSPENDED`, rate → $0.00 |
| 1st of month, 05:00 UTC | Reset strikes to 0, restore rate (non-suspended drivers only) |
| Suspended driver | Excluded from monthly cooldown permanently |

#### Redis State Structure (per driver per month)

```
Key:   driver_safety:DRV_12345:2026-05
Value: {
  driver_id:             "DRV_12345"
  month:                 "2026-05"
  base_rate:             650.0
  strike_count:          3
  current_adjusted_rate: 617.5
  status:                "ACTIVE"
  zone_sk:               "High_Risk_Pass_A"
}
```

#### Kafka Topics

| Topic | Partitions | Purpose |
|---|---|---|
| `omniroute.telemetry.bronze` | 6 | Raw, dirty telemetry events from producer |
| `omniroute.telemetry.silver` | 6 | Validated, clean events passed by silver cleaner |

---

## 7. Airflow Orchestration

**Two DAGs** run on EC2 #1, both with `catchup=True` for backfill support and `max_active_runs=1` to prevent concurrent execution.

### DAG 1 — `omni_route_midnight_batch_pipeline`
**Schedule:** `0 0 * * *` (00:00 UTC daily)

```
bronze_gen_vehicle_registry
        │
        ▼
sense_vehicle_registry (S3KeySensor)
        │
        ▼
silver_vehicle_registry (Glue)
        │
        ▼
bronze_gen_vehicle_assignment ──────────────────────────┐
        │                                                │
        ▼                                                │
sense_vehicle_assignment (S3KeySensor)                  │
        │                                                │
        ▼                                                │
silver_vehicle_assignment (Glue)                        │
        │                                                │
        ├──────────────────────────────────┐             │
        │                                  ▼             │
        │                         check_jan_first        │
        │                        (ShortCircuitOperator)  │
        │                                  │             │
        │                                  ▼             │
        │                    bronze_gen_maintenance_schedules
        │                                  │
        │                                  ▼
        │                    sense_maintenance_schedules (S3KeySensor)
        │                                  │
        │                                  ▼
        │                    silver_maintenance_schedules (Glue)
        │
        ▼
gold_asset_history_scd2 (Glue)
        │
        ▼
report_fleet_assignment_history (SQL upsert staging → public)
        │
        ▼
      end_dag_1
```

> **Note:** `check_jan_first` is a `ShortCircuitOperator` — the entire maintenance branch is skipped every day except January 1st, when a new yearly maintenance schedule is uploaded.

### DAG 2 — `omni_route_morning_batch_pipeline`
**Schedule:** `0 5 * * *` (05:00 UTC daily)

```
bronze_gen_fuel_transactions
        │
        ▼
sense_bronze_fuel_transactions (S3KeySensor)
        │
        ▼
silver_fuel_transactions (Glue)
        │
        ├──────────────────────────────────┐
        │                                  │
        ▼                                  ▼
sense_silver_fuel_transactions     sense_silver_vehicle_registry
sense_silver_vehicle_registry      sense_asset_history_scd2
sense_silver_maintenance_schedules         │
        │                                  ▼
        ▼                         gold_active_fleet_snapshot (Glue)
gold_fuel_efficiency_audit (Glue)          │
        │                                  ▼
        ▼                         report_active_fleet_snapshot (SQL)
report_fuel_efficiency_audit (SQL)         │
        │                                  │
        └──────────────┬────────────────────┘
                       ▼
            report_safety_compliance (SQL)
                       │
            check_first_of_month (ShortCircuitOperator)
                       │  (only on 1st)
                       ▼
            report_monthly_rate_deduction (SQL)
                       │
                       ▼
                    end_dag
```

**S3KeySensors** throughout both DAGs use `mode="reschedule"` — workers release their slot while waiting for files, preventing slot exhaustion.

---

## 8. Database Schema

**Host:** PostgreSQL 15 on EC2 #2  
**Database:** `report`  
**Two schemas:** `public` (live reporting) and `staging` (Glue writes here first, Airflow promotes to public)

### Public Tables

```sql
-- Core dimension — full driver-vehicle assignment history
asset_history_scd2
  (vin, driver_id, start_date, end_date, daily_rate, status, region)
  PK: (vin, start_date)

-- Daily fleet count by model
active_fleet_snapshot
  (model, snapshot_time, no_of_active_vehicles)
  PK: (model, snapshot_time)

-- Daily fuel efficiency audit results
fuel_efficiency_audit
  (vin, model, audit_date, km_per_liter, baseline_kmpl, status)
  PK: (vin, audit_date)

-- Monthly driver strike and rate status (from streaming)
driver_safety_status
  (driver_id, month, zone_sk, base_rate, strike_count, current_adjusted_rate, status)
  PK: (driver_id, month)

-- Individual violation events (from streaming, append-only)
driver_safety_events
  (driver_id, vin, event_timestamp, zone_sk, speed, lat, long, is_speed_violation, is_restricted_zone_breach)
  PK: (vin, event_timestamp)

-- Daily safety KPI snapshot (truncated and rewritten daily)
safety_compliance_summary
  (total_violations_daily, top_ten_drivers_by_strikes, restricted_zone_breaches, speed_violations)

-- Monthly payroll impact report (truncated and rewritten monthly)
monthly_driver_deduction_report
  (driver_id, total_strikes, total_rate_deduction, final_payable_daily_rate, status)
  PK: driver_id
```

### Write Strategies by Table

| Table | Writer | Strategy |
|---|---|---|
| `asset_history_scd2` | Airflow SQL | `ON CONFLICT (vin, start_date) DO UPDATE` |
| `active_fleet_snapshot` | Airflow SQL | `ON CONFLICT (model, snapshot_time) DO UPDATE` |
| `fuel_efficiency_audit` | Airflow SQL | `DELETE WHERE audit_date = today` then `INSERT` |
| `driver_safety_events` | EMR Spark | Direct `JDBC append` |
| `driver_safety_status` | EMR Spark | Direct `JDBC append` with `dropDuplicates(driver_id, month)` |
| `safety_compliance_summary` | Airflow SQL | `TRUNCATE` then `INSERT` |
| `monthly_driver_deduction_report` | Airflow SQL | `TRUNCATE` then `INSERT` (1st of month only) |

---

## 9. Reporting & Dashboards

All Power BI dashboards connect directly to the PostgreSQL `report` database on EC2 #2.

### Active Fleet Overview
> Source: `public.active_fleet_snapshot`

Real-time count of IN-TRANSIT vehicles by model, refreshed daily at 05:00 UTC. Gives operations leadership an at-a-glance view of fleet utilization across all vehicle types.

![Active Fleet Overview](Active_fleet_overview.jpeg)

---

### Assignment History
> Source: `public.asset_history_scd2`

Full SCD Type 2 history of every driver-vehicle assignment. Enables driver audits, legal investigations, and historical payroll validation. Filters by VIN, driver, region, and date range.

![Assignment History](Assignment%20History.jpeg)

---

### Fuel Efficiency Summary
> Source: `public.fuel_efficiency_audit`

Daily audit results per vehicle showing actual vs. baseline km/liter. FLAGGED vehicles are highlighted. Excludes weekends and maintenance days as per BRD requirements.

![Efficiency Summary](Efficiency_summary.jpeg)

---

### Flagged Vehicles
> Source: `public.fuel_efficiency_audit` (FLAGGED status only)

Drills into vehicles that exceeded the 12% fuel consumption threshold. Supports cost control investigations and maintenance planning.

![Flagged Vehicles](Flagged_vehicles.jpeg)

---

### Monthly Rate Reduction Report
> Source: `public.monthly_driver_deduction_report`  
> Generated: 1st of every month at 05:00 UTC

Finance-facing report showing total strikes per driver, total rate deductions, final payable daily rate, and suspension status. Input for payroll processing.

![Monthly Rate Reduction](Monthly_Rate_reduction.jpeg)

---

## 10. Key Design Decisions

### All Bronze Fields Read as StringType
Every silver job reads raw CSV columns as `StringType` before any casting. This preserves the exact original garbage value in the quarantine record, giving analysts full visibility into what arrived. Casting directly would silently convert `"fast"` to `null`, destroying the audit trail.

### Staging → Public Promotion Pattern
Glue jobs write to `staging.*` tables, not `public.*`. Airflow then promotes staging to public using upsert SQL. This two-step approach means a failed or partial Glue job never corrupts the live reporting tables that Power BI is reading.

### SCD2 Delete + Rebuild (Not Merge Update)
When new assignments arrive, the entire timeline for affected VINs is deleted from Gold and rebuilt from scratch (existing history + new records, re-sorted using `lead()`). This is necessary because end dates are computed from the next assignment's start date — adding one row can change multiple rows in the timeline. A simple `whenMatchedUpdate` cannot handle this.

### Redis for Streaming State
PostgreSQL is too slow for per-event state updates happening every 30 seconds across thousands of drivers. Redis keeps strike counts in memory with O(1) `hgetall`/`hset` per event. PostgreSQL receives a snapshot every micro-batch — fast enough for reporting without blocking the stream.

### Idempotency via Redis `setnx`
The Gold streaming job uses `setnx(event_key, "1")` before processing each event. `setnx` ("set if not exists") returns False if the key already existed — meaning the event was already processed in a previous batch. This prevents double-counting strikes if a Spark micro-batch is replayed after failure. Keys expire after 60 days.

### VIN as Kafka Partition Key
All telemetry events for the same vehicle are published to the same Kafka partition using the VIN as the message key. This guarantees chronological ordering of events per vehicle in the consumer, which is essential for correct violation sequencing.

### Dynamic Partition Overwrite
Silver and Gold batch jobs use `spark.sql.sources.partitionOverwriteMode = dynamic` with `mode("overwrite")`. Without this, a daily write would delete the entire historical table and replace it with only today's data. Dynamic mode overwrites only the specific date partition being written, leaving all other dates intact.

### `ShortCircuitOperator` for Conditional Branches
The maintenance schedule ingestion (yearly) and monthly deduction report (monthly) use Airflow's `ShortCircuitOperator` to skip entire downstream branches when the date condition isn't met. This keeps DAGs clean and avoids writing conditional logic inside individual task callables.

---

## 11. Project Structure

```
Omniroute-main/
│
├── bronze/                          # Raw data generators (run by Airflow PythonOperator)
│   ├── bronze_vehicle_registry.py   # Generates ~10k vehicle records with bad data injection
│   ├── bronze_vehicle_assignment.py # Generates driver-vehicle assignments (incremental)
│   ├── bronze_maintenance_schedules.py # Generates yearly maintenance schedules
│   └── bronze_fuel_transactions.py  # Generates daily fuel transaction logs
│
├── silver/                          # AWS Glue cleaning and validation jobs
│   ├── silver_vehicle_registry.py   # Master dimension — VIN, model, fuel type, baseline kmpl
│   ├── silver_vehicle_assignment.py # Driver assignments — timestamps, regions, rates
│   ├── silver_maintenance.py        # Maintenance schedules — service type normalization
│   └── silver_fuel_transactions.py  # Fuel transactions — dedup, odometer validation
│
├── gold/                            # AWS Glue business logic jobs
│   ├── asset_history_scd2.py        # SCD Type 2 driver-vehicle history with conflict resolution
│   ├── active_fleet_snapshot.py     # Daily IN-TRANSIT vehicle count by model
│   └── fuel_efficiency_audit.py     # Flag vehicles exceeding 12% fuel consumption threshold
│
├── streaming/                       # EMR Spark Structured Streaming (always-on)
│   ├── bronze_telemetry_producer.py # Reads Gold SCD2, publishes telemetry to Kafka bronze topic
│   ├── silver_telemetry_cleaner.py  # Validates 7 fields, routes clean→silver topic, bad→S3
│   ├── gold_telemetry_violations_status.py # Detects violations, manages Redis state, writes PG
│   ├── bronze_restricted_zones.py   # Uploads restricted_zones.json to S3 static prefix
│   ├── bootstrap_kafka_redis.sh     # EMR bootstrap — installs and configures Kafka + Redis
│   ├── run_bronze.sh                # spark-submit command for telemetry producer
│   ├── run_silver.sh                # spark-submit command for silver cleaner
│   └── run_gold.sh                  # spark-submit command for gold violations job
│
├── dags/                            # Airflow DAG definitions
│   ├── batch_midnight_dag.py        # 00:00 UTC — registry, assignment, SCD2, maintenance
│   └── batch_morning_dag.py         # 05:00 UTC — fuel, fleet snapshot, audit, reports
│
├── utils/
│   └── db_ddl.sql                   # Complete PostgreSQL schema — public + staging tables
│
├── *.jpeg                           # Power BI dashboard screenshots
└── README.md
```

---

<div align="center">

**Built with Apache Spark · Delta Lake · Apache Kafka · Apache Airflow · AWS Glue · EMR · PostgreSQL · Redis · Power BI**

*OmniRoute Smart Logistics Engine — Real-time fleet intelligence at scale*

</div>
