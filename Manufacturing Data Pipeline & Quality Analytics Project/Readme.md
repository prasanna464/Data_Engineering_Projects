# Manufacturing Data Pipeline & Quality Analytics

An end-to-end manufacturing data engineering project built with **Databricks, PySpark, Delta Lake, Lakeflow Spark Declarative Pipelines (SDP), Databricks Workflows, and Databricks AI/BI Dashboards**.

The project integrates machine, production, quality inspection, and machine downtime data from four CSV files. It uses the Medallion Architecture to ingest raw data, cleanse and validate records, create manufacturing analytics datasets, orchestrate processing, and present insights through a dashboard.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Business Problem](#business-problem)
- [Objectives](#objectives)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Source Datasets](#source-datasets)
- [Dataset Relationships](#dataset-relationships)
- [Medallion Architecture](#medallion-architecture)
- [Pipeline Orchestration](#pipeline-orchestration)
- [Dashboard](#dashboard)
- [Business Questions](#business-questions)
- [Project Structure](#project-structure)
- [Setup and Execution](#setup-and-execution)
- [Key Learnings](#key-learnings)
- [Conclusion](#conclusion)

## Project Overview

A manufacturing company operates multiple factories and production lines. It collects information about machines, production activities, quality inspections, and machine downtime in four separate CSV files.

This project builds a repeatable data pipeline to:

1. Ingest the four source CSV files into Databricks.
2. Preserve original source records in the Bronze layer.
3. Clean, standardize, and validate data in the Silver layer.
4. Separate valid and rejected records with validation reasons.
5. Create Gold analytics tables for production, machine performance, quality, and downtime.
6. Orchestrate processing with Databricks Workflows.
7. Deliver manufacturing insights through a Databricks AI/BI Dashboard.

## Business Problem

Manufacturing operational data is stored in separate files. Production teams may need to combine these files manually to understand production output, machine performance, product quality, and downtime. Missing identifiers, duplicate records, inconsistent information, invalid quantities, dates, timestamps, and downtime durations can make reporting unreliable.

The objective is to establish a structured pipeline that prepares reliable records for manufacturing analytics.

## Objectives

- Ingest four manufacturing CSV files into Databricks.
- Preserve source data and ingestion metadata in Bronze.
- Clean and standardize operational data in Silver.
- Apply data-quality validation rules to all four datasets.
- Separate valid and rejected records with rejection reasons.
- Create four Gold analytics tables.
- Build a Lakeflow Spark Declarative Pipeline.
- Orchestrate execution using Databricks Workflows.
- Build an AI/BI Dashboard for production, machine, quality, and downtime analysis.

## Architecture

### End-to-End Solution Architecture

![Solution Architecture](Assets/Solution_architecture.png)

### Medallion Architecture

![Medallion Architecture](Assets/Medallion_architecture.png)

```text
machines.csv
production.csv
quality_inspections.csv
machine_downtime.csv
        |
        v
Unity Catalog Volume - Landing
        |
        v
BRONZE
bronze_machines
bronze_production
bronze_quality_inspections
bronze_machine_downtime
        |
        v
SILVER
Cleansing + Standardization + Type Conversion
        |
        +-----------------------------+
        |                             |
        v                             v
   Valid Records               Rejected Records
        |                      + Validation Reasons
        v
GOLD
        |
        +--------------------+--------------------+
        |                    |                    |
        v                    v                    v
Daily Production     Machine Performance    Quality Analysis
        |
        v
Downtime Analysis
        |
        v
Databricks AI/BI Dashboard
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks | Cloud data engineering and analytics platform |
| Python / PySpark | Data transformation and processing |
| Apache Spark | Distributed data processing |
| Delta Lake | Storage format for pipeline tables |
| Auto Loader (`cloudFiles`) | Incremental ingestion of CSV files |
| Unity Catalog Volumes | Source file landing location |
| Lakeflow Spark Declarative Pipelines | Declarative pipeline development and execution |
| Databricks Workflows | Task orchestration |
| Databricks AI/BI Dashboards | Interactive manufacturing reporting |

## Source Datasets

The project uses four CSV files.

### 1. `machines.csv`

| Column | Description |
|---|---|
| `machine_id` | Unique machine identifier |
| `machine_name` | Machine name |
| `factory_id` | Factory identifier |
| `factory_name` | Factory name |
| `production_line` | Production line |
| `machine_type` | Machine category |
| `installation_date` | Machine installation date |
| `machine_status` | Current machine status |
| `ideal_units_per_hour` | Expected production capacity per hour |

### 2. `production.csv`

| Column | Description |
|---|---|
| `production_id` | Production record identifier |
| `production_date` | Production date |
| `machine_id` | Machine identifier |
| `product_id` | Product identifier |
| `product_name` | Product name |
| `product_category` | Product category |
| `shift_name` | Production shift |
| `operator_id` | Operator identifier |
| `planned_minutes` | Planned production time |
| `downtime_minutes` | Downtime during production |
| `run_minutes` | Actual machine running time |
| `ideal_units` | Expected production units |
| `units_produced` | Actual production units |
| `production_start` | Production start timestamp |
| `production_end` | Production end timestamp |

### 3. `quality_inspections.csv`

| Column | Description |
|---|---|
| `inspection_id` | Inspection identifier |
| `production_id` | Related production identifier |
| `inspection_date` | Inspection date |
| `inspected_units` | Total inspected units |
| `defective_units` | Number of defective units |
| `good_units` | Number of accepted units |
| `defect_type` | Defect category |
| `inspector_id` | Inspector identifier |
| `inspection_result` | Inspection result |

### 4. `machine_downtime.csv`

| Column | Description |
|---|---|
| `downtime_id` | Downtime identifier |
| `production_id` | Related production identifier, where available |
| `machine_id` | Machine identifier |
| `downtime_start` | Downtime start timestamp |
| `downtime_end` | Downtime end timestamp |
| `downtime_minutes` | Downtime duration |
| `downtime_reason` | Reason for downtime |
| `maintenance_required` | Whether maintenance is required |

## Dataset Relationships

![Dataset Relationships](Assets/Dataset_relationship.png)

The datasets are connected through machine and production identifiers:

- `machines.machine_id` → `production.machine_id`
- `production.production_id` → `quality_inspections.production_id`
- `production.production_id` → `machine_downtime.production_id`
- `machines.machine_id` → `machine_downtime.machine_id`

A machine can have multiple production and downtime records. A production record can have multiple quality inspection records.

## Medallion Architecture

### 1. Bronze Layer - Raw Ingestion

The Bronze layer preserves original source records before applying cleaning or transformation.

| Source File | Bronze Table |
|---|---|
| `machines.csv` | `bronze_machines` |
| `production.csv` | `bronze_production` |
| `quality_inspections.csv` | `bronze_quality_inspections` |
| `machine_downtime.csv` | `bronze_machine_downtime` |

Implementation details:

- Reads incoming CSV files using Spark Structured Streaming and Auto Loader (`cloudFiles`).
- Uses CSV headers to identify source columns.
- Keeps source columns as strings in the raw layer.
- Uses `pathGlobFilter` to select the required source file.
- Adds `ingestion_timestamp` and `source_file_name` for ingestion tracking and traceability.
- Stores the results as Delta streaming tables.

![Bronze Layer Pipeline](Assets/Bronze_layer_pipeline.png)

### 2. Silver Layer - Cleansing and Validation

For each source dataset, the Silver layer creates:
1. A validated staging dataset containing processed records and validation status.
2. A valid records dataset containing records that pass the rules.
3. A rejected records dataset containing failed records and their rejection reasons.

#### Standardization

| Field | Standardization |
|---|---|
| Text fields | Trim leading and trailing spaces |
| Machine name | Title case |
| Factory name | Title case |
| Product name | Title case |
| Product category | Title case |
| Shift name | Uppercase |
| Defect type | Title case |
| Downtime reason | Title case |
| Maintenance required | Convert to Boolean |

![Silver Layer Pipeline](Assets/Silver_layer_pipeline.png)

#### Machines validation

- `machine_id`, `machine_name`, and `factory_id` must not be empty.
- `installation_date` must be valid.
- `ideal_units_per_hour` must be non-negative.
- `machine_id` must be unique.

#### Production validation

- `production_id` and `machine_id` must not be empty.
- `production_date` must be valid.
- `units_produced` and `ideal_units` must be non-negative.
- Planned, run, and downtime minutes must be non-negative.
- Production timestamps must be valid.
- `production_end` must be later than `production_start`.
- `production_id` must be unique.

#### Quality inspection validation

- `inspection_id` and `production_id` must not be empty.
- `inspection_date` must be valid.
- `inspected_units` must be greater than zero.
- `defective_units` and `good_units` must be non-negative.
- `defective_units` must not exceed `inspected_units`.
- `inspected_units` must equal `defective_units + good_units`.
- `inspection_id` must be unique.

#### Machine downtime validation

- `downtime_id` and `machine_id` must not be empty.
- Downtime timestamps must be valid.
- `downtime_end` must be later than `downtime_start`.
- `downtime_minutes` must be non-negative.
- `maintenance_required` must be a recognized Boolean value.
- `downtime_id` must be unique.

#### Reusable validation logic

| Function | Purpose |
|---|---|
| `clean_text` | Trims spaces from selected text columns |
| `add_validation` | Applies validation rules and adds `validation_reason` and `record_status` |
| `add_duplicate_rule` | Identifies duplicate business keys |
| `add_rejection_metadata` | Adds `rejected_timestamp` to rejected records |

The `record_status` field identifies records as `VALID` or `REJECTED`. The `validation_reason` field captures the failed validation rules.

#### Silver tables

| Source | Valid Table | Rejected Table | Validated Staging Table |
|---|---|---|---|
| Machines | `silver_machines` | `silver_machines_rejected` | `silver_machines_validated` |
| Production | `silver_production` | `silver_production_rejected` | `silver_production_validated` |
| Quality inspections | `silver_quality_inspections` | `silver_quality_inspections_rejected` | `silver_quality_inspections_validated` |
| Machine downtime | `silver_machine_downtime` | `silver_machine_downtime_rejected` | `silver_machine_downtime_validated` |

**Data reconciliation:** For each source, Bronze records should equal valid Silver records plus rejected Silver records.

```text
Bronze Records = Valid Silver Records + Rejected Silver Records
```

### 3. Gold Layer - Manufacturing Analytics

The Gold layer contains aggregated, business-ready datasets built from validated Silver data.

![Gold Layer Pipeline](Assets/Gold_layer_pipeline.png)

| Gold Table | Purpose |
|---|---|
| `gold_daily_production` | Daily production analysis by date, factory, product, and category |
| `gold_machine_performance` | Machine-level production and performance analysis |
| `gold_quality_analysis` | Product quality, inspection, and defect analysis |
| `gold_downtime_analysis` | Machine downtime analysis by machine, factory, production line, and reason |

#### Key metrics

| Metric | Definition |
|---|---|
| Total Production | Sum of `units_produced` |
| Ideal Production | Sum of `ideal_units` |
| Output vs Ideal % | Actual units / ideal units × 100 |
| Total Production Runs | Count of production records |
| Total Run Minutes | Sum of `run_minutes` |
| Total Downtime | Sum of `downtime_minutes` |
| Defect Rate % | Defective units / inspected units × 100 |
| Good Units | Sum of `good_units` |

Percentage calculations are rounded to two decimal places and handle zero denominators.

#### Gold table details

**`gold_daily_production`**
- Joins valid production records with machine information using `machine_id`.
- Groups by production date, factory, product, and product category.
- Calculates produced units, ideal units, run minutes, downtime minutes, planned minutes, and production run count.
- Calculates output versus ideal production percentage.

**`gold_machine_performance`**
- Joins valid production records with machine information.
- Groups by machine, machine name, factory, production line, and machine type.
- Calculates production totals, ideal production, run time, downtime, production run count, and machine performance percentage.

**`gold_quality_analysis`**
- Joins quality inspection records with production information using `production_id`.
- Groups by product, category, defect type, and inspection result.
- Calculates inspected units, defective units, good units, inspection count, and defect rate percentage.

**`gold_downtime_analysis`**
- Joins downtime records with machine information using `machine_id`.
- Groups by machine, factory, production line, downtime reason, and maintenance requirement.
- Calculates total downtime minutes and downtime event count.

## Pipeline Orchestration

### Lakeflow Spark Declarative Pipelines

Bronze, Silver, and Gold dataset definitions are developed in Python for Lakeflow Spark Declarative Pipelines. Lakeflow SDP resolves dependencies and executes datasets in the required order.

![Solution Architecture](Assets/Solution_architecture.png)

### Databricks Workflows

The documented workflow is named `manufacturing_analytics_workflow` and is designed to:

1. Execute the Lakeflow SDP pipeline.
2. Run data validation checks, if a validation notebook is configured.
3. Confirm successful execution.

A validation notebook can check row counts across Bronze, valid Silver, and Gold tables. Rejected tables can also be included for complete reconciliation.

## Dashboard

The project uses a Databricks AI/BI Dashboard as the primary reporting layer. The dashboard design contains three pages.

### Page 1 - Production Overview

**KPIs**
- Total Units Produced
- Total Ideal Units
- Output vs Ideal %
- Total Production Runs

**Charts**
- Daily production trend
- Factory-wise production
- Product-wise production
- Product category production

**Dataset:** `gold_daily_production`

### Page 2 - Machine Performance

**KPIs**
- Total Machines
- Total Units Produced
- Total Run Minutes
- Total Downtime Minutes

**Charts**
- Machine-wise production
- Machine performance percentage
- Production line performance
- Machine-wise downtime

**Dataset:** `gold_machine_performance`

### Page 3 - Quality and Downtime

**KPIs**
- Total Inspected Units
- Total Defective Units
- Total Good Units
- Defect Rate %

**Charts**
- Defects by product
- Defect type distribution
- Downtime by reason
- Machine-wise downtime

**Datasets:** `gold_quality_analysis` and `gold_downtime_analysis`

### Dashboard filters

The dashboard design includes filters for production date, factory, product category, machine, production line, defect type, and downtime reason. Filters should be applied only to datasets containing the relevant fields.

### Dashboard screenshots

The following image links correspond to the dashboard filenames shown in the project documentation. If the filenames in your GitHub `Dashboard/` folder differ, update these paths accordingly.

![Production Overview Dashboard](Dashboard/Production%20Overview.png)

![Machine Performance Dashboard](Dashboard/Machine%20Performance.png)

![Quality and Downtime Dashboard](Dashboard/Quality%20%26%20Downtime%20Analysis.png)

## Business Questions

| Business Question | Dataset |
|---|---|
| How many units were produced? | `gold_daily_production` |
| What is actual output compared with ideal production? | `gold_daily_production` |
| Which factory produced the highest output? | `gold_daily_production` |
| Which product category contributes the most production? | `gold_daily_production` |
| Which machine produced the highest output? | `gold_machine_performance` |
| Which machines have the highest downtime? | `gold_machine_performance` / `gold_downtime_analysis` |
| What is the overall defect rate? | `gold_quality_analysis` |
| Which defect type occurs most frequently? | `gold_quality_analysis` |
| Which products have the highest defective units? | `gold_quality_analysis` |
| What are the major reasons for downtime? | `gold_downtime_analysis` |
| How many records were rejected? | Silver rejected tables |
| How much source data was successfully processed? | Bronze and Silver reconciliation |

## Project Structure

The structure below follows the folders and filenames visible in the GitHub repository screenshot.

```text
Manufacturing Data Pipeline & Quality Analytics Project/
│
├── Assets/
│   ├── Bronze_layer_pipeline.png
│   ├── Dataset_relationship.png
│   ├── Gold_layer_pipeline.png
│   ├── Medallion_architecture.png
│   ├── Silver_layer_pipeline.png
│   └── Solution_architecture.png
│
├── Dashboard/
│   ├── Machine Performance.png
│   ├── Production Overview.png
│   └── Quality & Downtime Analysis.png
│
├── Data/
│   ├── machine_downtime.csv
│   ├── machines.csv
│   ├── production.csv
│   └── quality_inspections.csv
│
├── Docs/
│   └── End-to-End Manufacturing Data Pipeline & Quality Analytics...
│
├── ETL_Pipeline/
│   ├── Bronze_manufacturing.py
│   ├── Silver_manufacturing.py
│   ├── gold_daily_production.py
│   ├── gold_downtime_analysis.py
│   ├── gold_machine_performance.py
│   └── gold_quality_analysis.py
│
└── README.md
```

## Setup and Execution

### 1. Create the Databricks objects

The documented environment uses:

| Configuration | Value |
|---|---|
| Catalog | `manufacturing` |
| Target schema | `default` |
| Source Volume schema | `manufacturing_schema` |
| Volume | `landing` |
| Landing path | `/Volumes/manufacturing/manufacturing_schema/landing/` |

Run the following SQL in Databricks:

```sql
CREATE CATALOG IF NOT EXISTS manufacturing;

CREATE SCHEMA IF NOT EXISTS manufacturing.default;

CREATE SCHEMA IF NOT EXISTS manufacturing.manufacturing_schema;

CREATE VOLUME IF NOT EXISTS
manufacturing.manufacturing_schema.landing;
```

### 2. Upload the source files

Upload these four CSV files into the landing Volume:

- `machines.csv`
- `production.csv`
- `quality_inspections.csv`
- `machine_downtime.csv`

### 3. Import the pipeline code

Import the Python files from `ETL_Pipeline/` into your Databricks workspace.

Configure the Lakeflow Spark Declarative Pipeline with:

- **Pipeline name:** Manufacturing Production & Quality Analytics
- **Language:** Python
- **Target catalog:** `manufacturing`
- **Target schema:** `default`

### 4. Run and validate

1. Start the Lakeflow SDP pipeline.
2. Confirm that all four Bronze tables are created.
3. Review valid and rejected Silver records.
4. Check Bronze-to-Silver reconciliation for each source.
5. Preview the four Gold analytics tables.
6. Configure the Databricks Workflow and optional validation task.
7. Build or open the AI/BI Dashboard using the Gold tables.

**Date and timestamp assumptions:** The documented implementation expects dates in `yyyy-MM-dd` format and timestamps in `yyyy-MM-dd HH:mm:ss` format. Update the parsing patterns in the pipeline code if the source files use different formats.

## Key Learnings

Through this project, I gained practical experience in:

- Designing an end-to-end manufacturing data pipeline using Medallion Architecture.
- Ingesting multiple CSV files with Databricks Auto Loader.
- Preserving raw source data and ingestion metadata.
- Building transformations with PySpark and Delta Lake.
- Implementing reusable data cleaning and validation logic.
- Detecting duplicate business keys and separating rejected records.
- Reconciling Bronze, valid Silver, and rejected Silver records.
- Creating Gold-layer production, machine, quality, and downtime analytics.
- Developing Lakeflow Spark Declarative Pipelines.
- Orchestrating pipeline execution using Databricks Workflows.
- Designing dashboard pages for operational and quality reporting.

## Conclusion

This project demonstrates how separate manufacturing datasets can be transformed into reliable, analytics-ready information using Databricks. The Bronze layer preserves source data, the Silver layer standardizes and validates operational records, and the Gold layer provides aggregated datasets for production, machine performance, quality, and downtime analysis.

By combining Lakeflow Spark Declarative Pipelines, Databricks Workflows, and AI/BI Dashboards, the project establishes a repeatable workflow from raw CSV ingestion to manufacturing analytics.

---

**Project:** Manufacturing Production & Quality Analytics  
**Platform:** Databricks  
**Processing:** Python / PySpark  
**Storage:** Delta Lake  
**Architecture:** Medallion Architecture  
**Pipeline:** Lakeflow Spark Declarative Pipelines  
**Orchestration:** Databricks Workflows  
**Reporting:** Databricks AI/BI Dashboard
