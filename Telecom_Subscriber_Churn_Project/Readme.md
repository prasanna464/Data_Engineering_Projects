
# Telecom Subscriber Usage & Churn Analytics: End-to-End Data Engineering Project

An end-to-end telecom subscriber data engineering project built on **Azure Databricks Free Edition**, using **Lakeflow Spark Declarative Pipelines (Python)**, **PySpark**, and the **Medallion Architecture (Bronze → Silver → Gold)**.

This project transforms raw telecom subscriber, plan, usage, and customer support ticket data into trusted, business-ready analytical datasets through automated ingestion, data cleaning, deduplication, validation, rejected-record management, business aggregations, and data-quality reconciliation.

The Gold layer powers a four-page **Databricks AI/BI Dashboard** designed to analyze subscriber churn, customer usage patterns, revenue performance, and customer support operations.

---

## Table of Contents

- [Business Problem](#business-problem)
- [Project Objectives](#project-objectives)
- [Architecture](#architecture)
- [Pipeline Lineage](#pipeline-lineage)
- [Tech Stack](#tech-stack)
- [Dataset](#dataset)
- [Repository Structure](#repository-structure)
- [Layer Details](#layer-details)
- [Data Quality Rules](#data-quality-rules)
- [Reconciliation](#reconciliation)
- [Gold Business Analytics](#gold-business-analytics)
- [Dashboard](#dashboard)
- [How to Run](#how-to-run)
- [Business Requirements Coverage](#business-requirements-coverage)
- [Key Learnings](#key-learnings)
- [Future Improvements](#future-improvements)
- [License](#license)

---

## Business Problem

Telecommunication companies generate large volumes of customer-related data, including subscriber information, service plans, data consumption, voice usage, revenue, and customer support tickets.

However, raw operational data may contain duplicate subscriber records, missing values, inconsistent text formats, invalid plan information, incorrect dates, and inconsistent churn reasons.

These data-quality issues can affect business reporting and make it difficult for telecom management to identify customers at risk of leaving, understand usage patterns, analyze revenue, and monitor customer support performance.

Manual data cleaning and reporting are difficult to maintain and are not easily repeatable.

**Goal:** Build a managed, repeatable data engineering pipeline that preserves raw telecom data, standardizes and validates records, separates invalid records, and publishes trusted Gold datasets for business analytics and churn monitoring.

## Project Objectives

- Ingest raw telecom CSV datasets into Databricks using Auto Loader.
- Implement the Medallion Architecture using Lakeflow Spark Declarative Pipelines.
- Preserve raw source data and ingestion metadata in Bronze.
- Clean, standardize, and deduplicate records in Silver.
- Apply business validation rules to subscriber, plan, usage, and ticket datasets.
- Separate rejected records for data-quality monitoring.
- Build business-ready Gold materialized views.
- Track missing values, duplicates, rejected records, and reconciliation.
- Analyze subscriber churn, customer usage, revenue, and support tickets.
- Develop a four-page Databricks AI/BI Dashboard.

## Architecture

**Source CSV Files → Bronze → Silver → Gold → AI/BI Dashboard**

![Medallion Architecture](assets/architecture/medallion_architecture.png)

| Layer | Purpose | Key Actions |
|---|---|---|
| Bronze | Preserve source data | Auto Loader ingestion, raw data preservation, source metadata |
| Silver | Improve data quality | Type conversion, standardization, deduplication, validation, clean and rejected records |
| Gold | Support business analytics | Churn analysis, usage analytics, ticket summaries, churn-driver analysis |
| AI/BI Dashboard | Visualize business insights | KPI cards, interactive filters, charts, and business reporting |

## Pipeline Lineage

![Pipeline Lineage](assets/Pipeline_Lineage.png)

The pipeline contains 20 tables across the three Medallion layers.

| Layer | Object | Type | Description |
|---|---|---|---|
| Bronze | `bronze_plans` | Streaming Table | Raw telecom service plan records |
| Bronze | `bronze_subscribers` | Streaming Table | Raw subscriber information |
| Bronze | `bronze_usage` | Streaming Table | Raw subscriber usage records |
| Bronze | `bronze_tickets` | Streaming Table | Raw customer support ticket records |
| Silver | `silver_plans_validated` | Materialized View | Standardized and validated plan records |
| Silver | `silver_plans` | Materialized View | Valid plan records |
| Silver | `silver_plans_rejected` | Materialized View | Rejected plan records |
| Silver | `silver_subscribers_validated` | Materialized View | Standardized and validated subscriber records |
| Silver | `silver_subscribers` | Materialized View | Valid subscriber records |
| Silver | `silver_subscribers_rejected` | Materialized View | Rejected subscriber records |
| Silver | `silver_usage_validated` | Materialized View | Standardized and validated usage records |
| Silver | `silver_usage` | Materialized View | Valid usage records |
| Silver | `silver_usage_rejected` | Materialized View | Rejected usage records |
| Silver | `silver_tickets_validated` | Materialized View | Standardized and validated ticket records |
| Silver | `silver_tickets` | Materialized View | Valid ticket records |
| Silver | `silver_tickets_rejected` | Materialized View | Rejected ticket records |
| Gold | `gold_churn_summary` | Materialized View | Subscriber and churn KPIs |
| Gold | `gold_usage_summary` | Materialized View | Usage and revenue aggregations |
| Gold | `gold_ticket_summary` | Materialized View | Customer support ticket analytics |
| Gold | `gold_churn_drivers` | Materialized View | Churn analysis by plan, ticket, and network usage bands |

## Tech Stack

- **Cloud Platform:** Azure Databricks Free Edition
- **Data Engineering:** Lakeflow Spark Declarative Pipelines
- **Programming Language:** Python
- **Big Data Processing:** PySpark
- **Data Architecture:** Medallion Architecture
- **Data Ingestion:** Databricks Auto Loader
- **Storage Format:** Delta Lake
- **Data Governance:** Unity Catalog
- **Data Storage:** Unity Catalog Volumes
- **Data Transformation:** PySpark DataFrame API and Spark SQL
- **Analytics:** Databricks SQL
- **Visualization:** Databricks AI/BI Dashboards
- **Version Control:** Git and GitHub

## Dataset

**Project Dataset:** Telecom Subscriber Usage & Churn Analytics

The project uses four CSV source files:

| Dataset | Description | Bronze Records |
|---|---|---:|
| `plans.csv` | Telecom service plan information | 8 |
| `subscribers.csv` | Subscriber demographic and subscription information | 910 |
| `usage.csv` | Subscriber data, voice, SMS, and revenue usage | 4,787 |
| `tickets.csv` | Customer support ticket information | 1,293 |
| **Total** | | **6,998** |

### 1. Plans Dataset

Contains information about telecom subscription plans.

| Column | Description |
|---|---|
| `plan_id` | Unique plan identifier |
| `plan_name` | Telecom plan name |
| `plan_type` | PREPAID or POSTPAID |
| `monthly_fee` | Monthly subscription fee |
| `data_limit_gb` | Monthly data allowance in GB |
| `voice_limit_minutes` | Included voice minutes |
| `contract_months` | Contract duration in months |

### 2. Subscribers Dataset

Contains subscriber information and churn-related details.

| Column | Description |
|---|---|
| `subscriber_id` | Unique subscriber identifier |
| `subscriber_name` | Subscriber name |
| `gender` | Subscriber gender |
| `age` | Subscriber age |
| `region` | Subscriber geographical region |
| `plan_id` | Assigned telecom plan |
| `activation_date` | Subscription activation date |
| `subscriber_status` | ACTIVE or CHURNED |
| `churn_date` | Date when the subscriber churned |
| `churn_reason` | Reason for subscriber churn |

### 3. Usage Dataset

Contains customer usage and revenue information.

| Column | Description |
|---|---|
| `usage_id` | Unique usage record identifier |
| `subscriber_id` | Subscriber identifier |
| `usage_date` | Date of usage |
| `data_used_gb` | Data consumed in GB |
| `voice_minutes` | Voice minutes consumed |
| `sms_count` | Number of SMS messages |
| `dropped_calls` | Number of dropped calls |
| `revenue` | Revenue generated |

### 4. Tickets Dataset

Contains customer support and service complaint information.

| Column | Description |
|---|---|
| `ticket_id` | Unique support ticket identifier |
| `subscriber_id` | Subscriber identifier |
| `created_date` | Ticket creation date |
| `resolved_date` | Ticket resolution date |
| `category` | Support issue category |
| `priority` | Ticket priority |
| `status` | Ticket status |
| `resolution_hours` | Time taken to resolve the ticket |
| `escalated` | Whether the ticket was escalated |

**Source Location:** Unity Catalog Volume

```text
/Volumes/telecom/telecom_schema/landing/
```

**Initial Bronze Records:** 6,998 across four datasets.

## Repository Structure

```text
Telecom_Subscriber_Churn_Analytics/
│
├── 01_data_profiling/
│   └── data_profiling_queries.sql
│
├── 02_pipeline_source/
│   └── telecom_subscriber_churn_pipeline.py
│
├── 03_validation/
│   ├── bronze_validation.sql
│   ├── silver_validation.sql
│   └── gold_validation.sql
│
├── 04_documentation/
│   └── project_documentation.md
│
├── assets/
│   ├── architecture/
│   │   ├── medallion_architecture.png
│   │   └── pipeline_lineage.png
│   │
│   └── dashboard/
│       ├── Executive_Overview.png
│       ├── Subscriber_Churn_Analysis.png
│       ├── Usage_Revenue_Analysis.png
│       └── Customer_Support_Analysis.png
│
└── README.md
```

## Layer Details

### 1. Bronze Layer – Raw Data Ingestion

The Bronze layer ingests the four raw telecom CSV files from the Unity Catalog Volume using Databricks Auto Loader.

**Bronze Tables:**

- `bronze_plans`
- `bronze_subscribers`
- `bronze_usage`
- `bronze_tickets`

**Operations performed:**

- Streaming ingestion using `cloudFiles`.
- CSV ingestion with header support.
- Preserve original source columns.
- Capture source file path using `_metadata.file_path`.
- Capture ingestion timestamp using `current_timestamp()`.
- Maintain raw data for downstream transformations.

**Additional Columns:**

| Column | Description |
|---|---|
| `_rescued_data` | Captures data that cannot be parsed according to the inferred schema |
| `ingestion_timestamp` | Timestamp when the record was ingested |
| `source_file_name` | Original source file path |

**Bronze Record Counts:**

| Dataset | Records |
|---|---:|
| Plans | 8 |
| Subscribers | 910 |
| Usage | 4,787 |
| Tickets | 1,293 |
| **Total** | **6,998** |

### 2. Silver Layer – Data Cleaning and Validation

The Silver layer transforms raw Bronze records into standardized, validated, and rejected datasets.

Each source dataset has three Silver objects:

1. Validated dataset.
2. Clean dataset containing valid records.
3. Rejected dataset containing invalid records.

**Operations performed:**

- Standardize text using `TRIM()`, `UPPER()`, and `INITCAP()`.
- Convert date columns safely using `try_cast()`.
- Convert numeric columns safely.
- Handle missing and invalid values.
- Detect duplicate records using window functions.
- Apply business validation rules.
- Generate validation reasons for rejected records.
- Separate valid and rejected records.
- Add rejection timestamps for rejected records.

![Silver Layer Data Cleaning Steps](assets/architecture/silver_cleaning_steps.png)

**Silver Output:**

| Dataset | Bronze | Valid | Rejected |
|---|---:|---:|---:|
| Plans | 8 | 6 | 2 |
| Subscribers | 910 | 857 | 53 |
| Usage | 4,787 | 4,693 | 94 |
| Tickets | 1,293 | 1,239 | 54 |
| **Total** | **6,998** | **6,795** | **203** |

### 3. Gold Layer – Business Aggregation

The Gold layer contains four materialized views created from the validated Silver datasets.

| Gold View | Business Purpose |
|---|---|
| `gold_churn_summary` | Total, active, and churned subscribers with churn rate analysis |
| `gold_usage_summary` | Total data usage, voice minutes, SMS count, dropped calls, and revenue |
| `gold_ticket_summary` | Monthly ticket volume, ticket status, escalation, priority, and resolution metrics |
| `gold_churn_drivers` | Subscriber churn analysis by plan, ticket, and network usage bands |

These views provide structured, business-ready datasets for reporting and decision-making.

## Data Quality Rules

The Silver layer applies validation rules to maintain data accuracy and consistency.

### Plans Validation

| Rule | Condition | Action |
|---|---|---|
| Plan ID Validation | `plan_id` is NULL or blank | Reject record |
| Plan Name Validation | `plan_name` is NULL or blank | Reject record |
| Plan Type Validation | Plan type is not PREPAID or POSTPAID | Reject record |
| Monthly Fee Validation | Monthly fee is not greater than zero | Reject record |
| Data Limit Validation | Data limit is not greater than zero | Reject record |
| Voice Limit Validation | Voice minutes are negative or NULL | Reject record |
| Contract Validation | Contract duration is negative or NULL | Reject record |
| Duplicate Validation | Duplicate `plan_id` | Keep one record and reject duplicates |

### Subscribers Validation

| Rule | Condition | Action |
|---|---|---|
| Subscriber ID Validation | `subscriber_id` is NULL or blank | Reject record |
| Subscriber Name Validation | `subscriber_name` is NULL or blank | Reject record |
| Gender Validation | Gender is not MALE, FEMALE, or OTHER | Reject record |
| Region Validation | Region is missing | Reject record |
| Plan Validation | `plan_id` is missing | Reject record |
| Activation Date Validation | Invalid or future activation date | Reject record |
| Subscriber Status Validation | Status is not ACTIVE or CHURNED | Reject record |
| Churn Date Validation | Churn status and churn date are inconsistent | Reject record |
| Churn Reason Validation | Churn reason is not in the accepted list | Reject record |
| Duplicate Validation | Duplicate `subscriber_id` | Reject duplicate records |

**Churn Reason Standardization:**

| Source Value | Standardized Value |
|---|---|
| `NETWORK_QUALITY` | `NETWORK` |
| `COMPETITOR_OFFER` | `COMPETITOR` |
| `POOR_SERVICE` | `SERVICE` |
| `PRICE` | `PRICE` |
| `RELOCATION` | `RELOCATION` |

Unknown churn reasons such as `BORED` are rejected.

### Usage Validation

The usage dataset is checked for required identifiers, valid subscriber relationships, valid dates, and non-negative usage and revenue values.

### Tickets Validation

The ticket dataset is checked for required identifiers, valid subscriber relationships, ticket status, priority, dates, and valid resolution information.

## Reconciliation

The project validates record counts between Bronze and Silver to ensure that every source record is accounted for.

**Reconciliation Formula:**

```text
Bronze Total = Valid Records + Rejected Records
```

**Actual Reconciliation:**

```text
Plans:       8   = 6 + 2
Subscribers: 910 = 857 + 53
Usage:       4787 = 4693 + 94
Tickets:     1293 = 1239 + 54
```

| Dataset | Bronze Total | Valid | Rejected | Difference |
|---|---:|---:|---:|---:|
| Plans | 8 | 6 | 2 | 0 |
| Subscribers | 910 | 857 | 53 | 0 |
| Usage | 4,787 | 4,693 | 94 | 0 |
| Tickets | 1,293 | 1,239 | 54 | 0 |
| **Total** | **6,998** | **6,795** | **203** | **0** |

### Subscriber Validation Results

| Validation Reason | Rejected Records |
|---|---:|
| Duplicate Subscriber ID | 20 |
| Churn Status Mismatch | 8 |
| Missing Subscriber Name | 4 |
| Invalid Subscriber Status and Churn Status Mismatch | 4 |
| Invalid Churn Reason | 4 |
| Invalid Gender | 3 |
| Missing Plan ID | 3 |
| Missing Subscriber ID | 3 |
| Invalid Activation Date | 3 |
| Invalid Activation Date and Churn Status Mismatch | 1 |
| **Total Rejected** | **53** |

### Valid Subscriber Summary

| Metric | Count |
|---|---:|
| Total Valid Subscribers | 857 |
| Active Subscribers | 705 |
| Churned Subscribers | 152 |
| Churn Rate | 17.74% |

**Reconciliation Status: PASS**

All 6,998 Bronze records are accounted for as valid or rejected records across the four datasets.

## Gold Business Analytics

The Gold layer supports the following business and analytical requirements.

### 1. Subscriber Churn Analysis

- Total subscriber count.
- Active and churned subscriber counts.
- Overall churn rate.
- Churn rate by region.
- Churn rate by plan type.
- Churn rate by ticket band.
- Churn rate by network band.
- Churn-driver analysis.

**Validated Subscriber KPIs:**

| Metric | Value |
|---|---:|
| Total Subscribers | 857 |
| Active Subscribers | 705 |
| Churned Subscribers | 152 |
| Churn Rate | 17.74% |

**Regional Churn Rates:**

| Region | Churn Rate |
|---|---:|
| Chennai | 27.11% |
| Delhi | 14.13% |
| Mumbai | 12.12% |

### 2. Usage and Revenue Analysis

- Total data consumption in GB.
- Total voice minutes consumed.
- Total SMS messages.
- Total dropped calls.
- Total revenue generated.
- Usage and revenue performance.

**Validated Usage KPIs:**

| Metric | Value |
|---|---:|
| Total Data Usage | 271,904.86 GB |
| Total Voice Minutes | 2,290,063 |
| Total SMS Count | 466,706 |
| Total Dropped Calls | 12,155 |
| Total Revenue | ₹2,695,923.73 |

### 3. Customer Support Analysis

- Total support tickets.
- Open tickets.
- Resolved tickets.
- Escalated tickets.
- High-priority tickets.
- Average resolution hours.
- Ticket volume by category.
- Monthly support ticket trends.

**Validated Ticket KPIs:**

| Metric | Value |
|---|---:|
| Total Tickets | 1,239 |
| Open Tickets | 102 |
| Resolved Tickets | 1,022 |
| Escalated Tickets | 115 |
| High-Priority Tickets | 334 |

### 4. Churn Driver Analysis

The `gold_churn_drivers` view combines subscriber information with plan, usage, and support ticket insights.

It supports analysis of:

- Churn by plan type.
- Churn by customer support ticket frequency.
- Churn by network usage band.
- Active versus churned subscribers across customer segments.

**Churn Rate Formula:**

```sql
(churned_subscribers * 100.0) / total_subscribers
```

## Dashboard

The project uses four Gold materialized views as data sources for a four-page Databricks AI/BI Dashboard.

### Page 1 – Executive Overview

![Executive Overview](assets/dashboard/Executive_Overview.png)

Provides management with a high-level overview of telecom business performance through subscriber KPIs, churn rate, revenue, ticket volume, and subscriber distribution.

### Page 2 – Subscriber Churn Analysis

![Subscriber Churn Analysis](assets/dashboard/Subscriber_Churn_Analysis.png)

Analyzes subscriber churn patterns by plan type, ticket frequency, and network usage bands to identify customer segments with higher churn rates.

### Page 3 – Usage & Revenue Analysis

![Usage and Revenue Analysis](assets/dashboard/Usage_Revenue_Analysis.png)

Highlights customer data consumption, voice usage, SMS activity, dropped calls, and revenue performance.

### Page 4 – Customer Support Analysis

![Customer Support Analysis](assets/dashboard/Customer_Support_Analysis.png)

Monitors support ticket volume, ticket categories, open and resolved tickets, escalations, high-priority cases, and resolution performance.

The dashboard is designed to minimize duplicate KPI cards and visualizations, ensuring that each page provides distinct business insights.

## How to Run

### Step 1 – Create Unity Catalog Resources

Create the catalog and schemas in Databricks.

```sql
CREATE CATALOG IF NOT EXISTS telecom;

CREATE SCHEMA IF NOT EXISTS telecom.default;

CREATE SCHEMA IF NOT EXISTS telecom.telecom_schema;
```

### Step 2 – Create the Source Volume

```sql
CREATE VOLUME IF NOT EXISTS
telecom.telecom_schema.landing;
```

### Step 3 – Upload Source Datasets

Upload the four CSV files into the Unity Catalog Volume.

```text
/Volumes/telecom/telecom_schema/landing/
```

Required files:

```text
plans.csv
subscribers.csv
usage.csv
tickets.csv
```

### Step 4 – Create the Pipeline Source

Create the Python source file:

```text
telecom_subscriber_churn_pipeline.py
```

Add the Bronze, Silver, and Gold transformations using PySpark and Lakeflow Spark Declarative Pipelines.

### Step 5 – Configure the Lakeflow Pipeline

- Create a Lakeflow Spark Declarative Pipeline.
- Select the Python source file.
- Configure the target catalog as `telecom`.
- Configure the target schema as `default`.
- Verify that the source volume path is correct.

### Step 6 – Run the Pipeline

Run the pipeline to create all Bronze, Silver, and Gold tables.

Verify the tables under:

```text
telecom.default
```

### Step 7 – Validate Data Quality

Run validation queries to verify:

- Bronze record counts.
- Silver valid and rejected record counts.
- Duplicate subscriber records.
- Subscriber churn metrics.
- Usage and revenue totals.
- Customer support ticket metrics.
- Gold-layer aggregations.
- Bronze-to-Silver reconciliation.

### Step 8 – Build the AI/BI Dashboard

Add the four Gold tables as dashboard data sources:

```text
telecom.default.gold_churn_summary
telecom.default.gold_usage_summary
telecom.default.gold_ticket_summary
telecom.default.gold_churn_drivers
```

Create the four dashboard pages:

1. Executive Overview
2. Subscriber Churn Analysis
3. Usage & Revenue Analysis
4. Customer Support Analysis

## Business Requirements Coverage

| Business Requirement | Implemented Solution |
|---|---|
| Raw telecom data ingestion | Bronze streaming tables using Auto Loader |
| Subscriber data validation | Silver subscriber validation |
| Plan data validation | Silver plan validation |
| Usage data validation | Silver usage validation |
| Ticket data validation | Silver ticket validation |
| Duplicate management | Window functions and duplicate validation |
| Data standardization | PySpark transformations |
| Invalid record handling | Separate rejected datasets |
| Subscriber churn analysis | `gold_churn_summary` |
| Customer usage analytics | `gold_usage_summary` |
| Revenue analysis | `gold_usage_summary` |
| Customer support reporting | `gold_ticket_summary` |
| Churn-driver analysis | `gold_churn_drivers` |
| Data reconciliation | Bronze-to-Silver record reconciliation |
| Business visualization | Four-page Databricks AI/BI Dashboard |

## Key Learnings

- Implementing Medallion Architecture in Azure Databricks.
- Using Auto Loader for automated file ingestion.
- Building streaming tables and materialized views with PySpark.
- Managing data assets using Unity Catalog.
- Implementing data cleaning and standardization.
- Performing duplicate detection using Spark window functions.
- Applying business validation rules.
- Separating valid and rejected records.
- Handling missing and invalid values.
- Building business-oriented Gold analytical datasets.
- Implementing Bronze-to-Silver data reconciliation.
- Analyzing subscriber churn, usage, revenue, and support operations.
- Translating raw operational data into business insights using AI/BI Dashboards.

## Future Improvements

- Implement incremental processing for larger telecom datasets.
- Add advanced subscriber churn prediction using machine learning.
- Develop customer segmentation using usage and behavioral patterns.
- Implement automated pipeline monitoring and failure alerts.
- Add customer lifetime value analysis.
- Build predictive customer retention strategies.
- Introduce advanced network performance analytics.
- Integrate additional business intelligence platforms.

## License

This project is developed for educational and portfolio purposes.

The datasets are used for learning, data engineering practice, and analytics demonstration. Refer to the original dataset provider for applicable usage and licensing terms.

---

**Author:** Prasanna Panchumarthi

**GitHub:** [prasanna464](https://github.com/prasanna464)

**LinkedIn:** [Prasanna Panchumarthi](https://www.linkedin.com/in/prasanna-panchumarthi/)
