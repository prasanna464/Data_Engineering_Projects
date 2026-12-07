# E-Commerce Sales Data Engineering Pipeline

An end-to-end e-commerce data engineering project built using **Databricks Free Edition**, **Lakeflow Spark Declarative Pipelines (SDP)**, **PySpark**, and the **Medallion Architecture**.

This project ingests e-commerce order data from CSV files, processes it through Bronze, Silver, and Gold layers, and presents business insights through a Databricks AI/BI dashboard.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Dataset Overview](#dataset-overview)
- [Pipeline Implementation](#pipeline-implementation)
  - [Bronze Layer](#1-bronze-layer---data-ingestion)
  - [Silver Layer](#2-silver-layer---data-cleaning-and-validation)
  - [Gold Layer](#3-gold-layer---business-analytics)
- [Dashboard](#dashboard)
- [Key Business Metrics](#key-business-metrics)
- [Project Structure](#project-structure)
- [How to Run the Project](#how-to-run-the-project)
- [Key Learnings](#key-learnings)

---

## Project Overview

The objective of this project is to build a structured and scalable data pipeline for e-commerce order data. Daily order-export CSV files are ingested into Databricks and transformed into analytics-ready datasets.

The pipeline follows the **Medallion Architecture**:

- **Bronze:** Stores raw source records along with ingestion metadata.
- **Silver:** Cleans, standardizes, converts, and validates the source data.
- **Gold:** Creates business-level datasets for delivered sales analysis.

The project uses Lakeflow Spark Declarative Pipelines to define and manage the data processing workflow.

## Architecture

![End-to-end Medallion Architecture](Assests/Architecture.png)

### Overall Data Flow

```text
E-commerce CSV files
        |
        v
Unity Catalog Volume - Landing Folder
        |
        v
BRONZE LAYER
bronze_orders_sdp
(Auto Loader + ingestion metadata)
        |
        v
SILVER LAYER
silver_orders_cleaned
(Text cleaning and standardization)
        |
        v
silver_orders_typed
(Null handling, type conversion, derived order amount)
        |
        v
Business validation (R1-R6)
        |
        +-----------------------------+
        |                             |
        v                             v
  silver_orders             silver_orders_rejected
        |
        v
GOLD LAYER
gold_delivered_orders
        |
        +-------------+-------------+-------------+
        |             |             |             |
        v             v             v             v
  City Sales    Category Sales  Product Sales  Payment Analysis
        |
        v
Databricks AI/BI Dashboard
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks Free Edition | Cloud data engineering and analytics platform |
| Lakeflow Spark Declarative Pipelines (SDP) | Declarative pipeline development and orchestration |
| Apache Spark / PySpark | Data ingestion and transformation |
| Auto Loader (`cloudFiles`) | Incremental ingestion of CSV files |
| Delta tables | Managed storage for pipeline tables |
| Unity Catalog Volumes | Source file landing and storage |
| Databricks AI/BI Dashboards | Interactive business reporting |

## Dataset Overview

**Source file:** `ecommerce_orders.csv`

The dataset contains e-commerce order information with the following fields:

| Column | Description |
|---|---|
| `order_id` | Order identifier |
| `order_date` | Date on which the order was placed |
| `customer_id` | Customer identifier |
| `customer_name` | Customer name |
| `city` | City associated with the order |
| `product_name` | Name of the product |
| `category` | Product category |
| `quantity` | Number of units ordered |
| `unit_price` | Price per unit |
| `payment_mode` | Payment method |
| `order_status` | Current order status |

## Pipeline Implementation

### 1. Bronze Layer - Data Ingestion

**Target table:** `bronze_orders_sdp`

The Bronze layer ingests raw order data from the Unity Catalog Volume landing folder using **Auto Loader**.

Key operations:

- Reads CSV files using Spark Structured Streaming and Auto Loader (`cloudFiles`).
- Uses the CSV header to identify source columns.
- Keeps source columns as strings to preserve the original input values.
- Adds `ingestion_timestamp` to record when each record is ingested.
- Adds `source_file_name` using source file metadata for traceability.

![Bronze Layer Pipeline](Assests/Bronze_layer_pipeline.png)

### 2. Silver Layer - Data Cleaning and Validation

The Silver layer prepares the raw data for reliable analysis through cleaning, standardization, type conversion, and business validation.

#### Data Cleaning - `silver_orders_cleaned`

- Removes leading and trailing spaces.
- Normalizes repeated whitespace.
- Standardizes customer names, cities, product names, categories, and order statuses.
- Converts payment mode values to uppercase.

![Silver Cleaning Steps](Assests/Silver_cleaning_steps.png)

The cleaned streaming table is then used as the input for the next transformation.

![Silver Orders Cleaned Pipeline](Assests/Silver_orders_cleaned_pipeline.png)

#### Type Conversion - `silver_orders_typed`

- Converts `order_date` into the `DATE` data type.
- Converts `quantity` into `INT`.
- Converts `unit_price` into `DECIMAL(12,2)`.
- Converts blank strings into `NULL` values for fields subject to validation.
- Derives `order_amount` using:

```text
order_amount = quantity * unit_price
```

![Silver Orders Typed Pipeline](Assests/Silver_orders_typed_pipeline.png)

#### Business Validation Rules

The project defines the following validation rules:

| Rule | Field | Validation |
|---|---|---|
| R1 | `order_id` | Must not be NULL or empty |
| R2 | `order_date` | Must be a valid date |
| R3 | `quantity` | Must be greater than zero |
| R4 | `unit_price` | Must be greater than zero |
| R5 | Required fields | `customer_id`, `product_name`, `category`, `city`, and `payment_mode` must not be empty |
| R6 | `order_status` | Must be Delivered, Shipped, Pending, Cancelled, or Returned |

Records that pass validation are stored in `silver_orders`. Records that fail validation are stored in `silver_orders_rejected` with rejection reasons.

**Note:** Customer name is allowed to be empty under the current project validation rules. Duplicate handling should be based on the actual source data grain; `order_id` alone should not be assumed to be unique if an order can contain multiple product lines.

### 3. Gold Layer - Business Analytics

The Gold layer creates business-ready datasets from validated Silver data.

For revenue-focused analysis, the pipeline prepares a reusable delivered-orders dataset. This keeps cancelled, returned, pending, and shipped records out of delivered-sales revenue calculations while preserving them in the Silver layer for order lifecycle analysis.

| Gold Dataset | Purpose |
|---|---|
| `gold_delivered_orders` | Reusable dataset containing Delivered order records |
| `gold_city_sales` | City-wise delivered order records, revenue, average order value, and revenue ranking |
| `gold_category_sales` | Category-wise delivered order records, units sold, revenue, and ranking |
| `gold_product_sales` | Product-wise order records, units sold, revenue, average selling price, and ranking |
| `gold_payment_analysis` | Payment-mode-wise delivered order records, revenue, average transaction value, and ranking |

![Gold Layer Pipeline](Assests/Gold_layer_pipeline.png)

The project documentation also identifies `gold_order_summary` and `gold_sales_summary` as planned extensions. They are not represented here as completed pipeline outputs.

## Dashboard

The Gold-layer datasets are used to build an interactive **Databricks AI/BI Dashboard** for monitoring sales and order performance.

![E-Commerce Sales Analytics Dashboard](Assests/Dashboard.png)

### Dashboard Insights

The dashboard screenshot presents the following KPI cards and visual analyses:

- Total orders and delivered orders
- Total revenue and average order value
- Units sold and delivery rate
- Cancelled and pending orders
- Cancellation rate
- Monthly revenue trend
- Units sold and revenue by product category
- Payment contribution to revenue
- Order status distribution
- Revenue by city
- Top and bottom products by revenue
- Revenue and order distribution by payment mode
- Product revenue ranking
- Delivered, cancelled, and processing order comparison

### KPI Snapshot

The dashboard screenshot displays approximately:

| KPI | Displayed Value |
|---|---:|
| Total Orders | 2K |
| Delivered Orders | 1.25K |
| Total Revenue | 6.02M |
| Average Order Value | 4.82K |
| Units Sold | 3.77K |
| Delivery Rate | 62.5% |
| Cancelled & Pending Orders | 367 |
| Cancellation Rate | 9.3% |

*These values are transcribed from the dashboard screenshot and may change when the underlying data or pipeline is refreshed.*

## Key Business Metrics

The project supports analysis of:

- **Sales performance:** Total revenue and average order value.
- **Delivery performance:** Delivered orders and delivery rate.
- **Order lifecycle:** Distribution of delivered, shipped, cancelled, processing, pending, and returned statuses where available in the source and dashboard.
- **Product performance:** Revenue and units sold by product.
- **Category performance:** Revenue and quantity sold across product categories.
- **Geographical performance:** City-wise revenue comparison.
- **Payment analysis:** Revenue, order records, and average transaction value by payment mode.

## Project Structure

The following structure reflects the folders and files shown in the GitHub repository:

```text
E-Commerce Sales Data Engineering Pipeline/
│
├── Assets/
│   ├── Architecture.png
│   ├── Bronze_layer_pipeline.png
│   ├── Dashboard.png
│   ├── Gold_layer_pipeline.png
│   ├── Silver_cleaning_steps.png
│   ├── Silver_orders_cleaned_pipeline.png
│   └── Silver_orders_typed_pipeline.png
│
├── Data/
│   └── ecommerce_orders.csv
│
├── Docs/
│   └── Ecommerce_Sales_Data_Pipeline_Documentation_...
│
├── ETL_Pipeline/
│   ├── bronze_orders_sdp.py
│   ├── gold_category_sales.py
│   ├── gold_city_sales.py
│   ├── gold_delivered_orders.py
│   ├── gold_product_sales.py
│   ├── silver_orders_cleaned.py
│   └── silver_orders_typed.py
│
└── README.md
```

## How to Run the Project

1. Sign in to your Databricks workspace.
2. Create or select the Unity Catalog catalog, schema, and Volume required by the project.
3. Upload `ecommerce_orders.csv` to the configured landing folder in the Volume.
4. Import the Python pipeline files from the `ETL_Pipeline` folder into your Databricks workspace.
5. Configure the Lakeflow Spark Declarative Pipeline to use the required source path and target catalog/schema.
6. Run the pipeline and verify the Bronze, Silver, and Gold outputs.
7. Open the Gold datasets in Databricks SQL or use them as sources for the AI/BI Dashboard.

**Configured source location in the project documentation:**

```text
/Volumes/ecommerce_sdp/ecommerce_data/landing
```

**Important:** Update catalog, schema, and Volume paths if your Databricks workspace uses different names. The pipeline code and dashboard should be checked in your workspace after import and execution.

## Key Learnings

Through this project, I gained practical experience in:

- Building an end-to-end data pipeline using the Medallion Architecture.
- Ingesting CSV data incrementally with Databricks Auto Loader.
- Developing transformations using PySpark.
- Working with Lakeflow Spark Declarative Pipelines.
- Cleaning, standardizing, and converting data types.
- Applying business validation rules and separating valid and rejected records.
- Creating Gold-layer aggregations for business reporting.
- Building an interactive dashboard to communicate business insights.

---

## Conclusion

This project demonstrates how raw e-commerce order data can be transformed into structured, analytics-ready datasets using Databricks. By implementing Bronze, Silver, and Gold layers, the pipeline provides a foundation for data quality, traceability, and business-level sales analysis.

The final dashboard helps explore order trends, sales performance, product and category contributions, geographical patterns, and payment behavior.

---

**Project:** E-Commerce Sales Data Engineering Pipeline  
**Platform:** Databricks Free Edition  
**Architecture:** Medallion Architecture  
**Primary Language:** Python / PySpark

