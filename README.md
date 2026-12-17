# MoveX — Urban Mobility Data Engineering Pipeline

An end-to-end data engineering project that transforms urban mobility data into analytics-ready datasets using **PySpark, Apache Airflow, Docker, and PostgreSQL**.

## Overview

MoveX is an urban mobility data engineering platform designed to process trip, customer, vehicle, and trip-context data through a structured data pipeline.

The project demonstrates how raw mobility data can be ingested, validated, transformed, and integrated into a relational data warehouse while maintaining data quality, historical changes, and pipeline execution metadata.

The pipeline follows a **Bronze, Silver, and Gold Medallion Architecture**, with Apache Airflow orchestrating containerized PySpark workloads.

### Key objectives

- Build a modular, orchestrated end-to-end data pipeline.
- Implement data processing using PySpark.
- Introduce data quality validation and rejected-record handling.
- Maintain historical dimension records using Slowly Changing Dimension Type 2 (SCD Type 2).
- Implement pipeline-level execution auditing and metadata tracking.
- Support repeatable and idempotent data loading.

## Architecture

### Technology architecture

- **Apache Airflow:** Workflow orchestration and task dependency management.
- **Docker:** Isolated execution environments for Airflow and Spark workloads.
- **PySpark:** Data ingestion, transformation, and processing.
- **PostgreSQL:** Data warehouse, staging, and pipeline audit storage.
- **Apache Parquet:** Storage format for processed datasets.
- **AWS Glue 6.0 libraries:** Spark execution environment used by the custom Spark Docker image.

### Pipeline architecture

```mermaid
flowchart TD
    A["Raw CSV Datasets"] --> B["Apache Airflow"]
    B --> C["Bronze Layer"]
    C --> D["Silver Layer"]

    D --> E["Accepted Records"]
    D --> F["Rejected Records"]

    E --> G["Gold Layer"]
    G --> H["Staging Tables"]
    H --> I["SCD Type 2 Processing"]
    I --> J["PostgreSQL Data Warehouse"]

    B -.-> K["Pipeline Audit"]
    K -.-> L["Execution Metadata"]
```

## Pipeline Workflow

The complete pipeline is orchestrated through a single Airflow DAG.

### DAG structure

```mermaid
flowchart TD
    A["create_audit"] --> Bronze
    Bronze --> Silver
    Silver --> D["aggregate_silver"]
    D --> Gold
    Gold --> F["finalize_audit"]

    subgraph Bronze ["Bronze TaskGroup"]
        B1["ingest_trips"]
        B2["ingest_customers"]
        B3["ingest_vehicles"]
        B4["ingest_context"]
    end

    subgraph Silver ["Silver TaskGroup"]
        C1["process_trips"]
        C2["process_customers"]
        C3["process_vehicles"]
        C4["process_context"]
    end

    subgraph Gold ["Gold TaskGroup"]
        E1["load_customers"]
        E2["load_vehicles"]
        E3["load_trips"]
        E1 --> E3
        E2 --> E3
    end
```

### 1. Bronze — Raw Data Ingestion

The Bronze layer ingests raw CSV datasets and stores them in Parquet format.

Key characteristics:

- Dataset-specific ingestion tasks.
- Preserves the source columns while initially storing ingested values as strings for consistent downstream processing.
- Ingestion metadata, including pipeline run ID, ingestion timestamp, and source file path.
- Independent ingestion tasks for trips, customers, vehicles, and trip context.

### 2. Silver — Data Transformation and Quality

The Silver layer applies dataset-specific validation and transformation rules.

Key characteristics:

- Data quality checks and validation.
- Separation of accepted and rejected records.
- Warning records retained in accepted datasets while their metrics are tracked separately.
- Input, valid, warning, and rejected record metrics.
- Aggregation of data quality metrics across all four processing tasks.

### 3. Gold — Data Warehouse Integration

The Gold layer integrates validated data into a PostgreSQL data warehouse.

Key characteristics:

- Staging and warehouse loading processes.
- Dimension and fact table integration.
- SCD Type 2 processing for customer, vehicle, and location dimensions.
- Surrogate key management and fact-to-dimension integration.
- Fact table grain: one row per source trip.

## Data Warehouse Design

The warehouse is organized into three PostgreSQL schemas:

| Schema | Purpose |
|---|---|
| `warehouse` | Analytical dimensions and fact table |
| `staging` | Incoming records and SCD Type 2 actions |
| `metadata` | Pipeline execution audit information |

### Warehouse tables

**Dimension tables**

- `dim_date`
- `dim_customer`
- `dim_vehicle`
- `dim_location`

Customer, vehicle, and location dimensions maintain historical versions through SCD Type 2.

**Fact table**

- `fact_trip`

The trip fact table stores trip-level information and references customer, vehicle, location, and date dimension keys.

**Pipeline audit table**

- `pipeline_audit`

Tracks pipeline execution status, timestamps, record counts, data quality severity, and failure information.

## Pipeline Orchestration and Auditing

Apache Airflow manages the complete workflow through the following sequence:

1. Initialize pipeline audit.
2. Execute Bronze ingestion.
3. Execute Silver transformations.
4. Aggregate Silver data quality metrics.
5. Execute Gold warehouse loading.
6. Finalize pipeline audit.

Pipeline-level auditing is managed independently of individual Spark processing jobs.

The audit process records:

- Pipeline run identification.
- Execution status and completion timestamp.
- Input, valid, warning, and rejected record counts.
- Highest data quality severity.
- Failure information.

## Running the Project

MoveX currently runs locally using Docker Compose.

### Prerequisites

- Docker Desktop with Docker Compose support.
- Git.
- A local copy of the MoveX repository.
- Required raw CSV input datasets (not included in the repository).

The execution process involves:

1. Configure the required environment variables using the provided `.env.example` templates.
2. Start the PostgreSQL warehouse container.
3. Initialize the PostgreSQL warehouse using the SQL script in the `src/warehouse/` directory.
4. Start the Apache Airflow services.
5. Access the Airflow web interface.
6. Trigger the `movex_pipeline` DAG manually.

The pipeline is currently triggered manually. Monthly scheduling is planned as a future enhancement.

**Database initialization warning:** The warehouse SQL script is intended
for initial schema setup. It drops and recreates certain warehouse and
metadata tables. Do not execute it against an existing populated warehouse
unless you intend to reset those tables.

**Note:** Raw data files and local generated datasets are not included in the repository. The project focuses on the data engineering pipeline and its execution infrastructure.

## Technology Stack

| Component | Technology |
|---|---|
| Programming | Python |
| Data processing | PySpark |
| Workflow orchestration | Apache Airflow |
| Containerization | Docker, Docker Compose |
| Database | PostgreSQL 16 |
| Storage format | Apache Parquet |
| Spark runtime | AWS Glue 6.0 libraries |
| Version control | Git, GitHub |

## Project Status

**Current implementation:** Local Docker-based end-to-end data pipeline.

Implemented:

- Bronze, Silver, and Gold processing.
- Unified Airflow DAG orchestration.
- Data quality validation and metrics.
- Accepted and rejected record handling.
- PostgreSQL warehouse integration.
- SCD Type 2 dimension management.
- Pipeline-level execution auditing.
- Idempotent dimension and fact loading across repeated pipeline executions.

## Roadmap

### Cloud Deployment

- Move data storage to Amazon S3.
- Adapt Spark processing for AWS Glue.
- Deploy the orchestration layer in an appropriate AWS environment.
- Integrate cloud-based database, secrets management, and monitoring.

### AI Integration

- AI-assisted investigation of data quality failures.
- Contextual explanations of pipeline anomalies.
- Natural-language analytics over curated warehouse datasets.

These are planned extensions and are not part of the current implementation.

---

*MoveX is an independent data engineering portfolio project.*