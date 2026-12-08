<div align="center">

# Azure End-to-End Data Engineering Pipeline

**A Hybrid Batch Ingestion, Medallion Lakehouse, Serverless SQL Serving, and Power BI Analytics Platform on Microsoft Azure**

[![Azure Data Factory](https://img.shields.io/badge/Azure_Data_Factory-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/en-us/products/data-factory)
[![ADLS Gen2](https://img.shields.io/badge/ADLS_Gen2-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-introduction)
[![Azure Databricks](https://img.shields.io/badge/Azure_Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://azure.microsoft.com/en-us/products/databricks)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-003366?style=for-the-badge&logo=delta&logoColor=white)](https://delta.io/)
[![Azure Synapse](https://img.shields.io/badge/Azure_Synapse-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/en-us/products/synapse-analytics)
[![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
![License: MIT](https://img.shields.io/badge/License-MIT-10B981?style=for-the-badge)

</div>

---

## Table of Contents

- [Project Overview](#project-overview)
- [System Design & Architecture](#system-design--architecture)
  - [End-to-End Architecture Diagram](#end-to-end-architecture-diagram)
  - [Interactive Data Flow (Mermaid)](#interactive-data-flow-mermaid)
  - [Architectural Components Breakdown](#architectural-components-breakdown)
  - [Security, Identity & Governance](#security-identity--governance)
- [Technology Stack](#technology-stack)
- [End-to-End Implementation Walkthrough](#end-to-end-implementation-walkthrough)
  - [1. Hybrid Connectivity & On-Premises Source](#1-hybrid-connectivity--on-premises-source)
  - [2. Metadata-Driven Ingestion (ADF → Bronze)](#2-metadata-driven-ingestion-adf--bronze)
  - [3. Medallion Transformations (Databricks → Silver & Gold)](#3-medallion-transformations-databricks--silver--gold)
  - [4. Serverless Serving Layer (Azure Synapse Analytics)](#4-serverless-serving-layer-azure-synapse-analytics)
  - [5. Business Intelligence & Reporting (Power BI)](#5-business-intelligence--reporting-power-bi)
- [Repository Structure](#repository-structure)
- [Setup & Deployment Guide](#setup--deployment-guide)
- [License](#license)

---

## Project Overview

This repository implements an enterprise-grade, end-to-end **Modern Data Engineering Pipeline** on Microsoft Azure. It bridges an **on-premises SQL Server** (`AdventureWorksLT2017`) to the cloud using a **Self-Hosted Integration Runtime (SHIR)**, orchestrates metadata-driven ingestion with **Azure Data Factory**, processes data across a three-tier **Medallion Lakehouse (Bronze → Silver → Gold)** in **Azure Data Lake Storage Gen2** using **Azure Databricks (PySpark & Delta Lake)**, exposes zero-copy SQL views through **Azure Synapse Serverless SQL Pool**, and delivers executive insights in **Microsoft Power BI**.

### Key Engineering Highlights

- **Metadata-Driven Hybrid Ingestion:** Dynamically discovers and copies all tables in the `SalesLT` schema using an ADF `Lookup` + `ForEach` pattern—no hardcoded per-table copy activities.
- **Medallion Lakehouse Architecture:** Separates raw ingestion (`Bronze` Parquet), cleansed/conformed data (`Silver` Delta Lake), and analytics-ready datasets (`Gold` Delta Lake).
- **Zero-Copy Serverless Serving:** Uses Synapse Serverless SQL `OPENROWSET` over Gold Delta Lake directories via a reusable stored procedure (`CreateSQLServerlessView_gold`), eliminating redundant data movement into a provisioned warehouse.
- **Enterprise Governance & Security:** Enforces Microsoft Entra ID (formerly Azure AD) credential passthrough for storage mounts, encrypted outbound SHIR communication, and centralized secret management via Azure Key Vault.

---

## System Design & Architecture

### End-to-End Architecture Diagram

![Azure End-to-End System Architecture](screenshots/system_design_architecture.png)

### Interactive Data Flow (Mermaid)

```mermaid
flowchart LR
    subgraph ONPREM["1. On-Premises Environment"]
        SQL[("SQL Server<br/>AdventureWorksLT2017<br/>(SalesLT: 10 Tables)")]
        SHIR["Self-Hosted Integration<br/>Runtime (SHIR)"]
        SQL -->|"Outbound Encrypted TLS"| SHIR
    end

    subgraph INGEST["2. Orchestration (Azure Data Factory)"]
        LOOKUP["Lookup Activity<br/>sys.tables + sys.schemas"]
        FOREACH["ForEach Loop<br/>Copy Data → Parquet"]
        NB1["Databricks Activity<br/>Bronze → Silver"]
        NB2["Databricks Activity<br/>Silver → Gold"]
        LOOKUP --> FOREACH --> NB1 --> NB2
    end

    subgraph LAKE["3. Medallion Lakehouse (ADLS Gen2 + Azure Databricks)"]
        BRONZE[("Bronze Container<br/>Raw Parquet")]
        SILVER[("Silver Container<br/>Delta Lake<br/>UTC yyyy-MM-dd Dates")]
        GOLD[("Gold Container<br/>Delta Lake<br/>snake_case Columns")]
        DBX["Azure Databricks (PySpark)<br/>storagemount.py | bronze_to_silver.py | silver_to_gold.py"]
        BRONZE -->|"bronze_to_silver.py"| SILVER
        SILVER -->|"silver_to_gold.py"| GOLD
        DBX -.->|"Entra ID Passthrough"| BRONZE
        DBX -.-> SILVER
        DBX -.-> GOLD
    end

    subgraph SERVE["4. Serving & BI"]
        SYNAPSE["Azure Synapse Analytics<br/>Serverless SQL (gold_db)<br/>CreateSQLServerlessView_gold"]
        PBI["Microsoft Power BI<br/>PowerBI.pbix<br/>Location & Product Dashboards"]
        SYNAPSE -->|"T-SQL Views"| PBI
    end

    SHIR -->|"Hybrid Ingestion"| FOREACH
    FOREACH -->|"Raw Landing"| BRONZE
    GOLD -->|"OPENROWSET (FORMAT='DELTA')"| SYNAPSE

    subgraph GOV["Security, Identity & Governance"]
        ENTRA["Microsoft Entra ID (RBAC & Passthrough)"]
        KV["Azure Key Vault (Secrets & Credentials)"]
        MON["Azure Monitor (Pipeline Telemetry)"]
    end
```

### Architectural Components Breakdown

| Layer | Service / Component | Format / Protocol | Core Responsibility | Artifact |
| :--- | :--- | :--- | :--- | :--- |
| **Source** | On-Premises SQL Server | Relational (`AdventureWorksLT2017`) | Source transactional tables in the `SalesLT` schema | [`data/AdventureWorksLT2017.bak`](data/AdventureWorksLT2017.bak) |
| **Hybrid Bridge** | Self-Hosted Integration Runtime | Outbound TLS | Securely connects on-prem SQL Server to ADF without opening inbound ports | [SHIR Manager](screenshots/1.self_hosted_integration_runtime_manager.png) |
| **Orchestration** | Azure Data Factory | Pipeline Activities | Discovers tables, copies raw data to Bronze, triggers Databricks notebooks | [End-to-End Pipeline](screenshots/5.End_to_End_pipeline.png) |
| **Storage (Bronze)** | ADLS Gen2 (`bronze` container) | Apache Parquet | Immutable 1:1 raw landing zone (`/mnt/bronze/SalesLT/`) | [ADLS Gen2 Container](screenshots/3.Azure_Datalake_storage_gen2.png) |
| **Compute & ETL** | Azure Databricks (PySpark) | Delta Lake | Mounts storage via Entra ID passthrough and executes Bronze → Silver → Gold ETL | [`notebooks/`](notebooks/) |
| **Storage (Silver)** | ADLS Gen2 (`silver` container) | Delta Lake | Cleansed data with UTC timestamps standardized to `yyyy-MM-dd` | [`notebooks/bronze_to_silver.py`](notebooks/bronze_to_silver.py) |
| **Storage (Gold)** | ADLS Gen2 (`gold` container) | Delta Lake | Curated tables with standardized `snake_case` column naming | [`notebooks/silver_to_gold.py`](notebooks/silver_to_gold.py) |
| **Serving** | Azure Synapse Serverless SQL | T-SQL Views (`OPENROWSET`) | Dynamically creates/alters SQL views over Gold Delta tables in `gold_db` | [`scripts/CreateSQLServerlessView_gold.sql`](scripts/CreateSQLServerlessView_gold.sql) |
| **Analytics & BI** | Microsoft Power BI | `.pbix` Report | Interactive dashboards for Location, City Map, and Product analysis | [`visualizations/PowerBI.pbix`](visualizations/PowerBI.pbix) |

### Security, Identity & Governance

- **Microsoft Entra ID (Azure AD):** Governs role-based access control (RBAC) across Azure resources and enables **Azure AD Credential Passthrough** in [`notebooks/storagemount.py`](notebooks/storagemount.py) so Databricks accesses ADLS Gen2 without embedding storage account keys in code.
- **Azure Key Vault:** Centralizes database credentials, linked service secrets, and access tokens.
- **Self-Hosted Integration Runtime (SHIR):** Eliminates direct public network exposure of the on-premises SQL Server instance.
- **Azure Monitor & ADF Diagnostics:** Tracks pipeline run IDs, activity execution status, and error alerts.

---

## Technology Stack

| Category | Technologies |
| :--- | :--- |
| **Cloud Platform** | Microsoft Azure |
| **Data Ingestion & Orchestration** | Azure Data Factory (ADF), Self-Hosted Integration Runtime (SHIR) |
| **Data Lake & Table Format** | Azure Data Lake Storage (ADLS) Gen2, Apache Parquet, Delta Lake |
| **Distributed Processing** | Azure Databricks, PySpark |
| **Data Warehousing / Serving** | Azure Synapse Analytics (Serverless SQL Pool, `OPENROWSET`) |
| **Business Intelligence** | Microsoft Power BI Desktop |
| **Source Database** | Microsoft SQL Server (`AdventureWorksLT2017`) |
| **Security & Governance** | Microsoft Entra ID (Azure AD), Azure Key Vault, Azure Monitor |

---

## End-to-End Implementation Walkthrough

### 1. Hybrid Connectivity & On-Premises Source

The **Self-Hosted Integration Runtime (SHIR)** is installed and registered on the on-premises host using an authentication key generated in Azure Data Factory, establishing an encrypted outbound bridge to Azure.

![Self-Hosted Integration Runtime Manager](screenshots/1.self_hosted_integration_runtime_manager.png)

The source database [`AdventureWorksLT2017.bak`](data/AdventureWorksLT2017.bak) is restored to SQL Server. To drive dynamic ingestion, the ADF `Lookup` activity executes a metadata query against `sys.tables` and `sys.schemas` to retrieve all 10 tables in the `SalesLT` schema (`Address`, `Customer`, `CustomerAddress`, `Product`, `ProductCategory`, `ProductDescription`, `ProductModel`, `ProductModelProductDescription`, `SalesOrderDetail`, and `SalesOrderHeader`):

```sql
SELECT
    s.name AS SchemaName,
    t.name AS TableName
FROM sys.tables t
INNER JOIN sys.schemas s
    ON t.schema_id = s.schema_id
WHERE s.name = 'SalesLT';
```

![On-Premises SQL Server AdventureWorksLT2017](screenshots/2.On_prem_SQL_Server_AdventureWorks2017.png)

---

### 2. Metadata-Driven Ingestion (ADF → Bronze)

Azure Data Factory runs a `Lookup` activity followed by a `ForEach` iterator (`ForEach Schema Table`) containing a parameterized `Copy Data` activity that exports each `SalesLT` table into the `bronze` ADLS Gen2 container in **Apache Parquet** format.

![ADF Pipeline to Copy All Tables from On-Premises](screenshots/4.Pipeline_to_copy_all_tables_from_onprem.png)

Once the ingestion pipeline succeeds, all 10 `SalesLT` tables appear under dedicated directories in the `bronze` container of ADLS Gen2 (`dp207datalakegen2`):

![Azure Data Lake Storage Gen2 Bronze Container](screenshots/3.Azure_Datalake_storage_gen2.png)

---

### 3. Medallion Transformations (Databricks → Silver & Gold)

Data processing is modularized into three Databricks PySpark notebooks under [`notebooks/`](notebooks/):

1. **ADLS Gen2 Storage Mounting ([`notebooks/storagemount.py`](notebooks/storagemount.py)):**
   Mounts the `bronze`, `silver`, and `gold` ADLS Gen2 containers at `/mnt/bronze`, `/mnt/silver`, and `/mnt/gold` using Entra ID (Azure AD) `CustomAccessToken` credential passthrough.
2. **Bronze → Silver Transformation ([`notebooks/bronze_to_silver.py`](notebooks/bronze_to_silver.py)):**
   Iterates through every table directory in `/mnt/bronze/SalesLT/`, reads the raw Parquet files, detects date/timestamp columns, normalizes UTC timestamps to `"yyyy-MM-dd"` using `from_utc_timestamp` and `date_format`, and persists the cleansed tables to `/mnt/silver/SalesLT/` in **Delta Lake** format.
3. **Silver → Gold Transformation ([`notebooks/silver_to_gold.py`](notebooks/silver_to_gold.py)):**
   Reads each Delta table from `/mnt/silver/SalesLT/`, converts column names from PascalCase/mixed case into standardized **`snake_case`**, and writes the curated tables to `/mnt/gold/SalesLT/` in **Delta Lake** format.

Both Databricks notebooks are chained directly after the `ForEach` ingestion block in ADF to form a single automated end-to-end pipeline:

![End-to-End Data Pipeline in Azure Data Factory](screenshots/5.End_to_End_pipeline.png)

---

### 4. Serverless Serving Layer (Azure Synapse Analytics)

To expose Gold Delta Lake tables to BI consumers without duplicating data, [`scripts/CreateSQLServerlessView_gold.sql`](scripts/CreateSQLServerlessView_gold.sql) defines the stored procedure `CreateSQLServerlessView_gold` inside the `gold_db` Synapse Serverless SQL database:

```sql
USE gold_db
GO

CREATE OR ALTER PROC CreateSQLServerlessView_gold @ViewName nvarchar(100)
AS
BEGIN
    DECLARE @statement VARCHAR(MAX)

    SET @statement = N'CREATE OR ALTER VIEW ' + @ViewName + ' AS
        SELECT *
        FROM
            OPENROWSET(
                BULK ''https://dp207datalakegen2.dfs.core.windows.net/gold/SalesLT/' + @ViewName + '/'',
                FORMAT = ''DELTA''
            ) as [result]
    '

    EXEC (@statement)
END
GO
```

Executing `EXEC CreateSQLServerlessView_gold @ViewName = '<TableName>'` dynamically provisions or updates T-SQL views backed directly by the Gold Delta Lake folders.

---

### 5. Business Intelligence & Reporting (Power BI)

Microsoft Power BI connects to the `gold_db` Serverless SQL views to render interactive executive dashboards ([`visualizations/PowerBI.pbix`](visualizations/PowerBI.pbix)) featuring:

- **Location Analysis:** Tracks total sales (`708.69K`), customer count (`851`), country contribution (`United Kingdom` at `60.11%`, `United States` at `39.89%`), sales by state/province, and top 6 cities by sales (`London`, `Woolston`, `Union City`, `Liverpool`, `Fullerton`, `Gloucestershire`).
- **Map of Sales by Cities:** Geographic distribution of customer revenue.
- **Product Analysis:** Product category, model, and SKU-level revenue insights.

![Power BI Location Analysis Dashboard](screenshots/powerbi.png)

---

## Repository Structure

```text
.
├── data/
│   └── AdventureWorksLT2017.bak                          # Sample SQL Server backup for on-prem source
├── notebooks/
│   ├── storagemount.py                                   # Databricks ADLS Gen2 mount via Entra ID passthrough
│   ├── bronze_to_silver.py                               # PySpark: Parquet → Delta, UTC date normalization
│   └── silver_to_gold.py                                 # PySpark: Delta → Delta, snake_case column naming
├── scripts/
│   └── CreateSQLServerlessView_gold.sql                  # Synapse Serverless SQL stored proc for Gold views
├── visualizations/
│   └── PowerBI.pbix                                      # Power BI report connected to Synapse gold_db
├── screenshots/
│   ├── system_design_architecture.png                    # High-resolution system design architecture diagram
│   ├── Azure_data_engineering_archecture.png             # Initial architecture overview graphic
│   ├── 1.self_hosted_integration_runtime_manager.png     # SHIR registration & status
│   ├── 2.On_prem_SQL_Server_AdventureWorks2017.png       # SSMS SalesLT schema & metadata lookup query
│   ├── 3.Azure_Datalake_storage_gen2.png                 # ADLS Gen2 Bronze container tables
│   ├── 4.Pipeline_to_copy_all_tables_from_onprem.png     # ADF Lookup + ForEach copy pipeline
│   ├── 5.End_to_End_pipeline.png                         # Full ADF + Databricks orchestrated pipeline
│   └── powerbi.png                                       # Power BI Location Analysis dashboard
└── README.md                                             # Project documentation
```

---

## Setup & Deployment Guide

### Prerequisites

- **Microsoft Azure Subscription** with permissions to provision Resource Groups, ADLS Gen2, ADF, Azure Databricks, Azure Synapse Analytics, and Azure Key Vault.
- **On-Premises / Local SQL Server** with SSMS and the [`AdventureWorksLT2017.bak`](data/AdventureWorksLT2017.bak) sample database restored.
- **Microsoft Integration Runtime (Self-Hosted)** installed on the machine hosting SQL Server.
- **Power BI Desktop** installed locally to open [`visualizations/PowerBI.pbix`](visualizations/PowerBI.pbix).

### Deployment Steps

1. **Clone the Repository**
   ```bash
   git clone https://github.com/shivranjan555/azure-medallion-data-pipeline.git
   cd azure-medallion-data-pipeline
   ```

2. **Restore the Source Database**
   - Restore [`data/AdventureWorksLT2017.bak`](data/AdventureWorksLT2017.bak) into your local SQL Server instance and verify the 10 `SalesLT` tables are accessible.

3. **Provision Azure Storage & Configure SHIR**
   - Create an **ADLS Gen2** storage account (with hierarchical namespace enabled) and create three containers: `bronze`, `silver`, and `gold`.
   - Store sensitive credentials in **Azure Key Vault** and assign appropriate **Microsoft Entra ID** RBAC roles (e.g., *Storage Blob Data Contributor*).
   - Register your **Self-Hosted Integration Runtime** in Azure Data Factory and create Linked Services for SQL Server and ADLS Gen2.

4. **Configure Azure Databricks Notebooks**
   - Import the three Python scripts from [`notebooks/`](notebooks/) into your Azure Databricks workspace.
   - Update the storage account URI in [`notebooks/storagemount.py`](notebooks/storagemount.py) to match your ADLS Gen2 account name, then run it on a cluster with **Azure AD Credential Passthrough** enabled.

5. **Build & Run the ADF End-to-End Pipeline**
   - Create an ADF pipeline with:
     1. `Lookup` activity querying `sys.tables` joined with `sys.schemas` where `s.name = 'SalesLT'`.
     2. `ForEach` activity iterating `@activity('Look for all tables').output.value` to copy each table as Parquet into `bronze/SalesLT/<TableName>/`.
     3. Two `Databricks Notebook` activities executing `bronze_to_silver.py` followed by `silver_to_gold.py`.
   - Trigger the pipeline and verify Green/Succeeded status across all activities.

6. **Create Synapse Serverless SQL Views**
   - Open Azure Synapse Studio, create the `gold_db` Serverless SQL database, and execute [`scripts/CreateSQLServerlessView_gold.sql`](scripts/CreateSQLServerlessView_gold.sql) (updating the `BULK` storage URL to your ADLS Gen2 account).
   - Call `EXEC CreateSQLServerlessView_gold @ViewName = '<TableName>'` for each table in `SalesLT`.

7. **Connect Power BI**
   - Open [`visualizations/PowerBI.pbix`](visualizations/PowerBI.pbix) in Power BI Desktop, update the SQL Server data source endpoint to your Synapse Serverless SQL endpoint (`<workspace>-ondemand.sql.azuresynapse.net`, database `gold_db`), authenticate with Entra ID, and refresh the visuals.

---

## License

This project is licensed under the **MIT License**.
