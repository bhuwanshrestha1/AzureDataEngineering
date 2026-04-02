# 🏗️ Azure End-to-End Data Engineering Pipeline

### AdventureWorks Analytics — Medallion Architecture on Microsoft Azure

![Azure](https://img.shields.io/badge/Microsoft_Azure-0089D6?style=for-the-badge&logo=microsoft-azure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)

---

## 📌 Project Overview

This project demonstrates a **production-style, end-to-end Data Engineering solution** built entirely on Microsoft Azure. Using the **AdventureWorks** dataset — a retail dataset covering sales, products, customers, territories, and returns — the pipeline ingests raw CSV files, transforms them through a **Medallion Architecture (Bronze → Silver → Gold)**, and serves curated data to Power BI for business intelligence.

The primary goal is to showcase real-world data engineering practices: dynamic orchestration, scalable transformation, secure access, and a lakehouse serving pattern.

---

## 🏛️ Architecture

![alt text](Architecture.png)

```
GitHub (HTTP)
     │
     ▼
┌─────────────────────┐
│   Azure Data Factory │  ← Dynamic Ingestion (Lookup + ForEach)
│      (ADF)           │
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  ADLS Gen2 (Bronze)  │  ← Raw CSV files, organised by entity folder
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  Azure Databricks   │  ← PySpark Transformations (Silver Layer)
│      (PySpark)      │
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  ADLS Gen2 (Silver)  │  ← Cleaned Parquet files
└────────┬────────────┘
         │
         ▼
┌──────────────────────────┐
│  Azure Synapse Analytics  │  ← Serverless SQL Pool (Gold Layer: Views + CETAS)
└────────┬─────────────────┘
         │
         ▼
┌──────────────────┐
│     Power BI     │  ← Interactive Dashboards & Reports
└──────────────────┘
```

---

## 🧰 Tech Stack

| Layer                    | Technology                                                     |
| ------------------------ | -------------------------------------------------------------- |
| Orchestration            | Azure Data Factory (ADF)                                       |
| Storage                  | Azure Data Lake Storage Gen2 (ADLS Gen2)                       |
| Compute / Transformation | Azure Databricks (Apache Spark / PySpark)                      |
| Serving / Warehousing    | Azure Synapse Analytics (Serverless SQL Pool)                  |
| Visualisation            | Power BI                                                       |
| Security                 | Azure Service Principal (App Registration), Managed Identities |
| Source Data              | GitHub (HTTP API)                                              |

---

## 📂 Dataset

**AdventureWorks** — a fictional bicycle retail company dataset containing 10 tables:

| Table                  | Description                                    |
| ---------------------- | ---------------------------------------------- |
| `Sales` (2015–2017)    | Individual order line items across three years |
| `Customers`            | Customer demographic and contact info          |
| `Products`             | Product catalogue with SKU and pricing         |
| `ProductCategories`    | High-level product groupings                   |
| `ProductSubcategories` | Mid-level product groupings                    |
| `Calendar`             | Date dimension table                           |
| `Territories`          | Sales territory regions                        |
| `Returns`              | Product return records                         |

---

## 🚀 Pipeline Phases

### Phase 1 — Ingestion: Bronze Layer (Azure Data Factory)

Instead of building a separate pipeline for each table, this project uses a **single dynamic pipeline** that iterates over a metadata config file.

**How it works:**

1. A `git.json` config file stores the relative URL, destination folder, and filename for each dataset.
2. A **Lookup Activity** reads this JSON file.
3. A **ForEach Activity** iterates over the array, dynamically passing parameters into a single **Copy Activity**.
4. Each CSV is copied from GitHub (via HTTP Linked Service) into the corresponding folder in the ADLS Gen2 Bronze container.

**`git.json` structure (metadata-driven config):**

```json
[
  {
    "p_relative_url": "bhuwanshrestha1/AzureDataEngineering/refs/heads/main/Data/AdventureWorks_Sales_2015.csv",
    "p_sink_folder": "Sales",
    "p_filename": "sales_2015.csv"
  },
  ...
]
```

**Bronze container layout:**

```
bronze/
├── Sales/
│   ├── sales_2015.csv
│   ├── sales_2016.csv
│   └── sales_2017.csv
├── Customers/
├── Products/
├── Returns/
├── Territories/
├── Calendar/
├── ProductCategories/
└── ProductSubcategories/
```

---

### Phase 2 — Transformation: Silver Layer (Azure Databricks + PySpark)

Raw CSVs are read from Bronze, cleaned, enriched, and written to Silver in **Parquet format** for optimised downstream reading.

**Authentication** is handled via an **App Registration (Service Principal)** using OAuth 2.0:

```python
spark.conf.set("fs.azure.account.auth.type.<storage>.dfs.core.windows.net", "OAuth")
spark.conf.set("fs.azure.account.oauth.provider.type.<storage>.dfs.core.windows.net",
               "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set("fs.azure.account.oauth2.client.id.<storage>.dfs.core.windows.net", "<CLIENT_ID>")
spark.conf.set("fs.azure.account.oauth2.client.secret.<storage>.dfs.core.windows.net", "<CLIENT_SECRET>")
spark.conf.set("fs.azure.account.oauth2.client.endpoint.<storage>.dfs.core.windows.net",
               "https://login.microsoftonline.com/<TENANT_ID>/oauth2/token")
```

**Transformations applied per table:**

| Table                                                                 | Transformation                                                                                                                                                               |
| --------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Calendar`                                                            | Extracted `Month`, `Year`, `MonthName`, `Day` columns from the `Date` field                                                                                                  |
| `Customers`                                                           | Concatenated `Prefix`, `FirstName`, `LastName` into a new `FullName` column using `concat_ws`                                                                                |
| `Products`                                                            | Split `ProductSKU` on `-` to extract the base SKU; split `ProductName` on whitespace to extract the primary name                                                             |
| `Sales`                                                               | Cast `StockDate` to timestamp; replaced `'S'` prefix in `OrderNumber` with `'T'` using `regexp_replace`; added a derived `multiply` column (`OrderLineItem × OrderQuantity`) |
| `Sales (multi-year)`                                                  | Loaded all three yearly files in one read using wildcard path: `Sales/sales_*.csv`                                                                                           |
| `Returns`, `Territories`, `ProductCategories`, `ProductSubcategories` | Schema inferred, written to Silver as-is                                                                                                                                     |

All tables are written to the Silver container in Parquet format:

```python
df.write.format('parquet') \
    .mode('append') \
    .option("path", "abfss://silver@<storage>.dfs.core.windows.net/<TableName>") \
    .save()
```

---

### Phase 3 — Serving: Gold Layer (Azure Synapse Analytics)

The Gold layer provides a clean, query-optimised interface for BI tools using **Synapse Serverless SQL Pools** — no dedicated infrastructure needed.

**Key patterns used:**

- **`OPENROWSET`** — Query Parquet files directly from ADLS Gen2 using SQL, without loading data into a managed database.
- **Gold Views** — SQL views created on top of Silver Parquet data for immediate access.
- **CETAS (Create External Table As Select)** — Physically materialises curated datasets into the Gold container while registering metadata in Synapse.

```sql
-- Example: Creating a Gold external table from Silver Parquet
CREATE EXTERNAL TABLE gold.Sales
WITH (
    LOCATION = 'Gold/Sales/',
    DATA_SOURCE = SilverDataSource,
    FILE_FORMAT = ParquetFormat
)
AS
SELECT * FROM OPENROWSET(
    BULK 'silver/Sales/**',
    DATA_SOURCE = 'SilverDataSource',
    FORMAT = 'PARQUET'
) AS [result];
```

---

### Phase 4 — Visualisation (Power BI)

Power BI connects directly to the **Synapse Serverless SQL endpoint**, importing fact and dimension tables to build interactive dashboards. Key metrics visualised include:

- Total Orders by Day
- Total Customers
- Sales by Territory
- Top Customers by Order Quantity

---

## 🔐 Security

| Mechanism                                | Usage                                                                     |
| ---------------------------------------- | ------------------------------------------------------------------------- |
| **Service Principal (App Registration)** | Databricks → ADLS Gen2 access via OAuth 2.0                               |
| **Managed Identity**                     | ADF → ADLS Gen2 and Synapse access without storing credentials            |
| **Azure Key Vault** (recommended)        | Store Client Secret securely; reference in ADF/Databricks linked services |

> ⚠️ **Note:** Never commit Client IDs, Client Secrets, or Tenant IDs to source control. Use Azure Key Vault or environment-scoped secrets for all credentials.

---

## 📁 Repository Structure

```
AzureDataEngineering/
├── Data/                          # Source CSV files (AdventureWorks)
│   ├── AdventureWorks_Sales_2015.csv
│   ├── AdventureWorks_Sales_2016.csv
│   ├── AdventureWorks_Sales_2017.csv
│   ├── AdventureWorks_Customers.csv
│   ├── AdventureWorks_Products.csv
│   ├── AdventureWorks_Product_Categories.csv
│   ├── AdventureWorks_Product_Subcategories.csv
│   ├── AdventureWorks_Calendar.csv
│   ├── AdventureWorks_Territories.csv
│   └── AdventureWorks_Returns.csv
│   └── git.json                   # ADF pipeline metadata config
│   └── silver_layer.ipynb         # PySpark Silver transformation notebook
│   └── gold_layer.sql             # Gold layer views and CETAS scripts
└── README.md
```

---

## ⚙️ Setup & Deployment

### Prerequisites

- Active Azure subscription
- Azure services provisioned: Data Factory, ADLS Gen2, Databricks Workspace, Synapse Analytics Workspace
- App Registration created in Azure Active Directory with **Storage Blob Data Contributor** role on the ADLS Gen2 account

### Steps

1. **Upload source data** — Push the `/Data` CSVs to GitHub or configure ADF to pull from this repository directly.

2. **Configure ADF** — Upload `git.json` to your ADLS container or Azure Blob Storage. Set up:
   - HTTP Linked Service (pointing to GitHub raw content base URL)
   - ADLS Gen2 Linked Service
   - Lookup → ForEach → Copy pipeline using the JSON metadata

3. **Run ADF Pipeline** — Trigger the pipeline to ingest all 10 tables into the Bronze layer.

4. **Configure Databricks** — In your Databricks workspace, set the Spark OAuth configurations in the notebook (replace placeholders with your actual Client ID, Secret, and Tenant ID from Key Vault or secrets).

5. **Run Silver Layer Notebook** — Execute `silver_layer.ipynb` to transform all Bronze CSVs to Silver Parquet files.

6. **Set up Synapse Gold Layer** — Create the external data source, file format, and run the Gold layer SQL scripts to create views and external tables.

7. **Connect Power BI** — Use the Synapse Serverless SQL endpoint as a data source in Power BI Desktop and build your reports.

---

## 📊 Key Concepts Demonstrated

- **Medallion Architecture** (Bronze / Silver / Gold) for governed, layered data processing
- **Dynamic Pipelines** in ADF using metadata-driven design patterns
- **PySpark Transformations** including schema inference, column derivation, `split()`, `concat_ws()`, `regexp_replace()`, and `to_timestamp()`
- **Lakehouse Pattern** combining data lake storage with SQL warehousing via Synapse Serverless
- **Parquet Format** for efficient columnar storage and faster analytical queries
- **OAuth 2.0 / Service Principal** authentication for secure cross-service access

---

## 🙋 Author

**Bhuwan Shrestha**

- GitHub: [@bhuwanshrestha1](https://github.com/bhuwanshrestha1)

---

## 📄 License

This project is open source and available under the [MIT License](LICENSE).
