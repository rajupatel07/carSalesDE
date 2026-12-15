<div align="center">

# 🚗💨 carSalesDE

### *End-to-End Azure Data Engineering Project — From Raw CSV to a Star-Schema Gold Layer*

![Azure](https://img.shields.io/badge/Microsoft_Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![ADF](https://img.shields.io/badge/Azure_Data_Factory-0062AD?style=for-the-badge&logo=azuredevops&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?style=for-the-badge&logo=delta&logoColor=white)
![Azure SQL](https://img.shields.io/badge/Azure_SQL-CC2927?style=for-the-badge&logo=microsoftsqlserver&logoColor=white)
![GitHub](https://img.shields.io/badge/GitHub-181717?style=for-the-badge&logo=github&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139?style=for-the-badge&logo=databricks&logoColor=white)

`Full Load` ✦ `Incremental Load` ✦ `Watermarking` ✦ `Medallion Architecture` ✦ `SCD Type-1` ✦ `Star Schema` ✦ `Unity Catalog`

</div>

---

## 📌 Table of Contents

1. [✨ Project Overview](#-project-overview)
2. [🏗️ Architecture](#️-architecture)
3. [☁️ Azure Resources](#️-azure-resources)
4. [🏭 Azure Data Factory Pipelines](#-azure-data-factory-pipelines)
5. [🧱 Databricks Medallion Layers](#-databricks-medallion-layers)
6. [⭐ Gold Star Schema](#-gold-star-schema)
7. [⚙️ Orchestration — Databricks Job](#️-orchestration--databricks-job)
8. [📂 Repository Structure](#-repository-structure)
9. [🧠 Key Concepts Implemented](#-key-concepts-implemented)
10. [🐞 Challenges & Fixes](#-challenges--fixes)
11. [🚀 How to Run](#-how-to-run)

---

## ✨ Project Overview

> **Goal:** Build a production-style, incremental data platform for **car sales** data that lands raw files from GitHub, moves them through Azure, and models them in Databricks into an analytics-ready **star schema**.

| 📥 Input | 🔄 Processing | 📤 Output |
| --- | --- | --- |
| `SalesData.csv` — 🟦 **Full / Initial Load** | Azure Data Factory ➜ Azure SQL ➜ ADLS Gen2 | ⭐ `factSales` + 4 dimension tables |
| `IncrementalSales.csv` — 🟩 **Incremental Load** | Watermark-driven delta copy ➜ Databricks PySpark | 🥇 Delta tables in Unity Catalog `catcars.gold` |

---

## 🏗️ Architecture

```mermaid
flowchart LR
    GH["🐙 GitHub<br/>SalesData.csv<br/>IncrementalSales.csv"]
    SQL[("🗄️ Azure SQL DB<br/>tblCarsData<br/>tblWaterMark")]
    BR["🥉 ADLS Gen2<br/>bronze / rawData<br/>(Parquet)"]
    SV["🥈 ADLS Gen2<br/>silver / carSales<br/>(Parquet)"]
    GD["🥇 ADLS Gen2 + Unity Catalog<br/>gold / dims + fact<br/>(Delta)"]
    BI["📊 Analytics / BI"]

    GH -- "ADF Pipeline 1<br/>Full Load" --> SQL
    SQL -- "ADF Pipeline 2<br/>Incremental + Watermark" --> BR
    BR -- "Databricks<br/>nbSilver" --> SV
    SV -- "Databricks<br/>dim & fact notebooks" --> GD
    GD --> BI
```

<details>
<summary>🖼️ <b>ASCII view (click to expand)</b></summary>

```
 ┌──────────┐   ADF #1    ┌──────────────┐   ADF #2 (watermark)   ┌─────────────┐
 │ 🐙 GitHub │ ──────────▶ │ 🗄️ Azure SQL │ ─────────────────────▶ │ 🥉 BRONZE    │
 │  CSV files│  Full Load  │ tblCarsData  │   Incremental Copy     │ rawData     │
 └──────────┘             └──────────────┘                        └──────┬──────┘
                                                                          │ nbSilver
                                                                          ▼
 ┌──────────────┐   dims + fact notebooks   ┌─────────────┐        ┌─────────────┐
 │ 📊 BI / SQL   │ ◀──────────────────────── │ 🥇 GOLD      │ ◀───── │ 🥈 SILVER    │
 │  Analytics   │                           │ Star Schema │        │ carSales    │
 └──────────────┘                           └─────────────┘        └─────────────┘
```

</details>

---

## ☁️ Azure Resources

All resources live inside a single **Resource Group** 📦

| Icon | Resource | Purpose |
| :---: | --- | --- |
| 🗃️ | **ADLS Gen2** (`rs0datalakecar`) | Data lake with `bronze`, `silver`, `gold` containers |
| 🏭 | **Azure Data Factory** | Ingestion & incremental orchestration |
| 🖥️ | **Azure SQL Server** | Logical server hosting the database |
| 🗄️ | **Azure SQL Database** | Staging tables `tblCarsData` and `tblWaterMark` |
| 🧱 | **Azure Databricks** | PySpark transformations, Delta Lake, Unity Catalog, Jobs |

---

## 🏭 Azure Data Factory Pipelines

### 🛠️ Prerequisites (Azure SQL)

* 📋 `tblCarsData` — schema created up-front to receive the sales data.
* 🔖 `tblWaterMark` — holds the last processed `Date_Id`, seeded with the default value **`DT00000`**.

### 🟦 Pipeline 1 — Initial Full Load

```
🐙 GitHub (HTTP linked service)  ──▶  📋 Copy Activity  ──▶  🗄️ Azure SQL DB (tblCarsData)
```

* 🔌 **Linked Service 1:** GitHub (source)
* 🔌 **Linked Service 2:** Azure SQL Database (sink)
* 🔌 **Linked Service 3:** ADLS Gen2 (used by the next pipeline to land data in the lake)

### 🟩 Pipeline 2 — Incremental Load with Watermark

```mermaid
flowchart LR
    A["🔍 Lookup<br/><b>lastLoad</b>"] --> C["📋 Copy<br/><b>cpIncremData</b>"]
    B["🔍 Lookup<br/><b>currentLoad</b>"] --> C
    C --> D["⚙️ Stored Procedure<br/><b>spWatermarkUpd</b>"]
    C -. "Parquet" .-> E[("🥉 ADLS bronze/rawData")]
```

| # | Activity | Type | Logic |
| :-: | --- | --- | --- |
| 1️⃣ | `lastLoad` | 🔍 Lookup | `SELECT * FROM tblWaterMark` → previous watermark |
| 2️⃣ | `currentLoad` | 🔍 Lookup | `SELECT MAX(Date_Id) AS maxDate FROM tblCarsData` → newest date |
| 3️⃣ | `cpIncremData` | 📋 Copy | Copies only the new window of rows from SQL ➜ ADLS bronze |
| 4️⃣ | `spWatermarkUpd` | ⚙️ Stored Proc | Moves the watermark forward to `maxDate` |

**🎯 Incremental source query**

```sql
SELECT *
FROM   tblCarsData
WHERE  Date_Id >  '@{activity('lastLoad').output.value[0].last_load}'
  AND  Date_Id <= '@{activity('currentLoad').output.value[0].maxDate}'
```

> 💡 **Why `<=`?** Because the watermark is moved to `maxDate` after each run, the upper bound must be **inclusive** — otherwise rows for the latest date would be skipped forever.

---

## 🧱 Databricks Medallion Layers

| Layer | Location | Format | Built by |
| --- | --- | --- | --- |
| 🥉 **Bronze** | `abfss://bronze@rs0datalakecar.dfs.core.windows.net/rawData` | Parquet | ADF Pipeline 2 |
| 🥈 **Silver** | `abfss://silver@rs0datalakecar.dfs.core.windows.net/carSales` | Parquet | `nbSilver` |
| 🥇 **Gold** | `abfss://gold@rs0datalakecar.dfs.core.windows.net/<table>` ➜ `catcars.gold.*` | Delta (external, Unity Catalog) | `dimFactGold/*` |

### 🥈 Silver — `nbSilver`

* 🏛️ Creates Unity Catalog objects: catalog `catCars`, schemas `silver` & `gold`.
* 📖 Reads raw Parquet from bronze.
* 🧪 Transformations:
  * `modelCat` ➜ brand prefix split from `Model_Id` (e.g. `Toy-M101` ➜ `Toy`)
  * `totalRevenue` ➜ `Revenue × Units_Sold`
* 📊 Quick analysis: total units sold per `Year` × `BranchName`.
* 💾 Writes the cleansed dataset to `silver/carSales`.

**Silver columns:** `Branch_Id` · `Dealer_Id` · `Model_Id` · `Revenue` · `Units_Sold` · `Date_Id` · `Day` · `Month` · `Year` · `BranchName` · `DealerName` · `modelCat` · `totalRevenue`

### 🥇 Gold — Dimensions & Fact

Every dimension notebook follows the same **incremental surrogate-key + SCD Type-1** recipe 👇

```
 1. 🎛️  Widget  incrementalFlag  ('0' = initial run, '1' = incremental run)
 2. 📥  df_src   ← distinct business keys from silver
 3. 📦  df_sink  ← existing dimension (or empty schema on first run)
 4. 🔗  LEFT JOIN src ⟶ sink on business key
 5. 🔀  Split   ➜ df_filter_old (key exists)  |  df_filter_new (key is NULL)
 6. 🔢  New surrogate key = row_number() + MAX(existing key)
 7. ➕  df_final = new ∪ old
 8. 🔁  MERGE (upsert) into Delta  ➜ whenMatchedUpdateAll / whenNotMatchedInsertAll
        or first-time write with saveAsTable
```

---

## ⭐ Gold Star Schema

```mermaid
erDiagram
    factSales }o--|| dimModel  : dimModelKey
    factSales }o--|| dimBranch : dimBranchKey
    factSales }o--|| dimDealer : dimDealerKey
    factSales }o--|| dimDate   : dimKeyDate

    factSales {
        long Revenue
        long Units_Sold
        int  dimBranchKey FK
        int  dimKeyDate   FK
        int  dimDealerKey FK
        int  dimModelKey  FK
    }
    dimModel {
        int    dimModelKey PK
        string Model_Id
        string modelCat
    }
    dimBranch {
        int    dimBranchKey PK
        string Branch_Id
        string BranchName
    }
    dimDealer {
        int    dimDealerKey PK
        string Dealer_Id
        string DealerName
    }
    dimDate {
        int    dimKeyDate PK
        string Date_Id
    }
```

| Table | 🔑 Surrogate Key | 🏷️ Business Key | 📓 Notebook |
| --- | --- | --- | --- |
| 🚘 `catcars.gold.dimModel` | `dimModelKey` | `Model_Id` | `dimForModel` |
| 🏢 `catcars.gold.dimBranch` | `dimBranchKey` | `Branch_Id` | `dimForBranch` |
| 🤝 `catcars.gold.dimDealer` | `dimDealerKey` | `Dealer_Id` | `dimForDealer` |
| 📅 `catcars.gold.dimDate` | `dimKeyDate` | `Date_Id` | `dimForDate` |
| 💰 `catcars.gold.factSales` | — (composite of 4 FKs) | one row per sale | `factTbl` |

> 🎯 **Fact grain:** one row per unique combination of `Date_Id` + `Branch_Id` + `Dealer_Id` + `Model_Id`.

---

## ⚙️ Orchestration — Databricks Job

Job **`dataModel`** runs the whole Databricks side as a DAG 🔀

```mermaid
flowchart LR
    S["🥈 silver<br/>nbSilver"] --> M["🚘 dimModel"]
    S --> B["🏢 dimBranch"]
    S --> D["🤝 dimDealer"]
    S --> T["📅 dimDate"]
    M --> F["💰 factSales<br/>factTbl"]
    B --> F
    D --> F
    T --> F
```

* ⚡ The four dimensions run **in parallel** after silver.
* 🎛️ Each dimension task receives `incrementalFlag = 1` as a task parameter.
* 🧩 `factSales` runs only when **all** dimensions succeed.

---

## 📂 Repository Structure

```
carSalesDE/
├── 📄 README.md
├── 📁 rawData/
│   ├── 🟦 SalesData.csv            # initial full load
│   └── 🟩 IncrementalSales.csv     # incremental load
└── 📁 Notebooks/
    ├── 🥈 nbSilver                 # bronze ➜ silver
    └── 📁 dimFactGold/
        ├── 🚘 dimForModel          # dimModel
        ├── 🏢 dimForBranch         # dimBranch
        ├── 🤝 dimForDealer         # dimDealer
        ├── 📅 dimForDate           # dimDate
        └── 💰 factTbl              # factSales
```

---

## 🧠 Key Concepts Implemented

| Concept | Where |
| --- | --- |
| 🔖 **Watermark-based incremental ingestion** | ADF Pipeline 2 + `tblWaterMark` |
| 🧱 **Medallion architecture** (Bronze ➜ Silver ➜ Gold) | ADLS Gen2 containers |
| 🏛️ **Unity Catalog** governance | `catcars.silver`, `catcars.gold` |
| 🔢 **Surrogate keys** with `row_number()` + max key | All dimension notebooks |
| 🔁 **SCD Type-1 upsert** via Delta `MERGE` | All dimension notebooks + `factTbl` |
| 🎛️ **Parameterized notebooks** (`dbutils.widgets`) | `incrementalFlag` |
| ⭐ **Dimensional modeling** | Star schema in gold |
| 🔀 **Multi-task job orchestration** | Databricks Job `dataModel` |

---

## 🐞 Challenges & Fixes

> Real issues hit while building the project — and how they were solved 🛠️

| # | ❌ Problem | 🔍 Root Cause | ✅ Fix |
| :-: | --- | --- | --- |
| 1 | `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` in `dimDate` | Max surrogate key was hard-coded to `0`, so new keys collided with existing ones | Read `incrementalFlag` widget and fetch `MAX(dimKeyDate)` on incremental runs |
| 2 | `DELTA_MERGE_UNRESOLVED_EXPRESSION` on `totalRevenue` | Old column survived in the external Delta path after the table was dropped | Removed the stale column from `dimDate` |
| 3 | `dimBranch` growing on every run ➜ duplicated `factSales` | Notebook checked a non-existent table name (`dim_branch`) | Pointed checks to `catcars.gold.dimBranch` |
| 4 | `DELTA_FAILED_TO_MERGE_FIELDS` on `dimModelKey` | Existing Delta files stored `long`, new DataFrame produced `int` | Added `overwriteSchema = true` to the full-load write |
| 5 | Latest-date rows never reached the lake | Incremental query used `Date_Id < maxDate` | Changed to `Date_Id <= maxDate` |

---

## 🚀 How to Run

```
 Step 1 ☁️  Provision the Azure resources in one Resource Group
 Step 2 🗄️  Create tblCarsData + tblWaterMark (seed 'DT00000') + spWatermarkUpd in Azure SQL
 Step 3 🟦  Run ADF Pipeline 1  ➜ full load GitHub ➜ Azure SQL
 Step 4 🟩  Run ADF Pipeline 2  ➜ incremental copy Azure SQL ➜ ADLS bronze
 Step 5 🧱  Run Databricks Job `dataModel`
            • first ever run   ➜ incrementalFlag = 0
            • every next run   ➜ incrementalFlag = 1
 Step 6 📊  Query catcars.gold.factSales joined with the dimensions 🎉
```

**🔎 Sample analytics query**

```sql
SELECT  m.modelCat,
        b.BranchName,
        SUM(f.Revenue)    AS total_revenue,
        SUM(f.Units_Sold) AS total_units
FROM    catcars.gold.factSales f
JOIN    catcars.gold.dimModel  m ON f.dimModelKey  = m.dimModelKey
JOIN    catcars.gold.dimBranch b ON f.dimBranchKey = b.dimBranchKey
GROUP BY m.modelCat, b.BranchName
ORDER BY total_revenue DESC;
```

---

<div align="center">

### 🌟 If you found this project helpful, give it a ⭐ on GitHub!

**Built with ❤️ using Azure ☁️ · Data Factory 🏭 · Databricks 🧱 · Delta Lake 🔺**

</div>
