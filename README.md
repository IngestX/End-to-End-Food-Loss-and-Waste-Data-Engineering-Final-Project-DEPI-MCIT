# Food Loss & Food Balance Data Engineering Pipeline (IngestX)

**Team IngestX • Digital Egypt Pioneers Initiative (DEPI) • Microsoft Data Engineer Track**

An end-to-end batch ELT data engineering pipeline integrating two global Food and Agriculture Organization (**FAOSTAT**) datasets from **2010 to 2023**:

- **FAO Food Loss Survey** (`17,280` records reporting crop loss percentages across supply-chain stages)
- **FAO Food Balance Sheets** (`373,670` wide records unpivoted into `5,231,380` annual country-item-measure observations)

Raw CSV datasets are published through a PySpark producer into **Apache Kafka**, landed in **Hadoop HDFS** (Bronze), cleansed and validated with automated quarantine routing in **Apache Spark** (Silver), and modeled into a **Galaxy Schema** warehouse in **Apache Hive** (Gold). The entire pipeline runs on a containerized Hadoop ecosystem built upon the [`usf-etman/bdss-cluster`](https://github.com/usf-etman/bdss-cluster/blob/main/README.md) Docker Compose architecture, orchestrated end-to-end by **Apache Airflow 3** (verified full run: `00:35:42`), and powers an FAO-styled **Streamlit** dashboard with a **Google Gemini Text-to-SQL AI Chatbot** alongside **DBeaver Desktop** for ad-hoc SQL exploration.

## System Architecture

![IngestX Big Data ELT Pipeline Architecture](docs/general_architecture_final.png)

## Dimensional Model (Gold Galaxy Schema)

The Gold warehouse (`food_loss_gold`) implements a **Galaxy Schema** where two fact tables share three conformed dimensions (`dim_date`, `dim_country`, `dim_item`), enabling direct cross-source comparison in `loss_vs_balance`:

| Table | Type | Row Count | Grain & Purpose |
| ----- | ----- | ----- | ----- |
| `dim_date` | Dimension | `14` | One row per year (`2010`–`2023`) with `decade` attribute |
| `dim_country` | Dimension | `226` | Conformed M49 country/area codes across both sources (`is_aggregate` flagged) |
| `dim_item` | Dimension | `124` | `123` harmonized FBS commodity items plus `-1` (`Unmapped`), with `is_group_total` flag |
| `fact_food_loss` | Fact | `11,999` | Aggregated survey metrics (`mean_loss`, `median_loss`, `min`, `max`, `record_count`) by country, CPC commodity, year, and stage (covers `17,079` survey rows) |
| `fact_food_balance` | Fact | `3,859,507` | Country-level balance-sheet values across `21` measures (`Production`, `Losses`, `Food`, `Import`, `Export`, etc.) |
| `loss_vs_balance` | Bridge / Mart | `3,647` | Country × FBS item × year comparison across `129` overlapping countries joining weighted survey loss % with balance-sheet `Losses / Production` |
| `rejects` | Audit | `961,089` | Isolated aggregate/regional rows (`AGGREGATE_AREA`: `99` survey + `960,990` balance) preserved with full `raw_json` payloads |

## Project Documentation (`docs/`)

All final technical specifications, data models, quality & test audits, job descriptions, and user guides are consolidated into two master documents inside `docs/`:

- [**Project Description (`Project_Description_IngestX.md`)**](docs/Project_Description_IngestX.md) — Executive summary, problem statement, 3-tier Medallion + Galaxy architecture stack, and Team IngestX roles
- [**Project Documentation (`Project_Documentation_IngestX.md`)**](docs/Project_Documentation_IngestX.md) — Consolidated master documentation covering:
  - **Part 1:** Project Planning, Scope & Team Job Descriptions
  - **Part 2:** Requirements Gathering (`US-01`–`US-15`, `UC-01`–`UC-05`, `FR-01`–`FR-20`, `NFR-01`–`NFR-18`)
  - **Part 3:** Data Dictionary & Schema Catalog (`food_loss_gold`, DBeaver ER diagram, 21 FBS elements, querying rules)
  - **Part 4:** Data Quality, Verified Airflow 3 DAG Run Proof (`00:35:42`), Test Report (`TC-01`–`TC-10`) & Bug Log (`BUG-01`–`BUG-05`)
  - **Part 5:** User Manual & System Deployment Guide

## Prerequisites & Hardware Requirements

| Resource | Recommended / Used | Notes |
| ----- | ----- | ----- |
| **Host OS** | Windows 10/11 (WSL2), Linux, or macOS | Docker Desktop / Docker Engine with Docker Compose v2+ |
| **RAM** | **16 GB host RAM** (12 GB allocated to Docker) | Minimum 9–12 GB for Docker; configure via `.wslconfig` on Windows |
| **CPU** | **6–8 logical cores** allocated to Docker | Higher core allocation speeds up Spark on YARN and Hive Tez queries |
| **Disk Space** | **20 GB free** | Docker images, HDFS data blocks (replication = 2), and Parquet layers |
| **API Key** | Google Gemini API Key *(optional)* | Required only for the dashboard's floating Text-to-SQL AI chatbot |

### Technology Stack Versions

- **Base Cluster Environment:** [`usf-etman/bdss-cluster`](https://github.com/usf-etman/bdss-cluster/blob/main/README.md) (extended with Apache Airflow 3 & Streamlit)
- **Ingestion & Messaging:** Apache Kafka `4.2.0` (KRaft mode), PySpark Kafka Producer
- **Storage & Compute:** Hadoop HDFS `3.4.2` (HA: 2 NameNodes, 3 JournalNodes, ZooKeeper `3.8.4`, 4 DataNodes), Apache Spark `4.1.1` on YARN (`Python 3.12`)
- **Warehouse & Metastore:** Apache Hive `4.1.0` (Tez `0.10.5`), PostgreSQL `15` Metastore, DBeaver Desktop (JDBC)
- **Orchestration & UI:** Apache Airflow `3.1.5`, Streamlit, Altair, Google GenAI SDK

## 1. Repository Setup & Raw Data Placement

1. **Clone the repository:**
   ```bash
   git clone https://github.com/<your-username>/<your-repo-name>.git
   cd <your-repo-name>
   ```

2. **Download the raw FAOSTAT CSV files** (excluded from Git due to file size) from the official FAO portals and place them in `volumes/data/raw/`:
   - **FAO Food Loss and Waste Database:** Download from the [FAO Food Loss and Waste Platform](https://www.fao.org/platform-food-loss-waste/flw-data/en/) (filter years `2010`–`2023`, export CSV as `Data.csv`).
   - **FAOSTAT Food Balance Sheets (Bulk Download — NOFLAG):** Download from [FAOSTAT Food Balance Sheets (FBS)](https://www.fao.org/faostat/en/#data/FBS) under *Bulk Downloads* (`All Data Normalized / NOFLAG` zip archive containing the main CSV and lookup files).

   Place the extracted files into the exact paths below:
   ```text
   volumes/data/raw/Data.csv                                          # FAO Food Loss Survey (17,280 rows)
   volumes/data/raw/FoodBalanceSheets_E_All_Data_NOFLAG.csv           # FAO Food Balance Sheets (373,670 rows)
   volumes/data/raw/lookups/FoodBalanceSheets_E_AreaCodes.csv         # FAO Area Codes lookup (426 rows)
   volumes/data/raw/lookups/FoodBalanceSheets_E_Elements.csv          # FAO Elements lookup (21 rows)
   ```
   *(Note: `volumes/data/mapping/commodity_map.csv` is already included in the repository.)*

3. **Configure environment variables:**
   Copy `.env.example` to `.env` in the repository root and add your Google Gemini API key:
   ```bash
   GEMINI_API_KEY=your-gemini-api-key-here
   GEMINI_MODEL=gemini-2.5-flash
   ```

4. **Configure WSL2 Docker memory (Windows users):**
   Create or update `C:\Users\<YourUser>\.wslconfig`:
   ```ini
   [wsl2]
   memory=12GB
   swap=8GB
   processors=8
   ```
   Apply changes via `wsl --shutdown` and restart Docker Desktop.

## 2. Starting the Cluster

The containerized cluster extends [`usf-etman/bdss-cluster`](https://github.com/usf-etman/bdss-cluster/blob/main/README.md) with Apache Airflow 3 and Streamlit. Refer to the [base cluster README](https://github.com/usf-etman/bdss-cluster/blob/main/README.md) for underlying HDFS HA, ZooKeeper, YARN, Kafka, and Hive architecture details.

Start the services in order so HDFS Quorum JournalNodes and ZooKeeper initialize before NameNodes:
```bash
# 1. Start the core Hadoop, Kafka, and Hive services
docker compose up -d

# 2. Start the Apache Airflow service profile
docker compose --profile airflow up -d

# 3. Verify core containers (master1, master2, worker4, airflow) report 'healthy'
docker compose ps

# 4. Verify HDFS High Availability & live DataNodes
docker exec worker4 hdfs haadmin -getAllServiceState
docker exec worker4 hdfs dfsadmin -report | grep "Live datanodes"
```

> **Important:** To stop the cluster safely without losing HDFS blocks or Kafka topics, always use `docker compose stop` (and `docker compose start` to resume). **Never run `docker compose down`** unless you intend to wipe container state and re-run ingestion from scratch.

## 3. Running the ELT Pipeline

### Option A: Automated Orchestration via Apache Airflow 3 (Recommended)

1. Ensure the Airflow profile is running (`docker compose --profile airflow up -d`) and retrieve the generated Airflow admin password:
   ```bash
   docker exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
   ```

2. Open **http://localhost:8080**, sign in, unpause **`food_loss_pipeline`**, and click **Trigger DAG**.

3. The DAG executes 9 sequential `@task` steps in **~35 minutes, 42 seconds** (`00:35:42` verified production duration):
   `check_cluster` ─► `reset_topics` ─► `publish_to_kafka` ─► `bronze_load` ─► `silver_food_loss` ─► `silver_commodity_map` ─► `silver_food_balance` ─► `gold_model` ─► `check_pipeline`

4. Confirm the final task (`check_pipeline`) succeeds and prints `PIPELINE CHECK OK`.

### Option B: Manual Step-by-Step Execution

Run the Spark jobs inside `worker4` (`docker exec -it worker4 bash`):
```bash
spark-submit --master local[*] /data/jobs/kafka_producer_spark.py
spark-submit --master yarn /data/jobs/bronze_load.py --expect-loss 17280 --expect-balance 374117
spark-submit --master yarn /data/jobs/silver_food_loss.py
spark-submit --master yarn /data/jobs/silver_commodity_map.py
spark-submit --master yarn /data/jobs/silver_food_balance.py
spark-submit --master yarn /data/jobs/gold_model.py
spark-submit --master local[*] /data/jobs/check_pipeline.py
```

### Register External Tables in Apache Hive

Execute the DDL script (`volumes/data/sql/gold_tables.sql`) via Beeline or DBeaver Desktop:
```bash
docker exec -it hive beeline -u "jdbc:hive2://localhost:10000" -n user -f /data/sql/gold_tables.sql
```

## 4. Analytics Dashboard, AI Chatbot & DBeaver Desktop

### Launch the Streamlit Dashboard

```bash
docker compose --profile streamlit up -d --build streamlit
```

Open **http://localhost:8501** to explore five interactive views:

1. **Overview** — Global KPIs (weighted survey loss %, total study records, countries covered, balance-sheet losses in `1,000 t`), top commodities, and annual trends
2. **Loss Explorer** — Granular drill-down by supply-chain stage (`Farm`, `Harvest`, `Transport`, `Storage`, `Processing`, `Retail`) with study counts and collection methods
3. **Survey vs. Balance Sheets** — Cross-source comparison across `129` overlapping countries and harmonized FBS commodities
4. **Balance Explorer** — Analysis of all `21` FAO Food Balance elements (`Production`, `Domestic Supply`, `Imports`, `Exports`, `Food`, `Feed`, `Seed`, `Losses`)
5. **Data Quality** — End-to-end Bronze → Silver → Gold row-count audit and quarantine breakdown (`DUPLICATE`, `NULL_VALUE`, `UNMAPPED_ITEM`, `AGGREGATE_AREA`)
6. **Floating AI Data Assistant** — Translates plain-English questions into validated, read-only HiveQL `SELECT` queries, displays the generated SQL, and renders results + charts

### Connect via DBeaver Desktop (Host Machine)

Create a new **Apache Hive** connection in DBeaver Desktop:

- **Host:** `localhost` | **Port:** `10000` | **Database:** `food_loss_gold` | **Username:** `user` *(blank password)*

## 5. Service Ports Reference

| Service | Host URL / Port | Purpose |
| ----- | ----- | ----- |
| **Streamlit Dashboard** | `http://localhost:8501` | Interactive BI dashboard & Gemini SQL chatbot |
| **Apache Airflow 3** | `http://localhost:8080` | Pipeline DAG scheduling, monitoring & logs |
| **HiveServer2 (JDBC / UI)** | `localhost:10000` / `http://localhost:10002` | SQL warehouse endpoint (DBeaver & Streamlit) |
| **HDFS NameNode UI** | `http://localhost:9870` (or `19870` / `29870`) | Active & Standby NameNode cluster status |
| **YARN ResourceManager** | `http://localhost:18088` / `28088` | Spark on YARN job execution tracking |
| **Spark History / UI** | `http://localhost:18080` / `4040` | Spark stage metrics & DAG visualization |
| **Apache Kafka** | `localhost:9092` | KRaft broker (`food_loss_raw`, `food_balance_raw`) |
| **PostgreSQL Metastore** | `localhost:6432` | Hive metastore database |

## 6. Repository Structure

```text
├── docker-compose.yml                        # Multi-node Hadoop, Kafka, Hive, Airflow & Streamlit services
├── .env.example                              # Environment template (copy to .env)
├── .gitignore                                # Excludes secrets, raw CSVs, backups & HDFS runtime metadata
├── README.md                                 # Project overview, setup & execution guide
├── docs/                                     # Architecture diagrams, ERD & final documentation
│   ├── general_architecture_final.png
│   ├── erd_gold_diamonds.png
│   ├── Project_Description_IngestX.md        # Final Project Description
│   └── Project_Documentation_IngestX.md      # Final Master Project Documentation
├── env_files/                                # Hadoop, Hive, Spark & ZooKeeper environment configs
└── volumes/
    ├── airflow/dags/
    │   └── food_loss_pipeline.py             # End-to-end 9-task Airflow ELT DAG
    ├── data/
    │   ├── jobs/                             # PySpark producer, Bronze, Silver, Gold & QA scripts
    │   ├── mapping/
    │   │   └── commodity_map.csv             # Harmonized CPC-to-FBS item mapping table
    │   └── sql/
    │       └── gold_tables.sql               # Hive external table DDL script
    └── streamlit/
        ├── Dockerfile
        ├── requirements.txt
        └── app.py                            # FAO-branded Streamlit dashboard & Gemini AI chatbot
```

## 7. Team IngestX

| Member | Role | Key Responsibilities |
| ----- | ----- | ----- |
| **Mohammad** | Team Leader & Data Engineer (Ingestion) | Project management, PySpark Kafka producer, Bronze layer & repository maintenance |
| **Amen** | Data Engineer (Silver Processing) | PySpark Silver layer transformations, year unpivoting & quarantine logic |
| **Abdelrahman** | Big Data & Infrastructure Engineer | Docker Compose Hadoop/Kafka cluster & Apache Airflow orchestration |
| **Eyad** | Data Modeler & BI Developer | Gold Galaxy Schema modeling, Hive DDL & Streamlit analytics dashboard |
| **Omar** | Quality Assurance & Documentation Lead | Pipeline reconciliation checks (`check_pipeline.py`), test reports & documentation |

## 8. Data Attribution & Acknowledgements

- **Data Sources:** Food and Agriculture Organization of the United Nations — [FAO Food Loss and Waste Database](https://www.fao.org/platform-food-loss-waste/flw-data/en/) & [FAOSTAT Food Balance Sheets](https://www.fao.org/faostat/en/#data/FBS) (`2010`–`2023`). *Disclaimer: This is an academic capstone project developed under the Digital Egypt Pioneers Initiative (DEPI) and is not an official FAO product.*
- **Base Cluster Architecture:** Adapted from the open-source [`usf-etman/bdss-cluster`](https://github.com/usf-etman/bdss-cluster/blob/main/README.md) Dockerized Hadoop & Big Data ecosystem repository, extended with Apache Airflow 3 and Streamlit.