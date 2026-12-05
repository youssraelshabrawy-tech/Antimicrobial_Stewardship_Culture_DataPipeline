# Antimicrobial Stewardship & Clinical Culture Data Pipeline
**Digital Egypt Pioneers Initiative (DEPI) — Data Engineering Track**

An end-to-end hybrid real-time and batch ETL data pipeline that ingests hospital patient demographics, microbiology culture/AST results, and antibiotic administration records into a validated **Star Schema Data Warehouse** (`740,446` clinical events).

![Project Roadmap](docs/project_roadmap.jpg)

---

## Project Overview & Business Problem
* **Clinical Challenge:** Delayed Antimicrobial Susceptibility Testing (AST) reporting and fragmented hospital records (patient demographics, microbiology cultures, and medication administrations) hinder timely antimicrobial stewardship and increase resistance risks.
* **Solution:** A unified, containerized data engineering pipeline combining real-time streaming (Apache Kafka) and automated batch transformations (dbt Core & DuckDB) orchestrated by Apache Airflow to deliver reliable, analytics-ready clinical marts.

---

## Architecture & Technology Stack
* **Orchestration:** Apache Airflow (Astro CLI) — 5-stage automated workflow (`antimicrobial_stewardship_pipeline`)
* **Real-Time Streaming:** Apache Kafka & Zookeeper (`scripts/kafka_producer.py`, `scripts/kafka_consumer.py`)
* **Data Warehouse & Storage:** DuckDB (`clinical_dwh.duckdb`)
* **Data Modeling & Quality Assurance:** dbt Core (Staging Views, Star Schema Dimensions & Fact Marts, Automated Schema & Referential Integrity Tests)
* **Containerization & Language:** Docker, Docker Compose, Python, SQL

---

## Star Schema Data Warehouse Metrics
| Table | Role | Row Count | Description |
| :--- | :--- | :---: | :--- |
| **`fact_clinical_records`** | Fact Table | **740,446** | Consolidated clinical events (`380,045` Culture/AST + `360,401` Antibiotic Administrations) |
| **`dim_encounter`** | Dimension | **150,000** | Hospital patient admissions and encounters |
| **`dim_patient`** | Dimension | **145,805** | Unique patient demographics |
| **`dim_date`** | Dimension | **771** | Calendar date attributes spanning the clinical timeline |
| **`dim_antibiotic`** | Dimension | **26** | Tested and administered antimicrobial agents |
| **`dim_isolate`** | Dimension | **10** | Isolated microorganisms |
| **`dim_specimen`** | Dimension | **6** | Clinical specimen types (`Blood`, `Urine`, `Pus`, etc.) |

---

## Repository Structure
```text
├── dags/                  # Apache Airflow DAG definitions
├── dbt/                   # dbt models (staging & Star Schema marts) and tests
├── docs/                  # Project documentation and roadmap infographic
│   ├── PROJECT_DOCUMENTATION.md
│   └── project_roadmap.jpg
├── scripts/               # Kafka producer, consumer, and ingestion scripts
├── tests/                 # Pipeline validation and quality checks
├── DEPI_Antimicrobial_Project.pdf
├── Dockerfile
├── docker-compose.override.yml
└── requirements.txt
