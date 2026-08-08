# 🏨 Hotel Bookings ELT Pipeline with Astro, Airflow & GCP

![Google Cloud](https://img.shields.io/badge/GoogleCloud-%234285F4.svg?style=for-the-badge&logo=google-cloud&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-669DF6.svg?style=for-the-badge&logo=google-cloud&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=Apache%20Airflow&logoColor=white)
![Astronomer](https://img.shields.io/badge/Astronomer-000000?style=for-the-badge&logo=astronomer&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-003B57?style=for-the-badge&logo=postgresql&logoColor=white)

## 📌 Project Overview
An automated ELT data pipeline built to ingest, transform, and analyze global hotel booking records. Orchestrated via **Apache Airflow using the Astro CLI**, this project loads raw booking data from Google Cloud Storage (GCS) into BigQuery. It leverages modular SQL to build an analytics-ready reporting layer designed to track cancellation trends, booking lead times, and Average Daily Rate (ADR) metrics.

**Business Goal:** Provide hospitality stakeholders with centralized, BI-ready data marts that eliminate manual data prep and enable real-time dashboarding for revenue and operational analysis.

---

## 🏗️ Architecture & Workflow

The pipeline utilizes **Astronomer (Astro)** to containerize and manage the Airflow environment, ensuring seamless local development and deployment parity with production.

1. **Extraction & Loading:** Airflow sensors detect new CSV files in a GCS bucket, triggering the `GCSToBigQueryOperator` to ingest data into a staging BigQuery dataset.
2. **Transformation:** `BigQueryInsertJobOperator` executes layered, decoupled SQL queries to clean null values, standardize date formats, and aggregate metrics.
3. **Serving:** The final pipeline step generates optimized reporting views (Gold layer) for immediate BI tool consumption.

---

## 📊 Data Modeling Strategy 

The BigQuery warehouse is structured sequentially to separate raw data from finalized business logic.

| Layer | Dataset | Purpose |
| :--- | :--- | :--- |
| **Bronze (Staging)** | `raw_hotel_data` | Direct 1:1 copy of the source GCS data. Preserves historical raw data for auditing. |
| **Silver (Transformed)** | `transformed_hotel_data` | Cleansed tables with standardized column names, casted data types, and filtered anomalies (e.g., negative ADT). |
| **Gold (Reporting)** | `reporting_hotel_marts` | Highly aggregated views focusing on specific business domains: Cancellation Rates, Revenue (ADR), and Lead-Time forecasting. |

---

![Star Schema](./star_schema.png)

## ⚙️ Key Engineering Decisions

* **Astro CLI for Orchestration:** Leveraged Astronomer to run Airflow within Docker containers. This eliminates Python dependency conflicts, drastically speeds up local DAG testing, and aligns with modern enterprise deployment practices.
* **SQL Decoupling:** Transformation logic is maintained in standalone `.sql` files within the Airflow project structure. This prevents DAG clutter and allows for easier version control of business logic.
* **Idempotent Pipeline Design:** All BigQuery loading and transformation tasks are designed to be fully idempotent using `WRITE_TRUNCATE` and strict partitioning, ensuring the pipeline can be rerun without duplicating data.

---

## 🚀 How to Run Locally

**Prerequisites:**
* Docker installed and running.
* Astro CLI installed (`brew install astro` on macOS).
* A GCP project with BigQuery and GCS enabled, plus a configured Service Account JSON key.

**1. Clone the repository**
```bash
git clone [https://github.com/Liao993/Hotel-Bookings-ELT-Data-Transformation-with-GCP-bigQuery-Airflow-and-Astro.git](https://github.com/Liao993/Hotel-Bookings-ELT-Data-Transformation-with-GCP-bigQuery-Airflow-and-Astro.git)
cd Hotel-Bookings-ELT-Data-Transformation-with-GCP-bigQuery-Airflow-and-Astro