# Uber Data Engineering Pipeline (Bronze → Silver → Gold)

## 📖 Project Overview
This project demonstrates an end-to-end **Data Engineering pipeline** using **Uber pickup data**.
The data is processed using the **Medallion Architecture (Bronze, Silver, Gold)** on **Databricks**.

The goal is to ingest raw data, apply transformations, create analytical aggregations,
and prepare data for **Data Warehousing and BI reporting**.

---

## 🏗️ Architecture Overview

Bronze Layer → Silver Layer → Gold Layer → Data Warehouse / BI Tools

- **Bronze**: Raw data ingestion
- **Silver**: Cleaned & transformed data
- **Gold**: Aggregated & analytics-ready data

---

## 🛠️ Tech Stack
- **Databricks**
- **Apache Spark (PySpark)**
- **Delta Lake**
- **DBFS / Unity Catalog**
- **GitHub**
- (Optional) **AWS Redshift / Power BI**

---

## 📂 Dataset Description
Uber pickup data contains the following columns:

- `lat` – Pickup latitude  
- `lon` – Pickup longitude  
- `pickup_timestamp` – Timestamp of pickup  
- `year` – Pickup year  
- `month` – Pickup month  
- `day` – Pickup day  
- `hour` – Pickup hour  

Data range: **April 2014 – September 2014**

---

## 🔄 Data Pipeline Explanation

### 🔹 Bronze Layer
- Raw Uber pickup files ingested as-is
- Stored in Delta format
- No transformations applied

---

### 🔹 Silver Layer
- Data cleaning and validation
- Extracted `year`, `month`, `day`, `hour` from timestamp
- Data stored month-wise:
  - april_month_transformation
  - may_month_transformation
  - june_month_transformation
  - july_month_transformation
  - august_month_transformation
  - september_month_transformation

---

### 🔹 Gold Layer
Aggregated datasets created for analytics and reporting.

#### 1️⃣ Day-Hour Level Aggregation
- Total trips per **year, month, day, hour**
- Table Name: `gold_day_hour_trips`

#### 2️⃣ Monthly Level Aggregation
- Total trips per **year, month**
- Table Name: `gold_monthly_trips`

These tables are optimized for **BI dashboards and data warehouse loading**.

---

## 📊 Sample Aggregations

**Monthly Trips**



## 🚀 How to Run the Project

1. Upload raw data to Databricks
2. Run Bronze layer ingestion notebooks
3. Execute Silver layer transformation notebooks (month-wise)
4. Run Gold layer aggregation notebook
5. Store final tables in Delta format
6. Connect Gold tables to:
   - Data Warehouse (Redshift)
   - BI tools (Power BI / Databricks SQL)

---

## 📈 Business Use Cases
- Peak hour analysis
- Monthly demand trends
- Operational planning
- BI reporting & dashboards

---

## 📌 Future Enhancements
- Load Gold data into **AWS Redshift**
- Create dashboards in **Power BI**
- Implement incremental data loads
- Add data quality checks

---

## 👤 Author
**Mehul Kumar**  
Aspiring Data Engineer  
GitHub: https://github.com/mehulkr7564



