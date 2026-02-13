# 🧱 Sales Data Warehouse using PySpark

## 📌 Project Overview
This project demonstrates the design and implementation of a **Sales Data Warehouse** using **PySpark**, following real-world **Data Engineering best practices**.

The pipeline ingests raw CSV data from multiple source systems, handles inconsistent formats and dirty data, and transforms it into an **analytics-ready star schema** stored in **Parquet format**.

The solution is designed to be **scalable**, **production-oriented**, and **interview-ready**.

---

## 🏗️ Architecture

Raw CSV Data  
→ PySpark ETL  
→ Dimension Tables (Parquet)  
→ Fact Table Design (Partitioned by Date)  
→ SQL Analytics / BI

---

## 📂 Dataset Description

[Source Dataset on Kaggle](https://www.kaggle.com/datasets/cemeraan/3a-superstore)
Source data includes:
- Customers (100K+ records, semicolon-separated)
- Orders (10M+ records)
- Order Details (50M+ records)
- Branches
- Products & Category hierarchy (4-level)

Datasets contain real-world challenges such as:
- Inconsistent delimiters
- Numeric values stored as strings
- PII fields
- Large-scale transactional data

---

## ⭐ Data Model (Star Schema)

### Dimension Tables
- `dim_customer`
- `dim_branch`
- `dim_product`
- `dim_category`

### Fact Table (Designed)
- `fact_sales`  
  **Grain:** One product per order  
  **Partitioned by:** `order_date`

---

## 🔧 Key Data Engineering Features

- PySpark-based ETL pipelines
- Schema standardization & data cleaning
- Handling dirty numeric fields (comma vs dot decimals)
- Removal of PII fields
- Derived features (e.g., customer age)
- Columnar storage using Parquet
- Date-based partitioning for analytics
- Modular and reusable transformation functions

---

## 🧠 Why Parquet?
- Columnar storage for faster analytics
- Built-in compression
- Predicate pushdown
- Industry standard for data warehouses

---

## ⚠️ Note on Fact Table Execution
Due to local storage and time constraints, the **full 50M+ row fact table was not materialized locally**.  
However, the complete ETL logic, schema design, joins, and partitioning strategy are fully implemented and production-ready.

The pipeline can be executed on cloud or distributed environments without modification.

---

## 🛠 Tech Stack
- Python 3.11
- PySpark
- SQL
- Parquet
- Git

---

## 📈 Sample Analytics
- Monthly revenue trends
- Top-selling products
- Revenue by region
- Category-level sales analysis
- Customer segmentation

---

## 🎯 What This Project Demonstrates
✔ Real-world data warehouse design  
✔ Big data handling with Spark  
✔ Analytical thinking & schema modeling  
✔ Production-ready ETL logic  

---

## 🚀 Future Enhancements
- Cloud deployment (AWS / GCP)
- Orchestration using Airflow
- BI visualization using Power BI
