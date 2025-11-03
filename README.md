# 🏗️ E-Commerce Data Pipeline

## 📖 Overview
This project automates a complete **ETL (Extract, Transform, Load)** workflow for e-commerce data, converting raw CSV files into **clean, structured, and analytics-ready tables** hosted in **Snowflake**.

It showcases the end-to-end journey of data — from ingestion to transformation, orchestration, and final analytical reporting — using industry-grade data engineering tools.

🔗 **Dataset Source:** [Brazilian E-Commerce Public Dataset by Olist (Kaggle)](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce?resource=download&select=olist_products_dataset.csv)

---

## ⚙️ Tech Stack
- **Apache Airflow** – Workflow orchestration and scheduling
- **PySpark** – Distributed data extraction and transformation
- **Snowflake** – Cloud data warehouse for scalable storage and analytics
- **Python** – Core scripting and integration logic

---

## 🔄 Pipeline Workflow

### **1️⃣ Extract**
- Reads multiple raw CSV files (Customers, Orders, Order_Items) into **Spark DataFrames**
- Handles missing values, trims whitespace, and standardizes column names

### **2️⃣ Transform**
Cleans and standardizes data in PySpark:
- Converts data types
- Removes duplicates
- Normalizes inconsistent columns
- Enforces schema consistency across datasets

🧾 **Transformed Tables:**
- `CUSTOMERS`
- `ORDERS`
- `ORDER_ITEMS`

### **3️⃣ Analytics**
Performs business-driven aggregations to generate actionable insights:
- `TOP_CITIES` → Cities with the highest order volumes
- `MOST_PREFERRED_PAYMENT` → Most frequently used payment methods
- `TOP_CUSTOMERS` → Customers contributing the most to total revenue

### **4️⃣ Load**
Uploads final tables to **Snowflake**, organized by schema:
- `TRANSFORMED` → Cleaned tables (`CUSTOMERS`, `ORDERS`, `ORDER_ITEMS`)
- `ANALYTICS` → Insight tables (`TOP_CITIES`, `MOST_PREFERRED_PAYMENT`, `TOP_CUSTOMERS`)

---

## 🧩 Airflow DAG Workflow

| Task ID | Description |
|----------|-------------|
| `extract` | Imports raw CSVs into Spark DataFrames |
| `transform` | Cleans and standardizes the data |
| `analytics` | Generates analytical summaries |
| `load_to_snowflake` | Loads data into Snowflake schemas |

📈 **Workflow Visualization:**
![DAG Graph](images/DAG_Graph.jpg)

---

## 📂 Project Structure
```
E-Commerce-Data-Pipeline/
├── dags/
│   └── ecomm_pipeline_dag.py        # Airflow DAG controlling ETL process
├── raw_data/                        # Raw input datasets
├── transformed_data/                # Cleaned data outputs
├── tables_analytics/                # Analytical summaries
├── images/                          # DAG graph and visual assets
└── README.md                        # Project documentation
```

---

## 🧠 Key Learnings
- Building reusable **ETL DAGs** in Apache Airflow
- Implementing **schema validation** and **data quality enforcement** in PySpark
- Orchestrating the full data lifecycle into **Snowflake**
- Producing **analytics-ready datasets** for BI and dashboards

---

## 🚀 Future Improvements
- Add **dbt** for modular SQL transformations
- Introduce **Airflow sensors** for event-based triggering
- Enable near-real-time streaming via **Kafka** or **Kinesis**
- Integrate **Great Expectations** for data quality validation

---

## 🧾 Author
**Abdul Moiz Javaid**  
📧 amoiz8067@gmail.com  
🌐 [github.com/amoiz13](https://github.com/amoiz13)
