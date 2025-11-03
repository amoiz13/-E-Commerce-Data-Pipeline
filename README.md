# Real-World Ecommerce Data Pipeline

## 📌 Project Overview:
- Automate the extraction, transformation, and loading (ETL) of e-commerce data from CSV files into Snowflake, ensuring clean, consistent, and analysis-ready data for business insights.
- 📊 Dataset Source: [Click here to view on Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce?resource=download&select=olist_products_dataset.csv)

### 🧰 Tech Stack:

- Apache Airflow – Workflow orchestration
- PySpark – Data extraction and transformation
- Snowflake – Cloud data warehouse for storage and analytics
- Python – Core scripting and integration logic

### 📸 Snapshots:
Here’s a snapshot of the steps used in this project:

![Dataset Preview](images/DAG_Graph.jpg)

### 🔄 Pipeline Overview:
1️⃣ Extract:
- Reads raw CSV data (Customers, Orders, and Order_Items) into Spark DataFrames.
- Handles missing values, trims spaces, and standardizes column names.
  
2️⃣ Transform:
- Performs data cleaning and standardization in PySpark:
  
   1. Converts data types
   2. Removes duplicates
   3. Renames inconsistent columns
   4. Enforces schema consistency
- Transformed tables:
  
   ✅ CUSTOMERS
   ✅ ORDERS
   ✅ ORDER_ITEMS
  
3️⃣ Analytics:
- Generates key aggregated insights:
  
   1. TOP_CITIES → Cities with the highest number of orders
   2. MOST_PREFERRED_PAYMENT → Most used payment methods
   3. TOP_CUSTOMERS → Customers with the highest order value
      
4️⃣ Load:
- Loads processed and analytical data into Snowflake schemas:
  
   1. TRANSFORMED schema → Cleaned tables (CUSTOMERS, ORDERS, ORDER_ITEMS)
   2. ANALYTICS schema → Analytical tables (TOP_CITIES, MOST_PREFERRED_PAYMENT, TOP_CUSTOMERS)

### 🏗️ Airflow DAG Workflow  

| 🧩 Task ID | 📄 Description |
|------------|----------------|
| `extract` | Extracts raw CSV data into Spark DataFrames |
| `transform` | Cleans and standardizes the data |
| `analytics` | Performs data aggregation and summary |
| `load_to_snowflake` | Loads final tables into Snowflake schemas |

## 📂 Project Structure: 
- `README.md` → Complete project documentation
- `dags/ecomm_pipeline_dag.py` → Airflow DAG controlling the ETL workflow
- `data/` → Raw CSV files (customers.csv, orders.csv, order_items.csv)
- `transformed/` → Cleaned tables (customers_clean.csv, orders_clean.csv, order_items_clean.csv)
- `analytics_tables/` → Analytical outputs (top_cities.csv, most_preferred_payment.csv, top_customers.csv)
- `images/` → Screenshot (Airflow DAG view)
  

