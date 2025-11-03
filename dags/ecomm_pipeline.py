from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, initcap, when ,sum as _sum, count, desc
from pyspark.sql.window import Window
from pyspark.sql.functions import rank
import os
import shutil


def save_single_csv(df, temp_dir, final_dir, final_name):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(temp_dir)

    for file in os.listdir(temp_dir):
        if file.startswith("part-") and file.endswith(".csv"):
            src = os.path.join(temp_dir, file)
            dst = os.path.join(final_dir, final_name)
            shutil.move(src, dst)
            break 
    
    shutil.rmtree(temp_dir)
    print(f" Saved {final_name} in {final_dir}")

def extract():
    csv_path_1 = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/customers.csv"    
    csv_path_2 = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/orders.csv"
    csv_path_3 = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/order_items.csv"
    
    spark = SparkSession.builder.appName('extract_step').getOrCreate()

    df_customers = spark.read.csv(csv_path_1, header=True, inferSchema=True)
    print('Extracted data:')
    df_customers.show(5)

    df_orders = spark.read.csv(csv_path_2, header=True, inferSchema=True)
    df_orders.show(5)
    
    df_order_items = spark.read.csv(csv_path_3, header=True, inferSchema=True)
    df_order_items.show(5)

def transform():
    csv_path_a = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/customers.csv"    
    csv_path_b = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/orders.csv"
    csv_path_c = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/order_items.csv"
    
    spark = SparkSession.builder.appName('transform_step').getOrCreate()

    customers_df = spark.read.csv(csv_path_a,header = True, inferSchema = True)
    orders_df = spark.read.csv(csv_path_b,header = True, inferSchema = True)
    order_items_df = spark.read.csv(csv_path_c,header = True, inferSchema = True)

    customers_clean = (customers_df
        .select('customer_id','customer_unique_id','customer_zip_code_prefix',
        initcap(trim(col('customer_city'))).alias('customer_city'),
        upper(trim(col('customer_state'))).alias('customer_state'))
        .where(col('customer_id').isNotNull())
        .dropDuplicates())

    orders_clean = (orders_df
        .withColumn('order_flag',
        when(col('order_status').isin('canceled', 'unavailable'),'Invalid').otherwise('Valid')
        )
        .where(col('order_purchase_timestamp').isNotNull())  
    )

    order_items_clean = (order_items_df.alias('oi')
        .join(orders_df.alias('o'),col('oi.order_id') == col('o.order_id'),'left')
        .withColumn('item_flag',
        when(col('oi.price').isNull() | col('oi.freight_value').isNull(),'Incomplete')
        .when(col('oi.shipping_limit_date').isNull(),'Missing_Shipping_Limit')
        .when(col('o.order_delivered_customer_date') > col('oi.shipping_limit_date'),'Late_Shipment')
        .otherwise('Valid'))
        .select('oi.*','item_flag')
    )   

    final_dir = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/Transformed"
    os.makedirs(final_dir, exist_ok=True)

    save_single_csv(customers_clean, final_dir + "/customers_temp", final_dir, "customers_clean.csv")
    save_single_csv(orders_clean, final_dir + "/orders_temp", final_dir, "orders_clean.csv")
    save_single_csv(order_items_clean, final_dir + "/order_items_temp", final_dir, "order_items_clean.csv")
    
    print("✅ Cleaned data saved as single CSV files in Transformed folder.")

    print('Cleaned data:')

    customers_clean.show(5)
    orders_clean.show(5)
    order_items_clean.show(5)

def analytics():
    spark = SparkSession.builder.appName('analyics_step').getOrCreate()

    input_path = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/Transformed"

    customers_df = spark.read.csv(input_path + "/customers_clean.csv",header = True, inferSchema = True)
    orders_df = spark.read.csv(input_path + "/orders_clean.csv", header=True, inferSchema=True)
    order_items_df = spark.read.csv(input_path + "/order_items_clean.csv", header=True, inferSchema=True)

    # 1.Top 10 cities by revenue:-

    top_cities = (
        customers_df.alias("c")
        .join(orders_df.alias("o"), col("c.customer_id") == col("o.customer_id"), "inner")
        .join(order_items_df.alias("oi"), col("o.order_id") == col("oi.order_id"), "inner")
        .filter((col("o.order_flag") == "Valid") & (col("oi.item_flag") == "Valid"))
        .groupBy("c.customer_city")
        .agg(
            _sum("oi.price").alias("total_revenue"),
            count("o.order_id").alias("total_orders")
        )
        .orderBy(desc("total_revenue"))
        .limit(10)
    )

    # 2.Most Preferred Payment Types (CTE):-

    orders_df.createOrReplaceTempView("orders")
    most_preferred_payment = spark.sql("""
        WITH payment_summary AS (
            SELECT order_status, COUNT(*) AS total_orders
            FROM orders
            WHERE order_status IN ('delivered', 'shipped')
            GROUP BY order_status
        )
        SELECT * FROM payment_summary
        ORDER BY total_orders DESC
    """)

    # 3.Top 5 Customers per State (Window Function):-

    windowSpec = Window.partitionBy("customer_state").orderBy(desc("total_orders"))
    top_customers = (
        orders_df
        .join(customers_df, "customer_id", "inner")
        .groupBy("customer_state", "customer_id")
        .agg(count("order_id").alias("total_orders"))
        .withColumn("rank", rank().over(windowSpec))
        .filter(col("rank") <= 5)
        .orderBy("customer_state", "rank")
    )
    
    final_dir = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/Analytics_tables"
    os.makedirs(final_dir, exist_ok=True)

    save_single_csv(top_cities, final_dir + "/top_cities_temp", final_dir, "top_cities.csv")
    save_single_csv(most_preferred_payment, final_dir + "/most_preferred_payment_temp", final_dir, "most_preferred_payment.csv")
    save_single_csv(top_customers, final_dir + "/top_customers_temp", final_dir, "top_customers.csv")

    print("✅ Analytical data tables saved as single CSV files in Analytics_tables folder.")

    print('Analytical tables:')

    top_cities.show(truncate=False)
    most_preferred_payment.show()
    top_customers.show(truncate=False)

def load():
    spark = SparkSession.builder \
    .appName('load_to_snowflake') \
    .config("spark.jars.packages", "net.snowflake:snowflake-jdbc:3.17.1,net.snowflake:spark-snowflake_2.12:2.11.0-spark_3.3") \
    .getOrCreate()

    transformed_path = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/Transformed"
    
    analytics_path = "/mnt/c/Users/RAJASEKARAN IPS/OneDrive/Documents/Analytics_tables"

    base_sfOptions = {
    "sfURL" : "NIGIDNY-SB27177.snowflakecomputing.com",  
    "sfDatabase" : "DATA_DB",
    "sfWarehouse" : "COMPUTE_WH",
    "sfRole" : "ACCOUNTADMIN",
    "sfUser" : "SNOWRI",   
    "sfPassword" : "Rit@Apr_Dev_DE_29"
    }

    # loading to TRANSFORMED schema
    transformed_tables = {
        "CUSTOMERS":transformed_path + "/customers_clean.csv",
        "ORDERS": transformed_path + "/orders_clean.csv",
        "ORDER_ITEMS": transformed_path + "/order_items_clean.csv"
    }
    
    for table_name, path in transformed_tables.items():
        df = spark.read.csv(path, header = True, inferSchema = True)
        sfOptions = {**base_sfOptions, "sfSchema" : "TRANSFORMED"}
        df.write \
            .format("snowflake") \
            .options(**sfOptions) \
            .option("dbtable", table_name) \
            .mode("overwrite") \
            .save()
        
        print(f"✅ {table_name} loaded into TRANSFORMED schema in Snowflake")


    # loading to ANALYTICS schema
    analytics_tables = {
        "TOP_CITIES": analytics_path + "/top_cities.csv",
        "MOST_PREFERRED_PAYMENT": analytics_path + "/most_preferred_payment.csv",
        "TOP_CUSTOMERS": analytics_path + "/top_customers.csv"
    }
    
    for table_name, path in analytics_tables.items():
        df = spark.read.csv(path, header = True, inferSchema = True)
        sfOptions = {**base_sfOptions, "sfSchema" : "ANALYTICS"}
        df.write \
            .format("snowflake") \
            .options(**sfOptions) \
            .option("dbtable", table_name) \
            .mode("overwrite") \
            .save()
        
        print(f"✅ {table_name} loaded into ANALYTICS schema in Snowflake")
    
    print("🎯 All tables successfully loaded into Snowflake.")
               
with DAG(
    dag_id='ecomm_pipeline',
    start_date=datetime(2025, 10, 10),
    schedule_interval=None,
    catchup=False
) as dag:

    t1 = PythonOperator(
        task_id='extract',
        python_callable=extract
    )

    t2 = PythonOperator(
        task_id='transform',
        python_callable=transform
    )

    t3 = PythonOperator(
        task_id='analytics',
        python_callable=analytics
    )

    t4 = PythonOperator(
        task_id='load',
        python_callable=load
    )

t1 >> t2 >> t3 >> t4 
