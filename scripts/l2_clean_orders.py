import os
import pyspark
from delta import *
from pyspark.sql.functions import col, to_timestamp, current_timestamp

def main():
    print("Starting Cleaning Orders Table...")

    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")

    bronze_orders_path = "/opt/airflow/datalake/bronze/olist_orders_dataset"
    silver_orders_path = "/opt/airflow/datalake/silver/olist_orders_dataset"

    df_bronze_orders = spark.read.format("delta").load(bronze_orders_path)

    print(f"Total rows in Bronze: {df_bronze_orders.count()}")

    # Drop duplicate order_ids to guarantee uniqueness
    df_silver_orders = df_bronze_orders.dropDuplicates(["order_id"])

    # Drop rows where critical IDs are null
    df_silver_orders = df_silver_orders.dropna(subset=["order_id", "customer_id"])

    # Cast string date columns to actual Timestamp types
    date_columns = [
        "order_purchase_timestamp", 
        "order_approved_at", 
        "order_delivered_carrier_date", 
        "order_delivered_customer_date", 
        "order_estimated_delivery_date"
    ]

    for date_col in date_columns:
        df_silver_orders = df_silver_orders.withColumn(date_col, to_timestamp(col(date_col)))
        
    df_silver_orders = df_silver_orders.withColumn("silver_processed_date", current_timestamp())

    print(f"Total rows after cleaning in Silver: {df_silver_orders.count()}")

    print("\nNew Schema in Silver Layer:")
    df_silver_orders.printSchema()

    df_silver_orders.write \
        .format("delta") \
        .mode("overwrite") \
        .save(silver_orders_path)

    print(f"Success! Cleaned Orders table saved to Silver at: {silver_orders_path}")
    spark.stop()


if __name__ == "__main__":
    main()
    