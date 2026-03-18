import os
import pyspark
from delta import *
from pyspark.sql.functions import col, current_timestamp, lower, trim

def main():
    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")

    silver_orders_path = "/opt/airflow/datalake/silver/olist_orders_dataset"
    silver_items_path = "/opt/airflow/datalake/silver/olist_order_items_dataset"
    gold_fact_sales_path = "/opt/airflow/datalake/gold/fact_sales"

    df_orders = spark.read.format("delta").load(silver_orders_path)
    df_items = spark.read.format("delta").load(silver_items_path)

    df_fact_sales = df_items.join(df_orders, on="order_id", how="inner")

    df_fact_sales = df_fact_sales.select(
        col("order_id"),
        col("order_item_id"),
        col("customer_id"),
        col("product_id"),
        col("seller_id"),
        col("order_status"),
        col("order_purchase_timestamp"),
        col("price"),
        col("freight_value")
    )

    df_fact_sales = df_fact_sales.withColumn("gold_processed_date", current_timestamp())

    print(f"Total rows in fact_sales: {df_fact_sales.count()}")

    print("\nSchema of fact_sales:")
    df_fact_sales.printSchema()

    df_fact_sales.write \
        .format("delta") \
        .mode("overwrite") \
        .save(gold_fact_sales_path)

    print(f"\nSuccess! fact_sales table saved to Gold at: {gold_fact_sales_path}")
    spark.stop()

if __name__ == "__main__":
    main()
