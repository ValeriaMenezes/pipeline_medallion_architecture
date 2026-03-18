import os
import pyspark
from delta import *
from pyspark.sql.functions import col, to_timestamp, current_timestamp

def main():
    print("Starting Cleaning Order Items Table...")

    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")

    bronze_items_path = "/opt/airflow/datalake/bronze/olist_order_items_dataset"
    silver_items_path = "/opt/airflow/datalake/silver/olist_order_items_dataset"

    df_bronze_items = spark.read.format("delta").load(bronze_items_path)

    print(f"Total rows in Bronze: {df_bronze_items.count()}")

    # Drop rows where critical foreign keys are null
    df_silver_items = df_bronze_items.dropna(subset=["order_id", "product_id", "seller_id"])

    # Drop duplicates based on the composite key (order_id + order_item_id)
    df_silver_items = df_silver_items.dropDuplicates(["order_id", "order_item_id"])

    # Cast string date to Timestamp
    df_silver_items = df_silver_items.withColumn("shipping_limit_date", to_timestamp(col("shipping_limit_date")))

    # Cast financial columns to double
    df_silver_items = df_silver_items.withColumn("price", col("price").cast("double")) \
                                     .withColumn("freight_value", col("freight_value").cast("double"))

    df_silver_items = df_silver_items.withColumn("silver_processed_date", current_timestamp())

    print(f"Total rows after cleaning in Silver: {df_silver_items.count()}")

    df_silver_items.write \
        .format("delta") \
        .mode("overwrite") \
        .save(silver_items_path)

    print(f"\nSuccess! Cleaned Order Items table saved to Silver at: {silver_items_path}")
    spark.stop()


if __name__ == "__main__":
    main()
    