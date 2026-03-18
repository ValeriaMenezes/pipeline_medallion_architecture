import os
import pyspark
from delta import *
from pyspark.sql.functions import col, current_timestamp, lower, trim

def main():
    print("Starting Cleaning Payments Table...")

    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")

    bronze_payments_path = "/opt/airflow/datalake/bronze/olist_order_payments_dataset"
    silver_payments_path = "/opt/airflow/datalake/silver/olist_order_payments_dataset"

    df_bronze_payments = spark.read.format("delta").load(bronze_payments_path)

    # Uniqueness based on composite key (order_id + payment_sequential)
    df_silver_payments = df_bronze_payments.dropDuplicates(["order_id", "payment_sequential"])
    df_silver_payments = df_silver_payments.dropna(subset=["order_id"])

    # Type casting for financial calculations
    df_silver_payments = df_silver_payments.withColumn("payment_installments", col("payment_installments").cast("integer")) \
                                           .withColumn("payment_value", col("payment_value").cast("double"))

    df_silver_payments = df_silver_payments.withColumn("silver_processed_date", current_timestamp())

    df_silver_payments.write \
        .format("delta") \
        .mode("overwrite") \
        .save(silver_payments_path)

    print(f"Success! Cleaned Payments table saved to: {silver_payments_path}")
    spark.stop()


if __name__ == "__main__":
    main()
