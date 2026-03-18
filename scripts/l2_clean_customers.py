import os
import pyspark
from delta import *
from pyspark.sql.functions import col, current_timestamp, lower, trim

def main():
    print("Starting Cleaning Customers Table...")

    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")

    bronze_customers_path = "/opt/airflow/datalake/bronze/olist_customers_dataset"
    silver_customers_path = "/opt/airflow/datalake/silver/olist_customers_dataset"

    df_bronze_customers = spark.read.format("delta").load(bronze_customers_path)

    print(f"Total rows in Bronze: {df_bronze_customers.count()}")

    # Drop duplicate customer_id
    df_silver_customers = df_bronze_customers.dropDuplicates(["customer_id"])

    # Drop rows where critical IDs are null
    df_silver_customers = df_silver_customers.dropna(subset=["customer_id", "customer_unique_id"])

    # Lowercase and trim whitespaces
    df_silver_customers = df_silver_customers.withColumn("customer_city", trim(lower(col("customer_city")))) \
                                             .withColumn("customer_state", trim(col("customer_state")))

    df_silver_customers = df_silver_customers.withColumn("silver_processed_date", current_timestamp())

    print(f"Total rows after cleaning in Silver: {df_silver_customers.count()}")

    df_silver_customers.write \
        .format("delta") \
        .mode("overwrite") \
        .save(silver_customers_path)

    print(f"\nSuccess! Cleaned Customers table saved to Silver at: {silver_customers_path}")
    spark.stop()


if __name__ == "__main__":
    main()
    