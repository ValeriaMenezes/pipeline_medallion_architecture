import os
import pyspark
from delta import *
from pyspark.sql.functions import col, current_timestamp, lower, trim

def main():
    print("Starting Cleaning Sellers Table...")

    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")

    bronze_sellers_path = "/opt/airflow/datalake/bronze/olist_sellers_dataset"
    silver_sellers_path = "/opt/airflow/datalake/silver/olist_sellers_dataset"

    df_bronze_sellers = spark.read.format("delta").load(bronze_sellers_path)

    # Uniqueness and Null handling
    df_silver_sellers = df_bronze_sellers.dropDuplicates(["seller_id"])
    df_silver_sellers = df_silver_sellers.dropna(subset=["seller_id"])

    # Standardize location strings
    df_silver_sellers = df_silver_sellers.withColumn("seller_city", trim(lower(col("seller_city")))) \
                                        .withColumn("seller_state", trim(col("seller_state")))

    df_silver_sellers = df_silver_sellers.withColumn("silver_processed_date", current_timestamp())

    df_silver_sellers.write \
        .format("delta") \
        .mode("overwrite") \
        .save(silver_sellers_path)

    print(f"Success! Cleaned Sellers table saved to: {silver_sellers_path}")
    spark.stop()


if __name__ == "__main__":
    main()
