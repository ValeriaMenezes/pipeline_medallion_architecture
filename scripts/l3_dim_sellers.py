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

    silver_sellers_path = "/opt/airflow/datalake/silver/olist_sellers_dataset"
    gold_dim_sellers_path = "/opt/airflow/datalake/gold/dim_sellers"

    df_sellers = spark.read.format("delta").load(silver_sellers_path)

    df_dim_sellers = df_sellers.select(
        col("seller_id"),
        col("seller_city").alias("city"),
        col("seller_state").alias("state"),
        col("seller_zip_code_prefix").alias("zip_code")
    )

    df_dim_sellers = df_dim_sellers.withColumn("gold_processed_date", current_timestamp())

    print(f"Total rows in dim_sellers: {df_dim_sellers.count()}")

    df_dim_sellers.write \
        .format("delta") \
        .mode("overwrite") \
        .save(gold_dim_sellers_path)

    print(f"Success! dim_sellers table saved to: {gold_dim_sellers_path}")
    spark.stop()

if __name__ == "__main__":
    main()
