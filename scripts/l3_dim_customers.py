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

    silver_customers_path = "/opt/airflow/datalake/silver/olist_customers_dataset"
    gold_dim_customers_path = "/opt/airflow/datalake/gold/dim_customers"

    df_customers = spark.read.format("delta").load(silver_customers_path)

    df_dim_customers = df_customers.select(
        col("customer_id"),
        col("customer_unique_id"),
        col("customer_city").alias("city"),
        col("customer_state").alias("state"),
        col("customer_zip_code_prefix").alias("zip_code")
    )

    df_dim_customers = df_dim_customers.withColumn("gold_processed_date", current_timestamp())

    print(f"Total rows in dim_customers: {df_dim_customers.count()}")

    print("\nSchema of dim_customers:")
    df_dim_customers.printSchema()

    df_dim_customers.write \
        .format("delta") \
        .mode("overwrite") \
        .save(gold_dim_customers_path)

    print(f"\nSuccess! dim_customers table saved to Gold at: {gold_dim_customers_path}")
    spark.stop()

if __name__ == "__main__":
    main()
    