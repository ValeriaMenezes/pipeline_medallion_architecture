import os
import pyspark
from delta import *
from pyspark.sql.functions import col, current_timestamp, coalesce, lit

def main():
    print("Starting Cleaning Products Table...")

    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")
    
    bronze_products_path = "/opt/airflow/datalake/bronze/olist_products_dataset"
    silver_products_path = "/opt/airflow/datalake/silver/olist_products_dataset"

    df_bronze_products = spark.read.format("delta").load(bronze_products_path)

    print(f"Total rows in Bronze: {df_bronze_products.count()}")

    # Drop duplicate product_ids to ensure each product is unique
    df_silver_products = df_bronze_products.dropDuplicates(["product_id"])

    # Replace nulls with 'unknown'
    df_silver_products = df_silver_products.withColumn(
        "product_category_name",
        coalesce(col("product_category_name"), lit("unknown"))
    )

    # Cast to integer
    int_columns = [
        "product_name_lenght", 
        "product_description_lenght", 
        "product_photos_qty", 
        "product_weight_g", 
        "product_length_cm", 
        "product_height_cm", 
        "product_width_cm"
    ]

    for int_col in int_columns:
        df_silver_products = df_silver_products.withColumn(int_col, col(int_col).cast("integer"))

    df_silver_products = df_silver_products.withColumn("silver_processed_date", current_timestamp())

    df_silver_products.write \
        .format("delta") \
        .mode("overwrite") \
        .save(silver_products_path)

    print(f"\nSuccess! Cleaned Products table saved to Silver at: {silver_products_path}")
    spark.stop()


if __name__ == "__main__":
    main()
    
