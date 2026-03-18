import os
import pyspark
from delta import *
from pyspark.sql.functions import col, current_timestamp, coalesce

def main():
    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")

    silver_products_path = "/opt/airflow/datalake/silver/olist_products_dataset"
    silver_translation_path = "/opt/airflow/datalake/silver/product_category_name_translation"
    gold_dim_products_path = "/opt/airflow/datalake/gold/dim_products"

    df_products = spark.read.format("delta").load(silver_products_path)
    df_translation = spark.read.format("delta").load(silver_translation_path)

    df_dim_products = df_products.join(
        df_translation,
        on="product_category_name",
        how="left"
    )

    df_dim_products = df_dim_products.select(
        col("product_id"),
        coalesce(col("product_category_name_english"), col("product_category_name")).alias("category_name"),
        col("product_weight_g").alias("weight_g"),
        col("product_length_cm").alias("length_cm"),
        col("product_height_cm").alias("height_cm"),
        col("product_width_cm").alias("width_cm")
    )

    df_dim_products = df_dim_products.withColumn("gold_processed_date", current_timestamp())

    print(f"Total rows in dim_products: {df_dim_products.count()}")

    df_dim_products.write \
        .format("delta") \
        .mode("overwrite") \
        .save(gold_dim_products_path)

    print(f"Success! dim_products table saved to: {gold_dim_products_path}")
    spark.stop()

if __name__ == "__main__":
    main()
    