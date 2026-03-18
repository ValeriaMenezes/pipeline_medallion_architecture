import os
import pyspark
from delta import *
from pyspark.sql.functions import current_timestamp

def main():
    print("Starting Cleaning Translation Table...")

    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")

    bronze_translation_path = "/opt/airflow/datalake/bronze/product_category_name_translation"
    silver_translation_path = "/opt/airflow/datalake/silver/product_category_name_translation"

    df_bronze_translation = spark.read.format("delta").load(bronze_translation_path)

    # Uniqueness
    df_silver_translation = df_bronze_translation.dropDuplicates(["product_category_name"])
    df_silver_translation = df_silver_translation.dropna(subset=["product_category_name"])

    df_silver_translation = df_silver_translation.withColumn("silver_processed_date", current_timestamp())

    df_silver_translation.write \
        .format("delta") \
        .mode("overwrite") \
        .save(silver_translation_path)

    print(f"Success! Cleaned Translation table saved to: {silver_translation_path}")
    spark.stop()


if __name__ == "__main__":
    main()
