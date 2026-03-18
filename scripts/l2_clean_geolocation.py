import os
import pyspark
from delta import *
from pyspark.sql.functions import lower, trim, current_timestamp, col

def main():
    print("Starting Cleaning Geolocation Table...")

    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")

    bronze_geo_path = "/opt/airflow/datalake/bronze/olist_geolocation_dataset"
    silver_geo_path = "/opt/airflow/datalake/silver/olist_geolocation_dataset"

    df_bronze_geo = spark.read.format("delta").load(bronze_geo_path)

    # Keep only one coordinate per zip code prefix
    df_silver_geo = df_bronze_geo.dropDuplicates(["geolocation_zip_code_prefix"])
    df_silver_geo = df_silver_geo.dropna(subset=["geolocation_zip_code_prefix"])

    # Standardize string and cast numeric coordinates
    df_silver_geo = df_silver_geo.withColumn("geolocation_city", trim(lower(col("geolocation_city")))) \
                                 .withColumn("geolocation_state", trim(col("geolocation_state"))) \
                                 .withColumn("geolocation_lat", col("geolocation_lat").cast("double")) \
                                 .withColumn("geolocation_lng", col("geolocation_lng").cast("double"))

    df_silver_geo = df_silver_geo.withColumn("silver_processed_date", current_timestamp())

    df_silver_geo.write \
        .format("delta") \
        .mode("overwrite") \
        .save(silver_geo_path)

    print(f"Success! Cleaned Geolocation table saved to: {silver_geo_path}")
    spark.stop()

if __name__ == "__main__":
    main()
