import os
import pyspark
from delta import *
from pyspark.sql.functions import col, to_timestamp, current_timestamp

def main():
    print("Starting Cleaning Reviews Table...")

    builder = pyspark.sql.SparkSession.builder.appName("Bronze_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
    
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    print("Delta Lake with Spark Session started successfully!")

    bronze_reviews_path = "/opt/airflow/datalake/bronze/olist_order_reviews_dataset"
    silver_reviews_path = "/opt/airflow/datalake/silver/olist_order_reviews_dataset"

    df_bronze_reviews = spark.read.format("delta").load(bronze_reviews_path)

    # Uniqueness based on composite key
    df_silver_reviews = df_bronze_reviews.dropDuplicates(["review_id", "order_id"])
    df_silver_reviews = df_silver_reviews.dropna(subset=["review_id", "order_id"])

    # Cast dates to Timestamp
    df_silver_reviews = df_silver_reviews.withColumn("review_creation_date", to_timestamp(col("review_creation_date"))) \
                                        .withColumn("review_answer_timestamp", to_timestamp(col("review_answer_timestamp")))

    df_silver_reviews = df_silver_reviews.withColumn("silver_processed_date", current_timestamp())

    df_silver_reviews.write \
        .format("delta") \
        .mode("overwrite") \
        .save(silver_reviews_path)

    print(f"Success! Cleaned Reviews table saved to: {silver_reviews_path}")
    spark.stop()

if __name__ == "__main__":
    main()
    