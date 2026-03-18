import os
import pyspark
from delta import *
from pyspark.sql.functions import current_timestamp, lit

def main():
    print("Starting Bronze Ingestion Process...")

    builder = pyspark.sql.SparkSession.builder.appName("Ingest_L1_Bronze") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.hadoop.fs.permissions.umask-mode", "000") \
        .config("spark.driver.memory", "2g")

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    landing_zone_dir = "/opt/airflow/datalake/landing_zone"
    bronze_zone_dir = "/opt/airflow/datalake/bronze"

    file_list = [f for f in os.listdir(landing_zone_dir) if f.endswith('.csv')]
    print(f"Found {len(file_list)} files to process.")

    for file_name in file_list:
        table_name = file_name.replace('.csv', '')
        file_path = f"{landing_zone_dir}/{file_name}"
        table_bronze_path = f"{bronze_zone_dir}/{table_name}"

        print(f"Ingesting: {file_name} -> Table: {table_name}")

        df_raw = spark.read.csv(file_path, header=True, inferSchema=True)
        df_bronze = df_raw.withColumn("ingestion_date", current_timestamp()) \
                          .withColumn("source_file", lit(file_name))
        
        df_bronze.write.format("delta").mode("overwrite").save(table_bronze_path)

    print("Bronze Ingestion Completed Successfully.")
    spark.stop()

if __name__ == "__main__":
    main()
    