import os
import pyspark
from delta import *

def export_layer_to_postgres(spark, layer_path, layer_name, jdbc_url, properties):
    print(f"\n--- Starting export for layer: {layer_name.upper()} ---")
    
    # Verifica se o diretório da camada existe
    if not os.path.exists(layer_path):
        print(f"Aviso: Diretório {layer_path} não encontrado.")
        return

    # Lista apenas as pastas (tabelas Delta) dentro da camada
    tables = [d for d in os.listdir(layer_path) if os.path.isdir(os.path.join(layer_path, d))]
    
    if not tables:
        print(f"Any table found in layer {layer_name}.")
        return

    for table_name in tables:
        table_path = f"{layer_path}/{table_name}"
        
        prefixos = {
            "bronze": "l1",
            "silver": "l2",
            "gold": "l3"
        }

        prefix_layer = prefixos.get(layer_name, layer_name)
        
        clean_table_name = table_name.replace("_dataset", "")
        
        postgres_table_name = f"{prefix_layer}_{clean_table_name}"
        
        print(f"Reading Lake: {table_name} -> Writing to Postgres: {postgres_table_name}")
        
        try:
            # 1. Lê a tabela Delta do Data Lake
            df = spark.read.format("delta").load(table_path)
            
            # 2. Escreve a tabela no PostgreSQL
            df.write.jdbc(
                url=jdbc_url, 
                table=postgres_table_name, 
                mode="overwrite", 
                properties=properties
            )
            print(f"  [OK] Success with table {postgres_table_name}")
            
        except Exception as e:
            print(f"\n  [CRITICAL ERROR] Failed to export {table_name}. See the root cause below:")
            import traceback
            traceback.print_exc()
            print("\n  --- STOPPING THE SCRIPT FOR ANALYSIS ---")
            break  # Interrompe no primeiro erro para não inundar o seu terminal

def main():
    print("Starting the massive export process to PostgreSQL...")
    
    # 1. Inicialização do Spark com o driver JDBC do Postgres
    # 1. Inicialização do Spark (Removemos o pacote da linha .config)
    builder = pyspark.sql.SparkSession.builder.appName("Export_All_Postgres") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.driver.memory", "2g")

    # A mágica acontece aqui: Passamos o Postgres como um "pacote extra" para a função do Delta
    spark = configure_spark_with_delta_pip(
        builder,
        extra_packages=["org.postgresql:postgresql:42.6.0"]
    ).getOrCreate()

    # 2. Configurações de conexão com o Banco de Dados Analítico
    jdbc_url = "jdbc:postgresql://postgres-dw:5432/lakehouse_db"

    db_user = os.getenv("DB_USER")
    db_password = os.getenv("DB_PASSWORD")

    properties = {
        "user": db_user,
        "password": db_password,
        "driver": "org.postgresql.Driver"
    }

    base_path = "/opt/airflow/datalake"
    layers = ["bronze", "silver", "gold"]
    
    # 3. Executa o loop para cada camada
    for layer in layers:
        layer_path = f"{base_path}/{layer}"
        export_layer_to_postgres(spark, layer_path, layer, jdbc_url, properties)

    print("\nExportation complete! All tables from the Lakehouse have been sent to the DW.")
    spark.stop()

if __name__ == "__main__":
    main()
