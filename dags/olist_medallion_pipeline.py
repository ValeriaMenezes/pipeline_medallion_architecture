from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import subprocess

# 1. Configurações padrão da DAG
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2026, 3, 16),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 2. Definição da DAG
@dag(
    dag_id='olist_medallion_pipeline',
    default_args=default_args,
    description='Pipeline Data Lakehouse Olist com PySpark e TaskFlow',
    schedule_interval='@daily',
    catchup=False,
    max_active_tasks=1,
    tags=['portfolio', 'pyspark', 'medallion']
)

def medallion_pipeline():
    @task
    def run_spark_script(script_name: str):
        print(f"Iniciando a execução do script: {script_name}")
        subprocess.run(["python", f"/opt/airflow/scripts/{script_name}"], check=True)
        print(f"Script {script_name} finalizado com sucesso!")

    start_silver = EmptyOperator(task_id="start_silver_layer")
    start_gold = EmptyOperator(task_id="start_gold_layer")
    end_pipeline = EmptyOperator(task_id="end_pipeline")

    task_bronze = run_spark_script.override(task_id='ingest_l1_bronze')('l1_olist_all_ingestions_bronze.py')
    task_export_postgres = run_spark_script.override(task_id='export_to_postgres')('l4_export_to_postgres.py')

    # 5. Listas de Scripts
    silver_scripts = [
        'l2_clean_orders.py', 'l2_clean_order_items.py', 'l2_clean_customers.py',
        'l2_clean_products.py', 'l2_clean_sellers.py', 'l2_clean_payments.py',
        'l2_clean_reviews.py', 'l2_clean_geolocation.py', 'l2_clean_translation.py'
    ]
    
    gold_scripts = [
        'l3_fact_sales.py', 'l3_dim_customers.py',
        'l3_dim_products.py', 'l3_dim_sellers.py'
    ]

    # 6. Definindo a Ordem de Execução (Dependencies)
    task_bronze >> start_silver
    
    for script in silver_scripts:
        silver_task = run_spark_script.override(task_id=script.replace('.py', ''))(script)
        start_silver >> silver_task >> start_gold

    for script in gold_scripts:
        gold_task = run_spark_script.override(task_id=script.replace('.py', ''))(script)
        start_gold >> gold_task >> task_export_postgres

    task_export_postgres >> end_pipeline

# 7. Registrar a DAG
medallion_pipeline_dag = medallion_pipeline()