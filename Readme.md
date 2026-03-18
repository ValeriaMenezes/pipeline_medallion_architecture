# 🏆 Pipeline de Dados E-commerce: Arquitetura Medallion com PySpark & Airflow

Este projeto demonstra a construção de um Modern Data Lakehouse utilizando o dataset público da Olist (Kaggle).
<br>
O objetivo é processar dados brutos e transformá-los em tabelas analíticas prontas para Business Intelligence, seguindo os mais altos padrões de engenharia de dados.

### 🏗️ Arquitetura do Projeto
O pipeline segue o padrão Medallion, organizando os dados por níveis de maturidade e qualidade:

L1 - Bronze (Raw): Ingestão dos arquivos CSV originais para o formato Delta Lake, preservando a fidelidade dos dados brutos.

L2 - Silver (Cleansed): Limpeza de strings, tratamento de valores nulos, conversão de tipos (timestamps) e deduplicação de registros.

L3 - Gold (Business): Modelagem dimensional (Star Schema) com tabelas Fato e Dimensões (ex: dim_products, dim_customers) otimizadas para performance.

L4 - Export (Data Warehouse): Carga final das tabelas processadas para um banco PostgreSQL relacional, simulando a entrega para ferramentas de BI.

### 🛠️ Stack Tecnológica
Orquestração: Apache Airflow 2.8.1

Processamento: PySpark 3.5.0

Storage: Delta Lake 3.1.0 (ACID transactions)

Infraestrutura: Docker & Docker Compose

Banco de Dados: PostgreSQL 13 (Data Warehouse)

Ambiente: WSL2 (Windows Subsystem for Linux)

### 🚀 Como Executar o Projeto
A infraestrutura foi totalmente conteinerizada para garantir que o projeto rode em qualquer ambiente com apenas um comando.

1. Pré-requisitos
Docker Desktop instalado e configurado com WSL2.

2. Clonar e Iniciar
No seu terminal WSL, execute:

```bash
# Clonar o repositório
git clone https://github.com/seu-usuario/pipeline_medallion_architecture.git

# Entrar na pasta
cd pipeline_medallion_architecture

# Construir a imagem customizada e subir os serviços
docker compose up -d --build

#Verificar o Status dos Serviços
docker compose ps

# Resetar o Banco de Dados (se necessário)
docker compose down --volumes
```
Nota: O Dockerfile personalizado instala automaticamente o Java 17 Runtime e o PySpark dentro do contêiner do Airflow, permitindo o processamento de Big Data localmente.

3. Acessar as Interfaces
Airflow UI: http://localhost:8080 (Login: admin | Senha: admin)

Postgres DW: localhost:5432 (Database: lakehouse_db)

### 📊 Estrutura de Pastas

```Plaintext
pipeline_medallion_architecture/
├── dags/                       
│   └── olist_medallion_pipeline.py
├── datalake/ 
│   └── bronze
│   └── gold
│   └── landing_zone
│   └── silver
├── jupyter_notebooks/ 
│   └── l1_olist_ingestion_bronze.ipynb
│   └── l2_clean_data_silver.ipynb
│   └── l3_dim_customers.ipynb
│   └── l3_dim_products.ipynb
│   └── l3_dim_products.ipynb
│   └── l3_dim_sellers.ipynb
│   └── l3_fact_sales.ipynb
│   └── view_queries.ipynb
├── scripts/                    
│   ├── l1_olist_all_ingestions_bronze.py
│   ├── l2_clean_customers.py
│   ├── l2_clean_geolocation.py
│   └── l2_clean_order_items.py
│   └── l2_clean_orders.py
│   └── l2_clean_payments.py
│   └── l2_clean_products.py
│   └── l2_clean_reviews.py
│   └── l2_clean_sellers.py
│   └── l2_clean_translation.py
│   └── l3_dim_customers.py
│   └── l3_dim_products.py
│   └── l3_dim_sellers.py
│   └── l3_fact_sales.py
│   └── l4_export_to_postgres.py
├── .gitignore   
├── airflow-webserver.pid
├── docker-compose.yaml           
├── Dockerfile                  
└── README.md         
```

### 🔍 Verificando os Resultados
Após a execução da DAG no Airflow, você pode validar as tabelas no PostgreSQL com o comando:

```bash
docker exec -it postgres-dw psql -U <seu_user> -d lakehouse_db -c "\dt"
```

### 🛠️ Inicialização e Solução de Problemas
Caso a interface do Airflow não suba automaticamente na primeira execução (comum em ambientes Windows/WSL), siga este passo a passo para preparar o banco de dados manualmente:

1. Inicializar o Banco de Dados e Criar Usuário:
Como o contêiner roda em modo Root, precisamos garantir que o banco interno do Airflow seja populado corretamente:

```bash
# Rodar as migrações do banco de dados
docker exec -u airflow -it pipeline_medallion_architecture-airflow-scheduler-1 airflow db upgrade

# Criar o usuário administrador (admin/admin)
docker exec -u airflow -it pipeline_medallion_architecture-airflow-scheduler-1 airflow users create \
    --username admin \
    --password admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com
```

2. Reiniciar o Servidor Web:
Após preparar o banco, force o reinício da interface gráfica:

```bash
docker compose restart airflow-webserver
```

3. Monitorar os Logs (Batimento Cardíaco):
Para verificar se o servidor está pronto para receber conexões:

```bash
docker compose logs airflow-webserver -f
```
Quando aparecer a mensagem Listening at: http://0.0.0.0:8080, o sistema estará pronto.