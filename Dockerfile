# Usar a mesma imagem base do seu docker-compose antigo
FROM apache/airflow:2.8.1-python3.8

# Mudar para root para instalar o Java
USER root
RUN apt-get update && \
    apt-get install -y default-jre-headless && \
    apt-get clean

# Configurar a variável de ambiente do Java
ENV JAVA_HOME=/usr/lib/jvm/default-java

# Instalar PySpark e Delta globalmente usando o drible do python -m 
RUN python -m pip install pyspark==3.5.0 delta-spark==3.1.0