FROM apache/airflow:2.8.1

USER root
RUN apt-get update && apt-get install -y curl && apt-get clean

USER airflow
RUN pip install --no-cache-dir \
    apache-airflow-providers-mongo \
    apache-airflow-providers-postgres \
    pymongo \
    psycopg2-binary \
    pandas