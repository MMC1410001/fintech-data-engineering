from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from google.cloud import bigquery
from airflow.utils.email import send_email
import os
import psycopg2
import pandas as pd
from multiprocessing import Pool


os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.path.join('/opt/bitnami/airflow/data', 'acme-analytics-607f3e39b749.json')

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 12, 4),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'lake_master_dag',
    default_args=default_args,
    description='Extract LakeMaster data from Postgres and load into BigQuery like cloud fn',
    schedule_interval='05 0 * * *',
    catchup=False
)

# BigQuery credentials
PROJECT_ID = 'acme-analytics'
DATASET_ID = 'LakeMaster_Airflow'

# PostgreSQL
PSQL_USERNAME = 'read_user'
PSQL_PASSWORD = 'ThisIsNot4u'
PSQL_HOST = '203.0.113.10'
PSQL_PORT='8791'
PSQL_DATABASE = 'LakeMaster'


def clean_columns(df):
    df.columns = df.columns.str.replace(r'[.\s\/,:-]', '', regex=True)
    return df

def load_table(table_name):
    try:
        table_id = f'{DATASET_ID}.{table_name}'
        print(f"Loading Table {table_id}")

        # Establish a connection to the PostgreSQL database
        pg_conn = psycopg2.connect(
            host=PSQL_HOST,
            port=PSQL_PORT,
            database=PSQL_DATABASE,
            user=PSQL_USERNAME,
            password=PSQL_PASSWORD
        )

        query = f"SELECT * FROM {table_name}"
        df = pd.read_sql_query(query, pg_conn)
        df = clean_columns(df)

        # Establish a connection to BigQuery
        client = bigquery.Client()

        # Load data into BigQuery
        job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
        job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
        job.result()

        print(f"Successfully Data Ingested {table_id}")

        # Close the PostgreSQL connection
        pg_conn.close()

        return table_name
    except Exception as e:
        print(f"Error Loading Table {table_name}: {e}")
        return None

def main():
    try:
        tables = ['customer_profile', 'user_verified_details', 'user_address', 'user_pmla_details', 'user_ckyc_details', 'user_ckyc_documents', 'user_family_details','assets','liabilities','income','customer_details','insurance','pmwell_response','category', 'user_financial_scorecard','mutual_funds_holdings']

        loaded_tables = []
        for table in tables:
            result = load_table(table)
            if result is not None:
                loaded_tables.append(result)

        if len(loaded_tables) == len(tables):
            print(f"All {len(tables)} tables are loaded")
        else:
            print(f"Only {len(loaded_tables)} out of {len(tables)} tables are loaded")

        return "ETL Executed"
    except Exception as e:
        print(f"Error {e}")
        return "ETL Failed"




lake_master_etl = PythonOperator(
        task_id='lake_master_etl',
        python_callable=main,
        provide_context=True,
        dag=dag,
        )

lake_master_etl