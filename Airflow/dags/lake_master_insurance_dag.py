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
# from multiprocessing import Pool
import pandas_gbq as pd_gbq


os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.path.join('/opt/bitnami/airflow/data', 'acme-analytics-607f3e39b749.json')

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 12, 4),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'lake_master_insurance_dag',
    default_args=default_args,
    description='Extract LakeMaster Insurance data from Postgres and load into BigQuery like cloud fn',
    schedule_interval='10 0 * * *',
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


def main():  

      try:
            #engine = create_engine(con_uri, pool_recycle=3600, schema="public").connect()
            conn = psycopg2.connect(host='203.0.113.10', port='8791', dbname='LakeMaster', user='read_user', password='ThisIsNot4u')
            #cursor = conn.cursor()
            tables_query = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'insurance' AND table_name in ('insurance_policy_evaluation')"
            #cursor.execute(tables_query)
            list_tables = pd.read_sql_query(tables_query, conn)
            #print(list_tables)
            for index, row in list_tables.iterrows():
                  # if row['table_name'].startswith('_') and  row['table_name'].startswith('__') :
                  #       continue
                  table_id = '{}.{}'.format(DATASET_ID, row['table_name'])
                  print("Loading Table {}".format(table_id))
                  query = "SELECT * FROM insurance.{} ".format(row['table_name'])
                  df = pd.read_sql_query(query, conn)
                  df.columns=df.columns.str.replace(' ',"_")
                  df = df.astype(str)
                  print(df.dtypes)
                 
                  #df.to_csv(f'{table_id}.csv')
                  #print("Successfully Created CSV {}".format(table_id))
                  try:
                        pd_gbq.to_gbq(df, table_id, project_id=PROJECT_ID, if_exists='replace', progress_bar=True)
                        print("Successfully Data Ingested {}".format(table_id))
                        return "ETL Successful"
                        
                  except Exception as e:
                        print("Error Loading Table {}".format(table_id))
                        print("Error {}".format(e))
                        return "ETL Failed"
      except Exception as e:
            print("Error {}".format(e))
            return "ETL Failed"




lake_master_insurance = PythonOperator(
        task_id='lake_master_insurance',
        python_callable=main,
        provide_context=True,
        dag=dag,
        )

lake_master_insurance