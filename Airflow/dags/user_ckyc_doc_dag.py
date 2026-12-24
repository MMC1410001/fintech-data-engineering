from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from google.cloud import bigquery
import os
import psycopg2
import pandas as pd
import os
import json
import requests
from google.cloud import bigquery
from datetime import datetime, timedelta


os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.path.join('/opt/bitnami/airflow/data', 'acme-analytics-607f3e39b749.json')

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 3),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'user_ckyc_doc_dag',
    default_args=default_args,
    description='Extract LakeMaster Insurance data from Postgres and load into BigQuery like cloud fn',
    schedule_interval='50 0 * * *',
)
# BigQuery credentials
PROJECT_ID = 'acme-analytics'
DATASET_ID = 'LakeMaster'

# PostgreSQL
PSQL_USERNAME = 'read_user'
PSQL_PASSWORD = 'ThisIsNot4u'
PSQL_HOST = '203.0.113.10'
PSQL_PORT = '8791'
PSQL_DATABASE = 'LakeMaster'

# Get today's date
# today = date.today()

# Yesterday date
# yesterday = today - timedelta(days = 1)
# print("Yesterday was: ", yesterday)
# yesterday = str(yesterday)
# print(type(yesterday))

yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
filter_condition = f"DATE(created_at) = DATE '{yesterday}'"
print(filter_condition)

def send_notification(message):
    chat_webhook_url = 'https://chat.googleapis.com/v1/spaces/AAAAuQ0M9Ko/messages?key=AIzaSyDdI0hCZtE6vySjMm-WEfRq3CPzqKqqsHI&token=REDACTED'
    headers = {'Content-Type': 'application/json; charset=UTF-8'}
    data = {
        'text': message
    }
    response = requests.post(chat_webhook_url, headers=headers, data=json.dumps(data))
    if response.status_code != 200:
        print(f"Failed to send notification. Status code: {response.status_code}")
    else:
        print("Notification sent successfully.")

def main():

    try:
        #engine = create_engine(con_uri, pool_recycle=3600, schema="public").connect()
        conn = psycopg2.connect(host='203.0.113.10', port='8791', dbname='LakeMaster', user='read_user', password='ThisIsNot4u')
        #cursor = conn.cursor()
        # tables_query = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'customer_data'"
        # #cursor.execute(tables_query)
        # list_tables = pd.read_sql_query(tables_query, conn)
        # print(list_tables)
        # for index, row in list_tables.iterrows():
        table_id = f"{DATASET_ID}.user_ckyc_documents"
        print("Loading Table {}".format(table_id))
        query = f"SELECT * FROM user_ckyc_documents where {filter_condition}"
        df = pd.read_sql_query(query, conn)
        print(df.head)
        # for i in df.columns:
        #     if df[i].dtypes == 'object':
        #         df[i] = df[i].astype('string')
        try:
             # Establish a connection to BigQuery
            client = bigquery.Client()
            # Load data into BigQuery
            job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
            job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
            job.result()
            print("Successfully Data Ingested {}".format(table_id))
            message = "Successfully ingested user_ckyc_documents by Airflow"
            send_notification(message)
        except Exception as e:
            print("Error Loading Table {}".format(table_id))
            message = "Issues in user_ckyc_documents fn: " + str(e)
            send_notification(message)

        return "ETL Successful"
    except Exception as e:
        print("Error {}".format(e))
        message = "Issues in user_ckyc_documents fn: " + str(e)
        send_notification(message)
        return "ETL Failed"
    
user_ckyc_doc = PythonOperator(
        task_id='user_ckyc_doc',
        python_callable=main,
        provide_context=True,
        dag=dag,
        )

user_ckyc_doc

