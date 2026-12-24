import os
import pandas as pd
import pandas_gbq as pd_gbq
from sqlalchemy import create_engine
from google.oauth2 import service_account
from google.cloud import bigquery 
import psycopg2
from datetime import datetime, timedelta
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'


# BigQuery credentials
PROJECT_ID = 'acme-analytics'
DATASET_ID = 'Live_eos_data'

# PostgreSQL
PSQL_USERNAME = 'read_user'
PSQL_PASSWORD = 'ThisIsNot4u'
PSQL_HOST = '203.0.113.10'
PSQL_PORT = '8791'
PSQL_DATABASE = 'CustomerDB'


def main(request):

    today = (datetime.now()).strftime('%Y-%m-%d')
    filter_condition = f"DATE(updated_at) = '{today}'"
    conn = psycopg2.connect(host='203.0.113.10', port='8791', dbname='CustomerDB', user='read_user', password='ThisIsNot4u')
    table_id = f"{DATASET_ID}.customers"
    print("Loading Table {}".format(table_id))
    query = f"SELECT * FROM customers WHERE {filter_condition}"
    df = pd.read_sql_query(query, conn)
    #print(df.head)
    
    project_name = "acme-analytics"
    client = bigquery.Client(project=project_name)
    # df = df.astype('str')
    id_list = []
    for i in df['id']:
        id_list.append(i)
    ids = tuple(id_list)
    print(ids)
    table_ref = client.dataset("Live_eos_data", project="acme-analytics").table("customers")
        # Delete old records
    query = f"DELETE FROM `{table_ref.project}.{table_ref.dataset_id}.{table_ref.table_id}` WHERE id in {ids}"
    
    query_job = client.query(query)
    query_job.result()
    print(f"{len(ids)} rows deleted")
    
   
    try:
        print(df.info())
        print(df)
        client = bigquery.Client()
        # Load data into BigQuery
        job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
        job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
        job.result()

         
        print(f"Successfully wrote {len(df)} rows to BigQuery")
        return "ETL successful"
 
    except Exception as e:
        print(f"An error occurred during DataFrame to BigQuery conversion: {e}")
        return "ETL Failed"


    
