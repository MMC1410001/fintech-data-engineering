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
PSQL_DATABASE = 'EOSDB'


def main(request):
   
    #engine = create_engine(con_uri, pool_recycle=3600, schema="public").connect()
    today = (datetime.now()).strftime('%Y-%m-%d')
    filter_condition = f"DATE(last_updated_at) = '{today}'"
    conn = psycopg2.connect(host='203.0.113.10', port='8791', dbname='EOSDB', user='read_user', password='ThisIsNot4u')
    table_id = f"{DATASET_ID}.customer_data"
    print("Loading Table {}".format(table_id))
    query = f"SELECT * FROM customer_data WHERE {filter_condition}"
    df = pd.read_sql_query(query, conn)
    #print(df.head)
    
    project_name = "acme-analytics"
    client = bigquery.Client(project=project_name)
    df = df.astype('str')
    id_list = []
    for i in df['id']:
        id_list.append(i)
    ids = tuple(id_list)
    print(ids)
    table_ref = client.dataset("Live_eos_data", project="acme-analytics").table("customer_data")
        # Delete old records
    query = f"DELETE FROM `{table_ref.project}.{table_ref.dataset_id}.{table_ref.table_id}` WHERE id in {ids}"
        
    query_job = client.query(query)
    query_job.result()

    # query_count = 0
    # for id in df['id']:
       
    #     table_ref = client.dataset("TestDB", project="acme-analytics").table("test_customer_data")
    #     #Delete old records
    #     query = f"delete  FROM `{table_ref.project}.{table_ref.dataset_id}.{table_ref.table_id}` where id = {id}"
    #     query_job = client.query(query)
    #     query_job.result()
    #     query_count += 1
    # print(f"Total number of queries deleted: {query_count}")
    # df =df.astype(str)
       
    
   
    try:
        # Write DataFrame to BigQuery
        print(df)
    #     query_job = client.query(f"SELECT id FROM `acme-analytics.Live_eos_data.customer_data`")
    #     results = query_job.result()
    #     existing_code = [row.id for row in results]
            
    #         # check if Id is already in BigQuery
    #     df = df[~df['id'].isin(existing_code)]

        pd_gbq.to_gbq(df, table_id, project_id=PROJECT_ID, if_exists='append', progress_bar=True)
         
        print(f"Successfully wrote {len(df)} rows to BigQuery")
        return "ETL successful"
 
    except Exception as e:
        print(f"An error occurred during DataFrame to BigQuery conversion: {e}")
        return "ETL Failed"


    
