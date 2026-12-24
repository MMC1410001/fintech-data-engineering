import os
import pandas as pd
import pandas_gbq as pd_gbq
from sqlalchemy import create_engine
from google.oauth2 import service_account
import psycopg2
import json
import requests


os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'

# BigQuery credentials
PROJECT_ID = 'acme-analytics'
DATASET_ID = 'NetCoreDB'

# PostgreSQL
PSQL_USERNAME = 'read_user'
PSQL_PASSWORD = 'ThisIsNot4u'
PSQL_HOST = '203.0.113.10'
PSQL_PORT='8791'
PSQL_DATABASE = 'NetCoreDB'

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

def main(request):  

    try:
        #engine = create_engine(con_uri, pool_recycle=3600, schema="public").connect()
        conn = psycopg2.connect(host='203.0.113.10', port='8791', dbname='NetCoreDB', user='read_user', password='ThisIsNot4u')
        #cursor = conn.cursor()
        tables_query = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name in ('email_log', 'sms_log', 'whatsapp_log') " 
        #cursor.execute(tables_query)
        list_tables = pd.read_sql_query(tables_query, conn)
        #print(list_tables)
        count1 = 3
        count2 = 0
        for index, row in list_tables.iterrows():
            # if row['table_name'].startswith('_') and  row['table_name'].startswith('__') :
            #       continue
            table_id = '{}.{}'.format(DATASET_ID, row['table_name'])
            print("Loading Table {}".format(table_id))
            query = "SELECT * FROM {} ".format(row['table_name'])
            df = pd.read_sql_query(query, conn)
            df.columns=df.columns.str.replace(' ',"_")
           
            try:
                pd_gbq.to_gbq(df, table_id, project_id=PROJECT_ID, if_exists='replace', progress_bar=True)
                print("Successfully Data Ingested {}".format(table_id))
                count2 += 1

            except Exception as e:
                message = f"Issues in NetCoreDB fn : Error Loading Table {table_id} : {e}"
                send_notification(message)
                print("Error Loading Table {}".format(table_id))


        if count1 == count2:
            message = f"All {count1} tables are loaded by NetCoreDB fn "
            send_notification(message)
            print(f"All {count1} tables are loaded")
        
        else:
            message = f"Only {count2} out of {count1} tables are loaded by NetCoreDB fn "
            send_notification(message)
            print(f"Only {count2} out of {count1} tables are loaded")
        return "ETL Executed"

    
    except Exception as e:
        message = f"Issues in NetCoreDB fn : {e}"
        send_notification(message)
        print(f"Error : {e}")
        return "ETL Failed"
        

