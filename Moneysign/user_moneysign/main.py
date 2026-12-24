import psycopg2
import pandas as pd
import pandas_gbq as pd_gbq
from google.cloud import bigquery
import os
import json
import requests

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'

# BigQuery credentials
PROJECT_ID = 'acme-analytics'
DATASET_ID = 'MasterDB'

# PostgreSQL
PSQL_USERNAME = 'read_user'
PSQL_PASSWORD = 'ThisIsNot4u'
PSQL_HOST = '203.0.113.10'
PSQL_PORT = '8791'
PSQL_DATABASE = 'MoneySignDB'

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
            conn = psycopg2.connect(host='203.0.113.10', port='8791', dbname='MoneySignDB', user='read_user', password='ThisIsNot4u')
          
            table_id = '{}.{}'.format(DATASET_ID, 'user_moneysign')
            print("Loading Table {}".format(table_id))
            query = "SELECT * FROM user_moneysign"
            df = pd.read_sql_query(query, conn)
            df.columns=df.columns.str.replace(' ',"_")
            for i in df.columns:        
                  if df[i].dtypes == 'object':
                              df[i] = df[i].astype('string')
            try:
                  pd_gbq.to_gbq(df, table_id, project_id=PROJECT_ID, if_exists='replace', progress_bar=True)
                  message = f"Successfully Data Ingested by user_money fn"
                  send_notification(message)
                  print("Successfully Data Ingested {}".format(table_id))
            except Exception as e:
                  message = f"Issues in user_money fn : {error}"
                  send_notification(message)
                  print("Error Loading Table {}".format(table_id))
            return "ETL Executed"
      except Exception as e:
            message = f"Issues in user_money fn : {error}"
            send_notification(message)
            print("Error {}".format(e))
            return "ETL Failed"
