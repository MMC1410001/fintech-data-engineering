import os
import pandas as pd
import json
import requests
import pandas_gbq as pd_gbq
from sqlalchemy import create_engine
from google.oauth2 import service_account
import psycopg2
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'

# SPACE_NAME = "DE-Monitoring"
# CREDENTIALS_FILE = "acme-analytics-607f3e39b749.json"

# SCOPES = ['https://www.googleapis.com/auth/chat.readwrite']
# credentials = service_account.Credentials.from_service_account_file(
#     'acme-analytics-607f3e39b749.json', scopes=SCOPES)


# # Build the Google Chat API client
# chat_service = build("chat", "v1", credentials=credentials)

# Function to format the error message
# def format_error_message(function_name, error_details):
#     message = f"Error occurred in Cloud Function '{function_name}':\n"
#     message += f"{error_details}"
#     return message

# # Send the error message to the Google Spaces group
# def send_notification(function_name, error_details):
#     message = format_error_message(function_name, error_details)
#     body = {
#         "text": message,
#     }
#     chat_service.spaces().messages().create(
#         parent=f"spaces/{SPACE_NAME}",
#         body=body,
#     ).execute()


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


# BigQuery credentials
PROJECT_ID = 'acme-analytics'
DATASET_ID = 'LakeMaster'

# PostgreSQL
PSQL_USERNAME = 'read_user'
PSQL_PASSWORD = 'ThisIsNot4u'
PSQL_HOST = '203.0.113.10'
PSQL_PORT='8791'
PSQL_DATABASE = 'LakeMaster'

def main(request):  

    try:
        # send_notification('Connecting Postgres')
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
            
            #df.to_csv(f'{table_id}.csv')
            #print("Successfully Created CSV {}".format(table_id))
            try:
                pd_gbq.to_gbq(df, table_id, project_id=PROJECT_ID, if_exists='replace', progress_bar=True)
                print("Successfully Data Ingested {}".format(table_id))
                message = "Successfully inserted insurance_policy_evaluation by Lake_Master_Insurance fn"
                send_notification(message)
            except Exception as e:
                message = "Issues in Lake_Master_Insurance fn: " + str(e)
                send_notification(message)
                print("Error Loading Table {}".format(table_id))
        return "ETL Executed"
    except Exception as e:
        message = "In Lake_Master_Insurance fn, " + str(e)
        send_notification(message)
        print("Error Loading Table {}".format(table_id))
      
