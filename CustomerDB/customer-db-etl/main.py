import pandas as pd
from multiprocessing import Pool
import psycopg2
from google.cloud import bigquery
import json
import requests

# BigQuery credentials
PROJECT_ID = 'acme-analytics'
DATASET_ID = 'CustomerDB'

# PostgreSQL
PSQL_USERNAME = 'read_user'
PSQL_PASSWORD = 'ThisIsNot4u'
PSQL_HOST = '203.0.113.10'
PSQL_PORT = '8791'
PSQL_DATABASE = 'CustomerDB'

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
        message = f"Issues in customer_db_etl fn : Error Loading Table {table_name}: {e}"
        send_notification(message)
        print(f"Error Loading Table {table_name}: {e}")

        return None

def main(request):
    try:
        tables = [
            "_prisma_migrations",
            "products",
            "customer_fcm_tokens",
            "otps",
            "consents",
            "email_communication",
            "customer_app_instance_ids",
            "waitlist",
            "customers",
            "meeting_booking",
            "coupon_code",
            "appointment_booking",
            "salesforce_log",
            "user_story",
            "app_updates",
            "whatsapp_communication",
            "meeting_link",
            "fcm_log",
            "app_version_feature",
            "push_notification_sender",
            "fcm_result",
            "push_notification_master",
            "membership_details",
            "qfa_meeting",
            "delete_otps",
            "deleted_customers_log",
            "log",
            "recommended_action_plan",
            "waitlisted_customer",
            "whatsapp_consents"
           
        ]
        
        with Pool() as pool:
            loaded_tables = pool.map(load_table, tables)

        loaded_tables = [table for table in loaded_tables if table is not None]

        if len(loaded_tables) == len(tables):
            message = f"All {len(tables)} tables are loaded by customer_db_etl fn "
            send_notification(message)
            print(f"All {len(tables)} tables are loaded")
        else:
            message = f"Only {len(loaded_tables)} out of {len(tables)} tables are loaded by customer_db_etl fn "
            send_notification(message)
            print(f"Only {len(loaded_tables)} out of {len(tables)} tables are loaded")

        return "ETL Executed"
    except Exception as e:
        print(f"Error {e}")
        return "ETL Failed"







# import os
# import pandas as pd
# import pandas_gbq as pd_gbq
# from sqlalchemy import create_engine
# from google.oauth2 import service_account
# import psycopg2
# os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'


# # BigQuery credentials
# PROJECT_ID = 'acme-analytics'
# DATASET_ID = 'CustomerDB'

# # PostgreSQL
# PSQL_USERNAME = 'read_user'
# PSQL_PASSWORD = 'ThisIsNot4u'
# PSQL_HOST = '203.0.113.10'
# PSQL_PORT = '8791'
# PSQL_DATABASE = 'CustomerDB'

# def main(request):

#     try:
#         #engine = create_engine(con_uri, pool_recycle=3600, schema="public").connect()
#         conn = psycopg2.connect(host='203.0.113.10', port='8791', dbname='CustomerDB', user='read_user', password='ThisIsNot4u')
#         #cursor = conn.cursor()
#         tables_query = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name in ('customer_mapping','users','customer_journey','user_calendar_booking','category')"
#         #cursor.execute(tables_query)
#         list_tables = pd.read_sql_query(tables_query, conn)
#         print(list_tables)
#         for index, row in list_tables.iterrows():
#             table_id = '{}.{}'.format(DATASET_ID, row['table_name'])
#             print("Loading Table {}".format(table_id))
#             query = "SELECT * FROM {}".format(row['table_name'])
#             df = pd.read_sql_query(query, conn)
#             print(df.head)
#             for i in df.columns:
#                 if df[i].dtypes == 'object':
#                     df[i] = df[i].astype('string')
#             try:
#                 pd_gbq.to_gbq(df, table_id, project_id=PROJECT_ID, if_exists='replace', progress_bar=True)
#                 print("Successfully Data Ingested {}".format(table_id))
#             except:
#                 print("Error Loading Table {}".format(table_id))
#         return "ETL Successfully"
#     except Exception as e:
#         print("Error {}".format(e))
#         return "ETL Failed"

# # BigQuery credentials
# PROJECT_ID = 'acme-analytics'
# DATASET_ID = 'CustomerDB'

# # PostgreSQL
# PSQL_USERNAME = 'read_user'
# PSQL_PASSWORD = 'ThisIsNot4u'
# PSQL_HOST = '203.0.113.10'
# PSQL_PORT='8791'
# PSQL_DATABASE = 'CustomerDB'

# def main(request):  

#       try:
#             #engine = create_engine(con_uri, pool_recycle=3600, schema="public").connect()
#             conn = psycopg2.connect(host='203.0.113.10', port='8791', dbname='CustomerDB', user='read_user', password='ThisIsNot4u')
#             #cursor = conn.cursor()
#             tables_query = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name in ('customer_mapping','customer_data', 'customer_journey', 'user_calendar_booking', 'users','cust_mapping', 'api_logger')"
#             #cursor.execute(tables_query)
#             list_tables = pd.read_sql_query(tables_query, conn)
#             count1 = len(list_tables)
#             for index, row in list_tables.iterrows():
#                   count2 = 0 
#                   table_id = '{}.{}'.format(DATASET_ID, row['table_name'])
#                   print("Loading Table {}".format(table_id))
#                   query = "SELECT * FROM {} ".format(row['table_name'])
#                   df = pd.read_sql_query(query, conn)
#                   df.columns=df.columns.str.replace(r'\s+', ' ', regex=True)
#                   df.columns=df.columns.str.replace('.','')
#                   df.columns=df.columns.str.replace('/','')
#                   df.columns=df.columns.str.replace('-','')
#                   df.columns=df.columns.str.replace(',','')
#                   df.columns=df.columns.str.replace(':','')
#                   df.columns=df.columns.str.replace(' ','')
               
#                   try:
#                         pd_gbq.to_gbq(df, table_id, project_id=PROJECT_ID, if_exists='replace', progress_bar=True)
#                         print("Successfully Data Ingested {}".format(table_id))
#                         count2 += count2
#                   except:
#                         print("Error Loading Table {}".format(table_id))
            
#             if count1 == count2:
#                   print(f"All {count1} tables are loaded")

#             else:
#                   print(f"Only {count2} tables are loaded")

#             return "ETL Executed"

#       except Exception as e:
#             print("Error {}".format(e))
#             return "ETL Failed"