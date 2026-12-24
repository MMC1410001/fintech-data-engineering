import os
import pandas as pd
import pandas_gbq as pd_gbq
from sqlalchemy import create_engine
from google.oauth2 import service_account
import psycopg2
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'


# BigQuery credentials
PROJECT_ID = 'acme-analytics'
DATASET_ID = 'Live_eos_data'

# PostgreSQL
PSQL_USERNAME = 'read_user'
PSQL_PASSWORD = 'ThisIsNot4u'
PSQL_HOST = '203.0.113.10'
PSQL_PORT='8791'
PSQL_DATABASE = 'EOSDB'


def main(request):

    try:
        #engine = create_engine(con_uri, pool_recycle=3600, schema="public").connect()
        conn = psycopg2.connect(host='203.0.113.10', port='8791', dbname='EOSDB', user='read_user', password='ThisIsNot4u')
        #cursor = conn.cursor()
        tables_query = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name in ('user_calendar_booking')"
        #cursor.execute(tables_query)
        list_tables = pd.read_sql_query(tables_query, conn)
        print(list_tables)
        for index, row in list_tables.iterrows():
            table_id = '{}.{}'.format(DATASET_ID, row['table_name'])
            print("Loading Table {}".format(table_id))
            query = "SELECT * FROM {}".format(row['table_name'])
            df = pd.read_sql_query(query, conn)
            print(df.head)
            for i in df.columns:
                if df[i].dtypes == 'object':
                    df[i] = df[i].astype('string')
            try:
                pd_gbq.to_gbq(df, table_id, project_id=PROJECT_ID, if_exists='replace', progress_bar=True)
                print("Successfully Data Ingested {}".format(table_id))
            except:
                print("Error Loading Table {}".format(table_id))
        return "ETL Successfully"
    except Exception as e:
        print("Error {}".format(e))
        return "ETL Failed"
