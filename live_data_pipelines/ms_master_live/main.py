import psycopg2
import pandas as pd
import os 
from google.oauth2 import service_account
import pandas_gbq as pd_gbq
import json
import requests


PROJECT_ID = 'acme-analytics'
DATASET_ID = 'Live_eos_data'

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'


def get_MoneysignData(request):
    try:
        connector = psycopg2.connect(host='203.0.113.10', port='8791' ,dbname='MoneySignDB', user='AcmefinanceNinja', password='qETs#uqcI&SLxd2h')
        engine = connector.cursor()

		# call function
        #data = engine.execute('select * from public.fun_getusermsdata_v2()')
        data = 'select * from public.fun_getusermsdata_v2()'
        try:
            df = pd.read_sql_query(data,connector)
        except (Exception, psycopg2.DatabaseError) as error:
            print("Error while reading data from PostgreSQL", error)
            
        
    except (Exception, psycopg2.DatabaseError) as error:
        print("Error while connecting to PostgreSQL", error)
    finally:
        if connector:
            engine.close()
            connector.close()
            print("PostgreSQL connection is closed")
    #print(df)
    table_id = '{}.{}'.format(DATASET_ID, 'ms_master_live')
    df.columns=df.columns.str.replace(r'\s+', ' ', regex=True)
    df.columns=df.columns.str.replace('.','')
    df.columns=df.columns.str.replace('/','')
    df.columns=df.columns.str.replace('-','')
    df.columns=df.columns.str.replace(',','')
    df.columns=df.columns.str.replace(':','')
    df.columns=df.columns.str.replace(' ','')
    for i in df.columns:
      if df[i].dtypes=='object' or df[i].dtypes=='timedelta64[ns]' :
        df[i]=df[i].astype('string')
    try:
      pd_gbq.to_gbq(df,table_id,project_id=PROJECT_ID,if_exists='replace',progress_bar=True)
      print("Data Function Ingested")  
    except:
      message = f"Issues in ms_user fn : {error}"

      print("Error in pipeline ")  

    return "ETL Successfull"  
          
