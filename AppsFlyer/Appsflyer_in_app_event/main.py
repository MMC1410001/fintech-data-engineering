
import requests
import os
import json
import urllib
import pandas as pd
from datetime import date,time,datetime
from datetime import timedelta
import datetime
from google.cloud import bigquery
import os
from google.oauth2 import service_account
import pandas_gbq as pd_gbq
from io import BytesIO
import pytz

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

#token V2 
def main(request):
    try:
        api_endpoint = "https://api.example.com/api/raw-data/export/app/"
        #api_token = "REDACTED"
        PROJECT_ID = 'acme-analytics'
        DATASET_ID = 'AppsflyerDB'
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'
      #   from_dt="2023-01-30"
      #   to_dt="2023-02-26"
        #specific_time = time(hour=00, minute=00, second=1)
        #to_dt = datetime.date.today()-datetime.timedelta(days=1)   #e.g. "2019-01-01"
        #from_dt = datetime.date.today()-datetime.timedelta(days=1)    
        from_dt=datetime.datetime.now(pytz.timezone('Asia/Kolkata')).date()-datetime.timedelta(days=1)
        to_dt= datetime.datetime.now(pytz.timezone('Asia/Kolkata')).date()-datetime.timedelta(days=1)

        def non_organic_ios():

            #ENTER PARAMETERS BELOW
              #Enter API Token here ; found under "Integration" > "API Access" in the platform
            app_id = "id1642047767"         #Enter app id here ; Apple IDs look like id123456789 ; Andriod IDs look like com.myapp
            report_name = "in-app-events"    #Enter name here ; e.g. "installs_report"

            

            #NO NEED TO MODIFY CODE BELOW
            query_params = {
                
                "from": str(from_dt),
                "to": str(to_dt),
                "timezone": str('Asia/Kolkata')
                
                
                }
            

            query_string = urllib.parse.urlencode(query_params)

            request_url = api_endpoint + app_id + "/" + report_name + "/v5?" + query_string+"&"+"additional_fields=device_model"
            print(request_url)
            headers = {
          "accept": "text/csv",
          "authorization": "Bearer eyJhbGciOiJBMjU2S1ciLCJjdHkiOiJKV1QiLCJlbmMiOiJBMjU2R0NNIiwidHlwIjoiSldUIiwiemlwIjoiREVGIn0.HCJPtftmsUsMXFtY36l2mSWhuWCKg4sQZe6fjFqSzPOC0IlAjFA2_Q.P6AD5Sh8XlwAT1tX.hC_9wfE5CX_suoJEs0taYhxSOa8UWuIjSUXDDe3ZWX9hZ6nHbSpLgV8buJvUUAWj09yN0l9A-FT0numD790wrea6DlrMLEYNLnSxUGJaTj07kEHQfepr4a-BT52aBp4oHcJfbmV6KV-hmoTJoZ6b__0W3iDIIlT3PfTNOq0NXslWNJipVEq99k93Xmx-GAFvBUSAUXnfVOYuveQNBLdnLoiggXfALMUhj--RdXax0A993ZcWrifVH7R4nwqsSDA1VydIMYOnO-ug9b4odjHDYp33zLwkns6ITSrnSkGT4nX_eCjbpnOftUH_jiqPjRGwdlEF-78aVUGrIQDkEv37YCeTk5dcR7PvhZDAAs8H1ZbpBWWlL2zhitP1XdqsACsoCrevjY57TIBXMVn4RCU-9ZRKsD2pkVQM5denD4APvvt6Br5DPM1sAMgDfLWgdBajO6dgSYopmAEdeDkKDbRfQF33kFS9gHLSykJubBx06hMrFP9GIjdX6qwFKgaqrPiBQGeE2-LQ9ZOtSB2xMCgR0S6Gfg.7uTxtgriplm7MI_Eq0mRlQ"
          }
            # response = requests.get(request_url,headers=headers)
            # df1 = pd.read_csv(BytesIO(response.content))
            req = urllib.request.Request(request_url, headers=headers)
            response = urllib.request.urlopen(req).read()
            df1 = pd.read_csv(BytesIO(response),low_memory=False)
            return df1
        def organic_ios():

            #ENTER PARAMETERS BELOW
            #Enter API Token here ; found under "Integration" > "API Access" in the platform
            app_id = "id1642047767"         #Enter app id here ; Apple IDs look like id123456789 ; Andriod IDs look like com.myapp
            report_name = "organic_in_app_events"    #Enter name here ; e.g. "installs_report"

                    

            #NO NEED TO MODIFY CODE BELOW
            query_params = {
                
                "from": str(from_dt),
                "to": str(to_dt),
                "timezone": str('Asia/Kolkata')
                }
            

            query_string = urllib.parse.urlencode(query_params)

            request_url = api_endpoint + app_id + "/" + report_name + "/v5?" + query_string+"&"+"additional_fields=device_model"

            print(request_url)
            headers = {
          "accept": "text/csv",
          "authorization": "Bearer eyJhbGciOiJBMjU2S1ciLCJjdHkiOiJKV1QiLCJlbmMiOiJBMjU2R0NNIiwidHlwIjoiSldUIiwiemlwIjoiREVGIn0.HCJPtftmsUsMXFtY36l2mSWhuWCKg4sQZe6fjFqSzPOC0IlAjFA2_Q.P6AD5Sh8XlwAT1tX.hC_9wfE5CX_suoJEs0taYhxSOa8UWuIjSUXDDe3ZWX9hZ6nHbSpLgV8buJvUUAWj09yN0l9A-FT0numD790wrea6DlrMLEYNLnSxUGJaTj07kEHQfepr4a-BT52aBp4oHcJfbmV6KV-hmoTJoZ6b__0W3iDIIlT3PfTNOq0NXslWNJipVEq99k93Xmx-GAFvBUSAUXnfVOYuveQNBLdnLoiggXfALMUhj--RdXax0A993ZcWrifVH7R4nwqsSDA1VydIMYOnO-ug9b4odjHDYp33zLwkns6ITSrnSkGT4nX_eCjbpnOftUH_jiqPjRGwdlEF-78aVUGrIQDkEv37YCeTk5dcR7PvhZDAAs8H1ZbpBWWlL2zhitP1XdqsACsoCrevjY57TIBXMVn4RCU-9ZRKsD2pkVQM5denD4APvvt6Br5DPM1sAMgDfLWgdBajO6dgSYopmAEdeDkKDbRfQF33kFS9gHLSykJubBx06hMrFP9GIjdX6qwFKgaqrPiBQGeE2-LQ9ZOtSB2xMCgR0S6Gfg.7uTxtgriplm7MI_Eq0mRlQ"
            }
            #response = requests.get(request_url,headers=headers)
            req = urllib.request.Request(request_url, headers=headers)
            response = urllib.request.urlopen(req).read()
            df2 = pd.read_csv(BytesIO(response),low_memory=False)
            return df2
        def non_organic_anroid_main():

            #ENTER PARAMETERS BELOW
              #Enter API Token here ; found under "Integration" > "API Access" in the platform
            app_id = "app.acmefinance"         #Enter app id here ; Apple IDs look like id123456789 ; Andriod IDs look like com.myapp
            report_name = "in-app-events"    #Enter name here ; e.g. "installs_report"

                    #e.g. = "2019-01-07"

            #NO NEED TO MODIFY CODE BELOW
            query_params = {
                
                "from": str(from_dt),
                "to": str(to_dt),
                "timezone": str('Asia/Kolkata')
                }
            
            

            query_string = urllib.parse.urlencode(query_params)

            request_url = api_endpoint + app_id + "/" + report_name + "/v5?" + query_string+"&"+"additional_fields=device_model"

            print(request_url)
            headers = {
          "accept": "text/csv",
          "authorization": "Bearer eyJhbGciOiJBMjU2S1ciLCJjdHkiOiJKV1QiLCJlbmMiOiJBMjU2R0NNIiwidHlwIjoiSldUIiwiemlwIjoiREVGIn0.HCJPtftmsUsMXFtY36l2mSWhuWCKg4sQZe6fjFqSzPOC0IlAjFA2_Q.P6AD5Sh8XlwAT1tX.hC_9wfE5CX_suoJEs0taYhxSOa8UWuIjSUXDDe3ZWX9hZ6nHbSpLgV8buJvUUAWj09yN0l9A-FT0numD790wrea6DlrMLEYNLnSxUGJaTj07kEHQfepr4a-BT52aBp4oHcJfbmV6KV-hmoTJoZ6b__0W3iDIIlT3PfTNOq0NXslWNJipVEq99k93Xmx-GAFvBUSAUXnfVOYuveQNBLdnLoiggXfALMUhj--RdXax0A993ZcWrifVH7R4nwqsSDA1VydIMYOnO-ug9b4odjHDYp33zLwkns6ITSrnSkGT4nX_eCjbpnOftUH_jiqPjRGwdlEF-78aVUGrIQDkEv37YCeTk5dcR7PvhZDAAs8H1ZbpBWWlL2zhitP1XdqsACsoCrevjY57TIBXMVn4RCU-9ZRKsD2pkVQM5denD4APvvt6Br5DPM1sAMgDfLWgdBajO6dgSYopmAEdeDkKDbRfQF33kFS9gHLSykJubBx06hMrFP9GIjdX6qwFKgaqrPiBQGeE2-LQ9ZOtSB2xMCgR0S6Gfg.7uTxtgriplm7MI_Eq0mRlQ"
          }
            #req = urllib.request.Request(url=your_url, headers=header) 
            #response = requests.get(request_url,headers=headers)
            req = urllib.request.Request(request_url, headers=headers)
            response = urllib.request.urlopen(req).read()
            df3 = pd.read_csv(BytesIO(response),low_memory=False)
            return df3
        def organic_anroid_main():

            #ENTER PARAMETERS BELOW
              #Enter API Token here ; found under "Integration" > "API Access" in the platform
            app_id = "app.acmefinance"         #Enter app id here ; Apple IDs look like id123456789 ; Andriod IDs look like com.myapp
            report_name = "organic_in_app_events"    #Enter name here ; e.g. "installs_report"

                  
            #NO NEED TO MODIFY CODE BELOW
            query_params = {
                
                "from": str(from_dt),
                "to": str(to_dt),
                "timezone": str('Asia/Kolkata')
                }
            
            

            query_string = urllib.parse.urlencode(query_params)

            request_url = api_endpoint + app_id + "/" + report_name + "/v5?" + query_string+"&"+"additional_fields=device_model"

            print(request_url)
            headers = {
          "accept": "text/csv",
          "authorization": "Bearer eyJhbGciOiJBMjU2S1ciLCJjdHkiOiJKV1QiLCJlbmMiOiJBMjU2R0NNIiwidHlwIjoiSldUIiwiemlwIjoiREVGIn0.HCJPtftmsUsMXFtY36l2mSWhuWCKg4sQZe6fjFqSzPOC0IlAjFA2_Q.P6AD5Sh8XlwAT1tX.hC_9wfE5CX_suoJEs0taYhxSOa8UWuIjSUXDDe3ZWX9hZ6nHbSpLgV8buJvUUAWj09yN0l9A-FT0numD790wrea6DlrMLEYNLnSxUGJaTj07kEHQfepr4a-BT52aBp4oHcJfbmV6KV-hmoTJoZ6b__0W3iDIIlT3PfTNOq0NXslWNJipVEq99k93Xmx-GAFvBUSAUXnfVOYuveQNBLdnLoiggXfALMUhj--RdXax0A993ZcWrifVH7R4nwqsSDA1VydIMYOnO-ug9b4odjHDYp33zLwkns6ITSrnSkGT4nX_eCjbpnOftUH_jiqPjRGwdlEF-78aVUGrIQDkEv37YCeTk5dcR7PvhZDAAs8H1ZbpBWWlL2zhitP1XdqsACsoCrevjY57TIBXMVn4RCU-9ZRKsD2pkVQM5denD4APvvt6Br5DPM1sAMgDfLWgdBajO6dgSYopmAEdeDkKDbRfQF33kFS9gHLSykJubBx06hMrFP9GIjdX6qwFKgaqrPiBQGeE2-LQ9ZOtSB2xMCgR0S6Gfg.7uTxtgriplm7MI_Eq0mRlQ"
          }
            #req = urllib.request.Request(url=your_url, headers=header) 
            #response = requests.get(request_url,headers=headers)
            req = urllib.request.Request(request_url, headers=headers)
            response = urllib.request.urlopen(req).read()
            df4 = pd.read_csv(BytesIO(response),low_memory=False)
            return df4
        
        df1 = non_organic_ios()
        df2 = organic_ios()
        df3 = non_organic_anroid_main()
        df4 = organic_anroid_main()
        if len(df2) !=  0:
            df2.loc[:,'Medium_type'] = 'Organic'
        if len(df1) !=  0:
            df1.loc[:,'Medium_type'] = 'Non-organic'
        if len(df4) !=  0:
            df4.loc[:,'Medium_type'] = 'Organic'
        if len(df3) !=  0:
            df3.loc[:,'Medium_type'] = 'Non-organic'


        d_ios = df1.append(df2)
        d_anroid = df3.append(df4)
        df = d_ios.append(d_anroid)
        df.columns = df.columns.str.replace(r' ', '_', regex=True)

        
        
        df['Install_date'] = pd.to_datetime(df['Install_Time'],format='%Y-%m-%d').dt.date
        #df['Install_date'] = df['Install_date'].astype('datetime64[ns]')
        df['Event_date'] = pd.to_datetime(df['Event_Time'],format='%Y-%m-%d').dt.date
        #df['Event_date'] = df['Event_date'].astype('datetime64[ns]')
        df['Cost_Currency'] = df['Cost_Currency'].astype('str')
        df['WIFI'] = df['WIFI'].astype('bool')
        df['Is_Retargeting'] = df['Is_Retargeting'].astype('bool')
        df['Postal_Code'] = df['Postal_Code'].astype('str')
        df['Is_Primary_Attribution'] = df['Is_Primary_Attribution'].astype('bool')
        df['Adset'] = df['Adset'].astype('str')
        df['Ad'] = df['Ad'].astype('str')
        df['Ad_Type'] = df['Ad_Type'].astype('str')
        df['Sub_Param_1'] = df['Sub_Param_1'].astype('str')
        df['Sub_Param_2'] = df['Sub_Param_2'].astype('str')
        df['Sub_Param_4'] = df['Sub_Param_4'].astype('str')

        print(df.info())
        for i in df.columns:
          if df[i].dtypes == 'object' or df[i].dtypes == 'datetime64[ns]':
              df[i] = df[i].astype('string')
        # df = df.fillna("NULL")
        df = df.astype(str)
        schema = []
        for column, dtype in zip(df.columns, df.dtypes):
          if dtype == 'object':
              schema.append({'name': column, 'type': 'STRING'})
          elif dtype == 'int64':
              schema.append({'name': column, 'type': 'INTEGER'})
          elif dtype == 'datetime64[ns]':
              schema.append({'name': column, 'type': 'DATE'})
          elif dtype == 'float64':
              schema.append({'name': column, 'type': 'FLOAT'})
          elif dtype == 'bool':
              schema.append({'name': column, 'type': 'BOOLEAN'})        
          else:
              schema.append({'name': column, 'type': 'STRING'})
        print(schema)
        table_id = '{}.{}'.format(DATASET_ID, 'In-app-event-v2')

        try:
            pd_gbq.to_gbq(df,table_id,project_id=PROJECT_ID,if_exists='append',progress_bar=True,table_schema=schema)
            message = f"Data Successfully Injested by Appsflyer_in_app_events fn"
            send_notification(message)

        except Exception as e:
            message = f"Issues in Appsflyer_in_app_events fn while inserting {table_id} : {e}"
            send_notification(message)
            print(f"Error {e}")

        return "ETL Executed" 


    except Exception as e:
        message = f"Issues in Appsflyer_in_app_events fn : {e}"
        send_notification(message)
        print(f"Error {e}")
        return "ETL Failed"