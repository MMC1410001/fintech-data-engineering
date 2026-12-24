from datetime import date
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from google.cloud import bigquery
from airflow.utils.email import send_email
import requests
import pandas as pd
import pandas_gbq as pd_gbq
import os
from datetime import date
from datetime import timedelta
from google.cloud import bigquery
from pandas import json_normalize
import freecurrencyapi

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 12, 5),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'apple_campaign_dag',
    default_args=default_args,
    description='Extract apple_campaign_dag data from Linkedin Campaign API and load into BigQuery like cloud fn',
    schedule_interval='25 0 * * *',
)

project_id = 'acme-analytics'
dataset_id = 'CampaignsDB'
table_id = 'apple_campaigns'

def main():
    try:
        token_url = "https://appleid.apple.com/auth/oauth2/token?"  # Replace with the actual token endpoint URL

        token_params = {
            "grant_type": "client_credentials",
            "client_id": "SEARCHADS.13892315-8f22-48e1-8939-0edd38ff1b90",
            "client_secret": "REDACTED",
            "scope":"searchadsorg"
        }

        response = requests.post(token_url, data=token_params)

        if response.status_code == 200:
            access_token = response.json().get("access_token")
            print("Access Token:", access_token)
        else:
            print("Error:", response.status_code, response.text)


        YOUR_ACCESS_TOKEN = access_token
        OrgId="7638080"


        # Define your API endpoint and authentication headers
        api_url = "https://api.searchads.apple.com/api/v4/reports/campaigns"
        headers = {
            "Authorization": f"Bearer {YOUR_ACCESS_TOKEN}",
            "X-AP-Context": f"orgId={OrgId}"
        }

        # Get today's date
        today = date.today()

        # Yesterday date
        yesterday = today - timedelta(days = 1)
        print("Yesterday was: ", yesterday)
        yesterday = str(yesterday)
        print(type(yesterday))


        request_payload = {
                "startTime": yesterday,
                "endTime": yesterday,
                "selector": {
                "orderBy": [
                    {
                    "field": "countryOrRegion",
                    "sortOrder": "ASCENDING"
                    }
                ],
                "conditions": [
                    {
                    "field": "countriesOrRegions",
                    "operator": "CONTAINS_ANY",
                    "values": [
                        "IN",
                        "GB"
                    ]
                    },
                    {
                    "field": "countryOrRegion",
                    "operator": "IN",
                    "values": [
                        "IN"
                    ]
                    }
                ],
                "pagination": {
                    "offset": 0,
                    "limit": 1000
                }
                },
                "groupBy": [
                "countryOrRegion"
                ],
                "timeZone": "ORTZ",
                "returnRecordsWithNoMetrics": True,
                "returnRowTotals": False,
                "granularity": "DAILY",
                "returnGrandTotals": False
            }


        # Make the API request
        response = requests.post(api_url, headers=headers, json=request_payload)

        # Check for a successful response
        if response.status_code == 200:
            campaign_reports = response.json()
            # print(campaign_reports)
            # Process the campaign-level reports as needed
        else:
            print(f"Request failed with status code {response.status_code}: {response.text}")

        if 'total' in campaign_reports['data']['reportingDataResponse']['row'][0]:
            
            df = json_normalize(campaign_reports['data']['reportingDataResponse']['row'])

            # Extract the 'granularity' date and add it as a new column
            df['Date'] = df['granularity'].apply(lambda x: x[0]['date'])
            df['Date'] = pd.to_datetime(df['Date'])

            # Drop the 'granularity' column
            df = df.drop(columns=['granularity'])

            # Remove 'metadata.' and 'total.' prefixes from column names
            df.columns = df.columns.str.replace('metadata.', '').str.replace('total.', '')
            print(df.info())
            
        else:
            # Initialize an empty list to store rows
            rows = []

            # Iterate through each row in the data
            for row_data in campaign_reports['data']['reportingDataResponse']['row']:
                granularity_data = row_data['granularity']
                metadata_data = row_data['metadata']

                # Iterate through each day's granularity data for this campaign
                for granularity_entry in granularity_data:
                    combined_row = {**metadata_data, **granularity_entry}
                    rows.append(combined_row)

            # Use json_normalize to flatten the combined data
            df = pd.json_normalize(rows)

            # Extract the 'date' from 'granularity' and add it as a new column
            df['Date'] = pd.to_datetime(df['date'])
            df.drop(columns=['date'], inplace=True)  # Drop the 'date' column
            print(df.info())

        mask = df['campaignStatus'] == 'PAUSED'
        df = df[~mask]

        rename_dict = {
            'campaignId': 'Campaign_Id',
            'campaignName': 'Campaign_Name',
            'impressions': 'Impressions',
            'installs': 'Installs',
            'newDownloads': 'New_Downloads',
            'redownloads': 'Re_Downloads',
            'conversionRate': 'Conversion_Rate',
            'ttr': 'CTR',
            'taps': 'Clicks',
            'avgCPA.amount': 'CPA',
            'avgCPT.amount': 'CPC',
            'avgCPM.amount': 'CPM',
            'localSpend.amount': 'Total_Spend'
        }

        # Rename columns using the dictionary
        df = df.rename(columns=rename_dict)

        # df.drop(columns=['latOnInstalls','latOffInstalls','avgCPA_currency', 'avgCPM_currency', 'avgCPT_currency', 'localSpend_currency'], inplace=True)
        df = df[['Date','Campaign_Id', 'Campaign_Name', 'Impressions', 'Clicks', 'Installs','Total_Spend','CPA', 'CPC', 'CPM', 'CTR', 'Conversion_Rate','New_Downloads', 'Re_Downloads']]

        df.sort_values('Date',ignore_index=True,inplace=True)

        columns_to_convert = ['CPA', 'CPC', 'CPM','Total_Spend']
        df[columns_to_convert] = df[columns_to_convert].apply(pd.to_numeric, errors='coerce')

        client = freecurrencyapi.Client('fca_live_vM6p5ROSp2FB217q5Pt2t2Bk6l8OuzgmIP9lJ1kq')
        result = client.historical(date=yesterday,base_currency='USD',currencies=['INR'])
        print(result)
        inr = round(result['data'][str(yesterday)]['INR'], 2)
        print(inr)

        df['INR_Value'] = inr

        columns = ['CPA', 'CPC', 'CPM', 'Total_Spend']
        for i in columns:
            df[i] = round((df[i] * df['INR_Value']), 2)
            print(f"Coverted for {i} in INR")

        df = df.astype(str)

        print(df.dtypes)
        print(df)
        
        client = bigquery.Client(project=project_id)

        # Define the dataset and table references
        dataset_ref = client.dataset(dataset_id)
        table_ref = dataset_ref.table(table_id)

        # Create or load your DataFrame (df)

        # Configure the job to append data
        job_config = bigquery.LoadJobConfig(write_disposition='WRITE_APPEND', autodetect=True)  # Append data, auto-detect schema

        # Load the DataFrame data to append to the existing table
        job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)

        return "ETL Succesful!"
    
    except Exception as e:
        print(f"An error occurred: {e}")
        return "ETL Failed !"
    
apple_campaign_etl = PythonOperator(
        task_id='apple_campaign_etl',
        python_callable=main,
        provide_context=True,
        dag=dag,
        )

apple_campaign_etl