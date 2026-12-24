import os
import pandas as pd
from google.cloud import storage, bigquery
from datetime import datetime, timedelta

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'

def main(data, context):
    GCS_BUCKET_NAME = "gogle_ads_bucket"
    BIGQUERY_DATASET_ID = "CampaignsDB"
    BIGQUERY_TABLE_ID = "google_campaigns"

    file_name = data["name"]
    GCS_SOURCE_BLOB_NAME = f"{file_name}"
    print(file_name)
    storage_client = storage.Client()
    bq_client = bigquery.Client()

    bucket = storage_client.get_bucket(GCS_BUCKET_NAME)
    blob = bucket.blob(GCS_SOURCE_BLOB_NAME)

    df = pd.read_csv(f"gs://gogle_ads_bucket/{file_name}") 
    print(df.head())

    df= df.rename(columns={'Day':'Date','Cost':'Total_Spend','Impr.':'Impressions','Avg. CPC':'CPC','Cost / conv.':'Cost_Per_Conversion','Conv. rate':'Conversion_Rate'})
 
    df['Date'] = pd.to_datetime(df['Date'])
    
    df.columns = df.columns.str.replace(r'[.\s\/,:-]', '_', regex=True)

    desired_column_order = [
    "Date",
    "Campaign",
    "Ad_name",
    "Ad_type",
    "Ad_group",
    "Ad_group_type",
    "Campaign_status",
    "Total_Spend",
    "Impressions",
    "Clicks",
    "CTR",
    "CPC",
    "Conversion_Rate",
    "Cost_Per_Conversion",
    "Views", 
    "View_rate", 
    "Conversions", 
    "Video_played_to_25%",
    "Video_played_to_50%", 
    "Video_played_to_75%", 
    "Video_played_to_100%"
]



    # Reorder the columns
    df = df[desired_column_order]

    dataset_ref = bq_client.dataset(BIGQUERY_DATASET_ID)
    table_ref = dataset_ref.table(BIGQUERY_TABLE_ID)

    current_date = datetime.now().date()
    start_date = current_date.replace(day=1)
    end_date = current_date - timedelta(days=1)  # Set end_date to yesterday

    # If the current date is the first day of a new month, adjust the start_date and end_date
    if current_date.day == 1:
        # The current date is the first day of a new month, so we need data from the previous month
        last_month = current_date.replace(day=1) - timedelta(days=1)
        start_date = last_month.replace(day=1)
        end_date = last_month

    file_date_str = file_name.split('_')[-1].split('.')[0]
    file_date = datetime.strptime(file_date_str, '%Y-%m-%d').date()
    df=df.astype(str)

    if start_date <= file_date <= end_date:
        # Continue with the deletion query
        query_delete = f'DELETE FROM `acme-analytics.CampaignsDB.google_campaigns` WHERE Date >= "{start_date}" AND Date <= "{end_date}"'
        query_job_delete = bq_client.query(query_delete)
        query_job_delete.result()

        # Now, upload the updated data from the DataFrame
        job_config_insert = bigquery.LoadJobConfig()
        job_config_insert.source_format = bigquery.SourceFormat.CSV
        job_config_insert.write_disposition = "WRITE_APPEND"  # Append the data
        load_job_insert = bq_client.load_table_from_dataframe(df, table_ref, job_config=job_config_insert)
        load_job_insert.result()

        if load_job_insert.state == "DONE":
            print("Data loaded to BigQuery successfully.")
        else:
            print("Data loading to BigQuery failed.")

    else:
        print("Invalid FileName Format")
    
    return "Function Executed!"