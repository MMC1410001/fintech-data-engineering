from facebook_business.api import FacebookAdsApi
from facebook_business.adobjects.adaccount import AdAccount
import pandas as pd
from datetime import date, timedelta
import json
from google.cloud import bigquery
import os
from google.oauth2 import service_account
import pandas_gbq as pd_gbq
#from io import BytesIO
import pytz
from datetime import datetime

PROJECT_ID = 'acme-analytics'
DATASET_ID = 'CampaignsDB'

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'acme-analytics-607f3e39b749.json'

def main():
  with open("data.json", "r") as f:
     jason = json.load(f)
    
# Access the values using the keys defined in the JSON object
  my_app_id = jason["my_app_id"]
  my_app_secret = jason["my_app_secret"]
  my_access_token = jason["my_access_token"]
  my_ad_account = jason["AdAccount"]
#   file_path = "data.json"
#   with open(file_path, "w") as f:
#       json.dump(jason, f)
#       f.close()
  try:
      FacebookAdsApi.init(my_app_id, my_app_secret, my_access_token)
      my_account = AdAccount('act_1364918491028332')

      data = []
      now = datetime.now()
      yesterday = now - timedelta(days=1)
      yesterday_str = yesterday.strftime('%Y-%m-%d')

      for delta in range(0, 1):
          date_range = {
              'since': (yesterday - timedelta(days=delta)).strftime('%Y-%m-%d'),
              'until': (yesterday - timedelta(days=delta)).strftime('%Y-%m-%d')
          }
          insights = my_account.get_insights(
              fields=[                "account_id",                "account_name",                "ad_id",                "ad_name",                "adset_id",                "adset_name",                "campaign_id",                "campaign_name",                "clicks",                "date_start",                "date_stop",                "frequency",                "impressions",                "reach",                "spend",                "ctr",                "cpc",                "cpm"            ],
              params={
                  'time_range': date_range,
                  'level': 'ad',
                  'time_increment': 'all_days'
              }
          )
          if len(insights) == 0:
              print(f"No data found for {yesterday_str}")
          else:
              for insight in insights:
                  data.append({
                      'ad_name': insight.get('ad_name', ''),
                      'campaign_name': insight.get('campaign_name', ''),
                      'account_id': insight.get('account_id', ''),
                      'account_name': insight.get('account_name', ''),
                      'ad_id': insight.get('ad_id', ''),
                      'adset_id': insight.get('adset_id', ''),
                      'campaign_id': insight.get('campaign_id', ''),
                      'clicks': insight.get('clicks', 0),
                      'date_start': insight.get('date_start', ''),
                      'date_stop': insight.get('date_stop', ''),
                      'frequency': insight.get('frequency', ''),
                      'impressions': insight.get('impressions', 0),
                      'reach': insight.get('reach', 0),
                      'spend': insight.get('spend', 0),
                      'ctr': insight.get('ctr', 0),
                      'cpc': insight.get('cpc', 0),
                      'cpm': insight.get('cpm', 0)
                  })

      df = pd.DataFrame(data)
      df = df.astype(str)
      print(df.info())
      table_id = '{}.{}'.format(DATASET_ID, 'meta_fb_campaigns')
      pd_gbq.to_gbq(df,table_id,project_id=PROJECT_ID,if_exists='append',progress_bar=True)
      return "Data pipline run successfully"
  except Exception as e:
      print(f"An error occurred: {e}")
      return "Data pipline failed"
  

main()