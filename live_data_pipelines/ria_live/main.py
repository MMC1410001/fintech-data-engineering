import pandas_gbq as pd_gbq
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




PROJECT_ID = 'acme-analytics'
DATASET_ID = 'Live_eos_data'
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = 'gcp.json'

query = """with cte as (select  f.* 
from (select distinct a.customer_code ,
( case when b.description is null then c1.description when b0.description is not null then b0.description else b.description end) description 
,(case when ( case when b.description is null then c1.data_count else b.data_count end) = '0' then 'Failure/Reject' else 'Pending' end) status
,(case when b.description is null then c1.created_at  else b.created_at  end) status_timestamp

,(case when ( b.description = 'KRA Verification Failed' or b0.description = 'KRA Verification Failed' or c1.description = 'KRA Verification Failed') and a1.user_code is not null then  Concat(a1.address_proof,' : ', a1.address_proof_date )  
when ( b.description = 'KRA Verification Failed' or b0.description = 'KRA Verification Failed' or c1.description = 'KRA Verification Failed') and a1.user_code is null then 'KRA Not Validated / Not Verified' else '' end) kra_failure_reason

from (select distinct a.customer_code from  
(select distinct customer_code from `Live_eos_data.customer_data` where category_id = '49' ) a 
left join (select distinct customer_code from `Live_eos_data.customer_data` where category_id in ('57','58','59') and is_active = 'true' ) b on a.customer_code = b.customer_code
where b.customer_code is null ) a 
left join `Live_eos_data.customer_data` b0 on a.customer_code = b0.customer_code and b0.is_active = 'true' and  b0.data_count = '0' and b0.category_id = '52'
left join `Live_eos_data.customer_data` b on a.customer_code = b.customer_code and b.is_active = 'true' and  b.data_count = '0' and b.category_id = '51'
left join ( select customer_code, max(category_id) category_id from `Live_eos_data.customer_data` where is_active = 'true' and category_id between '49' and '59' group by customer_code  ) c on a.customer_code = c.customer_code
join `Live_eos_data.customer_data` c1 on c.customer_code = c1.customer_code and c.category_id = c1.category_id 
left join (select user_code , max(id) id from  `Live_eos_data.user_address` where address_type not in ('correspondence - ckyc','permanent','permanent - ckyc') group by user_code ) x on a.customer_code = x.user_code
left join `Live_eos_data.user_address`  a1 on x.user_code = a1.user_code and x.id = a1.id 
 ) f)
select cte.*,cast(cc.mobile_number as string) as mobile_number,concat(cc.first_name,' ',cc.last_name) as Name ,dc.user_id as deleted_user,dc.mobile_number as delete_mobile_number,
datetime(CAST(timestamp(status_timestamp) AS timestamp),'UTC+5:30') as status_timestamp_ist,cp.pan_no,cp.dob
 from cte left join `CustomerDB.customers` cc on  cte.customer_code = cc.user_id 
left join `CustomerDB.deleted_customers_log` dc on cte.customer_code = dc.user_id
join (select distinct meeting_scheduled_by from `EosDB.user_calendar_booking`  where meeting_completion_status  = 39 ) e on cte.customer_code = e.meeting_scheduled_by
left join `LakeMaster.customer_profile` cp on cte.customer_code = cp.user_code"""
#print('hi')
# query = 'SELECT * from `AppsflyerDB.in-app-event-no-test` where Event_Time BETWEEN "2023-05-10 15:00:00" AND "2023-05-10 
# 16:00:00" '


def main(requests):
    df = pd_gbq.read_gbq(query, project_id=PROJECT_ID)

    if df.empty:
        #df
        print("data is empty")
    else:
        table_id = '{}.{}'.format(DATASET_ID, 'ria_live_v2')
        pd_gbq.to_gbq(df,table_id,project_id=PROJECT_ID,if_exists='replace',progress_bar=True)
        print("ETL successful" )

    return "ETL successful" 

    

