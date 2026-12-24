import os
import pandas as pd
from pandas_gbq import read_gbq
import gspread
from google.oauth2.service_account import Credentials
import pandas as pd
from datetime import datetime

# The ID of google sheet that we are using for the current month
SHEET_ID = " " #Put your google sheet id here

# Renaming the sheet according to the current day
CURRENT_DATE = datetime.now().date()

# Main Function to run in google cloud function
def main(request):
    # Function to fetch data from the Google Biquery
    def fetch_data_from_bigquery()->pd.DataFrame:
        '''Fucntion to fetch from the Google BigQuery'''

        print("\n\nFetching Data from the BigQuery......")

        # Bigquery Table Credentials
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"]=" " #Put your json credential file path
        PROJECT_ID = "acme-analytics"

        # SQL query to get the data from the Google Biquery
        sql_query = f"""WITH Cust AS (
        SELECT 
            CONCAT(first_name, ' ', last_name) AS name,
            cp.user_id,
            SAFE_CAST(cp.mobile_number AS INT64) AS mobile_number,
            DATETIME(TIMESTAMP(cp.created_at), 'Asia/Kolkata') AS registration_date
        FROM `acme-analytics.Live_eos_data.customers` cp
        WHERE DATE(DATETIME(TIMESTAMP(cp.created_at), 'Asia/Kolkata')) = "{CURRENT_DATE}"
        ),

        meet AS (
        SELECT 
            meeting_scheduled_by AS user_id,
            DATETIME(TIMESTAMP(created_at), 'Asia/Kolkata') AS dis_meeting_booking,
            DATETIME(TIMESTAMP(start_time), 'Asia/Kolkata') AS meeting_start,
            meeting_status
        FROM `Live_eos_data.user_calendar_booking`
        WHERE category_id = 19
        ),

        test AS (
        SELECT 
            SAFE_CAST(Mobile_Number AS INT64) AS mn
        FROM `AppsflyerDB.new_test_user`
        WHERE Mobile_Number IS NOT NULL
        )

        SELECT distinct
        cd.name,
        cd.user_id,
        cd.mobile_number,
        cd.registration_date,
        ub.dis_meeting_booking,
        ub.meeting_start,
        ub.meeting_status
        FROM Cust cd
        LEFT JOIN meet ub ON cd.user_id = ub.user_id
        WHERE cd.mobile_number NOT IN (SELECT mn FROM test)
        Order by 4;
        """
        # Creatitng dataframe using pandas_gbq library
        bigquery_df = read_gbq(sql_query, project_id=PROJECT_ID)
        print("Query executed successfully.")
        return bigquery_df

    # Function to connect with our google sheeet
    def get_sheet()->object:
        '''Function to connect with our google sheeet'''
        
        print("\nConnecting with the google sheet.....")
        scopes = [
        "https://www.googleapis.com/auth/spreadsheets", "https://www.googleapis.com/auth/drive"
        ]

        # Google Cloud Credentials
        creds = Credentials.from_service_account_file("acme-analytics-607f3e39b749.json", scopes=scopes)

        # Google Sheet Authorization
        client = gspread.authorize(creds)

        # Fetching the data from the google sheet
        work_book = client.open_by_key(SHEET_ID)

        # Names of the worksheet
        worksheet_list = list(map(lambda x:x.title, work_book.worksheets()))
        print(worksheet_list)

        # Naming new worksheet
        new_worksheet_name = f'{CURRENT_DATE}'
        # new_worksheet_name = '2024-02-23'

        # Check for worksheet present or not else create a new worksheet
        if new_worksheet_name in worksheet_list:
            sheet = work_book.worksheet(new_worksheet_name)
        else:
            print("Creating new worksheet.....")
            sheet = work_book.add_worksheet(new_worksheet_name, rows=1000, cols=100)
        print("successfully connected to worksheet.")
        return sheet

    # Function to append data to google sheet
    def append_df_to_sheet(pandas_df:pd.DataFrame, sheet:object)->None:
        '''Function to append data to google sheet'''

        print("\nData appending to google sheet started.....")

        # Change the format of timestamp of actual dataframe since it causes error while loading to google sheet
        pandas_df['registration_date'] = pandas_df['registration_date'].apply(lambda x: x.strftime('%Y-%m-%d %H:%M:%S') if pd.notnull(x) else None)
        pandas_df['dis_meeting_booking'] = pandas_df['dis_meeting_booking'].apply(lambda x: x.strftime('%Y-%m-%d %H:%M:%S') if pd.notnull(x) else None)
        pandas_df['meeting_start'] = pandas_df['meeting_start'].apply(lambda x: x.strftime('%Y-%m-%d %H:%M:%S') if pd.notnull(x) else None)
        
        # Append the dataframe to the end of the existing data range in the sheet
        column_headers = pandas_df.columns.tolist()
        values = [column_headers] + pandas_df.values.tolist()
       
        # Check if the first row(columns headers) of the sheet is empty
        first_row_values = sheet.row_values(1)
        second_row_values = sheet.row_values(2)

        if not any(first_row_values):
            # Append column headers and data if the first row is empty
            sheet.append_rows(values)
            sheet.format('A1:G1', {'textFormat': {'bold': True},"horizontalAlignment": "CENTER"})
            print(f"Header added and {len(values)-1} Rows appended to sheet successfully.")
        else:
            # Append data only
            if not any(second_row_values):
                sheet.append_rows(values[1:])
                print(f"{len(values)-1} Rows appended to sheet successfully.")
            else:
                googlesheet_df = pd.DataFrame(sheet.get_all_records())
                max_date_from_googlesheet= googlesheet_df['registration_date'].max()
                finaldf = pandas_df[pandas_df['registration_date'] > max_date_from_googlesheet]
                values = [column_headers] + finaldf.values.tolist()
                sheet.append_rows(values[1:])
                print(f"{len(values)-1} Rows appended to sheet successfully.")

    print("job started\n")
    print(f"current date of GCF: {CURRENT_DATE}")
    pandas_df = fetch_data_from_bigquery()
    sheet  = get_sheet()
    append_df_to_sheet(pandas_df, sheet)
    print("\njob completed")

    return 'Success'