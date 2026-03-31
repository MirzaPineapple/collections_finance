import streamlit as st
import pandas as pd
import numpy as np
from datetime import datetime
import snowflake.connector
import pymongo
import os
from dotenv import load_dotenv
from bson import ObjectId
from cryptography.hazmat.primitives import serialization
import boto3
import traceback
# st.set_page_config(layout="wide")
# Load environment variables
# load_dotenv() # Note: This line is commented out in your original code

# Streamlit app setup
st.title("Data Enrichment and Transformation Tool for DLGB Discounts")
st.write("Upload your CSV file, enrich the data, and download the final processed list.")



# Helper function to check valid ObjectId
def is_valid_objectid(value):
    try:
        # Check if the string representation is exactly 24 characters (standard ObjectId length)
        # and if ObjectId creation succeeds.
        return len(str(value)) == 24 and ObjectId.is_valid(value)
    except Exception:
        return False

# Helper function to normalize month formats
def normalize_month(value):
    try:
        # Ensure value is treated as string for length and digit checks
        s_value = str(value)
        
        # If the value is already in YYYYMM format, return as is
        if len(s_value) == 6 and s_value.isdigit():
            # Parse YYYYMM and return YYYYMM format
            return pd.to_datetime(s_value + "01", format="%Y%m%d").strftime("%Y%m")
        
        # Otherwise, parse using a general date format, coercing errors
        # Assuming typical month formats like m/d/Y
        return pd.to_datetime(value, errors="coerce").strftime("%Y%m")
    except Exception:
        return None  # Return None for invalid values


def fetch_data_from_s3(bucket, key, aws_access_key_id, aws_secret_access_key):
    s3 = boto3.client('s3', aws_access_key_id=aws_access_key_id, aws_secret_access_key=aws_secret_access_key)
    obj = s3.get_object(Bucket=bucket, Key=key)
    return obj


def fetch_data_from_snowflake(query):
    aws_access_key_id=os.getenv("access_id")
    aws_secret_access_key=os.getenv("secret_key")
    # Read the key content directly from S3
    bucket_name = "sftp.data.upload"
    key_name = "n8n_lambda_snowflake/rsa_key.p8"
    private_key = fetch_data_from_s3(bucket_name, key_name,aws_access_key_id,aws_secret_access_key)
    private_key_content = private_key['Body'].read()

    # Load the private key content using cryptography
    private_key_ser = serialization.load_pem_private_key(
        private_key_content,
        password=None,  # Set this if your key is encrypted
    )

    with snowflake.connector.connect(
            user='PROGRAM',
            account='QFB99976.us-west-2',
            private_key=private_key_ser,  # Use private_key for the key content
            warehouse='compute_wh',
            database='PINEAPPLE_DATABASE',
            schema='PINEAPPLE_MONGO',
            ocsp_fail_open=True
            ) as ctx:
        with ctx.cursor() as cursor:
            cursor.execute(query)
            results = cursor.fetchall()
            columns = [desc[0]for desc in cursor.description]
            data = pd.DataFrame(results, columns=columns)
    return data
    
# Upload CSV
uploaded_file = st.file_uploader("Upload a CSV file", type=["csv"])
if uploaded_file:
    try:
        missed_discounts = pd.read_csv(uploaded_file)
        
        # --- FIX 2: Drop duplicate columns from source file ---
        missed_discounts = missed_discounts.loc[:, ~missed_discounts.columns.duplicated(keep='first')]

        missed_discounts.policy_no = missed_discounts.policy_no.astype(str)
        st.write(f"Uploaded file (de-duplicated columns): {missed_discounts.shape}")
        st.write(missed_discounts)

        # MongoDB setup
        mongo_key = os.getenv("mongo_key")
        cluster = pymongo.MongoClient(mongo_key)
        db = cluster["pineapple"]


        aws_access_key_id=os.getenv("access_id")
        aws_secret_access_key=os.getenv("secret_key")        # Read the key content directly from S3
        bucket_name = "sftp.data.upload"
        key_name = "n8n_lambda_snowflake/rsa_key.p8"
        private_key = fetch_data_from_s3(bucket_name, key_name,aws_access_key_id,aws_secret_access_key)
        private_key_content = private_key['Body'].read()

        # Load the private key content using cryptography
        private_key_ser = serialization.load_pem_private_key(
            private_key_content,
            password=None,  # Set this if your key is encrypted
        )
        conn = snowflake.connector.connect(
            user='PROGRAM',
            account='QFB99976.us-west-2',
            private_key=private_key_ser,  # Use private_key for the key content
            warehouse='compute_wh',
            database='SFTP_LATEST_REPORTS',
            schema='DATA',
            ocsp_fail_open=True
        )

        # Extract user_ids and registrations
        # --- FIX 3: Clean whitespace from user_id ---
        missed_discounts["user_id"] = missed_discounts["user_id"].astype(str).str.strip()
        user_ids = list(missed_discounts["user_id"].dropna())
        registrations = list(missed_discounts["Registration"].dropna().astype(str))


        # Validate user_ids for MongoDB ObjectId format
        # IMPORTANT: Convert to string *before* validation to handle mixed types
        valid_user_ids = [uid for uid in user_ids if is_valid_objectid(uid)]
        invalid_user_ids = [uid for uid in user_ids if not is_valid_objectid(uid)]
        if invalid_user_ids:
            st.warning(f"The following user_ids are invalid and will be skipped: {invalid_user_ids}")

        # MongoDB: Query `v2_users` using ObjectId for `_id`
        v2_all_users = db["v2_users"].find(
            {"_id": {"$in": [ObjectId(uid) for uid in valid_user_ids]}},
            {"_id": 1, "email": 1}
        )
        v2_all_users = pd.DataFrame(list(v2_all_users))
        if not v2_all_users.empty:
            v2_all_users["user_id"] = v2_all_users["_id"].astype(str)
        else:
            # Handle case where no valid users are found
            v2_all_users = pd.DataFrame(columns=['_id', 'email', 'user_id'])


        # Snowflake: Query `PA_ALL` using emails
        pa = pd.DataFrame(columns=["Email", "Debit_Date"]) # Default empty frame
        
        if not v2_all_users.empty:
            email_list = v2_all_users["email"].dropna().unique().tolist()
            
            if email_list: # Only query if there are emails
                query = f"""
                    SELECT EMAIL, DEBIT_DATE 
                    FROM PA_ALL 
                    WHERE EMAIL IN ({','.join([f"'{email}'" for email in email_list])})
                """
                cursor = conn.cursor()
                cursor.execute(query)
                results = cursor.fetchall()
                columns = [desc[0]for desc in cursor.description]
                pa = pd.DataFrame(results, columns=columns)
                pa = pa.rename(columns={"EMAIL": "Email", "DEBIT_DATE": "Debit_Date"})
            else:
                st.warning("No emails found from valid users to query Snowflake.")
        else:
            st.warning("No valid users found in MongoDB.")


        # --- FIX 4: Proactively drop conflicting columns from source CSV ---
        cols_to_drop = ['month', 'Debit_Date', 'policyLineNumber', 'email']
        cols_found = [col for col in cols_to_drop if col in missed_discounts.columns]
        if cols_found:
            missed_discounts = missed_discounts.drop(columns=cols_found)
            st.info(f"Dropped conflicting columns from source file: {cols_found}")
        
        # Rename columns
        missed_discounts = missed_discounts.rename(
            columns={"mileage_month": "month", "policy_line_no": "policyLineNumber"}
        )

        # Normalize the 'month' column
        missed_discounts["month"] = missed_discounts["month"].astype(str).apply(normalize_month)

        # Drop rows with invalid 'month' values
        missed_discounts = missed_discounts.dropna(subset=["month"])

        # Merge datasets
        merged = pd.merge(
            missed_discounts, v2_all_users[['email', 'user_id']], left_on="user_id", right_on="user_id", how="left"
        )
        
        # Check for duplicate 'Email' column before merge
        if 'Email' in merged.columns and not pa.empty:
            # Note: Pa has 'Email' but merged might have 'email' from v2_all_users. Drop the one from pa if it conflicts later.
            pass 
            
        merged = pd.merge(
            merged, pa[["Email", "Debit_Date"]].drop_duplicates("Email"), left_on="email", right_on="Email", how="left"
        )
        
        # Clean up the redundant 'Email' column that came from the merge with 'pa'
        if 'Email' in merged.columns:
            merged = merged.drop(columns=['Email'])


        # Set default Debit_Date if missing
        merged["Debit_Date"] = merged["Debit_Date"].fillna(26).astype(int)

        # Ensure Debit_Date is valid for the given month
        def get_valid_date(year_month, day):
            """Adjusts the day to ensure it is within the valid range of the month."""
            try:
                year = int(year_month[:4])
                month = int(year_month[4:])
                
                # Get the last day of the given month
                last_day = pd.Timestamp(year, month, 1).days_in_month
                
                # Use the provided day, but adjust if it's greater than the last day of the month
                valid_day = min(int(day), last_day)
                
                return pd.Timestamp(year, month, valid_day)
            except Exception:
                return pd.NaT

        # Apply the function to create cover_end_date
        merged["cover_start_date_one_month_ago"] = merged.apply(lambda row: get_valid_date(row["month"], row["Debit_Date"]), axis=1)

        # --- FIX FOR TypeError: unsupported operand type(s) for -: 'numpy.ndarray' and 'DateOffset' ---
        # Explicitly convert the resulting column to the datetime dtype (datetime64[ns])
        merged["cover_start_date_one_month_ago"] = pd.to_datetime(merged["cover_start_date_one_month_ago"])
        # --- END FIX ---

        # Set cover_start_date exactly one month before cover_end_date
        merged["cover_start_date_two_month_ago"] = merged["cover_start_date_one_month_ago"] - pd.DateOffset(months=1)

        merged["low_mileage_booster"] = True
        merged["mileage"] = pd.to_numeric(merged["mileage"], errors="coerce")
        merged["motor_0_drive_under_300km"] = merged["mileage"] < 300

        # Final dataset
        final_columns = [
            "policy_no", "user_id", "email", "month", "cover_start_date_one_month_ago",
            "cover_start_date_two_month_ago", "low_mileage_booster", "policyLineNumber",
            "mileage", "motor_0_drive_under_300km"
        ]
        
        # Ensure all final columns exist before trying to select them
        final_columns_exist = [col for col in final_columns if col in merged.columns]
        final_data = merged[final_columns_exist]
        
        if 'policy_no' in final_data.columns and 'mileage' in final_data.columns:
            final_data = final_data.drop_duplicates(subset=["policy_no", "mileage"])
        
        # Select final columns for output
        output_columns = ["policy_no", "month", "cover_start_date_one_month_ago",
            "cover_start_date_two_month_ago", "low_mileage_booster", "policyLineNumber",
            "mileage", "motor_0_drive_under_300km"]
        
        output_columns_exist = [col for col in output_columns if col in final_data.columns]
        final_data = final_data[output_columns_exist]

        st.write("Enriched and transformed dataset:")
        st.write(f"Final shape : {final_data.shape}")
        st.dataframe(final_data)

        # Download button
        csv = final_data.to_csv(index=False).encode("utf-8")
        st.download_button("Download Final Dataset", csv, "final_data.csv", "text/csv", key="download-csv")

    except Exception as e:
        st.error(f"An error occurred: {e}")
        # Add detailed traceback for debugging
        st.exception(e)