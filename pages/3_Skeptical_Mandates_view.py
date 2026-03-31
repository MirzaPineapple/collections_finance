import streamlit as st
import pandas as pd
from datetime import datetime, date
from dateutil.relativedelta import relativedelta
import plotly.express as px
import os
import boto3
import snowflake.connector
from cryptography.hazmat.primitives import serialization
from dotenv import load_dotenv
import bcrypt
import yaml
from pathlib import Path

# Load environment variables from .env file
load_dotenv()

# st.set_page_config(layout="wide")
# --- Authentication and Utility Functions ---

def initialize_session_state():
    """Initialize all required session state variables"""
    if 'authentication_status' not in st.session_state:
        st.session_state['authentication_status'] = False
    if 'name' not in st.session_state:
        st.session_state['name'] = None
    if 'username' not in st.session_state:
        st.session_state['username'] = None
    if 'email' not in st.session_state:
        st.session_state['email'] = None
    if 'login_attempt' not in st.session_state:
        st.session_state['login_attempt'] = False
    if 'input_username' not in st.session_state:
        st.session_state['input_username'] = ''
    if 'input_password' not in st.session_state:
        st.session_state['input_password'] = ''

def load_credentials():
    """Load credentials from YAML file"""
    try:
        cred_file = Path(__file__).parent / "secrets.YAML"
        with open(cred_file, 'r') as file:
            return yaml.safe_load(file)
    except Exception as e:
        st.error(f"Failed to load credentials: {str(e)}")
        return None

def verify_password(plain_password, hashed_password):
    """Check if the plain password matches the hashed password"""
    try:
        return bcrypt.checkpw(plain_password.encode('utf-8'), 
                             hashed_password.encode('utf-8'))
    except Exception:
        return False

def login():
    """Display the login form and authenticate users"""
    credentials = load_credentials()
    if not credentials:
        st.error("Authentication system unavailable. Please contact support.")
        return False

    username = st.text_input('Username', key='input_username')
    password = st.text_input('Password', type='password', key='input_password')
    
    if st.button('Login'):
        user_data = credentials['credentials']['usernames'].get(username)
        
        if user_data:
            if verify_password(password, user_data['password']):
                st.session_state['authentication_status'] = True
                st.session_state['name'] = user_data['name']
                st.session_state['username'] = username
                st.session_state['email'] = user_data['email']
                st.rerun()
                return True
            else:
                st.error('Incorrect password')
        else:
            st.error('Username not found')
        
    return False

def logout():
    """Clear session state and show login form again"""
    st.session_state.clear()
    initialize_session_state()
    st.rerun()

def authenticate_user():
    """Authenticate user and show appropriate content"""
    initialize_session_state()

    if st.session_state['authentication_status']:
        st.sidebar.write(f"Welcome, {st.session_state['name']}!")
        st.sidebar.button("Logout", on_click=logout, key='logout_button')
        return True

    return login()

# --- Snowflake Connection and Data Fetching ---

@st.cache_data(ttl=3600) # Cache data for 1 hour
def fetch_data_from_snowflake(query):
    """
    Connects to Snowflake using credentials, executes a query, and returns a pandas DataFrame.
    """
    try:
        # Assuming these are loaded via load_dotenv or defined in the calling environment
        aws_access_key_id = os.environ.get('AWS_ACCESS_KEY_ID') or os.environ.get('access_id') 
        aws_secret_access_key = os.environ.get('AWS_SECRET_ACCESS_KEY') or os.environ.get('secret_key')

        if not all([aws_access_key_id, aws_secret_access_key]):
            st.error("AWS credentials (AWS_ACCESS_KEY_ID/secret_key) are not set in the environment or .env file.")
            return pd.DataFrame()

        s3 = boto3.client('s3', aws_access_key_id=aws_access_key_id, aws_secret_access_key=aws_secret_access_key)
        bucket_name = "sftp.data.upload"
        key_name = "n8n_lambda_snowflake/rsa_key.p8"
        private_key_obj = s3.get_object(Bucket=bucket_name, Key=key_name)
        private_key_content = private_key_obj['Body'].read()

        private_key_ser = serialization.load_pem_private_key(
            private_key_content, password=None
        )

        with snowflake.connector.connect(
                user='PROGRAM',
                account='QFB99976.us-west-2',
                private_key=private_key_ser,
                warehouse='compute_wh',
                database='PINEAPPLE_DATABASE',
                schema='PINEAPPLE_MONGO'
                ) as ctx:
            data = pd.read_sql(query, ctx)
        
        data.columns = [col.lower() for col in data.columns]
        return data

    except Exception as e:
        st.error(f"Failed to fetch data from Snowflake: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=600) # Cache diagnostic data for 10 minutes
def fetch_diagnostic_data():
    """Fetches daily counts and match data from raw tables for pipeline health check."""
    
    diagnostic_query = """
    WITH sales_cohort AS (
        SELECT
            DATE_TRUNC('DAY', TO_DATE(sm.createdAt)) AS SALE_DATE,
            sm."policy_summary/policyNumber" AS POLICY_ID
        FROM
            mongo_data_base.data.event_logs sm
        WHERE
            sm.action = 'insured'
            AND TO_DATE(sm.createdAt) >= DATEADD(DAY, -30, CURRENT_DATE())
            AND sm."entity_actions_details/sold_by/entity" IN ('agent', 'user')
    ),
    mandate_data AS (
        SELECT DISTINCT
            POLICY_NO,
            DATE_TRUNC('DAY', TO_TIMESTAMP(MANDATE_REQUESTED_DATE / 1000000000)) AS MANDATE_DATE
        FROM
            pineapple_database.pa_iwyze_delta_share_hourly.rmm_mandates
        WHERE
            MANDATE_DATE >= DATEADD(DAY, -30, CURRENT_DATE())
    )
    SELECT
        s.SALE_DATE,
        COUNT(DISTINCT s.POLICY_ID) AS Policies_Sold_Count,
        COUNT(DISTINCT m.POLICY_NO) AS Mandates_Recorded_Count,
        COUNT(DISTINCT CASE WHEN m.POLICY_NO IS NOT NULL THEN s.POLICY_ID END) AS Matched_Count,
        (Matched_Count / NULLIF(Policies_Sold_Count, 0)) * 100 AS Match_Percentage
    FROM
        sales_cohort s
    FULL OUTER JOIN
        mandate_data m ON s.POLICY_ID = m.POLICY_NO AND s.SALE_DATE = m.MANDATE_DATE
    GROUP BY 1
    ORDER BY 1 DESC;
    """
    return fetch_data_from_snowflake(diagnostic_query)

@st.cache_data(ttl=3600)
def load_all_data():
    """
    Constructs the query to fetch ALL sales data.
    Logic Updated: 
    1. Splits AC into 'AC Accepted' and 'AC Pending' based on MANDATE_STATUS_DETAIL.
    2. Treats Premium Mismatch as a separate flag (IS_PREMIUM_VALID_FLAG), avoiding default to EFT.
    """
    query = """
            WITH sales_cohort AS (
                SELECT
                    sm."policy_summary/policyNumber" AS POLICY_ID,
                    sm."key_entity_details/user_id" as user_id,
                    sm."key_entity_details/registration" as registration,
                    CASE
                        WHEN sm."entity_actions_details/sold_by/entity" = 'user' THEN 'USER.ACTIVATED'
                        ELSE sm."entity_actions_details/sold_by/email"
                    END AS agent_email,
                    TO_DATE(sm.createdAt) AS SALE_DATE,
                    sm."policy_summary/premiumAmount" AS PREMIUM,
                    CASE
                        WHEN sm."entity_actions_details/sold_by/entity" = 'user' THEN 'User-Activated'
                        ELSE 'Agent-Activated'
                    END AS ACTIVATION_TYPE
                FROM mongo_data_base.data.event_logs sm
                WHERE sm.action = 'insured' AND sm."entity_actions_details/sold_by/entity" in ( 'agent' , 'user')
            ),
            cancellation_info AS (
                SELECT POLICY_NO, MIN(TO_DATE(VALID_DAY, 'YYYY-MM-DD')) AS CANCELLED_AT
                FROM SFTP_LATEST_REPORTS.DATA.FACT_UW_VALID_POLICY_PA
                WHERE NEW_CAN_POLICY_IND = 1
                GROUP BY POLICY_NO
            )
            SELECT
                sc.agent_email, sc.user_id, sc.POLICY_ID, sc.SALE_DATE, ci.CANCELLED_AT, sc.PREMIUM, sc.registration,
                sc.ACTIVATION_TYPE,
                coalesce(ll.ruled_subsource, ll.ruled_source) as sub_source,
                ll.ruled_source, ll.ruled_attributed_source, bb.transaction_type, bb.bank,
                
                -- *** SERVICE DESCRIPTION LOGIC UPDATE ***
                CASE 
                    -- Differentiate AC Pending vs Accepted
                    WHEN mm.MANDATE_STATUS_DETAIL = 'AC Accepted' THEN 'AC Accepted'
                    WHEN mm.MANDATE_STATUS_DETAIL = 'AC Pending' THEN 'AC Pending'
                    WHEN mm.MANDATE_TYPE = 'RM' THEN 'RM'
                    -- Fallback: If no mandate record found in DT (or purely failed), it remains EFT
                    ELSE 'EFT' 
                END AS service_desc,
                
                -- Pass the raw valid flag for UI monitoring (0 if null)
                COALESCE(mm.IS_PREMIUM_VALID_FLAG, 0) AS is_premium_valid_flag,
                
                CASE WHEN ci.CANCELLED_AT IS NOT NULL THEN 'Cancelled' ELSE 'Active' END as STATUS
            FROM sales_cohort sc
            LEFT JOIN cancellation_info ci ON sc.POLICY_ID = ci.POLICY_NO
            LEFT JOIN pineapple_database.pineapple_mongo.lead_label_vetting ll on ll.earliest_user_id = sc.user_id
            left join (select distinct user_id, method_detail_data_bank as bank ,method_detail_data_account_type as transaction_type  from pineapple_database.pineapple_mongo.CLIENT_PAYMENT_METHODS ) bb on bb.USER_ID = sc.user_id
            LEFT JOIN (
                SELECT
                    LEFT(policy_no, 10) AS clean_policy_no, 
                    MANDATE_TYPE,
                    MANDATE_STATUS_DETAIL,
                    IS_PREMIUM_VALID_FLAG
                FROM pineapple_database.pa_iwyze_delta_share.CURRENT_MANDATE_TEST_HOURLY_TEST 
            ) mm ON mm.clean_policy_no = sc.POLICY_ID
    """
    all_data = fetch_data_from_snowflake(query)
    
    if not all_data.empty:
        all_data['sale_date'] = pd.to_datetime(all_data['sale_date'])
        all_data['cancelled_at'] = pd.to_datetime(all_data['cancelled_at'], errors='coerce')
        all_data['service_desc'] = all_data['service_desc'].fillna('Unclassified')
    return all_data


# --- Helper Functions ---
def color_by_percentile(col):
    if '%' not in col.name and col.name != 'Total Sales':
        return [''] * len(col)
    
    q1 = col.quantile(0.25)
    q3 = col.quantile(0.75)
    
    def color_cell(val):
        if val >= q3 and q3 > 0:
            return 'background-color: #388e3c; color: white'
        elif val > q1:
            return 'background-color: #ffc107; color: black'
        elif q1 > 0:
            return 'background-color: #d32f2f; color: white'
        else:
            return ''
    
    return col.apply(color_cell)

def render_metrics_and_expansions(df_filtered_by_date, activation_type_label, agent_filter_active=False):
    """Renders the core metrics and expanders for a given filtered DataFrame."""
    
    # Updated keys to include Pending
    expected_cols = {
        'AC Accepted': '% AC Acc.', 
        'AC Pending': '% AC Pend.', 
        'EFT': '% EFT', 
        'RM': '% RM', 
        'Unclassified': '% Unclass.'
    }
    final_cols = ['Total Sales'] + list(expected_cols.values())
    
    total_policies_overall = len(df_filtered_by_date)
    active_count_overall = (df_filtered_by_date['status'] == 'Active').sum()
    cancelled_count_overall = total_policies_overall - active_count_overall
    
    # Calculate Premium Mismatch (Flag Monitoring)
    # Count policies where mandate exists (AC/RM) but premium flag is 0
    mandate_exists = df_filtered_by_date['service_desc'].isin(['AC Accepted', 'AC Pending', 'RM'])
    premium_mismatch_count = df_filtered_by_date[mandate_exists & (df_filtered_by_date['is_premium_valid_flag'] == 0)].shape[0]

    st.markdown(f"### {activation_type_label}")

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Total Sales", total_policies_overall)
    col2.metric("Still Active", active_count_overall, f"{active_count_overall/total_policies_overall if total_policies_overall > 0 else 0:.1%} of total")
    col3.metric("Cancelled", cancelled_count_overall, f"-{(cancelled_count_overall / total_policies_overall) if total_policies_overall > 0 else 0:.1%} of total", delta_color="inverse")
    
    # NEW METRIC: Premium Mismatches
    with col4:
        st.metric("Premium Mismatches", premium_mismatch_count, help="Policies where Mandate Amount < Policy Premium. (Flag only, not demoted to EFT).")

    st.markdown("**Mandate Split**")
    mandate_counts = df_filtered_by_date['service_desc'].value_counts(normalize=True) * 100
    
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("AC Accepted", f"{mandate_counts.get('AC Accepted', 0):.1f}%")
    c2.metric("AC Pending", f"{mandate_counts.get('AC Pending', 0):.1f}%")
    c3.metric("RM", f"{mandate_counts.get('RM', 0):.1f}%")
    c4.metric("EFT", f"{mandate_counts.get('EFT', 0):.1f}%")

    st.markdown("---")
    
    # 1. Agent Summary Stats
    if not agent_filter_active and activation_type_label != "User-Activated Sales Performance":
            st.write("### Agent Summary Stats")
            
            mandate_pivot = pd.crosstab(df_filtered_by_date['agent_email'], df_filtered_by_date['service_desc'], normalize='index') * 100
            total_sales = df_filtered_by_date.groupby('agent_email')['policy_id'].count()
            
            summary_df = pd.DataFrame(total_sales).rename(columns={'policy_id': 'Total Sales'})
            summary_df = summary_df.join(mandate_pivot, how='left') 
            
            for raw_col, new_name in expected_cols.items():
                if raw_col in summary_df.columns:
                    summary_df.rename(columns={raw_col: new_name}, inplace=True)
                else:
                    summary_df[new_name] = 0
            
            summary_df = summary_df[[col for col in final_cols if col in summary_df.columns]].fillna(0).reset_index()
            # Sort by total sales for better readability
            summary_df = summary_df.sort_values('Total Sales', ascending=False)
            
            st.dataframe(
                summary_df.style.apply(color_by_percentile).format({col: '{:.1f}%' for col in expected_cols.values()}, na_rep='0.0%'),
                use_container_width=True
            )

    # 2. Overall Source/Bank Split
    with st.expander("Source/Bank/Transaction Type Split By Mandate"):
        source_options = {'transaction_type':'transaction_type','bank':'bank','Attributed Source': 'ruled_attributed_source'}
        selected_source_display = st.selectbox("Select source to analyze:", options=list(source_options.keys()) , key=f'source_select_{activation_type_label}')
        selected_source_col = source_options[selected_source_display]
        
        source_df = df_filtered_by_date.dropna(subset=[selected_source_col])
        if not source_df.empty:
            source_mandate_pivot = pd.crosstab(source_df[selected_source_col], source_df['service_desc'], normalize='index') * 100
            source_total_sales = source_df.groupby(selected_source_col)['policy_id'].count()
            
            source_summary_df = pd.DataFrame(source_total_sales).rename(columns={'policy_id': 'Total Sales'})
            source_summary_df = source_summary_df.join(source_mandate_pivot, how='left') 

            for raw_col, new_name in expected_cols.items():
                if raw_col in source_summary_df.columns:
                    source_summary_df.rename(columns={raw_col: new_name}, inplace=True)
                else:
                    source_summary_df[new_name] = 0
            
            source_summary_df = source_summary_df[[col for col in final_cols if col in source_summary_df.columns]].fillna(0).reset_index()
            st.dataframe(
                source_summary_df.style.apply(color_by_percentile).format({col: '{:.1f}%' for col in expected_cols.values()}, na_rep='0.0%'),
                use_container_width=True
            )
        else:
            st.info(f"No data available for {selected_source_display}.")

    # 3. Overall Mandate Split Over Time
    with st.expander("Overall Mandate Split Over Time", expanded=True):
        pcol1, pcol2 = st.columns(2)
        with pcol1:
            plot_type = st.radio("View as:", ('Proportion (100%)','Absolute Count'), key=f'plot_type_{activation_type_label}')
        with pcol2:
            time_agg = st.radio("Group by:", ('Daily', 'Weekly', 'Monthly'), key=f'time_agg_{activation_type_label}')
        
        df_for_plot = df_filtered_by_date.copy()
        if time_agg == 'Daily':
            df_for_plot['time_period'] = df_for_plot['sale_date'].dt.to_period('D').astype(str)
        elif time_agg == 'Weekly':
            df_for_plot['time_period'] = df_for_plot['sale_date'].dt.to_period('W').astype(str)
        else: 
            df_for_plot['time_period'] = df_for_plot['sale_date'].dt.to_period('M').astype(str)
        
        mandate_over_time = df_for_plot.groupby(['time_period', 'service_desc']).size().reset_index(name='count')

        if not mandate_over_time.empty:
            y_axis = 'count'
            y_axis_label = 'Number of Policies Sold'
            
            if plot_type == 'Proportion (100%)':
                total_per_period = mandate_over_time.groupby('time_period')['count'].transform('sum')
                mandate_over_time['percentage'] = (mandate_over_time['count'] / total_per_period) * 100
                y_axis = 'percentage'
                y_axis_label = 'Percentage of Policies Sold (%)'

            fig = px.bar(
                mandate_over_time,
                x='time_period',
                y=y_axis,
                color='service_desc',
                labels={'time_period': 'Time Period', y_axis: y_axis_label, 'service_desc': 'Mandate Type'},
                # Explicitly set color map for consistency
                color_discrete_map={
                    'AC Accepted': '#4CAF50', # Green
                    'AC Pending': '#FF9800',  # Orange
                    'RM': '#2196F3',          # Blue
                    'EFT': '#9E9E9E'          # Grey
                },
                category_orders={'service_desc': ['AC Accepted', 'AC Pending', 'RM', 'EFT']}
            )
            fig.update_layout(barmode='stack')
            if plot_type == 'Proportion (100%)':
                 fig.update_yaxes(ticksuffix="%")

            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No data to display.")
    st.markdown("---")


# --- MAIN APPLICATION LOGIC ---
st.set_page_config(layout="wide")
st.title("Sales Activation and Mandate Performance Dashboard")

if authenticate_user():
    
    # 1. Fetch data
    df_master = load_all_data()
    df_diag = fetch_diagnostic_data()

    # Apply initial data cleaning/deduplication
    if not df_master.empty:
        df_master = df_master.drop_duplicates('registration').reset_index(drop=True)

    if st.button("REFRESH DATA"):
        # Clear cache and reload all data
        st.cache_data.clear()
        df_master = load_all_data()
        df_diag = fetch_diagnostic_data()
        if not df_master.empty:
            df_master = df_master.drop_duplicates('registration').reset_index(drop=True)
        
    # --- SIDEBAR FILTERS ---
    st.sidebar.header("Filters")
    today = date.today()
    start_of_month = today.replace(day=1)
    selected_start_date = st.sidebar.date_input("Start Date", start_of_month)
    selected_end_date = st.sidebar.date_input("End Date", today)

    # Filter available agents for the sidebar
    agent_list = ['All'] + sorted(df_master['agent_email'].dropna().unique().tolist() if not df_master.empty else [])
    selected_agent = st.sidebar.selectbox("Select Agent (for Agent-Activated view)", agent_list)

    # --- DIAGNOSTIC SECTION ---
    st.header("1. Pipeline Diagnostic Check 🧪")
    if not df_diag.empty:
        st.markdown("##### Daily Raw Sales & Mandate Match (Last 30 Days)")
        st.dataframe(df_diag, use_container_width=True, hide_index=True)
    else:
        st.info("No diagnostic data loaded.")
    
    st.markdown("---")


    # --- MAIN DASHBOARD LOGIC ---
    if selected_start_date > selected_end_date:
        st.error("Error: Start date must be before end date.")
    elif df_master.empty:
        st.info("No sales data loaded from the source.")
    else:
        # Filter all data by date range once
        df_filtered_by_date = df_master[
            (df_master['sale_date'].dt.date >= selected_start_date) &
            (df_master['sale_date'].dt.date <= selected_end_date)
        ]

        if df_filtered_by_date.empty:
            st.info(f"No sales records found for the selected date range.")
        else:
            
            tab1, tab2, tab3 = st.tabs(["Combined Sales 🤝", "Agent-Activated 🧑‍💼", "User-Activated 👤"])

            with tab1:
                # Combined Sales
                render_metrics_and_expansions(
                    df_filtered_by_date, 
                    activation_type_label="Combined Sales Performance",
                    agent_filter_active=False
                )

            with tab2:
                # Agent-Activated Sales
                df_agent_activated = df_filtered_by_date[df_filtered_by_date['activation_type'] == 'Agent-Activated']
                
                agent_filter_active = (selected_agent != 'All')
                if agent_filter_active:
                    df_agent_activated = df_agent_activated[df_agent_activated['agent_email'] == selected_agent]
                    st.info(f"Displaying metrics for selected agent: **{selected_agent}**")
                
                if df_agent_activated.empty:
                    st.info(f"No Agent-Activated sales found for the selected criteria.")
                else:
                    render_metrics_and_expansions(
                        df_agent_activated, 
                        activation_type_label="Agent-Activated Sales Performance",
                        agent_filter_active=agent_filter_active
                    )

            with tab3:
                # User-Activated Sales
                df_user_activated = df_filtered_by_date[df_filtered_by_date['activation_type'] == 'User-Activated']
                
                if df_user_activated.empty:
                    st.info("No User-Activated sales found for the selected date range.")
                else:
                    render_metrics_and_expansions(
                        df_user_activated, 
                        activation_type_label="User-Activated Sales Performance",
                        agent_filter_active=False
                    )