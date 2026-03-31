import streamlit as st
import pandas as pd
from datetime import datetime, date, timedelta, time
import plotly.express as px
import os
import boto3
import snowflake.connector
from cryptography.hazmat.primitives import serialization
from dotenv import load_dotenv
import bcrypt
import yaml
from pathlib import Path

# --- Load environment variables ---
load_dotenv()
# st.set_page_config(layout="wide")

# --- 1. Authentication Logic ---
def initialize_session_state():
    if 'authentication_status' not in st.session_state:
        st.session_state['authentication_status'] = False
    if 'name' not in st.session_state:
        st.session_state['name'] = None

def load_credentials():
    try:
        cred_file = Path(__file__).parent / "secrets.YAML"
        with open(cred_file, 'r') as file:
            return yaml.safe_load(file)
    except Exception as e:
        st.error(f"Failed to load credentials: {str(e)}")
        return None

def verify_password(plain_password, hashed_password):
    try:
        return bcrypt.checkpw(plain_password.encode('utf-8'), hashed_password.encode('utf-8'))
    except Exception: return False

def login():
    credentials = load_credentials()
    if not credentials: return False
    st.title("Diagnostic Tool Login")
    username = st.text_input('Username')
    password = st.text_input('Password', type='password')
    if st.button('Login'):
        user_data = credentials['credentials']['usernames'].get(username)
        if user_data and verify_password(password, user_data['password']):
            st.session_state['authentication_status'] = True
            st.session_state['name'] = user_data['name']
            st.rerun()
        else: st.error('Invalid Username or Password')
    return False

# --- 2. Snowflake Connection ---
@st.cache_data(ttl=600)
def fetch_snowflake_data(query):
    try:
        aws_access_key_id = os.environ.get('AWS_ACCESS_KEY_ID') or os.environ.get('access_id') 
        aws_secret_access_key = os.environ.get('AWS_SECRET_ACCESS_KEY') or os.environ.get('secret_key')
        s3 = boto3.client('s3', aws_access_key_id=aws_access_key_id, aws_secret_access_key=aws_secret_access_key)
        private_key_obj = s3.get_object(Bucket="sftp.data.upload", Key="n8n_lambda_snowflake/rsa_key.p8")
        private_key_ser = serialization.load_pem_private_key(private_key_obj['Body'].read(), password=None)

        with snowflake.connector.connect(
                user='PROGRAM', account='QFB99976.us-west-2',
                private_key=private_key_ser, warehouse='compute_wh',
                database='PINEAPPLE_DATABASE', schema='PINEAPPLE_MONGO'
                ) as ctx:
            data = pd.read_sql(query, ctx)
        data.columns = [col.lower() for col in data.columns]
        return data
    except Exception as e:
        st.error(f"Database Error: {e}")
        return pd.DataFrame()

# --- 3. App Execution ---
st.set_page_config(layout="wide", page_title="Mandate Diagnostic Tool")
initialize_session_state()

if not st.session_state['authentication_status']:
    login()
else:
    # --- Sidebar ---
    st.sidebar.write(f"Logged in as: **{st.session_state['name']}**")
    if st.sidebar.button("Logout"): 
        st.session_state.clear()
        st.rerun()
    st.sidebar.divider()
    
    # Filters
    target_date = st.sidebar.date_input("Select Sale Date", date.today() - timedelta(days=1))
    
    filter_options = ["All", "AC Only", "RM Only", "EFT Only"]
    selected_filter = st.sidebar.radio("Filter by Mandate Type:", filter_options)

    st.title("🔦 Sales Diagnostic & Discovery")

    # --- SQL Query ---
    discovery_query = f"""
        WITH all_mandates AS (
            SELECT 
                POLICY_NO, MANDATE_TYPE, MANDATE_RESPONSE, C01,
                TO_TIMESTAMP(MANDATE_REQUESTED_DATE / 1000000000) as request_time,
                ROW_NUMBER() OVER (PARTITION BY POLICY_NO ORDER BY MANDATE_REQUESTED_DATE DESC) as rn_latest
            FROM pineapple_database.pa_iwyze_delta_share_hourly.rmm_mandates
        ),
        bank_info AS (
            SELECT DISTINCT user_id, method_detail_data_bank as bank, method_detail_data_account_type as acc_type 
            FROM pineapple_database.pineapple_mongo.CLIENT_PAYMENT_METHODS
        ),
        lead_source AS (
            SELECT earliest_user_id as user_id, ruled_attributed_source as source 
            FROM lead_label_vetting
        )
        SELECT
            sm."policy_summary/policyNumber" AS policy_id,
            sm."key_entity_details/user_id" as user_id,
            sm."key_entity_details/registration" as registration,
            sm."entity_actions_details/sold_by/email" as agent,
            TO_TIMESTAMP(sm.createdAt) AS sold_at,
            sm."policy_summary/premiumAmount" AS premium,
            
            -- Mandate Info
            CASE 
                WHEN am.MANDATE_TYPE IS NOT NULL THEN (am.MANDATE_TYPE || ' - ' || am.MANDATE_RESPONSE)
                ELSE 'EFT - NO_RECORD' 
            END AS status_tag,
            COALESCE(am.MANDATE_TYPE, 'EFT') as mandate_type,
            COALESCE(am.request_time, TO_TIMESTAMP(sm.createdAt)) as interact_time,
            COALESCE(am.rn_latest, 1) as rn_latest,
            
            -- Context
            COALESCE(bi.bank, 'Unknown') as bank_name,
            COALESCE(bi.acc_type, 'Unknown') as account_type,
            COALESCE(ls.source, 'Unknown') as lead_source

        FROM mongo_data_base.data.event_logs sm
        LEFT JOIN all_mandates am ON sm."policy_summary/policyNumber" = am.POLICY_NO
        LEFT JOIN bank_info bi ON sm."key_entity_details/user_id" = bi.user_id
        LEFT JOIN lead_source ls ON sm."key_entity_details/user_id" = ls.user_id
        
        WHERE sm.action = 'insured'
        AND TO_DATE(sm.createdAt) = '{target_date}'
        ORDER BY sold_at DESC
    """

    df_all = fetch_snowflake_data(discovery_query)

    if not df_all.empty:
        
        # --- Pre-processing ---
        cols_to_str = ['policy_id', 'registration', 'agent', 'bank_name', 'account_type', 'lead_source', 'status_tag']
        for col in cols_to_str:
            df_all[col] = df_all[col].astype(str)

        # 1. Agent Grouping
        def categorize_agent(email):
            if email.strip().endswith("@pineapple.co.za"): return email
            return "USERS@PINEAPPLE"
        df_all['agent_display'] = df_all['agent'].apply(categorize_agent)

        # 2. Detailed Plot Color Logic (AC Split)
        def get_plot_category(status):
            # Green: Accepted
            if ('AC - ACCEPTED' in status) or ('AC - 00' in status): 
                return 'AC Accepted'
            # Blue: Rejected
            elif 'AC - REJECTED' in status: 
                return 'AC Rejected'
            # Amber: AC Pending/Requested or RM
            elif ('AC - REQUESTED' in status) or ('AC' in status) or ('RM' in status): 
                return 'AC Pending / RM'
            # Red: EFT / No Record
            return 'EFT / No Record'

        df_all['detailed_status'] = df_all['status_tag'].apply(get_plot_category)

        # 3. Sticky Status (Final outcome applied to history)
        final_status_map = df_all[df_all['rn_latest'] == 1].set_index('policy_id')['detailed_status'].to_dict()
        df_all['final_detailed_status'] = df_all['policy_id'].map(final_status_map)

        # 4. Time Normalization
        df_all['interact_time'] = pd.to_datetime(df_all['interact_time'])
        df_all['time_of_day'] = df_all['interact_time'].apply(lambda x: datetime.combine(date(2000, 1, 1), x.time()))
        
        # 5. Unique Dataset (Latest Only)
        df_unique = df_all[df_all['rn_latest'] == 1].copy()

        # Apply Filters
        if selected_filter == "AC Only": df_unique = df_unique[df_unique['mandate_type'] == 'AC']
        elif selected_filter == "RM Only": df_unique = df_unique[df_unique['mandate_type'] == 'RM']
        elif selected_filter == "EFT Only": df_unique = df_unique[df_unique['mandate_type'] == 'EFT']
        
        filtered_policies = df_unique['policy_id'].unique()
        df_all = df_all[df_all['policy_id'].isin(filtered_policies)]

        # Search
        st.subheader("🔎 Filter & Analyze")
        search_term = st.text_input("Search Policy, Reg, Agent, Bank...", "").lower()
        if search_term:
            df_unique = df_unique[
                df_unique['policy_id'].str.lower().str.contains(search_term, na=False) |
                df_unique['registration'].str.lower().str.contains(search_term, na=False) |
                df_unique['agent_display'].str.lower().str.contains(search_term, na=False) |
                df_unique['bank_name'].str.lower().str.contains(search_term, na=False)
            ]
            matching_policies = df_unique['policy_id'].unique()
            df_all = df_all[df_all['policy_id'].isin(matching_policies)]

        # --- 1. VISUALS (Simple Split at Top) ---
        st.markdown(f"**Showing results for {len(df_unique)} sales**")
        sc1, sc2 = st.columns([1, 2])
        
        # Simple Colors for Pie Chart (AC=Green, RM=Amber, EFT=Red)
        simple_colors = {'AC': '#28a745', 'RM': '#ffc107', 'EFT': '#dc3545'}
        # Detailed Colors for Scatter Plots
        detailed_colors = {
            'AC Accepted': '#28a745',       # Green
            'AC Pending / RM': '#ffc107',   # Amber
            'AC Rejected': '#007bff',       # Blue
            'EFT / No Record': '#dc3545'    # Red
        }

        with sc1:
            if not df_unique.empty:
                filtered_pie = df_unique['mandate_type'].value_counts().reset_index()
                filtered_pie.columns = ['mandate_type', 'count']
                fig = px.pie(filtered_pie, values='count', names='mandate_type', hole=0.4, 
                             color='mandate_type', color_discrete_map=simple_colors)
                fig.update_layout(margin=dict(t=20, b=0, l=0, r=0), height=220, showlegend=True)
                st.plotly_chart(fig, use_container_width=True)

        with sc2:
            m_counts = df_unique['mandate_type'].value_counts()
            total_f = len(df_unique)
            ma, mb, mc = st.columns(3)
            ma.metric("Total in View", total_f)
            mb.metric("AC Count", m_counts.get('AC', 0))
            mc.metric("EFT / Other", m_counts.get('EFT', 0) + m_counts.get('RM', 0))

        # --- Helper for plotting ---
        def plot_scatter_timeline(df_data, y_col_name, title, color_col):
            fig = px.scatter(
                df_data, x='time_of_day', y=y_col_name, size='premium', 
                color=color_col, color_discrete_map=detailed_colors,
                hover_data=['policy_id', 'agent_display', 'status_tag', 'premium'],
                title=title, height=500
            )
            fig.update_xaxes(tickformat="%H:%M", title="Time of Day")
            return fig

        # --- 2. MAIN SCATTER PLOT ---
        st.divider()
        st.subheader("📈 Performance Timeline (All Data)")
        
        c_plot1, c_plot2, c_plot3 = st.columns([1, 1, 2])
        with c_plot1:
            plot_view = st.radio("Plot View:", ["Latest Outcome", "All Attempts"])
            if plot_view == "Latest Outcome":
                df_main_plot = df_unique.copy()
                df_main_plot['color_col'] = df_main_plot['detailed_status']
            else:
                df_main_plot = df_all.copy()
                df_main_plot['color_col'] = df_main_plot['final_detailed_status']
        
        with c_plot2:
            y_axis_option = st.radio("Group Plot By:", ["Bank Name", "Agent Group", "Lead Source"])
            y_map = {"Bank Name": "bank_name", "Agent Group": "agent_display", "Lead Source": "lead_source"}
            y_col = y_map[y_axis_option]

        with c_plot3:
             st.info("🟢 **Accepted** | 🔵 **Rejected** | 🟠 **Pending/RM** | 🔴 **EFT/No Record**")

        if not df_main_plot.empty:
            st.plotly_chart(plot_scatter_timeline(df_main_plot, y_col, "", 'color_col'), use_container_width=True)

        # --- 3. COMPARATOR SECTION ---
        st.divider()
        st.subheader("⚔️ Comparative Analysis")
        st.write("Compare performance side-by-side.")

        comp_type = st.radio("Compare Two:", ["Agents", "Banks", "Lead Sources"], horizontal=True)
        
        col_A, col_B = st.columns(2)
        
        # Setup Comparison Logic
        if comp_type == "Agents":
            options = sorted(df_main_plot['agent_display'].unique())
            pivot_options = ["All Activity", "Bank Name", "Lead Source"]
            y_map_comp = {"All Activity": "agent_display", "Bank Name": "bank_name", "Lead Source": "lead_source"}
            
            with col_A:
                entity_a = st.selectbox("Select Agent A", options, index=0 if len(options)>0 else None)
            with col_B:
                entity_b = st.selectbox("Select Agent B", options, index=1 if len(options)>1 else 0)
            
            pivot_view = st.selectbox("Pivot View By:", pivot_options)
            
            df_a = df_main_plot[df_main_plot['agent_display'] == entity_a]
            df_b = df_main_plot[df_main_plot['agent_display'] == entity_b]

        elif comp_type == "Banks":
            options = sorted(df_main_plot['bank_name'].unique())
            pivot_options = ["All Activity", "Agent Group", "Lead Source"]
            y_map_comp = {"All Activity": "bank_name", "Agent Group": "agent_display", "Lead Source": "lead_source"}

            with col_A:
                entity_a = st.selectbox("Select Bank A", options, index=0 if len(options)>0 else None)
            with col_B:
                entity_b = st.selectbox("Select Bank B", options, index=1 if len(options)>1 else 0)
            
            pivot_view = st.selectbox("Pivot View By:", pivot_options)

            df_a = df_main_plot[df_main_plot['bank_name'] == entity_a]
            df_b = df_main_plot[df_main_plot['bank_name'] == entity_b]

        else: # Lead Sources
            options = sorted(df_main_plot['lead_source'].unique())
            pivot_options = ["All Activity", "Agent Group", "Bank Name"]
            y_map_comp = {"All Activity": "lead_source", "Agent Group": "agent_display", "Bank Name": "bank_name"}

            with col_A:
                entity_a = st.selectbox("Select Source A", options, index=0 if len(options)>0 else None)
            with col_B:
                entity_b = st.selectbox("Select Source B", options, index=1 if len(options)>1 else 0)
            
            pivot_view = st.selectbox("Pivot View By:", pivot_options)

            df_a = df_main_plot[df_main_plot['lead_source'] == entity_a]
            df_b = df_main_plot[df_main_plot['lead_source'] == entity_b]

        # Render Comparisons
        c1, c2 = st.columns(2)
        y_axis_comp = y_map_comp[pivot_view]

        with c1:
            st.markdown(f"**{entity_a}**")
            if not df_a.empty:
                st.plotly_chart(plot_scatter_timeline(df_a, y_axis_comp, f"{entity_a} - {pivot_view}", 'color_col'), use_container_width=True)
            else: st.warning("No data.")

        with c2:
            st.markdown(f"**{entity_b}**")
            if not df_b.empty:
                st.plotly_chart(plot_scatter_timeline(df_b, y_axis_comp, f"{entity_b} - {pivot_view}", 'color_col'), use_container_width=True)
            else: st.warning("No data.")


        # --- 4. DATA TABLE ---
        st.divider()
        st.subheader("📋 Detailed Records")
        st.dataframe(df_unique, use_container_width=True, hide_index=True)

        # --- 5. HISTORY AUDIT ---
        st.divider()
        st.subheader("🕵️ Detailed Policy History")
        
        policy_list = ["-- Select --"] + df_unique['policy_id'].unique().tolist()
        selected_policy = st.selectbox("Select Policy ID to view full audit trail:", policy_list)

        if selected_policy != "-- Select --":
            history_query = f"""
                SELECT 
                    TO_TIMESTAMP(MANDATE_REQUESTED_DATE / 1000000000) AS attempt_time,
                    MANDATE_TYPE, MANDATE_AMT, TOKEN_STATUS,
                    MANDATE_RESPONSE, C01 as response_desc, SEQ_NO
                FROM pineapple_database.pa_iwyze_delta_share_hourly.rmm_mandates
                WHERE POLICY_NO = '{selected_policy}'
                ORDER BY attempt_time ASC
            """
            history = fetch_snowflake_data(history_query)
            if not history.empty:
                def highlight_history(row):
                    if row['mandate_response'] in ['00', 'ACCEPTED']: return ['background-color: #d4edda'] * len(row)
                    elif row['mandate_response'] == 'REJECTED': return ['background-color: #cce5ff'] * len(row)
                    return [''] * len(row)     
                st.table(history.style.apply(highlight_history, axis=1))
            else: st.warning("No recorded mandate attempts found.")
    else:
        st.info(f"No sales found for {target_date}.")

    if st.sidebar.button("Refresh All Data"):
        st.cache_data.clear()
        st.rerun()