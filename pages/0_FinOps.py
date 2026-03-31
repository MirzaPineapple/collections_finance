import os
from datetime import date

import boto3
import pandas as pd
import streamlit as st
from cryptography.hazmat.primitives import serialization
from dotenv import load_dotenv
import snowflake.connector

load_dotenv()

st.set_page_config(page_title="Claims Ops", layout="wide")

st.markdown(
    """
    <style>
    :root {
        --bg: #f6f7fb;
        --card: #ffffff;
        --text: #111827;
        --muted: #6b7280;
        --accent: #2563eb;
        --border: #e5e7eb;
    }
    .stApp {
        background: linear-gradient(180deg, #f6f7fb 0%, #f3f4f6 40%, #eef2ff 100%);
        color: var(--text);
    }
    .block-container {
        padding-top: 1.5rem;
    }
    .section-card {
        background: var(--card);
        border: 1px solid var(--border);
        border-radius: 14px;
        padding: 16px 18px;
        box-shadow: 0 6px 18px rgba(15, 23, 42, 0.06);
        margin-bottom: 14px;
    }
    .section-title {
        font-weight: 700;
        font-size: 0.95rem;
        color: var(--text);
        margin-bottom: 10px;
        letter-spacing: 0.02em;
    }
    .muted {
        color: var(--muted);
        font-size: 0.85rem;
    }
    div[data-testid="stForm"] {
        border: none;
        padding: 0;
    }
    div[data-testid="stForm"] > div {
        gap: 10px;
    }
    button[kind="primary"] {
        background: var(--accent);
        border: 1px solid var(--accent);
    }
    .stTextInput input,
    .stDateInput input,
    .stNumberInput input,
    .stMultiSelect div[data-baseweb="select"] > div,
    .stSelectbox div[data-baseweb="select"] > div {
        background: #ffffff;
        border: 1px solid #cbd5e1;
        border-radius: 10px;
        box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
    }
    .stMultiSelect div[data-baseweb="select"] > div:focus-within,
    .stSelectbox div[data-baseweb="select"] > div:focus-within,
    .stTextInput input:focus,
    .stDateInput input:focus,
    .stNumberInput input:focus {
        border-color: #2563eb;
        box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.15);
    }
    </style>
    """,
    unsafe_allow_html=True,
)

REQUIRED_ENV = [
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "S3_BUCKET_NAME",
    "S3_KEY_NAME",
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_WAREHOUSE",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_SCHEMA",
]


def _get_env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name, default)
    if value is None or value == "":
        return None
    return value


def _to_date(value):
    if value is None:
        return None
    if isinstance(value, date):
        return value
    if hasattr(value, "date"):
        return value.date()
    return None


def _chunks(items, size):
    for i in range(0, len(items), size):
        yield items[i : i + size]






def _fetch_df(sql: str, params: list | None = None) -> pd.DataFrame:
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

    conn = snowflake.connector.connect(
                user='PROGRAM',
                account='QFB99976.us-west-2',
                private_key=private_key_ser,
                warehouse='compute_wh',
                database='PINEAPPLE_DATABASE',
                schema='PINEAPPLE_MONGO'
                )
    with conn.cursor() as cursor:
        cursor.execute(sql, params or [])
        results = cursor.fetchall()
        columns = [desc[0] for desc in cursor.description]
    return pd.DataFrame(results, columns=columns)


@st.cache_data(show_spinner=False)
def _distinct_values(table: str, column: str) -> list:
    sql = f"SELECT DISTINCT {column} FROM {table} WHERE {column} IS NOT NULL ORDER BY {column}"
    df = _fetch_df(sql)
    return df[column].tolist()


@st.cache_data(show_spinner=False)
def _min_max_dates(table: str, column: str):
    sql = f"SELECT MIN({column}) AS MIN_VAL, MAX({column}) AS MAX_VAL FROM {table}"
    df = _fetch_df(sql)
    min_val = df.loc[0, "MIN_VAL"]
    max_val = df.loc[0, "MAX_VAL"]
    return min_val, max_val


def _build_filters(date_filters, cat_filters, text_filters):
    clauses = []
    params = []

    for column, (start, end) in date_filters.items():
        if start and end:
            clauses.append(f"{column} BETWEEN %s AND %s")
            params.extend([start, end])

    for column, values in cat_filters.items():
        if values:
            placeholders = ", ".join(["%s"] * len(values))
            clauses.append(f"{column} IN ({placeholders})")
            params.extend(values)

    for column, text in text_filters.items():
        if text:
            clauses.append(f"{column} ILIKE %s")
            params.append(f"%{text}%")

    return clauses, params


st.title("Claims Ops")
st.caption("Operational overview for collections and open claims.")



quick_access_table = "SFTP_LATEST_REPORTS.DATA.QUICK_ACCESS_COLLECTIONS_CHECK_VIEW"
open_claims_table = "SFTP_LATEST_REPORTS.DATA.OPEN_CLAIMS_VIEW"

quick_access_columns = [
    "POLICY_NO",
    "LAST_COLLECTION",
    "LAST_NON_PAYMENT",
    "COVER_START_DATE",
    "COVER_PERIOD",
    "DEDUCTION_DUE_DATE",
    "CLIENT_ACCOUNT_STRIKE_DATE",
    "COLLECTION_TYPE",
    "SUBCOLLECTION_TYPE",
    "SUBMISSION_TYPE2",
    "AMT",
    "PAYMENT_STATUS_CODE",
    "PAYMENT_STATUS_V2",
    "SUCCESS_DATE",
    "UNPAID_DATE",
]

quick_access_date_cols = [
    "LAST_COLLECTION",
    "LAST_NON_PAYMENT",
    "COVER_START_DATE",
    "DEDUCTION_DUE_DATE",
    "CLIENT_ACCOUNT_STRIKE_DATE",
    "SUCCESS_DATE",
    "UNPAID_DATE",
]

quick_access_cat_cols = [
    "COLLECTION_TYPE",
    "SUBCOLLECTION_TYPE",
    "SUBMISSION_TYPE2",
    "PAYMENT_STATUS_V2",
    "PAYMENT_STATUS_CODE",
    "COVER_PERIOD",
    "SUBMISSION_TYPE",
    "PA_COLLECTION_TYPE",
]

open_claims_columns = [
    "POLICY_NO",
    "CLAIM_CASE_NO",
    "CLAIM_SUBCASE_NO",
    "INCIDENT_DATE",
    "NOTIFICATION_DATE",
    "LAST_COLLECTION",
    "LAST_NON_PAYMENT",
    "CAUSE_TYPE_DESC",
    "EVENT_TYPE_DES",
    "CLAIM_STATUS",
    "HANDLER",
    "VALIDATOR",
    "INVESTIGATOR",
    "PERIL_GRP",
    "PROD_ID",
    "PRODUCT",
    "QUESTION_STATUS",
    "STAT_CODE1",
    "SUBCASE_TYPE_DESC",
]


tab_choice = st.radio("Page", ["Quick Access Collections", "Open Claims Report"])


if tab_choice == "Quick Access Collections":
    with st.form("quick_access_filters"):
        date_filters = {}
        st.markdown('<div class="section-card">', unsafe_allow_html=True)
        st.markdown('<div class="section-title">Date Filters</div>', unsafe_allow_html=True)
        for group in _chunks(quick_access_date_cols, 4):
            cols = st.columns(4)
            for idx, col in enumerate(group):
                with cols[idx]:
                    min_val, max_val = _min_max_dates(quick_access_table, col)
                    min_date = _to_date(min_val)
                    max_date = _to_date(max_val)
                    if min_date and max_date:
                        default_range = (min_date, max_date)
                    else:
                        default_range = (date.today(), date.today())
                    selected = st.date_input(col, value=default_range)
                    if isinstance(selected, tuple) and len(selected) == 2:
                        date_filters[col] = selected
        st.markdown("</div>", unsafe_allow_html=True)

        st.markdown('<div class="section-card">', unsafe_allow_html=True)
        st.markdown('<div class="section-title">Category Filters</div>', unsafe_allow_html=True)
        cat_filters = {}
        for group in _chunks(quick_access_cat_cols, 4):
            cols = st.columns(4)
            for idx, col in enumerate(group):
                with cols[idx]:
                    options = _distinct_values(quick_access_table, col)
                    selection = st.multiselect(col, options)
                    cat_filters[col] = selection
        st.markdown("</div>", unsafe_allow_html=True)

        st.markdown('<div class="section-card">', unsafe_allow_html=True)
        st.markdown('<div class="section-title">Search & Limits</div>', unsafe_allow_html=True)
        cols = st.columns(4)
        with cols[0]:
            text_filters = {"POLICY_NO": st.text_input("Policy No contains")}
        with cols[1]:
            row_limit = st.number_input("Row limit", min_value=100, max_value=50000, value=5000, step=100)
        with cols[2]:
            apply_filters = st.form_submit_button("Apply")
        st.markdown("</div>", unsafe_allow_html=True)

    if apply_filters:
        clauses, params = _build_filters(date_filters, cat_filters, text_filters)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT {', '.join(quick_access_columns)} FROM {quick_access_table} {where_sql} LIMIT {int(row_limit)}"
        df = _fetch_df(sql, params)
        st.dataframe(df, use_container_width=True)
    else:
        st.info("Set filters and click Apply to load data.")

else:
    with st.form("open_claims_filters"):
        st.markdown('<div class="section-card">', unsafe_allow_html=True)
        st.markdown('<div class="section-title">Controls</div>', unsafe_allow_html=True)
        cols = st.columns(4)
        with cols[0]:
            row_limit = st.number_input("Row limit", min_value=100, max_value=50000, value=5000, step=100)
        with cols[1]:
            apply_filters = st.form_submit_button("Load")
        st.markdown("</div>", unsafe_allow_html=True)

    if apply_filters:
        sql = f"SELECT {', '.join(open_claims_columns)} FROM {open_claims_table} LIMIT {int(row_limit)}"
        df = _fetch_df(sql)
        st.dataframe(df, use_container_width=True)
    else:
        st.info("Click Load to fetch the Open Claims Report data.")