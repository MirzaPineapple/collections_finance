import streamlit as st
from PIL import Image

# Config
st.set_page_config(layout="wide")
# st.set_page_config(page_title="PMCS | Pineapple Motor", page_icon="🚗", layout="wide")

# --- CUSTOM CSS FOR BRANDING ---
st.markdown("""
    <style>
    .main { background-color: #fcfdfc; }
    .title-container { text-align: center; padding-bottom: 20px; }
    .main-title { color: #1b5e20; font-weight: 800; font-size: 2.5rem; margin-bottom: 0px; }
    
    /* Custom Team Cards */
    .team-card {
        background-color: #ffffff;
        border-radius: 12px;
        padding: 15px;
        border-left: 5px solid #ffcc00;
        box-shadow: 0 4px 12px rgba(0,0,0,0.05);
        margin-bottom: 15px;
        transition: transform 0.2s;
    }
    .team-card:hover { transform: translateY(-3px); }
    .role-label { color: #888; font-size: 0.75rem; text-transform: uppercase; letter-spacing: 1px; font-weight: bold; }
    .name-link { font-weight: bold; color: #2e7d32 !important; text-decoration: none; font-size: 1.05rem; }
    
    /* Data Source Badges */
    .source-box {
        background: #e8f5e9;
        border: 1px solid #c8e6c9;
        padding: 10px;
        border-radius: 8px;
        text-align: center;
        font-weight: 600;
        color: #1b5e20;
    }
    </style>
    """, unsafe_allow_html=True)

# --- HEADER SECTION ---
st.markdown("<div class='title-container'><h1 class='main-title'>Business Intelligence & Solutions (BIS) </h1><p style='color: #666;'>AKA The Shadow Government</p></div>", unsafe_allow_html=True)

st.markdown("<div class='title-container'><h1 class='main-title'> Pineapple Motor Leads Quotes and Sales</h1><p style='color: #666;'>Lead Performance, Conversion & Collection Analytics</p></div>", unsafe_allow_html=True)

# --- HERO IMAGE ---
try:
    image = Image.open('data/image.png')
    st.image(image, caption='The Pineapple Data Squad in Action', use_container_width=True)
except:
    st.warning("Intelligence Team Image placeholder (Check path: 'data/image.png')")

st.divider()

# --- THE DATA SQUAD SECTION ---
st.markdown("### ⚡ The Data Squad")

def team_card(role, name, link):
    st.markdown(f"""
        <div class="team-card">
            <div class="role-label">{role}</div>
            <a class="name-link" href="{link}" target="_blank">🔗 {name}</a>
        </div>
    """, unsafe_allow_html=True)

c1, c2, c3 = st.columns(3)
with c1:
    team_card("Data Blesser", "Tumisang Tshikare", "https://za.linkedin.com/in/tumisangtshikare")
    team_card("Data Influencer", "Gregg Horwitz", "https://za.linkedin.com/in/GreggHorwitz")
with c2:
    team_card("Data Lover", "Matthew Smith", "https://za.linkedin.com/in/matthew-elan-smith")
    team_card("Data Plumber", "Josias Mpalhele", "https://za.linkedin.com/in/JosiasMpalhele")
with c3:
    team_card("Data Mamba", "Mirza Carrim", "https://www.linkedin.com/in/mirza-carrim-%F0%9F%93%8A-806512215/")
    team_card("Data Cruncher", "William Botha", "https://za.linkedin.com/in/WilliamBotha")

st.divider()

# --- DATA SOURCES & STATUS ---
col_a, col_b = st.columns(2)

with col_a:
    st.markdown("#### Data Source")
    s1, s2 = st.columns(2)
    with s1:
        st.markdown("<div class='source-box'>🍃 MongoDB Atlas (Event Logs + Leads ) </div>", unsafe_allow_html=True)
    with s2:
        st.markdown("<div class='source-box'>☁️ iWyze SFTP </div>", unsafe_allow_html=True)

with col_b:
    st.markdown("#### Analysis Status")
    st.info("Daily lead tracking active. All channel metrics are currently up-to-date.")

with col_b:
    st.markdown("#### Instanda Coming Soon")
    st.info("Under Developement")
st.markdown("---")