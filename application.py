from streamlit.server.server import Server
from streamlit import config

def create_app():
    server = Server.headless(
        server_address=("0.0.0.0", 8501),
        args=["streamlit", "run", "Home.py"]
    )
    return server._create_app()

application = create_app()