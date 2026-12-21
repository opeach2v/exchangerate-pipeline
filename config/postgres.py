import os
from dotenv import load_dotenv

load_dotenv()

DB_HOST = os.getenv("PIPELINE_DB_HOST")
DB_PORT = os.getenv("PIPELINE_DB_PORT")
DB_NAME = os.getenv("PIPELINE_DB_NAME")
DB_USER = os.getenv("PIPELINE_DB_USER")
DB_PASSWORD = os.getenv("PIPELINE_DB_PASSWORD")

JDBC_URL = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"