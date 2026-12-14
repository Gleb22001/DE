import os

# Пути внутри Docker-контейнера
path_generator = "/opt/sparkov"
data_path = "/opt/sparkov/output/*.csv"
load_path = "/data/transactions.csv"

class Settings:
    DB_HOST = os.getenv("DB_HOST", "localhost")
    DB_PORT = int(os.getenv("DB_PORT", 5433))
    DB_NAME = os.getenv("DB_NAME", "de_db")
    DB_USER = os.getenv("DB_USER", "de_user")
    DB_PASS = os.getenv("DB_PASS", "change_me")

settings = Settings()