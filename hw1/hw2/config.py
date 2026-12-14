path_generator = "C:/Users/123/Desktop/Искусственный интеллект/DE/Sparkov_Data_Generation"
# venv_path = "C:/Users/123/Desktop/Искусственный интеллект/DE/Sparkov_Data_Generation"
data_path = "C:/Users/123/Desktop/Искусственный интеллект/DE/Sparkov_Data_Generation/output/*.csv"
load_path = "C:/Users/123/Desktop/Искусственный интеллект/DE/Sparkov_Data_Generation/output/transactions.csv"


class Settings(BaseSettings):
    DB_HOST: str
    DB_PORT: int
    DB_USER: str
    DB_PASS: str
    DB_NAME: str
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

settings = Settings()