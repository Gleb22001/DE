import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
import subprocess
import glob
import pandas as pd
from config import path_generator, data_path, load_path, settings
from pathlib import Path
import datetime
import os
import numpy as np
from datetime import time
import sys
import psycopg2
from psycopg2 import OperationalError

DAG_ID = "hw2"

default_args = {
    "retries": 2,
    "retry_delay": datetime.timedelta(seconds=5),
    "execution_timeout": datetime.timedelta(minutes=30),
}

@dag(
    dag_id=DAG_ID,
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Moscow"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["homework", "DE"],
    default_args=default_args,
    params={
        "batch_size": Param(32, type="integer", minimum=1, maximum=1000)
    },
)
def hw2():
    # Сначала генерируем данные
    # @task
    # def gen_data():
    #     repo = Path(path_generator)
    #     python = "python"  # В Docker используем системный python
    #     out_dir = repo / "output"
        
    #     result = subprocess.run(
    #         [
    #             python, "datagen.py",
    #             "-n", "40",
    #             "-o", str(out_dir),
    #             "01-01-2022", "01-31-2022",
    #             "-seed", "42"
    #         ],
    #         cwd=repo,
    #         capture_output=True,
    #         text=True,
    #         encoding="utf-8",
    #         errors="replace",
    #         input="y\n"
    #     )

    #     print(result.stdout)
    #     if result.returncode != 0:
    #         raise RuntimeError(f"datagen упал (код {result.returncode}):\n{result.stderr}")
        
    #     files = [f for f in glob.glob(data_path) if "customer" not in f.lower()]
    #     # Читаем БЕЗ sep="|", так как Sparkov генерирует обычный CSV
    #     tx = pd.concat((pd.read_csv(f, sep="|") for f in files), ignore_index=True)
    #     tx = tx.sort_values("unix_time").reset_index(drop=True)
        
    #     for f in glob.glob(data_path):
    #         os.remove(f)
    
    #     tx.to_csv(load_path, index=False)

    # @task
    # def transform():
    #     df = pd.read_csv(load_path)

    #     df['trans_num'] = df['trans_num'].astype(str) + '_' + df.groupby('trans_num').cumcount().astype(str)
    #     df['dob'] = pd.to_datetime(df['dob'])
    #     df['age'] = pd.Timestamp.now().year - df['dob'].dt.year

    #     df['trans_date'] = pd.to_datetime(df['trans_date'])
    #     df['trans_time'] = df['trans_date'].dt.time
    #     df['trans_year'] = df['trans_date'].dt.year
    #     df['trans_month'] = df['trans_date'].dt.month
    #     df['trans_day'] = df['trans_date'].dt.day
        
    #     df['part_day'] = np.nan
    #     df['part_day'] = df['part_day'].astype('object')
        
    #     df.loc[(time(6,0,0) <= df['trans_time']) & (df['trans_time'] <= time(12,0,0)), 'part_day'] = 'morning'
    #     df.loc[(time(12,0,0) < df['trans_time']) & (df['trans_time'] <= time(18,0,0)), 'part_day'] = 'midday'
    #     df.loc[(time(18,0,0) < df['trans_time']) & (df['trans_time'] <= time(23,59,59)), 'part_day'] = 'evening'
    #     df.loc[(time(0,0,0) <= df['trans_time']) & (df['trans_time'] < time(6,0,0)), 'part_day'] = 'night'
    #     if 'merch_zipcode' not in df.columns:
    #         df['merch_zipcode'] = np.nan
    #     df_fin = df[["cc_num","merchant", "category", "amt", "first", "last", "gender", "street",
    #                 "city", "state", "zip", "lat", "long", "city_pop", "job", "dob", "trans_num", "unix_time",
    #                 "merch_lat","merch_long", "is_fraud", "merch_zipcode", "age", "trans_year",
    #                 "trans_month", "trans_day", "trans_time","part_day"]]
    #     ll = len(df)
    #     df_fin.to_csv(load_path, index=False)

    @task
    def create_table_all():

        try:
            conn = psycopg2.connect(
                host=settings.DB_HOST,
                port=settings.DB_PORT,
                database=settings.DB_NAME,
                user=settings.DB_USER,
                password=settings.DB_PASS,
                client_encoding="UTF8",
            )
        except OperationalError as e:
            raise ConnectionError(f"Не удалось подключиться к БД: {e}")
        
        base_path = Path(__file__).resolve().parent.parent
        init_path = base_path / "init" / "init.sql"
        sql = init_path.read_text(encoding="utf-8")
        
        with conn, conn.cursor() as cur:
            cur.execute(sql)

        with conn, conn.cursor() as cur, open(load_path, encoding="utf-8", newline="") as f:
            cur.copy_expert(
                'COPY "all" FROM STDIN WITH (FORMAT CSV, HEADER TRUE, ENCODING \'UTF-8\')',
                f,
            )
                
        # Удаляем временный CSV, так как он уже в базе
        folder = os.path.dirname(load_path)
        # if os.path.exists(folder):
        #     for file in os.listdir(folder):
        #         file_path = os.path.join(folder, file)
        #         if os.path.isfile(file_path):
        #             os.remove(file_path)

    @task
    def load_data_totable(**context):
        business_date = context["logical_date"]
        try:
            conn = psycopg2.connect(
                host=settings.DB_HOST,
                port=settings.DB_PORT,
                database=settings.DB_NAME,
                user=settings.DB_USER,
                password=settings.DB_PASS,
                client_encoding="UTF8",
            )
        except OperationalError as e:
            raise ConnectionError(f"Не удалось подключиться к БД: {e}")
            
        base_path = Path(__file__).resolve().parent.parent
        sql_load = (base_path / "load.sql").read_text(encoding="utf-8")
        
        with conn, conn.cursor() as cur:
            business_date_literal = business_date.strftime("%Y-%m-%d %H:%M:%S")
            sql_load = sql_load.replace("%(business_date)s", f"'{business_date_literal}'")
            cur.execute(sql_load)   # БЕЗ второго аргумента!
            # cur.execute(sql_load,  {"business_date": business_date})
            
        # sql_log = (base_path / "log.sql").read_text(encoding="utf-8")
        # with conn, conn.cursor() as cur:
        #     cur.execute(sql_log, {"business_date": business_date})
    
    create_table_all() >> load_data_totable()

hw2()