import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import BaseHook, Param, dag, task
import subprocess
import glob
import pandas as pd
from config import path_generator,data_path, load_path, settings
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
    "execution_timeout": datetime.timedelta(minutes=2),
}

@dag(
    dag_id = DAG_ID,
    start_date = pendulum.datetime(2026,12,1, tz="Europe/Moscow"),
    schedule = None,
    catchup = False,
    max_active_runs = 1,
    tags = ["homework", "DE"],
    default_args = default_args,
    params ={
        "business_date": Param("2026-12-08", type = "string", format = "date"),
        "batch_size": Param(32, type = "integer", minimum = 1, maximum = 1000)
    },
)
def hw2():
    #Сначала генерируем данные
    @task
    def gen_data():
        repo = Path(path_generator)
        python = repo / ".venv" / "Scripts" / "python.exe"
        out_dir = repo / "output"
        
        result = subprocess.run(
        [
            str(python), "datagen.py",
            "-n", "1000",
            "-o", str(out_dir),
            "01-01-2022", "12-31-2022",
        ],
        cwd=repo,                 # чтобы нашлись data/merchants.csv и профили
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",         # не падать на странных символах в выводе
        )

        print(result.stdout)
        if result.returncode != 0:
            raise RuntimeError(f"datagen упал (код {result.returncode}):\n{result.stderr}")
        
        files = [f for f in glob.glob(data_path) if "customer" not in f.lower()]
        tx = pd.concat((pd.read_csv(f, sep="|") for f in files), ignore_index=True)
        tx = tx.sort_values("unix_time").reset_index(drop=True)
        
        for f in glob.glob(data_path):
            os.remove(f)
    
        tx.to_csv(load_path, index=False)   # сохраните до удаления
        #return tx

    @task
    def transform():
        df = pd.read_csv(load_path)
        df['dob'] = pd.to_datetime(df['dob'])
        df['age'] = pd.Timestamp.now().year  - df['dob'].dt.year

        #print("Рассчитали дату рождения и возраст") 

        df['trans_date'] = pd.to_datetime(df['trans_date'])
        df['trans_time'] = pd.to_datetime(df['trans_date'])
        df['trans_year'] = df['trans_date'].dt.year
        df['trans_month'] = df['trans_date'].dt.month
        df['trans_day'] = df['trans_date'].dt.day
        #df = df.drop('trans_date', axis=1) 
        
        df['part_day']  = np.nan
        df['part_day'] = df['part_day'].astype('object') 
        df['trans_time'] = pd.to_datetime(df['trans_time']).dt.time 
        df.loc[(time(6,0,0) <= df['trans_time']) & (df['trans_time'] <= time(12,0,0)), 'part_day'] = 'morning'
        df.loc[(time(12,0,0) < df['trans_time']) & (df['trans_time'] <= time(18,0,0)), 'part_day'] = 'midday'
        df.loc[(time(18,0,0) < df['trans_time']) & (df['trans_time'] <= time(23,59,59)), 'part_day'] = 'evening'
        df.loc[(time(0,0,0) <= df['trans_time']) & (df['trans_time'] < time(6,0,0)), 'part_day'] = 'night'
        df_fin = df[["cc_num","merchant", "category", "amt", "first", "last", "gender", "street",
                    "city", "state", "zip", "lat", "long", "city_pop", "job", "dob", "trans_num", "unix_time",
                    "merch_lat","merch_long", "is_fraud", "merch_zipcode", "age", "trans_year",
                    "trans_month", "trans_day", "trans_time","part_day"]]
        df_fin.to_csv(load_path, index=False)
        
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
            print(f"Не удалось подключиться к БД: {e}", file=sys.stderr)
            sys.exit(1)
        
        sql = open("init.sql", "r", encoding="utf-8").read()
        with conn, conn.cursor() as cur:
            cur.execute(sql)   # только CREATE TABLE

        with conn, conn.cursor() as cur, open(load_path, encoding="utf-8", newline="") as f:
            cur.copy_expert(
                'COPY "all" FROM STDIN WITH (FORMAT CSV, HEADER TRUE, ENCODING \'UTF-8\')',
                f,
            )
                
        for f in glob.glob(data_path):
            os.remove(f)

    @task
    def load_data_totable():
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
            print(f"Не удалось подключиться к БД: {e}", file=sys.stderr)
            sys.exit(1)
        sql = open("load.sql", "r", encoding="utf-8").read()
        with conn:
            with conn.cursor() as cur:
                #sql = open("load.sql", "r", encoding="utf-8").read()
                cur.execute(sql)
    
    
    gen_data >> transform >> create_table_all >> load_data_totable

hw2()
    
    

    