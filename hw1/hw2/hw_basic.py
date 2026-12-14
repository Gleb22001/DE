import datetime

import pendulum
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import BaseHook, Param, dag, task

from batch_common import (business_date, digest, infer_batches, read, replace_day,
                          save, validate_predictions, validate_rows)

DAG_ID = "hw_basic_batch_inference"
MODEL_VERSION = "v1"

default_args = {
    "retries": 2,
    "retry_delay": datetime.timedelta(seconds=5),
    "execution_timeout": datetime.timedelta(minutes=2),
}


@dag(
    dag_id=DAG_ID,
    start_date=pendulum.datetime(2026, 9, 1, tz="Europe/Moscow"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["homework", "basic"],
    default_args=default_args,
    params={
        "business_date": Param("2026-09-01", type="string", format="date"),
        "batch_size": Param(32, type="integer", minimum=1, maximum=1000),
    },
)
def hw_basic_batch_inference():

    @task
    def extract(**context):
        day = business_date(context["params"]["business_date"],
                            context.get("data_interval_start"))
        host = BaseHook.get_connection("source_api").host

        resp = requests.get(f"{host}/basic/{day}.json", timeout=10)
        resp.raise_for_status()
        data = resp.json()
        if data["business_date"] != day:
            raise ValueError(f"Expected {day}, got {data['business_date']}")

        model_resp = requests.get(f"{host}/models/{MODEL_VERSION}.json", timeout=10)
        model_resp.raise_for_status()

        return save({
            "business_date": day,
            "rows": data["rows"],
            "model": model_resp.json(),
            "model_sha256": digest(model_resp.content),
        })

    @task(retries=0)
    def infer(ref, **context):
        data = read(ref)
        rows = validate_rows(data["rows"], data["business_date"])
        predictions = infer_batches(rows, data["model"], context["params"]["batch_size"])
        validate_predictions(predictions, [row["customer_id"] for row in rows])
        return save({
            "business_date": data["business_date"],
            "model_version": MODEL_VERSION,
            "predictions": predictions,
            "model_sha256": data["model_sha256"],
        })

    @task
    def publish(ref):
        result = read(ref)
        conn = PostgresHook(postgres_conn_id="warehouse").get_conn()
        try:
            replace_day(conn, result["business_date"], result["model_version"],
                        result["predictions"])
        finally:
            conn.close()
        return {
            "business_date": result["business_date"],
            "model_version": result["model_version"],
            "rows": len(result["predictions"]),
        }

    publish(infer(extract()))


hw_basic_batch_inference()