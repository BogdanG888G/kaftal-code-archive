import os
import datetime

import requests
from airflow.sdk import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.models import Variable
from airflow.utils.trigger_rule import TriggerRule


def send_telegram_message(message: str):
    token = Variable.get("TELEGRAM_TOKEN")
    chat_id = Variable.get("TELEGRAM_CHAT_ID")
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        requests.post(url, data={"chat_id": chat_id, "text": message}, timeout=10)
    except Exception as e:
        print(f"⚠ Не удалось отправить сообщение в Telegram: {e}")


def telegram_alert(context):
    task_id = context["task_instance"].task_id
    dag_id = context["dag"].dag_id
    send_telegram_message(f"❌ {dag_id}: ошибка в задаче «{task_id}»")


def telegram_success(context):
    dag_id = context["dag"].dag_id
    send_telegram_message(f"✅ {dag_id}: загрузка Верного завершена успешно")


default_args = {
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=1),
    "on_failure_callback": telegram_alert,
}


@dag(
    dag_id="etl_vernyi",
    default_args=default_args,
    schedule=None,
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    tags=["vernyi", "silver", "iceberg"],
)
def etl_vernyi():

    wait_for_files = FileSensor(
        task_id="wait_for_files",
        fs_conn_id="folder_connect",
        filepath="/opt/airflow/data/vernyi*",
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 60,
    )

    @task
    def load_to_s3_raw():
        import glob
        import os
        import shutil

        hook = S3Hook(aws_conn_id="s3_connect")
        files = glob.glob("/opt/airflow/data/vernyi*")

        if not files:
            print("⚠ Нет файлов vernyi* для загрузки")
            return

        for file_path in files:
            file_name = os.path.basename(file_path)
            hook.load_file(
                filename=file_path,
                key=file_name,
                bucket_name="raw",
                replace=True,
            )
            print(f"✓ Загружен в s3://raw/{file_name}")

            archive_dir = "/opt/airflow/data/archive"
            os.makedirs(archive_dir, exist_ok=True)
            shutil.move(file_path, os.path.join(archive_dir, file_name))

    load_raw = load_to_s3_raw()

    spark_processing = SparkSubmitOperator(
        task_id="spark_processing",
        conn_id="spark_connection",
        application="jobs/vernyi_spark_processing_FIXED.py",
        conf={
            "spark.jars.packages": (
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
                "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,"
                "org.apache.iceberg:iceberg-aws-bundle:1.5.0"
            ),
            "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            "spark.sql.catalog.iceberg": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.iceberg.type": "rest",
            "spark.sql.catalog.iceberg.uri": "http://iceberg-rest:8181",
            "spark.sql.catalog.iceberg.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            "spark.sql.catalog.iceberg.s3.endpoint": "http://minio:9000",
            "spark.sql.catalog.iceberg.s3.access-key-id": os.environ["MINIO_ROOT_USER"],
            "spark.sql.catalog.iceberg.s3.secret-access-key": os.environ["MINIO_ROOT_PASSWORD"],
            "spark.sql.catalog.iceberg.s3.path-style-access": "true",
            "spark.sql.catalog.iceberg.client.region": "us-east-1",
            "spark.sql.catalog.iceberg.warehouse": "s3://warehouse",
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": os.environ["MINIO_ROOT_USER"],
            "spark.hadoop.fs.s3a.secret.key": os.environ["MINIO_ROOT_PASSWORD"],
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.pyspark.python": "python3",
            "spark.pyspark.driver.python": "python3",
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
        },
        name="arrow-spark",
        deploy_mode="client",
        on_failure_callback=telegram_alert,
        on_success_callback=telegram_success,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    wait_for_files >> load_raw >> spark_processing


etl_vernyi()
