import re
from datetime import datetime

import pandas as pd
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup

from common.datasets import PROCESSED_REVIEWS_DATASET

INPUT_FILE = "/opt/airflow/data/input/tiktok_google_play_reviews.csv"
PROCESSING_DIR = "/opt/airflow/data/processing"
OUTPUT_FILE = "/opt/airflow/data/output/processed_reviews.csv"

NULL_LIKE_VALUES = ["null", "NULL", "Null", "NaN", "nan", "None", ""]
KEEP_CHARS_PATTERN = re.compile(r"[^\w\s.,!?;:'\"()\-]", re.UNICODE)


@dag(
    dag_id="process_reviews",
    description="Watch for the reviews CSV, validate it, clean and sort it, publish a Dataset.",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["reviews", "mongodb"],
)
def process_reviews():

    wait_for_review_file = FileSensor(
        task_id="wait_for_review_file",
        fs_conn_id="fs_default",
        filepath=INPUT_FILE,
        poke_interval=10,
        timeout=60 * 30,
        mode="poke",
    )

    @task.branch(task_id="check_if_file_empty")
    def check_if_file_empty():
        df = pd.read_csv(INPUT_FILE)
        if df.empty:
            return "log_empty_file"
        return "processing_tasks.replace_null_values"

    log_empty_file = BashOperator(
        task_id="log_empty_file",
        bash_command=(
            f'echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) '
            f'INPUT FILE {INPUT_FILE} IS EMPTY - skipping processing" '
            f"| tee -a /opt/airflow/logs/empty_file.log"
        ),
    )

    with TaskGroup(group_id="processing_tasks") as processing_tasks:

        @task(task_id="replace_null_values")
        def replace_null_values() -> str:
            """Replace missing/"null"-like values across all columns with '-'."""
            df = pd.read_csv(INPUT_FILE, dtype=str)
            df = df.replace(to_replace=NULL_LIKE_VALUES, value="-")
            df = df.fillna("-")
            out_path = f"{PROCESSING_DIR}/step1_nulls_replaced.csv"
            df.to_csv(out_path, index=False)
            return out_path

        @task(task_id="sort_by_created_date")
        def sort_by_created_date(prev_path: str) -> str:
            """Derive created_date from 'at' and sort ascending."""
            df = pd.read_csv(prev_path, dtype=str)
            df["created_date"] = pd.to_datetime(df["at"], errors="coerce")
            df = df.drop(columns=["at"]).sort_values("created_date", ascending=True)
            out_path = f"{PROCESSING_DIR}/step2_sorted.csv"
            df.to_csv(out_path, index=False)
            return out_path

        @task(task_id="clean_content_column", outlets=[PROCESSED_REVIEWS_DATASET])
        def clean_content_column(prev_path: str) -> str:
            """Strip emoji/symbols from content, keep only text and punctuation."""
            df = pd.read_csv(prev_path, dtype=str)
            df["content"] = (
                df["content"]
                .fillna("-")
                .astype(str)
                .apply(lambda s: KEEP_CHARS_PATTERN.sub("", s))
                .str.replace(r"\s+", " ", regex=True)
                .str.strip()
            )
            # Content made up only of emoji/symbols becomes empty after stripping - treat like a null.
            df["content"] = df["content"].replace("", "-")
            df.to_csv(OUTPUT_FILE, index=False)
            return OUTPUT_FILE

        step1 = replace_null_values()
        step2 = sort_by_created_date(step1)
        clean_content_column(step2)

    branch = check_if_file_empty()

    wait_for_review_file >> branch
    branch >> log_empty_file
    branch >> step1


process_reviews()
