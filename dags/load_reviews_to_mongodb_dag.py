from datetime import datetime

import pandas as pd
from airflow.decorators import dag, task
from airflow.providers.mongo.hooks.mongo import MongoHook

from common.datasets import PROCESSED_REVIEWS_DATASET

OUTPUT_FILE = "/opt/airflow/data/output/processed_reviews.csv"
MONGO_DATABASE = "tiktok_reviews"
MONGO_COLLECTION = "reviews"


@dag(
    dag_id="load_reviews_to_mongodb",
    description="Triggered by the processed_reviews Dataset; loads the cleaned CSV into MongoDB.",
    schedule=[PROCESSED_REVIEWS_DATASET],
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["reviews", "mongodb"],
)
def load_reviews_to_mongodb():

    @task
    def load_to_mongo() -> int:
        df = pd.read_csv(OUTPUT_FILE)
        df["created_date"] = pd.to_datetime(df["created_date"], errors="coerce")
        df = df.rename(columns={"score": "rating"})

        text_columns = [c for c in df.columns if c not in ("created_date", "rating")]
        df[text_columns] = df[text_columns].fillna("-")

        records = df.to_dict("records")
        for record in records:
            created_date = record.get("created_date")
            record["created_date"] = (
                created_date.to_pydatetime() if pd.notna(created_date) else None
            )
            if pd.notna(record.get("rating")):
                record["rating"] = int(record["rating"])

        hook = MongoHook(mongo_conn_id="mongo_default")
        client = hook.get_conn()
        collection = client[MONGO_DATABASE][MONGO_COLLECTION]

        collection.delete_many({})
        if records:
            collection.insert_many(records)

        return len(records)

    load_to_mongo()


load_reviews_to_mongodb()
