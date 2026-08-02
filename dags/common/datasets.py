from airflow import Dataset

PROCESSED_REVIEWS_DATASET = Dataset("file:///opt/airflow/data/output/processed_reviews.csv")
