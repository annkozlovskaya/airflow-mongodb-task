# Airflow + MongoDB: TikTok reviews pipeline

Local Airflow + MongoDB environment that ingests a CSV of TikTok Google Play
reviews, cleans it, and loads the result into MongoDB using two DAGs linked
by **Dataset-aware scheduling**.

## Architecture

Everything runs via Docker Compose:

| Service              | Purpose                                                              |
| --------------------- | --------------------------------------------------------------------- |
| `postgres`            | Airflow metadata database                                            |
| `mongodb`              | MongoDB 7.0, exposed on `localhost:27017`                            |
| `airflow-init`         | One-shot: DB migration + creates the `admin` user                    |
| `airflow-webserver`    | Airflow UI at `localhost:8080`                                       |
| `airflow-scheduler`    | Runs the DAGs (`LocalExecutor` — no separate worker needed)          |

Airflow connections are pre-configured via environment variables in
`docker-compose.yaml` (no manual UI setup required, though they're visible
and editable under **Admin → Connections**):

- `fs_default` — filesystem connection used by the `FileSensor`
- `mongo_default` — `mongo://mongodb:27017`, used by `MongoHook` to write to MongoDB

## DAGs

### 1. `process_reviews` (`dags/process_reviews_dag.py`)

```
wait_for_review_file (FileSensor)
        │
check_if_file_empty (@task.branch)
    ├── log_empty_file (BashOperator)                 [if the CSV has no rows]
    └── processing_tasks (TaskGroup)                  [if the CSV has data]
            replace_null_values → sort_by_created_date → clean_content_column
                                                                │
                                                    outlets=[processed_reviews Dataset]
```

- **`wait_for_review_file`** — `FileSensor` polling for
  `data/input/tiktok_google_play_reviews.csv`.
- **`check_if_file_empty`** — reads the CSV; branches to `log_empty_file` if
  it has zero data rows, otherwise into `processing_tasks`.
- **`processing_tasks`** (TaskGroup, three sequential tasks — each reads the
  previous step's intermediate file from `data/processing/` rather than
  passing the DataFrame through XCom, since XCom isn't meant for
  ~300k-row payloads):
  - `replace_null_values` — replaces missing values and literal
    `"null"/"NaN"/"None"` strings with `"-"`.
  - `sort_by_created_date` — derives `created_date` from the source `at`
    column and sorts ascending.
  - `clean_content_column` — strips emoji/symbols from `content`, keeping
    only text and punctuation; writes the final
    `data/output/processed_reviews.csv` and marks the shared **Dataset**
    (`file:///opt/airflow/data/output/processed_reviews.csv`) as updated.

### 2. `load_reviews_to_mongodb` (`dags/load_reviews_to_mongodb_dag.py`)

`schedule=[PROCESSED_REVIEWS_DATASET]` — no cron schedule; this DAG is
triggered automatically the moment `process_reviews` updates the Dataset.
Its single task reads the processed CSV, parses `created_date` into a real
`datetime` (so MongoDB stores a BSON `Date`, not a string), renames
`score` → `rating`, and bulk-loads into `tiktok_reviews.reviews` via
`MongoHook`.

## Running it

```bash
docker compose up -d --build
```

Open `http://localhost:8080` (login `admin` / `admin`). Both DAGs are
paused by default on first deploy — unpause them, then trigger the pipeline
by dropping the dataset into the watched folder:

```bash
./scripts/unzip_dataset_to_input.sh
```

This unzips `data/archive.zip` into `data/input/tiktok_google_play_reviews.csv`,
which the `FileSensor` picks up on its next poke (every 10s). Once
`process_reviews` finishes, `load_reviews_to_mongodb` fires automatically —
no manual trigger needed.

## MongoDB queries

`mongo/queries.js` contains the three required aggregations. Run them with:

```bash
docker compose exec -T mongodb mongosh tiktok_reviews < mongo/queries.js
```

(or paste each aggregation stage list into MongoDB Compass's Aggregations
tab, connecting to `mongodb://localhost:27017`).

**1. Top 5 most frequent comments**

```js
db.reviews.aggregate([
  { $group: { _id: "$content", count: { $sum: 1 } } },
  { $sort: { count: -1 } },
  { $limit: 5 },
]);
```

Result on the full dataset (307,057 loaded reviews):

| content    | count |
| ---------- | ----- |
| `Good`     | 12166 |
| `Nice`     | 10057 |
| `-`\*      | 7382  |
| `Nice app` | 4951  |
| `Good app` | 3679  |

\* `-` covers reviews that were empty/null, or contained only emoji that
`clean_content_column` stripped out.

**2. Entries where `content` is shorter than 5 characters**

```js
db.reviews.aggregate([
  { $match: { $expr: { $lt: [{ $strLenCP: "$content" }, 5] } } },
]);
```

53,764 matching documents. Example:

```json
{ "content": "Cool", "rating": 5, "created_date": "2022-01-17T10:46:27Z" }
```

**3. Average rating per day (grouped key is a real timestamp)**

```js
db.reviews.aggregate([
  {
    $group: {
      _id: { $dateTrunc: { date: "$created_date", unit: "day" } },
      avgRating: { $avg: "$rating" },
    },
  },
  { $sort: { _id: 1 } },
]);
```

79 distinct days. Example rows:

| day (ISODate)          | avgRating |
| ----------------------- | --------- |
| 2022-01-17T00:00:00Z     | 4.36      |
| 2022-01-18T00:00:00Z     | 4.32      |
| …                        | …         |
| 2022-04-05T00:00:00Z     | 4.26      |

## Project layout

```
dags/
  common/datasets.py            shared Dataset definition
  process_reviews_dag.py        DAG 1
  load_reviews_to_mongodb_dag.py DAG 2
data/
  archive.zip                   source dataset (gitignored — see below)
  input/ processing/ output/    pipeline working folders (gitignored)
mongo/queries.js                the three required aggregations
scripts/unzip_dataset_to_input.sh  drops the CSV into data/input/ to trigger the sensor
```

The dataset itself (`data/archive.zip`, ~40MB) and all pipeline
input/intermediate/output CSVs are gitignored to keep the repo lightweight.
