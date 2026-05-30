# Data Exchange Pipeline

Automates ingesting, cleaning, and loading order data into PostgreSQL. Built this for a client data delivery workflow.

## How it works

1. `data_ingest.py` - copies raw CSVs into staging with timestamps
2. `data_transform.py` - dedup, fix dates, remove bad rows, partition by month
3. `data_validate.py` - checks nulls, schema, quantity > 0
4. `load_to_target.py` - bulk loads into postgres (falls back to sqlite if pg isn't running)

## Running it

```bash
pip install -r requirements.txt
# set up your .env with postgres creds (or just use sqlite fallback)
bash run_pipeline.sh
```

Or run each step manually:
```bash
python data_ingest.py
python data_transform.py
python data_validate.py
python load_to_target.py
```

## Notes

- Processes in 100K row chunks so it doesn't blow up memory on large files
- Uses `COPY` for postgres loads which is way faster than row-by-row inserts
- Airflow DAG is in `dags/` if you want to schedule it
- Output gets partitioned by month under `data/target/partitioned/`

## Stack

Python, pandas, PostgreSQL, Airflow
